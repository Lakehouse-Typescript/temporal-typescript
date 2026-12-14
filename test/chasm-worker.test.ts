import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ChasmTaskWorker } from '../src/chasm/worker.js';
import type { ChasmEngine } from '../src/chasm/engine.js';
import type { ChasmRegistry } from '../src/chasm/registry.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import type { ChasmTaskRecord } from '../src/domain.js';

function task(attempt: number): ChasmTaskRecord {
  return {
    id: 'task-1', namespaceId: 'namespace', businessId: 'business', runId: 'run', archetypeId: 1,
    path: [], taskTypeId: 7, kind: 'side-effect', destination: '', availableAt: 0, transitionCount: 1,
    transitionOffset: 0, state: 'leased', attempt, dataEncoding: 'json/plain',
  } as ChasmTaskRecord;
}

function fakeStore(leased: ChasmTaskRecord, renew: () => Promise<boolean>) {
  const calls = { retried: [] as number[], completed: 0 };
  const store = {
    getTestServiceTimeSkippingState: async () => undefined,
    leaseChasmTask: async () => leased,
    renewChasmTaskLease: renew,
    retryChasmTask: async (_id: string, _owner: string, _attempt: number, availableAt: number) => {
      calls.retried.push(availableAt);
      return true;
    },
    completeChasmTask: async () => { calls.completed += 1; return true; },
  };
  return { store: store as unknown as NativeAsyncEventStore, calls };
}

const registry = { taskTypeIds: () => [7] } as unknown as ChasmRegistry;

test('a side effect is aborted when its lease renewal is refused', async () => {
  const keepEventLoopAlive = setTimeout(() => undefined, 2_000);
  const { store, calls } = fakeStore(task(1), async () => false);
  let observedSignal: AbortSignal | undefined;
  const engine = {
    processClaimedTask: (_task: ChasmTaskRecord, _owner: string, _now: number, signal?: AbortSignal) => {
      observedSignal = signal;
      // A side effect that never finishes on its own, e.g. a hung provider call.
      return new Promise<boolean>(() => undefined);
    },
  } as unknown as ChasmEngine;
  const worker = new ChasmTaskWorker(store, engine, registry, { leaseMs: 1_000 });
  try {
    const started = Date.now();
    assert.equal(await worker.runOnce(), true);
    assert.ok(Date.now() - started < 2_000, 'the worker stops waiting once the lease is lost');
    assert.equal(observedSignal?.aborted, true);
    assert.deepEqual(calls.retried, [], 'the task now belongs to another worker, so it is not retried here');
    assert.equal(calls.completed, 0);
  } finally {
    clearTimeout(keepEventLoopAlive);
  }
});

test('a transient renewal error does not abort while the lease is still valid', async () => {
  const { store, calls } = fakeStore(task(1), async () => { throw new Error('database busy'); });
  let observedSignal: AbortSignal | undefined;
  const engine = {
    processClaimedTask: async (_task: ChasmTaskRecord, _owner: string, _now: number, signal?: AbortSignal) => {
      observedSignal = signal;
      await new Promise(resolve => setTimeout(resolve, 400));
      return true;
    },
  } as unknown as ChasmEngine;
  const worker = new ChasmTaskWorker(store, engine, registry, { leaseMs: 1_000 });
  assert.equal(await worker.runOnce(), true);
  assert.equal(observedSignal?.aborted, false);
  assert.deepEqual(calls.retried, []);
});

test('a failing task is retried with backoff until its attempt limit, then dropped', async () => {
  const failing = {
    processClaimedTask: async () => { throw new Error('provider unavailable'); },
  } as unknown as ChasmEngine;

  const early = fakeStore(task(2), async () => true);
  const worker = new ChasmTaskWorker(early.store, failing, registry, { maxAttempts: 3 });
  await assert.rejects(worker.runOnce(1_000), /provider unavailable/);
  assert.equal(early.calls.retried.length, 1);
  assert.ok(early.calls.retried[0]! >= 1_800 && early.calls.retried[0]! <= 2_200,
    'the exponential retry delay includes bounded jitter');
  assert.equal(early.calls.completed, 0);

  const last = fakeStore(task(3), async () => true);
  const originalError = console.error;
  const logged: unknown[][] = [];
  console.error = (...args: unknown[]) => { logged.push(args); };
  try {
    const finalWorker = new ChasmTaskWorker(last.store, failing, registry, { maxAttempts: 3 });
    assert.equal(await finalWorker.runOnce(1_000), true);
  } finally {
    console.error = originalError;
  }
  assert.deepEqual(last.calls.retried, []);
  assert.equal(last.calls.completed, 1);
  assert.match(String(logged[0]?.[0]), /failed permanently after 3 attempts/);
});
