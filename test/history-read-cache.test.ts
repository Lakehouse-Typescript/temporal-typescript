/**
 * The History service's per-run History read cache (src/history/history-read-cache.ts): reads see every append,
 * including appends made by another writer of the same store; a rewritten, shortened or renumbered History is
 * detected and read again in full; memory stays under the byte limit (least recently used runs are evicted); a
 * limit of 0 disables the cache; and callers cannot change cached data through the arrays they receive.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import type { WorkflowKey } from '../src/domain.js';
import { decodeHistoryEvent, EventType, historyEvent, historyEventHeader, historyEventId } from '../src/history/events.js';
import {
  DEFAULT_HISTORY_READ_CACHE_MAX_BYTES,
  HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES,
  HISTORY_READ_CACHE_MAX_BYTES_VARIABLE,
  HistoryReadCache,
  historyReadCacheMaxBytesFromEnvironment,
  type HistoryReadCacheStore,
} from '../src/history/history-read-cache.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { markerEvent, newNamespace, workflowKey, workflowStart } from './support/history-contract-fixtures.js';
import { openHistoryStore } from './support/history-store-backends.js';
import { startInProcessService, type InProcessService } from './support/in-process-service.js';
import { command, durationMs, eventNames, jsonPayloads, registerNamespace, WorkflowDriver } from './support/workflow-driver.js';

function markers(fromEventId: number, count: number): Uint8Array[] {
  return Array.from({ length: count }, (_, index) => markerEvent(fromEventId + index));
}

function bytesOf(events: readonly Uint8Array[]): Buffer[] {
  return events.map(event => Buffer.from(event));
}

/** A store double whose History can be rewritten at will; reads return copies, as real stores do. */
class MemoryHistoryStore implements HistoryReadCacheStore {
  readonly histories = new Map<string, Uint8Array[]>();
  fullReads = 0;
  readonly pageReads: Array<{ afterEventId: number; pageSize: number }> = [];

  set(key: WorkflowKey, events: Uint8Array[]): void {
    this.histories.set(this.id(key), events);
  }

  append(key: WorkflowKey, events: Uint8Array[]): void {
    this.histories.set(this.id(key), [...this.get(key), ...events]);
  }

  get(key: WorkflowKey): Uint8Array[] {
    return this.histories.get(this.id(key)) ?? [];
  }

  async listHistory(key: WorkflowKey): Promise<Uint8Array[]> {
    this.fullReads++;
    return this.get(key).map(event => event.slice());
  }

  async listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number): Promise<Uint8Array[]> {
    this.pageReads.push({ afterEventId, pageSize });
    return this.get(key).filter(event => historyEventId(event) > afterEventId).slice(0, pageSize).map(event => event.slice());
  }

  private id(key: WorkflowKey): string {
    return `${key.namespaceId}/${key.workflowId}/${key.runId}`;
  }
}

/** Counts the full History reads made through the store (not through its transaction contexts). */
function countingStore(store: NativeAsyncEventStore): { store: NativeAsyncEventStore; fullReads: () => number } {
  let fullReads = 0;
  const counted = new Proxy(store, {
    get(target, property, receiver) {
      const value = Reflect.get(target, property, receiver) as unknown;
      if (property !== 'listHistory' || typeof value !== 'function') return value;
      return (...args: unknown[]) => {
        fullReads++;
        return (value as (...callArgs: unknown[]) => unknown).apply(target, args);
      };
    },
  });
  return { store: counted, fullReads: () => fullReads };
}

test('the limit comes from TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES; 0 disables the cache', () => {
  assert.equal(HISTORY_READ_CACHE_MAX_BYTES_VARIABLE, 'TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES');
  assert.equal(historyReadCacheMaxBytesFromEnvironment({}), DEFAULT_HISTORY_READ_CACHE_MAX_BYTES);
  assert.equal(historyReadCacheMaxBytesFromEnvironment({ [HISTORY_READ_CACHE_MAX_BYTES_VARIABLE]: ' ' }),
    DEFAULT_HISTORY_READ_CACHE_MAX_BYTES);
  assert.equal(historyReadCacheMaxBytesFromEnvironment({ [HISTORY_READ_CACHE_MAX_BYTES_VARIABLE]: '0' }), 0);
  assert.equal(historyReadCacheMaxBytesFromEnvironment({ [HISTORY_READ_CACHE_MAX_BYTES_VARIABLE]: '1048576' }), 1_048_576);
  for (const invalid of ['-1', '1.5', 'lots', '1e400']) {
    assert.throws(() => historyReadCacheMaxBytesFromEnvironment({ [HISTORY_READ_CACHE_MAX_BYTES_VARIABLE]: invalid }),
      /TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES must be a non-negative integer/);
  }
  assert.throws(() => new HistoryReadCache(new MemoryHistoryStore(), -1), RangeError);
});

test('a read after appends returns them, reading only from the last cached event on', async t => {
  const { store } = await openHistoryStore(t, 'sqlite');
  const namespace = await store.ensureNamespace(newNamespace());
  const key = workflowKey(namespace.id, 'appends');
  await store.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true }));
  const pageReads: Array<[number, number]> = [];
  const counted = countingStore(store);
  const cache = new HistoryReadCache({
    listHistory: async target => counted.store.listHistory(target),
    listHistoryPage: async (target, afterEventId, pageSize) => {
      pageReads.push([afterEventId, pageSize]);
      return store.listHistoryPage(target, afterEventId, pageSize);
    },
  });

  assert.deepEqual(bytesOf(await cache.listHistory(key)), bytesOf(await store.listHistory(key)));
  assert.equal(counted.fullReads(), 1);

  await store.appendHistory(key, markers(3, 4));
  const afterAppend = await cache.listHistory(key);
  assert.deepEqual(afterAppend.map(historyEventId), [1, 2, 3, 4, 5, 6]);
  assert.deepEqual(bytesOf(afterAppend), bytesOf(await store.listHistory(key)));
  // The tail read starts AT event 2, the last cached event, to check it is still there and unchanged.
  assert.deepEqual(pageReads, [[1, 1_000]]);
  assert.equal(counted.fullReads(), 1, 'no whole-History read after the first');

  // Nothing new: one page read from the anchor, same result.
  assert.deepEqual((await cache.listHistory(key)).map(historyEventId), [1, 2, 3, 4, 5, 6]);
  assert.deepEqual(pageReads.at(-1), [5, 1_000]);

  // A tail longer than one page is read page by page.
  await store.appendHistory(key, markers(7, 2_500));
  const long = await cache.listHistory(key);
  assert.equal(long.length, 2_506);
  assert.deepEqual(bytesOf(long), bytesOf(await store.listHistory(key)));
  assert.deepEqual(pageReads.slice(-3), [[5, 1_000], [1_005, 1_000], [2_005, 1_000]]);
  assert.equal(counted.fullReads(), 1);
  const { bytes, ...stats } = cache.stats();
  assert.deepEqual(stats, {
    entries: 1,
    hits: 3,
    misses: 1,
    invalidations: 0,
    evictions: 0,
  });
  assert.ok(bytes >= long.reduce((sum, event) => sum + event.byteLength + HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES, 0));

  // Header scans of cached events agree with a full decode.
  for (const event of long) {
    const decoded = decodeHistoryEvent(event);
    assert.deepEqual({ ...historyEventHeader(event) }, { eventId: Number(decoded.eventId), eventType: decoded.eventType });
  }
});

test('appends made by another writer of the same store are seen', async t => {
  const { store } = await openHistoryStore(t, 'sqlite');
  const namespace = await store.ensureNamespace(newNamespace());
  const key = workflowKey(namespace.id, 'other-writer');
  await store.startWorkflow(workflowStart(key));
  // Two History hosts over one database: each has its own cache, and appends reach the store directly.
  const first = new HistoryReadCache(store);
  const second = new HistoryReadCache(store);
  assert.deepEqual((await first.listHistory(key)).map(historyEventId), [1]);
  assert.deepEqual((await second.listHistory(key)).map(historyEventId), [1]);

  await store.appendHistory(key, markers(2, 2));
  assert.deepEqual((await first.listHistory(key)).map(historyEventId), [1, 2, 3]);
  await store.appendHistory(key, markers(4, 1));
  assert.deepEqual((await second.listHistory(key)).map(historyEventId), [1, 2, 3, 4]);
  assert.deepEqual((await first.listHistory(key)).map(historyEventId), [1, 2, 3, 4]);
  assert.deepEqual(bytesOf(await first.listHistory(key)), bytesOf(await store.listHistory(key)));
  assert.deepEqual(bytesOf(await second.listHistory(key)), bytesOf(await store.listHistory(key)));
});

/** Two History services over one store, as two hosts sharing a database are. */
async function withTwoServices(
  body: (first: WorkflowDriver, second: WorkflowDriver, storeFullReads: () => number) => Promise<void>,
): Promise<void> {
  const sqlite = new SQLiteEventStore(':memory:', 'test-cluster');
  const counted = countingStore(asyncifySQLiteEventStore(sqlite));
  const services: InProcessService[] = [];
  try {
    const namespace = `history-read-cache-${randomUUID()}`;
    services.push(await startInProcessService(() => counted.store));
    await registerNamespace(services[0]!, namespace);
    services.push(await startInProcessService(() => counted.store));
    await body(new WorkflowDriver(services[0]!, namespace), new WorkflowDriver(services[1]!, namespace), counted.fullReads);
  } finally {
    for (const service of services) await service.close();
    sqlite.close();
  }
}

/**
 * Service A completes a workflow task while service B appended a signal after the task started: A must see B's
 * signal (the run must not complete over it) even though A cached the run's History earlier.
 */
async function signalRacingCompletionThroughTwoServices(): Promise<{ events: string[]; storeFullReads: number }> {
  let result: { events: string[]; storeFullReads: number } | undefined;
  await withTwoServices(async (first, second, storeFullReads) => {
    const workflowId = 'two-services';
    const taskQueue = 'two-services-queue';
    await first.start(workflowId, { taskQueue });
    await first.completeWorkflowTask(await first.pollWorkflowTask(taskQueue), []);
    const signal = (signalName: string, driver: WorkflowDriver) => driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId }, signalName, input: jsonPayloads(signalName), identity: 'test-client',
      requestId: `${workflowId}-${signalName}`,
    });
    await signal('from-a', first);
    const task = await first.pollWorkflowTask(taskQueue);
    await signal('from-b', second);
    await first.completeWorkflowTask(task, [command.completeWorkflow('done')]).catch(() => undefined);
    const followUp = await first.pollWorkflowTaskOrNone(taskQueue);
    if (followUp) await first.completeWorkflowTask(followUp, [command.completeWorkflow('done')]);
    const history = await second.history(workflowId);
    result = { events: eventNames(history), storeFullReads: storeFullReads() };
  });
  return result!;
}

/** Runs `body` with TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES set to `limit` (unset when undefined), then restores it. */
async function withCacheLimit<T>(limit: string | undefined, body: () => Promise<T>): Promise<T> {
  const previous = process.env[HISTORY_READ_CACHE_MAX_BYTES_VARIABLE];
  if (limit === undefined) delete process.env[HISTORY_READ_CACHE_MAX_BYTES_VARIABLE];
  else process.env[HISTORY_READ_CACHE_MAX_BYTES_VARIABLE] = limit;
  try {
    return await body();
  } finally {
    if (previous === undefined) delete process.env[HISTORY_READ_CACHE_MAX_BYTES_VARIABLE];
    else process.env[HISTORY_READ_CACHE_MAX_BYTES_VARIABLE] = previous;
  }
}

test('waking an idle workflow reuses the task timeout from the signal history read', async () => {
  await withCacheLimit('0', async () => {
    await withTwoServices(async (driver, _peer, fullReads) => {
      const workflowId = 'wake-on-signal';
      const { runId } = await driver.startAndComplete(workflowId, [], {
        workflowTaskTimeout: { seconds: 17, nanos: 500_000 },
      });
      const before = fullReads();
      await driver.rpc('signalWorkflowExecution', {
        workflowExecution: { workflowId, runId }, signalName: 'wake', requestId: 'wake-once',
      });
      assert.equal(fullReads() - before, 1, 'only the signal control state needs the whole history');
      const events = await driver.history(workflowId, runId);
      assert.deepEqual(eventNames(events.slice(-2)), ['WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED']);
      assert.equal(durationMs(events.at(-1)!.workflowTaskScheduledEventAttributes.startToCloseTimeout), 17_000.5);
    });
  });
});

test('a service sees History appended through another service sharing its store', async () => {
  const cached = await withCacheLimit(undefined, signalRacingCompletionThroughTwoServices);
  const uncached = await withCacheLimit('0', signalRacingCompletionThroughTwoServices);
  // A did not complete the run over the signal B appended after A's task started: a later workflow task delivered it
  // first. The same events are recorded with and without the cache.
  const signaled = cached.events.lastIndexOf('WORKFLOW_EXECUTION_SIGNALED');
  const completed = cached.events.indexOf('WORKFLOW_EXECUTION_COMPLETED');
  assert.ok(signaled > 0 && completed > signaled &&
    cached.events.slice(signaled, completed).includes('WORKFLOW_TASK_STARTED'), cached.events.join(', '));
  assert.deepEqual(cached.events, uncached.events);
  // With the cache each service reads the whole History from the store once; with TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES=0
  // every read is a whole-History read.
  assert.ok(cached.storeFullReads <= 2, `whole-History store reads with the cache: ${cached.storeFullReads}`);
  assert.ok(uncached.storeFullReads > cached.storeFullReads,
    `whole-History store reads without the cache: ${uncached.storeFullReads}`);
});

test('a rewritten, shortened or renumbered History is detected and read again in full', async () => {
  const store = new MemoryHistoryStore();
  const cache = new HistoryReadCache(store);
  const key = workflowKey('namespace', 'rewritten');
  store.set(key, markers(1, 5));
  await cache.listHistory(key);
  assert.equal(store.fullReads, 1);

  // The last cached event changed in place (same length, different bytes).
  const rewritten = [...markers(1, 4), markerEvent(5, 1_700_000_000_000, 'marker-X')];
  assert.equal(rewritten[4]!.byteLength, store.get(key)[4]!.byteLength);
  store.set(key, [...rewritten, markerEvent(6)]);
  assert.deepEqual(bytesOf(await cache.listHistory(key)), bytesOf(store.get(key)));
  assert.equal(store.fullReads, 2);
  assert.equal(cache.stats().invalidations, 1);

  // Shortened: the anchor (event 6) is gone.
  store.set(key, markers(1, 3));
  assert.deepEqual((await cache.listHistory(key)).map(historyEventId), [1, 2, 3]);
  assert.equal(store.fullReads, 3);
  assert.equal(cache.stats().invalidations, 2);

  // A gap after the anchor.
  store.set(key, [...markers(1, 3), markerEvent(5)]);
  assert.deepEqual((await cache.listHistory(key)).map(historyEventId), [1, 2, 3, 5]);
  assert.equal(store.fullReads, 4);
  assert.equal(cache.stats().invalidations, 3);
  // A History not numbered 1..n is returned as read but not cached.
  assert.deepEqual((await cache.listHistory(key)).map(historyEventId), [1, 2, 3, 5]);
  assert.equal(store.fullReads, 5);
  assert.equal(cache.stats().entries, 0);

  // Replaced by a longer History whose event at the anchor differs.
  store.set(key, markers(1, 3));
  await cache.listHistory(key);
  store.set(key, [markerEvent(1), markerEvent(2), markerEvent(3, 1_700_000_000_001), ...markers(4, 3)]);
  assert.deepEqual(bytesOf(await cache.listHistory(key)), bytesOf(store.get(key)));
  assert.equal(store.fullReads, 7);

  // Deleted: the run has no History any more.
  store.set(key, []);
  assert.deepEqual(await cache.listHistory(key), []);
  assert.equal(cache.stats().entries, 0);
});

test('least recently used Histories are evicted to stay under the byte limit', async () => {
  const store = new MemoryHistoryStore();
  const keys = ['a', 'b', 'c'].map(workflowId => workflowKey('namespace', workflowId));
  for (const key of keys) store.set(key, markers(1, 10));
  const runBytes = store.get(keys[0]!).reduce((sum, event) => sum + event.byteLength + HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES, 0);
  const cache = new HistoryReadCache(store, runBytes * 2 + Math.floor(runBytes / 2));
  const [a, b, c] = keys as [WorkflowKey, WorkflowKey, WorkflowKey];

  await cache.listHistory(a);
  await cache.listHistory(b);
  await cache.listHistory(a); // a is now the most recently used
  await cache.listHistory(c); // evicts b
  const afterFirstEviction = cache.stats();
  assert.deepEqual({ ...afterFirstEviction, bytes: undefined }, {
    entries: 2, bytes: undefined, hits: 1, misses: 3, invalidations: 0, evictions: 1,
  });
  assert.ok(afterFirstEviction.bytes >= runBytes * 2);
  assert.equal(store.fullReads, 3);
  await cache.listHistory(a);
  await cache.listHistory(c);
  assert.equal(store.fullReads, 3, 'a and c are still cached');
  await cache.listHistory(b);
  assert.equal(store.fullReads, 4, 'b was evicted');
  assert.equal(cache.stats().evictions, 2);
  assert.ok(cache.stats().bytes <= cache.maxBytes);

  // Growth counts too: a History that grows past what is left evicts the least recently used other run.
  store.append(b, markers(11, 10));
  assert.equal((await cache.listHistory(b)).length, 20);
  assert.equal(cache.stats().entries, 1);
  assert.ok(cache.stats().bytes <= cache.maxBytes);

  // A History larger than the whole limit is returned but never cached.
  const large = workflowKey('namespace', 'large');
  store.set(large, markers(1, 40));
  assert.equal((await cache.listHistory(large)).length, 40);
  assert.equal((await cache.listHistory(large)).length, 40);
  assert.equal(store.fullReads, 6);
  assert.ok(cache.stats().bytes <= cache.maxBytes);
});

test('a limit of 0 disables the cache', async () => {
  const store = new MemoryHistoryStore();
  const cache = new HistoryReadCache(store, 0);
  const key = workflowKey('namespace', 'disabled');
  store.set(key, markers(1, 3));
  assert.equal(cache.enabled, false);
  assert.deepEqual((await cache.listHistory(key)).map(historyEventId), [1, 2, 3]);
  store.append(key, markers(4, 1));
  assert.deepEqual((await cache.listHistory(key)).map(historyEventId), [1, 2, 3, 4]);
  assert.equal(store.fullReads, 2);
  assert.equal(store.pageReads.length, 0);
  assert.deepEqual(cache.stats(), { entries: 0, bytes: 0, hits: 0, misses: 0, invalidations: 0, evictions: 0 });
});

test('callers cannot change cached History through the arrays they receive', async () => {
  const store = new MemoryHistoryStore();
  const cache = new HistoryReadCache(store);
  const key = workflowKey('namespace', 'isolated');
  store.set(key, markers(1, 3));
  const expected = bytesOf(store.get(key));

  const first = await cache.listHistory(key);
  first.push(markerEvent(99));
  first.reverse();
  const second = await cache.listHistory(key);
  assert.notEqual(second, first);
  assert.deepEqual(bytesOf(second), expected);
  second.length = 0;
  const third = await cache.listHistory(key);
  assert.deepEqual(bytesOf(third), expected);
  third.splice(1, 1, historyEvent(2, EventType.EVENT_TYPE_TIMER_FIRED, 'timerFiredEventAttributes', { timerId: 't' }));

  store.append(key, markers(4, 2));
  const extended = await cache.listHistory(key);
  extended.sort(() => -1);
  assert.deepEqual(bytesOf(await cache.listHistory(key)), bytesOf(store.get(key)));
  assert.equal(store.fullReads, 1);
});

test('full and partial pages stay isolated when a frozen History catches up with the control summary', async () => {
  const store = new MemoryHistoryStore();
  const key = workflowKey('namespace', 'frozen-pages');
  const cache = new HistoryReadCache(Object.assign(store, {
    getWorkflowHistoryReadVersion: () => String(store.get(key).length + 1),
  }));
  store.set(key, markers(1, 512));
  const view = await cache.listHistoryView(key);
  assert.ok(Object.isFrozen(view));
  const mutable = await cache.listHistory(key);
  const page = await cache.listHistoryPage(key, 0, 1_000);
  assert.deepEqual(page, view);
  mutable.pop();
  page.reverse();
  assert.deepEqual(await cache.listHistoryPage(key, 0, 512), view);
  assert.deepEqual(await cache.listHistoryPage(key, 0, 256), view.slice(0, 256));
  assert.deepEqual(await cache.listHistoryPage(key, 256, 512), view.slice(256));
  assert.equal(store.pageReads.length, 0);

  store.append(key, markers(513, 2));
  await cache.workflowControlHistoryState(key, '');
  const extended = await cache.listHistoryPage(key, 0, 1_000);
  assert.equal(view.length, 512);
  assert.deepEqual(bytesOf(extended), bytesOf(store.get(key)));
  for (const event of extended.slice(512)) {
    assert.ok(Object.isFrozen(historyEventHeader(event)));
    assert.equal(historyEventHeader(event), historyEventHeader(event));
  }
  extended.length = 0;
  assert.equal((await cache.listHistoryView(key)).length, 514);
  assert.equal(store.fullReads, 1);
});

test('task snapshot accounting charges only references distinct from the cached event at each ID', async () => {
  const store = new MemoryHistoryStore();
  const key = workflowKey('namespace', 'snapshot-bytes');
  const cache = new HistoryReadCache(store);
  store.set(key, markers(1, 3));
  const view = await cache.listHistoryView(key);
  const transaction = { getWorkflowHistoryReadVersion: async () => '5' };
  const extra = markerEvent(4);
  await cache.rememberTaskStartHistory(key, transaction, [...view, extra], '5');
  const sharedBytes = cache.stats().bytes;
  const copy = Uint8Array.from(view[1]!);
  await cache.rememberTaskStartHistory(key, transaction, [view[0]!, copy, view[2]!, extra], '5');
  assert.equal(cache.stats().bytes - sharedBytes, copy.byteLength + HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES);
});
