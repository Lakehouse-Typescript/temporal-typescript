/**
 * The per-run versioning search attribute fold cache (versioning-search-attribute-folds.ts): a store appending
 * events continues the run's cached fold instead of folding the whole History again, and falls back to the whole
 * History whenever the stored rows are not the cached batch, then the events appended since, then the new one.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { WorkflowKey } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import {
  workflowVersioningSearchAttributeNames,
  workflowVersioningSearchAttributesFromHistory,
} from '../src/history/workflow-versioning-search-attributes.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import {
  VersioningSearchAttributeFoldCache,
  type AppendedHistoryBatch,
  type StoredHistoryEvent,
} from '../src/persistence/versioning-search-attribute-folds.js';
import { historyContract, workflowKey, workflowStart } from './support/history-contract-fixtures.js';

const BASE_TIME = 1_700_000_000_000;
const LIMITS = { maximumSearchAttributeValueSizeBytes: 2_048, maximumAutoResetPoints: 20 };

function started(): Uint8Array {
  return historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
    workflowType: { name: 'fold-workflow' },
    taskQueue: { name: 'fold-queue' },
  }, BASE_TIME);
}

/** A workflow task completed by worker deployment version `orders:b<n>`, with binary checksum c<n mod 3>. */
function taskEvents(firstEventId: number, n: number, time = BASE_TIME + firstEventId * 1_000): Uint8Array[] {
  return [
    historyEvent(firstEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {
      taskQueue: { name: 'fold-queue' }, startToCloseTimeout: { seconds: 10 }, attempt: 1,
    }, time),
    historyEvent(firstEventId + 1, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
      scheduledEventId: firstEventId, workerVersion: { buildId: `b${n}`, useVersioning: true },
    }, time),
    historyEvent(firstEventId + 2, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 'workflowTaskCompletedEventAttributes', {
      scheduledEventId: firstEventId,
      startedEventId: firstEventId + 1,
      binaryChecksum: `c${n % 3}`,
      deploymentVersion: { deploymentName: 'orders', buildId: `b${n}` },
      versioningBehavior: n % 2 === 0 ? 2 : 1,
      workerVersion: { buildId: `b${n}`, useVersioning: true },
    }, time),
  ];
}

function rows(events: readonly Uint8Array[], firstEventId: number): StoredHistoryEvent[] {
  return events.map((eventData, index) => ({ eventId: firstEventId + index, eventData }));
}

const KEY: WorkflowKey = { namespaceId: 'n', workflowId: 'w', runId: 'r' };

/** A cache holding the fold over `history`, whose last batch is its events from `lastBatchFirstEventId` on. */
function cacheWith(history: Uint8Array[], lastBatchFirstEventId: number, cache = new VersioningSearchAttributeFoldCache()) {
  const batch = { firstEventId: lastBatchFirstEventId, events: history.slice(lastBatchFirstEventId - 1) };
  cache.foldWholeHistory(KEY, LIMITS, batch, rows(history, 1));
  return cache;
}

test('a batch that follows the cached one continues the cached fold and gives the whole-History result', () => {
  const history = [started(), ...taskEvents(2, 1)];
  const cache = cacheWith(history, 2);
  const next: AppendedHistoryBatch = { firstEventId: 5, events: taskEvents(5, 2) };
  assert.equal(cache.continuationStart(KEY, LIMITS, next), 2);
  const all = [...history, ...next.events];
  const continued = cache.continueFold(KEY, LIMITS, next, rows(all.slice(1), 2));
  assert.deepEqual(continued, workflowVersioningSearchAttributesFromHistory(all));
  assert.deepEqual(cache.stats(), { entries: 1, continued: 1, folded: 1 });
  // The cache now ends at the new batch.
  assert.equal(cache.continuationStart(KEY, LIMITS, { firstEventId: 8, events: taskEvents(8, 3) }), 5);
});

test('events appended between the cached batch and the new one are folded in', () => {
  // As the service appends them: the workflow task's Scheduled and Started events go in without the versioning
  // attributes being recomputed, then its Completed event is the next batch.
  const history = [started(), ...taskEvents(2, 1)];
  const cache = cacheWith(history, 2);
  const task = taskEvents(5, 2);
  const next: AppendedHistoryBatch = { firstEventId: 7, events: task.slice(2) };
  assert.equal(cache.continuationStart(KEY, LIMITS, next), 2);
  const all = [...history, ...task];
  assert.deepEqual(cache.continueFold(KEY, LIMITS, next, rows(all.slice(1), 2)), workflowVersioningSearchAttributesFromHistory(all));
  assert.deepEqual(cache.stats(), { entries: 1, continued: 1, folded: 1 });
  assert.equal(cache.continuationStart(KEY, LIMITS, { firstEventId: 10, events: taskEvents(10, 3).slice(2) }), 7,
    'the cache now holds only the new batch');
});

test('stored rows that are not the cached batch followed by the new one are rejected and the entry dropped', () => {
  const history = [started(), ...taskEvents(2, 1)];
  const next: AppendedHistoryBatch = { firstEventId: 5, events: taskEvents(5, 2) };
  const cases: Record<string, StoredHistoryEvent[]> = {
    'a rewritten cached event': rows([...taskEvents(2, 1, BASE_TIME + 99), ...next.events], 2),
    'a missing cached event': rows([...history.slice(2), ...next.events], 3),
    'an event after the batch': rows([...history.slice(1), ...next.events, ...taskEvents(8, 3)], 2),
    'a gap in the event IDs': [...rows(history.slice(1), 2), ...rows(next.events, 6)],
  };
  for (const [name, stored] of Object.entries(cases)) {
    const cache = cacheWith(history, 2);
    assert.equal(cache.continueFold(KEY, LIMITS, next, stored), undefined, name);
    assert.equal(cache.continuationStart(KEY, LIMITS, next), undefined, `${name}: the entry is dropped`);
  }
});

test('other limits, or a batch that overlaps the cached one, read the whole History', () => {
  const history = [started(), ...taskEvents(2, 1)];
  const cache = cacheWith(history, 2);
  assert.equal(cache.continuationStart(KEY, { ...LIMITS, maximumAutoResetPoints: 3 }, { firstEventId: 5, events: taskEvents(5, 2) }), undefined);
  assert.equal(cache.continuationStart(KEY, { ...LIMITS, maximumSearchAttributeValueSizeBytes: 100 }, { firstEventId: 5, events: taskEvents(5, 2) }), undefined);
  assert.equal(cache.continuationStart(KEY, LIMITS, { firstEventId: 4, events: taskEvents(4, 2) }), undefined);
  assert.equal(cache.continuationStart(KEY, LIMITS, { firstEventId: 6, events: taskEvents(6, 2) }), 2,
    'a later batch continues: the rows read from the cached batch on include the events in between');
  assert.equal(cache.continuationStart({ ...KEY, runId: 'other' }, LIMITS, { firstEventId: 5, events: taskEvents(5, 2) }), undefined);
});

test('a rolled-back batch appended again byte for byte continues correctly', () => {
  // The fold was cached for a batch whose transaction then rolled back; the same events were appended again.
  const history = [started(), ...taskEvents(2, 1)];
  const cache = cacheWith(history, 2);
  const next: AppendedHistoryBatch = { firstEventId: 5, events: taskEvents(5, 2) };
  const all = [...history, ...next.events];
  assert.deepEqual(cache.continueFold(KEY, LIMITS, next, rows(all.slice(1), 2)), workflowVersioningSearchAttributesFromHistory(all));
});

test('whole-History folds are cached only when the rows end with the batch', () => {
  const history = [started(), ...taskEvents(2, 1)];
  const cache = new VersioningSearchAttributeFoldCache();
  cache.foldWholeHistory(KEY, LIMITS, { firstEventId: 3, events: history.slice(1) }, rows(history, 1));
  assert.equal(cache.stats().entries, 0, 'the batch does not match the last rows');
  cache.foldWholeHistory(KEY, LIMITS, undefined, rows(history, 1));
  assert.equal(cache.stats().entries, 0, 'no batch');
  cache.foldWholeHistory(KEY, LIMITS, { firstEventId: 2, events: history.slice(1) }, rows(history, 1));
  assert.equal(cache.stats().entries, 1);
});

test('the cache keeps at most its configured number of runs, least recently used first out', () => {
  const history = [started(), ...taskEvents(2, 1)];
  const cache = new VersioningSearchAttributeFoldCache(2);
  for (const runId of ['a', 'b', 'c']) {
    cache.foldWholeHistory({ ...KEY, runId }, LIMITS, { firstEventId: 2, events: history.slice(1) }, rows(history, 1));
  }
  const next = { firstEventId: 5, events: taskEvents(5, 2) };
  assert.equal(cache.continuationStart({ ...KEY, runId: 'a' }, LIMITS, next), undefined);
  assert.equal(cache.continuationStart({ ...KEY, runId: 'b' }, LIMITS, next), 2);
  assert.equal(cache.continuationStart({ ...KEY, runId: 'c' }, LIMITS, next), 2);
  const disabled = new VersioningSearchAttributeFoldCache(0);
  disabled.foldWholeHistory(KEY, LIMITS, { firstEventId: 2, events: history.slice(1) }, rows(history, 1));
  assert.equal(disabled.stats().entries, 0);
  assert.throws(() => new VersioningSearchAttributeFoldCache(-1), RangeError);
});

const LIST_ATTRIBUTES = new Set(['BuildIds', 'BinaryChecksums', 'TemporalUsedWorkerDeploymentVersions']);

/**
 * The run's indexed versioning search attributes as its visibility snapshot reports them, in the shape
 * workflowVersioningSearchAttributesFromHistory returns. The snapshot lists each keyword-list value once.
 */
async function indexedVersioningAttributes(
  store: NativeAsyncEventStore | SQLiteEventStore, key: WorkflowKey,
): Promise<Record<string, unknown>> {
  const snapshot = await store.getWorkflowVisibilitySnapshot(key);
  assert.ok(snapshot);
  const indexed: Record<string, unknown> = {};
  for (const name of workflowVersioningSearchAttributeNames) {
    const values = snapshot.visibilitySearchAttributes.find(attribute => attribute.name === name)?.textValues ?? [];
    if (values.length) indexed[name] = LIST_ATTRIBUTES.has(name) ? values : values[0];
  }
  return indexed;
}

/** `attributes` with each list's repeated values dropped, as the visibility snapshot reports them. */
function asSnapshotReportsThem(attributes: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(attributes).map(([name, value]) =>
    [name, LIST_ATTRIBUTES.has(name) ? [...new Set(value as string[])] : value]));
}

historyContract('versioning search attributes indexed batch by batch equal a fold over the whole stored History', async ({ backend, store, namespace }) => {
  const key = workflowKey(namespace.id, 'versioning-fold');
  const start = workflowStart(key, { workflowType: 'fold-workflow', taskQueue: 'fold-queue' });
  assert.equal(await store.startWorkflow({ ...start, events: [started()] }), true);
  let nextEventId = 2;
  for (let n = 1; n <= 12; n++) {
    let events = taskEvents(nextEventId, n);
    if (n % 4 === 0) {
      events = [...events, historyEvent(nextEventId + 3, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
        'workflowExecutionOptionsUpdatedEventAttributes',
        n % 8 === 0 ? { unsetVersioningOverride: true }
          : { versioningOverride: { pinned: { behavior: 1, version: { deploymentName: 'orders', buildId: 'b0' } } } },
        BASE_TIME + nextEventId * 1_000)];
    }
    // As the service appends them: Scheduled and Started, then Completed (and any options update) as the next batch.
    await store.appendHistory(key, events.slice(0, 2));
    await store.appendHistory(key, events.slice(2));
    nextEventId += events.length;
    const expected = workflowVersioningSearchAttributesFromHistory(await store.listHistory(key));
    assert.deepEqual(await indexedVersioningAttributes(store, key), asSnapshotReportsThem({ ...expected }), `after task ${n}`);
  }
  if (backend !== 'sqlite') {
    // Every append after the start continued the cached fold (the SQLite store is checked below).
    const folds = (store as unknown as { visibility: { versioningFolds: VersioningSearchAttributeFoldCache } }).visibility.versioningFolds;
    assert.deepEqual(folds.stats(), { entries: 1, continued: 12, folded: 1 });
  }
});

test('sqlite: appends continue the cached fold, and a rewritten History is folded again in full', async () => {
  const sqlite = new SQLiteEventStore(':memory:', 'fold-cluster');
  try {
    const namespace = sqlite.ensureNamespace({
      id: 'fold-namespace', name: 'fold', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: BASE_TIME,
    });
    const key = workflowKey(namespace.id, 'versioning-fold');
    const internals = sqlite as unknown as {
      visibility: { versioningFolds: VersioningSearchAttributeFoldCache };
      db: { prepare(sql: string): { run(...values: unknown[]): unknown; all(...values: unknown[]): unknown[] } };
    };
    const folds = internals.visibility.versioningFolds;
    sqlite.startWorkflow({ ...workflowStart(key, { workflowType: 'fold-workflow', taskQueue: 'fold-queue' }), events: [started()] });
    let nextEventId = 2;
    for (let n = 1; n <= 5; n++) {
      const task = taskEvents(nextEventId, n);
      sqlite.appendHistory(key, task.slice(0, 2));
      sqlite.appendHistory(key, task.slice(2));
      nextEventId += 3;
    }
    // The start folded its one event; every append continued from the cache.
    assert.deepEqual(folds.stats(), { entries: 1, continued: 5, folded: 1 });

    // Rewrite the last completed task (as a replication or branch switch would) so it names another version.
    const rewritten = taskEvents(nextEventId - 3, 9)[2]!;
    internals.db.prepare(`UPDATE workflow_events SET event_data = ?
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
      .run(Buffer.from(rewritten), key.namespaceId, key.workflowId, key.runId, nextEventId - 1);
    sqlite.appendHistory(key, taskEvents(nextEventId, 6));
    assert.deepEqual(folds.stats(), { entries: 1, continued: 5, folded: 2 }, 'the rewritten batch forced a full fold');
    const expected = workflowVersioningSearchAttributesFromHistory(sqlite.listHistory(key));
    assert.deepEqual(expected.TemporalUsedWorkerDeploymentVersions,
      ['orders:b1', 'orders:b2', 'orders:b3', 'orders:b4', 'orders:b9', 'orders:b6']);
    // The stored rows, repeated values included, are exactly the whole-History fold.
    const stored = internals.db.prepare(`SELECT attribute_name, value_text FROM workflow_search_attribute_values
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY attribute_name, value_index`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<{ attribute_name: string; value_text: string }>;
    const indexed: Record<string, unknown> = {};
    for (const row of stored) {
      if (!(workflowVersioningSearchAttributeNames as readonly string[]).includes(row.attribute_name)) continue;
      if (LIST_ATTRIBUTES.has(row.attribute_name)) {
        indexed[row.attribute_name] = [...(indexed[row.attribute_name] as string[] | undefined ?? []), row.value_text];
      } else {
        indexed[row.attribute_name] = row.value_text;
      }
    }
    assert.deepEqual(indexed, { ...expected });
    assert.deepEqual(expected.BinaryChecksums, ['c1', 'c2', 'c0', 'c1', 'c0', 'c0']);
  } finally {
    sqlite.close();
  }
});

test('sqlite: clearing versioning attributes preserves other visibility values', async () => {
  const sqlite = new SQLiteEventStore(':memory:', 'fold-cluster');
  try {
    const namespace = sqlite.ensureNamespace({
      id: 'fold-namespace', name: 'fold', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: BASE_TIME,
    });
    const key = workflowKey(namespace.id, 'clear-versioning');
    sqlite.startWorkflow({ ...workflowStart(key), events: [started()] });
    sqlite.appendHistory(key, taskEvents(2, 1));
    assert.ok((await indexedVersioningAttributes(sqlite, key)).BuildIds);
    const db = (sqlite as unknown as {
      db: { prepare(sql: string): { run(...values: unknown[]): unknown } };
    }).db;
    const rewrite = db.prepare(`UPDATE workflow_events SET event_data = ?
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`);
    for (let eventId = 2; eventId <= 4; eventId++) {
      const event = historyEvent(eventId, EventType.EVENT_TYPE_MARKER_RECORDED,
        'markerRecordedEventAttributes', { markerName: 'replacement' }, BASE_TIME + eventId * 1_000);
      rewrite.run(Buffer.from(event), key.namespaceId, key.workflowId, key.runId, eventId);
    }
    sqlite.appendHistory(key, [historyEvent(5, EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
      'upsertWorkflowSearchAttributesEventAttributes', { searchAttributes: { indexedFields: {} } }, BASE_TIME + 5_000)]);
    assert.deepEqual(await indexedVersioningAttributes(sqlite, key), {});
    const snapshot = sqlite.getWorkflowVisibilitySnapshot(key);
    assert.equal(snapshot?.visibilitySearchAttributes.find(attribute => attribute.name === 'RootWorkflowId')?.textValues[0],
      key.workflowId);
    sqlite.appendHistory(key, taskEvents(6, 2));
    const expected = workflowVersioningSearchAttributesFromHistory(sqlite.listHistory(key));
    assert.deepEqual(await indexedVersioningAttributes(sqlite, key), asSnapshotReportsThem({ ...expected }));
  } finally {
    sqlite.close();
  }
});
