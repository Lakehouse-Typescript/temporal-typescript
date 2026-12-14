/**
 * CassandraWorkflowVisibilityStore on the Cassandra fake, through the methods the primary History
 * runtime calls: the per-shard projection outbox (initialize / claim / retry / complete, fenced by
 * the shard range), Visibility document projection with its sticky-queue and sort indexes, paged
 * listing in every supported order, counts, archived sort indexes and the namespace / cluster
 * Search Attribute registries. Failure injection uses `fake.beforeExecute`.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import {
  HistoryShardOwnershipLostError,
  type WorkflowFilter,
  type WorkflowKey,
  type WorkflowListCursor,
  type WorkflowRecord,
} from '../src/domain.js';
import { activityArchetypeId, workflowArchetypeId } from '../src/chasm/archetypes.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { CassandraHistoryShardStore, commitCassandraHistoryShardBatch } from '../src/persistence/cassandra-history-shards.js';
import { CassandraRowType } from '../src/persistence/cassandra-row-types.js';
import type { CassandraStatement } from '../src/persistence/cassandra.js';
import type { CassandraDecodedWorkflowRecord } from '../src/persistence/cassandra-workflow-record-codec.js';
import {
  CassandraWorkflowVisibilityStore,
  WorkflowVisibilityHistoryDocumentBuilder,
  visibilitySortIndexKey,
  workflowVisibilitySearchAttributeConflictVersion,
  workflowVisibilitySortIndexBucket,
  type WorkflowVisibilitySortIndexCandidate,
} from '../src/persistence/cassandra-workflow-visibility.js';
import { workflowVisibilityDocument, type WorkflowVisibilityDocument } from '../src/persistence/workflow-visibility.js';
import { temporal } from '../src/temporal-proto.js';
import { createFakeCassandra, createFakeHistoryRuntime, type FakeCassandraConnection } from './support/cassandra-fake.js';

const { IndexedValueType } = temporal.api.enums.v1;
const KEYWORD = IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
const INT = IndexedValueType.INDEXED_VALUE_TYPE_INT;
const BOOL = IndexedValueType.INDEXED_VALUE_TYPE_BOOL;
const DATETIME = IndexedValueType.INDEXED_VALUE_TYPE_DATETIME;
const OUTBOX_WORKFLOW_ID = '__typescript_visibility_projection_outbox__';
const SORT_TABLE = 'ts_workflow_visibility_sort_by_attribute_bucket_v2';
const DOCUMENT_TABLE = 'ts_workflow_visibility_by_namespace_bucket';
const STICKY_TABLE = 'ts_workflow_sticky_queues_by_namespace_bucket';

type Runtime = Awaited<ReturnType<typeof createFakeHistoryRuntime>>['runtime'];

function runId(index: number): string {
  return `00000000-0000-4000-8000-${index.toString().padStart(12, '0')}`;
}

function record(namespaceId: string, workflowId: string, overrides: Partial<WorkflowRecord> = {}): WorkflowRecord {
  return {
    namespaceId,
    workflowId,
    runId: runId(1),
    workflowType: 'OrderWorkflow',
    taskQueue: 'orders',
    stickyTaskQueue: '',
    stickyScheduleToStartTimeoutMs: 0,
    status: 'running',
    nextEventId: 3,
    startTime: 1_000,
    closeTime: null,
    ...overrides,
  };
}

function closed(workflow: WorkflowRecord, closeTime: number, status: WorkflowRecord['status'] = 'completed'): WorkflowRecord {
  return { ...workflow, status, closeTime, nextEventId: workflow.nextEventId + 2, stateTransitionCount: 7 };
}

interface Attribute { name: string; type: number; value: string | number | boolean }

function document(workflow: WorkflowRecord, attributes: readonly Attribute[] = []): WorkflowVisibilityDocument {
  return workflowVisibilityDocument(workflow, attributes.map(attribute => ({
    attribute_name: attribute.name,
    attribute_type: attribute.type,
    value_index: 0,
    value_text: typeof attribute.value === 'string' ? attribute.value : null,
    text_token: null,
    number_value: typeof attribute.value === 'number' ? attribute.value : null,
    bool_value: typeof attribute.value === 'boolean' ? attribute.value : null,
  })));
}

test('Cassandra visibility snapshots omit internal history branch metadata', () => {
  const workflow: CassandraDecodedWorkflowRecord = {
    ...record(randomUUID(), 'visibility-snapshot'),
    currentHistoryBranchToken: Buffer.from('branch-token'),
    historyVersionHistories: {
      currentVersionHistoryIndex: 0,
      histories: [{
        branchToken: Buffer.from('branch-token'),
        items: [{ eventId: 1n, version: 2n }],
      }],
    },
  };
  const snapshot = new WorkflowVisibilityHistoryDocumentBuilder({}).build(workflow);

  assert.equal(Object.hasOwn(snapshot, 'currentHistoryBranchToken'), false);
  assert.equal(Object.hasOwn(snapshot, 'historyVersionHistories'), false);
  assert.doesNotThrow(() => JSON.stringify(snapshot));
});

function keyOf(value: WorkflowKey): WorkflowKey {
  return { namespaceId: value.namespaceId, workflowId: value.workflowId, runId: value.runId };
}

async function project(
  store: CassandraWorkflowVisibilityStore,
  revision: number,
  snapshot: WorkflowVisibilityDocument,
): Promise<void> {
  await store.projectVisibilitySnapshot(keyOf(snapshot), revision, snapshot);
}

async function documents(store: CassandraWorkflowVisibilityStore, namespaceId: string): Promise<WorkflowVisibilityDocument[]> {
  return (await store.listVisibilityDocuments(namespaceId))
    .sort((left, right) => left.workflowId.localeCompare(right.workflowId) || left.runId.localeCompare(right.runId));
}

function documentRows(fake: FakeCassandraConnection, namespaceId: string) {
  return fake.dump(DOCUMENT_TABLE).filter(row => String(row.namespace_id) === namespaceId).map(row => ({
    workflowId: String(row.workflow_id),
    revision: row.revision,
    deleted: row.deleted,
    hasDocument: row.document_json !== '',
  }));
}

function sortRows(fake: FakeCassandraConnection, namespaceId: string, attributeName: string, workflowId?: string, dataset = 0) {
  return fake.dump(SORT_TABLE)
    .filter(row => String(row.namespace_id) === namespaceId && row.attribute_name === attributeName &&
      Number(row.dataset) === dataset && (workflowId === undefined || row.workflow_id === workflowId))
    .map(row => ({ sortValue: String(row.sort_value), workflowId: String(row.workflow_id), revision: row.revision, deleted: row.deleted }))
    .sort((left, right) => left.sortValue.localeCompare(right.sortValue) || left.workflowId.localeCompare(right.workflowId));
}

function stickyRows(fake: FakeCassandraConnection, namespaceId: string) {
  return fake.dump(STICKY_TABLE).filter(row => String(row.namespace_id) === namespaceId).map(row => ({
    queueKind: Number(row.queue_kind),
    queueName: String(row.queue_name),
    workflowId: String(row.workflow_id),
    revision: row.revision,
    deleted: row.deleted,
  })).sort((left, right) => left.queueKind - right.queueKind || left.queueName.localeCompare(right.queueName));
}

async function listAll(
  store: CassandraWorkflowVisibilityStore,
  namespaceIds: readonly string[],
  filter: WorkflowFilter,
  pageSize: number,
  includeNamespaceTieBreaker = false,
): Promise<{ workflows: WorkflowVisibilityDocument[]; pageSizes: number[]; cursors: WorkflowListCursor[] }> {
  const workflows: WorkflowVisibilityDocument[] = [];
  const pageSizes: number[] = [];
  const cursors: WorkflowListCursor[] = [];
  let cursor: WorkflowListCursor | undefined;
  for (let page = 0; page < 100; page++) {
    const result = await store.listVisibilityDocumentsPage(namespaceIds, filter, pageSize, cursor, includeNamespaceTieBreaker);
    assert.equal(result.cursors.length, result.records.length);
    pageSizes.push(result.records.length);
    if (result.records.length === 0) return { workflows, pageSizes, cursors };
    workflows.push(...result.records);
    cursors.push(...result.cursors);
    cursor = result.cursors.at(-1);
  }
  throw new Error('paging did not terminate');
}

function names(workflows: readonly WorkflowVisibilityDocument[]): string[] {
  return workflows.map(workflow => workflow.workflowId);
}

/** Visibility outbox rows: the shard's sentinel lane (marker and legacy items), then the per-Workflow items. */
function isOutboxRow(row: Record<string, unknown>): boolean {
  return row.workflow_id === OUTBOX_WORKFLOW_ID || row.type === CassandraRowType.visibilityOutboxV2;
}

function outboxRows(fake: FakeCassandraConnection) {
  return fake.dump('executions').filter(isOutboxRow).map(row => ({
    taskId: row.task_id,
    payload: JSON.parse(Buffer.from(row.task_data as Uint8Array).toString('utf8')) as Record<string, unknown>,
  }));
}

async function shardHarness(t: TestContext): Promise<{
  fake: FakeCassandraConnection;
  runtime: Runtime;
  rangeId: bigint;
  store: CassandraWorkflowVisibilityStore;
  enqueue: (statement: CassandraStatement) => Promise<boolean>;
}> {
  const { fake, runtime } = await createFakeHistoryRuntime();
  t.after(() => runtime.close());
  const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
  return {
    fake,
    runtime,
    rangeId,
    store: new CassandraWorkflowVisibilityStore(fake.connection),
    enqueue: statement => commitCassandraHistoryShardBatch(fake.connection, 1, rangeId, [statement]),
  };
}

function outboxPayload(key: WorkflowKey, revision: number, availableAt: number, extra: Record<string, unknown> = {}) {
  return { formatVersion: 1, ...keyOf(key), revision, availableAt, attempts: 0, ...extra };
}

test('the projection outbox leases due items, reschedules retries and removes completed items', async t => {
  const { fake, rangeId, store, enqueue } = await shardHarness(t);
  const namespaceId = randomUUID();
  const a = { namespaceId, workflowId: 'wf-a', runId: runId(1) };
  const b = { namespaceId, workflowId: 'wf-b', runId: runId(2) };
  const c = { namespaceId, workflowId: 'wf-c', runId: runId(3) };
  assert.equal(await enqueue(store.outboxStatement(1, a, 1, 100)), true);
  assert.equal(await enqueue(store.outboxStatement(1, b, 2, 5_000)), true);
  assert.equal(await enqueue(store.outboxStatement(1, c, 3n, 100)), true);
  assert.equal(await enqueue(store.outboxStatement(1, c, 3, 100)), false, 'the same revision is queued once');

  await store.initializeShardOutbox(1, rangeId);
  const [marker, ...items] = outboxRows(fake);
  assert.equal(marker!.taskId, 0n);
  assert.equal(marker!.payload.kind, 'initialized');
  assert.deepEqual(items, [
    { taskId: 1n, payload: outboxPayload(a, 1, 100) },
    { taskId: 2n, payload: outboxPayload(b, 2, 5_000) },
    { taskId: 3n, payload: outboxPayload(c, 3, 100) },
  ]);

  const firstClaim = await store.claimShard(1, rangeId, 1_000, 500, 10);
  assert.deepEqual(firstClaim.items, [
    { ...a, revision: 1, attempts: 0, leaseUntil: 1_500 },
    { ...c, revision: 3, attempts: 0, leaseUntil: 1_500 },
  ]);
  assert.deepEqual(outboxRows(fake).map(row => row.payload.leaseUntil), [undefined, 1_500, undefined, 1_500]);
  assert.deepEqual((await store.claimShard(1, rangeId, 1_200, 500, 10)).items, [], 'leased items are not handed out twice');
  const reclaimed = await store.claimShard(1, rangeId, 1_600, 500, 10);
  assert.deepEqual(reclaimed.items, [
    { ...a, revision: 1, attempts: 0, leaseUntil: 2_100 },
    { ...c, revision: 3, attempts: 0, leaseUntil: 2_100 },
  ], 'an expired lease is claimable again');

  assert.equal(await store.retryProjection(1, rangeId, a, 1, reclaimed.items[0]!.leaseUntil, 3_000,
    `boom ${'x'.repeat(3_000)}`), true);
  const retried = outboxRows(fake).find(row => row.taskId === 1n)!.payload;
  assert.deepEqual({ ...retried, lastError: undefined }, outboxPayload(a, 1, 3_000, { attempts: 1, lastError: undefined }));
  assert.equal((retried.lastError as string).length, 2_000, 'the stored error is truncated');
  assert.equal(await store.retryProjection(1, rangeId, b, 1, 2_100, 3_000, 'wrong workflow'), false);
  assert.equal(await store.retryProjection(1, rangeId, a, 9, 2_100, 3_000, 'unknown revision'), false);

  assert.equal(await store.completeProjection(1, rangeId, b, 3, 2_100), false, 'completion checks the queued workflow');
  assert.equal(await store.completeProjection(1, rangeId, c, 3, reclaimed.items[1]!.leaseUntil), true);
  assert.equal(await store.completeProjection(1, rangeId, c, 3, reclaimed.items[1]!.leaseUntil), false, 'a completed item is gone');
  assert.deepEqual(outboxRows(fake).map(row => row.taskId), [0n, 1n, 2n]);

  assert.deepEqual((await store.claimShard(1, rangeId, 2_500, 500, 10)).items, [], 'the retry waits for its backoff');
  assert.deepEqual((await store.claimShard(1, rangeId, 5_000, 500, 1)).items,
    [{ ...a, revision: 1, attempts: 1, leaseUntil: 5_500 }],
    'the claim honours its limit');
  assert.deepEqual((await store.claimShard(1, rangeId, 5_000, 500, 10)).items,
    [{ ...b, revision: 2, attempts: 0, leaseUntil: 5_500 }]);
});

test('keyword sort keys follow Cassandra UTF-8 byte ordering for Unicode', () => {
  const privateBmp = visibilitySortIndexKey('\uE000', KEYWORD);
  const supplementary = visibilitySortIndexKey('\u{10000}', KEYWORD);
  assert.equal(privateBmp, 'v00000004:0ee8080');
  assert.equal(supplementary, 'v00000004:0f0908080');
  assert.ok(privateBmp < supplementary);
});

test('outbox writes from a stale shard owner are rejected while the new owner proceeds', async t => {
  const { fake, rangeId, store, enqueue } = await shardHarness(t);
  const namespaceId = randomUUID();
  const a = { namespaceId, workflowId: 'wf-a', runId: runId(1) };
  const b = { namespaceId, workflowId: 'wf-b', runId: runId(2) };
  await enqueue(store.outboxStatement(1, a, 1, 0));
  await enqueue(store.outboxStatement(1, b, 2, 0));
  await store.initializeShardOutbox(1, rangeId);
  const originalClaim = await store.claimShard(1, rangeId, 1_000, 100, 10);
  assert.equal(originalClaim.items.length, 2);
  const leaseUntil = originalClaim.items[0]!.leaseUntil;

  const shards = new CassandraHistoryShardStore(fake.connection);
  const info = (await shards.getShardInfo(1))!;
  const newRange = rangeId + 1n;
  await shards.updateShardInfo(1, rangeId, { ...info, rangeId: newRange });

  const before = outboxRows(fake);
  await assert.rejects(store.completeProjection(1, rangeId, a, 1, leaseUntil), HistoryShardOwnershipLostError);
  await assert.rejects(store.retryProjection(1, rangeId, a, 1, leaseUntil, 9_000, 'late'), HistoryShardOwnershipLostError);
  await assert.rejects(store.claimShard(1, rangeId, 5_000, 100, 10), HistoryShardOwnershipLostError);
  assert.deepEqual(outboxRows(fake), before, 'the stale owner changed nothing');

  const owner = new CassandraWorkflowVisibilityStore(fake.connection);
  await owner.initializeShardOutbox(1, newRange);
  assert.equal(await owner.completeProjection(1, newRange, a, 1, leaseUntil), true);
  assert.deepEqual((await owner.claimShard(1, newRange, 5_000, 100, 10)).items,
    [{ ...b, revision: 2, attempts: 0, leaseUntil: 5_100 }]);
});

test('outbox calls validate shard IDs, revisions, times and claim options', async t => {
  const { rangeId, store } = await shardHarness(t);
  const key = { namespaceId: randomUUID(), workflowId: 'wf', runId: runId(1) };
  assert.throws(() => store.outboxStatement(1, key, 0), {
    name: 'RangeError', message: 'Cassandra Visibility projection revision must be a positive safe integer',
  });
  assert.throws(() => store.outboxStatement(1, key, 1, -1), {
    name: 'RangeError', message: 'Cassandra Visibility projection availability time is invalid',
  });
  assert.throws(() => store.outboxStatement(1, { ...key, namespaceId: 'not-a-uuid' }, 1), {
    name: 'TypeError', message: 'Cassandra Search Attributes namespace ID must be a UUID',
  });
  await assert.rejects(store.initializeShardOutbox(0, rangeId), {
    name: 'RangeError', message: 'Cassandra Visibility projection shard ID must be a positive Cassandra int',
  });
  for (const [now, leaseMs, limit] of [[-1, 10, 1], [0, 0, 1], [0, 10, 0], [Number.MAX_SAFE_INTEGER, 10, 1], [0, 1.5, 1]]) {
    await assert.rejects(store.claimShard(1, rangeId, now!, leaseMs!, limit!), {
      name: 'RangeError', message: 'Cassandra Visibility projection claim options are invalid',
    });
  }
  await assert.rejects(store.retryProjection(1, rangeId, key, 1, 0, -5, 'x'), {
    name: 'RangeError', message: 'Cassandra Visibility projection retry time is invalid',
  });
  await assert.rejects(store.completeProjection(1, rangeId, key, 0, 0), RangeError);
});

test('a concurrent claim between reading and rewriting an outbox item makes the retry report a conflict', async t => {
  const { fake, rangeId, store, enqueue } = await shardHarness(t);
  const key = { namespaceId: randomUUID(), workflowId: 'wf-race', runId: runId(1) };
  await enqueue(store.outboxStatement(1, key, 1, 0));
  await store.initializeShardOutbox(1, rangeId);
  const originalClaim = (await store.claimShard(1, rangeId, 10, 1_000, 10)).items[0]!;
  const competitor = new CassandraWorkflowVisibilityStore(fake.connection);
  let raced = false;
  fake.beforeExecute = async query => {
    if (raced || !query.startsWith('BATCH#')) return;
    raced = true;
    assert.deepEqual((await competitor.claimShard(1, rangeId, 1_010, 1_000, 10)).items,
      [{ ...key, revision: 1, attempts: 0, leaseUntil: 2_010 }]);
  };
  try {
    assert.equal(await store.retryProjection(1, rangeId, key, 1, originalClaim.leaseUntil, 50, 'failed'), false);
  } finally {
    fake.beforeExecute = undefined;
  }
  assert.deepEqual(outboxRows(fake)[1]!.payload, outboxPayload(key, 1, 0, { leaseUntil: 2_010 }),
    'the competitor\'s lease survives and the retry did not apply');
});

test('a crash while claiming leaves the unclaimed items available and the leased one recoverable', async t => {
  const { fake, rangeId, store, enqueue } = await shardHarness(t);
  const namespaceId = randomUUID();
  const keys = [1, 2, 3].map(index => ({ namespaceId, workflowId: `wf-${index}`, runId: runId(index) }));
  for (const [index, key] of keys.entries()) await enqueue(store.outboxStatement(1, key, index + 1, 0));
  await store.initializeShardOutbox(1, rangeId);

  let batches = 0;
  fake.beforeExecute = query => {
    if (query.startsWith('BATCH#') && ++batches === 2) throw new Error('simulated crash');
  };
  await assert.rejects(store.claimShard(1, rangeId, 1_000, 500, 10), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.deepEqual(outboxRows(fake).slice(1).map(row => row.payload.leaseUntil), [1_500, undefined, undefined],
    'only the first lease was written');

  assert.deepEqual((await store.claimShard(1, rangeId, 1_000, 2_000, 10)).items.map(item => item.workflowId), ['wf-2', 'wf-3']);
  assert.deepEqual((await store.claimShard(1, rangeId, 1_600, 500, 10)).items.map(item => item.workflowId), ['wf-1'],
    'the item leased by the crashed claim is handed out once its lease expires');
});

async function startWorkflow(runtime: Runtime, namespaceId: string, workflowId: string): Promise<{ key: WorkflowKey; started: boolean }> {
  const key = { namespaceId, workflowId, runId: randomUUID() };
  const now = Date.now();
  const started = await runtime.startWorkflow({
    ...key, requestId: randomUUID(), workflowType: 'T', taskQueue: 'q', startedAt: now, taskScheduledEventId: 2,
    events: [
      historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
        workflowType: { name: 'T' }, taskQueue: { name: 'q' }, originalExecutionRunId: key.runId,
        firstExecutionRunId: key.runId, attempt: 1,
      }, now),
      historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {
        taskQueue: { name: 'q' }, attempt: 1,
      }, now),
    ],
  });
  return { key, started };
}

async function ensureNamespace(runtime: Runtime): Promise<string> {
  const namespace = await runtime.ensureNamespace({
    id: randomUUID(), name: `ns-${randomUUID()}`, description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: Date.now(),
  } as Parameters<Runtime['ensureNamespace']>[0]);
  return namespace.id;
}

async function deleteOutboxRows(fake: FakeCassandraConnection): Promise<void> {
  for (const row of fake.dump('executions').filter(isOutboxRow)) {
    await fake.execute(`DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND visibility_ts = ? AND task_id = ?`, [
      row.shard_id, row.type, row.namespace_id, row.workflow_id, row.run_id, row.visibility_ts, row.task_id,
    ]);
  }
}

test('initializeShardOutbox backfills workflows written before the outbox existed, once per shard range', async t => {
  const { fake, runtime, rangeId } = await shardHarness(t);
  const namespaceId = await ensureNamespace(runtime);
  const { key, started } = await startWorkflow(runtime, namespaceId, 'pre-outbox');
  assert.equal(started, true);
  await deleteOutboxRows(fake);

  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  let batches = 0;
  fake.beforeExecute = query => {
    if (query.startsWith('BATCH#') && ++batches === 2) throw new Error('simulated crash before the marker');
  };
  await assert.rejects(store.initializeShardOutbox(1, rangeId), /simulated crash before the marker/);
  fake.beforeExecute = undefined;
  assert.deepEqual(outboxRows(fake).map(row => [row.taskId, row.payload.workflowId ?? row.payload.kind]), [[1n, 'pre-outbox']],
    'the backfill is written, the marker is not');

  await store.initializeShardOutbox(1, rangeId);
  assert.deepEqual(outboxRows(fake).map(row => [row.taskId, row.payload.workflowId ?? row.payload.kind]), [
    [0n, 'initialized'], [1n, 'pre-outbox'],
  ], 're-running the backfill converges on one item per workflow');

  let mark = fake.statements.length;
  await store.initializeShardOutbox(1, rangeId);
  assert.equal(fake.statementsSince(mark).length, 0, 'an initialized shard range is remembered');
  mark = fake.statements.length;
  await new CassandraWorkflowVisibilityStore(fake.connection).initializeShardOutbox(1, rangeId);
  assert.deepEqual(fake.statementsSince(mark).map(record => record.conditional), [false], 'another instance only reads the marker');

  const claimNow = Date.now() + 1_000;
  assert.deepEqual((await store.claimShard(1, rangeId, claimNow, 100, 10)).items,
    [{ ...key, revision: 1, attempts: 0, leaseUntil: claimNow + 100 }]);
});

test('two workflows at the same record revision can both queue a Visibility projection on one shard', async t => {
  const { rangeId, store, enqueue } = await shardHarness(t);
  const namespaceId = randomUUID();
  const a = { namespaceId, workflowId: 'wf-a', runId: runId(1) };
  const b = { namespaceId, workflowId: 'wf-b', runId: runId(2) };
  assert.equal(await enqueue(store.outboxStatement(1, a, 1, 0)), true);
  assert.equal(await enqueue(store.outboxStatement(1, b, 1, 0)), true);
  await store.initializeShardOutbox(1, rangeId);
  assert.deepEqual((await store.claimShard(1, rangeId, 10, 1_000, 10)).items.map(item => item.workflowId).sort(),
    ['wf-a', 'wf-b']);
});

test('items queued in the legacy per-shard lane are still claimed, retried and completed', async t => {
  const { fake, rangeId, store, enqueue } = await shardHarness(t);
  const namespaceId = randomUUID();
  const legacy = { namespaceId, workflowId: 'wf-legacy', runId: runId(1) };
  const current = { namespaceId, workflowId: 'wf-current', runId: runId(2) };
  // Before items were keyed by Workflow, they shared the shard's sentinel lane, keyed by revision alone.
  await fake.execute(`INSERT INTO executions(shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id,
    task_data, task_encoding) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [1, CassandraRowType.visibilityOutbox,
    '10000000-a000-f000-f000-000000000000', OUTBOX_WORKFLOW_ID, '30000000-a000-f000-f000-000000000000',
    new Date(Date.UTC(2000, 0, 1)), 4n, Buffer.from(JSON.stringify(outboxPayload(legacy, 4, 0))), 'json']);
  assert.equal(await enqueue(store.outboxStatement(1, current, 4, 0)), true, 'the same revision of another workflow queues');
  await store.initializeShardOutbox(1, rangeId);
  const claim = await store.claimShard(1, rangeId, 10, 100, 10);
  assert.deepEqual(claim.items, [
    { ...legacy, revision: 4, attempts: 0, leaseUntil: 110 },
    { ...current, revision: 4, attempts: 0, leaseUntil: 110 },
  ], 'the legacy lane drains first');
  assert.equal(await store.completeProjection(1, rangeId, { ...legacy, workflowId: 'other' }, 4, 110), false);
  assert.equal(await store.retryProjection(1, rangeId, legacy, 4, claim.items[0]!.leaseUntil, 50, 'failed'), true);
  const retriedClaim = await store.claimShard(1, rangeId, 200, 100, 10);
  assert.deepEqual(retriedClaim.items, [
    { ...legacy, revision: 4, attempts: 1, leaseUntil: 300 },
    { ...current, revision: 4, attempts: 0, leaseUntil: 300 },
  ]);
  assert.equal(await store.completeProjection(1, rangeId, legacy, 4, retriedClaim.items[0]!.leaseUntil), true);
  assert.equal(await store.completeProjection(1, rangeId, current, 4, retriedClaim.items[1]!.leaseUntil), true);
  assert.deepEqual(outboxRows(fake).map(row => [row.taskId, row.payload.kind]), [[0n, 'initialized']]);
});

test('a second workflow starts on a shard while the first one\'s Visibility projection is pending', async t => {
  const { runtime } = await shardHarness(t);
  const namespaceId = await ensureNamespace(runtime);
  assert.equal((await startWorkflow(runtime, namespaceId, 'first')).started, true);
  assert.equal((await startWorkflow(runtime, namespaceId, 'second')).started, true);
});

test('projectVisibilitySnapshot keeps the newest revision, ignores stale ones and tombstones deletions', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const started = record(namespaceId, 'order-1', { startTime: 1_000 });
  const v1 = document(started);
  await project(store, 1, v1);
  assert.deepEqual(await documents(store, namespaceId), [v1]);

  const v3 = document(closed(started, 5_000));
  await project(store, 3, v3);
  assert.deepEqual(await documents(store, namespaceId), [v3]);
  await project(store, 2, document({ ...started, nextEventId: 4 }));
  assert.deepEqual(await documents(store, namespaceId), [v3], 'a late, older revision is ignored');
  assert.deepEqual(documentRows(fake, namespaceId), [{ workflowId: 'order-1', revision: 3n, deleted: false, hasDocument: true }]);

  await store.projectVisibilitySnapshot(keyOf(started), 4, undefined);
  assert.deepEqual(await documents(store, namespaceId), []);
  assert.deepEqual(documentRows(fake, namespaceId), [{ workflowId: 'order-1', revision: 4n, deleted: true, hasDocument: false }]);
  assert.deepEqual(sortRows(fake, namespaceId, 'CloseTime'), [
    { sortValue: visibilitySortIndexKey(5_000, DATETIME), workflowId: 'order-1', revision: 4n, deleted: true },
    { sortValue: 'g', workflowId: 'order-1', revision: 3n, deleted: true },
  ], 'sort entries of a deleted document are tombstoned (the open-time entry already was on close)');
  await project(store, 3, v3);
  assert.deepEqual(await documents(store, namespaceId), [], 'a stale snapshot does not resurrect a deleted workflow');

  const v5 = document({ ...started, nextEventId: 9 });
  await project(store, 5, v5);
  assert.deepEqual(await documents(store, namespaceId), [v5]);
  assert.deepEqual(names((await store.listVisibilityDocumentsPage([namespaceId], {}, 10)).records), ['order-1']);
  assert.deepEqual(sortRows(fake, namespaceId, 'CloseTime'), [
    { sortValue: visibilitySortIndexKey(5_000, DATETIME), workflowId: 'order-1', revision: 4n, deleted: true },
    { sortValue: 'g', workflowId: 'order-1', revision: 5n, deleted: false },
  ]);
});

test('projectVisibilitySnapshot rejects a snapshot for another key and invalid revisions', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const snapshot = document(record(namespaceId, 'order-1'));
  await assert.rejects(store.projectVisibilitySnapshot({ ...keyOf(snapshot), workflowId: 'other' }, 1, snapshot), {
    name: 'TypeError', message: 'Cassandra Workflow Visibility projection key does not match its snapshot',
  });
  await assert.rejects(store.projectVisibilitySnapshot({ ...keyOf(snapshot), runId: runId(2) }, 1, snapshot), TypeError);
  await assert.rejects(store.projectVisibilitySnapshot({ ...keyOf(snapshot), workflowId: '' }, 1, undefined), {
    name: 'TypeError', message: 'Cassandra Workflow Visibility projection key does not match its snapshot',
  });
  await assert.rejects(store.projectVisibilitySnapshot(keyOf(snapshot), 0, snapshot), RangeError);
  await assert.rejects(store.projectVisibilitySnapshot({ ...keyOf(snapshot), namespaceId: 'nope' }, 1, undefined), {
    name: 'TypeError', message: 'Cassandra Search Attributes namespace ID must be a UUID',
  });
  assert.deepEqual(fake.dump(DOCUMENT_TABLE), []);
});

test('listStickyQueueWorkflows follows a workflow onto, between and off sticky queues', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const onFirst = record(namespaceId, 'sticky-1', { stickyTaskQueue: 'host-1', stickyScheduleToStartTimeoutMs: 5_000 });
  await project(store, 1, document(onFirst));
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'host-1', true), [onFirst]);
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'orders', false), [onFirst]);
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'host-1', false), [], 'queue kinds are separate');
  const mark = fake.statements.length;
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, '', true), []);
  assert.equal(fake.statementsSince(mark).length, 0, 'an empty queue name is answered without reading');

  const onSecond = { ...onFirst, stickyTaskQueue: 'host-2', nextEventId: 7 };
  await project(store, 2, document(onSecond));
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'host-1', true), []);
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'host-2', true), [onSecond]);
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'orders', false), [onSecond]);

  await project(store, 3, document({ ...onSecond, stickyTaskQueue: '', nextEventId: 9 }));
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'host-2', true), []);
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'orders', false), [],
    'the normal queue entry only exists while the workflow is sticky');
  assert.deepEqual(stickyRows(fake, namespaceId), [
    { queueKind: 0, queueName: 'orders', workflowId: 'sticky-1', revision: 3n, deleted: true },
    { queueKind: 1, queueName: 'host-1', workflowId: 'sticky-1', revision: 2n, deleted: true },
    { queueKind: 1, queueName: 'host-2', workflowId: 'sticky-1', revision: 3n, deleted: true },
  ]);
});

async function seedDocument(fake: FakeCassandraConnection, snapshot: WorkflowVisibilityDocument, revision: bigint, bucket: number): Promise<void> {
  await fake.execute(`INSERT INTO ${DOCUMENT_TABLE}(namespace_id, bucket, workflow_id, run_id, revision, deleted, document_json)
    VALUES (?, ?, ?, ?, ?, ?, ?)`, [snapshot.namespaceId, bucket, snapshot.workflowId, snapshot.runId, revision, false,
    JSON.stringify(snapshot)]);
}

function visibilityBucket(key: WorkflowKey): number {
  const value = `${key.workflowId}\0${key.runId}`;
  let hash = 2_166_136_261;
  for (let index = 0; index < value.length; index += 1) hash = Math.imul(hash ^ value.charCodeAt(index), 16_777_619);
  return (hash >>> 0) % 64;
}

test('sticky-queue and sort indexes are rebuilt for documents that predate them', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const sticky = record(namespaceId, 'legacy-sticky', { stickyTaskQueue: 'host-9', startTime: 3_000, runId: runId(1) });
  const plain = record(namespaceId, 'legacy-plain', { startTime: 2_000, runId: runId(2) });
  await seedDocument(fake, document(sticky), 4n, visibilityBucket(sticky));
  await seedDocument(fake, document(plain), 2n, visibilityBucket(plain));

  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'host-9', true), [sticky]);
  assert.deepEqual(stickyRows(fake, namespaceId).map(row => [row.queueKind, row.queueName, row.revision, row.deleted]), [
    [0, 'orders', 0n, false], [1, 'host-9', 0n, false],
  ], 'backfilled entries carry revision 0 so any projection supersedes them');
  assert.deepEqual(fake.dump('ts_workflow_sticky_queue_index_state').map(row => [String(row.namespace_id), row.index_version]),
    [[namespaceId, 1]]);

  assert.deepEqual(names((await store.listVisibilityDocumentsPage([namespaceId], {}, 10)).records), ['legacy-sticky', 'legacy-plain']);
  assert.deepEqual(sortRows(fake, namespaceId, 'StartTime').map(row => [row.workflowId, row.revision]), [
    ['legacy-plain', 2n], ['legacy-sticky', 4n],
  ], 'sort entries are backfilled at the document revision');
  assert.deepEqual(fake.dump('ts_workflow_visibility_sort_index_state').map(row => [row.index_version, row.attribute_conflict_version]),
    [[4, workflowVisibilitySearchAttributeConflictVersion(0n, 0n)]]);

  await project(store, 5, document({ ...sticky, stickyTaskQueue: '' }));
  assert.deepEqual(await store.listStickyQueueWorkflows(namespaceId, 'host-9', true), []);
});

test('listVisibilityDocuments and counts read every page of a crowded document bucket', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const statuses: WorkflowRecord['status'][] = ['running', 'completed', 'failed'];
  let seeded = 0;
  for (let index = 0; seeded < 205; index++) {
    assert.ok(index < 100_000, 'found enough keys in the crowded bucket');
    const workflow = record(namespaceId, `crowded-${index}`, { runId: randomUUID(), startTime: index });
    if (visibilityBucket(workflow) !== 7) continue;
    const status = statuses[seeded % 3]!;
    await seedDocument(fake, document(status === 'running' ? workflow : closed(workflow, 10_000 + index, status)), 1n, 7);
    seeded++;
  }
  assert.equal((await store.listVisibilityDocuments(namespaceId)).length, 205);
  assert.equal(await store.countVisibilityDocuments([namespaceId], {}), 205);
  assert.deepEqual(await store.countVisibilityDocumentsByStatus([namespaceId], {}), [
    { status: 'completed', count: 68 }, { status: 'failed', count: 68 }, { status: 'running', count: 69 },
  ]);
});

test('listVisibilityDocumentsPage pages the default StartTime order across ties and crowded sort buckets', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const workflows: WorkflowRecord[] = [];
  let crowded = 0;
  for (let index = 0; workflows.length < 41; index++) {
    assert.ok(index < 100_000, 'found enough keys in the crowded sort bucket');
    const candidate = record(namespaceId, `wf-${String(index).padStart(4, '0')}`, { runId: randomUUID() });
    const inCrowdedBucket = workflowVisibilitySortIndexBucket(candidate) === 0;
    if (inCrowdedBucket ? crowded >= 34 : workflows.length - crowded >= 7) continue;
    if (inCrowdedBucket) crowded++;
    workflows.push({ ...candidate, startTime: 10_000 - Math.floor(workflows.length / 5) * 10 });
  }
  for (const workflow of workflows) await project(store, 1, document(workflow));
  const expected = [...workflows].sort((left, right) =>
    right.startTime - left.startTime || left.workflowId.localeCompare(right.workflowId)).map(workflow => workflow.workflowId);

  const { workflows: listed, pageSizes, cursors } = await listAll(store, [namespaceId], {}, 4);
  assert.deepEqual(names(listed), expected);
  assert.deepEqual(pageSizes, [...Array.from({ length: 10 }, () => 4), 1, 0]);
  assert.deepEqual(cursors[0], { sortValues: [listed[0]!.startTime, listed[0]!.workflowId, listed[0]!.runId] });

  assert.deepEqual(names((await store.listVisibilityDocumentsPage([namespaceId, namespaceId], {}, 50)).records), expected,
    'a repeated namespace is read once');
  assert.deepEqual(await store.listVisibilityDocumentsPage([], {}, 5), { records: [], cursors: [] });
  for (const pageSize of [0, 1_002, 1.5]) {
    await assert.rejects(store.listVisibilityDocumentsPage([namespaceId], {}, pageSize), {
      name: 'RangeError', message: 'Workflow visibility page size must be between 1 and 1001',
    });
  }
  await assert.rejects(store.listVisibilityDocumentsPage([namespaceId], {}, 5, { sortValues: [1, 'wf'] }), {
    name: 'TypeError', message: 'Workflow visibility cursor does not match the current sort order',
  });
});

test('ORDER BY custom Search Attributes pages through values with missing values last ascending and first descending', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  assert.equal(await store.addCustomSearchAttributes(namespaceId, {
    CustomIntField: INT, CustomKeywordField: KEYWORD, CustomBoolField: BOOL,
  }), true);
  const values: Array<[number | undefined, string | undefined, boolean | undefined]> = [
    [5, 'pear', true], [3, 'apple', false], [5, 'fig', undefined], [undefined, 'kiwi', true], [1, undefined, false],
    [9, 'apple', true], [undefined, undefined, undefined], [3, 'date', false], [7, 'banana', true],
  ];
  const snapshots = values.map(([integer, keyword, flag], index) => document(
    record(namespaceId, `sa-${index}`, { runId: runId(index + 1), startTime: 100 + index }),
    [
      ...(integer === undefined ? [] : [{ name: 'CustomIntField', type: INT, value: integer }]),
      ...(keyword === undefined ? [] : [{ name: 'CustomKeywordField', type: KEYWORD, value: keyword }]),
      ...(flag === undefined ? [] : [{ name: 'CustomBoolField', type: BOOL, value: flag }]),
    ],
  ));
  for (const snapshot of snapshots) await project(store, 1, snapshot);

  const ordered = async (attributeName: string, attributeType: number, direction: 'ASC' | 'DESC') =>
    names((await listAll(store, [namespaceId], { orderBy: [{ attributeName, attributeType, direction }] }, 2)).workflows);
  // Ties fall back to RunId (ascending), which follows the index here.
  assert.deepEqual(await ordered('CustomIntField', INT, 'ASC'), ['sa-4', 'sa-1', 'sa-7', 'sa-0', 'sa-2', 'sa-8', 'sa-5', 'sa-3', 'sa-6']);
  assert.deepEqual(await ordered('CustomIntField', INT, 'DESC'), ['sa-3', 'sa-6', 'sa-5', 'sa-8', 'sa-0', 'sa-2', 'sa-1', 'sa-7', 'sa-4']);
  assert.deepEqual(await ordered('CustomKeywordField', KEYWORD, 'ASC'), ['sa-1', 'sa-5', 'sa-8', 'sa-7', 'sa-2', 'sa-3', 'sa-0', 'sa-4', 'sa-6']);
  assert.deepEqual(await ordered('CustomBoolField', BOOL, 'DESC'), ['sa-2', 'sa-6', 'sa-0', 'sa-3', 'sa-5', 'sa-8', 'sa-1', 'sa-4', 'sa-7']);

  const page = await store.listVisibilityDocumentsPage([namespaceId], {
    orderBy: [{ attributeName: 'CustomIntField', attributeType: INT, direction: 'ASC' }],
  }, 1);
  assert.deepEqual(page.cursors, [{ sortValues: [1, runId(5), 'sa-4'] }], 'custom-order cursors end with RunId and WorkflowId');
});

test('ORDER BY keyword Search Attributes preserves UTF-8 ordering across pages', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  assert.equal(await store.addCustomSearchAttributes(namespaceId, { UnicodeKeyword: KEYWORD }), true);
  for (const [index, value] of ['\u{10000}', '\uE000'].entries()) {
    await project(store, 1, document(record(namespaceId, `unicode-${index}`, { runId: runId(index + 1) }), [
      { name: 'UnicodeKeyword', type: KEYWORD, value },
    ]));
  }
  const ordered = async (direction: 'ASC' | 'DESC') => names((await listAll(store, [namespaceId], {
    orderBy: [{ attributeName: 'UnicodeKeyword', attributeType: KEYWORD, direction }],
  }, 1)).workflows);
  assert.deepEqual(await ordered('ASC'), ['unicode-1', 'unicode-0']);
  assert.deepEqual(await ordered('DESC'), ['unicode-0', 'unicode-1']);
});

test('a query without ORDER BY lists open workflows first, then closed ones by close time, and follows a close', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const open = [100, 300, 200].map((startTime, index) => record(namespaceId, `open-${index}`, { startTime, runId: runId(index) }));
  const done = [1_000, 3_000, 2_000].map((closeTime, index) =>
    closed(record(namespaceId, `done-${index}`, { startTime: 10 + index, runId: runId(10 + index) }), closeTime));
  for (const workflow of [...open, ...done]) await project(store, 1, document(workflow));
  const filter: WorkflowFilter = { visibilityQuerySpecified: true };

  assert.deepEqual(names((await listAll(store, [namespaceId], filter, 2)).workflows),
    ['open-1', 'open-2', 'open-0', 'done-1', 'done-2', 'done-0']);
  const first = (await store.listVisibilityDocumentsPage([namespaceId], filter, 1)).cursors[0];
  assert.deepEqual(first, { sortValues: [null, 300, runId(1), 'open-1'] });

  await project(store, 2, document(closed(open[0]!, 4_000)));
  assert.deepEqual(names((await listAll(store, [namespaceId], filter, 2)).workflows),
    ['open-1', 'open-2', 'open-0', 'done-1', 'done-2', 'done-0'], 'open-0 moved from the open group to the newest close');
  assert.deepEqual(sortRows(fake, namespaceId, 'CloseTime', 'open-0'), [
    { sortValue: visibilitySortIndexKey(4_000, DATETIME), workflowId: 'open-0', revision: 2n, deleted: false },
    { sortValue: 'g', workflowId: 'open-0', revision: 2n, deleted: true },
  ]);
  assert.deepEqual(names((await listAll(store, [namespaceId], { ...filter, status: 'completed' }, 2)).workflows),
    ['open-0', 'done-1', 'done-2', 'done-0'], 'filters apply while paging the index');
  assert.deepEqual(names((await listAll(store, [namespaceId], { ...filter, openOnly: true }, 1)).workflows), ['open-1', 'open-2']);
});

test('cross-namespace pages break ties on namespace ID and need the longer cursor', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const [first, second] = [randomUUID(), randomUUID()].sort();
  const workflows = [first!, second!].flatMap((namespaceId, namespaceIndex) => [0, 1, 2].map(index =>
    record(namespaceId, `shared-${index}`, { startTime: 500, runId: runId(namespaceIndex * 10 + index) })));
  for (const workflow of workflows) await project(store, 1, document(workflow));

  const listed = await listAll(store, [second!, first!], {}, 4, true);
  assert.deepEqual(listed.workflows.map(workflow => `${workflow.namespaceId === first ? 'A' : 'B'}:${workflow.workflowId}`), [
    'A:shared-0', 'B:shared-0', 'A:shared-1', 'B:shared-1', 'A:shared-2', 'B:shared-2',
  ]);
  assert.deepEqual(listed.cursors[1], { sortValues: [500, 'shared-0', second, runId(10)] });
  await assert.rejects(store.listVisibilityDocumentsPage([first!], {}, 4, { sortValues: [500, 'shared-0', runId(0)] }, true),
    { name: 'TypeError', message: 'Workflow visibility cursor does not match the current sort order' });

  assert.equal(await store.countVisibilityDocuments([first!, second!, first!], {}), 6);
  assert.equal(await store.countVisibilityDocuments([first!], { workflowId: 'shared-1' }), 1);
});

test('counts group by status, by keyword value and by namespace division', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const other = randomUUID();
  const tier = (value: string) => [{ name: 'CustomKeywordField', type: KEYWORD, value }];
  await project(store, 1, document(record(namespaceId, 'a', { runId: runId(1) }), tier('gold')));
  await project(store, 1, document(closed(record(namespaceId, 'b', { runId: runId(2) }), 50), tier('silver')));
  await project(store, 1, document(closed(record(namespaceId, 'c', { runId: runId(3) }), 60, 'failed'), tier('gold')));
  await project(store, 1, document(record(namespaceId, 'd', { runId: runId(4), workflowType: '__temporal_standalone_activity__' })));
  await project(store, 1, document(record(other, 'e', { runId: runId(5) }), tier('bronze')));

  assert.equal(await store.countVisibilityDocuments([namespaceId], {}), 3, 'internal workflows are hidden by default');
  assert.equal(await store.countVisibilityDocuments([namespaceId], { includeInternal: true }), 4);
  assert.deepEqual(await store.countVisibilityDocumentsByStatus([namespaceId, other], {}), [
    { status: 'completed', count: 1 }, { status: 'failed', count: 1 }, { status: 'running', count: 2 },
  ]);
  assert.deepEqual(await store.countVisibilityDocumentsBySearchAttribute([namespaceId, other], {}, 'CustomKeywordField'), [
    { value: 'bronze', count: 1 }, { value: 'gold', count: 2 }, { value: 'silver', count: 1 },
  ]);
  assert.deepEqual(await store.countVisibilityDocumentsBySearchAttribute([namespaceId], { includeInternal: true },
    'TemporalNamespaceDivision'), [
    { value: String(workflowArchetypeId), count: 3 }, { value: String(activityArchetypeId), count: 1 },
  ].sort((left, right) => left.value < right.value ? -1 : 1));
  assert.deepEqual(await store.countVisibilityDocumentsByStatus([], {}), []);
});

test('archived sort indexes are projected at the History length and deleted on purge', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const customTypes = { CustomKeywordField: KEYWORD };
  assert.equal(await store.addCustomSearchAttributes(namespaceId, customTypes), true);
  const archived = [3_000, 1_000, 2_000].map((closeTime, index) => document(
    closed(record(namespaceId, `archived-${index}`, { runId: runId(index), nextEventId: 10 + index }), closeTime),
    [{ name: 'CustomKeywordField', type: KEYWORD, value: `v${index}` }],
  ));
  for (const snapshot of archived) await store.projectArchivedVisibilitySortIndex(keyOf(snapshot), snapshot, customTypes);
  assert.deepEqual(sortRows(fake, namespaceId, 'CustomKeywordField', undefined, 1).map(row => [row.workflowId, row.revision]), [
    ['archived-0', 12n], ['archived-1', 13n], ['archived-2', 14n],
  ]);
  assert.deepEqual(sortRows(fake, namespaceId, 'CloseTime'), [], 'archived entries live in their own dataset');

  const byWorkflow = new Map(archived.map(snapshot => [snapshot.workflowId, snapshot]));
  const reads: WorkflowVisibilitySortIndexCandidate[] = [];
  const list = (cursor?: WorkflowListCursor) => store.listIndexedVisibilityDocumentsPage(
    [namespaceId], { visibilityQuerySpecified: true }, 2, cursor, false, 1, async () => undefined,
    async candidate => {
      reads.push(candidate);
      return byWorkflow.get(candidate.workflowId);
    },
  );
  const firstPage = await list();
  assert.deepEqual(names(firstPage.records), ['archived-0', 'archived-2']);
  assert.deepEqual(names((await list(firstPage.cursors.at(-1))).records), ['archived-1']);
  assert.deepEqual(reads[0], {
    namespaceId, workflowId: 'archived-0', runId: runId(0), sortValue: visibilitySortIndexKey(3_000, DATETIME), revision: 12n,
    deleted: false,
  });

  await store.deleteArchivedVisibilitySortIndex(keyOf(archived[0]!), archived[0]!, customTypes);
  assert.deepEqual(fake.dump(SORT_TABLE).filter(row => row.workflow_id === 'archived-0'), []);
  assert.deepEqual(names((await list()).records), ['archived-2', 'archived-1']);
  await assert.rejects(store.projectArchivedVisibilitySortIndex({ ...keyOf(archived[1]!), workflowId: 'x' }, archived[1]!, customTypes),
    { name: 'TypeError', message: 'Cassandra archived Workflow Visibility index key does not match its snapshot' });
  await assert.rejects(store.deleteArchivedVisibilitySortIndex({ ...keyOf(archived[1]!), runId: runId(99) }, archived[1]!, customTypes),
    { name: 'TypeError', message: 'Cassandra archived Workflow Visibility index deletion key does not match its snapshot' });
  assert.deepEqual(names((await store.listVisibilityDocumentsPage([namespaceId], {}, 10)).records), [],
    'the live dataset is unaffected');
});

function plain(value: Record<string, number>): Record<string, number> {
  return { ...value };
}

function registry(fake: FakeCassandraConnection, table: string): Array<[string, unknown]> {
  return fake.dump(table).map(row => [String(row.attributes_json), row.conflict_version]);
}

test('a namespace Search Attribute registry is created once, rejects duplicates and validates entries', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const other = randomUUID();
  const table = 'ts_custom_search_attributes_by_namespace';
  assert.deepEqual(plain(await store.listNamespaceCustomSearchAttributes(namespaceId)), {});
  assert.equal(await store.removeCustomSearchAttributes(namespaceId, ['Missing']), false, 'nothing to remove');
  assert.equal(await store.addCustomSearchAttributes(namespaceId, {}), false);
  assert.equal(await store.removeCustomSearchAttributes(namespaceId, []), false);

  assert.equal(await store.addCustomSearchAttributes(namespaceId, { CustomKeywordField: KEYWORD, CustomBoolField: BOOL }), true);
  assert.deepEqual(registry(fake, table), [['{"CustomKeywordField":2,"CustomBoolField":5}', 1n]]);
  assert.deepEqual(plain(await store.listNamespaceCustomSearchAttributes(namespaceId)), {
    CustomKeywordField: KEYWORD, CustomBoolField: BOOL,
  });
  assert.equal(await store.addCustomSearchAttributes(namespaceId, { CustomKeywordField: INT }), false, 'names are unique');
  assert.equal(await store.addCustomSearchAttributes(namespaceId, { CustomIntField: INT, CustomBoolField: BOOL }), false,
    'a batch with any existing name adds nothing');
  assert.equal(await store.removeCustomSearchAttributes(namespaceId, ['CustomBoolField', 'Missing']), false,
    'removal is all or nothing');
  assert.deepEqual(registry(fake, table), [['{"CustomKeywordField":2,"CustomBoolField":5}', 1n]]);
  assert.deepEqual(plain(await store.listCustomSearchAttributes(other)), {}, 'registries are per namespace');
  assert.deepEqual(fake.dump('ts_workflow_visibility_sort_index_state').map(row => [row.index_version, row.attribute_conflict_version]),
    [[4, workflowVisibilitySearchAttributeConflictVersion(1n, 0n)]], 'registration brings the sort index to the registry version');

  for (const attributes of [{ ' Padded': KEYWORD }, { '': KEYWORD }, { Unspecified: 0 }, { Unknown: 99 }, { Fraction: 2.5 }]) {
    await assert.rejects(store.addCustomSearchAttributes(namespaceId, attributes), {
      name: 'TypeError', message: 'Cassandra Search Attribute names and indexed value types must be valid',
    });
  }
  await assert.rejects(store.addCustomSearchAttributes('not-a-uuid', { X: KEYWORD }), TypeError);
});

test('a namespace Search Attribute registry advances its conflict version on later adds and removes', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  assert.equal(await store.addCustomSearchAttributes(namespaceId, { CustomKeywordField: KEYWORD }), true);
  assert.equal(await store.addCustomSearchAttributes(namespaceId, { CustomIntField: INT }), true);
  assert.equal(await store.removeCustomSearchAttributes(namespaceId, ['CustomKeywordField']), true);
  assert.deepEqual(registry(fake, 'ts_custom_search_attributes_by_namespace'), [['{"CustomIntField":3}', 3n]]);
});

test('cluster Search Attributes are created locally and replaced only by newer replicated registries', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const table = 'ts_custom_search_attributes_by_cluster';
  const listed = async () => {
    const cluster = await store.listClusterCustomSearchAttributes();
    return { attributes: plain(cluster.attributes), conflictVersion: cluster.conflictVersion };
  };
  assert.deepEqual(await listed(), { attributes: {}, conflictVersion: 0 });
  assert.equal(await store.removeClusterCustomSearchAttributes(['ClusterKeyword']), false);
  assert.equal(await store.addClusterCustomSearchAttributes({}), false);
  assert.equal(await store.removeClusterCustomSearchAttributes([]), false);
  assert.equal(await store.addClusterCustomSearchAttributes({ ClusterKeyword: KEYWORD }), true);
  assert.equal(await store.addClusterCustomSearchAttributes({ ClusterKeyword: KEYWORD }), false);
  assert.deepEqual(await listed(), { attributes: { ClusterKeyword: KEYWORD }, conflictVersion: 1 });
  assert.equal(await store.removeClusterCustomSearchAttributes(['ClusterKeyword', 'Other']), false);

  await store.applyReplicatedClusterCustomSearchAttributes({ Replicated: KEYWORD }, 1);
  assert.deepEqual(await listed(), { attributes: { ClusterKeyword: KEYWORD }, conflictVersion: 1 },
    'an equal version is already applied');
  await store.applyReplicatedClusterCustomSearchAttributes({ Replicated: KEYWORD, ReplicatedInt: INT }, 7);
  assert.deepEqual(await listed(), { attributes: { Replicated: KEYWORD, ReplicatedInt: INT }, conflictVersion: 7 });
  await store.applyReplicatedClusterCustomSearchAttributes({ Stale: KEYWORD }, 3);
  assert.deepEqual(registry(fake, table), [['{"Replicated":2,"ReplicatedInt":3}', 7n]], 'an older registry is ignored');

  const fresh = await createFakeCassandra();
  const replica = new CassandraWorkflowVisibilityStore(fresh.connection);
  await replica.applyReplicatedClusterCustomSearchAttributes({ Replicated: KEYWORD }, 4);
  assert.deepEqual(registry(fresh, table), [['{"Replicated":2}', 4n]], 'a replica without a registry adopts the version');

  for (const version of [-1, 1.5, Number.NaN]) {
    await assert.rejects(store.applyReplicatedClusterCustomSearchAttributes({}, version), {
      name: 'TypeError', message: 'Replicated cluster Search Attributes conflict version is invalid',
    });
  }
  await assert.rejects(store.applyReplicatedClusterCustomSearchAttributes({ Bad: 42 }, 99), {
    name: 'TypeError', message: 'Replicated cluster Search Attributes contain an invalid entry',
  });
  await assert.rejects(store.addClusterCustomSearchAttributes({ 'trailing ': KEYWORD }), TypeError);
});

test('a cluster Search Attribute registry advances its conflict version on later local adds and removes', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  assert.equal(await store.addClusterCustomSearchAttributes({ ClusterKeyword: KEYWORD }), true);
  assert.equal(await store.removeClusterCustomSearchAttributes(['ClusterKeyword']), true);
  await store.applyReplicatedClusterCustomSearchAttributes({ Replicated: KEYWORD }, 7);
  assert.equal(await store.addClusterCustomSearchAttributes({ Local: BOOL }), true);
  assert.deepEqual(registry(fake, 'ts_custom_search_attributes_by_cluster'), [['{"Replicated":2,"Local":5}', 8n]]);
});

test('a cluster that replicated an empty registry can still add cluster Search Attributes', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  // A source cluster without a registry row replicates { attributes: {}, conflictVersion: 0 }.
  await store.applyReplicatedClusterCustomSearchAttributes({}, 0);
  assert.equal(await store.addClusterCustomSearchAttributes({ Local: KEYWORD }), true);
  assert.deepEqual((await store.listClusterCustomSearchAttributes()).conflictVersion, 1);
});

test('cluster-scoped Search Attributes are merged under namespace ones and drive the sort index', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  await store.addClusterCustomSearchAttributes({ ClusterIntField: INT, Shared: KEYWORD });
  await store.addCustomSearchAttributes(namespaceId, { Shared: INT });
  assert.deepEqual(plain(await store.listCustomSearchAttributes(namespaceId)), { Shared: INT }, 'not cluster scoped by default');
  store.setCustomSearchAttributesClusterScoped(true);
  assert.deepEqual(plain(await store.listCustomSearchAttributes(namespaceId)), { ClusterIntField: INT, Shared: INT },
    'the namespace definition wins');

  for (const [index, value] of [30, 10, 20].entries()) {
    await project(store, 1, document(record(namespaceId, `cluster-${index}`, { runId: runId(index) }),
      [{ name: 'ClusterIntField', type: INT, value }]));
  }
  const orderBy = [{ attributeName: 'ClusterIntField', attributeType: INT, direction: 'ASC' as const }];
  assert.deepEqual(names((await listAll(store, [namespaceId], { orderBy }, 2)).workflows), ['cluster-1', 'cluster-2', 'cluster-0']);
  assert.deepEqual(fake.dump('ts_workflow_visibility_sort_index_state').map(row => row.attribute_conflict_version),
    [workflowVisibilitySearchAttributeConflictVersion(1n, 1n)], 'the index version covers the cluster registry too');
});

test('a crash before the document row is updated is repaired by re-projecting the same revision', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  const running = record(namespaceId, 'crash-1', { startTime: 700 });
  const v1 = document(running);
  await project(store, 1, v1);
  const v2 = document(closed(running, 9_000));

  fake.beforeExecute = query => {
    if (/^\s*UPDATE ts_workflow_visibility_by_namespace_bucket/.test(query)) throw new Error('simulated crash');
  };
  await assert.rejects(project(store, 2, v2), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.deepEqual(await documents(store, namespaceId), [v1], 'the document row still holds revision 1');
  assert.deepEqual(names((await store.listVisibilityDocumentsPage([namespaceId], {}, 10)).records), ['crash-1'],
    'unchanged sort entries keep the workflow listed');
  assert.deepEqual(sortRows(fake, namespaceId, 'CloseTime'), [
    { sortValue: visibilitySortIndexKey(9_000, DATETIME), workflowId: 'crash-1', revision: 2n, deleted: false },
    { sortValue: 'g', workflowId: 'crash-1', revision: 2n, deleted: true },
  ], 'the sort index was already moved to revision 2');

  await project(store, 2, v2);
  assert.deepEqual(await documents(store, namespaceId), [v2]);
  assert.deepEqual(documentRows(fake, namespaceId), [{ workflowId: 'crash-1', revision: 2n, deleted: false, hasDocument: true }]);
  assert.deepEqual(names((await listAll(store, [namespaceId], { visibilityQuerySpecified: true }, 1)).workflows), ['crash-1']);
  assert.deepEqual(await store.countVisibilityDocumentsByStatus([namespaceId], {}), [{ status: 'completed', count: 1 }]);
});

test('a crash while indexing a newly registered attribute is finished by the next ordered listing', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraWorkflowVisibilityStore(fake.connection);
  const namespaceId = randomUUID();
  for (const [index, value] of ['m', 'z', 'a'].entries()) {
    await project(store, 1, document(record(namespaceId, `late-${index}`, { runId: runId(index) }),
      [{ name: 'LateKeyword', type: KEYWORD, value }]));
  }
  assert.deepEqual(sortRows(fake, namespaceId, 'LateKeyword'), [], 'unregistered attributes are not indexed');

  let failed = false;
  fake.beforeExecute = (query, parameters) => {
    if (!failed && query.includes(`INSERT INTO ${SORT_TABLE}`) && parameters[2] === 'LateKeyword') {
      failed = true;
      throw new Error('simulated crash');
    }
  };
  await assert.rejects(store.addCustomSearchAttributes(namespaceId, { LateKeyword: KEYWORD }), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.deepEqual(plain(await store.listNamespaceCustomSearchAttributes(namespaceId)), { LateKeyword: KEYWORD },
    'the registry change committed before the crash');
  assert.equal(await store.addCustomSearchAttributes(namespaceId, { LateKeyword: KEYWORD }), false);

  const orderBy = [{ attributeName: 'LateKeyword', attributeType: KEYWORD, direction: 'ASC' as const }];
  assert.deepEqual(names((await listAll(store, [namespaceId], { orderBy }, 2)).workflows), ['late-2', 'late-0', 'late-1']);
  assert.deepEqual(sortRows(fake, namespaceId, 'LateKeyword').map(row => [row.workflowId, row.deleted]), [
    ['late-2', false], ['late-0', false], ['late-1', false],
  ]);
});
