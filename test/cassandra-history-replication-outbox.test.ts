/**
 * Cassandra History replication outbox, snapshot receipts and task-queue user data sidecars
 * (`CassandraHistoryReplicationOutboxStore`) over the in-memory Cassandra fake. Shard ownership
 * comes from a real `CassandraPrimaryHistoryRuntime`; rows are written by the store's statement
 * builders committed through `commitCassandraHistoryShardBatch`, or by the runtime's own writers
 * (namespace replication markers, task-queue user data replication, inbound user data claims).
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { HistoryShardOwnershipLostError, type NewNamespace, type WorkflowKey } from '../src/domain.js';
import { commitCassandraHistoryShardBatch } from '../src/persistence/cassandra-history-shards.js';
import {
  CassandraHistoryReplicationOutboxStore,
  type CassandraReplicationSnapshotInput,
} from '../src/persistence/cassandra-history-replication-outbox.js';
import { CassandraPrimaryHistoryRuntime } from '../src/persistence/cassandra-primary-history-runtime.js';
import { CassandraRowType } from '../src/persistence/cassandra-row-types.js';
import type { CassandraStatement } from '../src/persistence/cassandra.js';
import { createFakeCassandra, type FakeCassandraConnection } from './support/cassandra-fake.js';

const LOCAL = 'outbox-local';
const BASE = 1_700_000_000_000;
const SENTINEL_NAMESPACE = '10000000-a000-f000-f000-000000000000';
const NAMESPACE_RUN = '00000000-0000-0000-0000-000000000000';

interface Harness {
  fake: FakeCassandraConnection;
  runtime: CassandraPrimaryHistoryRuntime;
  store: CassandraHistoryReplicationOutboxStore;
  shardCount: number;
  rangeId(shardId?: number): Promise<bigint>;
  commit(statements: CassandraStatement[], shardId?: number): Promise<boolean>;
}

async function harness(context: TestContext, shardCount = 1): Promise<Harness> {
  const fake = await createFakeCassandra();
  // The fake answers in microtasks, so a long loop of store calls never yields to the coordinator's
  // lease-renewal timer; a long lease keeps shard ownership independent of how slowly the test runs.
  const runtime = new CassandraPrimaryHistoryRuntime(fake.connection, {
    coordinator: {
      historyShardCount: shardCount, serviceAddress: '127.0.0.1:1', ownerId: 'outbox-test-owner', leaseMs: 600_000,
    },
    namespaces: { localClusterName: LOCAL },
  });
  await runtime.shardCoordinator.start();
  context.after(() => runtime.close());
  const rangeId = async (shardId = 1): Promise<bigint> => {
    const value = await runtime.shardCoordinator.ownedShardRangeId(shardId);
    assert.ok(value !== undefined, `shard ${shardId} is owned`);
    return value;
  };
  return {
    fake, runtime, store: new CassandraHistoryReplicationOutboxStore(fake.connection), shardCount, rangeId,
    commit: async (statements, shardId = 1) => commitCassandraHistoryShardBatch(fake.connection, shardId, await rangeId(shardId), statements),
  };
}

function namespace(id: string, options: { active?: string; clusters?: string[]; global?: boolean } = {}): NewNamespace {
  const clusters = options.clusters ?? [LOCAL];
  return {
    id,
    name: `outbox-${id}`,
    description: '',
    ownerEmail: '',
    retentionSeconds: 86_400,
    createdAt: BASE,
    isGlobalNamespace: options.global ?? true,
    failoverVersion: 1,
    replicationConfig: {
      activeClusterName: options.active ?? LOCAL,
      clusters: clusters.map(clusterName => ({ clusterName })),
    },
  };
}

function snapshotInput(namespaceId: string, workflowId: string, overrides: Partial<CassandraReplicationSnapshotInput> = {}):
CassandraReplicationSnapshotInput {
  return {
    peerClusterName: 'peer-a',
    namespaceId,
    workflowId,
    runId: '11111111-2222-4333-8444-555555555555',
    revision: 1,
    snapshotSequence: 1,
    snapshot: { workflowId },
    availableAt: BASE,
    ...overrides,
  };
}

interface OutboxRow {
  shardId: number;
  taskId: bigint;
  workflowId: string;
  peerClusterName: string;
  namespaceId: string;
  runId: string;
  revision: number;
  snapshotSequence: number;
  attempts: number;
  availableAt: number;
  leaseUntil: number;
  lastError?: string;
  snapshotJson: string;
}

function json(value: unknown): Record<string, unknown> {
  assert.ok(value instanceof Uint8Array, 'task_data is a blob');
  return JSON.parse(Buffer.from(value).toString('utf8')) as Record<string, unknown>;
}

function outboxRows(fake: FakeCassandraConnection): OutboxRow[] {
  return fake.dump('executions')
    .filter(row => Number(row.type) === CassandraRowType.replicationOutbox)
    .map(row => {
      assert.equal(String(row.namespace_id), SENTINEL_NAMESPACE);
      assert.equal(row.task_encoding, 'json');
      const payload = json(row.task_data);
      return {
        shardId: Number(row.shard_id),
        taskId: BigInt(row.task_id as bigint),
        workflowId: payload.workflowId as string,
        peerClusterName: payload.peerClusterName as string,
        namespaceId: payload.namespaceId as string,
        runId: payload.runId as string,
        revision: payload.revision as number,
        snapshotSequence: payload.snapshotSequence as number,
        attempts: payload.attempts as number,
        availableAt: payload.availableAt as number,
        leaseUntil: payload.leaseUntil as number,
        ...(typeof payload.lastError === 'string' ? { lastError: payload.lastError } : {}),
        snapshotJson: payload.snapshotJson as string,
      };
    });
}

function rowFor(fake: FakeCassandraConnection, workflowId: string): OutboxRow | undefined {
  return outboxRows(fake).find(row => row.workflowId === workflowId);
}

/** Inserts outbox rows on shard 1 with the store's statement builder, in shard-fenced batches of 20. */
async function insertRows(
  h: Harness,
  rows: Array<{ taskId: bigint; workflowId: string; availableAt?: number; namespaceId?: string; peer?: string }>,
  namespaceId: string,
): Promise<void> {
  for (let index = 0; index < rows.length; index += 20) {
    const statements = rows.slice(index, index + 20).map(row => h.store.insertStatement(1, row.taskId,
      snapshotInput(row.namespaceId ?? namespaceId, row.workflowId, {
        availableAt: row.availableAt ?? BASE, ...(row.peer ? { peerClusterName: row.peer } : {}),
      })));
    assert.equal(await h.commit(statements), true);
  }
}

function failNextBatch(fake: FakeCassandraConnection): void {
  fake.beforeExecute = query => {
    if (!query.startsWith('BATCH#')) return;
    fake.beforeExecute = undefined;
    throw new Error('simulated Cassandra crash');
  };
}

test('Cassandra replication outbox claims available rows in task order, leases them, and reclaims expired leases', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  await insertRows(h, [
    { taskId: 10n, workflowId: 'wf-10' },
    { taskId: 20n, workflowId: 'wf-20', availableAt: BASE + 500 },
    { taskId: 30n, workflowId: 'wf-30' },
    { taskId: 40n, workflowId: 'wf-40' },
  ], ns);
  const rangeId = await h.rangeId();
  const claim = async (now: number) => (await h.store.claim(1, rangeId, now, 1_000)).item;
  const owned = async () => rangeId;

  const first = await claim(BASE + 100);
  assert.deepEqual(first, {
    id: 1, peerClusterName: 'peer-a', namespaceId: ns, workflowId: 'wf-10', runId: '11111111-2222-4333-8444-555555555555',
    revision: 1, snapshotSequence: 1, attempts: 0, snapshotJson: JSON.stringify({ workflowId: 'wf-10' }),
    leaseUntil: BASE + 1_100,
  });
  assert.equal(rowFor(h.fake, 'wf-10')?.leaseUntil, BASE + 1_100, 'the claim is persisted as a lease');
  const second = await claim(BASE + 100);
  assert.deepEqual([second?.id, second?.workflowId], [2, 'wf-30'], 'rows that are not yet available are skipped');
  const third = await claim(BASE + 100);
  assert.deepEqual([third?.id, third?.workflowId], [3, 'wf-40']);
  assert.equal(await claim(BASE + 100), undefined);
  assert.equal(await claim(BASE + 100), undefined, 'leased rows are not claimed twice');

  const fourth = await claim(BASE + 600);
  assert.deepEqual([fourth?.id, fourth?.workflowId], [4, 'wf-20'], 'a row becomes claimable at its availability time');
  assert.equal(await h.store.complete(first!.id, first!.revision, first!.leaseUntil, owned), true);
  assert.equal(rowFor(h.fake, 'wf-10'), undefined, 'a completed row is deleted');
  assert.equal(await h.store.complete(first!.id, first!.revision, first!.leaseUntil, owned), false, 'a claim completes once');

  const reclaimed = await claim(BASE + 1_200);
  assert.deepEqual([reclaimed?.id, reclaimed?.workflowId, reclaimed?.attempts], [5, 'wf-30', 0],
    'an expired lease is claimed again');
  assert.equal(await h.store.complete(second!.id, second!.revision, second!.leaseUntil, owned), false,
    'the claim whose lease expired can no longer complete the row');
  assert.equal(await h.store.complete(reclaimed!.id, reclaimed!.revision, reclaimed!.leaseUntil, owned), true);
  assert.deepEqual(outboxRows(h.fake).map(row => [row.workflowId, row.leaseUntil]),
    [['wf-20', BASE + 1_600], ['wf-40', BASE + 1_100]]);
  await assert.rejects(h.store.claim(1, rangeId, BASE, 0), /lease duration must be positive/);
});

test('Cassandra replication outbox retry reschedules the row, counts the attempt and truncates the error', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  await insertRows(h, [{ taskId: 1n, workflowId: 'wf-retry' }], ns);
  const rangeId = await h.rangeId();
  const owned = async () => rangeId;
  const claimed = (await h.store.claim(1, rangeId, BASE, 60_000)).item;
  assert.ok(claimed);
  assert.equal(await h.store.retry(claimed.id, claimed.revision + 1, claimed.leaseUntil, BASE + 5_000, 'stale', owned), false,
    'a retry for another revision is ignored');
  assert.equal(await h.store.retry(claimed.id, claimed.revision, claimed.leaseUntil, BASE + 5_000, 'e'.repeat(2_500), owned), true,
    'the claim survives a retry with the wrong revision');
  const row = rowFor(h.fake, 'wf-retry');
  assert.deepEqual([row?.attempts, row?.availableAt, row?.leaseUntil, row?.lastError?.length], [1, BASE + 5_000, 0, 2_000]);
  assert.equal(await h.store.retry(claimed.id, claimed.revision, claimed.leaseUntil, BASE + 6_000, 'again', owned), false, 'a claim retries once');
  assert.equal((await h.store.claim(1, rangeId, BASE + 4_999, 1_000)).item, undefined);
  const again = (await h.store.claim(1, rangeId, BASE + 5_000, 1_000)).item;
  assert.deepEqual([again?.workflowId, again?.attempts], ['wf-retry', 1]);
  assert.equal(await h.store.retry(again!.id, again!.revision, again!.leaseUntil, BASE + 9_000, 'second', owned), true);
  assert.deepEqual([rowFor(h.fake, 'wf-retry')?.attempts, rowFor(h.fake, 'wf-retry')?.lastError], [2, 'second']);
});

test('Cassandra replication outbox drains many rows across 100-row scan windows in exact task order', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  const name = (index: number) => `wf-${index.toString().padStart(3, '0')}`;
  await insertRows(h, Array.from({ length: 250 }, (_, index) => ({ taskId: BigInt(index + 1), workflowId: name(index + 1) })), ns);
  const rangeId = await h.rangeId();
  const claimed: string[] = [];
  const ids: Array<{ id: number; revision: number; leaseUntil: number }> = [];
  for (let index = 0; index < 250; index += 1) {
    const item = (await h.store.claim(1, rangeId, BASE + 1, 60_000)).item;
    assert.ok(item, `claim ${index + 1}`);
    claimed.push(item.workflowId);
    ids.push({ id: item.id, revision: item.revision, leaseUntil: item.leaseUntil });
  }
  assert.deepEqual(claimed, Array.from({ length: 250 }, (_, index) => name(index + 1)));
  assert.equal((await h.store.claim(1, rangeId, BASE + 1, 60_000)).item, undefined);
  for (const item of ids) {
    assert.equal(await h.store.complete(item.id, item.revision, item.leaseUntil, async () => rangeId), true);
  }
  assert.deepEqual(outboxRows(h.fake), []);

  // A window full of rows that are not yet available is skipped one window per call.
  await insertRows(h, Array.from({ length: 150 }, (_, index) => ({
    taskId: BigInt(1_000 + index + 1), workflowId: name(index + 1), availableAt: index < 120 ? BASE + 10_000 : BASE,
  })), ns);
  const fresh = new CassandraHistoryReplicationOutboxStore(h.fake.connection);
  assert.equal((await fresh.claim(1, rangeId, BASE, 60_000)).item, undefined, 'the first call scans rows 1-100 and finds none due');
  const after: string[] = [];
  for (let item = (await fresh.claim(1, rangeId, BASE, 60_000)).item; item;
    item = (await fresh.claim(1, rangeId, BASE, 60_000)).item) {
    after.push(item.workflowId);
  }
  assert.deepEqual(after, Array.from({ length: 30 }, (_, index) => name(121 + index)));
  assert.equal((await fresh.claim(1, rangeId, BASE + 10_000, 60_000)).item?.workflowId, name(1),
    'the scan restarts from the first row after reaching the end');
});

test('Cassandra replication outbox survives crashes and lost shard ownership without losing or duplicating rows', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  await insertRows(h, [{ taskId: 1n, workflowId: 'wf-crash' }], ns);
  const rangeId = await h.rangeId();

  failNextBatch(h.fake);
  await assert.rejects(h.store.claim(1, rangeId, BASE, 1_000), /simulated Cassandra crash/);
  assert.equal(rowFor(h.fake, 'wf-crash')?.leaseUntil, 0, 'a lease that failed to commit leaves the row unleased');
  const claimed = (await h.store.claim(1, rangeId, BASE, 1_000)).item;
  assert.equal(claimed?.workflowId, 'wf-crash');

  await assert.rejects(h.store.complete(claimed!.id, claimed!.revision, claimed!.leaseUntil,
    async () => rangeId - 1n), HistoryShardOwnershipLostError);
  assert.equal(rowFor(h.fake, 'wf-crash')?.leaseUntil, BASE + 1_000, 'a fenced completion keeps the row');
  failNextBatch(h.fake);
  await assert.rejects(h.store.complete(claimed!.id, claimed!.revision, claimed!.leaseUntil,
    async () => rangeId), /simulated Cassandra crash/);
  assert.equal(rowFor(h.fake, 'wf-crash')?.leaseUntil, BASE + 1_000);
  assert.equal(await h.store.complete(claimed!.id, claimed!.revision, claimed!.leaseUntil, async () => rangeId), true,
    'the claim is kept across failed completions and completes on retry');
  assert.deepEqual(outboxRows(h.fake), []);

  // A worker that dies holding a lease: a restarted store waits for the lease to expire.
  await insertRows(h, [{ taskId: 2n, workflowId: 'wf-orphan' }], ns);
  const crashed = new CassandraHistoryReplicationOutboxStore(h.fake.connection);
  const orphan = (await crashed.claim(1, rangeId, BASE, 1_000)).item;
  assert.equal(orphan?.workflowId, 'wf-orphan');
  const restarted = new CassandraHistoryReplicationOutboxStore(h.fake.connection);
  assert.equal((await restarted.claim(1, rangeId, BASE + 999, 1_000)).item, undefined);
  const recovered = (await restarted.claim(1, rangeId, BASE + 1_000, 1_000)).item;
  assert.deepEqual([recovered?.id, recovered?.workflowId], [1, 'wf-orphan'], 'claim IDs are local to a store instance');
  assert.equal(await crashed.complete(orphan!.id, orphan!.revision, orphan!.leaseUntil, async () => rangeId), false);
  assert.equal(await restarted.complete(recovered!.id, recovered!.revision, recovered!.leaseUntil, async () => rangeId), true);
  assert.deepEqual(outboxRows(h.fake), []);

  // A claim fenced by a newer range ID does not lease anything.
  await insertRows(h, [{ taskId: 3n, workflowId: 'wf-fenced' }], ns);
  await assert.rejects(new CassandraHistoryReplicationOutboxStore(h.fake.connection).claim(1, rangeId - 1n, BASE, 1_000),
    HistoryShardOwnershipLostError);
  assert.equal(rowFor(h.fake, 'wf-fenced')?.leaseUntil, 0);
});

test('Cassandra namespace replication markers are written per peer and reported until drained', async t => {
  const h = await harness(t, 2);
  const ns = randomUUID();
  await h.runtime.ensureNamespace(namespace(ns, { clusters: [LOCAL, 'peer-b', 'peer-a'] }));
  const markers = outboxRows(h.fake);
  assert.deepEqual(markers.map(row => [row.peerClusterName, row.namespaceId, row.workflowId, row.runId, row.attempts]).sort(), [
    ['peer-a', ns, '__namespace__', NAMESPACE_RUN, 0],
    ['peer-b', ns, '__namespace__', NAMESPACE_RUN, 0],
  ]);
  assert.equal(new Set(markers.map(row => row.snapshotSequence)).size, 1, 'both peers get the same snapshot sequence');
  assert.equal(new Set(markers.map(row => row.shardId)).size, 1, 'one marker batch lands on one shard');
  assert.deepEqual(JSON.parse(markers[0]!.snapshotJson), { schemaVersion: 0, kind: 'namespace-marker', allowFailoverUpdate: false });

  const localOnly = randomUUID();
  await h.runtime.ensureNamespace(namespace(localOnly, { global: false, clusters: [LOCAL, 'peer-a'] }));
  assert.equal(outboxRows(h.fake).length, 2, 'local namespaces are not replicated');

  const other = randomUUID();
  await insertRows(h, [{ taskId: 9_000n, workflowId: 'wf-other', namespaceId: other }], other);
  assert.equal(await h.store.hasPendingNamespaceSnapshot(ns, 2), true);
  assert.equal(await h.store.hasPendingForNamespace(ns, 2), true);
  assert.equal(await h.store.hasPendingForNamespace(other, 2), true);
  assert.equal(await h.store.hasPendingNamespaceSnapshot(other, 2), false, 'workflow rows are not namespace snapshots');
  assert.equal(await h.store.hasPendingForNamespace(localOnly, 2), false);
  assert.equal(await h.runtime.hasPendingNamespaceSnapshot(ns), true);
  await assert.rejects(h.store.hasPendingForNamespace(ns, 0), /shard count is invalid/);

  // The runtime expands markers into namespace snapshots and silently discards rows of namespaces
  // that are unknown (or no longer replicated to that peer).
  const drained: string[] = [];
  for (let index = 0; index < 6; index += 1) {
    const item = await h.runtime.claimReplicationOutbox(Date.now() + 60_000, 60_000);
    if (!item) continue;
    assert.equal(item.namespaceId, ns);
    assert.equal(item.workflowId, '__namespace__');
    assert.notEqual(item.snapshotJson, markers[0]!.snapshotJson, 'the marker is expanded into a namespace snapshot');
    drained.push(item.peerClusterName);
    assert.equal(await h.runtime.completeReplicationOutbox(item.id, item.revision, item.leaseUntil), true);
  }
  assert.deepEqual(drained.sort(), ['peer-a', 'peer-b']);
  assert.equal(await h.store.hasPendingForNamespace(other, 2), false, 'the unknown namespace row was discarded');
  assert.equal(await h.store.hasPendingNamespaceSnapshot(ns, 2), false);
  assert.equal(await h.store.hasPendingForNamespace(ns, 2), false);
  assert.equal(await h.runtime.hasPendingNamespaceSnapshot(ns), false);
  assert.deepEqual(outboxRows(h.fake), []);
});

test('Cassandra replication snapshot receipts are created once and advanced only from the expected payload', async t => {
  const h = await harness(t);
  const key: WorkflowKey = { namespaceId: randomUUID(), workflowId: 'wf-receipt', runId: randomUUID() };
  assert.equal(await h.store.getSnapshotReceipt(1, key, 'cluster-b'), undefined);
  const first = { sourceClusterName: 'cluster-b', failoverVersion: 2, snapshotSequence: 5 };
  assert.equal(await h.commit([h.store.snapshotReceiptStatement(1, key, first)]), true);
  const stored = await h.store.getSnapshotReceipt(1, key, 'cluster-b');
  assert.deepEqual(stored?.receipt, first);
  assert.deepEqual(JSON.parse(stored!.payload.toString('utf8')), { formatVersion: 1, ...first });
  assert.equal(await h.commit([h.store.snapshotReceiptStatement(1, key, { ...first, snapshotSequence: 9 })]), false,
    'a second unconditional receipt is not applied');

  const second = { ...first, snapshotSequence: 6 };
  assert.equal(await h.commit([h.store.snapshotReceiptStatement(1, key, second, stored!.payload)]), true);
  assert.deepEqual((await h.store.getSnapshotReceipt(1, key, 'cluster-b'))?.receipt, second);
  assert.equal(await h.commit([h.store.snapshotReceiptStatement(1, key, { ...first, snapshotSequence: 7 }, stored!.payload)]), false,
    'an update from a stale payload is not applied');
  assert.deepEqual((await h.store.getSnapshotReceipt(1, key, 'cluster-b'))?.receipt, second);

  assert.equal(await h.store.getSnapshotReceipt(1, key, 'cluster-c'), undefined, 'receipts are kept per sender');
  assert.equal(await h.store.getSnapshotReceipt(1, { ...key, runId: randomUUID() }, 'cluster-b'), undefined);
  assert.throws(() => h.store.snapshotReceiptStatement(1, key, { ...first, failoverVersion: 0 }), /receipt is invalid/);
  assert.throws(() => h.store.snapshotReceiptStatement(1, key, { ...first, snapshotSequence: -1 }), /receipt is invalid/);
  assert.throws(() => h.store.snapshotReceiptStatement(1, key, { ...first, sourceClusterName: ' ' }), /sender must not be empty/);
});

test('Cassandra task queue user data source versions are conditional and gate outgoing replication', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  assert.equal(await h.store.getTaskQueueUserDataSourceVersion(1, ns, 'tq'), undefined);
  assert.equal(await h.commit([h.store.taskQueueUserDataSourceStatement(1, ns, 'tq', 3)]), true);
  const stored = await h.store.getTaskQueueUserDataSourceVersion(1, ns, 'tq');
  assert.equal(stored?.sourceVersion, 3);
  assert.equal(await h.commit([h.store.taskQueueUserDataSourceStatement(1, ns, 'tq', 4)]), false);
  assert.equal(await h.commit([h.store.taskQueueUserDataSourceStatement(1, ns, 'tq', 5, stored!.payload)]), true);
  assert.equal(await h.commit([h.store.taskQueueUserDataSourceStatement(1, ns, 'tq', 6, stored!.payload)]), false);
  assert.equal((await h.store.getTaskQueueUserDataSourceVersion(1, ns, 'tq'))?.sourceVersion, 5);
  assert.equal(await h.store.getTaskQueueUserDataSourceVersion(1, ns, 'other-tq'), undefined);
  assert.throws(() => h.store.taskQueueUserDataSourceStatement(1, ns, 'tq', -1), /source version is invalid/);
  assert.throws(() => h.store.taskQueueUserDataSourceStatement(1, ns, ' ', 1), /queue name must not be empty/);

  // The runtime only replicates newer source versions of active global namespaces.
  const global = randomUUID();
  await h.runtime.ensureNamespace(namespace(global));
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(global, 'tq', 2, 'AQID'), 'queued');
  assert.equal((await h.store.getTaskQueueUserDataSourceVersion(1, global, 'tq'))?.sourceVersion, 2);
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(global, 'tq', 2, 'AQID'), 'stale');
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(global, 'tq', 1, 'AQID'), 'stale');
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(global, 'tq', 7, 'BAUG'), 'queued');
  assert.equal((await h.store.getTaskQueueUserDataSourceVersion(1, global, 'tq'))?.sourceVersion, 7);
  assert.deepEqual(outboxRows(h.fake), [], 'a namespace without peers queues no snapshots');
  const local = randomUUID();
  await h.runtime.ensureNamespace(namespace(local, { global: false }));
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(local, 'tq', 1, 'AQID'), 'ignored');
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(randomUUID(), 'tq', 1, 'AQID'), 'ignored');
  const passive = randomUUID();
  await h.runtime.ensureNamespace(namespace(passive, { active: 'peer-a', clusters: [LOCAL, 'peer-a'] }));
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(passive, 'tq', 1, 'AQID'), 'deferred');
  assert.equal(await h.store.getTaskQueueUserDataSourceVersion(1, passive, 'tq'), undefined);
  await assert.rejects(h.runtime.queueTaskQueueUserDataReplication(global, 'tq', 8, 'not base64!'), /input is invalid/);
});

test('Cassandra task queue user data replication queues one snapshot per peer cluster', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  await h.runtime.ensureNamespace(namespace(ns, { clusters: [LOCAL, 'peer-a', 'peer-b'] }));
  const before = outboxRows(h.fake).length;
  assert.equal(await h.runtime.queueTaskQueueUserDataReplication(ns, 'tq', 1, 'AQID'), 'queued');
  const rows = outboxRows(h.fake).slice(before).filter(row => row.runId === 'tq');
  assert.deepEqual(rows.map(row => row.peerClusterName).sort(), ['peer-a', 'peer-b']);
  assert.equal((await h.store.getTaskQueueUserDataSourceVersion(1, ns, 'tq'))?.sourceVersion, 1);
});

test('Cassandra inbound task queue user data is versioned, claimed under a lease, retried and completed', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  assert.equal(await h.store.getInboundTaskQueueUserData(1, ns, 'tq-a'), undefined);
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataStatement(1, ns, 'tq-a', 'AQID', BASE)]), true);
  const first = await h.store.getInboundTaskQueueUserData(1, ns, 'tq-a');
  assert.deepEqual(first && { ...first, payload: undefined }, {
    namespaceId: ns, taskQueue: 'tq-a', revision: 1, dataBase64: 'AQID', attempts: 0, availableAt: BASE, leaseUntil: 0,
    payload: undefined,
  });
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataStatement(1, ns, 'tq-a', 'BAUG', BASE)]), false,
    'an unconditional write does not replace existing data');
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataStatement(1, ns, 'tq-a', 'BAUG', BASE + 5, first!.payload)]), true);
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataStatement(1, ns, 'tq-a', 'BwgJ', BASE + 6, first!.payload)]), false,
    'a write from a stale payload is rejected');
  const second = await h.store.getInboundTaskQueueUserData(1, ns, 'tq-a');
  assert.deepEqual([second?.revision, second?.dataBase64, second?.availableAt], [2, 'BAUG', BASE + 5]);
  assert.throws(() => h.store.inboundTaskQueueUserDataStatement(1, ns, 'tq-a', 'not base64!', BASE), /payload is invalid/);

  const claimed = await h.runtime.claimInboundTaskQueueUserDataReplicationOutbox(BASE + 10, 1_000, 10);
  assert.deepEqual(claimed, [{ namespaceId: ns, taskQueue: 'tq-a', revision: 2, dataBase64: 'BAUG', attempts: 0,
    leaseUntil: BASE + 1_010 }]);
  assert.equal((await h.store.getInboundTaskQueueUserData(1, ns, 'tq-a'))?.leaseUntil, BASE + 1_010);
  assert.deepEqual(await h.runtime.claimInboundTaskQueueUserDataReplicationOutbox(BASE + 20, 1_000, 10), [],
    'a leased row is not claimed again');
  assert.equal(await h.runtime.retryInboundTaskQueueUserDataReplicationOutbox(
    ns, 'tq-a', 1, claimed[0]!.leaseUntil, BASE + 3_000, 'old'), false);
  assert.equal(await h.runtime.retryInboundTaskQueueUserDataReplicationOutbox(
    ns, 'tq-a', 2, claimed[0]!.leaseUntil, BASE + 3_000, 'x'.repeat(2_100)), true);
  const retried = await h.store.getInboundTaskQueueUserData(1, ns, 'tq-a');
  assert.deepEqual([retried?.attempts, retried?.availableAt, retried?.leaseUntil, retried?.revision], [1, BASE + 3_000, 0, 2]);
  assert.equal((JSON.parse(retried!.payload.toString('utf8')) as { lastError: string }).lastError.length, 2_000);
  assert.deepEqual(await h.runtime.claimInboundTaskQueueUserDataReplicationOutbox(BASE + 2_999, 1_000, 10), []);
  const reclaimed = await h.runtime.claimInboundTaskQueueUserDataReplicationOutbox(BASE + 3_000, 1_000, 10);
  assert.deepEqual(reclaimed.map(item => [item.taskQueue, item.attempts]), [['tq-a', 1]]);
  assert.equal(await h.runtime.completeInboundTaskQueueUserDataReplicationOutbox(
    ns, 'tq-a', 1, reclaimed[0]!.leaseUntil), false);
  assert.equal(await h.runtime.completeInboundTaskQueueUserDataReplicationOutbox(
    ns, 'tq-a', 2, reclaimed[0]!.leaseUntil), true);
  assert.equal(await h.store.getInboundTaskQueueUserData(1, ns, 'tq-a'), undefined);
  assert.equal(await h.runtime.completeInboundTaskQueueUserDataReplicationOutbox(
    ns, 'tq-a', 2, reclaimed[0]!.leaseUntil), false);

  // Two claimers racing on the same snapshot: only the first lease applies.
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataStatement(1, ns, 'tq-b', 'AQID', BASE)]), true);
  const [item] = await h.store.listInboundTaskQueueUserData(1, BASE, 10);
  assert.ok(item);
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataLeaseStatement(1, item, BASE + 100)]), true);
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataLeaseStatement(1, item, BASE + 200)]), false);
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataCompleteStatement(1, item)]), false,
    'completing from the pre-lease payload is rejected');
  assert.equal((await h.store.getInboundTaskQueueUserData(1, ns, 'tq-b'))?.leaseUntil, BASE + 100);

  // A crash while leasing leaves the row claimable.
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataStatement(1, ns, 'tq-c', 'AQID', BASE)]), true);
  failNextBatch(h.fake);
  await assert.rejects(h.runtime.claimInboundTaskQueueUserDataReplicationOutbox(BASE + 50, 1_000, 10), /simulated Cassandra crash/);
  assert.equal((await h.store.getInboundTaskQueueUserData(1, ns, 'tq-c'))?.leaseUntil, 0);
  assert.deepEqual((await h.runtime.claimInboundTaskQueueUserDataReplicationOutbox(BASE + 50, 1_000, 10)).map(entry => entry.taskQueue),
    ['tq-c'], 'tq-b is still leased; tq-c is claimed after the crash');
  await assert.rejects(h.store.listInboundTaskQueueUserData(1, BASE, 0), /limit is invalid/);
});

test('Cassandra inbound task queue user data listing pages past rows that are not due and sorts by availability', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  const queue = (index: number) => `tq-${index.toString().padStart(3, '0')}`;
  const statements = Array.from({ length: 520 }, (_, index) => h.store.inboundTaskQueueUserDataStatement(
    1, ns, queue(index), 'AQID', index < 500 ? BASE + 100_000 : BASE + (519 - index),
  ));
  for (let index = 0; index < statements.length; index += 20) assert.equal(await h.commit(statements.slice(index, index + 20)), true);
  const due = await h.store.listInboundTaskQueueUserData(1, BASE + 1_000, 50);
  assert.deepEqual(due.map(item => item.taskQueue), Array.from({ length: 20 }, (_, index) => queue(519 - index)),
    'the 20 due rows sit on the second 500-row page');
  assert.deepEqual((await h.store.listInboundTaskQueueUserData(1, BASE + 1_000, 3)).map(item => item.taskQueue),
    [queue(519), queue(518), queue(517)]);
  assert.equal((await h.store.listInboundTaskQueueUserData(1, BASE + 100_000, 10_000)).length, 500, 'a listing returns at most 500 rows');
  assert.equal(await h.commit([h.store.inboundTaskQueueUserDataLeaseStatement(1, due[0]!, BASE + 5_000)]), true);
  assert.deepEqual((await h.store.listInboundTaskQueueUserData(1, BASE + 1_000, 2)).map(item => item.taskQueue),
    [queue(518), queue(517)], 'leased rows are not listed');
  assert.equal((await h.store.listInboundTaskQueueUserData(1, BASE + 5_000, 1))[0]?.taskQueue, queue(519),
    'an expired lease is listed again');
});

test('Cassandra inbound task queue user data listing returns the earliest-due rows across pages', async t => {
  const h = await harness(t);
  const ns = randomUUID();
  const queue = (index: number) => `tq-${index.toString().padStart(3, '0')}`;
  const statements = Array.from({ length: 520 }, (_, index) =>
    h.store.inboundTaskQueueUserDataStatement(1, ns, queue(index), 'AQID', BASE + (519 - index)));
  for (let index = 0; index < statements.length; index += 20) assert.equal(await h.commit(statements.slice(index, index + 20)), true);
  assert.deepEqual((await h.store.listInboundTaskQueueUserData(1, BASE + 1_000, 3)).map(item => item.taskQueue),
    [queue(519), queue(518), queue(517)]);
});
