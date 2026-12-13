/**
 * The Cassandra History Matching outbox (`CassandraHistoryMatchingOutboxStore.processShard`) over the in-memory
 * Cassandra fake: a revision Matching rejected as invalid (`UndeliverableMatchingSnapshotError`) is retired, while any
 * other delivery failure is retried after its backoff.
 */
import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { UndeliverableMatchingSnapshotError, type MatchingTaskSnapshot } from '../src/domain.js';
import { CassandraHistoryMatchingOutboxStore } from '../src/persistence/cassandra-history-matching-outbox.js';
import { commitCassandraHistoryShardBatch } from '../src/persistence/cassandra-history-shards.js';
import { CassandraPrimaryHistoryRuntime } from '../src/persistence/cassandra-primary-history-runtime.js';
import { createFakeCassandra } from './support/cassandra-fake.js';

const SHARD = 1;

async function outboxWithOneTask(context: TestContext) {
  const fake = await createFakeCassandra();
  const runtime = new CassandraPrimaryHistoryRuntime(fake.connection, {
    coordinator: { historyShardCount: 1, serviceAddress: '127.0.0.1:1', ownerId: 'outbox-test-owner', leaseMs: 600_000 },
    namespaces: { localClusterName: 'outbox-local' },
  });
  await runtime.shardCoordinator.start();
  context.after(() => runtime.close());
  const rangeId = await runtime.shardCoordinator.ownedShardRangeId(SHARD);
  assert.ok(rangeId !== undefined, 'shard 1 is owned');
  const store = new CassandraHistoryMatchingOutboxStore(fake.connection);
  const snapshot = {
    id: 'task-1', revision: 1, temporalTaskId: '7', historyShardId: SHARD, state: 'queued', kind: 'activity',
    namespaceId: 'n', pollNamespaceId: 'n', workflowId: 'w', runId: 'r', taskQueue: 'q',
  } as unknown as MatchingTaskSnapshot;
  assert.equal(await commitCassandraHistoryShardBatch(fake.connection, SHARD, rangeId, store.statements(SHARD, [snapshot])), true);
  const deliveries: string[] = [];
  const process = (now: number, failure?: Error) => store.processShard(SHARD, rangeId, now, 10, async delivered => {
    deliveries.push(delivered.id);
    if (failure) throw failure;
  });
  return { process, deliveries };
}

function quietly<T>(run: () => Promise<T>): Promise<T> {
  const consoleError = console.error;
  console.error = () => undefined;
  return run().finally(() => { console.error = consoleError; });
}

test('a revision Matching rejected as invalid is retired, not retried', async t => {
  const { process, deliveries } = await outboxWithOneTask(t);
  const now = Date.now() + 1_000;
  const rejected = new UndeliverableMatchingSnapshotError(Object.assign(new Error('invalid task metadata'), { code: 3 }));
  const first = await quietly(() => process(now, rejected));
  assert.deepEqual([first.processed, first.failures], [0, 1]);
  const later = await process(now + 3_600_000);
  assert.deepEqual([later.processed, later.failures], [0, 0]);
  assert.deepEqual(deliveries, ['task-1'], 'delivered once, never again');
});

test('any other delivery failure is retried after its backoff', async t => {
  const { process, deliveries } = await outboxWithOneTask(t);
  const now = Date.now() + 1_000;
  const first = await quietly(() => process(now, new Error('14 UNAVAILABLE: no Matching owner')));
  assert.deepEqual([first.processed, first.failures], [0, 1]);
  const later = await process(now + 3_600_000);
  assert.deepEqual([later.processed, later.failures], [1, 0]);
  assert.deepEqual(deliveries, ['task-1', 'task-1']);
});
