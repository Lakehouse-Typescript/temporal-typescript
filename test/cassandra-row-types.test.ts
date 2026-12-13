import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import {
  CassandraRowType, assertCassandraRowTypesDistinct, cassandraForeignRowEncodings,
} from '../src/persistence/cassandra-row-types.js';
import {
  cassandraUuidText, copyCassandraBlob, parseCassandraUuid, requireCassandraShardId, requireSafeInteger,
} from '../src/persistence/cassandra-shared.js';
import { CassandraActivityMetadataStore } from '../src/persistence/cassandra-activity-metadata.js';
import { CassandraWorkflowQueryStore } from '../src/persistence/cassandra-workflow-queries.js';
import { createFakeHistoryRuntime, type FakeCassandraConnection } from './support/cassandra-fake.js';

const visibility = new Date(Date.UTC(2000, 0, 1));

async function insertExecutionsRow(
  fake: FakeCassandraConnection,
  type: number,
  key: { namespaceId: string; workflowId: string; runId: string },
  taskId: bigint,
  data: Buffer,
  encoding: string,
): Promise<void> {
  await fake.execute(`INSERT INTO executions(shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id,
    task_data, task_encoding) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
  [1, type, key.namespaceId, key.workflowId, key.runId, visibility, taskId, data, encoding]);
}

test('Cassandra row type registry keeps persisted values and rejects undistinguishable collisions', () => {
  assert.equal(CassandraRowType.workflowQueryOutbox, 1_000_000_004);
  assert.equal(CassandraRowType.activityPause, 1_000_000_004);
  assert.equal(CassandraRowType.workflowQueryState, 1_000_000_005);
  assert.equal(CassandraRowType.activityRequest, 1_000_000_005);
  assert.doesNotThrow(() => assertCassandraRowTypesDistinct());
  assert.throws(() => assertCassandraRowTypesDistinct({ a: 7, b: 7 }, {
    a: { keySpace: 'workflow', encodings: ['json'] },
    b: { keySpace: 'workflow', encodings: ['json'] },
  }), /shared by a and b/);
  assert.doesNotThrow(() => assertCassandraRowTypesDistinct({ a: 7, b: 7 }, {
    a: { keySpace: 'sentinel:1', encodings: [] },
    b: { keySpace: 'workflow', encodings: [] },
  }));
  assert.deepEqual([...cassandraForeignRowEncodings('activityPause')], ['json']);
  assert.deepEqual([...cassandraForeignRowEncodings('workflowQueryOutbox')], ['activity-pause-json']);
});

test('Cassandra Workflow Query outbox skips Activity pause rows that share its row type', async t => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const key = { namespaceId: randomUUID(), workflowId: 'wf', runId: randomUUID() };
    await insertExecutionsRow(fake, CassandraRowType.activityPause, key, 5n,
      Buffer.from(JSON.stringify({ paused: true })), 'activity-pause-json');
    const store = new CassandraWorkflowQueryStore(fake.connection);
    assert.deepEqual(await store.processShard(1, rangeId, 10), { processed: 0, failures: 0, scanned: 0 });
    assert.equal(fake.dump('executions').filter(row => row.type === CassandraRowType.activityPause).length, 1,
      'the Activity pause row is left untouched');

    // A malformed outbox row is counted as a failure and reported with a structured log line.
    await insertExecutionsRow(fake, CassandraRowType.workflowQueryOutbox, key, 9_000n, Buffer.from('not json'), 'json');
    const logged: string[] = [];
    t.mock.method(console, 'error', (line: string) => { logged.push(line); });
    assert.deepEqual(await store.processShard(1, rangeId, 10), { processed: 0, failures: 1, scanned: 1 });
    assert.equal(logged.length, 1);
    const entry = JSON.parse(logged[0]!) as Record<string, unknown>;
    assert.equal(entry.component, 'cassandra-workflow-query-outbox');
    assert.equal(entry.shardId, 1);
    assert.equal(entry.taskId, '9000');
    assert.ok(entry.error);
  } finally {
    await runtime.close();
  }
});

test('Cassandra Activity sidecar replication ignores Workflow Query rows that share its row types', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const key = { namespaceId: randomUUID(), workflowId: 'wf', runId: randomUUID() };
    await insertExecutionsRow(fake, CassandraRowType.workflowQueryOutbox, key, 9_000n, Buffer.from('{}'), 'json');
    const activities = new CassandraActivityMetadataStore(fake.connection, () => 1);
    const sidecars = await activities.listReplicationSidecarRows(key);
    assert.deepEqual(sidecars.activityPauseStates, []);
    const deletions = await activities.replicationSidecarDeletionStatements(key);
    assert.equal(deletions.some(statement => statement.parameters?.[1] === CassandraRowType.workflowQueryOutbox), false,
      'the Workflow Query outbox row is never deleted as an Activity pause row');
  } finally {
    await runtime.close();
  }
});

test('Cassandra shared validation helpers keep caller-specific messages', () => {
  const id = randomUUID();
  assert.equal(parseCassandraUuid(id, 'bad').toString(), id);
  assert.throws(() => parseCassandraUuid('nope', 'Cassandra Schedule namespace ID must be a UUID'),
    { name: 'TypeError', message: 'Cassandra Schedule namespace ID must be a UUID' });
  assert.equal(cassandraUuidText(parseCassandraUuid(id, 'bad'), 'bad'), id);
  assert.throws(() => cassandraUuidText(42, 'not a uuid'), /not a uuid/);
  const source = new Uint8Array([1, 2]);
  const copy = copyCassandraBlob(source, 'bad');
  assert.deepEqual(copy, source);
  assert.notEqual(copy, source);
  assert.throws(() => copyCassandraBlob('x', 'must be a blob'), /must be a blob/);
  assert.equal(requireSafeInteger(12n, 'range'), 12);
  assert.throws(() => requireSafeInteger(2n ** 60n, 'range'), { name: 'RangeError', message: 'range' });
  assert.throws(() => requireSafeInteger(null, 'range', 'missing'), { name: 'TypeError', message: 'missing' });
  assert.equal(requireCassandraShardId(1, 'shard'), 1);
  assert.throws(() => requireCassandraShardId(0, 'shard'), /shard/);
  assert.throws(() => requireCassandraShardId(2_147_483_648, 'shard'), /shard/);
});
