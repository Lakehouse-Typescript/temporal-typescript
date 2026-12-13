import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { types } from 'cassandra-driver';
import { createFakeCassandra } from './support/cassandra-fake.js';

test('Cassandra fake learns partition keys from the production schema', async () => {
  const fake = await createFakeCassandra();
  assert.deepEqual(fake.tables.get('ts_task_queue_configs_by_namespace')?.partitionKey, ['namespace_id', 'task_queue']);
  assert.deepEqual(fake.tables.get('executions')?.partitionKey, ['shard_id']);
  assert.deepEqual(fake.tables.get('ts_schedules_due_by_namespace')?.clustering, ['next_action_time', 'schedule_id']);
});

test('Cassandra fake rejects conditional batches spanning tables or partitions', async () => {
  const fake = await createFakeCassandra();
  const namespaceId = randomUUID();
  const paused = (id: string, ns = namespaceId) => ({
    query: 'INSERT INTO ts_schedules_paused_by_namespace(namespace_id, paused, schedule_id) VALUES (?, ?, ?) IF NOT EXISTS',
    parameters: [ns, false, id],
  });
  await assert.rejects(fake.batch([paused('a'), paused('b', randomUUID())], fake.conditionalOptions()),
    /Batch with conditions cannot span multiple partitions/);
  await assert.rejects(fake.batch([paused('a'), {
    query: 'INSERT INTO ts_schedules_due_by_namespace(namespace_id, next_action_time, schedule_id) VALUES (?, ?, ?)',
    parameters: [namespaceId, 1n, 'a'],
  }], fake.conditionalOptions()), /Batch with conditions cannot span multiple tables/);
  const applied = await fake.batch([paused('a'), paused('b')], fake.conditionalOptions());
  assert.equal(applied.wasApplied(), true);
  assert.equal((await fake.batch([paused('a')], fake.conditionalOptions())).wasApplied(), false);
});

test('Cassandra fake restricts SELECT DISTINCT to complete partition keys and static columns', async () => {
  const fake = await createFakeCassandra();
  await assert.rejects(fake.execute('SELECT DISTINCT task_queue FROM ts_task_queue_configs_by_namespace'),
    /must request all the partition key columns/);
  await assert.rejects(fake.execute('SELECT DISTINCT task_queue FROM ts_worker_versioning_by_queue WHERE namespace_id = ?',
    [randomUUID()]), /only request partition key columns/);
  await fake.execute('SELECT DISTINCT namespace_id, task_queue FROM ts_task_queue_configs_by_namespace');
});

test('Cassandra fake flags ALLOW FILTERING and enforces primary key restriction rules', async () => {
  const strict = await createFakeCassandra();
  await assert.rejects(strict.execute(`SELECT query_id FROM ts_workflow_queries_by_id WHERE namespace_id = ? ALLOW FILTERING`,
    [randomUUID()]), /ALLOW FILTERING is rejected/);
  assert.equal(strict.flags.filter(flag => flag.startsWith('ALLOW_FILTERING')).length, 1);
  await assert.rejects(strict.execute('SELECT query_id FROM ts_workflow_queries_by_id WHERE namespace_id = ?', [randomUUID()]),
    /use ALLOW FILTERING/);
  await assert.rejects(strict.execute(`DELETE FROM ts_worker_versioning_projection_work WHERE bucket = ? AND namespace_id = ?`,
    [1, randomUUID()]), /cannot be restricted as preceding column "available_at" is not restricted/);
  const lenient = await createFakeCassandra({ rejectAllowFiltering: false });
  await lenient.execute('SELECT query_id FROM ts_workflow_queries_by_id WHERE namespace_id = ? ALLOW FILTERING', [randomUUID()]);
  assert.equal(lenient.flags.filter(flag => flag.startsWith('ALLOW_FILTERING')).length, 1);
});

test('Cassandra fake warns about and rejects large logged batches', async () => {
  const fake = await createFakeCassandra();
  const insert = (index: number, size: number) => ({
    query: 'INSERT INTO ts_custom_search_attributes_by_namespace(namespace_id, attributes_json, conflict_version) VALUES (?, ?, ?)',
    parameters: [randomUUID(), 'x'.repeat(size), BigInt(index)],
  });
  await fake.batch(Array.from({ length: 4 }, (_, index) => insert(index, 2_000)));
  assert.equal(fake.flags.filter(flag => flag.startsWith('BATCH_SIZE_WARN')).length, 1);
  await assert.rejects(fake.batch(Array.from({ length: 30 }, (_, index) => insert(index, 2_000))), /Batch too large/);
  await fake.batch(Array.from({ length: 30 }, (_, index) => insert(index, 2_000)), { logged: false });
});

test('Cassandra fake mirrors driver encoding and paging behaviour', async () => {
  const fake = await createFakeCassandra();
  const query = 'SELECT version FROM ts_workflow_update_admission_index_versions WHERE shard_id = ?';
  await assert.rejects(fake.execute(`INSERT INTO ts_workflow_update_admissions_by_shard(history_shard_id, namespace_id,
    workflow_id, run_id, update_id, admitted_event_id, admitted_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
  [1, randomUUID(), 'wf', randomUUID(), 'u', types.Long.fromNumber(3), 1n]), /expected BigInt/);
  await fake.execute(query, [1]);

  const namespaceId = randomUUID();
  for (let index = 0; index < 7; index++) {
    await fake.execute('INSERT INTO ts_schedules_due_by_namespace(namespace_id, next_action_time, schedule_id) VALUES (?, ?, ?)',
      [namespaceId, BigInt(index), `s${index}`]);
  }
  const select = 'SELECT schedule_id FROM ts_schedules_due_by_namespace WHERE namespace_id = ?';
  const first = await fake.execute(select, [namespaceId], { fetchSize: 3 });
  assert.equal(typeof first.pageState, 'string');
  await assert.rejects(fake.execute(select, [namespaceId], { fetchSize: 3, pageState: Buffer.from(first.pageState!) }),
    /Invalid value for the paging state/, 'utf8 bytes of the hex token are not the paging state');
  const ids: unknown[] = first.rows.map(row => row.schedule_id);
  let pageState: string | null = first.pageState;
  while (pageState) {
    const page = await fake.execute(select, [namespaceId], { fetchSize: 3, pageState: Buffer.from(pageState, 'hex') });
    ids.push(...page.rows.map(row => row.schedule_id));
    pageState = page.pageState;
  }
  assert.deepEqual(ids, ['s0', 's1', 's2', 's3', 's4', 's5', 's6']);
});
