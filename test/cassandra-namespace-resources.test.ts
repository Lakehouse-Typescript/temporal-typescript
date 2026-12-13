import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { CassandraScheduleStore } from '../src/persistence/cassandra-schedules.js';
import { CassandraWorkflowQueryStore } from '../src/persistence/cassandra-workflow-queries.js';
import { createFakeHistoryRuntime, type FakeCassandraConnection } from './support/cassandra-fake.js';

type Runtime = Awaited<ReturnType<typeof createFakeHistoryRuntime>>['runtime'];
interface RuntimeInternals {
  deleteNamespaceScopedResources(namespaceId: string): Promise<void>;
  buildNamespaceReplicationSnapshot(namespaceId: string, markerSequence: number):
    Promise<{ snapshot: { namespaceResources: unknown } } | undefined>;
  applyNamespaceReplicationResources(namespaceId: string, value: unknown): Promise<void>;
}
const internals = (runtime: Runtime) => runtime as unknown as RuntimeInternals;

async function namespace(runtime: Runtime): Promise<string> {
  return (await runtime.ensureNamespace({
    id: randomUUID(), name: `ns-${randomUUID()}`, description: '', ownerEmail: '', retentionSeconds: 86_400,
    createdAt: Date.now(),
  } as Parameters<Runtime['ensureNamespace']>[0])).id;
}

function rowsFor(fake: FakeCassandraConnection, table: string, namespaceId: string): number {
  return fake.dump(table).filter(row => String(row.namespace_id) === namespaceId).length;
}

async function seedNamespace(fake: FakeCassandraConnection, runtime: Runtime, namespaceId: string): Promise<void> {
  for (const taskQueue of ['alpha', 'beta']) {
    await runtime.setTaskQueueConfig({ namespaceId, taskQueue, taskQueueType: 1, config: { taskQueue }, updatedAt: 1 });
    await runtime.setWorkerConfig({ namespaceId, resourceId: `resource-${taskQueue}`, workerInstanceKey: 'w1', config: {}, updatedAt: 1 });
  }
  await fake.execute(`INSERT INTO ts_workflow_sticky_queues_by_namespace_bucket(namespace_id, queue_kind, queue_name, bucket,
    workflow_id, run_id, revision, deleted, workflow_record_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
  [namespaceId, 1, 'sticky', 3, 'wf', randomUUID(), 1n, false, '{}']);
  await fake.execute(`INSERT INTO ts_worker_versioning_projection_work(bucket, available_at, namespace_id, task_queue, revision)
    VALUES (?, ?, ?, ?, ?)`, [5, 10n, namespaceId, 'alpha', 1n]);
  await new CassandraWorkflowQueryStore(fake.connection).create({
    key: { namespaceId, workflowId: 'wf', runId: randomUUID() }, historyShardId: 1, taskQueue: 'q',
    queryId: `query-${namespaceId}`, queryData: new Uint8Array([1]), expiresAt: 10, createdAt: 1, outboxTaskId: 7n,
  });
}

test('Cassandra namespace resource deletion uses only valid DISTINCT queries and keyed lookups', async () => {
  // rejectAllowFiltering (the default) makes any ALLOW FILTERING query fail the test.
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const deleted = await namespace(runtime);
    const kept = await namespace(runtime);
    await seedNamespace(fake, runtime, deleted);
    await seedNamespace(fake, runtime, kept);

    await internals(runtime).deleteNamespaceScopedResources(deleted);

    for (const table of [
      'ts_task_queue_configs_by_namespace', 'ts_worker_configs_by_resource',
      'ts_workflow_sticky_queues_by_namespace_bucket', 'ts_worker_versioning_projection_work',
      'ts_workflow_queries_by_id', 'ts_workflow_queries_by_workflow', 'ts_workflow_queries_by_namespace_bucket',
    ]) {
      assert.equal(rowsFor(fake, table, deleted), 0, `${table} rows of the deleted namespace remain`);
      assert.ok(rowsFor(fake, table, kept) > 0, `${table} rows of another namespace were removed`);
    }
    assert.deepEqual(fake.flags.filter(flag => flag.startsWith('ALLOW_FILTERING')), []);
  } finally {
    await runtime.close();
  }
});

test('Cassandra namespace replication snapshot and apply avoid ALLOW FILTERING and oversized batches', async () => {
  const source = await createFakeHistoryRuntime();
  const target = await createFakeHistoryRuntime();
  try {
    const namespaceId = await namespace(source.runtime);
    await seedNamespace(source.fake, source.runtime, namespaceId);
    const schedules = new CassandraScheduleStore(source.fake.connection);
    const memo = new Uint8Array(1_024).fill(7);
    for (let index = 0; index < 120; index++) {
      assert.equal(await schedules.createSchedule({
        namespaceId, scheduleId: `schedule-${String(index).padStart(3, '0')}`,
        scheduleData: temporal.api.schedule.v1.Schedule.encode({ state: { paused: index % 2 === 0 } }).finish(),
        infoData: new Uint8Array(), memoData: memo, searchAttributesData: new Uint8Array(),
        conflictToken: Buffer.from(`token-${index}`), nextScheduledTime: null, nextScheduledActionTime: null,
        nextActionTime: 1_000 + index, bufferedTime: null, bufferedScheduledTime: null, manualActionsData: '[]',
        actionCount: 0, createdAt: 1, updatedAt: 1,
      }), true);
    }

    const built = await internals(source.runtime).buildNamespaceReplicationSnapshot(namespaceId, 1);
    assert.ok(built);
    const resources = built.snapshot.namespaceResources as Record<string, unknown[]>;
    assert.equal(resources.schedules!.length, 120);
    assert.equal(resources.taskQueueConfigs!.length, 2);
    assert.equal(resources.workerConfigs!.length, 2);

    // More than 120 KiB of rows: the old 500-statement logged batch exceeded batch_size_fail_threshold.
    await internals(target.runtime).applyNamespaceReplicationResources(namespaceId, resources);
    assert.equal(rowsFor(target.fake, 'ts_schedules_by_namespace', namespaceId), 120);
    assert.equal(rowsFor(target.fake, 'ts_schedules_due_by_namespace', namespaceId), 120);
    assert.equal(rowsFor(target.fake, 'ts_task_queue_configs_by_namespace', namespaceId), 2);
    for (const fake of [source.fake, target.fake]) {
      assert.deepEqual(fake.flags.filter(flag => flag.startsWith('ALLOW_FILTERING') || flag.startsWith('BATCH_SIZE')), []);
    }
  } finally {
    await source.runtime.close();
    await target.runtime.close();
  }
});
