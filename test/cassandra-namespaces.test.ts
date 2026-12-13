import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { CassandraNamespaceStore } from '../src/persistence/cassandra-namespaces.js';
import { createFakeCassandra, createFakeHistoryRuntime, type FakeCassandraConnection } from './support/cassandra-fake.js';

function lwtFindings(fake: FakeCassandraConnection): string[] {
  return fake.flags.filter(flag => flag.startsWith('MIXED_LWT') || flag.startsWith('LWT_DEFAULT_SERIAL'));
}

test('Cassandra namespace lifecycle writes are all conditional and use LOCAL_SERIAL', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraNamespaceStore(fake.connection);
  const created = await store.ensureNamespace({
    id: randomUUID(), name: 'orders', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: Date.now(),
  } as Parameters<CassandraNamespaceStore['ensureNamespace']>[0]);
  assert.equal(await store.deleteNamespace(created.id, 'orders-deleted', 0), true);
  assert.equal(await store.markNamespaceResourcesDeleted(created.id, 0), true);
  assert.equal((await store.getNamespaceDeletionLifecycle(created.id))?.resourcesDeleted, true);
  assert.equal(await store.finalizeNamespaceDeletion(created.id, 1), true);
  assert.equal(await store.getNamespaceDeletionLifecycle(created.id), undefined);
  assert.equal(fake.dump('ts_namespace_metadata').some(row => String(row.namespace_id) === created.id), false);
  assert.deepEqual(lwtFindings(fake), []);
  for (const record of fake.statements.filter(item => item.conditional)) {
    assert.ok(record.serialConsistency !== undefined, `LWT without serial consistency: ${record.query}`);
  }
});

test('Cassandra replicated namespace lifecycle is upserted with lightweight transactions', async () => {
  const record = await new CassandraNamespaceStore((await createFakeCassandra()).connection).ensureNamespace({
    id: randomUUID(), name: 'replicated', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: Date.now(),
  } as Parameters<CassandraNamespaceStore['ensureNamespace']>[0]);
  const fake = await createFakeCassandra();
  const target = new CassandraNamespaceStore(fake.connection);
  const deleted = { ...record, state: 3, name: 'replicated-deleted' };
  // First application inserts the lifecycle row (IF NOT EXISTS), the second updates it (IF EXISTS).
  for (const resourcesDeleted of [false, true]) {
    await target.applyReplicatedNamespaceSnapshot(deleted, {
      namespace_id: record.id, delete_delay_ms: 5, resources_deleted: resourcesDeleted, delete_after: 10,
      original_name: 'replicated', temporary_name: 'replicated-deleted',
    });
    assert.equal((await target.getNamespaceDeletionLifecycle(record.id))?.resourcesDeleted, resourcesDeleted);
  }
  assert.ok(fake.statements.some(item => /UPDATE ts_namespace_deletion_lifecycle[\s\S]*IF EXISTS/.test(item.query)));
  assert.equal(fake.statements.some(item => /ts_namespace_deletion_lifecycle/.test(item.query) &&
    /^(INSERT|UPDATE|DELETE)/.test(item.query.trim()) && !item.conditional), false);
  assert.deepEqual(lwtFindings(fake), []);
});

test('Cassandra TestService sleep rows keep LWT-only writes', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    await runtime.initializeTestServiceTimeSkipping(1_000, true, true);
    await runtime.registerTestServiceSleep('sleep-a', 5_000, 1_000);
    await runtime.registerTestServiceSleep('sleep-b', 6_000, 1_000);
    assert.equal(await runtime.nextTestServiceSleepTarget(), 5_000);
    await runtime.removeTestServiceSleep('sleep-a');
    assert.equal(await runtime.nextTestServiceSleepTarget(), 6_000);
    await runtime.initializeTestServiceTimeSkipping(1_000, true, true);
    assert.equal(await runtime.nextTestServiceSleepTarget(), undefined);
    assert.deepEqual(lwtFindings(fake), []);
  } finally {
    await runtime.close();
  }
});
