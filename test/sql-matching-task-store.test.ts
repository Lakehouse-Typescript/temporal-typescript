/**
 * The relational Matching store against real PostgreSQL and MySQL servers (MySQL goes through the
 * shared compatibility layer plus the Matching executor). Skipped unless the backend's
 * TEMPORAL_TEST_*_URL is set.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import type { MatchingTaskSnapshot } from '../src/domain.js';
import type { AsyncMatchingTaskStore } from '../src/matching/matching-task-store.js';
import { connectMySqlMatchingTaskStore } from '../src/matching/mysql-matching-task-store.js';
import { PostgresMatchingTaskStore } from '../src/matching/postgres-matching-task-store.js';
import { createPostgresPool } from '../src/persistence/postgres.js';
import { freshDatabase, losingCommitAfter, sqlTestOptions, withRawConnection, type FreshDatabase } from './sql-test-databases.js';

function connect(database: FreshDatabase): Promise<AsyncMatchingTaskStore> {
  return database.backend === 'mysql'
    ? connectMySqlMatchingTaskStore(database.url, 16)
    : PostgresMatchingTaskStore.connect(database.url, 16);
}

for (const backend of ['postgres', 'mysql'] as const) {
  test(`${backend} Matching store creates its schema, versions user data, applies snapshots and releases its host on close`,
    sqlTestOptions(backend), async t => {
      const database = await freshDatabase(t, backend);
      const namespaceId = randomUUID();
      const taskQueue = 'matching-$1-queue';
      const store = await connect(database);
      try {
        const first = await store.updateTaskQueueUserData(namespaceId, taskQueue, 0, 'Zmlyc3Q=', 1_000);
        assert.equal(first?.version, 1);
        assert.equal(await store.updateTaskQueueUserData(namespaceId, taskQueue, 0, 'c3RhbGU=', 1_500), undefined,
          'a stale expected version is rejected');
        assert.equal((await store.updateTaskQueueUserData(namespaceId, taskQueue, 1, 'c2Vjb25k', 2_000))?.version, 2);
        assert.deepEqual(await store.getTaskQueueUserData(namespaceId, taskQueue), {
          namespaceId, taskQueue, version: 2, dataBase64: 'c2Vjb25k', updatedAt: 2_000,
        });
        assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(3_000), 1);

        const now = Date.now();
        const snapshot: MatchingTaskSnapshot = {
          id: randomUUID(),
          temporalTaskId: '42',
          namespaceId,
          pollNamespaceId: namespaceId,
          workflowId: 'matching-workflow',
          runId: randomUUID(),
          kind: 'activity',
          taskQueue,
          scheduledEventId: 5,
          availableAt: now - 1_000,
          attempt: 1,
          createdAt: now - 1_000,
          priorityKey: 3,
          fairnessKey: '',
          fairnessWeight: 1,
          state: 'queued',
          revision: 1,
        };
        assert.deepEqual(await store.applySnapshot(snapshot), { changed: true, added: true });
        assert.deepEqual(await store.applySnapshot(snapshot), { changed: false, added: false }, 'same revision is a no-op');
        assert.equal(await store.getQueueDepth(now), 1);
        assert.deepEqual(await store.dropQueuedTask(snapshot.id), { namespaceId, taskQueue });
        assert.equal(await store.getQueueDepth(now), 0);
        await withRawConnection(database, async query => {
          assert.equal((await query('SELECT host_id FROM matching_service_hosts')).length, 1);
        });
      } finally {
        await store.close();
      }
      await withRawConnection(database, async query => {
        assert.deepEqual(await query('SELECT host_id FROM matching_service_hosts'), [], 'close released the host lease');
      });
      // A second start finds the schema in place.
      const reopened = await connect(database);
      try {
        assert.equal((await reopened.getTaskQueueUserData(namespaceId, taskQueue))?.version, 2);
      } finally {
        await reopened.close();
      }
    });
}

test('postgres Matching store releases a host registration with an unknown outcome', sqlTestOptions('postgres'), async t => {
  const database = await freshDatabase(t, 'postgres');
  const pool = createPostgresPool({ connectionString: database.url, maxConnections: 4, applicationName: 'unknown-registration-test' });
  const connects = t.mock.method(pool, 'connect');
  try {
    await assert.rejects(PostgresMatchingTaskStore.connectWithPool(losingCommitAfter(pool, 'INSERT INTO matching_service_hosts'), 16),
      /the answer to COMMIT was lost/);
    assert.equal(connects.mock.callCount(), 3, 'schema, registration, release');
    assert.deepEqual((await pool.query('SELECT host_id FROM matching_service_hosts')).rows, []);
  } finally {
    await pool.end();
  }
});
