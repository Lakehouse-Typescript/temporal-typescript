/**
 * When History deletes a task (for example with its workflow), the Matching task outbox gets a "deleted" snapshot.
 * Matching routes snapshots by namespace, task queue and kind, and the SQL claim selects rows by History shard, so
 * the deleted snapshot has to carry those too. Older builds wrote only `{ id, state: 'deleted' }`: SQLite retried each
 * such row once a minute forever (Matching answered INVALID_ARGUMENT), and PostgreSQL never claimed it at all.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { MatchingTaskSnapshot } from '../src/domain.js';
import { PostgresHistoryExecutionStore } from '../src/persistence/postgres-history-execution-store.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import {
  completedEvent,
  historyContract,
  workflowKey,
  workflowStart,
} from './support/history-contract-fixtures.js';
import { HISTORY_STORE_TEST_CLUSTER, HISTORY_STORE_TEST_SHARD_COUNT, openHistoryStore } from './support/history-store-backends.js';
import { sqlTestOptions, withRawConnection } from './sql-test-databases.js';
import { temporaryDataDirectory } from './support/server-process.js';

const LEGACY_ERROR = /undeliverable: deleted task snapshot written without routing fields/;

historyContract('a deleted task\'s outbox snapshot carries what Matching routes it by', async ({ backend, store, namespace }) => {
  const key = workflowKey(namespace.id, 'deleted-task');
  await store.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true }));
  const drain = async (): Promise<MatchingTaskSnapshot[]> => {
    const items = await store.claimMatchingTaskOutbox!(Date.now(), 15_000, 50);
    for (const { snapshot, leaseUntil } of items) {
      await store.completeMatchingTaskOutbox!(snapshot.id, snapshot.revision, leaseUntil);
    }
    return items.map(item => item.snapshot);
  };
  const [queued] = await drain();
  assert.equal(queued?.state, 'queued', 'the scheduled workflow task reached the outbox');

  await store.appendHistory(key, [completedEvent(3, 1_700_000_000_100)], [], 'completed');
  await drain();
  assert.equal(await store.deleteWorkflow(key), true);
  const afterDelete = await drain();

  if (backend === 'mysql') {
    // MySQL writes outbox rows from the application, not triggers, and does not record deletions: Matching drops a
    // task whose History copy is gone when it next tries to start it.
    assert.deepEqual(afterDelete.filter(snapshot => snapshot.state === 'deleted'), []);
    return;
  }
  const deleted = afterDelete.find(snapshot => snapshot.id === queued.id);
  assert.ok(deleted, `the deletion of ${queued.id} was claimed (${JSON.stringify(afterDelete)})`);
  assert.equal(deleted.state, 'deleted');
  assert.deepEqual(
    [deleted.namespaceId, deleted.pollNamespaceId, deleted.workflowId, deleted.runId, deleted.kind, deleted.taskQueue,
      Number(deleted.historyShardId)],
    [queued.namespaceId, queued.pollNamespaceId, queued.workflowId, queued.runId, queued.kind, queued.taskQueue,
      Number(queued.historyShardId)],
  );
});

test('sqlite: deleted-task snapshots an older version wrote without routing fields are retired on start', () => {
  const directory = temporaryDataDirectory();
  const file = `${directory.path}/history.sqlite`;
  try {
    const first = new SQLiteEventStore(file, HISTORY_STORE_TEST_CLUSTER, 1, 1, 'enabled', HISTORY_STORE_TEST_SHARD_COUNT);
    const db = (first as unknown as { db: { prepare(sql: string): { run(...values: unknown[]): unknown } } }).db;
    const insert = db.prepare(`INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at, sent_revision)
      VALUES (?, ?, ?, 0, ?)`);
    insert.run('legacy', 3, JSON.stringify({ id: 'legacy', state: 'deleted' }), 2);
    insert.run('routable', 3, JSON.stringify({ id: 'routable', state: 'deleted', namespaceId: 'n', taskQueue: 'q' }), 2);
    first.close();

    const reopened = new SQLiteEventStore(file, HISTORY_STORE_TEST_CLUSTER, 1, 1, 'enabled', HISTORY_STORE_TEST_SHARD_COUNT);
    try {
      const rows = (reopened as unknown as { db: { prepare(sql: string): { all(): unknown[] } } }).db
        .prepare('SELECT task_id, revision, sent_revision, last_error FROM matching_task_outbox ORDER BY task_id')
        .all() as Array<{ task_id: string; revision: number; sent_revision: number; last_error: string | null }>;
      const legacy = rows.find(row => row.task_id === 'legacy');
      assert.equal(legacy?.sent_revision, 3, 'the unroutable row is no longer pending');
      assert.match(String(legacy?.last_error), LEGACY_ERROR);
      const routable = rows.find(row => row.task_id === 'routable');
      assert.deepEqual([routable?.sent_revision, routable?.last_error], [2, null], 'a routable deletion is still delivered');
    } finally {
      reopened.close();
    }
  } finally {
    directory.remove();
  }
});

test('postgres: deleted-task snapshots an older version wrote without routing fields are retired on schema setup',
  sqlTestOptions('postgres'), async t => {
    const { database, store } = await openHistoryStore(t, 'postgres');
    assert.ok(database);
    await withRawConnection(database, async query => {
      await query(`INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at, sent_revision)
        VALUES ('legacy', 3, '{"id": "legacy", "state": "deleted"}'::jsonb, 0, 2)`);
      // Schema setup runs once per schema fingerprint; drop the marker so the next start runs it, as after an upgrade.
      await query(`DELETE FROM temporal_history_schema_migrations WHERE migration_id LIKE 'history-schema-fingerprint:%'`);
    });
    await store.close();
    const reopened = await PostgresHistoryExecutionStore.connect(database.url, {
      poolSize: 2,
      backgroundProcessor: false,
      historyShardCount: HISTORY_STORE_TEST_SHARD_COUNT,
      localClusterName: HISTORY_STORE_TEST_CLUSTER,
    });
    try {
      await withRawConnection(database, async query => {
        const [row] = await query(`SELECT sent_revision, last_error FROM matching_task_outbox WHERE task_id = 'legacy'`);
        assert.equal(Number(row?.sent_revision), 3);
        assert.match(String(row?.last_error), LEGACY_ERROR);
      });
    } finally {
      await reopened.close();
    }
  });
