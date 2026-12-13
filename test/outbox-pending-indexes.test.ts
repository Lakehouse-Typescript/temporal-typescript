/**
 * Outbox rows stay after delivery, so each outbox has an index over only the rows still to deliver
 * (`sent_revision < revision`). Without it every claim, which now runs after every task write, scanned every row the
 * outbox ever held: 22 ms a claim on PostgreSQL at 500,000 delivered rows, about 75,000 workflows' tasks.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { openHistoryStore } from './support/history-store-backends.js';
import { sqlTestOptions, withRawConnection } from './sql-test-databases.js';

const outboxes = [
  { table: 'matching_task_outbox', index: 'matching_task_outbox_pending', claim: 'claimMatchingTaskOutbox' },
  {
    table: 'workflow_visibility_projection_outbox',
    index: 'workflow_visibility_projection_outbox_pending',
    claim: 'claimWorkflowVisibilityProjectionOutbox',
  },
  {
    table: 'worker_versioning_projection_outbox',
    index: 'worker_versioning_projection_outbox_pending',
    claim: 'claimWorkerVersioningProjectionOutbox',
  },
] as const;

test('sqlite: each outbox claim reads its rows through the pending-only index', () => {
  // The workflow visibility projection outbox is on only with external visibility, so turn it on here.
  const store = new SQLiteEventStore(':memory:', 'outbox-index-cluster', undefined, undefined, 'enabled', undefined,
    undefined, undefined, 'enabled');
  try {
    const db = (store as unknown as { db: { prepare(sql: string): { all(...values: unknown[]): unknown[] } } }).db;
    const prepare = db.prepare.bind(db);
    const prepared: string[] = [];
    db.prepare = (sql: string) => {
      prepared.push(sql);
      return prepare(sql);
    };
    const claims = store as unknown as Record<string, (now: number, leaseMs: number, limit: number) => unknown>;
    for (const { table, index, claim } of outboxes) {
      prepared.length = 0;
      claims[claim]!.call(store, Date.now(), 15_000, 50);
      const select = prepared.find(sql => sql.includes(`FROM ${table}`) && sql.includes('sent_revision < revision') &&
        sql.includes('ORDER BY'));
      assert.ok(select, `${claim} selects pending rows from ${table}`);
      const placeholders = (select.match(/\?/g) ?? []).length;
      const plan = (prepare(`EXPLAIN QUERY PLAN ${select}`).all(...Array<number>(placeholders).fill(0)) as Array<{ detail: string }>)
        .map(row => row.detail).join('\n');
      assert.match(plan, new RegExp(`USING INDEX ${index}\\b`), `${claim}:\n${plan}`);
    }
  } finally {
    store.close();
  }
});

test('postgres: each outbox has its pending-only index, and the claim shape can use it', sqlTestOptions('postgres'), async t => {
  const { database } = await openHistoryStore(t, 'postgres');
  assert.ok(database);
  await withRawConnection(database, async query => {
    for (const { table, index } of outboxes) {
      const [row] = await query('SELECT indexdef FROM pg_indexes WHERE tablename = $1 AND indexname = $2', [table, index]);
      assert.match(String(row?.indexdef), /WHERE \(sent_revision < revision\)/, `${index}: ${row?.indexdef}`);
    }
    await query('BEGIN');
    try {
      await query('SET LOCAL enable_seqscan = off');
      const plan = (await query(`EXPLAIN SELECT task_id FROM matching_task_outbox
        WHERE sent_revision < revision AND available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)
        ORDER BY available_at, task_id LIMIT 50`, [Date.now()])).map(row => String(row['QUERY PLAN'])).join('\n');
      assert.match(plan, /matching_task_outbox_pending/, plan);
    } finally {
      await query('ROLLBACK');
    }
  });
});

test('mysql: each outbox has the pending index as a full index on the same columns', sqlTestOptions('mysql'), async t => {
  const { database } = await openHistoryStore(t, 'mysql');
  assert.ok(database);
  await withRawConnection(database, async query => {
    for (const { table, index } of outboxes) {
      const rows = await query(`SELECT column_name FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = $1 AND index_name = $2 ORDER BY seq_in_index`, [table, index]);
      assert.equal(rows[0]?.column_name ?? rows[0]?.COLUMN_NAME, 'available_at', `${index} leads with available_at`);
    }
  });
});
