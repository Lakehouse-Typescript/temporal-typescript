/**
 * PostgreSQL-dialect statements through the MySQL compatibility pool against a real MySQL server
 * (skipped unless TEMPORAL_TEST_MYSQL_URL is set). The History store creates the tables first.
 */
import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import mysql from 'mysql2/promise';
import { connectMySqlHistoryExecutionStore } from '../src/persistence/mysql-history-execution-store.js';
import { createMySqlPool } from '../src/persistence/mysql.js';
import { MySqlPgCompatiblePool } from '../src/persistence/mysql-pg-compat.js';
import { createFreshDatabase, sqlTestUrl, type FreshDatabase } from './sql-test-databases.js';

const SHARD_COUNT = 8;
const OWNER = 'compat-owner';

describe('MySQL compatibility layer on a real server', { skip: sqlTestUrl('mysql') ? false : 'set TEMPORAL_TEST_MYSQL_URL to run' }, () => {
  let database: FreshDatabase;
  let compat: MySqlPgCompatiblePool;
  let mysqlPool: Awaited<ReturnType<typeof createMySqlPool>>;

  before(async () => {
    database = await createFreshDatabase('mysql');
    const store = await connectMySqlHistoryExecutionStore(database.url, {
      historyShardCount: SHARD_COUNT,
      backgroundProcessor: false,
      ownerId: OWNER,
    });
    await store.close();
    mysqlPool = await createMySqlPool({ connectionString: database.url, maxConnections: 4 });
    compat = new MySqlPgCompatiblePool(mysqlPool, { applicationName: 'CompatTest' });
  });

  after(async () => {
    await mysqlPool?.end();
    await database?.drop();
  });

  test('creates a usable CHASM listing index for matching column collations', async () => {
    const [rows] = await mysqlPool.query(
      "SHOW INDEX FROM chasm_executions WHERE Key_name = 'chasm_executions_active_list'",
    );
    const parts = (rows as Array<{ Seq_in_index: number; Column_name: string }>)
      .sort((left, right) => left.Seq_in_index - right.Seq_in_index);
    assert.deepEqual(parts.map(part => part.Column_name),
      ['namespace_id', 'archetype_id', 'start_time', 'business_id', 'run_id']);
  });

  test('preserves an explicit index collation when the column uses a different one', async () => {
    await mysqlPool.query('CREATE TABLE collation_index_test (name varchar(80) COLLATE utf8mb4_0900_ai_ci)');
    try {
      await compat.query('CREATE INDEX IF NOT EXISTS collation_index_name ON collation_index_test (name COLLATE "C")');
      const [rows] = await mysqlPool.query(
        "SHOW INDEX FROM collation_index_test WHERE Key_name = 'collation_index_name'",
      );
      const parts = rows as Array<{ Expression: string | null }>;
      assert.equal(parts.length, 1);
      assert.match(parts[0]!.Expression ?? '', /utf8mb4_0900_bin/i);
    } finally {
      await mysqlPool.query('DROP TABLE collation_index_test');
    }
  });

  test('places NULLs like PostgreSQL for each ORDER BY direction', async () => {
    const value = 'CASE WHEN shard_id % 2 = 0 THEN NULL ELSE shard_id END';
    const cases: Array<[string, number[]]> = [
      [`${value} ASC NULLS LAST, shard_id`, [1, 3, 2, 4]],
      [`${value} DESC NULLS FIRST, shard_id`, [2, 4, 3, 1]],
      [`${value} ASC NULLS FIRST, shard_id`, [2, 4, 1, 3]],
      [`${value} DESC NULLS LAST, shard_id`, [3, 1, 2, 4]],
      [`(SELECT CASE WHEN inner_shard.shard_id = 3 THEN NULL ELSE inner_shard.shard_id END FROM history_shards AS inner_shard
        WHERE inner_shard.shard_id = history_shards.shard_id ORDER BY inner_shard.shard_id LIMIT 1) DESC NULLS FIRST`, [3, 4, 2, 1]],
    ];
    for (const [orderBy, expected] of cases) {
      const result = await compat.query<{ shard_id: number }>(
        `SELECT shard_id FROM history_shards WHERE shard_id <= $1 ORDER BY ${orderBy} LIMIT 10`, [4]);
      assert.deepEqual(result.rows.map(row => Number(row.shard_id)), expected, orderBy);
    }
  });

  test('UPDATE … RETURNING returns only the rows the update changed, with their new values', async () => {
    const blocker = await mysql.createConnection(database.url);
    try {
      await blocker.query('START TRANSACTION');
      await blocker.query("UPDATE history_shards SET owner_id = 'intruder' WHERE shard_id = 1");
      const pending = compat.query<{ shard_id: number; lease_until: number }>(`UPDATE history_shards
        SET lease_until = $1 WHERE owner_id = $2 RETURNING shard_id, lease_until`, [123, OWNER]);
      await new Promise(resolve => setTimeout(resolve, 300));
      await blocker.query('COMMIT');
      const updated = await pending;
      const expected = Array.from({ length: SHARD_COUNT - 1 }, (_, index) => index + 2);
      assert.deepEqual(updated.rows.map(row => Number(row.shard_id)).sort((left, right) => left - right), expected);
      assert.ok(updated.rows.every(row => Number(row.lease_until) === 123));
      assert.equal(updated.rowCount, SHARD_COUNT - 1);
      const [rows] = await blocker.query('SELECT owner_id, lease_until FROM history_shards WHERE shard_id = 1');
      assert.deepEqual((rows as Array<Record<string, unknown>>).map(row => [row.owner_id, Number(row.lease_until)]), [['intruder', 0]]);
    } finally {
      await blocker.end();
    }

    const none = await compat.query(`UPDATE history_shards SET lease_until = 1 WHERE owner_id = $1 RETURNING shard_id`, ['nobody']);
    assert.deepEqual([none.rows, none.rowCount], [[], 0]);
  });

  test('conditional ON CONFLICT DO UPDATE … WHERE applies all assignments or none', async () => {
    const upsert = (address: string, leaseUntil: number) => compat.query(`INSERT INTO history_hosts(
        owner_id, service_address, lease_until, runs_background_processors
      ) VALUES ($1, $2, $3, $4)
      ON CONFLICT(owner_id) DO UPDATE SET lease_until = EXCLUDED.lease_until, service_address = EXCLUDED.service_address
      WHERE history_hosts.lease_until < EXCLUDED.lease_until`, ['conditional-host', address, leaseUntil, false]);
    const read = async (): Promise<unknown[]> => {
      const result = await compat.query<{ service_address: string; lease_until: number }>(
        'SELECT service_address, lease_until FROM history_hosts WHERE owner_id = $1', ['conditional-host']);
      return result.rows.map(row => [row.service_address, Number(row.lease_until)]);
    };
    await upsert('first:1', 100);
    assert.deepEqual(await read(), [['first:1', 100]]);
    await upsert('stale:1', 50);
    assert.deepEqual(await read(), [['first:1', 100]], 'a false condition leaves every column unchanged');
    await upsert('newer:1', 200);
    assert.deepEqual(await read(), [['newer:1', 200]], 'a true condition applies every assignment');

    const deleted = await compat.query<{ owner_id: string; lease_until: number }>(
      'DELETE FROM history_hosts WHERE owner_id = $1 RETURNING owner_id, lease_until', ['conditional-host']);
    assert.deepEqual(deleted.rows.map(row => [row.owner_id, Number(row.lease_until)]), [['conditional-host', 200]]);
    assert.deepEqual(await read(), []);
  });

  test('literal text that looks like a placeholder is left alone', async () => {
    const result = await compat.query<{ literal: string; bound: string; path: string }>(
      `SELECT '$1' AS literal, $1 AS bound, '$.a' AS path`, ['value']);
    assert.deepEqual(result.rows.map(row => [row.literal, row.bound, row.path]), [['$1', 'value', '$.a']]);
  });
});
