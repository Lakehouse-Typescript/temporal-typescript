import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import type { Pool as MySqlPool, PoolConnection } from 'mysql2/promise';
import { MySqlPgCompatiblePool } from '../src/persistence/mysql-pg-compat.js';

interface RecordedQuery {
  sql: string;
  values: unknown[];
}

function fakeMySqlPool(): { pool: MySqlPgCompatiblePool; statements: RecordedQuery[] } {
  const statements: RecordedQuery[] = [];
  const connection = {
    async query(sql: string, values: readonly unknown[] = []) {
      statements.push({ sql, values: [...values] });
      // Named locks are scoped to the current database: the server derives the name from DATABASE() and the key.
      if (sql.includes('GET_LOCK')) {
        const name = createHash('sha256').update(`fake_database\0${String(values[0])}`).digest('hex');
        return [[{ name, acquired: 1 }], []];
      }
      return [[], []];
    },
    async beginTransaction() {},
    async commit() {},
    async rollback() {},
    release() {},
    destroy() {},
  } as unknown as PoolConnection;
  const driver = {
    async getConnection() { return connection; },
    async end() {},
  } as unknown as MySqlPool;
  return { pool: new MySqlPgCompatiblePool(driver, { applicationName: 'test' }), statements };
}

test('translates Unicode prefix matching and targeted MySQL row locks', async () => {
  const { pool, statements } = fakeMySqlPool();

  await pool.query('SELECT * FROM "workflow_executions" WHERE LEFT(("workflow_id")::text, CHAR_LENGTH($1)) = $2',
    ['München', 'München']);
  await pool.query('SELECT * FROM "workflow_executions" AS "executions" FOR UPDATE OF "executions" SKIP LOCKED');

  assert.match(statements[0]!.sql,
    /LEFT\(CAST\(`?workflow_id`? AS CHAR\), CHAR_LENGTH\(\?\)\) AS BINARY\)/i);
  assert.match(statements[0]!.sql, /CAST\(\? AS BINARY\)/i);
  assert.deepEqual(statements[0]!.values, ['München', 'München']);
  assert.match(statements[1]!.sql, /FOR UPDATE OF `executions` SKIP LOCKED/i);
});

test('releases the MySQL advisory lock at transaction completion', async () => {
  const { pool, statements } = fakeMySqlPool();
  const client = await pool.connect();

  await client.query('BEGIN');
  await client.query('SELECT pg_advisory_xact_lock_shared($1::bigint)', [42]);
  await client.query('COMMIT');
  client.release();

  const acquire = statements.find(statement => statement.sql.includes('GET_LOCK'));
  const release = statements.find(statement => statement.sql.includes('RELEASE_LOCK'));
  assert.ok(acquire);
  assert.ok(release);
  assert.match(acquire.sql, /DATABASE\(\)/, 'the lock name is scoped to the current database');
  assert.match(String(acquire.values[0]), /^[0-9a-f]{64}$/);
  const scopedName = createHash('sha256').update(`fake_database\0${String(acquire.values[0])}`).digest('hex');
  assert.deepEqual(release.values, [scopedName], 'the lock released is the database-scoped name GET_LOCK took');
});

test('waits for schema initialization while bounding ordinary advisory locks', async () => {
  const { pool, statements } = fakeMySqlPool();
  const client = await pool.connect();
  await client.query('BEGIN');
  for (const key of ['temporal-typescript-history-schema', 'temporal-typescript-matching-schema', 'workflow-key']) {
    await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [key]);
  }
  await client.query('COMMIT');
  client.release();

  const locks = statements.filter(statement => statement.sql.includes('GET_LOCK'));
  assert.deepEqual(locks.map(statement => statement.values[2]), [-1, -1, 60]);
});

test('translates null-safe comparisons and jsonb_typeof for MySQL', async () => {
  const { pool, statements } = fakeMySqlPool();

  await pool.query(`SELECT * FROM sorted WHERE __visibility_cursor_0 IS NOT DISTINCT FROM $1
    AND payload_json IS DISTINCT FROM excluded_json`, [null]);
  await pool.query(`SELECT 1 FROM activity_execution_states
    WHERE jsonb_typeof(state_json->'startedByPrincipal') = 'object'`);

  assert.match(statements[0]!.sql, /\(__visibility_cursor_0 <=> \?\)/);
  assert.match(statements[0]!.sql, /NOT \(payload_json <=> excluded_json\)/);
  assert.doesNotMatch(statements[0]!.sql, /DISTINCT FROM/i);
  assert.match(statements[1]!.sql, /LOWER\(JSON_TYPE\(JSON_EXTRACT\(state_json, '\$\.startedByPrincipal'\)\)\) = 'object'/);
});

test('binds protobuf Long parameters as exact decimal strings', async () => {
  const { pool, statements } = fakeMySqlPool();
  const long = { low: 3, high: 1, unsigned: false, toString: () => '4294967299' };

  await pool.query('SELECT * FROM workflow_events WHERE event_id = $1', [long]);

  assert.deepEqual(statements[0]!.values, ['4294967299']);
});
