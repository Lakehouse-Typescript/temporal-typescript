import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createPostgresPool } from '../src/persistence/postgres.js';
import { sqlTestUrl } from './sql-test-databases.js';

test('a disconnected checked-out PostgreSQL client does not crash the pool', {
  skip: sqlTestUrl('postgres') ? false : 'set TEMPORAL_TEST_POSTGRES_URL to run',
}, async () => {
  let reportError: (error: Error) => void = () => {};
  const reported = new Promise<Error>(resolve => { reportError = resolve; });
  const pool = createPostgresPool({
    connectionString: sqlTestUrl('postgres')!, maxConnections: 2, applicationName: 'client-recovery-test',
    onIdleClientError: reportError,
  });
  const client = await pool.connect();
  try {
    const result = await client.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
    const pid = result.rows[0]!.pid;
    await pool.query('SELECT pg_terminate_backend($1)', [pid]);
    const error = await reported;
    assert.ok(error instanceof Error);
    await assert.rejects(client.query('SELECT 1'));
  } finally {
    client.release(true);
    try {
      const result = await pool.query<{ value: number }>('SELECT 1 AS value');
      assert.equal(result.rows[0]!.value, 1);
    } finally {
      await pool.end();
    }
  }
});
