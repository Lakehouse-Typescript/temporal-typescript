import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Pool } from 'pg';
import { createMySqlPool } from '../src/persistence/mysql.js';
import { MySqlPgCompatiblePool } from '../src/persistence/mysql-pg-compat.js';
import { createPostgresPool } from '../src/persistence/postgres.js';
import { PostgresHistoryShardCoordinator } from '../src/persistence/postgres-history-shards.js';
import { freshDatabase, sqlTestOptions, type SqlBackend } from './sql-test-databases.js';

for (const backend of ['postgres', 'mysql'] as const satisfies readonly SqlBackend[]) {
  test(`${backend}: ownership checks read one lease and handle stale ranges`, sqlTestOptions(backend), async t => {
    const database = await freshDatabase(t, backend);
    const pool = backend === 'postgres'
      ? createPostgresPool({ connectionString: database.url, maxConnections: 4, applicationName: 'shard-ownership-test' })
      : new MySqlPgCompatiblePool(await createMySqlPool({ connectionString: database.url, maxConnections: 4 }),
        { applicationName: 'shard-ownership-test' }) as unknown as Pool;
    const query = pool.query.bind(pool) as (sql: string, values?: unknown[]) => Promise<{ rows: Array<Record<string, unknown>> }>;
    const rowCounts: number[] = [];
    let staleFirst = false;
    const observedPool = {
      connect: pool.connect.bind(pool),
      query: async (sql: string, values?: unknown[]) => {
        const result = await query(sql, values);
        if (sql.includes('FROM history_shards') && sql.includes('lease_until')) {
          rowCounts.push(result.rows.length);
          if (staleFirst && sql.endsWith('LIMIT 1') && result.rows[0]) {
            return { ...result, rows: [{ ...result.rows[0], range_id: -1 }] };
          }
        }
        return result;
      },
    } as unknown as Pool;
    const coordinator = new PostgresHistoryShardCoordinator(observedPool, {
      historyShardCount: 4, ownerId: 'test-owner', serviceAddress: '127.0.0.1:7001', leaseMs: 60_000,
    });
    try {
      await coordinator.start();
      rowCounts.length = 0;
      assert.equal(await coordinator.ownsAnyShard(), true);
      assert.deepEqual(rowCounts, [1]);
      staleFirst = true;
      rowCounts.length = 0;
      assert.equal(await coordinator.ownsAnyShard(), true);
      assert.deepEqual(rowCounts, [1, 4]);
      staleFirst = false;
      await query('UPDATE history_shards SET range_id = range_id + 1');
      assert.equal(await coordinator.ownsAnyShard(), false);
    } finally {
      try {
        await coordinator.close();
      } finally {
        await pool.end();
      }
    }
  });
}
