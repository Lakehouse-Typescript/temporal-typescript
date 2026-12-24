import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Pool } from 'pg';
import { HistoryShardOwnershipLostError } from '../src/domain.js';
import { createMySqlPool } from '../src/persistence/mysql.js';
import { MySqlPgCompatiblePool } from '../src/persistence/mysql-pg-compat.js';
import { createPostgresPool } from '../src/persistence/postgres.js';
import { PostgresHistoryShardCoordinator } from '../src/persistence/postgres-history-shards.js';
import { freshDatabase, losingCommitAfter, sqlTestOptions, type SqlBackend } from './sql-test-databases.js';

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

  test(`${backend}: a host registration with an unknown outcome is released on close`, sqlTestOptions(backend), async t => {
    const database = await freshDatabase(t, backend);
    const pool = backend === 'postgres'
      ? createPostgresPool({ connectionString: database.url, maxConnections: 4, applicationName: 'unknown-registration-test' })
      : new MySqlPgCompatiblePool(await createMySqlPool({ connectionString: database.url, maxConnections: 4 }),
        { applicationName: 'unknown-registration-test' }) as unknown as Pool;
    const coordinator = new PostgresHistoryShardCoordinator(losingCommitAfter(pool, 'INSERT INTO history_hosts'), {
      historyShardCount: 4, ownerId: 'unknown-owner', serviceAddress: '127.0.0.1:7001', leaseMs: 60_000,
    });
    const hostLease = async (): Promise<number> => Number((await pool.query<{ lease_until: number | string }>(
      'SELECT lease_until FROM history_hosts WHERE owner_id = $1', ['unknown-owner'])).rows[0]!.lease_until);
    try {
      await assert.rejects(coordinator.start(), /the answer to COMMIT was lost/);
      assert.ok(await hostLease() > Date.now());
      await coordinator.close();
      assert.equal(await hostLease(), 0);
    } finally {
      try { await coordinator.close(); }
      finally { await pool.end(); }
    }
  });

  test(`${backend}: local shard batches fence every lease and renew near expiry`, sqlTestOptions(backend), async t => {
    const database = await freshDatabase(t, backend);
    const pool = backend === 'postgres'
      ? createPostgresPool({ connectionString: database.url, maxConnections: 4, applicationName: 'batch-lease-test' })
      : new MySqlPgCompatiblePool(await createMySqlPool({ connectionString: database.url, maxConnections: 4 }),
        { applicationName: 'batch-lease-test' }) as unknown as Pool;
    const coordinator = new PostgresHistoryShardCoordinator(pool, {
      historyShardCount: 4, ownerId: 'batch-owner', serviceAddress: '127.0.0.1:7001', leaseMs: 60_000,
    });
    try {
      await coordinator.start();
      await pool.query('UPDATE history_shards SET lease_until = $1 WHERE shard_id = 2', [Date.now() + 1_000]);
      await coordinator.withLocallyOwnedShardsTransaction([3, 2, 2, 1], async client => {
        const result = await client.query<{ lease_until: number | string }>(
          'SELECT lease_until FROM history_shards WHERE shard_id = 2');
        assert.ok(Number(result.rows[0]!.lease_until) > Date.now() + 30_000);
      });
      await pool.query('UPDATE history_shards SET range_id = range_id + 1 WHERE shard_id = 3');
      let called = false;
      await assert.rejects(coordinator.withLocallyOwnedShardsTransaction([1, 3], async () => { called = true; }),
        HistoryShardOwnershipLostError);
      assert.equal(called, false);
      await coordinator.withLocallyOwnedShardsTransaction([1, 2], async () => undefined);
      await pool.query('UPDATE history_hosts SET instance_id = $1 WHERE owner_id = $2', ['replacement', 'batch-owner']);
      await assert.rejects(coordinator.withLocallyOwnedShardsTransaction([1, 2], async () => { called = true; }),
        HistoryShardOwnershipLostError);
      assert.equal(called, false);
      await assert.rejects(coordinator.withLocallyOwnedShardsTransaction([], async () => undefined));
    } finally {
      try { await coordinator.close(); }
      finally { await pool.end(); }
    }
  });
}
