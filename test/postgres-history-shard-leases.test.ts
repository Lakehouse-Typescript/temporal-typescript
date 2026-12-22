import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { HistoryShardOwnershipLostError } from '../src/domain.js';
import { PostgresHistoryShardCoordinator } from '../src/persistence/postgres-history-shards.js';
import { createPostgresPool } from '../src/persistence/postgres.js';
import { freshDatabase, sqlTestOptions } from './sql-test-databases.js';

test('history transactions renew only near expiry and fence leases that expire while waiting',
  sqlTestOptions('postgres'), async context => {
    const database = await freshDatabase(context, 'postgres');
    const pool = createPostgresPool({
      connectionString: database.url, maxConnections: 4, applicationName: 'temporal-lease-test',
    });
    const coordinator = new PostgresHistoryShardCoordinator(pool, {
      historyShardCount: 4, ownerId: 'lease-test', leaseMs: 60_000, backgroundProcessor: false,
    });
    const lease = async (shardId: number): Promise<number> => {
      const result = await pool.query<{ lease_until: string }>(
        'SELECT lease_until FROM history_shards WHERE shard_id = $1', [shardId]);
      return Number(result.rows[0]!.lease_until);
    };
    try {
      await coordinator.start();
      const ranges = await coordinator.ownedShardRanges();
      assert.deepEqual(ranges.map(range => range.shardId), [1, 2, 3, 4]);
      assert.ok(ranges.every(range => range.rangeId > 0));
      const initial = await lease(1);
      await coordinator.withOwnedShardTransaction(1, async () => undefined);
      assert.equal(await lease(1), initial);

      await pool.query('UPDATE history_shards SET lease_until = $1 WHERE shard_id = 1', [Date.now() + 1_000]);
      await coordinator.withOwnedShardTransaction(1, async () => undefined);
      assert.ok(await lease(1) > Date.now() + 30_000);

      const blocker = await pool.connect();
      try {
        await blocker.query('BEGIN');
        await blocker.query('UPDATE history_shards SET lease_until = $1 WHERE shard_id = 2', [Date.now() + 300]);
        const pending = coordinator.withOwnedShardTransaction(2, async () => undefined)
          .then(() => undefined, error => error as unknown);
        await delay(400);
        await blocker.query('COMMIT');
        assert.ok(await pending instanceof HistoryShardOwnershipLostError);
        assert.equal((await coordinator.ownedShardRanges()).some(range => range.shardId === 2), false);
      } finally {
        await blocker.query('ROLLBACK').catch(() => undefined);
        blocker.release();
      }
    } finally {
      await coordinator.close();
      await pool.end();
    }
  });
