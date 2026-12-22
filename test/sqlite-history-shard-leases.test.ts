import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { HistoryShardOwnershipLostError } from '../src/domain.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';

interface LeaseStore {
  shardLeases: {
    historyShardLeases: Map<number, number>;
    refreshHistoryShardLeases(): void;
    assertHistoryShardOwnership(shardId: number): void;
  };
  db: { prepare(sql: string): { run(...values: unknown[]): unknown } };
}

test('sqlite: shared shard leases renew, fence and transfer across connections', () => {
  const directory = mkdtempSync(join(tmpdir(), 'sqlite-shard-leases-'));
  const file = join(directory, 'history.sqlite');
  const stores: SQLiteEventStore[] = [];
  try {
    for (const owner of ['a', 'b']) {
      stores.push(new SQLiteEventStore(file, 'cluster', 1, 1, 'enabled', 4, owner, 60_000));
    }
    const [first, second] = stores as unknown as [LeaseStore, LeaseStore];
    const expire = first.db.prepare('UPDATE history_shards SET lease_until = 0 WHERE shard_id = ?');
    const leases = (store: LeaseStore) => [...store.shardLeases.historyShardLeases].sort(([a], [b]) => a - b);
    assert.deepEqual(leases(first), [[1, 1], [2, 1], [3, 1], [4, 1]]);
    assert.deepEqual(leases(second), []);

    expire.run(1);
    first.shardLeases.refreshHistoryShardLeases();
    assert.deepEqual(leases(first), [[1, 1], [2, 1], [3, 1], [4, 1]]);

    expire.run(2);
    expire.run(3);
    second.shardLeases.refreshHistoryShardLeases();
    assert.deepEqual(leases(second), [[2, 2], [3, 2]]);
    assert.throws(() => first.shardLeases.assertHistoryShardOwnership(2), HistoryShardOwnershipLostError);
    first.shardLeases.refreshHistoryShardLeases();
    assert.deepEqual(leases(first), [[1, 1], [4, 1]]);

    expire.run(2);
    expire.run(3);
    first.shardLeases.refreshHistoryShardLeases();
    second.shardLeases.refreshHistoryShardLeases();
    assert.deepEqual(leases(first), [[1, 1], [2, 3], [3, 3], [4, 1]]);
    assert.deepEqual(leases(second), []);

    first.db.prepare('DELETE FROM history_shards WHERE shard_id = ?').run(4);
    first.shardLeases.refreshHistoryShardLeases();
    assert.deepEqual(leases(first), [[1, 1], [2, 3], [3, 3], [4, 1]]);
  } finally {
    for (const store of stores.reverse()) store.close();
    rmSync(directory, { recursive: true, force: true });
  }
});
