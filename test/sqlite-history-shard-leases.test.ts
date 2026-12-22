import assert from 'node:assert/strict';
import { fork, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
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

    first.db.prepare('DELETE FROM history_shards WHERE shard_id = ?').run(4);
    first.shardLeases.refreshHistoryShardLeases();
    assert.deepEqual(leases(first), [[1, 1], [4, 1]]);
    assert.deepEqual(leases(second), [[2, 2], [3, 2]]);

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

test('sqlite: competing processes claim expired shards once', { timeout: 120_000 }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'sqlite-shard-processes-'));
  const file = join(directory, 'history.sqlite');
  const store = new SQLiteEventStore(file, 'cluster', 1, 1, 'enabled', 4, 'initial', 60_000);
  const db = (store as unknown as LeaseStore).db;
  const children: ChildProcess[] = [];
  const worker = fileURLToPath(new URL('./support/sqlite-lease-worker.ts', import.meta.url));
  const loader = fileURLToPath(new URL('../node_modules/tsx/dist/loader.mjs', import.meta.url));
  function receive(child: ChildProcess): Promise<Array<[number, number]>> {
    return new Promise((resolve, reject) => {
      const cleanup = () => {
        child.off('message', message);
        child.off('error', error);
        child.off('exit', exit);
      };
      const message = (value: unknown) => {
        cleanup();
        const leases = (value as { leases?: Array<[number, number]> }).leases;
        if (!Array.isArray(leases)) reject(new Error('Invalid lease response'));
        else resolve(leases);
      };
      const error = (cause: Error) => { cleanup(); reject(cause); };
      const exit = (code: number | null) => { cleanup(); reject(new Error(`Lease worker exited: ${code}`)); };
      child.once('message', message);
      child.once('error', error);
      child.once('exit', exit);
    });
  }
  try {
    for (const owner of ['worker-a', 'worker-b']) {
      children.push(fork(worker, [file, owner], { execArgv: ['--import', loader], stdio: ['ignore', 'ignore', 'inherit', 'ipc'] }));
    }
    assert.deepEqual(await Promise.all(children.map(receive)), [[], []]);
    db.prepare('UPDATE history_shards SET lease_until = 0').run();
    const responses = children.map(receive);
    for (const child of children) child.send('refresh');
    const claims = await Promise.all(responses);
    assert.deepEqual(claims.map(leases => leases.length).sort((a, b) => a - b), [0, 4]);
    assert.deepEqual(claims.flat().sort(([a], [b]) => a - b), [[1, 2], [2, 2], [3, 2], [4, 2]]);
  } finally {
    await Promise.all(children.map(async child => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const exited = once(child, 'exit');
      const timer = setTimeout(() => child.kill('SIGKILL'), 5_000);
      timer.unref();
      if (child.connected) child.send('close');
      try { await exited; } finally { clearTimeout(timer); }
    }));
    store.close();
    rmSync(directory, { recursive: true, force: true });
  }
});
