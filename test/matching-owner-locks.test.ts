import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Pool } from 'pg';
import { PostgresMatchingTaskStore } from '../src/matching/postgres-matching-task-store.js';
import { matchingTaskQueuePartitionCount } from '../src/matching/task-queue-partitions.js';

interface RecordedQuery {
  sql: string;
  values: readonly unknown[];
}

function mockPoolForConcurrentOwnerReads(): {
  pool: Pool;
  statements: RecordedQuery[];
  hostSelections: () => number;
  hostSelectionTimedOut: () => boolean;
  clearHostSelectionTimeout: () => void;
} {
  const statements: RecordedQuery[] = [];
  const locks = new Map<string, { held: boolean; waiters: Array<() => void> }>();
  const acquire = async (key: string): Promise<() => void> => {
    let lock = locks.get(key);
    if (!lock) {
      lock = { held: false, waiters: [] };
      locks.set(key, lock);
    }
    if (lock.held) await new Promise<void>(resolve => lock!.waiters.push(resolve));
    else lock.held = true;
    return () => {
      const next = lock!.waiters.shift();
      if (next) next();
      else lock!.held = false;
    };
  };

  let selectedHosts = 0;
  let timedOut = false;
  let releaseHostBarrier!: () => void;
  const bothHostSelections = new Promise<void>(resolve => { releaseHostBarrier = resolve; });
  const timeout = setTimeout(() => {
    timedOut = true;
    releaseHostBarrier();
  }, 2_000);
  const host = {
    host_id: 'matching-1',
    host_name: 'matching-1',
    service_address: '127.0.0.1:7235',
    lease_until: Date.now() + 60_000,
  };

  const client = {
    async query<Row = Record<string, unknown>>(sql: string, values: readonly unknown[] = []) {
      statements.push({ sql, values });
      if (/^SELECT pg_advisory_xact_lock\(/i.test(sql.trim())) {
        const key = String(values[0] ?? '');
        if (!heldLocks.has(key)) {
          heldLocks.add(key);
          releases.push(await acquire(key));
        }
      } else if (/^SELECT host_id, host_name, service_address, lease_until/i.test(sql.trim())) {
        selectedHosts += 1;
        if (selectedHosts === 2) releaseHostBarrier();
        await bothHostSelections;
        return { rows: [host] as Row[], rowCount: 1 };
      } else if (/FROM matching_partition_owners AS owners/i.test(sql)) {
        const rows = Array.from({ length: matchingTaskQueuePartitionCount }, (_, partitionId) => ({
          partition_id: partitionId,
          host_id: host.host_id,
          host_name: host.host_name,
          service_address: host.service_address,
          lease_until: host.lease_until,
        }));
        return { rows: rows as Row[], rowCount: rows.length };
      } else if (/^(?:COMMIT|ROLLBACK)$/i.test(sql.trim())) {
        for (const release of releases.splice(0)) release();
        heldLocks.clear();
      }
      return { rows: [], rowCount: 0 };
    },
    release() {},
  };
  const heldLocks = new Set<string>();
  const releases: Array<() => void> = [];
  const pool = {
    async connect() { return client; },
  } as unknown as Pool;
  return {
    pool,
    statements,
    hostSelections: () => selectedHosts,
    hostSelectionTimedOut: () => timedOut,
    clearHostSelectionTimeout: () => clearTimeout(timeout),
  };
}

test('PostgreSQL Matching reads owners for separate queues without a global lock', async () => {
  const fixture = mockPoolForConcurrentOwnerReads();
  const store = new PostgresMatchingTaskStore(fixture.pool, matchingTaskQueuePartitionCount, false, {
    hostId: 'matching-test',
    hostName: 'matching-test',
    address: '127.0.0.1:7235',
  });

  try {
    const results = await Promise.all([
      store.getTaskQueuePartitionOwners('namespace', 'queue-a', 1),
      store.getTaskQueuePartitionOwners('namespace', 'queue-b', 1),
    ]);

    assert.equal(fixture.hostSelections(), 2);
    assert.equal(fixture.hostSelectionTimedOut(), false);
    assert.ok(results.every(owners => owners.length === matchingTaskQueuePartitionCount));
    const hostQuery = fixture.statements.find(statement => /FROM matching_service_hosts/i.test(statement.sql));
    assert.ok(hostQuery);
    assert.match(hostQuery.sql, /ORDER BY host_id FOR SHARE$/i);
    assert.ok(!fixture.statements.some(statement =>
      statement.sql.includes('pg_advisory_xact_lock') &&
      statement.values[0] === 'temporal-typescript-matching-host-membership'));
    assert.ok(!fixture.statements.some(statement => /^DELETE FROM matching_service_hosts/i.test(statement.sql.trim())));
  } finally {
    fixture.clearHostSelectionTimeout();
  }
});
