import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import type { CassandraConnection } from '../src/persistence/cassandra.js';
import { CassandraHistoryStore, createCassandraHistoryBranch } from '../src/persistence/cassandra-history.js';

// The SQL History outbox projects a run into the Cassandra branch whose tree and branch IDs are both the run ID, and
// finds it again by this token; it must match the token of the branch the projection creates.
test('a run branch token names the root branch of the run, whatever info the branch was created with', () => {
  const store = new CassandraHistoryStore({} as CassandraConnection);
  const runId = randomUUID();
  const token = store.runBranchToken(runId);
  assert.deepEqual(token, createCassandraHistoryBranch(runId, { branchId: runId }).branchToken);
  assert.deepEqual(token, createCassandraHistoryBranch(runId, { branchId: runId, info: 'namespace/workflow' }).branchToken);
  // cassandra-history.ts registers the server's persistence protos on the shared root.
  const HistoryBranch = (temporal as unknown as { lookupType(name: string): { decode(data: Uint8Array): unknown } })
    .lookupType('server.api.persistence.v1.HistoryBranch');
  const branch = HistoryBranch.decode(token) as { treeId: string; branchId: string; ancestors: unknown[] };
  assert.equal(branch.treeId, runId);
  assert.equal(branch.branchId, runId);
  assert.deepEqual(branch.ancestors, []);
});

test('a run branch token rejects a run ID that is not a UUID', () => {
  const store = new CassandraHistoryStore({} as CassandraConnection);
  assert.throws(() => store.runBranchToken('not-a-uuid'), /must be a UUID/);
});
