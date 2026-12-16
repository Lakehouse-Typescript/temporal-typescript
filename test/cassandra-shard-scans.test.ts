import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  CassandraPrimaryTaskProcessing,
  type CassandraPrimaryTaskProcessingHost,
} from '../src/persistence/cassandra-primary-history-task-processing.js';
import {
  CassandraPrimaryWorkflowQueries,
  type CassandraPrimaryWorkflowQueriesHost,
} from '../src/persistence/cassandra-primary-history-queries.js';
import {
  CassandraPrimaryHistoryTaskQueue,
  type CassandraPrimaryHistoryTaskQueueHost,
} from '../src/persistence/cassandra-primary-history-history-tasks.js';

const shards = Array.from({ length: 100 }, (_, index) => index + 1);
const emptyOutbox = { processed: 0, failures: 0, scanned: 0, nextTaskId: 0n, exhausted: true };

test('Cassandra stops a due-task scan between shards during shutdown', async () => {
  const visited: number[] = [];
  let stopping = false;
  const host = {
    isLocalActiveNamespace: async () => true,
    shardCoordinator: { ownedShardIds: async () => shards },
    requiredOwnedShardRangeId: async (shard: number) => { visited.push(shard); return 1n; },
    historyTasks: {
      backfillDueIndex: async () => true,
      getDueIndexedTasks: async () => { stopping = true; return { tasks: [] }; },
    },
  } as unknown as CassandraPrimaryHistoryTaskQueueHost;
  const queue = new CassandraPrimaryHistoryTaskQueue(host);
  assert.equal(await queue.leaseTask('namespace', '', 'worker-command', 'worker', 1_000, () => stopping), undefined);
  assert.equal(visited.length, 1);
});

test('Cassandra task scans advance past the shards visited in each pass', async () => {
  const matching: number[] = [];
  const transfers: number[] = [];
  const host = {
    shardCoordinator: { ownedShardIds: async () => shards },
    requiredOwnedShardRangeId: async () => 1n,
    matchingOutbox: {
      processShard: async (shard: number) => { matching.push(shard); return emptyOutbox; },
    },
    processWorkflowQueryOutboxBatch: async () => emptyOutbox,
    historyTasks: {
      backfillDueIndex: async (shard: number) => { transfers.push(shard); return false; },
      getTasks: async () => ({ tasks: [] }),
    },
  } as unknown as CassandraPrimaryTaskProcessingHost;
  const processor = new CassandraPrimaryTaskProcessing(host);
  for (let pass = 0; pass < 4; pass += 1) {
    await processor.processTransferTasks(100, async () => undefined);
  }
  assert.deepEqual(matching, [...shards, ...shards.slice(0, 28)]);
  assert.deepEqual(transfers, [...shards, ...shards.slice(0, 28)]);
});

test('Cassandra query outbox scans cover each shard before revisiting it', async () => {
  const visited: number[] = [];
  const host = {
    shardCoordinator: { ownedShardIds: async () => shards },
    requiredOwnedShardRangeId: async () => 1n,
    workflowQueries: {
      processShard: async (shard: number) => { visited.push(shard); return emptyOutbox; },
    },
  } as unknown as CassandraPrimaryWorkflowQueriesHost;
  const queries = new CassandraPrimaryWorkflowQueries(host);
  for (let pass = 0; pass < 4; pass += 1) await queries.processWorkflowQueryOutboxBatch(100);
  assert.deepEqual(visited, [...shards, ...shards.slice(0, 28)]);
});
