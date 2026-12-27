import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeCassandraHistoryShardInfo, encodeCassandraHistoryShardInfo } from '../src/persistence/cassandra-history-shards.js';
import { getCassandraActivityExecutionState, setCassandraActivityExecutionState } from '../src/persistence/cassandra-workflow-record-codec.js';
import { emptyCassandraWorkflowMutableStateMaps } from '../src/persistence/cassandra-workflows.js';

test('Cassandra keeps leading U+FEFF in activity identities and queue names', () => {
  const state = {
    namespaceId: 'ns', workflowId: 'workflow', runId: 'run',
    scheduledEventId: 1, state: 'started' as const, startedAt: 1234, attempt: 1,
    requestId: '\ufeffrequest', identity: '\ufeffworker', workerControlTaskQueue: '\ufeffqueue',
  };
  const maps = setCassandraActivityExecutionState(emptyCassandraWorkflowMutableStateMaps(), state);
  const result = getCassandraActivityExecutionState(maps, state, 1);
  assert.equal(result?.identity, state.identity);
  assert.equal(result?.requestId, state.requestId);
  assert.equal(result?.workerControlTaskQueue, state.workerControlTaskQueue);
});

test('Cassandra shard owner strings round-trip across short and large fields', () => {
  for (const owner of ['\ufeffowner', 'w'.repeat(150_000)]) {
    const info = { shardId: 1, rangeId: 2n, owner };
    assert.deepEqual(decodeCassandraHistoryShardInfo(encodeCassandraHistoryShardInfo(info)), info);
  }
});
