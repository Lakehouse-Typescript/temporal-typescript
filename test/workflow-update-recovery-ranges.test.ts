import assert from 'node:assert/strict';
import { test } from 'node:test';
import { HistoryShardOwnershipLostError } from '../src/domain.js';
import { WorkflowUpdates, type WorkflowUpdatesHost } from '../src/history/workflows/workflow-updates.js';

test('recovery checks new ranges and keeps verified ranges without repeating shard reads', async () => {
  const recovered = new Map([[1, 10], [2, 20], [4, 40]]);
  const ranges = [{ shardId: 1, rangeId: 10 }, { shardId: 2, rangeId: 21 }, { shardId: 3, rangeId: 30 }];
  let snapshots = 0;
  const store = {
    listOwnedHistoryShardRanges: async () => { snapshots++; return ranges; },
    listOwnedHistoryShardIds: async () => { throw new Error('Unexpected individual ownership scan'); },
    getHistoryShardInfo: async () => { throw new Error('Unexpected individual range read'); },
    ownsHistoryShard: async () => { throw new Error('Unexpected individual ownership read'); },
    getWorkflowUpdateAdmissionIndexVersion: async () => 1,
    listWorkflowUpdateAdmissions: async () => ({ records: [] }),
  };
  const updates = new WorkflowUpdates({
    asyncStore: store, workflowUpdateRecoveredRanges: recovered,
    workflowUpdates: new Map(), speculativeWorkflowTasks: new Map(),
  } as unknown as WorkflowUpdatesHost);

  await updates.recoverAdmittedWorkflowUpdates();
  assert.equal(snapshots, 2);
  assert.deepEqual([...recovered].sort(), [[1, 10], [2, 21], [3, 30]]);
  snapshots = 0;
  await updates.recoverAdmittedWorkflowUpdates();
  assert.equal(snapshots, 1);
});

test('recovery checks ownership again before recording a new range', async () => {
  const recovered = new Map<number, number>();
  let reads = 0;
  const store = {
    listOwnedHistoryShardRanges: async () => [{ shardId: 1, rangeId: ++reads === 1 ? 10 : 11 }],
    getHistoryShardInfo: async () => { throw new Error('Unexpected individual range read'); },
    ownsHistoryShard: async () => { throw new Error('Unexpected individual ownership read'); },
    getWorkflowUpdateAdmissionIndexVersion: async () => 1,
    listWorkflowUpdateAdmissions: async () => ({ records: [] }),
  };
  const updates = new WorkflowUpdates({
    asyncStore: store, workflowUpdateRecoveredRanges: recovered,
    workflowUpdates: new Map(), speculativeWorkflowTasks: new Map(),
  } as unknown as WorkflowUpdatesHost);
  await updates.recoverAdmittedWorkflowUpdates();
  assert.equal(recovered.size, 0);
});

test('a shard lost during recovery leaves other verified ranges recoverable', async () => {
  const recovered = new Map<number, number>();
  const ranges = [{ shardId: 1, rangeId: 10 }, { shardId: 2, rangeId: 20 }];
  let snapshots = 0;
  const store = {
    listOwnedHistoryShardRanges: async () => ++snapshots === 1 ? ranges : ranges.slice(1),
    getWorkflowUpdateAdmissionIndexVersion: async (shardId: number) => {
      if (shardId === 1) throw new HistoryShardOwnershipLostError(shardId);
      return 1;
    },
    listWorkflowUpdateAdmissions: async () => ({ records: [] }),
  };
  const updates = new WorkflowUpdates({
    asyncStore: store, workflowUpdateRecoveredRanges: recovered,
    workflowUpdates: new Map(), speculativeWorkflowTasks: new Map(),
  } as unknown as WorkflowUpdatesHost);
  await updates.recoverAdmittedWorkflowUpdates();
  assert.deepEqual([...recovered], [[2, 20]]);
});

test('batched recovery uses empty results and falls back when a lease changes', async () => {
  const ranges = [{ shardId: 1, rangeId: 10 }, { shardId: 2, rangeId: 20 }, { shardId: 3, rangeId: 30 }];
  const recovered = new Map<number, number>();
  const individual: number[] = [];
  let snapshots = 0;
  let loseLease = false;
  const store = {
    listOwnedHistoryShardRanges: async () => ++snapshots % 2 === 0 && loseLease ? ranges.slice(1) : ranges,
    prepareEmptyWorkflowUpdateRecoveryShards: async (ids: number[]) => {
      assert.deepEqual(ids, [1, 2, 3]);
      if (loseLease) throw new HistoryShardOwnershipLostError(1);
      return new Map([[1, 1], [3, 2]]);
    },
    prepareWorkflowUpdateRecoveryPage: async (id: number) => {
      individual.push(id);
      if (loseLease && id === 1) throw new HistoryShardOwnershipLostError(id);
      return { indexVersion: 1, page: { records: [] } };
    },
  };
  const updates = new WorkflowUpdates({
    asyncStore: store, workflowUpdateRecoveredRanges: recovered,
    workflowUpdates: new Map(), speculativeWorkflowTasks: new Map(),
  } as unknown as WorkflowUpdatesHost);
  await updates.recoverAdmittedWorkflowUpdates();
  assert.deepEqual(individual, [2]);
  assert.deepEqual([...recovered], [[1, 10], [2, 20], [3, 30]]);
  recovered.clear();
  individual.length = 0;
  snapshots = 0;
  loseLease = true;
  await updates.recoverAdmittedWorkflowUpdates();
  assert.deepEqual(individual, [1, 2, 3]);
  assert.deepEqual([...recovered], [[2, 20], [3, 30]]);
});

test('recovery retains completed ranges when a later batch fails', async () => {
  const recovered = new Map<number, number>();
  const ranges = Array.from({ length: 5 }, (_, index) => ({ shardId: index + 1, rangeId: index + 10 }));
  const store = {
    listOwnedHistoryShardRanges: async () => ranges,
    getWorkflowUpdateAdmissionIndexVersion: async (shardId: number) => {
      if (shardId === 5) throw new Error('Storage unavailable');
      return 1;
    },
    listWorkflowUpdateAdmissions: async () => ({ records: [] }),
  };
  const updates = new WorkflowUpdates({
    asyncStore: store, workflowUpdateRecoveredRanges: recovered,
    workflowUpdates: new Map(), speculativeWorkflowTasks: new Map(),
  } as unknown as WorkflowUpdatesHost);
  await assert.rejects(updates.recoverAdmittedWorkflowUpdates(), /Storage unavailable/);
  assert.deepEqual([...recovered], [[1, 10], [2, 11], [3, 12], [4, 13]]);
});

test('stores without range snapshots still verify ownership around recovery', async () => {
  const recovered = new Map<number, number>();
  let infoReads = 0;
  let ownershipReads = 0;
  const store = {
    listOwnedHistoryShardIds: async () => [1],
    getHistoryShardInfo: async () => {
      infoReads++;
      return { shardId: 1, rangeId: 10, leaseUntil: Date.now() + 60_000, ownerId: 'test' };
    },
    ownsHistoryShard: async () => { ownershipReads++; return true; },
    getWorkflowUpdateAdmissionIndexVersion: async () => 1,
    listWorkflowUpdateAdmissions: async () => ({ records: [] }),
  };
  const updates = new WorkflowUpdates({
    asyncStore: store, workflowUpdateRecoveredRanges: recovered,
    workflowUpdates: new Map(), speculativeWorkflowTasks: new Map(),
  } as unknown as WorkflowUpdatesHost);
  await updates.recoverAdmittedWorkflowUpdates();
  assert.deepEqual([...recovered], [[1, 10]]);
  assert.equal(infoReads, 2);
  assert.equal(ownershipReads, 2);
});

test('recovery uses the fenced first page and rebuilds before reading an uninitialized index', async () => {
  const calls: string[] = [];
  const cursor = { namespaceId: 'ns', workflowId: 'wf', runId: 'run', updateId: 'update' };
  const store = {
    listOwnedHistoryShardRanges: async () => [{ shardId: 1, rangeId: 10 }, { shardId: 2, rangeId: 20 }],
    prepareWorkflowUpdateRecoveryPage: async (shardId: number) => {
      calls.push(`first-${shardId}`);
      return shardId === 1 ? { indexVersion: 1, page: { records: [], nextCursor: cursor } } : { indexVersion: 0 };
    },
    getWorkflowUpdateAdmissionIndexVersion: async () => { throw new Error('Unexpected version read'); },
    listOpenWorkflowsByHistoryShard: async (shardId: number) => {
      calls.push(`rebuild-${shardId}`);
      return { records: [] };
    },
    setWorkflowUpdateAdmissionIndexVersion: async (shardId: number) => { calls.push(`version-${shardId}`); },
    listWorkflowUpdateAdmissions: async (shardId: number, _size: number, next?: typeof cursor) => {
      calls.push(`page-${shardId}-${next ? 'next' : 'first'}`);
      return { records: [] };
    },
  };
  const recovered = new Map<number, number>();
  const updates = new WorkflowUpdates({
    asyncStore: store, workflowUpdateRecoveredRanges: recovered,
    workflowUpdates: new Map(), speculativeWorkflowTasks: new Map(),
  } as unknown as WorkflowUpdatesHost);
  await updates.recoverAdmittedWorkflowUpdates();
  assert.deepEqual([...recovered], [[1, 10], [2, 20]]);
  assert.ok(calls.includes('page-1-next'));
  assert.ok(!calls.includes('page-1-first'));
  assert.ok(calls.indexOf('rebuild-2') < calls.indexOf('version-2'));
  assert.ok(calls.indexOf('version-2') < calls.indexOf('page-2-first'));
});
