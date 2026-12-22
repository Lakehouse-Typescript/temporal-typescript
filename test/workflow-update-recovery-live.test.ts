import assert from 'node:assert/strict';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import type { WorkflowUpdateState } from '../src/history/workflow-update-state.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { workflowHistoryShardId } from '../src/history/history-shards.js';
import { historyContract, workflowKey, workflowStart } from './support/history-contract-fixtures.js';
import { HISTORY_STORE_TEST_SHARD_COUNT } from './support/history-store-backends.js';

historyContract('pending Workflow Updates recover on the first start and after a restart', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'pending-update');
  await store.startWorkflow(workflowStart(key));
  await store.appendHistory(key, [historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'update-1' }, input: { name: 'change' } } })]);
  const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, HISTORY_STORE_TEST_SHARD_COUNT);
  assert.equal(await store.getWorkflowUpdateAdmissionIndexVersion(shardId), 0);
  if (store.prepareWorkflowUpdateRecoveryPage) {
    assert.deepEqual(await store.prepareWorkflowUpdateRecoveryPage(shardId, 10), { indexVersion: 0 });
    await assert.rejects(store.prepareWorkflowUpdateRecoveryPage(shardId, 0), RangeError);
  }

  for (let start = 0; start < 2; start++) {
    const service = new TemporalWorkflowService(store, { runsBackgroundProcessors: false });
    try {
      await service.initialize();
      const states = (service as unknown as { workflowUpdates: Map<string, WorkflowUpdateState> }).workflowUpdates;
      assert.deepEqual([...states.values()].map(state => [state.updateId, state.request?.input?.name, state.stage]),
        [['update-1', 'change', 1]]);
      assert.equal(await store.getWorkflowUpdateAdmissionIndexVersion(shardId), 1);
      if (store.prepareWorkflowUpdateRecoveryPage) {
        const recovery = await store.prepareWorkflowUpdateRecoveryPage(shardId, 10);
        assert.equal(recovery.indexVersion, 1);
        assert.deepEqual(recovery.page, await store.listWorkflowUpdateAdmissions(shardId, 10));
      }
    } finally {
      await service.close();
    }
  }
});

historyContract('empty update indexes initialize under the shard lock', async ({ store, namespace, t }) => {
  if (!store.prepareWorkflowUpdateRecoveryPage) {
    t.skip('This store does not combine index initialization');
    return;
  }
  const key = workflowKey(namespace.id, 'first-update');
  const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, HISTORY_STORE_TEST_SHARD_COUNT);
  assert.equal(await store.getWorkflowUpdateAdmissionIndexVersion(shardId), 0);
  const pages = await Promise.all([
    store.prepareWorkflowUpdateRecoveryPage(shardId, 10),
    store.prepareWorkflowUpdateRecoveryPage(shardId, 10),
  ]);
  for (const page of pages) assert.deepEqual(page, { indexVersion: 1, page: { records: [] } });

  await store.startWorkflow(workflowStart(key));
  await store.appendHistory(key, [historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'update-1' }, input: { name: 'change' } } })]);
  const page = await store.prepareWorkflowUpdateRecoveryPage(shardId, 10);
  assert.equal(page.indexVersion, 1);
  assert.deepEqual(page.page?.records.map(record => record.updateId), ['update-1']);
});

historyContract('a workflow starting during index initialization remains recoverable', async ({ store, namespace, t }) => {
  if (!store.prepareWorkflowUpdateRecoveryPage) {
    t.skip('This store does not combine index initialization');
    return;
  }
  const key = workflowKey(namespace.id, 'racing-update');
  const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, HISTORY_STORE_TEST_SHARD_COUNT);
  const [page, started] = await Promise.all([
    store.prepareWorkflowUpdateRecoveryPage(shardId, 10),
    store.startWorkflow(workflowStart(key)),
  ]);
  assert.equal(started, true);
  assert.ok(page.indexVersion === 0 || page.indexVersion === 1);
  await store.appendHistory(key, [historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'update-1' }, input: { name: 'change' } } })]);

  const service = new TemporalWorkflowService(store, { runsBackgroundProcessors: false });
  try {
    await service.initialize();
    const states = (service as unknown as { workflowUpdates: Map<string, WorkflowUpdateState> }).workflowUpdates;
    assert.deepEqual([...states.values()].map(state => [state.key.workflowId, state.updateId]), [['racing-update', 'update-1']]);
  } finally {
    await service.close();
  }
});

historyContract('batched recovery prepares empty shards and leaves populated shards for recovery', async ({ store, namespace, t }) => {
  if (!store.prepareEmptyWorkflowUpdateRecoveryShards || !store.prepareWorkflowUpdateRecoveryPage) {
    t.skip('This store does not batch empty shard recovery');
    return;
  }
  const findKey = (shardId: number) => {
    for (let index = 0; index < 10_000; index++) {
      const key = workflowKey(namespace.id, `batch-${shardId}-${index}`);
      if (workflowHistoryShardId(key.namespaceId, key.workflowId, HISTORY_STORE_TEST_SHARD_COUNT) === shardId) return key;
    }
    throw new Error(`Could not find a workflow for shard ${shardId}`);
  };
  const pending = findKey(1);
  await store.startWorkflow(workflowStart(pending));
  const ready = await store.prepareEmptyWorkflowUpdateRecoveryShards([3, 1, 2, 3]);
  assert.deepEqual([...ready].sort(([left], [right]) => left - right), [[2, 1], [3, 1]]);
  assert.equal(await store.getWorkflowUpdateAdmissionIndexVersion(1), 0);
  assert.deepEqual(await store.prepareWorkflowUpdateRecoveryPage(1, 10), { indexVersion: 0 });
  await store.appendHistory(pending, [historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'pending' }, input: { name: 'change' } } })]);
  const indexed = findKey(2);
  await store.startWorkflow(workflowStart(indexed));
  await store.appendHistory(indexed, [historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'indexed' }, input: { name: 'change' } } })]);
  assert.deepEqual([...await store.prepareEmptyWorkflowUpdateRecoveryShards([1, 2, 3])], [[3, 1]]);
  await assert.rejects(store.prepareEmptyWorkflowUpdateRecoveryShards([0]), RangeError);
  await assert.rejects(store.prepareEmptyWorkflowUpdateRecoveryShards(Array(33).fill(1)), RangeError);
  const service = new TemporalWorkflowService(store, { runsBackgroundProcessors: false });
  try {
    await service.initialize();
    const states = (service as unknown as { workflowUpdates: Map<string, WorkflowUpdateState> }).workflowUpdates;
    assert.deepEqual([...states.values()].map(state => state.updateId).sort(), ['indexed', 'pending']);
  } finally {
    await service.close();
  }
});

historyContract('a workflow starting during batched index initialization remains recoverable', async ({ store, namespace, t }) => {
  if (!store.prepareEmptyWorkflowUpdateRecoveryShards) {
    t.skip('This store does not batch empty shard recovery');
    return;
  }
  const key = workflowKey(namespace.id, 'batched-racing-update');
  const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, HISTORY_STORE_TEST_SHARD_COUNT);
  const [, started] = await Promise.all([
    store.prepareEmptyWorkflowUpdateRecoveryShards(Array.from({ length: HISTORY_STORE_TEST_SHARD_COUNT }, (_, i) => i + 1)),
    store.startWorkflow(workflowStart(key)),
  ]);
  assert.equal(started, true);
  await store.appendHistory(key, [historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'race' }, input: { name: 'change' } } })]);
  assert.equal((await store.prepareEmptyWorkflowUpdateRecoveryShards([shardId])).has(shardId), false);
  const service = new TemporalWorkflowService(store, { runsBackgroundProcessors: false });
  try {
    await service.initialize();
    const states = (service as unknown as { workflowUpdates: Map<string, WorkflowUpdateState> }).workflowUpdates;
    assert.deepEqual([...states.values()].map(state => state.updateId), ['race']);
  } finally {
    await service.close();
  }
});
