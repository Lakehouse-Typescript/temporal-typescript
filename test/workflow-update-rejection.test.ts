import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { WorkflowKey } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { workflowUpdateStorageKey } from '../src/history/workflow-update-protocol.js';
import type { WorkflowUpdateState } from '../src/history/workflow-update-state.js';
import { WorkflowUpdates, type WorkflowUpdatesHost } from '../src/history/workflows/workflow-updates.js';

const key: WorkflowKey = { namespaceId: 'ns', workflowId: 'workflow', runId: 'run' };

function rejectionHarness(states: WorkflowUpdateState[], history: Uint8Array[] = [], exists = true) {
  const updates = new Map(states.map(state => [workflowUpdateStorageKey(state.key, state.updateId), state]));
  const reads: string[] = [];
  const discarded: string[] = [];
  const service = new WorkflowUpdates({
    workflowUpdates: updates,
    asyncStore: {
      getWorkflow: async () => { reads.push('workflow'); return exists ? {} : undefined; },
      listHistory: async () => { reads.push('history'); return history; },
      discardWorkflowUpdateCallbackDeliveries: async (_key: WorkflowKey, id: string) => { discarded.push(id); },
    },
  } as unknown as WorkflowUpdatesHost);
  return { service, updates, reads, discarded };
}

test('skips History reads when this task has no admitted Updates to reject', async () => {
  const otherKey = { ...key, runId: 'other-run' };
  const { service, reads, discarded } = rejectionHarness([
    { key, updateId: 'other-task', stage: 1, sentTaskToken: 'other' },
    { key, updateId: 'accepted', stage: 2, sentTaskToken: 'task' },
    { key: otherKey, updateId: 'other-run', stage: 1, sentTaskToken: 'task' },
  ]);
  await service.rejectUnprocessedWorkflowUpdates(key, 'task');
  assert.deepEqual(reads, []);
  assert.deepEqual(discarded, []);
});

test('rejects an admitted Update only after checking committed History', async () => {
  const state: WorkflowUpdateState = { key, updateId: 'update', stage: 1, sentTaskToken: 'task', waiters: 1 };
  const pending = rejectionHarness([state]);
  await pending.service.rejectUnprocessedWorkflowUpdates(key, 'task');
  assert.deepEqual(pending.reads, ['workflow', 'history']);
  assert.deepEqual(pending.discarded, ['update']);
  assert.equal(pending.updates.get(workflowUpdateStorageKey(key, 'update'))?.stage, 3);

  const accepted = historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
    'workflowExecutionUpdateAcceptedEventAttributes', { protocolInstanceId: 'update' });
  const committed = rejectionHarness([state], [accepted]);
  await committed.service.rejectUnprocessedWorkflowUpdates(key, 'task');
  assert.deepEqual(committed.reads, ['workflow', 'history']);
  assert.deepEqual(committed.discarded, []);
  assert.equal(committed.updates.get(workflowUpdateStorageKey(key, 'update'))?.stage, 1);
});

test('settles a delivered Update if its workflow has been removed', async () => {
  const { service, reads, discarded, updates } = rejectionHarness([
    { key, updateId: 'update', stage: 1, sentTaskToken: 'task' },
  ], [], false);
  await service.rejectUnprocessedWorkflowUpdates(key, 'task');
  assert.deepEqual(reads, ['workflow']);
  assert.deepEqual(discarded, ['update']);
  assert.equal(updates.size, 0);
});
