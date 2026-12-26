import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ActivityTimeoutConflictError, WorkflowHistoryConflictError, type NewTask, type WorkflowKey } from '../src/domain.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { createFakeHistoryRuntime } from './support/cassandra-fake.js';
import {
  historyContract, markerEvent, newNamespace, workflowKey, workflowStart,
} from './support/history-contract-fixtures.js';

type TimeoutStore = Pick<NativeAsyncEventStore,
  'startWorkflow' | 'getWorkflow' | 'appendHistory' | 'leaseTask' | 'appendSignalHistory' | 'completeTaskAndAppendHistory' | 'listHistory'>;

const name = 'stale activity timeouts preserve leases until one current timeout retires them all';

async function checkTimeouts(store: TimeoutStore, key: WorkflowKey): Promise<void> {
  await store.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true }));
  const now = Date.now();
  const timeout = (timeoutType: NonNullable<NewTask['timeoutType']>, availableAt: number): NewTask => ({
    ...key, kind: 'timeout', taskQueue: '', scheduledEventId: 3, timeoutType, availableAt,
  });
  await store.appendHistory(key, [markerEvent(3)], [
    timeout('activity-schedule-to-start', now - 2), timeout('activity-heartbeat', now - 1),
  ]);
  const lease = () => store.leaseTask(key.namespaceId, '', 'timeout', 'timer-worker', 60_000);
  const first = await lease();
  const second = await lease();
  assert.ok(first && second);
  const [start, heartbeat] = first.timeoutType === 'activity-schedule-to-start' ? [first, second] : [second, first];

  const beforeUpdate = await store.getWorkflow(key);
  assert.ok(beforeUpdate);
  // Updating the activity leaves the next event ID unchanged. Rejected timeouts must preserve both leases.
  assert.equal(await store.appendSignalHistory(key, 4, [], [], undefined, undefined, undefined, {
    activityExecutionStateUpdate: { ...key, scheduledEventId: 3, state: 'started', attempt: 1, startedAt: now, requestId: 'poll' },
    activityHeartbeatUpdate: { scheduledEventId: 3, updatedAt: now, details: new Uint8Array() },
  }), 'appended');
  const current = await store.getWorkflow(key);
  assert.ok(current);
  assert.equal(current.nextEventId, beforeUpdate.nextEventId);
  const options = { replaceActivityTimeoutsForScheduledEventId: 3 };
  for (const stale of [beforeUpdate, { ...current, nextEventId: current.nextEventId - 1 }]) {
    await assert.rejects(store.completeTaskAndAppendHistory(start.taskToken, key, [], {
      ...options, expectedWorkflowVersion: stale,
    }), WorkflowHistoryConflictError);
  }
  await assert.rejects(store.completeTaskAndAppendHistory(start.taskToken, key, [markerEvent(4)], {
    ...options, activityTimeoutCheck: { kind: 'unstarted' },
  }), ActivityTimeoutConflictError);
  await assert.rejects(store.completeTaskAndAppendHistory(heartbeat.taskToken, key, [], {
    ...options, activityTimeoutCheck: { kind: 'heartbeat', updatedAt: now - 1 },
  }), ActivityTimeoutConflictError);
  assert.equal((await store.listHistory(key)).length, 3);

  assert.equal(await store.completeTaskAndAppendHistory(heartbeat.taskToken, key, [markerEvent(4)], {
    ...options, expectedWorkflowVersion: current, activityTimeoutCheck: { kind: 'heartbeat', updatedAt: now },
  }), true);
  assert.equal(await store.completeTaskAndAppendHistory(start.taskToken, key, [markerEvent(5)]), false);
  assert.equal((await store.listHistory(key)).length, 4);
}

historyContract(name, async ({ store, namespace }) => {
  await checkTimeouts(store, workflowKey(namespace.id, 'timeout-race'));
});

test(`Cassandra: ${name}`, async t => {
  const { runtime } = await createFakeHistoryRuntime();
  t.after(() => runtime.close());
  const namespace = await runtime.ensureNamespace(newNamespace());
  await checkTimeouts(runtime, workflowKey(namespace.id, 'timeout-race'));
});
