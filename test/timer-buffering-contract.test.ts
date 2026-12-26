import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowHistoryConflictError, type WorkflowKey } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { createFakeHistoryRuntime } from './support/cassandra-fake.js';
import {
  eventTypes, historyContract, newNamespace, workflowKey, workflowStart, workflowTaskScheduledEvent, workflowTaskStartedEvent,
} from './support/history-contract-fixtures.js';

const name = 'a stale timer write keeps its lease and cannot buffer a workflow task schedule';
const queue = 'contract-queue';

async function checkTimer(
  store: Pick<NativeAsyncEventStore, 'startWorkflow' | 'appendHistory' | 'leaseTask' | 'completeTaskAndAppendHistory' |
    'listBufferedWorkflowEvents'>,
  key: WorkflowKey,
  startTask: () => Promise<void>,
): Promise<void> {
  await store.startWorkflow(workflowStart(key));
  const started = historyEvent(2, EventType.EVENT_TYPE_TIMER_STARTED, 'timerStartedEventAttributes',
    { timerId: 't', startToFireTimeout: { seconds: 1 } });
  await store.appendHistory(key, [started], [
    { ...key, kind: 'timer', taskQueue: '', scheduledEventId: 2, availableAt: Date.now() - 1 },
  ]);
  const timer = await store.leaseTask(key.namespaceId, '', 'timer', 'timer-worker', 60_000);
  assert.ok(timer);
  const fired = (id: number) => historyEvent(id, EventType.EVENT_TYPE_TIMER_FIRED, 'timerFiredEventAttributes',
    { timerId: 't', startedEventId: 2 });
  const schedule = (id: number) => ({ ...key, kind: 'workflow' as const, taskQueue: queue, scheduledEventId: id });
  await store.appendHistory(key, [workflowTaskScheduledEvent(3, queue)], [schedule(3)]);
  await startTask();
  await assert.rejects(store.completeTaskAndAppendHistory(timer.taskToken, key, [
    fired(3), workflowTaskScheduledEvent(4, queue),
  ], { newTasks: [schedule(4)] }), WorkflowHistoryConflictError);
  assert.deepEqual(await store.listBufferedWorkflowEvents(key), []);
  assert.equal(await store.completeTaskAndAppendHistory(timer.taskToken, key, [fired(5)]), true);
  assert.deepEqual(eventTypes(await store.listBufferedWorkflowEvents(key)), [EventType.EVENT_TYPE_TIMER_FIRED]);
}

historyContract(name, async ({ store, namespace }) => {
  await checkTimer(store, workflowKey(namespace.id, 'timer-race'), async () => {
    const leased = await store.leaseTaskAndAppendHistory(namespace.id, queue, 'workflow', 'worker', 60_000,
      (task, _workflow, eventId) => workflowTaskStartedEvent(eventId, task.scheduledEventId));
    assert.ok(leased);
  });
});

test(`Cassandra: ${name}`, async t => {
  const { runtime } = await createFakeHistoryRuntime();
  t.after(() => runtime.close());
  const namespace = await runtime.ensureNamespace(newNamespace());
  const key = workflowKey(namespace.id, 'timer-race');
  await checkTimer(runtime, key, () => runtime.appendHistory(key, [workflowTaskStartedEvent(4, 3)]));
});
