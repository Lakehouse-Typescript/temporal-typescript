import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EventType, historyEvent } from '../src/history/events.js';
import { startInProcessService } from './support/in-process-service.js';
import { command, registerNamespace, WorkflowDriver } from './support/workflow-driver.js';

// int64 fields of decoded History events are Long objects, not numbers. These tests cover lookups that compared them
// to numbers with ===, which never matched.

test('a timer task delivered again after its timer fired does not fire it a second time', async () => {
  const harness = await startInProcessService();
  try {
    await registerNamespace(harness, 'timers');
    const driver = new WorkflowDriver(harness, 'timers');
    const { runId } = await driver.startAndComplete('napper', [command.startTimer('nap', 1)]);
    const timerStartedEventId = (await driver.history('napper')).findIndex(event =>
      event.eventType === EventType.EVENT_TYPE_TIMER_STARTED) + 1;
    assert.ok(timerStartedEventId > 0);
    await new Promise(resolve => setTimeout(resolve, 1_100));
    await harness.service.processDueTimers();
    const fired = async () => (await driver.historyNames('napper')).filter(name => name.includes('TIMER_FIRED')).length;
    assert.equal(await fired(), 1);

    const namespaceId = harness.store.getNamespaceByName('timers')!.id;
    harness.store.enqueueTask({
      namespaceId, workflowId: 'napper', runId, kind: 'timer', taskQueue: '', scheduledEventId: timerStartedEventId,
      availableAt: Date.now(),
    });
    await harness.service.processDueTimers();
    assert.equal(await fired(), 1, 'the duplicate task is dropped');
  } finally {
    await harness.close();
  }
});

test('the latest start of an activity is found by its scheduled event ID', async () => {
  const harness = await startInProcessService();
  try {
    const history = [
      historyEvent(5, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, 'activityTaskScheduledEventAttributes', { activityId: 'a' }),
      historyEvent(6, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, 'activityTaskScheduledEventAttributes', { activityId: 'b' }),
      historyEvent(7, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED, 'activityTaskStartedEventAttributes', { scheduledEventId: 5, attempt: 1 }),
      historyEvent(8, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED, 'activityTaskStartedEventAttributes', { scheduledEventId: 6, attempt: 1 }),
    ];
    const service = harness.service as unknown as {
      latestActivityStart(history: Uint8Array[], scheduledEventId: number): Uint8Array | undefined;
    };
    assert.equal(service.latestActivityStart(history, 5), history[2]);
    assert.equal(service.latestActivityStart(history, 6), history[3]);
    assert.equal(service.latestActivityStart(history, 9), undefined);
  } finally {
    await harness.close();
  }
});
