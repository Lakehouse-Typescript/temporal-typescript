import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { command, timestampMs, withDriver } from './support/workflow-driver.js';

test('an overdue timer does not decode unrelated marker payloads to check virtual time', async t => {
  await withDriver('timer-decodes', async driver => {
    t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
    await driver.startAndComplete('timers', [
      ...Array.from({ length: 100 }, (_, i) => command.recordMarker(`old-${i}`)),
      command.startTimer('due', 1),
    ]);
    t.mock.timers.tick(2_000);
    const decode = t.mock.method(temporal.api.history.v1.HistoryEvent, 'decode');
    await driver.harness.service.processDueTimers();
    const markers = decode.mock.calls.filter(call => call.result?.markerRecordedEventAttributes);
    decode.mock.restore();
    assert.equal(markers.length, 0);
    assert.deepEqual((await driver.historyNames('timers')).slice(-2), ['TIMER_FIRED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

test('two timers advanced to the same future deadline record one time skip and wake the workflow once', async t => {
  await withDriver('timer-skip', async driver => {
    const now = Date.now();
    t.mock.timers.enable({ apis: ['Date'], now });
    const workflowId = 'timer-skip';
    const { runId } = await driver.startAndComplete(workflowId, [
      command.startTimer('one', 60), command.startTimer('two', 60),
    ]);
    const { store, service } = driver.harness;
    const key = { namespaceId: store.getNamespaceByName(driver.namespace)!.id, workflowId, runId };
    const deadline = now + 60_000;
    // The tasks became due before the clock transition was persisted.
    assert.equal(store.advanceWorkflowTimeSkippingTasks(key, deadline, now).taskCount, 2);
    await service.processDueTimers();
    const events = await driver.history(workflowId);
    const targets = events.flatMap(event => event.workflowExecutionTimeSkippingTransitionedEventAttributes
      ? [timestampMs(event.workflowExecutionTimeSkippingTransitionedEventAttributes.targetTime)] : []);
    assert.deepEqual(targets, [deadline]);
    assert.equal(events.filter(event => event.timerFiredEventAttributes).length, 2);
    assert.equal(store.countQueuedTasks(key.namespaceId, 'timer-skip-queue', 'workflow'), 1);
  });
});

test('fires overdue timers in deadline order', async () => {
  await withDriver('timer-deadline-order', async driver => {
    await driver.start('timer-order');
    const task = await driver.pollWorkflowTask('timer-order-queue');
    await driver.completeWorkflowTask(task, [
      command.startTimer('late', 3),
      command.startTimer('early', 1),
      command.startTimer('middle', 2),
    ]);
    const now = Date.now;
    const afterAllDeadlines = now() + 5_000;
    Date.now = () => afterAllDeadlines;
    try {
      await driver.harness.service.processDueTimers();
    } finally {
      Date.now = now;
    }
    const fired = (await driver.history('timer-order'))
      .flatMap(event => event.timerFiredEventAttributes ? [event.timerFiredEventAttributes.timerId] : []);
    assert.deepEqual(fired, ['early', 'middle', 'late']);
  });
});
