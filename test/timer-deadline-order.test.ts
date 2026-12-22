import assert from 'node:assert/strict';
import { test } from 'node:test';
import { command, withDriver } from './support/workflow-driver.js';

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
