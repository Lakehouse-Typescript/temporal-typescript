import assert from 'node:assert/strict';
import { test } from 'node:test';
import { startInProcessService } from './support/in-process-service.js';
import { command, EventType, WorkflowDriver } from './support/workflow-driver.js';

test('matching handoffs do not count as activity attempts', async () => {
  const harness = await startInProcessService();
  try {
    await harness.rpc('registerNamespace', { namespace: 'attempts', workflowExecutionRetentionPeriod: { seconds: 86400 } });
    const driver = new WorkflowDriver(harness, 'attempts');
    const runId = await driver.start('workflow');
    const workflowTask = await driver.pollWorkflowTask('workflow-queue');
    await driver.completeWorkflowTask(workflowTask, [command.scheduleActivity('activity', {
      retryPolicy: { initialInterval: { nanos: 1_000_000 }, maximumAttempts: 2 },
    })]);
    const namespaceId = harness.store.getNamespaceByName('attempts')!.id;
    for (let handoff = 0; handoff < 14; handoff++) {
      const leased = harness.store.leaseTask(namespaceId, 'activity-queue', 'activity', 'matching', 30_000);
      assert.ok(leased);
      assert.equal(harness.store.requeueExpiredTasks(Date.now() + 31_000), 1);
    }
    const first = await driver.pollActivityTask('activity-queue');
    assert.equal(first.attempt, 1);
    await driver.rpc('respondActivityTaskFailed', {
      taskToken: first.taskToken, identity: 'worker', failure: { message: 'retry', applicationFailureInfo: { type: 'Retry' } },
    });
    await new Promise(resolve => setTimeout(resolve, 10));
    const second = await driver.pollActivityTask('activity-queue');
    assert.equal(second.attempt, 2);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: second.taskToken, identity: 'worker' });
    const history = await driver.rpc('getWorkflowExecutionHistory', { execution: { workflowId: 'workflow', runId } });
    const starts = history.history.events.filter((event: { eventType: number }) =>
      event.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED);
    assert.equal(starts.length, 1);
    assert.equal(starts[0].activityTaskStartedEventAttributes.attempt, 2);
  } finally {
    await harness.close();
  }
});
