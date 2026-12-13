import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  command,
  EventType,
  jsonPayloads,
  withDriver,
  type RpcResponse,
  type WorkflowDriver,
} from './support/workflow-driver.js';

// A worker reports its build ID on each task it finishes (`workerVersion`; only RespondWorkflowTaskCompleted calls it
// `workerVersionStamp`) and polls with build-ID capabilities. Temporal records both on the task's events, which is what
// `describe` and the reset-point build IDs read back.
const NAMESPACE = 'worker-version-stamps';
const ACTIVITY_QUEUE = 'activity-queue';

function eventOfType(history: RpcResponse[], type: number): RpcResponse {
  const event = history.find(candidate => Number(candidate.eventType) === type);
  assert.ok(event, `history has an ${EventType[type]} event`);
  return event;
}

async function startedActivity(driver: WorkflowDriver, workflowId: string): Promise<{ task: RpcResponse; taskQueue: string }> {
  const { taskQueue } = await driver.startAndComplete(workflowId, [command.scheduleActivity('a1', {})]);
  const task = await driver.pollActivityTask(ACTIVITY_QUEUE, {
    workerVersionCapabilities: { buildId: 'poller-build', useVersioning: false },
  });
  return { task, taskQueue };
}

test('a completed activity records the build ID its poller and its completion reported', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { task } = await startedActivity(driver, 'completed');
    await driver.rpc('respondActivityTaskCompleted', {
      taskToken: task.taskToken, result: jsonPayloads('ok'), identity: 'worker',
      workerVersion: { buildId: 'completing-build' },
    });
    const history = await driver.history('completed');
    const started = eventOfType(history, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED).activityTaskStartedEventAttributes;
    assert.equal(started.workerVersion?.buildId, 'poller-build');
    const completed = eventOfType(history, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).activityTaskCompletedEventAttributes;
    assert.equal(completed.workerVersion?.buildId, 'completing-build');
  });
});

test('a failed activity records the build ID its failure reported', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { task } = await startedActivity(driver, 'failed');
    await driver.rpc('respondActivityTaskFailed', {
      taskToken: task.taskToken, identity: 'worker', workerVersion: { buildId: 'failing-build' },
      failure: { message: 'boom', applicationFailureInfo: { type: 'Fatal', nonRetryable: true } },
    });
    const failed = eventOfType(await driver.history('failed'), EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED)
      .activityTaskFailedEventAttributes;
    assert.equal(failed.workerVersion?.buildId, 'failing-build');
  });
});

test('a canceled activity records the build ID its cancellation reported', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { task, taskQueue } = await startedActivity(driver, 'canceled');
    const scheduled = eventOfType(await driver.history('canceled'), EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED);
    await driver.rpc('signalWorkflowExecution', { workflowExecution: { workflowId: 'canceled' }, signalName: 'wake' });
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(taskQueue),
      [command.requestCancelActivity(Number(scheduled.eventId))]);
    await driver.rpc('respondActivityTaskCanceled', {
      taskToken: task.taskToken, identity: 'worker', workerVersion: { buildId: 'canceling-build' },
    });
    const canceled = eventOfType(await driver.history('canceled'), EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED)
      .activityTaskCanceledEventAttributes;
    assert.equal(canceled.workerVersion?.buildId, 'canceling-build');
  });
});

test('a failed workflow task records the build ID its failure reported', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { taskQueue } = await driver.startAndComplete('workflow-task-failed', []);
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'workflow-task-failed' }, signalName: 'wake',
    });
    const task = await driver.pollWorkflowTask(taskQueue);
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: task.taskToken, identity: 'worker', cause: 1, failure: { message: 'nondeterminism' },
      workerVersion: { buildId: 'failing-build' },
    });
    const failed = eventOfType(await driver.history('workflow-task-failed'), EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED)
      .workflowTaskFailedEventAttributes;
    assert.equal(failed.workerVersion?.buildId, 'failing-build');
  });
});
