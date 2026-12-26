import assert from 'node:assert/strict';
import { test } from 'node:test';
import { interposeOnce, startInProcessService, startPeerService } from './support/in-process-service.js';
import { command, registerNamespace, withDriver, WorkflowDriver } from './support/workflow-driver.js';

const workflowId = 'orders';
const queue = 'orders-queue';

function refresh(driver: WorkflowDriver, runId: string) {
  const namespaceId = driver.harness.store.getNamespaceByName(driver.namespace)!.id;
  return driver.harness.service.refreshWorkflowTasks({ namespaceId, execution: { workflowId, runId } });
}

test('refresh keeps running workflow and activity tokens valid and rebuilds queued activities', async () => {
  await withDriver('refresh-leases', async driver => {
    const runId = await driver.start(workflowId);
    const first = await driver.pollWorkflowTask(queue);
    await refresh(driver, runId);
    await driver.completeWorkflowTask(first, [
      command.scheduleActivity('charge'),
      command.scheduleActivity('ship', { taskQueue: { name: 'shipping' } }),
    ]);
    const charge = await driver.pollActivityTask('activity-queue');
    await refresh(driver, runId);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: charge.taskToken });
    const ship = await driver.pollActivityTask('shipping');
    assert.equal(ship.activityId, 'ship');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: ship.taskToken });
    assert.equal(await driver.pollActivityTaskOrNone('shipping'), undefined);
    assert.equal((await driver.historyNames(workflowId)).filter(name => name === 'ACTIVITY_TASK_COMPLETED').length, 2);
  });
});

test('repeated refresh leaves buffered timers and activity results for the current worker to flush once', async () => {
  await withDriver('refresh-buffer', async driver => {
    const runId = await driver.start(workflowId);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [
      command.startTimer('remind', 1), command.scheduleActivity('charge'),
    ], { forceCreateNewWorkflowTask: true });
    const task = await driver.pollWorkflowTask(queue);
    const charge = await driver.pollActivityTask('activity-queue');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: charge.taskToken });
    const now = Date.now;
    Date.now = () => now() + 2_000;
    try {
      await driver.harness.service.processDueTimers();
      for (let pass = 0; pass < 2; pass++) {
        await refresh(driver, runId);
        assert.equal(await driver.harness.service.processDueTimers(), 0, 'the fired timer stays resolved');
      }
    } finally {
      Date.now = now;
    }
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined);
    assert.equal((await driver.historyNames(workflowId)).at(-1), 'WORKFLOW_TASK_STARTED');
    await driver.completeWorkflowTask(task);
    const names = await driver.historyNames(workflowId);
    assert.deepEqual(names.slice(-5), [
      'WORKFLOW_TASK_COMPLETED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED', 'TIMER_FIRED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
  });
});

test('refresh preserves a queued transient retry and its deadline once started', async () => {
  await withDriver('refresh-retry', async driver => {
    const runId = await driver.start(workflowId);
    const first = await driver.pollWorkflowTask(queue);
    await driver.rpc('respondWorkflowTaskFailed', { taskToken: first.taskToken, failure: { message: 'retry' } });
    await refresh(driver, runId);
    const retry = await driver.pollWorkflowTask(queue);
    assert.equal(retry.attempt, 2);
    const { store } = driver.harness;
    const key = { namespaceId: store.getNamespaceByName(driver.namespace)!.id, workflowId, runId };
    const timeout = () => store.getTaskState(key, Number(retry.startedEventId) - 1, 'timeout', 'workflow-task');
    const original = timeout();
    assert.equal(original?.state, 'queued');
    await refresh(driver, runId);
    assert.deepEqual(timeout(), original);
    await driver.completeWorkflowTask(retry, [command.completeWorkflow()]);
  });
});

test('refresh retries when a peer starts an activity without advancing the next event ID', async () => {
  const namespace = 'refresh-race';
  let startActivity: () => Promise<void>;
  const harness = await startInProcessService(interposeOnce('refreshHistoryTasks', () => true, () => startActivity()));
  const peer = await startPeerService(harness.store);
  try {
    await registerNamespace(harness, namespace);
    const driver = new WorkflowDriver(harness, namespace);
    const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity('charge')]);
    let taskToken: Uint8Array | undefined;
    startActivity = async () => {
      const task = await peer.rpc('pollActivityTaskQueue', { namespace, taskQueue: { name: 'activity-queue' }, identity: 'peer' });
      taskToken = task.taskToken;
    };
    await refresh(driver, runId);
    assert.ok(taskToken?.length);
    await driver.rpc('respondActivityTaskCompleted', { taskToken });
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined);
  } finally {
    await peer.close();
    await harness.close();
  }
});

test('refresh keeps a reset activity dispatchable at attempt one', async () => {
  await withDriver('refresh-reset', async driver => {
    const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity('charge', {
      retryPolicy: { initialInterval: { seconds: 30 }, maximumAttempts: 3 },
    })]);
    const first = await driver.pollActivityTask('activity-queue');
    await driver.rpc('respondActivityTaskFailed', {
      taskToken: first.taskToken, failure: { message: 'retry', applicationFailureInfo: { type: 'test' } },
    });
    await driver.rpc('resetActivity', { execution: { workflowId, runId }, id: 'charge', identity: 'operator' });
    await refresh(driver, runId);
    const reset = await driver.pollActivityTask('activity-queue');
    assert.equal(reset.attempt, 1);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: reset.taskToken });
  });
});

test('refresh uses the updated activity queue and leaves no task on the original queue', async () => {
  await withDriver('refresh-queue', async driver => {
    const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity('charge')]);
    await driver.rpc('updateActivityOptions', {
      execution: { workflowId, runId }, id: 'charge', identity: 'operator',
      activityOptions: { taskQueue: { name: 'payments' } }, updateMask: { paths: ['task_queue'] },
    });
    await refresh(driver, runId);
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined);
    const moved = await driver.pollActivityTask('payments');
    assert.equal(moved.activityId, 'charge');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: moved.taskToken });
  });
});
