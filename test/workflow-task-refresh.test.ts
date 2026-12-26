import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';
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

async function withWorkflowPause(body: (driver: WorkflowDriver) => Promise<void>) {
  const config = new WorkflowTaskCompletionPaginationConfigProvider();
  config.workflowPauseEnabledForNamespace = () => true;
  const harness = await startInProcessService(undefined, { workflowTaskCompletionPaginationConfigProvider: config });
  try {
    await registerNamespace(harness, 'refresh-pause');
    await body(new WorkflowDriver(harness, 'refresh-pause'));
  } finally {
    await harness.close();
  }
}

test('refresh during workflow pause keeps the first task and both workflow deadlines', async () => {
  await withWorkflowPause(async driver => {
    const runId = await driver.start(workflowId, {
      workflowExecutionTimeout: { seconds: 300 }, workflowRunTimeout: { seconds: 120 },
    });
    const { store } = driver.harness;
    const key = { namespaceId: store.getNamespaceByName(driver.namespace)!.id, workflowId, runId };
    const deadlines = () => [
      store.getTaskState(key, 1, 'timeout', 'workflow-run'),
      store.getTaskState(key, 1, 'timeout', 'workflow-execution'),
    ];
    const original = deadlines();
    assert.ok(original.every(task => task?.state === 'queued'));
    await driver.rpc('pauseWorkflowExecution', { workflowId, runId });
    await refresh(driver, runId);
    await refresh(driver, runId);
    assert.equal(await driver.pollWorkflowTaskOrNone(queue), undefined);
    await driver.rpc('unpauseWorkflowExecution', { workflowId, runId });
    const first = await driver.pollWorkflowTask(queue);
    assert.equal(first.attempt, 1);
    assert.deepEqual(deadlines(), original);
    await driver.completeWorkflowTask(first, [command.completeWorkflow()]);
  });
});

test('refresh during workflow pause keeps leased worker tokens and queued activities', async () => {
  await withWorkflowPause(async driver => {
    const runId = await driver.start(workflowId);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [
      command.scheduleActivity('charge'), command.scheduleActivity('ship', { taskQueue: { name: 'shipping' } }),
    ], { forceCreateNewWorkflowTask: true });
    const task = await driver.pollWorkflowTask(queue);
    const charge = await driver.pollActivityTask('activity-queue');
    await driver.rpc('pauseWorkflowExecution', { workflowId, runId });
    await refresh(driver, runId);
    assert.equal(await driver.pollActivityTaskOrNone('shipping'), undefined);
    await driver.rpc('unpauseWorkflowExecution', { workflowId, runId });
    await driver.completeWorkflowTask(task);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: charge.taskToken });
    const ship = await driver.pollActivityTask('shipping');
    assert.equal(ship.activityId, 'ship');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: ship.taskToken });
    assert.equal((await driver.historyNames(workflowId)).filter(name => name === 'ACTIVITY_TASK_COMPLETED').length, 2);
  });
});

test('refresh keeps a paused activity queued for unpause without starting it early', async () => {
  await withDriver('refresh-paused-activity', async driver => {
    const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity('charge', {
      scheduleToStartTimeout: { seconds: 15 },
    })]);
    const request = { execution: { workflowId, runId }, id: 'charge', identity: 'operator' };
    await driver.rpc('pauseActivity', request);
    await refresh(driver, runId);
    await refresh(driver, runId);
    const { store } = driver.harness;
    const key = { namespaceId: store.getNamespaceByName(driver.namespace)!.id, workflowId, runId };
    const startTimeout = () => store.getTaskState(key, 5, 'timeout', 'activity-schedule-to-start');
    assert.notEqual(startTimeout()?.state, 'queued');
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined);
    await driver.rpc('unpauseActivity', request);
    assert.equal(startTimeout()?.state, 'queued');
    const charge = await driver.pollActivityTask('activity-queue');
    assert.equal(charge.attempt, 1);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: charge.taskToken });
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined);
  });
});

test('refresh preserves running activity deadlines while a pause request is outstanding', async () => {
  await withDriver('refresh-pause-request', async driver => {
    const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity('charge', {
      heartbeatTimeout: { seconds: 10 },
    })]);
    const task = await driver.pollActivityTask('activity-queue');
    const { store } = driver.harness;
    const key = { namespaceId: store.getNamespaceByName(driver.namespace)!.id, workflowId, runId };
    await driver.rpc('pauseActivity', { execution: { workflowId, runId }, id: 'charge' });
    const deadlines = () => [
      store.getTaskState(key, 5, 'timeout', 'activity-schedule-to-close'),
      store.getTaskState(key, 5, 'timeout', 'activity-start-to-close'),
      store.getTaskState(key, 5, 'timeout', 'activity-heartbeat'),
    ].map(deadline => {
      assert.ok(deadline && deadline.state === 'queued');
      return deadline.availableAt;
    });
    const original = deadlines();
    await refresh(driver, runId);
    assert.deepEqual(deadlines(), original);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: task.taskToken });
  });
});

test('refresh respects a start delay only until SignalWithStart wakes the existing run', async () => {
  await withDriver('refresh-start-delay', async driver => {
    const runId = await driver.start(workflowId, { workflowStartDelay: { seconds: 300 } });
    await refresh(driver, runId);
    assert.equal(await driver.pollWorkflowTaskOrNone(queue), undefined);
    const result = await driver.rpc('signalWithStartWorkflowExecution', {
      workflowId, workflowType: { name: 'test-workflow' }, taskQueue: { name: queue },
      signalName: 'go', requestId: 'wake',
    });
    assert.equal(result.runId, runId);
    assert.deepEqual(await driver.historyNames(workflowId), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    await refresh(driver, runId);
    const task = await driver.pollWorkflowTask(queue);
    await driver.completeWorkflowTask(task, [command.completeWorkflow()]);
  });
});

for (const byId of [false, true]) {
  test(`a pause acknowledged by ${byId ? 'ID' : 'token'} survives refresh without closing the activity`, async () => {
    await withDriver('refresh-pause-ack', async driver => {
      const runId = await driver.start(workflowId);
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [
        command.scheduleActivity('charge'),
      ], { forceCreateNewWorkflowTask: true });
      const task = await driver.pollWorkflowTask(queue);
      const charge = await driver.pollActivityTask('activity-queue');
      const request = { execution: { workflowId, runId }, id: 'charge' };
      await driver.rpc('pauseActivity', request);
      if (byId) {
        await driver.rpc('respondActivityTaskCanceledById', { workflowId, runId, activityId: 'charge' });
      } else {
        await driver.rpc('respondActivityTaskCanceled', { taskToken: charge.taskToken });
      }
      await refresh(driver, runId);
      await driver.completeWorkflowTask(task);
      assert.equal((await driver.historyNames(workflowId)).at(-1), 'WORKFLOW_TASK_COMPLETED');
      await driver.rpc('unpauseActivity', request);
      await refresh(driver, runId);
      const resumed = await driver.pollActivityTask('activity-queue');
      assert.equal(resumed.attempt, charge.attempt);
      await driver.rpc('respondActivityTaskCompleted', { taskToken: resumed.taskToken });
      const names = await driver.historyNames(workflowId);
      assert.deepEqual(names.filter(name => name.startsWith('ACTIVITY_TASK_')), [
        'ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED',
      ]);
    });
  });
}

test('workflow cancellation of a paused activity is terminal even after refresh', async () => {
  await withDriver('refresh-cancel-pause', async driver => {
    const runId = await driver.start(workflowId);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [
      command.scheduleActivity('charge'),
    ], { forceCreateNewWorkflowTask: true });
    const charge = await driver.pollActivityTask('activity-queue');
    await driver.rpc('pauseActivity', { execution: { workflowId, runId }, id: 'charge' });
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [command.requestCancelActivity(5)]);
    await driver.rpc('respondActivityTaskCanceled', { taskToken: charge.taskToken });
    await refresh(driver, runId);
    assert.deepEqual((await driver.historyNames(workflowId)).slice(-3), [
      'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_CANCELED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    assert.deepEqual((await driver.describe(workflowId)).pendingActivities, []);
  });
});

test('updating activity options during pause keeps timeouts deferred until unpause', async () => {
  await withDriver('refresh-pause-options', async driver => {
    const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity('charge')]);
    const charge = await driver.pollActivityTask('activity-queue');
    const request = { execution: { workflowId, runId }, id: 'charge' };
    const { store } = driver.harness;
    const key = { namespaceId: store.getNamespaceByName(driver.namespace)!.id, workflowId, runId };
    const deadline = () => store.getTaskState(key, 5, 'timeout', 'activity-start-to-close')?.availableAt;
    await driver.rpc('pauseActivity', request);
    const deferred = deadline();
    assert.ok(deferred);
    await driver.rpc('updateActivityOptions', {
      ...request, activityOptions: { startToCloseTimeout: { seconds: 20 } },
      updateMask: { paths: ['start_to_close_timeout'] },
    });
    assert.equal(deadline(), deferred);
    await driver.rpc('unpauseActivity', request);
    const startedAt = store.getActivityExecutionState(key, 5)?.startedAt;
    assert.ok(startedAt);
    assert.equal(deadline(), startedAt + 20_000);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: charge.taskToken });
  });
});

for (const concurrentAction of ['cancel', 'unpause'] as const) {
  test(`a concurrent ${concurrentAction} takes effect before the worker's pause acknowledgement`, async () => {
    const namespace = 'pause-ack-race';
    let beforeSave: (() => Promise<unknown>) | undefined;
    const harness = await startInProcessService(interposeOnce('completeTaskAndAppendHistory',
      () => beforeSave !== undefined, () => beforeSave!()));
    const peer = await startPeerService(harness.store);
    try {
      await registerNamespace(harness, namespace);
      const driver = new WorkflowDriver(harness, namespace);
      const runId = await driver.start(workflowId);
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [
        command.scheduleActivity('charge', { scheduleToStartTimeout: { seconds: 15 } }),
      ], { forceCreateNewWorkflowTask: true });
      const charge = await driver.pollActivityTask('activity-queue');
      const request = { execution: { workflowId, runId }, id: 'charge' };
      await driver.rpc('pauseActivity', request);
      const task = await driver.pollWorkflowTask(queue);
      beforeSave = () => concurrentAction === 'cancel'
        ? peer.rpc('respondWorkflowTaskCompleted', {
          namespace, taskToken: task.taskToken, commands: [command.requestCancelActivity(5)],
        })
        : peer.rpc('unpauseActivity', { namespace, ...request });
      await driver.rpc('respondActivityTaskCanceled', { taskToken: charge.taskToken });
      if (concurrentAction === 'cancel') {
        assert.deepEqual((await driver.historyNames(workflowId)).slice(-4), [
          'ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_CANCELED', 'WORKFLOW_TASK_SCHEDULED',
        ]);
        assert.deepEqual((await driver.describe(workflowId)).pendingActivities, []);
      } else {
        const key = { namespaceId: harness.store.getNamespaceByName(namespace)!.id, workflowId, runId };
        assert.equal(harness.store.getTaskState(key, 5, 'timeout', 'activity-schedule-to-start')?.state, 'queued');
        const resumed = await driver.pollActivityTask('activity-queue');
        assert.equal(resumed.attempt, charge.attempt);
        await driver.rpc('respondActivityTaskCompleted', { taskToken: resumed.taskToken });
        await driver.completeWorkflowTask(task);
      }
    } finally {
      await peer.close();
      await harness.close();
    }
  });
}
