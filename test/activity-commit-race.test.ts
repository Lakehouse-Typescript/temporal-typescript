import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import {
  WorkflowTaskCompletionPaginationConfigProvider,
  workflowTaskCompletionPaginationSettingsFromEnvironment,
} from '../src/history/workflow-task-completion-pagination.js';
import { interposeOnce, startInProcessService, startPeerService, type RpcResponse } from './support/in-process-service.js';
import { command, enums, eventNames, jsonPayloads, registerNamespace, seconds, WorkflowDriver } from './support/workflow-driver.js';

const namespace = 'activity-race';
const workflowId = 'orders';
const queue = 'activity-queue';
const scheduledEventId = 5;

// A second History service can commit while the first holds the per-process workflow write lock.
async function setup(t: TestContext, options: {
  attributes?: Record<string, unknown>;
  mode?: 'paged' | 'speculative';
  extraCommands?: Array<Record<string, unknown>>;
} = {}) {
  const { attributes, mode, extraCommands = [] } = options;
  let beforeCommit: (() => Promise<unknown>) | undefined;
  const harness = await startInProcessService(interposeOnce(
    mode === 'speculative' ? 'completeSpeculativeWorkflowTaskAndAppendHistory' : 'completeTaskAndAppendHistory',
    () => beforeCommit !== undefined, () => beforeCommit!(),
  ), mode === 'paged' ? {
    workflowTaskCompletionPaginationConfigProvider: new WorkflowTaskCompletionPaginationConfigProvider({
      ...workflowTaskCompletionPaginationSettingsFromEnvironment(), enabled: true,
    }),
  } : {});
  const peer = await startPeerService(harness.store);
  t.after(async () => {
    await peer.close();
    await harness.close();
  });
  await registerNamespace(harness, namespace);
  const driver = new WorkflowDriver(harness, namespace);
  const { runId, taskQueue } = await driver.startAndComplete(workflowId, [
    command.scheduleActivity('charge', { retryPolicy: { maximumAttempts: 3, initialInterval: seconds(5) }, ...attributes }),
    ...extraCommands,
  ]);
  const key = { namespaceId: harness.store.getNamespaceByName(namespace)!.id, workflowId, runId };
  return {
    driver, peer, key,
    race: (operation: () => Promise<unknown>) => { beforeCommit = operation; },
    async wake() {
      await driver.rpc('signalWorkflowExecution', { workflowExecution: { workflowId, runId }, signalName: 'cancel' });
      return driver.pollWorkflowTask(taskQueue);
    },
  };
}

test('cancellation waits for a worker that started the activity during the workflow task commit', async t => {
  const { driver, key, wake, race } = await setup(t);
  const task = await wake();
  let activity: RpcResponse | undefined;
  race(async () => { activity = await driver.pollActivityTask(queue); });
  await driver.completeWorkflowTask(task, [command.requestCancelActivity(scheduledEventId)]);
  assert.ok(activity?.taskToken);
  assert.equal((await driver.historyNames(workflowId)).at(-1), 'ACTIVITY_TASK_CANCEL_REQUESTED');
  const heartbeat = await driver.rpc('recordActivityTaskHeartbeat', { taskToken: activity.taskToken });
  assert.equal(heartbeat.cancelRequested, true);
  await driver.rpc('respondActivityTaskCanceled', { taskToken: activity.taskToken, identity: 'worker' });
  const history = await driver.history(workflowId, key.runId);
  assert.deepEqual(eventNames(history).slice(-4), [
    'ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_CANCELED', 'WORKFLOW_TASK_SCHEDULED',
  ]);
  const canceled = history.at(-2)!.activityTaskCanceledEventAttributes;
  assert.equal(Number(canceled.startedEventId), Number(history.at(-3)!.eventId));
  assert.equal(Number(canceled.latestCancelRequestedEventId), Number(history.at(-4)!.eventId));
});

for (const mode of ['paged', 'speculative'] as const) {
  test(`a ${mode} completion preserves commands when cancellation races an activity start`, async t => {
    const { driver, key, race, wake } = await setup(t, { mode });
    const commands = [command.startTimer('reminder', 60), command.requestCancelActivity(scheduledEventId)];
    let task: RpcResponse;
    if (mode === 'paged') {
      task = await wake();
      await driver.completeWorkflowTask(task, commands, { intermediatePage: true, pageNumber: 0 });
    } else {
      await driver.rpc('updateWorkflowExecution', {
        workflowExecution: { workflowId, runId: key.runId },
        request: { meta: { updateId: 'change' }, input: { name: 'change' } },
        waitPolicy: { lifecycleStage: enums.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED },
      });
      task = await driver.pollWorkflowTask(`${workflowId}-queue`);
      assert.equal(task.messages.length, 1);
    }
    let activity: RpcResponse | undefined;
    race(async () => { activity = await driver.pollActivityTask(queue); });
    if (mode === 'paged') await driver.completeWorkflowTask(task, [], { pageNumber: 1 });
    else await driver.completeWorkflowTask(task, commands);
    assert.ok(activity?.taskToken);
    const names = await driver.historyNames(workflowId);
    assert.deepEqual(names.filter(name => name.startsWith('TIMER_') || name.startsWith('ACTIVITY_')),
      ['ACTIVITY_TASK_SCHEDULED', 'TIMER_STARTED', 'ACTIVITY_TASK_CANCEL_REQUESTED']);
    assert.equal((await driver.rpc('recordActivityTaskHeartbeat', { taskToken: activity.taskToken })).cancelRequested, true);
  });
}

test('cancellation removes a retry that was scheduled while the workflow task was committing', async t => {
  const { driver, peer, key, wake, race } = await setup(t);
  const activity = await driver.pollActivityTask(queue);
  const task = await wake();
  race(() => peer.rpc('respondActivityTaskFailed', {
    namespace, taskToken: activity.taskToken, failure: { message: 'retry me' },
  }));
  await driver.completeWorkflowTask(task, [command.requestCancelActivity(scheduledEventId)]);
  assert.deepEqual((await driver.historyNames(workflowId)).slice(-3), [
    'ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_CANCELED', 'WORKFLOW_TASK_SCHEDULED',
  ]);
  assert.deepEqual((await driver.describe(workflowId)).pendingActivities, []);
  assert.equal(driver.harness.store.countQueuedTasks(key.namespaceId, queue, 'activity'), 0);
});

test('batch cancellation keeps the correct worker when one attempt starts and another enters backoff', async t => {
  const { driver, peer, key, wake, race } = await setup(t, {
    extraCommands: [command.scheduleActivity('ship', { taskQueue: { name: 'shipping' } })],
  });
  const charge = await driver.pollActivityTask(queue);
  const task = await wake();
  let ship: RpcResponse | undefined;
  race(async () => {
    await peer.rpc('respondActivityTaskFailed', {
      namespace, taskToken: charge.taskToken, failure: { message: 'retry me' },
    });
    ship = await driver.pollActivityTask('shipping');
  });
  await driver.completeWorkflowTask(task, [
    command.requestCancelActivity(scheduledEventId), command.requestCancelActivity(scheduledEventId + 1),
  ]);
  // There is one running activity before and after the competing commits, but its identity changes.
  const { pendingActivities } = await driver.describe(workflowId);
  assert.deepEqual(pendingActivities.map((activity: RpcResponse) => activity.activityId), ['ship']);
  assert.equal(driver.harness.store.countQueuedTasks(key.namespaceId, queue, 'activity'), 0);
  assert.ok(ship?.taskToken);
  assert.equal((await driver.rpc('recordActivityTaskHeartbeat', { taskToken: ship.taskToken })).cancelRequested, true);
});

for (const outcome of ['failure', 'timeout'] as const) {
  test(`a cancellation committed before an activity ${outcome} prevents retry`, async t => {
    const { driver, peer, key, wake, race } = await setup(t, { attributes: { startToCloseTimeout: seconds(1) } });
    const activity = await driver.pollActivityTask(queue);
    const task = await wake();
    race(() => peer.rpc('respondWorkflowTaskCompleted', {
      namespace, taskToken: task.taskToken, commands: [command.requestCancelActivity(scheduledEventId)],
    }));
    if (outcome === 'failure') {
      await driver.rpc('respondActivityTaskFailed', {
        taskToken: activity.taskToken, failure: { message: 'retry me' }, lastHeartbeatDetails: jsonPayloads('step 1'),
      });
    } else {
      await processTimeout(driver);
    }
    const history = await driver.history(workflowId);
    assert.deepEqual(eventNames(history).slice(-4), [
      'ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_STARTED',
      outcome === 'failure' ? 'ACTIVITY_TASK_FAILED' : 'ACTIVITY_TASK_TIMED_OUT', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    const event = history.at(-2)!;
    const attrs = event.activityTaskFailedEventAttributes ?? event.activityTaskTimedOutEventAttributes;
    assert.equal(attrs.retryState, enums.RetryState.RETRY_STATE_CANCEL_REQUESTED);
    assert.equal(driver.harness.store.countQueuedTasks(key.namespaceId, queue, 'activity'), 0);
    assert.deepEqual((await driver.describe(workflowId)).pendingActivities, []);
  });
}

// Advance only the server clock. The competing RPC runs at the exact commit boundary.
async function processTimeout(driver: WorkflowDriver) {
  const now = Date.now;
  try {
    const advanced = now() + 2_000;
    Date.now = () => advanced;
    await driver.harness.service.processDueTimers();
  } finally {
    Date.now = now;
  }
}
