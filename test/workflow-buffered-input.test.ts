/**
 * Input that arrives while a worker holds a workflow task is buffered, not written to history. These tests check that
 * every way in which the task or the run can end still delivers that input, exactly once.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  command,
  decodePayloads,
  enums,
  eventNames,
  expectRpcError,
  jsonPayloads,
  seconds,
  status,
  withDriver,
  type RpcResponse,
  type StartOptions,
  type WorkflowDriver,
} from './support/workflow-driver.js';

const { ParentClosePolicy, WorkflowIdConflictPolicy, WorkflowTaskFailedCause } = enums;
const NAMESPACE = 'buffered-input';
const FORCED_CLOSE = ['WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_FAILED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_EXECUTION_TERMINATED'];

async function drain(driver: WorkflowDriver): Promise<void> {
  for (let pass = 0; pass < 20; pass++) {
    if (await driver.harness.service.processDueTimers() === 0) return;
  }
  assert.fail('background work kept producing due tasks');
}

function signal(driver: WorkflowDriver, workflowId: string, signalName = 'S'): Promise<RpcResponse> {
  return driver.rpc('signalWorkflowExecution', {
    workflowExecution: { workflowId }, signalName, input: jsonPayloads(signalName), requestId: `signal-${signalName}`,
  });
}

function failTask(driver: WorkflowDriver, task: RpcResponse): Promise<RpcResponse> {
  return driver.rpc('respondWorkflowTaskFailed', {
    taskToken: task.taskToken, identity: 'workflow-worker', failure: { message: 'worker bug' },
    cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
  });
}

/** The next workflow task, running background work (retries, timeouts) until there is one. */
async function nextWorkflowTask(driver: WorkflowDriver, taskQueue: string): Promise<RpcResponse> {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    await driver.harness.service.processDueTimers();
    const task = await driver.pollWorkflowTaskOrNone(taskQueue);
    if (task) return task;
  }
  return assert.fail(`no workflow task on ${taskQueue}`);
}

/** Starts a workflow whose first task leaves it running, and returns its second task, held by the worker. */
async function startWithHeldTask(
  driver: WorkflowDriver,
  workflowId: string,
  commands: Array<Record<string, unknown>>,
  options: StartOptions = {},
): Promise<{ runId: string; task: RpcResponse }> {
  const { runId } = await driver.startAndComplete(workflowId, commands, options);
  await signal(driver, workflowId, 'wake');
  return { runId, task: await driver.pollWorkflowTask(`${workflowId}-queue`) };
}

for (const outcome of ['fails', 'times out'] as const) {
  test(`a signal received during a retried workflow task reaches the next attempt when that task ${outcome}`, async () => {
    await withDriver(NAMESPACE, async driver => {
      const runId = await driver.start('retried', outcome === 'times out' ? { workflowTaskTimeout: seconds(1) } : {});
      await failTask(driver, await driver.pollWorkflowTask('retried-queue'));
      const second = await driver.pollWorkflowTask('retried-queue');
      assert.equal(second.attempt, 2);
      await signal(driver, 'retried');
      if (outcome === 'fails') await failTask(driver, second);
      else await delay(1_200);

      const third = await nextWorkflowTask(driver, 'retried-queue');
      // As in Temporal, a new task delivers the signal, not another retry.
      assert.equal(third.attempt, 1);
      assert.deepEqual(eventNames(third.history.events).slice(-3),
        ['WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
      await driver.completeWorkflowTask(third, [command.completeWorkflow()]);
      const names = await driver.historyNames('retried', runId);
      assert.equal(names.filter(name => name === 'WORKFLOW_EXECUTION_SIGNALED').length, 1);
      assert.equal(names.at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
    });
  });
}

test('a workflow can still complete after a signal arrived during a retried workflow task', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('closes');
    await failTask(driver, await driver.pollWorkflowTask('closes-queue'));
    const second = await driver.pollWorkflowTask('closes-queue');
    await signal(driver, 'closes');
    await expectRpcError(driver.completeWorkflowTask(second, [command.completeWorkflow()]), status.INVALID_ARGUMENT,
      /UnhandledCommand/);

    const third = await nextWorkflowTask(driver, 'closes-queue');
    assert.ok(eventNames(third.history.events).includes('WORKFLOW_EXECUTION_SIGNALED'));
    await driver.completeWorkflowTask(third, [command.completeWorkflow()]);
    assert.equal((await driver.historyNames('closes', runId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

test('terminating a workflow records the signal its running task had not seen', async () => {
  await withDriver(NAMESPACE, async driver => {
    const terminated = await driver.start('by-request');
    await driver.pollWorkflowTask('by-request-queue');
    await signal(driver, 'by-request');
    await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'by-request' }, reason: 'test' });
    assert.deepEqual((await driver.historyNames('by-request', terminated)).slice(-4), FORCED_CLOSE);

    const replaced = await driver.start('by-start');
    await driver.pollWorkflowTask('by-start-queue');
    await signal(driver, 'by-start');
    await driver.start('by-start', {
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
    });
    assert.deepEqual((await driver.historyNames('by-start', replaced)).slice(-4), FORCED_CLOSE);
  });
});

test('a parent close policy records the signal the child\'s running task had not seen', async () => {
  await withDriver(NAMESPACE, async driver => {
    await driver.startAndComplete('parent', [
      command.startChild('child', { parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE }),
    ]);
    await drain(driver);
    await driver.pollWorkflowTask('child-queue');
    await signal(driver, 'child');
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('parent-queue'), [command.completeWorkflow()]);
    await drain(driver);
    assert.deepEqual((await driver.historyNames('child')).slice(-4), FORCED_CLOSE);
  });
});

test('a reset keeps the signal its running task had not seen, in both runs', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await startWithHeldTask(driver, 'reset', [command.startTimer('t', 3_600)]);
    await signal(driver, 'reset', 'late');
    const completed = (await driver.history('reset', runId)).find(event => eventNames([event])[0] === 'WORKFLOW_TASK_COMPLETED');
    const reset = await driver.rpc('resetWorkflowExecution', {
      workflowExecution: { workflowId: 'reset', runId }, reason: 'test', requestId: 'reset-1',
      workflowTaskFinishEventId: Number(completed!.eventId),
    });
    for (const run of [runId, String(reset.runId)]) {
      const signals = (await driver.history('reset', run))
        .map(event => event.workflowExecutionSignaledEventAttributes?.signalName).filter(Boolean);
      assert.deepEqual(signals, ['wake', 'late']);
    }
  });
});

test('cancelling an activity that completed behind the running task does not close it twice', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId, task } = await startWithHeldTask(driver, 'cancel-activity', [command.scheduleActivity('a')]);
    const activity = await driver.pollActivityTask('activity-queue');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: activity.taskToken, result: jsonPayloads('done'), identity: 'a' });
    const scheduled = (await driver.history('cancel-activity', runId))
      .find(event => eventNames([event])[0] === 'ACTIVITY_TASK_SCHEDULED');
    await driver.completeWorkflowTask(task, [command.requestCancelActivity(Number(scheduled!.eventId))]);
    assert.deepEqual((await driver.historyNames('cancel-activity', runId)).filter(name => name.startsWith('ACTIVITY_TASK_')),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED']);
  });
});

test('an activity that completed behind the running task is no longer pending and cannot complete again', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId, task } = await startWithHeldTask(driver, 'by-id', [command.scheduleActivity('a')]);
    const activity = await driver.pollActivityTask('activity-queue');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: activity.taskToken, result: jsonPayloads('first'), identity: 'a' });
    assert.deepEqual((await driver.describe('by-id')).pendingActivities, []);
    await expectRpcError(driver.rpc('respondActivityTaskCompletedById', {
      workflowId: 'by-id', runId, activityId: 'a', result: jsonPayloads('second'), identity: 'b',
    }), status.NOT_FOUND);
    await driver.completeWorkflowTask(task, []);
    const results = (await driver.history('by-id', runId)).filter(event => event.activityTaskCompletedEventAttributes)
      .map(event => decodePayloads(event.activityTaskCompletedEventAttributes.result));
    assert.deepEqual(results, [['first']]);
  });
});

test('cancelling a timer that fired behind the running task drops the fired event, so the workflow can complete', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId, task } = await startWithHeldTask(driver, 'timer', [command.startTimer('t', 0.1)]);
    await delay(200);
    await drain(driver);
    await driver.completeWorkflowTask(task, [command.cancelTimer('t'), command.completeWorkflow()]);
    assert.deepEqual((await driver.historyNames('timer', runId)).slice(-3),
      ['WORKFLOW_TASK_COMPLETED', 'TIMER_CANCELED', 'WORKFLOW_EXECUTION_COMPLETED']);
  });
});
