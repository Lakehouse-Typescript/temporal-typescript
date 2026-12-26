import assert from 'node:assert/strict';
import { test } from 'node:test';
import { interposeOnce, startInProcessService, startPeerService } from './support/in-process-service.js';
import {
  command, decodePayloads, eventNames, expectRpcError, jsonPayloads, registerNamespace, status, WorkflowDriver,
} from './support/workflow-driver.js';

const namespace = 'activity-by-id-race';
const workflowId = 'orders';
const activityId = 'charge';

/** A second History host changes the activity after the ById lookup, immediately before the write. */
async function withPeerWrite(
  run: (driver: WorkflowDriver, beforeSave: (write: (peer: WorkflowDriver) => Promise<void>) => void) => Promise<void>,
): Promise<void> {
  let write: ((peer: WorkflowDriver) => Promise<void>) | undefined;
  const harness = await startInProcessService(interposeOnce('appendSignalHistory',
    () => write !== undefined, () => write!(peerDriver)));
  const peer = await startPeerService(harness.store);
  const peerDriver = new WorkflowDriver({ ...peer, store: harness.store }, namespace);
  try {
    await registerNamespace(harness, namespace);
    await run(new WorkflowDriver(harness, namespace), action => { write = action; });
  } finally {
    await peer.close();
    await harness.close();
  }
}

for (const [outcome, method, fields] of [
  ['completion', 'respondActivityTaskCompletedById', { result: jsonPayloads('late') }],
  ['failure', 'respondActivityTaskFailedById', { failure: { applicationFailureInfo: { nonRetryable: true } } }],
  ['retry', 'respondActivityTaskFailedById', { failure: { applicationFailureInfo: { type: 'retryable' } } }],
  ['cancellation', 'respondActivityTaskCanceledById', {}],
] as const) {
  test(`a ById ${outcome} cannot overwrite a buffered success or dispatch another attempt`, async () => {
    await withPeerWrite(async (driver, beforeSave) => {
      const { runId, taskQueue } = await driver.startAndComplete(workflowId, [command.scheduleActivity(activityId)]);
      const activity = await driver.pollActivityTask('activity-queue');
      await driver.rpc('signalWorkflowExecution', { workflowExecution: { workflowId }, signalName: 'wake' });
      const held = await driver.pollWorkflowTask(taskQueue);
      beforeSave(async peer => {
        await peer.rpc('respondActivityTaskCompleted', { taskToken: activity.taskToken, result: jsonPayloads('first') });
      });

      await expectRpcError(driver.rpc(method, { workflowId, runId, activityId, ...fields }), status.NOT_FOUND);
      await driver.completeWorkflowTask(held);
      const history = await driver.history(workflowId);
      assert.deepEqual(eventNames(history).slice(-4), [
        'WORKFLOW_TASK_COMPLETED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED',
      ]);
      assert.deepEqual(decodePayloads(history.at(-2)!.activityTaskCompletedEventAttributes.result), ['first']);
      const { store } = driver.harness;
      assert.equal(store.countQueuedTasks(store.getNamespaceByName(namespace)!.id, 'activity-queue', 'activity'), 0);
    });
  });
}

test('a ById request cannot switch to a new schedule that reused the activity ID during a conflict', async () => {
  await withPeerWrite(async (driver, beforeSave) => {
    const { runId, taskQueue } = await driver.startAndComplete(workflowId, [command.scheduleActivity(activityId)]);
    const activity = await driver.pollActivityTask('activity-queue');
    beforeSave(async peer => {
      await peer.rpc('respondActivityTaskCompleted', { taskToken: activity.taskToken });
      await peer.completeWorkflowTask(await peer.pollWorkflowTask(taskQueue), [command.scheduleActivity(activityId)]);
    });

    await expectRpcError(driver.rpc('respondActivityTaskCompletedById', { workflowId, runId, activityId }), status.NOT_FOUND);
    const replacement = await driver.pollActivityTask('activity-queue');
    assert.equal(replacement.activityId, activityId);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: replacement.taskToken });
    const history = await driver.history(workflowId);
    const completed = history.filter(event => event.activityTaskCompletedEventAttributes);
    assert.deepEqual(completed.map(event => Number(event.activityTaskCompletedEventAttributes.scheduledEventId)), [5, 11]);
  });
});

test('a ById completion racing a worker start uses the actual worker identity', async () => {
  await withPeerWrite(async (driver, beforeSave) => {
    const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity(activityId)]);
    beforeSave(async peer => { await peer.pollActivityTask('activity-queue', { identity: 'real-worker' }); });
    await driver.rpc('respondActivityTaskCompletedById', { workflowId, runId, activityId, identity: 'client' });
    const history = await driver.history(workflowId);
    assert.equal(history[5]!.activityTaskStartedEventAttributes.identity, 'real-worker');
    assert.equal(history[6]!.activityTaskCompletedEventAttributes.identity, 'client');
  });
});
