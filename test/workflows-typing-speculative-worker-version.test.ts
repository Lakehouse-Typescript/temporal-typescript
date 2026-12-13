import assert from 'node:assert/strict';
import { test } from 'node:test';
import { enums, EventType, jsonPayloads, withDriver, type RpcResponse } from './support/workflow-driver.js';

// A worker reports its build ID on RespondWorkflowTaskFailed as `workerVersion`. The failed event of a speculative
// (update) workflow task records it just as the failed event of a normal workflow task does.
test('a failed speculative workflow task records the build ID its failure reported', async () => {
  await withDriver('speculative-worker-version', async driver => {
    const workflowId = 'speculative-failed';
    const { taskQueue } = await driver.startAndComplete(workflowId, []);
    // The shared harness long-polls briefly, so the update call returns ADMITTED and leaves its speculative task.
    await driver.rpc('updateWorkflowExecution', {
      workflowExecution: { workflowId },
      request: { meta: { updateId: 'u1', identity: 'update-client' }, input: { name: 'setValue', args: jsonPayloads(1) } },
      waitPolicy: { lifecycleStage: enums.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED },
      identity: 'update-client',
    });
    const task = await driver.pollWorkflowTask(taskQueue);
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: task.taskToken, identity: 'worker', cause: 1, failure: { message: 'nondeterminism' },
      workerVersion: { buildId: 'failing-build' },
    });
    const history = await driver.history(workflowId);
    const failed: RpcResponse | undefined = history.filter(event =>
      Number(event.eventType) === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED).at(-1);
    assert.ok(failed, 'the speculative task failure is recorded in history');
    assert.equal(failed.workflowTaskFailedEventAttributes.identity, 'worker');
    assert.equal(failed.workflowTaskFailedEventAttributes.workerVersion?.buildId, 'failing-build');
  });
});
