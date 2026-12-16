import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Metadata } from '@grpc/grpc-js';
import { command, enums, eventNames, withDriver, type WorkflowDriver } from './support/workflow-driver.js';

async function historyForClient(driver: WorkflowDriver, workflowId: string, clientName: string) {
  const metadata = new Metadata();
  metadata.set('client-name', clientName);
  const response = await driver.harness.rpc('getWorkflowExecutionHistory', {
    namespace: driver.namespace, execution: { workflowId },
  }, undefined, metadata);
  return response.history.events;
}

test('history exposes transient retry events to workers while CLI and UI see persisted events', async () => {
  await withDriver('transient-history', async driver => {
    const runId = await driver.start('retry', { taskQueue: 'retry-queue' });
    const first = await driver.pollWorkflowTask('retry-queue');
    await driver.rpc('respondWorkflowTaskFailed', { taskToken: first.taskToken, cause: 1, identity: 'worker' });
    const queued = await driver.history('retry', runId);
    assert.deepEqual(eventNames(queued).slice(-2), ['WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.equal(Number(queued.at(-1)!.workflowTaskScheduledEventAttributes.attempt), 2);
    for (const client of ['temporal-cli', 'temporal-ui']) {
      assert.deepEqual(eventNames(await historyForClient(driver, 'retry', client)).slice(-1), ['WORKFLOW_TASK_FAILED']);
    }

    const retry = await driver.pollWorkflowTask('retry-queue');
    const started = await driver.history('retry', runId);
    assert.deepEqual(eventNames(started).slice(-2), ['WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
    assert.deepEqual(eventNames(await historyForClient(driver, 'retry', 'temporal-cli')).slice(-1), ['WORKFLOW_TASK_FAILED']);

    const page = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'retry', runId }, maximumPageSize: 2, waitNewEvent: true,
    });
    assert.equal(page.history.events.length, 2);
    const second = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'retry', runId }, maximumPageSize: 2, waitNewEvent: true, nextPageToken: page.nextPageToken,
    });
    assert.deepEqual(eventNames(second.history.events), [
      'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
    ]);
    assert.ok(second.nextPageToken.length);
    await driver.completeWorkflowTask(retry, [command.completeWorkflow('done')]);
    const final = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'retry', runId }, nextPageToken: second.nextPageToken,
    });
    assert.deepEqual(eventNames(final.history.events), [
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_COMPLETED',
    ]);
  });
});

test('history exposes queued and started speculative workflow tasks to workers', async () => {
  await withDriver('speculative-history', async driver => {
    await driver.startAndComplete('update', [], { taskQueue: 'update-queue' });
    await driver.rpc('updateWorkflowExecution', {
      workflowExecution: { workflowId: 'update' },
      request: { meta: { updateId: 'change' }, input: { name: 'change' } },
      waitPolicy: { lifecycleStage: enums.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED },
    });
    assert.deepEqual(eventNames(await driver.history('update')).slice(-2), ['WORKFLOW_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED']);
    const task = await driver.pollWorkflowTask('update-queue');
    assert.deepEqual(eventNames(await driver.history('update')).slice(-2), ['WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
    assert.deepEqual(eventNames(await historyForClient(driver, 'update', 'temporal-ui')).slice(-1), ['WORKFLOW_TASK_COMPLETED']);
    await driver.rpc('respondWorkflowTaskFailed', { taskToken: task.taskToken, cause: 1 });
  });
});
