import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';
import { startInProcessService } from './support/in-process-service.js';
import { command, eventNames, expectRpcError, registerNamespace, status, WorkflowDriver } from './support/workflow-driver.js';

test('pause and unpause retries are idempotent while a workflow task is in flight', async () => {
  const config = new WorkflowTaskCompletionPaginationConfigProvider();
  config.workflowPauseEnabledForNamespace = () => true;
  const harness = await startInProcessService(undefined, { workflowTaskCompletionPaginationConfigProvider: config });
  try {
    await registerNamespace(harness, 'pause-retry');
    const driver = new WorkflowDriver(harness, 'pause-retry');
    const runId = await driver.start('pause-retry');
    const task = await driver.pollWorkflowTask('pause-retry-queue');
    const request = { workflowId: 'pause-retry', runId };
    await driver.rpc('pauseWorkflowExecution', { ...request, requestId: 'pause-1' });
    config.workflowPauseEnabledForNamespace = () => false;
    await driver.rpc('pauseWorkflowExecution', { ...request, requestId: 'pause-1' });
    config.workflowPauseEnabledForNamespace = () => true;
    await expectRpcError(driver.rpc('pauseWorkflowExecution', { ...request, requestId: 'pause-2' }), status.FAILED_PRECONDITION);
    await driver.rpc('unpauseWorkflowExecution', { ...request, requestId: 'unpause-1' });
    await driver.rpc('unpauseWorkflowExecution', { ...request, requestId: 'unpause-1' });
    await expectRpcError(driver.rpc('unpauseWorkflowExecution', { ...request, requestId: 'unpause-2' }), status.FAILED_PRECONDITION);
    await driver.rpc('pauseWorkflowExecution', { ...request, requestId: 'pause-1' });
    await driver.completeWorkflowTask(task, [command.startTimer('t', 60)]);
    const names = eventNames(await driver.history('pause-retry', runId));
    assert.equal(names.filter(name => name === 'WORKFLOW_EXECUTION_PAUSED').length, 1);
    assert.equal(names.filter(name => name === 'WORKFLOW_EXECUTION_UNPAUSED').length, 1);
  } finally {
    await harness.close();
  }
});

test('a new Update is rejected while the workflow is paused', async () => {
  const config = new WorkflowTaskCompletionPaginationConfigProvider();
  config.workflowPauseEnabledForNamespace = () => true;
  const harness = await startInProcessService(undefined, { workflowTaskCompletionPaginationConfigProvider: config });
  try {
    await registerNamespace(harness, 'pause-update');
    const driver = new WorkflowDriver(harness, 'pause-update');
    const workflowId = 'paused-update';
    const runId = await driver.startAndComplete(workflowId, []);
    await driver.rpc('pauseWorkflowExecution', { workflowId, runId, requestId: 'pause-update-1' });

    await expectRpcError(driver.rpc('updateWorkflowExecution', {
      workflowExecution: { workflowId, runId },
      request: { meta: { updateId: 'update-while-paused' }, input: { name: 'setValue' } },
    }), status.FAILED_PRECONDITION, /Workflow is paused/);
  } finally {
    await harness.close();
  }
});
