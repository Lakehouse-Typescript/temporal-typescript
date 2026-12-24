import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodePayloads, enums, jsonPayload, seconds, timestampMs, withDriver } from './support/workflow-driver.js';

test('a description includes the start request\'s user metadata, priority and deadlines', async () => {
  await withDriver('describe', async driver => {
    await driver.start('wf', {
      userMetadata: { summary: jsonPayload('charge the card'), details: jsonPayload('for order 7') },
      priority: { priorityKey: 2, fairnessKey: 'tenant' },
      workflowExecutionTimeout: seconds(3_600), workflowRunTimeout: seconds(600), workflowStartDelay: seconds(60),
    });
    const { executionConfig, workflowExecutionInfo, workflowExtendedInfo } = await driver.describe('wf');
    assert.deepEqual(decodePayloads({ payloads: [executionConfig.userMetadata.summary, executionConfig.userMetadata.details] }),
      ['charge the card', 'for order 7']);
    assert.equal(Number(executionConfig.taskQueue.kind), enums.TaskQueueKind.TASK_QUEUE_KIND_NORMAL);
    assert.equal(workflowExecutionInfo.priority.priorityKey, 2);
    assert.equal(workflowExecutionInfo.priority.fairnessKey, 'tenant');
    const startTime = timestampMs(workflowExecutionInfo.startTime);
    assert.equal(timestampMs(workflowExtendedInfo.originalStartTime), startTime);
    assert.equal(timestampMs(workflowExtendedInfo.executionExpirationTime), startTime + 3_600_000);
    assert.equal(timestampMs(workflowExtendedInfo.runExpirationTime), startTime + 660_000, 'the run timeout starts after the delay');
    assert.equal(workflowExtendedInfo.lastResetTime, null);
    assert.equal(workflowExtendedInfo.cancelRequested, false);

    await driver.start('plain');
    const plain = await driver.describe('plain');
    assert.equal(plain.executionConfig.userMetadata, null);
    assert.equal(plain.workflowExecutionInfo.priority, null);
    assert.equal(plain.workflowExtendedInfo.executionExpirationTime, null);
    assert.equal(plain.workflowExtendedInfo.runExpirationTime, null);
  });
});

test('a description tells whether cancellation was requested, also while a worker holds the workflow task', async () => {
  await withDriver('describe', async driver => {
    await driver.start('wf');
    const task = await driver.pollWorkflowTask('wf-queue');
    await driver.rpc('requestCancelWorkflowExecution', { workflowExecution: { workflowId: 'wf' }, requestId: 'cancel' });
    assert.equal((await driver.describe('wf')).workflowExtendedInfo.cancelRequested, true);
    await driver.completeWorkflowTask(task);
    assert.equal((await driver.describe('wf')).workflowExtendedInfo.cancelRequested, true);
  });
});

test('the description of a reset run has the original start, the reset time and a new run deadline', async () => {
  await withDriver('describe', async driver => {
    const { runId } = await driver.startAndComplete('wf', [], {
      workflowRunTimeout: seconds(600), userMetadata: { summary: jsonPayload('kept') },
    });
    const original = await driver.describe('wf', runId);
    await new Promise(resolve => setTimeout(resolve, 20));
    const reset = await driver.rpc('resetWorkflowExecution', {
      workflowExecution: { workflowId: 'wf', runId }, workflowTaskFinishEventId: 3, requestId: 'reset', reason: 'test',
    });
    const { executionConfig, workflowExecutionInfo, workflowExtendedInfo } = await driver.describe('wf', reset.runId);
    const resetTime = timestampMs(workflowExtendedInfo.lastResetTime);
    assert.ok(resetTime > timestampMs(original.workflowExecutionInfo.startTime));
    assert.equal(timestampMs(workflowExecutionInfo.startTime), resetTime);
    assert.deepEqual(workflowExtendedInfo.originalStartTime, original.workflowExtendedInfo.originalStartTime);
    assert.equal(timestampMs(workflowExtendedInfo.runExpirationTime), resetTime + 600_000);
    assert.deepEqual(decodePayloads({ payloads: [executionConfig.userMetadata.summary] }), ['kept']);
  });
});
