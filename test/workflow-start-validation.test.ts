import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status, withDriver } from './support/workflow-driver.js';

test('start reports the upstream validation errors and checks type before timeouts', async () => {
  await withDriver('start-validation', async driver => {
    const base = { workflowId: 'invalid', workflowType: { name: 'type' }, taskQueue: { name: 'queue' }, requestId: 'request' };
    for (const [fields, details] of [
      [{ workflowType: {}, taskQueue: {}, workflowTaskTimeout: { seconds: -1 } }, 'WorkflowType is not set on request.'],
      [{ taskQueue: {} }, 'missing task queue name'],
      [{ workflowExecutionTimeout: { seconds: -1 } }, 'An invalid WorkflowExecutionTimeoutSeconds is set on request. cause: negative duration'],
      [{ workflowRunTimeout: { seconds: -1 } }, 'An invalid WorkflowRunTimeoutSeconds is set on request. cause: negative duration'],
      [{ workflowTaskTimeout: { seconds: 1, nanos: -1 } }, 'An invalid WorkflowTaskTimeoutSeconds is set on request. cause: duration has seconds and nanos with different signs'],
      [{ workflowStartDelay: { seconds: -1 } }, 'An invalid WorkflowStartDelaySeconds is set on request. cause: negative duration'],
    ] as const) {
      await assert.rejects(driver.rpc('startWorkflowExecution', { ...base, ...fields }), {
        code: status.INVALID_ARGUMENT, details,
      });
    }
  });
});
