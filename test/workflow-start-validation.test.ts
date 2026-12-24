import assert from 'node:assert/strict';
import { test } from 'node:test';
import { syntheticWorkflowTypes } from '../src/chasm/archetypes.js';
import { command, enums, EventType, status, withDriver } from './support/workflow-driver.js';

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

test('clients and workflows cannot start a workflow of a type the server uses for its own executions', async () => {
  await withDriver('reserved-types', async driver => {
    for (const name of Object.values(syntheticWorkflowTypes)) {
      const workflowType = { name };
      const start = { workflowId: 'reserved', workflowType, taskQueue: { name: 'queue' }, requestId: 'request' };
      const rejection = { code: status.INVALID_ARGUMENT, details: /is reserved for the server/ };
      await assert.rejects(driver.rpc('startWorkflowExecution', start), rejection);
      await assert.rejects(driver.rpc('signalWithStartWorkflowExecution', { ...start, signalName: 'signal' }), rejection);
      await assert.rejects(driver.rpc('createSchedule', { scheduleId: 'reserved', requestId: 'request', schedule: {
        spec: { interval: [{ interval: { seconds: 60 } }] }, action: { startWorkflow: start },
      } }), rejection);
      for (const [workflowId, attempt, cause] of [
        [`child${name}`, command.startChild('child', { workflowType }), 'START_CHILD_EXECUTION'],
        [`continue${name}`, command.continueAsNew({ workflowType }), 'CONTINUE_AS_NEW'],
      ] as const) {
        await driver.start(workflowId);
        await driver.completeWorkflowTask(await driver.pollWorkflowTask(`${workflowId}-queue`), [attempt]).catch(() => undefined);
        const failed = (await driver.history(workflowId)).find(event =>
          Number(event.eventType) === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED);
        assert.equal(Number(failed?.workflowTaskFailedEventAttributes.cause),
          enums.WorkflowTaskFailedCause[`WORKFLOW_TASK_FAILED_CAUSE_BAD_${cause}_ATTRIBUTES`]);
      }
    }
  });
});
