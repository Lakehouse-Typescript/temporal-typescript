import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { CommandType, enums, EventType, seconds, status, withDriver } from './support/workflow-driver.js';

test('Nexus operations with oversized headers, or with headers the server sets, are rejected', async () => {
  await withDriver('nexus-validation', async driver => {
    assert.equal(driver.harness.store.createNexusEndpoint({
      id: 'endpoint-id', name: 'endpoint', version: 1, createdAt: Date.now(), updatedAt: null,
      endpointData: temporal.api.nexus.v1.Endpoint.encode({
        id: 'endpoint-id', spec: { name: 'endpoint', target: { worker: { namespace: driver.namespace, taskQueue: 'handlers' } } },
      }).finish(),
    }), true);
    const valid = {
      endpoint: 'endpoint', service: 'service', operation: 'operation',
      nexusHeader: { Authorization: 'x'.repeat(4_096 - 'Authorization'.length) },
    };
    const invalid = [
      [{ 'Request-Timeout': '1s' }, 'nexusHeader contains a disallowed header key: "Request-Timeout"'],
      [{ 'caller-name': 'someone' }, 'nexusHeader contains a disallowed header key: "caller-name"'],
      [{ a: 'é'.repeat(2_048) }, 'nexusHeader exceeds size limit'],
    ] as const;

    const schedule = async (workflowId: string, attributes: object) => {
      await driver.start(workflowId);
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(`${workflowId}-queue`), [{
        commandType: CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, scheduleNexusOperationCommandAttributes: attributes,
      }]).catch(() => undefined);
      return driver.history(workflowId);
    };
    const startStandalone = (operationId: string, attributes: object) => driver.rpc('startNexusOperationExecution', {
      operationId, requestId: operationId, scheduleToCloseTimeout: seconds(60), ...attributes,
    });

    assert.equal(Number((await schedule('valid', valid)).at(-1)!.eventType), EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED);
    assert.equal((await startStandalone('valid', valid)).started, true);
    for (const [index, [nexusHeader, message]] of invalid.entries()) {
      const failed = (await schedule(`invalid-${index}`, { ...valid, nexusHeader }))
        .find(event => Number(event.eventType) === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED);
      const { cause, failure } = failed!.workflowTaskFailedEventAttributes;
      assert.equal(Number(cause), enums.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES);
      assert.equal(failure.message, `scheduleNexusOperationCommandAttributes.${message}`);
      await assert.rejects(startStandalone(`invalid-${index}`, { ...valid, nexusHeader }), {
        code: status.INVALID_ARGUMENT, details: message,
      });
    }
  });
});
