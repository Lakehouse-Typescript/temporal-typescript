import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { CommandType, EventType, withDriver } from './support/workflow-driver.js';

const namespace = 'nexus-callback-payloads';

test('an operation backed by a workflow returns that workflow\'s result payload unchanged', async () => {
  await withDriver(namespace, async driver => {
    const id = 'endpoint-id';
    assert.equal(driver.harness.store.createNexusEndpoint({
      id, name: 'endpoint', version: 1, createdAt: Date.now(), updatedAt: null,
      endpointData: temporal.api.nexus.v1.Endpoint.encode({
        id, spec: { name: 'endpoint', target: { worker: { namespace, taskQueue: 'handlers' } } },
      }).finish(),
    }), true);
    const results = [
      { encoding: 'json/plain' },
      { encoding: 'binary/encrypted', 'encryption-key-id': 'key-1' },
      { encoding: 'binary/protobuf', messageType: 'example.Message' },
    ];
    for (const [index, metadata] of results.entries()) {
      const payload = {
        metadata: Object.fromEntries(Object.entries(metadata).map(([name, value]) => [name, Buffer.from(value)])),
        data: Buffer.from('"done"'),
      };
      await driver.startAndComplete(`caller-${index}`, [{
        commandType: CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
        scheduleNexusOperationCommandAttributes: { endpoint: 'endpoint', service: 'svc', operation: 'op' },
      }]);
      const task = await driver.rpc('pollNexusTaskQueue', { taskQueue: { name: 'handlers' }, identity: 'handler' });
      const { callback, callbackHeader } = task.request.startOperation;
      await driver.start(`handler-${index}`, { completionCallbacks: [{ nexus: { url: callback, header: callbackHeader } }] });
      await driver.rpc('respondNexusTaskCompleted', {
        taskToken: task.taskToken, identity: 'handler',
        response: { startOperation: { asyncSuccess: { operationToken: `token-${index}` } } },
      });
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(`handler-${index}-queue`), [{
        commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        completeWorkflowExecutionCommandAttributes: { result: { payloads: [payload] } },
      }]);
      await driver.harness.service.processDueTimers();
      const completed = (await driver.history(`caller-${index}`))
        .find(event => Number(event.eventType) === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED);
      const result = completed?.nexusOperationCompletedEventAttributes?.result;
      assert.ok(result, `the operation completed for ${metadata.encoding}`);
      assert.deepEqual(Object.fromEntries(Object.entries(result.metadata)
        .map(([name, value]) => [name, Buffer.from(value as Uint8Array).toString()])), metadata);
      assert.equal(Buffer.from(result.data).toString(), '"done"');
    }
  });
});
