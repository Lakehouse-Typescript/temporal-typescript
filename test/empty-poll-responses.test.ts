import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { toActivityTaskQueueResponse, toNexusTaskQueueResponse, toWorkflowTaskQueueResponse } from '../src/matching/matching-protocol.js';
import { startInProcessService } from './support/in-process-service.js';

test('empty polls return the default response for every task type', async () => {
  const harness = await startInProcessService();
  const namespace = 'empty-polls';
  try {
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    const request = {
      namespace, taskQueue: { name: 'empty' }, identity: 'worker', pollerPoolInfo: { targetPollers: 1 },
    };
    const responses = await Promise.all([
      harness.rpc('pollWorkflowTaskQueue', request),
      harness.rpc('pollActivityTaskQueue', request),
      harness.rpc('pollNexusTaskQueue', request),
    ]);
    const types = [
      temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse,
      temporal.api.workflowservice.v1.PollActivityTaskQueueResponse,
      temporal.api.workflowservice.v1.PollNexusTaskQueueResponse,
    ];
    for (const [index, type] of types.entries()) {
      assert.equal(type.encode(responses[index]!).finish().length, 0, `${type.name} is empty`);
    }
    assert.deepEqual(toWorkflowTaskQueueResponse({}, { pollerGroupId: 'group' }), {});
    assert.deepEqual(toActivityTaskQueueResponse({}), {});
    assert.deepEqual(toNexusTaskQueueResponse({}), {});
  } finally {
    await harness.close();
  }
});
