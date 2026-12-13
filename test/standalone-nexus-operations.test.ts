import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from './support/in-process-service.js';

const namespace = 'standalone-nexus';

test('a standalone Nexus operation is described with the request\'s identity, endpoint and user metadata', async () => {
  const harness = await startInProcessService();
  try {
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    const id = 'worker-endpoint-id';
    assert.equal(harness.store.createNexusEndpoint({
      id, name: 'worker-endpoint', version: 1, createdAt: Date.now(), updatedAt: null,
      endpointData: temporal.api.nexus.v1.Endpoint.encode({
        id, spec: { name: 'worker-endpoint', target: { worker: { namespace, taskQueue: 'nexus-handlers' } } },
      }).finish(),
    }), true);
    const summary = { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from('"charge the card"') };
    const started = await harness.rpc('startNexusOperationExecution', {
      namespace, operationId: 'charge-1', endpoint: 'worker-endpoint', service: 'payments', operation: 'charge',
      scheduleToCloseTimeout: { seconds: 60 }, identity: 'checkout-client', requestId: 'charge-request-1',
      userMetadata: { summary },
    });
    assert.ok(started.runId);

    const described = await harness.rpc('describeNexusOperationExecution', {
      namespace, operationId: 'charge-1', runId: started.runId,
    });
    assert.equal(described.info.operationId, 'charge-1');
    assert.equal(described.info.endpoint, 'worker-endpoint');
    assert.equal(described.info.identity, 'checkout-client');
    assert.equal(Buffer.from(described.info.userMetadata?.summary?.data ?? []).toString(), '"charge the card"',
      'the summary given at start is described');
  } finally {
    await harness.close();
  }
});
