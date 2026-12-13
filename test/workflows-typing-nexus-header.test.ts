import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from './support/in-process-service.js';

const namespace = 'standalone-nexus-header';

test('a standalone Nexus operation keeps the request\'s Nexus header for Describe and the handler', async () => {
  const harness = await startInProcessService();
  try {
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    const id = 'header-endpoint-id';
    assert.equal(harness.store.createNexusEndpoint({
      id, name: 'header-endpoint', version: 1, createdAt: Date.now(), updatedAt: null,
      endpointData: temporal.api.nexus.v1.Endpoint.encode({
        id, spec: { name: 'header-endpoint', target: { worker: { namespace, taskQueue: 'header-handlers' } } },
      }).finish(),
    }), true);
    const started = await harness.rpc('startNexusOperationExecution', {
      namespace, operationId: 'traced-1', endpoint: 'header-endpoint', service: 'payments', operation: 'charge',
      scheduleToCloseTimeout: { seconds: 60 }, identity: 'checkout-client', requestId: 'traced-request-1',
      nexusHeader: { 'x-trace-id': 'trace-123', 'x-tenant': 'acme' },
    });
    assert.ok(started.runId);

    const described = await harness.rpc('describeNexusOperationExecution', {
      namespace, operationId: 'traced-1', runId: started.runId,
    });
    assert.deepEqual({ ...described.info.nexusHeader }, { 'x-trace-id': 'trace-123', 'x-tenant': 'acme' },
      'Describe returns the header given at start');

    const polled = await harness.rpc('pollNexusTaskQueue', {
      namespace, taskQueue: { name: 'header-handlers' }, identity: 'handler-worker',
    });
    assert.deepEqual({ ...polled.request?.header }, { 'x-trace-id': 'trace-123', 'x-tenant': 'acme' },
      'the handler receives the header given at start and nothing else');
  } finally {
    await harness.close();
  }
});
