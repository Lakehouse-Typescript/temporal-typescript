import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import { isTransientStoreError } from '../src/persistence/transient-store-errors.js';
import { asServiceError } from '../src/transport/grpc.js';
import { startInProcessService } from './support/in-process-service.js';

const withCode = (code: string, message = 'driver error'): Error => Object.assign(new Error(message), { code });

test('lost connections, aborted transactions and lost shards are transient; other failures are not', () => {
  for (const code of ['ECONNREFUSED', 'ECONNRESET', 'SQLITE_BUSY', 'ER_LOCK_DEADLOCK', 'PROTOCOL_CONNECTION_LOST', '40001', '40P01', '57P01', '08006']) {
    assert.equal(isTransientStoreError(withCode(code)), true, code);
  }
  assert.equal(isTransientStoreError(Object.assign(new Error('no hosts'), { name: 'NoHostAvailableError' })), true);
  assert.equal(isTransientStoreError(new Error('wrapped', { cause: withCode('ECONNRESET') })), true, 'a wrapped cause counts');
  for (const message of ['Connection terminated unexpectedly', 'Connection terminated due to connection timeout', 'Query read timeout',
    'timeout exceeded when trying to connect']) {
    assert.equal(isTransientStoreError(new Error(message)), true, `node-postgres: ${message}`);
  }
  assert.equal(isTransientStoreError(withCode('23505', 'Query read timeout')), false, 'a coded error is judged by its code');
  assert.equal(isTransientStoreError(new Error('Connection terminated unexpectedly.')), false, 'messages match exactly');
  for (const error of [new Error('bug'), new TypeError('x is undefined'), withCode('23505'), withCode('ER_DUP_ENTRY'), undefined, 'text']) {
    assert.equal(isTransientStoreError(error), false, String(error));
  }
});

test('a transient store failure maps to UNAVAILABLE without the database message; others stay INTERNAL', () => {
  const unavailable = asServiceError(withCode('ECONNREFUSED', 'connect ECONNREFUSED 10.0.0.7:5432'), 'test');
  assert.equal(unavailable.code, status.UNAVAILABLE);
  assert.equal(unavailable.details, 'Persistence is temporarily unavailable');
  assert.equal(unavailable.metadata.get('temporal-error-id').length, 1, 'the error ID ties the response to the log');
  assert.equal(asServiceError(new Error('bug'), 'test').code, status.INTERNAL);
});

test('a client sees UNAVAILABLE when the database refuses the connection', async () => {
  let refuse = false;
  const harness = await startInProcessService(store => new Proxy(store, {
    get(target, property, receiver) {
      const value: unknown = Reflect.get(target, property, receiver);
      if (property !== 'getWorkflow' || typeof value !== 'function') return value;
      return (...args: unknown[]) => {
        if (refuse) return Promise.reject(withCode('ECONNREFUSED', 'connect ECONNREFUSED 127.0.0.1:5432'));
        return value.apply(target, args);
      };
    },
  }));
  try {
    await harness.rpc('registerNamespace', { namespace: 'transient', workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    const started = await harness.rpc('startWorkflowExecution', {
      namespace: 'transient', workflowId: 'w', workflowType: { name: 'w' }, taskQueue: { name: 'q' },
      requestId: 'start-w', identity: 'test',
    });
    refuse = true;
    await assert.rejects(harness.rpc('describeWorkflowExecution', {
      namespace: 'transient', execution: { workflowId: 'w', runId: started.runId },
    }), (error: { code: number; details: string }) => {
      assert.equal(error.code, status.UNAVAILABLE);
      assert.doesNotMatch(error.details, /127\.0\.0\.1/);
      return true;
    });
  } finally {
    refuse = false;
    await harness.close();
  }
});
