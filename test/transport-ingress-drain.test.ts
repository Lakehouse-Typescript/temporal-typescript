import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test } from 'node:test';
import {
  credentials,
  Client,
  Metadata,
  Server,
  ServerCredentials,
  status,
  type sendUnaryData,
  type ServerUnaryCall,
  type ServiceError,
} from '@grpc/grpc-js';
import {
  isInternalOnlyMetadataKey,
  publicIngressMetadataInterceptor,
  stripInternalOnlyMetadata,
} from '../src/transport/ingress-metadata.js';
import {
  LongPollDrainer,
  matchingServiceLongPolls,
  workflowServiceLongPolls,
} from '../src/transport/long-poll-drain.js';
import { unary } from '../src/transport/grpc.js';
import { PrometheusRpcMetrics, prometheusServerInterceptor } from '../src/transport/metrics.js';

const jsonMethod = (path: string) => ({
  path,
  requestStream: false,
  responseStream: false,
  requestSerialize: (value: unknown) => Buffer.from(JSON.stringify(value)),
  requestDeserialize: (value: Buffer) => JSON.parse(value.toString()) as unknown,
  responseSerialize: (value: unknown) => Buffer.from(JSON.stringify(value)),
  responseDeserialize: (value: Buffer) => JSON.parse(value.toString()) as unknown,
});

async function startServer(server: Server): Promise<number> {
  return new Promise((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(),
      (error, port) => error ? reject(error) : resolve(port));
  });
}

function callUnary(
  port: number,
  path: string,
  request: unknown,
  metadata = new Metadata(),
  timeoutMs = 10_000,
): Promise<unknown> {
  const client = new Client(`127.0.0.1:${port}`, credentials.createInsecure());
  const method = jsonMethod(path);
  return new Promise((resolve, reject) => {
    client.makeUnaryRequest(method.path, method.requestSerialize, method.responseDeserialize, request, metadata,
      { deadline: Date.now() + timeoutMs }, (error, response) => {
        client.close();
        if (error) reject(error);
        else resolve(response);
      });
  });
}

test('classifies internal-only metadata keys', () => {
  assert.equal(isInternalOnlyMetadataKey('temporal-forwarded-principal-type-bin'), true);
  assert.equal(isInternalOnlyMetadataKey('Temporal-Forwarded-Principal-Name-At-Write-Time-Bin'), true);
  assert.equal(isInternalOnlyMetadataKey('temporal-principal-type'), true);
  assert.equal(isInternalOnlyMetadataKey('Temporal-Internal-Workflow-Source'), true);
  assert.equal(isInternalOnlyMetadataKey('authorization'), false);
  const metadata = new Metadata();
  metadata.set('temporal-forwarded-principal-type-bin', Buffer.from('admin'));
  metadata.set('authorization', 'Bearer x');
  assert.equal(stripInternalOnlyMetadata(metadata), 1);
  assert.deepEqual(Object.keys(metadata.getMap()), ['authorization']);
});

test('the public ingress interceptor drops forwarded-principal metadata before handlers see it', async () => {
  // Same composition as the frontend listener: the metrics interceptor is innermost so it records every status.
  const metrics = new PrometheusRpcMetrics();
  const server = new Server({ interceptors: [prometheusServerInterceptor(metrics), publicIngressMetadataInterceptor()] });
  const seen: string[][] = [];
  server.addService({ echo: jsonMethod('/test.Echo/Echo') } as never, {
    echo: (call: ServerUnaryCall<unknown, unknown>, callback: sendUnaryData<unknown>) => {
      seen.push(Object.keys(call.metadata.getMap()).filter(key => key.startsWith('temporal-') || key === 'x-custom'));
      callback(null, {});
    },
  });
  const port = await startServer(server);
  try {
    const metadata = new Metadata();
    metadata.set('temporal-forwarded-principal-type-bin', Buffer.from('temporal'));
    metadata.set('temporal-forwarded-principal-name-at-write-time-bin', Buffer.from('system'));
    metadata.set('temporal-principal-type', 'temporal');
    metadata.set('x-custom', 'kept');
    assert.deepEqual(await callUnary(port, '/test.Echo/Echo', { ping: 1 }, metadata), {});
    assert.deepEqual(seen, [['x-custom']]);
    assert.match(metrics.render(), /Echo/);
  } finally {
    server.forceShutdown();
  }
});

test('classifies long polls by service', () => {
  assert.equal(workflowServiceLongPolls('pollWorkflowTaskQueue', {}), 'empty');
  assert.equal(workflowServiceLongPolls('pollActivityTaskQueue', {}), 'empty');
  assert.equal(workflowServiceLongPolls('getWorkflowExecutionHistory', { waitNewEvent: true }), 'unavailable');
  assert.equal(workflowServiceLongPolls('getWorkflowExecutionHistory', {}), undefined);
  assert.equal(workflowServiceLongPolls('describeActivityExecution', { longPollToken: Buffer.from('t') }), 'unavailable');
  assert.equal(workflowServiceLongPolls('startWorkflowExecution', {}), undefined);
  assert.equal(workflowServiceLongPolls('executeMultiOperation', {
    operations: [{ startWorkflow: {} }, { updateWorkflow: {
      request: { meta: { updateId: 'update' } }, waitPolicy: { lifecycleStage: 3 },
    } }],
  }), 'unavailable');
  assert.equal(workflowServiceLongPolls('executeMultiOperation', { operations: [] }), undefined);
  assert.equal(matchingServiceLongPolls('pollNexusTaskQueue', {}), 'empty');
  assert.equal(matchingServiceLongPolls('syncTaskQueueTask', {}), undefined);
});

function fakeCall(request: Record<string, unknown>): ServerUnaryCall<Record<string, unknown>, unknown> {
  const call = new EventEmitter() as EventEmitter & Record<string, unknown>;
  Object.assign(call, {
    cancelled: false,
    request,
    metadata: new Metadata(),
    getPath: () => '/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue',
    getDeadline: () => Date.now() + 60_000,
  });
  return call as unknown as ServerUnaryCall<Record<string, unknown>, unknown>;
}

test('drain answers in-flight polls with empty responses and cancels the underlying operation', async () => {
  const drainer = new LongPollDrainer();
  let operationCancelled = false;
  const handlers = drainer.wrapHandlers({
    pollWorkflowTaskQueue: unary((_request, isCancelled, context) => new Promise(resolve => {
      context?.onCancelled?.(() => {
        operationCancelled = isCancelled();
        resolve({ late: true });
      });
    })),
    getWorkflowExecutionHistory: unary(() => new Promise(() => undefined)),
    describeNamespace: unary(() => ({ ok: true })),
  }, workflowServiceLongPolls);
  const invoke = (method: string, request: Record<string, unknown>) =>
    new Promise<{ error: ServiceError | null; value: unknown; calls: number }>(resolve => {
      let calls = 0;
      const result = { error: null as ServiceError | null, value: undefined as unknown, calls: 0 };
      (handlers[method] as unknown as (call: unknown, callback: sendUnaryData<unknown>) => void)(fakeCall(request),
        (error, value) => {
          calls += 1;
          result.error = error as ServiceError | null;
          result.value = value;
          result.calls = calls;
          setTimeout(() => resolve(result), 20);
        });
    });

  const poll = invoke('pollWorkflowTaskQueue', { namespace: 'default' });
  const history = invoke('getWorkflowExecutionHistory', { namespace: 'default', waitNewEvent: true });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(drainer.inFlightCount, 2);
  assert.equal(drainer.drain(), 2);

  const polled = await poll;
  assert.equal(polled.error, null);
  assert.deepEqual(polled.value, {});
  assert.equal(polled.calls, 1, 'the late handler result is not delivered a second time');
  assert.equal(operationCancelled, true);
  const waited = await history;
  assert.equal(waited.error?.code, status.UNAVAILABLE);

  const rejected = await invoke('pollWorkflowTaskQueue', {});
  assert.equal(rejected.error?.code, status.UNAVAILABLE, 'new polls fail fast once draining');
  const unaffected = await invoke('describeNamespace', {});
  assert.deepEqual(unaffected.value, { ok: true });
});

test('a draining gRPC server returns an empty poll response long before the poll timeout', async () => {
  const drainer = new LongPollDrainer();
  const server = new Server();
  server.addService({ pollWorkflowTaskQueue: jsonMethod('/test.Poll/PollWorkflowTaskQueue') } as never,
    drainer.wrapHandlers({
      pollWorkflowTaskQueue: unary(() => new Promise(resolve => setTimeout(() => resolve({ task: 'late' }), 50_000).unref())),
    }, workflowServiceLongPolls));
  const port = await startServer(server);
  try {
    const startedAt = Date.now();
    const response = callUnary(port, '/test.Poll/PollWorkflowTaskQueue', { namespace: 'default' }, new Metadata(), 60_000);
    while (drainer.inFlightCount === 0) await new Promise(resolve => setTimeout(resolve, 10));
    drainer.drain();
    assert.deepEqual(await response, {});
    assert.ok(Date.now() - startedAt < 5_000);
    await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
  } finally {
    server.forceShutdown();
  }
});
