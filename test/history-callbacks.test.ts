import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { status } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import type { CallbackDeliveryRecord, NamespaceRecord, NewTask, WorkflowKey, WorkflowRecord } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import {
  CallbackService,
  type CallbackServiceDependencies,
  type CallbackStore,
} from '../src/history/callbacks/callback-service.js';
import type { CallbackAllowedAddressRule } from '../src/history/workflow-task-completion-pagination.js';
import type { NexusCircuitBreakerPermit } from '../src/history/nexus-circuit-breaker.js';
import {
  nexusExternalFailureFromJson,
  nexusHttpContentHeaders,
  nexusHttpPayload,
  type NexusFailureJson,
} from '../src/history/nexus/nexus-http.js';
import type { RpcError } from '../src/transport/grpc.js';

const namespace = { id: 'namespace-id', name: 'default' } as NamespaceRecord;
const key: WorkflowKey = { namespaceId: namespace.id, workflowId: 'workflow', runId: 'run' };
const startTime = Date.UTC(2026, 0, 1);

/** A closed run whose completion event (id 2) carries `result` as its first payload. */
function completedHistory(): Uint8Array[] {
  return [
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: 'callbacks' },
    }, startTime),
    historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, 'workflowExecutionCompletedEventAttributes', {
      result: { payloads: [{ metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from('"done"') }] },
    }, startTime + 1_000),
  ];
}

function delivery(callback: Record<string, unknown>, overrides: Partial<CallbackDeliveryRecord> = {}): CallbackDeliveryRecord {
  return {
    ...key, id: 'delivery-1', callback, trigger: 'workflow-closed', registrationEventId: 1, callbackIndex: 0,
    registrationTime: startTime, state: 'scheduled', attempt: 0, blockedReason: '', requestId: 'request-1',
    triggerEventId: 2, leaseOwner: 'processor', leaseUntil: Date.now() + 60_000, ...overrides,
  };
}

type Outcome = Parameters<CallbackStore['finishCallbackDelivery']>[3];

/** One leasable delivery over one closed run; records every outcome and scheduled handler task. */
function fakeStore(pending: CallbackDeliveryRecord[], listed: CallbackDeliveryRecord[] = [], history = completedHistory()) {
  const outcomes: { id: string; outcome: Outcome }[] = [];
  const handlerTasks: NewTask[] = [];
  const store: Partial<CallbackStore> = {
    async leaseCallbackDelivery() {
      return pending.shift();
    },
    async getWorkflow() {
      return { ...key, workflowType: 'callbacks', status: 'completed', startTime, nextEventId: 3 } as WorkflowRecord;
    },
    async listHistory() {
      return [...history];
    },
    async getNamespaceById(id) {
      return id === namespace.id ? namespace : undefined;
    },
    async finishCallbackDelivery(id, _leaseOwner, _completedAt, outcome) {
      outcomes.push({ id, outcome });
      return true;
    },
    async scheduleCallbackHandlerTask(_id, _leaseOwner, task) {
      handlerTasks.push(task);
      return true;
    },
    async listCallbackDeliveries(_key, trigger) {
      return listed.filter(item => trigger === undefined || item.trigger === trigger);
    },
  };
  return { store: store as CallbackStore, outcomes, handlerTasks };
}

function callbackService(store: CallbackStore, overrides: Partial<CallbackServiceDependencies> = {}, options: {
  allowedAddresses?: CallbackAllowedAddressRule[];
} = {}) {
  const circuitResults: string[] = [];
  const service = new CallbackService({
    store,
    config: {
      callbackAllowedAddressesForNamespace: () => options.allowedAddresses ?? [{ pattern: '*', allowInsecure: true }],
      callbackHeaderMaxSizeForNamespace: () => 1_024,
      callbackMaxPerExecutionForNamespace: () => 2,
      callbackNexusHandlerSourceContextMaxSizeForNamespace: () => 1_024,
      callbackRequestTimeoutLeaseMsForNamespace: () => 10_000,
      callbackRequestTimeoutMsForDestination: () => 1_000,
      callbackRetryDelayMs: () => 1_000,
      callbackUrlMaxLengthForNamespace: () => 1_000,
      nexusOperationMaxOperationNameLengthForNamespace: () => 100,
      nexusOperationMaxServiceNameLengthForNamespace: () => 100,
    },
    nexusCircuitBreaker: {
      acquire(_namespaceId: string, destination: string) {
        circuitResults.push(`acquire:${destination}`);
        return { allowed: true as const, permit: { key: destination, generation: 1, probe: false } };
      },
      recordSuccess(permit: NexusCircuitBreakerPermit) {
        circuitResults.push(`success:${permit.key}`);
      },
      recordRetryableFailure(permit: NexusCircuitBreakerPermit) {
        circuitResults.push(`failure:${permit.key}`);
      },
    },
    async completeNexusOperationFromCallback() {
      throw new Error('not expected');
    },
    ...overrides,
  });
  return { service, circuitResults };
}

test('callback registration enforces the allow-list, non-public IP literals, enabled kinds and the per-execution limit', () => {
  const { store } = fakeStore([]);
  const { service } = callbackService(store);
  const reject = (value: unknown, pattern: RegExp, kinds: readonly ('nexus' | 'nexusHandler')[] = ['nexus'], existing = 0) =>
    assert.throws(() => service.validateCompletionCallbacks(value, 'default', existing, kinds),
      (error: RpcError) => error.code === status.INVALID_ARGUMENT && pattern.test(error.message));

  service.validateCompletionCallbacks([{ nexus: { url: 'https://callbacks.example.com/done' } }], 'default', 0, ['nexus']);
  service.validateCompletionCallbacks([{ nexus: { url: 'temporal://system' } }], 'default', 0, ['nexus']);
  reject([{ nexus: { url: 'http://127.0.0.1:9/done' } }], /non-public address/);
  reject([{ nexus: { url: 'http://[::ffff:10.0.0.1]/done' } }], /non-public address/);
  reject([{ nexus: { url: 'https://callbacks.example.com/done' } }], /not enabled/, []);
  reject([{ nexus: { url: 'https://a.example.com' } }], /more than 2 callbacks/, ['nexus'], 2);
  reject([{ internal: {} }], /internal callback variant/);
  reject([{ nexus: { url: 'https://callbacks.example.com/done', header: { 'bad header': 'x' } } }], /invalid header/);

  const exact = callbackService(store, {}, { allowedAddresses: [{ pattern: '127.0.0.1:9', allowInsecure: true }] }).service;
  exact.validateCompletionCallbacks([{ nexus: { url: 'http://127.0.0.1:9/done' } }], 'default', 0, ['nexus']);
  assert.throws(() => exact.validateCompletionCallbacks([{ nexus: { url: 'http://other.example.com/done' } }], 'default', 0, ['nexus']),
    /does not match a configured callback address/);
});

test('concurrent callback passes reserve dispatch capacity before waiting for a lease', async () => {
  const { store } = fakeStore([]);
  let activeLeases = 0;
  let maximumActiveLeases = 0;
  let leaseCalls = 0;
  store.leaseCallbackDelivery = async () => {
    leaseCalls++;
    activeLeases++;
    maximumActiveLeases = Math.max(maximumActiveLeases, activeLeases);
    try {
      await new Promise(resolve => setTimeout(resolve, 10));
      return undefined;
    } finally {
      activeLeases--;
    }
  };
  const { service } = callbackService(store);
  const results = await Promise.all(Array.from({ length: 12 }, () => service.processDueCallbackDeliveries(namespace, 1)));
  assert.deepEqual(results, Array.from({ length: 12 }, () => 0));
  assert.equal(leaseCalls, 8);
  assert.equal(maximumActiveLeases, 8);
});

test('an internal callback completes the caller operation directly and records success', async () => {
  const { store, outcomes } = fakeStore([delivery({ nexus: {
    url: 'temporal://system', header: { 'Nexus-Callback-Token': 'caller-token' },
  } })]);
  const completions: unknown[][] = [];
  const { service, circuitResults } = callbackService(store, {
    async completeNexusOperationFromCallback(...args) {
      completions.push(args);
    },
  });
  assert.equal(await service.processDueCallbackDeliveries(namespace, 10), 1);
  assert.equal(completions.length, 1);
  const [namespaceName, token, state, body, contentType, headers] = completions[0] as [
    string, string, string, Uint8Array, string, Record<string, string>];
  assert.equal(namespaceName, 'default');
  assert.equal(token, 'caller-token');
  assert.equal(state, 'succeeded');
  assert.equal(Buffer.from(body).toString('utf8'), '"done"');
  assert.equal(contentType, 'application/json');
  assert.equal(headers['nexus-operation-state'], 'succeeded');
  assert.equal(headers['nexus-operation-close-time'], new Date(startTime + 1_000).toISOString());
  assert.deepEqual(outcomes, [{ id: 'delivery-1', outcome: { success: true } }]);
  assert.deepEqual(circuitResults, [], 'internal callbacks bypass the HTTP circuit breaker');
});

test('Nexus callbacks preserve workflow failure and cancellation details', async () => {
  const payload = { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from('{"code":42}') };
  for (const canceled of [false, true]) {
    const terminal = canceled
      ? historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
        'workflowExecutionCanceledEventAttributes', { details: { payloads: [payload] } }, startTime + 1_000)
      : historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
        'workflowExecutionFailedEventAttributes', { failure: {
          message: 'Greeting failed', applicationFailureInfo: { type: 'GreetingFailure', nonRetryable: true,
            details: { payloads: [payload] } },
        } }, startTime + 1_000);
    const { store, outcomes } = fakeStore([delivery({ nexus: { url: 'temporal://system' } })], [], [completedHistory()[0]!, terminal]);
    const { service } = callbackService(store, {
      async completeNexusOperationFromCallback(_namespace, _token, state, body) {
        assert.equal(state, canceled ? 'canceled' : 'failed');
        const failure = nexusExternalFailureFromJson(JSON.parse(Buffer.from(body).toString('utf8')) as NexusFailureJson);
        const info = canceled ? failure.canceledFailureInfo : failure.applicationFailureInfo;
        if (!canceled) assert.equal(failure.applicationFailureInfo?.type, 'GreetingFailure');
        assert.equal(Buffer.from(info?.details?.payloads?.[0]?.data ?? []).toString(), '{"code":42}');
      },
    });
    await service.processDueCallbackDeliveries(namespace, 10);
    assert.deepEqual(outcomes, [{ id: 'delivery-1', outcome: { success: true } }]);
  }
});

test('a callback for a timed-out workflow reports the timeout as its failure', async () => {
  const timedOut = [
    completedHistory()[0]!,
    historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, 'workflowExecutionTimedOutEventAttributes', {
      retryState: temporal.api.enums.v1.RetryState.RETRY_STATE_TIMEOUT,
    }, startTime + 1_000),
  ];
  const internal = delivery({ nexus: { url: 'temporal://system', header: { 'Nexus-Callback-Token': 'caller-token' } } });
  const { store } = fakeStore([internal], [], timedOut);
  const completions: unknown[][] = [];
  const { service } = callbackService(store, {
    async completeNexusOperationFromCallback(...args) {
      completions.push(args);
    },
  });
  assert.equal(await service.processDueCallbackDeliveries(namespace, 10), 1);
  const [, , state, body] = completions[0] as [string, string, string, Uint8Array];
  assert.equal(state, 'failed');
  const failure = nexusExternalFailureFromJson(JSON.parse(Buffer.from(body).toString('utf8')) as NexusFailureJson);
  assert.equal(failure.message, 'operation exceeded internal timeout');
  assert.ok(failure.timeoutFailureInfo);

  const handler = delivery({ nexusHandler: { taskQueue: '', taskQueueName: 'handlers', service: 'svc', operation: 'op' } });
  const request = await callbackService(fakeStore([], [], timedOut).store).service.nexusHandlerCallbackRequest(handler);
  assert.ok(request);
  const completion = temporal.api.notificationservice.v1.OnCompleteRequest.decode(request.payload.data);
  assert.equal(completion.failure?.message, 'Workflow timed out');
});

test('a callback whose host resolves to a non-public address fails permanently without a request', async () => {
  const { store, outcomes } = fakeStore([delivery({ nexus: { url: 'http://localhost:1/done' } })]);
  const { service, circuitResults } = callbackService(store);
  const originalWarn = console.warn;
  console.warn = () => {};
  try {
    assert.equal(await service.processDueCallbackDeliveries(namespace, 10), 1);
  } finally {
    console.warn = originalWarn;
  }
  assert.equal(outcomes.length, 1);
  assert.equal(outcomes[0]!.outcome.success, false);
  assert.equal(outcomes[0]!.outcome.permanentFailure, true);
  assert.match(String(outcomes[0]!.outcome.failure?.message), /non-public address/);
  assert.deepEqual(circuitResults, [
    'acquire:http://localhost:1/done',
    'success:http://localhost:1/done',
  ], 'a security-policy rejection releases the circuit permit without counting as a remote failure');
});

test('a NexusHandler callback is scheduled as a handler task carrying an OnCompleteRequest', async () => {
  const handlerDelivery = delivery({ nexusHandler: { taskQueue: '', taskQueueName: 'handlers', service: 'svc', operation: 'op' } });
  const { store, handlerTasks, outcomes } = fakeStore([handlerDelivery]);
  const { service } = callbackService(store);
  assert.equal(await service.processDueCallbackDeliveries(namespace, 10), 1);
  assert.equal(outcomes.length, 0);
  assert.equal(handlerTasks.length, 1);
  assert.equal(handlerTasks[0]!.kind, 'nexus-handler-callback');
  assert.equal(handlerTasks[0]!.taskQueue, 'handlers');
  assert.equal(handlerTasks[0]!.callbackDeliveryAttempt, 1);

  const request = await service.nexusHandlerCallbackRequest(handlerDelivery);
  assert.ok(request);
  const completion = temporal.api.notificationservice.v1.OnCompleteRequest.decode(request.payload.data);
  assert.equal(Buffer.from(completion.success!.data!).toString('utf8'), '"done"');
  assert.equal(request.links[0].url, 'temporal:/default/workflows/workflow/run/callbacks/request-1');
});

test('callback infos project delivery state for DescribeWorkflowExecution', async () => {
  const listed = [
    delivery({ nexus: { url: 'https://a.example.com' } }, { state: 'backing-off', attempt: 2, nextAttemptScheduleTime: startTime }),
    delivery({ nexus: { url: 'https://b.example.com' } }, { trigger: 'workflow-update-completed', updateId: 'update-1' }),
  ];
  const { store } = fakeStore([], listed);
  const { service } = callbackService(store);
  const infos = await service.workflowCallbackInfosAsync(key);
  assert.equal(infos.length, 2);
  assert.equal(infos[0]!.state, temporal.api.enums.v1.CallbackState.CALLBACK_STATE_BACKING_OFF);
  assert.deepEqual(infos[0]!.trigger, { workflowClosed: {} });
  assert.deepEqual(infos[1]!.trigger, { updateWorkflowExecutionCompleted: { updateId: 'update-1' } });
});

test('a callback delivers the result payload with its metadata', async () => {
  const bytes = (metadata: Record<string, string>): Record<string, Uint8Array> =>
    Object.fromEntries(Object.entries(metadata).map(([name, value]) => [name, Buffer.from(value)]));
  const requests: { headers: Record<string, string>; body: Buffer }[] = [];
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk as Buffer));
    request.on('end', () => {
      requests.push({ headers: request.headers as Record<string, string>, body: Buffer.concat(chunks) });
      response.writeHead(200).end();
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  try {
    const { port } = server.address() as AddressInfo;
    for (const [metadata, contentType] of [
      [{ encoding: 'json/plain' }, 'application/json'],
      [{ encoding: 'binary/plain' }, 'application/octet-stream'],
      [{ encoding: 'json/protobuf', messageType: 'example.Message' },
        'application/json; format=protobuf; message-type="example.Message"'],
      [{ encoding: 'binary/protobuf', messageType: 'example.Message' }, 'application/x-protobuf; message-type="example.Message"'],
      [{ encoding: 'binary/encrypted', 'encryption-key-id': 'key-1' }, 'application/x-temporal-payload'],
      [{ encoding: 'json/plain', custom: 'value' }, 'application/x-temporal-payload'],
      [{ encoding: 'unknown/nexus-content', type: 'text/plain', language: 'fr' }, 'text/plain'],
    ] as const) {
      const payload = { metadata: bytes(metadata), data: Buffer.from('{"done":1}') };
      const history = [completedHistory()[0]!, historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
        'workflowExecutionCompletedEventAttributes', { result: { payloads: [payload] } }, startTime + 1_000)];
      const { store, outcomes } = fakeStore([
        delivery({ nexus: { url: 'temporal://system', header: { 'Nexus-Callback-Token': 'token-1' } } }),
        delivery({ nexus: { url: `http://127.0.0.1:${port}/done` } }),
      ], [], history);
      const { service } = callbackService(store, {
        async completeNexusOperationFromCallback(_namespace, _token, _state, body, type, headers) {
          requests.push({ headers: { ...headers, 'content-type': type }, body: Buffer.from(body) });
        },
      }, { allowedAddresses: [{ pattern: `127.0.0.1:${port}`, allowInsecure: true }] });
      await service.processDueCallbackDeliveries(namespace, 10);
      const label = JSON.stringify(metadata);
      assert.deepEqual(outcomes.map(item => item.outcome.success), [true, true], label);
      for (const { headers, body } of requests.splice(0)) {
        assert.equal(headers['content-type'], contentType, label);
        const received = nexusHttpPayload(body, headers['content-type'], nexusHttpContentHeaders(headers));
        assert.deepEqual(Object.entries(received.metadata ?? {}).map(([name, value]) => [name, Buffer.from(value).toString()]).sort(),
          Object.entries(metadata).sort(), label);
        assert.equal(Buffer.from(received.data ?? []).toString(), '{"done":1}', label);
      }
    }
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});
