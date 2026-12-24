import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { status } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import type { LeasedTask, NamespaceRecord, NewTask, WorkflowKey, WorkflowRecord } from '../src/domain.js';
import { eventAttributes, EventType, historyEvent } from '../src/history/events.js';
import { historyEventType } from '../src/history/workflow-service-helpers.js';
import {
  NexusService,
  type NexusServiceDependencies,
  type NexusStore,
} from '../src/history/nexus/nexus-service.js';
import {
  nexusCompletionToken,
  nexusOperationClosed,
  nexusOperationStarted,
} from '../src/history/nexus/nexus-history.js';
import {
  nexusHttpDuration,
  nexusHttpLinkHeader,
  nexusHttpLinksFromHeader,
  nexusHttpStatusForHandlerType,
} from '../src/history/nexus/nexus-http.js';
import type { NexusCircuitBreakerPermit } from '../src/history/nexus-circuit-breaker.js';
import type { RpcError, RpcRequest } from '../src/transport/grpc.js';

const namespace = { id: 'namespace-id', name: 'default' } as NamespaceRecord;
const key: WorkflowKey = { namespaceId: namespace.id, workflowId: 'caller', runId: 'run' };
const scheduledAt = Date.UTC(2026, 0, 1);
/** Task tokens are base64url in the store and bytes on the wire. */
const taskToken = Buffer.from('nexus-task-1').toString('base64url');

function scheduledEvent(eventId: number, requestId = 'request-1'): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, 'nexusOperationScheduledEventAttributes', {
    endpoint: 'endpoint', endpointId: 'endpoint-id', service: 'svc', operation: 'op', requestId,
  }, scheduledAt);
}

function startedHistory(): Uint8Array[] {
  return [
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: 'caller' },
    }, scheduledAt),
    scheduledEvent(2),
  ];
}

function leasedTask(overrides: Partial<LeasedTask> = {}): LeasedTask {
  return {
    ...key, id: 'task-id', kind: 'nexus', taskQueue: 'handlers', scheduledEventId: 2, taskToken,
    leaseOwner: 'worker', leaseUntil: Date.now() + 60_000, attempt: 1, ...overrides,
  } as LeasedTask;
}

/** A single-run History store: outcome writes succeed only while the producing task is still leased. */
function fakeStore(history: Uint8Array[], options: { workflowType?: string; tasks?: LeasedTask[] } = {}) {
  let record = {
    ...key, workflowType: options.workflowType ?? 'caller', taskQueue: 'tq', status: 'running', nextEventId: history.length + 1,
  } as WorkflowRecord;
  const tasks = new Map((options.tasks ?? []).map(task => [task.taskToken, task]));
  const completedTokens: string[] = [];
  const writes: { events: Uint8Array[]; newTasks: NewTask[]; status?: WorkflowRecord['status']; invalidated: number }[] = [];
  const commit = (events: Uint8Array[], newTasks: NewTask[] = [], workflowStatus?: WorkflowRecord['status'],
    invalidations?: unknown[]): void => {
    history.push(...events);
    record = { ...record, nextEventId: record.nextEventId + events.length, ...(workflowStatus ? { status: workflowStatus } : {}) };
    writes.push({ events, newTasks, ...(workflowStatus ? { status: workflowStatus } : {}), invalidated: invalidations?.length ?? 0 });
  };
  const store: Partial<NexusStore> = {
    async getWorkflow() {
      return record;
    },
    async listHistory() {
      return [...history];
    },
    async getNamespaceById(id) {
      return id === namespace.id ? namespace : undefined;
    },
    async getTaskByToken(token) {
      return tasks.get(token);
    },
    async getNexusTaskByToken(token) {
      return tasks.get(token);
    },
    async completeTask(token) {
      completedTokens.push(token);
      tasks.delete(token);
    },
    async completeTaskAndAppendHistory(token, _key, events, {
      newTasks,
      status: workflowStatus,
      invalidateTasks: invalidations,
    } = {}) {
      if (!tasks.delete(token)) return false;
      completedTokens.push(token);
      commit(events, newTasks, workflowStatus, invalidations as unknown[] | undefined);
      return true;
    },
    async appendHistory(_key, events, newTasks, workflowStatus, invalidations) {
      commit(events, newTasks, workflowStatus, invalidations as unknown[] | undefined);
    },
  };
  return { store: store as NexusStore, history, writes, completedTokens, tasks };
}

function fakeCircuitBreaker() {
  const results: string[] = [];
  let generation = 0;
  return {
    results,
    breaker: {
      acquire(_namespaceId: string, destination: string) {
        return { allowed: true as const, permit: { key: destination, generation: ++generation, probe: false } };
      },
      recordSuccess(permit: NexusCircuitBreakerPermit) {
        results.push(`success:${permit.key}`);
      },
      recordRetryableFailure(permit: NexusCircuitBreakerPermit) {
        results.push(`failure:${permit.key}`);
      },
    },
  };
}

function nexusService(store: NexusStore, overrides: Partial<NexusServiceDependencies> = {}) {
  const circuit = fakeCircuitBreaker();
  const service = new NexusService({
    store,
    config: {
      callbackRetryDelayMs: () => 1_000,
      workflowExecutionLimitsForNamespace: () => ({
        maximumSignalsPerExecution: 10_000,
        blobSizeLimitWarnBytes: 512 * 1024,
        blobSizeLimitErrorBytes: 2 * 1024 * 1024,
        memoSizeLimitWarnBytes: 2 * 1024,
        memoSizeLimitErrorBytes: 2 * 1024 * 1024,
      }),
    },
    matchingClient: undefined,
    nexusCircuitBreaker: circuit.breaker,
    nexusRetryPolicyProvider: { get: () => ({ initialIntervalMs: 1_000, maximumIntervalMs: 10_000 }) },
    nexusCallbackAllowedOrigins: new Set(),
    async getNamespaceAsync(name) {
      if (name !== namespace.name) throw new Error(`unknown namespace ${String(name)}`);
      return namespace;
    },
    async assertRequestNamespaceId() {},
    async assertRequestTaskNamespace() {},
    nextWorkflowTask: (record, _history, workflow) => [{
      ...workflow, kind: 'workflow', taskQueue: record.taskQueue, scheduledEventId: 0,
    }],
    async workflowTaskScheduledEvent(eventId) {
      return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {
        taskQueue: { name: 'tq' },
      });
    },
    callbackExactHosts: () => new Set(),
    callbackAllowedAddressRules: () => [{ pattern: '*', allowInsecure: true }],
    callbackCircuitDestination: url => url,
    async nexusHandlerCallbackRequest() {
      return undefined;
    },
    ...overrides,
  });
  return { service, circuit };
}

test('Nexus-Link headers round-trip, and malformed timeouts and links are rejected', () => {
  const links = nexusHttpLinksFromHeader('<temporal:///a,b>; type="x.\\"y"');
  assert.deepEqual(links, [{ url: 'temporal:///a,b', type: 'x."y' }]);
  assert.equal(nexusHttpLinkHeader(links), '<temporal:///a,b>; type="x.\\"y"');
  assert.throws(() => nexusHttpLinksFromHeader('<temporal:///a'), /malformed/);
  assert.throws(() => nexusHttpLinksFromHeader('<temporal:///a>'), /type parameter/);
  assert.equal(nexusHttpDuration('250ms', 10_000), 250);
  assert.equal(nexusHttpDuration('2m', 10_000), 120_000);
  assert.equal(nexusHttpDuration('10m', 10_000), 300_000, 'request timeouts are capped at five minutes');
  assert.throws(() => nexusHttpDuration('1h', 10_000), /250ms, 5s, or 2m/);
});

test('Nexus handler error types map to HTTP statuses', () => {
  assert.equal(nexusHttpStatusForHandlerType('not_found'), 404);
  assert.equal(nexusHttpStatusForHandlerType('UPSTREAM_TIMEOUT'), 520);
  assert.equal(nexusHttpStatusForHandlerType('SOMETHING_ELSE'), 500);
});

test('an inbound task-queue request rejects non-public callback hosts unless the namespace names them exactly', async () => {
  const { store } = fakeStore(startedHistory());
  const dispatched: RpcRequest[] = [];
  const exactHosts = new Set<string>();
  const consulted: Array<{ hostname: string; patterns: string[] }> = [];
  const { service } = nexusService(store, {
    callbackExactHosts: (url, rules) => {
      consulted.push({ hostname: url.hostname, patterns: rules.map(rule => rule.pattern) });
      return exactHosts;
    },
    matchingClient: {
      async dispatchNexusTask(_namespaceId, _taskQueue, request) {
        dispatched.push(request);
        return { response: { startOperation: { syncSuccess: {
          payload: { metadata: { encoding: Buffer.from('binary/plain') }, data: Buffer.from('ok') },
        } } } };
      },
      async respondNexusTaskDispatch() {},
      async respondWorkerCommand() {},
    },
  });
  const request = (callback: string) => service.handleNexusHttpRequestByNamespaceAndTaskQueue(
    'default', 'handlers', 'svc', 'op', false,
    new URL(`http://frontend/nexus?callback=${encodeURIComponent(callback)}`),
    { authorization: 'Bearer secret', connection: 'close', 'x-trace': 't-1', 'nexus-callback-token': 'cb-token' },
    Buffer.from('{}'),
  );

  const rejected = await request('http://127.0.0.1:9/callback');
  assert.equal(rejected.statusCode, 400);
  assert.match(Buffer.from(rejected.body).toString('utf8'), /non-public address/);
  assert.deepEqual(consulted, [{ hostname: '127.0.0.1', patterns: ['*'] }]);
  assert.equal(dispatched.length, 0);

  exactHosts.add('127.0.0.1');
  const accepted = await request('http://127.0.0.1:9/callback');
  assert.equal(accepted.statusCode, 200);
  assert.equal(Buffer.from(accepted.body).toString('utf8'), 'ok');
  assert.equal(dispatched.length, 1);
  const forwarded = JSON.parse(String(dispatched[0]!.header)) as Record<string, string>;
  assert.deepEqual(forwarded, { 'x-trace': 't-1' }, 'credentials and hop-by-hop headers are not forwarded');
  assert.equal(dispatched[0]!.startOperation.callback, 'http://127.0.0.1:9/callback');
  assert.equal(dispatched[0]!.startOperation.callbackHeader, JSON.stringify({ token: 'cb-token' }));
});

test('an inbound request without a Matching client is unavailable and retryable', async () => {
  const { store } = fakeStore(startedHistory());
  const { service } = nexusService(store);
  const response = await service.handleNexusHttpRequestByNamespaceAndTaskQueue(
    'default', 'handlers', 'svc', 'op', false, new URL('http://frontend/nexus'), {}, new Uint8Array(),
  );
  assert.equal(response.statusCode, 503);
  assert.deepEqual(JSON.parse(Buffer.from(response.body).toString('utf8')).details,
    { type: 'UNAVAILABLE', retryableOverride: true });
});

test('a synchronous worker result completes the operation and schedules a workflow task', async () => {
  const task = leasedTask();
  const { store, history, writes } = fakeStore(startedHistory(), { tasks: [task] });
  const { service, circuit } = nexusService(store);

  const admitted = await service.nexusTaskPollResponse(task, { pollerGroupId: 'group' });
  assert.equal((admitted.request as RpcRequest).startOperation.requestId, 'request-1');
  assert.equal((admitted.request as RpcRequest).startOperation.callbackHeader['Temporal-Callback-Token'],
    nexusCompletionToken(task.taskToken, 'request-1'));

  await service.respondNexusTaskCompleted({
    taskToken: Buffer.from(task.taskToken, 'base64url'),
    response: { startOperation: { syncSuccess: { payload: { data: Buffer.from('result') } } } },
  });
  assert.equal(writes.length, 1);
  assert.deepEqual(writes[0]!.events.map(historyEventType), [
    EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
  ]);
  assert.equal(writes[0]!.newTasks[0]!.kind, 'workflow');
  assert.equal(writes[0]!.newTasks[0]!.scheduledEventId, 4);
  assert.equal(writes[0]!.invalidated, 4, 'every other queued Nexus task of the operation is invalidated');
  assert.equal(nexusOperationClosed(history, 2), true);
  assert.deepEqual(circuit.results, ['success:endpoint-id']);
});

test('a retryable handler failure reschedules the task with backoff instead of failing the operation', async () => {
  const task = leasedTask({ attempt: 3 });
  const { store, writes, history } = fakeStore(startedHistory(), { tasks: [task] });
  const { service } = nexusService(store);
  const before = Date.now();
  await service.respondNexusTaskFailed({
    taskToken: Buffer.from(task.taskToken, 'base64url'),
    failure: { message: 'try later', nexusHandlerFailureInfo: { type: 'UNAVAILABLE' } },
  });
  assert.equal(writes.length, 1);
  assert.equal(writes[0]!.events.length, 0);
  const retry = writes[0]!.newTasks[0]!;
  assert.equal(retry.kind, 'nexus');
  assert.equal(retry.attempt, 3);
  assert.ok(retry.availableAt! >= before + 4_000, 'third attempt waits initialInterval * 2^2');
  assert.equal(nexusOperationClosed(history, 2), false);
});

test('worker responses for unknown task tokens are NOT_FOUND', async () => {
  const { store } = fakeStore(startedHistory());
  const { service } = nexusService(store);
  await assert.rejects(service.respondNexusTaskCompleted({
    taskToken: Buffer.from('missing'),
    response: { startOperation: { syncSuccess: {} } },
  }), (error: RpcError) => error.code === status.NOT_FOUND);
});

test('an async completion callback must carry the operation request ID, and records start and outcome', async () => {
  const task = leasedTask();
  const { store, history, writes } = fakeStore(startedHistory(), { tasks: [task] });
  const { service } = nexusService(store);
  const headers = { 'Nexus-Operation-Token': 'op-token', 'Nexus-Operation-State': 'succeeded' };

  await assert.rejects(service.completeNexusOperationFromCallback(
    'default', nexusCompletionToken(task.taskToken, 'another-request'), 'succeeded', Buffer.from('{}'), 'application/json', headers,
  ), (error: RpcError) => error.code === status.NOT_FOUND);
  assert.equal(writes.length, 0);

  await service.completeNexusOperationFromCallback(
    'default', nexusCompletionToken(task.taskToken, 'request-1'), 'succeeded', Buffer.from('{"v":1}'), 'application/json', headers,
  );
  assert.deepEqual(writes[0]!.events.map(historyEventType), [
    EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED,
    EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
    EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
  ]);
  assert.equal(nexusOperationStarted(history, 2)?.operationToken, 'op-token');
  const completed = eventAttributes(writes[0]!.events[1]!, 'nexusOperationCompletedEventAttributes');
  assert.equal(Buffer.from(completed?.result?.data ?? []).toString('utf8'), '{"v":1}');
});

test('an internal worker callback can complete across its recorded target namespace', async () => {
  const task = leasedTask({ taskQueueNamespaceId: 'target-id' });
  const { store, writes } = fakeStore(startedHistory(), { tasks: [task] });
  const getNamespace = store.getNamespaceById.bind(store);
  store.getNamespaceById = async id => id === 'target-id'
    ? { id, name: 'target' } as NamespaceRecord : getNamespace(id);
  const { service } = nexusService(store);
  const token = nexusCompletionToken(task.taskToken, 'request-1');
  const headers = { 'Nexus-Operation-Token': 'op-token', 'Nexus-Operation-State': 'succeeded' };
  for (const [name, internal] of [['target', false], ['unrelated', true]] as const) {
    await assert.rejects(service.completeNexusOperationFromCallback(
      name, token, 'succeeded', Buffer.from('{}'), 'application/json', headers, undefined, internal,
    ), (error: RpcError) => error.code === status.NOT_FOUND);
  }
  assert.equal(writes.length, 0);
  await service.completeNexusOperationFromCallback(
    'target', token, 'succeeded', Buffer.from('{}'), 'application/json', headers, undefined, true,
  );
  assert.equal(writes.length, 1);
});

test('Nexus worker responses use the task queue namespace', async () => {
  for (const response of ['completed', 'failed'] as const) {
    const task = leasedTask({ taskQueueNamespaceId: 'target-id' });
    const { store } = fakeStore(startedHistory(), { tasks: [task] });
    const { service } = nexusService(store, {
      async assertRequestTaskNamespace(request, expected) {
        if (request.namespace !== 'target' || expected.namespaceId !== 'target-id') throw new Error('Wrong namespace');
      },
    });
    const taskToken = Buffer.from(task.taskToken, 'base64url');
    const respond = (name: string) => response === 'completed'
      ? service.respondNexusTaskCompleted({ namespace: name, taskToken, response: {
        startOperation: { syncSuccess: { payload: { data: Buffer.from('result') } } },
      } })
      : service.respondNexusTaskFailed({ namespace: name, taskToken, failure: { message: 'failed' } });
    await assert.rejects(respond('default'), /Wrong namespace/);
    await respond('target');
  }
});

test('a legacy Nexus worker failure retains its Temporal failure details', async () => {
  const task = leasedTask();
  const { store, writes } = fakeStore(startedHistory(), { tasks: [task] });
  const { service } = nexusService(store);
  await service.respondNexusTaskCompleted({
    taskToken: Buffer.from(task.taskToken, 'base64url'),
    response: { startOperation: { operationError: { operationState: 'failed', failure: {
      message: 'failed', metadata: { type: 'temporal.api.failure.v1.Failure' },
      details: Buffer.from(JSON.stringify({ applicationFailureInfo: { type: 'Original', nonRetryable: true } })),
    } } } },
  });
  const failure = eventAttributes(writes[0]!.events[0]!, 'nexusOperationFailedEventAttributes')?.failure;
  assert.equal(failure?.cause?.applicationFailureInfo?.type, 'Original');
  assert.equal(failure?.cause?.applicationFailureInfo?.nonRetryable, true);
});

test('an external endpoint task without a usable URL fails the operation with a non-retryable handler error', async () => {
  const task = leasedTask({ kind: 'nexus-external', taskQueue: '' });
  const { store, writes } = fakeStore(startedHistory(), { tasks: [task] });
  (store as Partial<NexusStore>).getNexusEndpoint = async () => undefined;
  const { service } = nexusService(store);
  await service.processExternalNexusTask(task);
  assert.equal(writes.length, 1);
  assert.deepEqual(writes[0]!.events.map(historyEventType), [
    EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
  ]);
  const failure = eventAttributes(writes[0]!.events[0]!, 'nexusOperationFailedEventAttributes')?.failure;
  assert.equal(failure?.nexusOperationExecutionFailureInfo?.endpoint, 'endpoint');
  assert.equal(failure?.cause?.nexusHandlerFailureInfo?.type, 'BAD_REQUEST');
  assert.match(failure?.cause?.message ?? '', /does not have an external URL target/);
});

test('an external endpoint start request carries the request ID and callback, and a 200 completes the operation', async () => {
  const disposition = 'attachment; filename="café.txt"';
  const requests: { url: string; headers: Record<string, string | string[] | undefined>; body: string }[] = [];
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk as Buffer));
    request.on('end', () => {
      requests.push({ url: request.url ?? '', headers: request.headers, body: Buffer.concat(chunks).toString('utf8') });
      response.writeHead(200, { 'content-type': 'application/json', 'content-language': 'fr',
        'content-disposition': disposition }).end('{"ok":true}');
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  try {
    const port = (server.address() as AddressInfo).port;
    const history = [
      startedHistory()[0]!,
      historyEvent(2, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, 'nexusOperationScheduledEventAttributes', {
        endpoint: 'endpoint', endpointId: 'endpoint-id', service: 'svc', operation: 'op', requestId: 'request-1',
        input: { metadata: { encoding: Buffer.from('unknown/nexus-content'), type: Buffer.from('application/json'),
          language: Buffer.from('de'), disposition: Buffer.from(disposition) }, data: Buffer.from('{"in":1}') },
      }, Date.now()),
    ];
    const task = leasedTask({ kind: 'nexus-external', taskQueue: '' });
    const { store, writes } = fakeStore(history, { tasks: [task] });
    (store as Partial<NexusStore>).getNexusEndpoint = async id => id === 'endpoint-id' ? {
      id, name: 'endpoint', version: 1, createdAt: 0, updatedAt: null,
      endpointData: temporal.api.nexus.v1.Endpoint.encode({
        id, spec: { name: 'endpoint', target: { external: { url: `http://127.0.0.1:${port}/prefix` } } },
      }).finish(),
    } : undefined;
    // The test endpoint listens on loopback, which external endpoints may reach only when named exactly.
    const { service, circuit } = nexusService(store, {
      nexusExternalAllowedAddresses: ['127.0.0.1:*'],
      callbackUrl: 'https://callback.example:9443',
    });
    await service.processExternalNexusTask(task);

    assert.equal(requests.length, 1);
    const sent = new URL(requests[0]!.url, 'http://placeholder');
    assert.equal(sent.pathname, '/prefix/svc/op');
    assert.equal(sent.searchParams.get('callback'),
      'https://callback.example:9443/namespaces/default/nexus/callback?callback=true');
    assert.equal(requests[0]!.headers['nexus-request-id'], 'request-1');
    assert.equal(requests[0]!.headers['nexus-callback-token'], nexusCompletionToken(task.taskToken, 'request-1'));
    assert.equal(requests[0]!.headers['content-type'], 'application/json');
    assert.equal(requests[0]!.headers['content-language'], 'de');
    assert.equal(requests[0]!.headers['content-disposition'], Buffer.from(disposition).toString('latin1'));
    assert.equal(requests[0]!.body, '{"in":1}');
    assert.deepEqual(circuit.results, ['success:endpoint-id']);
    assert.deepEqual(writes[0]!.events.map(historyEventType), [
      EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
    ]);
    const completed = eventAttributes(writes[0]!.events[0]!, 'nexusOperationCompletedEventAttributes');
    assert.equal(Buffer.from(completed?.result?.data ?? []).toString('utf8'), '{"ok":true}');
    assert.equal(Buffer.from(completed?.result?.metadata?.language ?? []).toString('utf8'), 'fr');
    assert.deepEqual(Buffer.from(completed?.result?.metadata?.disposition ?? []), Buffer.from(disposition, 'latin1'));
    assert.equal(Buffer.from(completed?.result?.metadata?.encoding ?? []).toString('utf8'), 'unknown/nexus-content');
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});

test('an endpoint-routed request with an over-long request ID gets a 400 response, not an exception', async () => {
  const { store } = fakeStore(startedHistory());
  const endpointData = temporal.api.nexus.v1.Endpoint.encode({
    id: 'endpoint-1', spec: { name: 'endpoint', target: { worker: { namespace: namespace.name, taskQueue: 'handlers' } } },
  }).finish();
  (store as Partial<NexusStore>).getNexusEndpoint = async () =>
    ({ endpointData }) as unknown as Awaited<ReturnType<NexusStore['getNexusEndpoint']>>;
  const { service } = nexusService(store);
  const response = await service.handleNexusHttpRequest('endpoint-1', 'svc', 'op', false,
    new URL('http://frontend/nexus/endpoints/endpoint-1/services/svc/op'),
    { 'nexus-request-id': 'r'.repeat(5_000) }, Buffer.from('{}'));
  assert.equal(response.statusCode, 400);
  assert.match(Buffer.from(response.body).toString('utf8'), /RequestId|requestId/);
});

/**
 * A start response's `failure` (and the deprecated `operationError`) is the operation's own outcome: it failed or was
 * canceled. As in Temporal, that outcome is recorded rather than retried; handler errors arrive through
 * RespondNexusTaskFailed instead (see the retryable handler failure test above).
 */
test('a start response that reports an unsuccessful operation records it as failed or canceled without retrying', async () => {
  for (const [startOperation, expected] of [
    [{ failure: { message: 'declined', applicationFailureInfo: { type: 'Declined' } } },
      EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED],
    [{ failure: { message: 'stopped', canceledFailureInfo: {} } }, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED],
    [{ operationError: { operationState: 'failed', failure: { message: 'declined' } } },
      EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED],
    [{ operationError: { operationState: 'canceled', failure: { message: 'stopped' } } },
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED],
  ] as const) {
    const task = leasedTask();
    const { store, history, writes } = fakeStore(startedHistory(), { tasks: [task] });
    const { service, circuit } = nexusService(store);
    await service.nexusTaskPollResponse(task, { pollerGroupId: 'group' });
    await service.respondNexusTaskCompleted({
      taskToken: Buffer.from(task.taskToken, 'base64url'),
      response: { startOperation },
    });
    const label = JSON.stringify(startOperation);
    assert.equal(writes.length, 1, label);
    assert.deepEqual(writes[0]!.events.map(historyEventType), [expected, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED],
      label);
    assert.ok(!writes[0]!.newTasks.some(newTask => newTask.kind === 'nexus'), `${label}: no retry is scheduled`);
    assert.equal(nexusOperationClosed(history, 2), true, label);
    assert.deepEqual(circuit.results, ['success:endpoint-id'], `${label}: the endpoint answered, so it counts as up`);
  }
});

test('a timed-out Nexus operation records a timeout failure of the timeout that fired', async () => {
  const TimeoutType = temporal.api.enums.v1.TimeoutType;
  for (const [timeoutType, field, expected] of [
    ['nexus-schedule-to-close', 'scheduleToCloseTimeout', TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE],
    ['nexus-schedule-to-start', 'scheduleToStartTimeout', TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START],
    ['nexus-start-to-close', 'startToCloseTimeout', TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE],
  ] as const) {
    const history = [startedHistory()[0]!, historyEvent(2, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
      'nexusOperationScheduledEventAttributes', {
        endpoint: 'endpoint', endpointId: 'endpoint-id', service: 'svc', operation: 'op', requestId: 'request-1',
        [field]: { seconds: 1 },
      }, scheduledAt)];
    if (timeoutType === 'nexus-start-to-close') {
      history.push(historyEvent(3, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED, 'nexusOperationStartedEventAttributes', {
        scheduledEventId: 2, operationToken: 'token', requestId: 'request-1',
      }, scheduledAt));
    }
    const task = leasedTask({ kind: 'timeout', taskQueue: '', timeoutType });
    const { store, writes } = fakeStore(history, { tasks: [task] });
    const { service } = nexusService(store);
    await service.processNexusTimeout(task, (await store.getWorkflow(key))!, history);
    const failure = eventAttributes(writes[0]!.events[0]!, 'nexusOperationTimedOutEventAttributes')?.failure;
    assert.equal(failure?.cause?.message, 'operation timed out', timeoutType);
    assert.equal(failure?.cause?.timeoutFailureInfo?.timeoutType, expected, timeoutType);
  }
});

test('an external start request cannot carry reserved or multi-line headers from the workflow', async () => {
  const requests: { headers: Record<string, string | string[] | undefined>; body: Buffer }[] = [];
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk as Buffer));
    request.on('end', () => {
      requests.push({ headers: request.headers, body: Buffer.concat(chunks) });
      response.writeHead(200, { 'content-type': 'application/json' }).end('{}');
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  try {
    const { port } = server.address() as AddressInfo;
    const start = async (attributes: Record<string, unknown>, cancelToken?: string) => {
      const history = [startedHistory()[0]!, historyEvent(2, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        'nexusOperationScheduledEventAttributes', {
          endpoint: 'endpoint', endpointId: 'endpoint-id', service: 'svc', operation: 'op', requestId: 'request-1', ...attributes,
        }, Date.now()), ...(cancelToken === undefined ? [] : [
        historyEvent(3, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED, 'nexusOperationStartedEventAttributes', {
          scheduledEventId: 2, operationToken: cancelToken, requestId: 'request-1',
        }),
        historyEvent(4, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED, 'nexusOperationCancelRequestedEventAttributes', {
          scheduledEventId: 2,
        }),
      ])];
      const task = leasedTask({ kind: cancelToken === undefined ? 'nexus-external' : 'nexus-external-cancel', taskQueue: '' });
      const { store, writes } = fakeStore(history, { tasks: [task] });
      (store as Partial<NexusStore>).getNexusEndpoint = async id => ({
        id, name: 'endpoint', version: 1, createdAt: 0, updatedAt: null,
        endpointData: temporal.api.nexus.v1.Endpoint.encode({
          id, spec: { name: 'endpoint', target: { external: { url: `http://127.0.0.1:${port}/` } } },
        }).finish(),
      });
      const { service } = nexusService(store, { nexusExternalAllowedAddresses: ['127.0.0.1:*'] });
      await service.processExternalNexusTask(task);
      return writes;
    };
    for (const metadata of [{ Length: '1' }, { Encoding: 'gzip' }, { language: 'de\r\nInjected: value' }, { language: 'de\u0001' }]) {
      const input = {
        metadata: { encoding: Buffer.from('unknown/nexus-content'), type: Buffer.from('text/plain'),
          ...Object.fromEntries(Object.entries(metadata).map(([name, value]) => [name, Buffer.from(value)])) },
        data: Buffer.from('body'),
      };
      await start({ input });
      const { headers, body } = requests.pop()!;
      const label = JSON.stringify(metadata);
      assert.equal(headers['content-type'], 'application/x-temporal-payload', label);
      assert.equal(headers['content-encoding'], undefined, label);
      assert.equal(headers['content-language'], undefined, label);
      assert.equal(headers.injected, undefined, label);
      assert.equal(Buffer.from(temporal.api.common.v1.Payload.decode(body).data).toString(), 'body', label);
    }
    // A header the HTTP client refuses can never be sent, so the operation fails instead of being retried.
    const writes = await start({ nexusHeader: { trace: 'a\u0001b' } });
    assert.equal(requests.length, 0);
    const failure = eventAttributes(writes[0]!.events[0]!, 'nexusOperationFailedEventAttributes')?.failure;
    assert.equal(failure?.cause?.nexusHandlerFailureInfo?.type, 'BAD_REQUEST');
    const cancelWrites = await start({}, 'a\u0001b');
    assert.equal(requests.length, 0);
    assert.equal(historyEventType(cancelWrites[0]!.events[0]!), EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED);
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});
