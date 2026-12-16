import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { temporal } from '../src/temporal-proto.js';
import type { LeasedTask, NamespaceRecord, WorkflowKey, WorkflowRecord } from '../src/domain.js';
import { eventAttributes, EventType, historyEvent } from '../src/history/events.js';
import {
  NexusService,
  type NexusServiceDependencies,
  type NexusStore,
} from '../src/history/nexus/nexus-service.js';
import {
  internalNexusHttpCallbackHeadersField,
  internalNexusHttpCallbackUrlField,
} from '../src/history/nexus/nexus-history.js';
import { nexusHttpStoredValue } from '../src/history/nexus/nexus-http.js';

// NexusOperationScheduledEventAttributes.nexus_header is a map<string, string>. These tests check that the server
// writes it as one (with the HTTP caller's callback kept under internal fields) and forwards its values to handlers.

const namespace = { id: 'namespace-id', name: 'default' } as NamespaceRecord;
const key: WorkflowKey = { namespaceId: namespace.id, workflowId: 'caller', runId: 'run' };
const taskToken = Buffer.from('nexus-task-1').toString('base64url');
const callbackUrl = 'https://caller.example/callback';

function workflowStartedEvent(): Uint8Array {
  return historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
    workflowType: { name: 'caller' },
  });
}

function leasedTask(overrides: Partial<LeasedTask> = {}): LeasedTask {
  return {
    ...key, id: 'task-id', kind: 'nexus', taskQueue: 'handlers', scheduledEventId: 2, taskToken,
    leaseOwner: 'worker', leaseUntil: Date.now() + 60_000, attempt: 1, ...overrides,
  } as LeasedTask;
}

/** A single-run History store holding `history`; outcome writes succeed only while the task is leased. */
function fakeStore(history: Uint8Array[], tasks: LeasedTask[] = []) {
  let record = { ...key, workflowType: 'caller', taskQueue: 'tq', status: 'running', nextEventId: history.length + 1 } as
    WorkflowRecord;
  const leased = new Map(tasks.map(task => [task.taskToken, task]));
  const appended: Uint8Array[][] = [];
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
      return leased.get(token);
    },
    async completeTask(token) {
      leased.delete(token);
    },
    async completeTaskAndAppendHistory(token, _key, events) {
      if (!leased.delete(token)) return false;
      history.push(...events);
      appended.push(events);
      record = { ...record, nextEventId: record.nextEventId + events.length };
      return true;
    },
  };
  return { store: store as NexusStore, appended };
}

function nexusService(store: NexusStore, overrides: Partial<NexusServiceDependencies> = {}): NexusService {
  return new NexusService({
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
    nexusCircuitBreaker: {
      acquire: (_namespaceId, destination) => ({ allowed: true, permit: { key: destination, generation: 1, probe: false } }),
      recordSuccess() {},
      recordRetryableFailure() {},
    },
    nexusRetryPolicyProvider: { get: () => ({ initialIntervalMs: 1_000, maximumIntervalMs: 10_000 }) },
    nexusCallbackAllowedOrigins: new Set(),
    async getNamespaceAsync(name) {
      if (name !== namespace.name) throw new Error(`unknown namespace ${String(name)}`);
      return namespace;
    },
    async assertRequestNamespaceId() {},
    async assertRequestTaskNamespace() {},
    nextWorkflowTask: () => [],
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
}

test('an inbound endpoint request stores its forwarded headers and callback in the Nexus header map', async () => {
  const started: Uint8Array[][] = [];
  const endpointData = temporal.api.nexus.v1.Endpoint.encode({
    id: 'endpoint-1', spec: { name: 'endpoint', target: { worker: { namespace: namespace.name, taskQueue: 'handlers' } } },
  }).finish();
  const store: Partial<NexusStore> = {
    async getNexusEndpoint(id) {
      return { id, name: 'endpoint', version: 1, createdAt: 0, updatedAt: null, endpointData };
    },
    async startWorkflow(input) {
      started.push(input.events);
      return true;
    },
    // The run is gone by the time the request polls for its outcome, so the request ends at once.
    async getWorkflow() {
      return undefined;
    },
    async getWorkflowHistoryChangeVersion() {
      return 0;
    },
  };
  const service = nexusService(store as NexusStore, { nexusCallbackAllowedOrigins: new Set(['https://caller.example']) });
  const response = await service.handleNexusHttpRequest('endpoint-1', 'svc', 'op', false,
    new URL(`http://frontend/nexus/endpoints/endpoint-1/services/svc/op?callback=${encodeURIComponent(callbackUrl)}`),
    { 'x-trace': 't-1', authorization: 'Bearer secret', 'nexus-callback-token': 'cb-token' },
    Buffer.from('{}'));
  assert.equal(response.statusCode, 404);

  assert.equal(started.length, 1);
  const scheduledEvent = started[0]![1]!;
  const scheduled = eventAttributes(scheduledEvent, 'nexusOperationScheduledEventAttributes');
  assert.ok(scheduled);
  assert.deepEqual({ ...scheduled.nexusHeader }, {
    'x-trace': 't-1',
    [internalNexusHttpCallbackUrlField]: callbackUrl,
    [internalNexusHttpCallbackHeadersField]: JSON.stringify({ token: 'cb-token' }),
  });
  assert.equal(nexusHttpStoredValue(scheduled, internalNexusHttpCallbackUrlField), callbackUrl,
    'the callback task reads the URL back');

  // The worker that polls the operation's task gets the forwarded headers, without the server's internal fields.
  const { store: runStore } = fakeStore([workflowStartedEvent(), scheduledEvent], [leasedTask()]);
  const poll = await nexusService(runStore).nexusTaskPollResponse(leasedTask(), {});
  const pollRequest = poll.request as { header?: Record<string, string> } | undefined;
  assert.deepEqual(pollRequest?.header, { 'x-trace': 't-1' });
});

test('an external endpoint request carries the Nexus header values the workflow set', async () => {
  const received: Record<string, string | string[] | undefined>[] = [];
  const server = createServer((request, response) => {
    request.resume();
    request.on('end', () => {
      received.push(request.headers);
      response.writeHead(200, { 'content-type': 'application/json' }).end('{}');
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  try {
    const port = (server.address() as AddressInfo).port;
    const history = [
      workflowStartedEvent(),
      historyEvent(2, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, 'nexusOperationScheduledEventAttributes', {
        endpoint: 'endpoint', endpointId: 'endpoint-id', service: 'svc', operation: 'op', requestId: 'request-1',
        nexusHeader: { 'x-custom': 'abc' },
      }),
    ];
    const task = leasedTask({ kind: 'nexus-external', taskQueue: '' });
    const { store, appended } = fakeStore(history, [task]);
    (store as Partial<NexusStore>).getNexusEndpoint = async id => ({
      id, name: 'endpoint', version: 1, createdAt: 0, updatedAt: null,
      endpointData: temporal.api.nexus.v1.Endpoint.encode({
        id, spec: { name: 'endpoint', target: { external: { url: `http://127.0.0.1:${port}/prefix` } } },
      }).finish(),
    });
    // The test endpoint listens on loopback, which external endpoints may reach only when named exactly.
    await nexusService(store, { nexusExternalAllowedAddresses: ['127.0.0.1:*'] }).processExternalNexusTask(task);

    assert.equal(received.length, 1);
    assert.equal(received[0]!['x-custom'], 'abc');
    assert.equal(appended.length, 1, 'the 200 response completes the operation');
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});
