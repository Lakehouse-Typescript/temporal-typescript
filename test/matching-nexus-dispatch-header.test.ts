import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Client, credentials, Metadata, Server, ServerCredentials, type MethodDefinition } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import type { TemporalHistoryClient } from '../src/history/history-client.js';
import { TemporalMatchingClient } from '../src/matching/matching-client.js';
import type { MatchingPartitionOwner } from '../src/matching/matching-partition-ownership.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import {
  nexusHeaderMap,
  normalizeNexusDispatchRequest,
  type NexusDispatchRequest,
} from '../src/matching/matching-rpc-types.js';
import type { AsyncMatchingTaskStore } from '../src/matching/matching-task-store.js';
import {
  matchingTaskQueueParentPartitionIndex,
  matchingTaskQueuePartitionCount,
} from '../src/matching/task-queue-partitions.js';
import { matchingServiceDefinition } from '../src/transport/proto-service.js';

// The History Nexus service sends `header` and `startOperation.callbackHeader` JSON-encoded, but the Matching
// protobuf declares both as map<string, string>. These tests cover the conversion that keeps them intact over gRPC.

const namespaceId = 'namespace-id';
const taskQueue = 'nexus-queue';

/** A dispatch as the History Nexus service builds it: both header maps JSON-encoded. */
function jsonEncodedDispatch(): NexusDispatchRequest {
  return {
    header: JSON.stringify({ 'User-Agent': 'caller/1.0', 'X-Custom': 'yes' }),
    startOperation: {
      service: 'service',
      operation: 'operation',
      requestId: 'request-1',
      callback: 'http://127.0.0.1/callback',
      callbackHeader: JSON.stringify({ Authorization: 'token' }),
    },
  };
}

function method(name: string): MethodDefinition<unknown, unknown> {
  const definition = matchingServiceDefinition[name] as MethodDefinition<unknown, unknown> | undefined;
  assert.ok(definition, `Matching RPC ${name} is registered`);
  return definition;
}

/** Encodes and decodes a message the way a gRPC call between Matching hosts does. */
function overTheWire(name: string, value: unknown): unknown {
  const definition = method(name);
  return definition.requestDeserialize(definition.requestSerialize(value));
}

function record(value: unknown, label: string): Record<string, unknown> {
  assert.ok(value && typeof value === 'object' && !Array.isArray(value), `${label} is an object`);
  return value as Record<string, unknown>;
}

test('Nexus header maps are converted from JSON and validated', () => {
  assert.deepEqual(nexusHeaderMap('{"a":"b","n":1}', 'header'), { a: 'b', n: '1' });
  assert.deepEqual(nexusHeaderMap({ a: 'b', n: 1 }, 'header'), { a: 'b', n: '1' });
  assert.deepEqual(nexusHeaderMap(undefined, 'header'), {});
  assert.deepEqual(nexusHeaderMap(null, 'header'), {});
  assert.throws(() => nexusHeaderMap('not json', 'header'), TypeError);
  assert.throws(() => nexusHeaderMap('["a"]', 'header'), TypeError);
  assert.throws(() => nexusHeaderMap('"a"', 'header'), TypeError);

  const normalized = normalizeNexusDispatchRequest(jsonEncodedDispatch());
  assert.deepEqual(normalized.header, { 'User-Agent': 'caller/1.0', 'X-Custom': 'yes' });
  assert.deepEqual(normalized.startOperation?.callbackHeader, { Authorization: 'token' });
  assert.equal(normalized.startOperation?.operation, 'operation');

  const cancel = normalizeNexusDispatchRequest({ cancelOperation: { service: 's', operation: 'o', operationToken: 't' } });
  assert.deepEqual(cancel.header, {});
  assert.equal(cancel.startOperation, undefined);
  assert.equal(cancel.cancelOperation?.operationToken, 't');
  assert.throws(() => normalizeNexusDispatchRequest({
    startOperation: { callbackHeader: '{' },
  }), TypeError);
});

test('a JSON-encoded header does not survive protobuf encoding, a normalized one does', () => {
  const dispatch = (request: unknown) => ({
    namespaceId,
    taskQueue: { name: taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
    dispatchId: 'dispatch-1',
    request,
    timeoutMs: 5_000,
  });

  const raw = record(record(overTheWire('dispatchNexusTask', dispatch(jsonEncodedDispatch())), 'raw').request, 'raw.request');
  assert.notDeepEqual({ ...record(raw.header, 'raw.header') }, { 'User-Agent': 'caller/1.0', 'X-Custom': 'yes' },
    'protobufjs writes a string given for a map field as a map of its characters');

  const decoded = record(record(overTheWire('dispatchNexusTask',
    dispatch(normalizeNexusDispatchRequest(jsonEncodedDispatch()))), 'decoded').request, 'decoded.request');
  assert.deepEqual({ ...record(decoded.header, 'decoded.header') }, { 'User-Agent': 'caller/1.0', 'X-Custom': 'yes' });
  const startOperation = record(decoded.startOperation, 'decoded.startOperation');
  assert.deepEqual({ ...record(startOperation.callbackHeader, 'callbackHeader') }, { Authorization: 'token' });
});

test('a JSON-encoded Nexus dispatch reaches a poller over gRPC with its headers as maps', async () => {
  const server = new Server();
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (error, boundPort) =>
      error ? reject(error) : resolve(boundPort));
  });
  const address = `127.0.0.1:${port}`;
  const owners: MatchingPartitionOwner[] = Array.from({ length: matchingTaskQueuePartitionCount }, (_, partitionId) => {
    const parentPartitionId = matchingTaskQueueParentPartitionIndex(partitionId);
    return {
      partitionId,
      ...(parentPartitionId === undefined ? {} : { parentPartitionId }),
      hostId: 'host',
      hostName: 'host',
      address,
      leaseUntil: Date.now() + 60_000,
    };
  });
  const store = {
    getTaskQueuePartitionOwners: async () => owners,
    getTaskQueueChangeVersion: async () => 0,
    listCandidates: async () => [],
    waitForTaskQueueChange: (_namespaceId: string, _queue: string, _version: number, timeoutMs: number,
      signal?: AbortSignal) => new Promise<void>(resolve => {
      const timer = setTimeout(resolve, Math.min(timeoutMs, 50));
      signal?.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
    }),
  } as unknown as AsyncMatchingTaskStore;
  const history = {
    prepareMatchingPoll: async () => ({ namespaceName: 'namespace' }),
    evaluateMatchingTaskCandidates: async () => ({ decisions: new Map(), queueConfig: {} }),
  } as unknown as TemporalHistoryClient;
  const service = new TemporalMatchingRpcService(store, history, 5_000);
  server.addService(matchingServiceDefinition, service.handlers());
  const matchingClient = new TemporalMatchingClient(address);
  const rawClient = new Client(address, credentials.createInsecure());

  try {
    const dispatched = matchingClient.dispatchNexusTask(namespaceId, taskQueue, jsonEncodedDispatch(), 10_000, undefined,
      60_000);

    const pollMethod = method('pollNexusTaskQueue');
    const polled = await new Promise<unknown>((resolve, reject) => {
      rawClient.makeUnaryRequest(
        pollMethod.path,
        pollMethod.requestSerialize,
        pollMethod.responseDeserialize,
        {
          namespaceId,
          pollerId: 'poller-1',
          request: {
            namespace: 'namespace',
            identity: 'worker',
            taskQueue: { name: taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
          },
        },
        new Metadata(),
        { deadline: Date.now() + 10_000 },
        (error, value) => error ? reject(error) : resolve(value),
      );
    });

    const response = record(record(polled, 'poll').response, 'poll.response');
    assert.ok(Buffer.from(response.taskToken as Uint8Array).byteLength > 0, 'the dispatch was delivered');
    const request = record(response.request, 'poll.response.request');
    const header = { ...record(request.header, 'header') };
    assert.equal(header['User-Agent'], 'caller/1.0');
    assert.equal(header['X-Custom'], 'yes');
    assert.match(String(header['Request-Timeout']), /^\d+ms$/);
    assert.match(String(header['Operation-Timeout']), /^\d+ms$/);
    const startOperation = record(request.startOperation, 'startOperation');
    assert.equal(startOperation.operation, 'operation');
    assert.deepEqual({ ...record(startOperation.callbackHeader, 'callbackHeader') }, { Authorization: 'token' });

    const pending = (service as unknown as { pendingNexusTaskDispatches: Map<string, unknown> }).pendingNexusTaskDispatches;
    const [dispatchId] = [...pending.keys()];
    assert.ok(dispatchId, 'the dispatch is still waiting for its response');
    await matchingClient.respondNexusTaskDispatch(namespaceId, taskQueue, dispatchId, undefined, '{"message":"done"}');
    assert.equal((await dispatched).failureJson, '{"message":"done"}');
  } finally {
    rawClient.close();
    matchingClient.close();
    server.forceShutdown();
  }
});
