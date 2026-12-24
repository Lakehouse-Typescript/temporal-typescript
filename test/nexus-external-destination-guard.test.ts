import assert from 'node:assert/strict';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import { after, before, test } from 'node:test';
import { gunzipSync, gzipSync } from 'node:zlib';
import { temporal } from '../src/temporal-proto.js';
import {
  nexusExternalAllowedAddressesFromEnvironment,
  nexusExternalAllowedAddressesVariable,
  nexusExternalExactHosts,
} from '../src/history/nexus/nexus-http.js';
import { startInProcessService, type InProcessService, type RpcResponse } from './support/in-process-service.js';

const { CommandType, EventType } = temporal.api.enums.v1;
const namespace = 'nexus-guard';

let receiver: Server;
let receiverPort = 0;
const received: string[] = [];

before(async () => {
  receiver = createServer((request: IncomingMessage, response) => {
    received.push(request.url ?? '');
    request.resume();
    request.on('end', () => {
      const path = new URL(request.url ?? '/', 'http://receiver').pathname;
      if (path.endsWith('/cancel')) response.writeHead(202).end();
      else if (path.startsWith('/compressed/')) {
        assert.equal(request.headers['accept-encoding'], 'gzip');
        response.writeHead(200, {
          'content-type': 'application/json', 'content-encoding': 'gzip', 'content-language': 'fr', 'x-internal': 'hidden',
        }).end(gzipSync('{"ok":true}'));
      } else if (path.startsWith('/async/')) {
        response.writeHead(201, { 'content-type': 'application/json' }).end('{"token":"op-token","state":"running"}');
      } else response.writeHead(200, { 'content-type': 'application/json' }).end('{"ok":true}');
    });
  });
  await new Promise<void>(resolve => receiver.listen(0, '127.0.0.1', resolve));
  receiverPort = (receiver.address() as { port: number }).port;
});

after(() => new Promise<void>(resolve => receiver.close(() => resolve())));

/** Starts a service with the given Nexus external allow-list; the service reads it when it is constructed. */
async function startWithAllowList(addresses: string | undefined): Promise<InProcessService> {
  const previous = process.env[nexusExternalAllowedAddressesVariable];
  if (addresses === undefined) delete process.env[nexusExternalAllowedAddressesVariable];
  else process.env[nexusExternalAllowedAddressesVariable] = addresses;
  try {
    const harness = await startInProcessService();
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    return harness;
  } finally {
    if (previous === undefined) delete process.env[nexusExternalAllowedAddressesVariable];
    else process.env[nexusExternalAllowedAddressesVariable] = previous;
  }
}

function endpointRecord(name: string, url: string, version = 1) {
  const id = `${name}-id`;
  return {
    id, name, version, createdAt: Date.now(), updatedAt: version > 1 ? Date.now() : null,
    endpointData: temporal.api.nexus.v1.Endpoint.encode({ id, spec: { name, target: { external: { url } } } }).finish(),
  };
}

function createEndpoint(harness: InProcessService, name: string, url: string): string {
  const record = endpointRecord(name, url);
  assert.equal(harness.store.createNexusEndpoint(record), true);
  return record.id;
}

async function respondWithCommand(harness: InProcessService, workflowId: string, command: Record<string, unknown>): Promise<void> {
  const task = await harness.rpc('pollWorkflowTaskQueue', { namespace, taskQueue: { name: workflowId }, identity: 'worker' });
  assert.ok(task.taskToken?.length, `a workflow task is available for ${workflowId}`);
  await harness.rpc('respondWorkflowTaskCompleted', { namespace, taskToken: task.taskToken, identity: 'worker', commands: [command] });
}

async function history(harness: InProcessService, workflowId: string, runId: string): Promise<RpcResponse[]> {
  const response = await harness.rpc('getWorkflowExecutionHistory', { namespace, execution: { workflowId, runId } });
  return (response.history?.events ?? []) as RpcResponse[];
}

/** Starts a workflow that schedules one operation on `endpoint`, runs one background pass, and returns the run. */
async function scheduleOperation(harness: InProcessService, workflowId: string, endpoint: string): Promise<string> {
  const started = await harness.rpc('startWorkflowExecution', {
    namespace, workflowId, workflowType: { name: 'caller' }, taskQueue: { name: workflowId },
    requestId: workflowId, identity: 'test',
  });
  await respondWithCommand(harness, workflowId, {
    commandType: CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
    scheduleNexusOperationCommandAttributes: {
      endpoint, service: 'svc', operation: 'op',
      input: { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from('{"in":1}') },
    },
  });
  await harness.service.processDueTimers();
  return String(started.runId);
}

function eventOfType(events: RpcResponse[], eventType: number): RpcResponse | undefined {
  return events.find(event => Number(event.eventType) === eventType);
}

function assertOperationRefused(events: RpcResponse[], label: string): void {
  const failed = eventOfType(events, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED);
  assert.ok(failed, `${label}: the operation fails instead of being retried`);
  const cause = failed.nexusOperationFailedEventAttributes?.failure?.cause;
  assert.match(String(cause?.message ?? ''), /non-public address/, label);
  assert.equal(cause?.nexusHandlerFailureInfo?.type, 'BAD_REQUEST', label);
}

function proxiedStart(harness: InProcessService, endpointId: string) {
  return harness.service.handleNexusHttpRequest(endpointId, 'svc', 'op', false,
    new URL(`http://frontend/nexus/endpoints/${endpointId}/services/svc/op`),
    { 'content-type': 'application/json', 'nexus-request-id': `proxied-${endpointId}` }, Buffer.from('{}'));
}

test('a Nexus external endpoint on loopback or a private address is refused by default', async () => {
  received.length = 0;
  const harness = await startWithAllowList(undefined);
  try {
    const loopback = createEndpoint(harness, 'loopback', `http://127.0.0.1:${receiverPort}/nexus`);
    createEndpoint(harness, 'loopback-name', `http://localhost:${receiverPort}/nexus`);
    createEndpoint(harness, 'private', `http://10.255.255.1:${receiverPort}/nexus`);
    for (const [workflowId, endpoint] of [
      ['to-loopback', 'loopback'], ['to-loopback-name', 'loopback-name'], ['to-private', 'private'],
    ] as const) {
      const runId = await scheduleOperation(harness, workflowId, endpoint);
      assertOperationRefused(await history(harness, workflowId, runId), workflowId);
    }

    const proxied = await proxiedStart(harness, loopback);
    assert.equal(proxied.statusCode, 400, 'a proxied inbound request to the endpoint is refused too');
    assert.match(Buffer.from(proxied.body).toString('utf8'), /non-public address/);
    assert.deepEqual(received, [], 'no request reached the loopback listener');
  } finally {
    await harness.close();
  }
});

test('an exact-host rule lets start, cancel and proxied requests reach loopback; other non-public hosts stay refused', async () => {
  received.length = 0;
  const harness = await startWithAllowList('127.0.0.1:*');
  try {
    const sync = createEndpoint(harness, 'sync', `http://127.0.0.1:${receiverPort}/nexus`);
    createEndpoint(harness, 'async', `http://127.0.0.1:${receiverPort}/async`);
    createEndpoint(harness, 'by-name', `http://localhost:${receiverPort}/nexus`);

    const syncRun = await scheduleOperation(harness, 'sync-op', 'sync');
    assert.ok(eventOfType(await history(harness, 'sync-op', syncRun), EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED));

    const asyncRun = await scheduleOperation(harness, 'async-op', 'async');
    const asyncEvents = await history(harness, 'async-op', asyncRun);
    const scheduled = eventOfType(asyncEvents, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)!;
    assert.ok(eventOfType(asyncEvents, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED));
    await respondWithCommand(harness, 'async-op', {
      commandType: CommandType.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
      requestCancelNexusOperationCommandAttributes: { scheduledEventId: scheduled.eventId },
    });
    await harness.service.processDueTimers();
    assert.equal(eventOfType(await history(harness, 'async-op', asyncRun),
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED), undefined);

    const proxied = await proxiedStart(harness, sync);
    assert.equal(proxied.statusCode, 200);
    assert.equal(Buffer.from(proxied.body).toString('utf8'), '{"ok":true}');

    // The rule names 127.0.0.1, not localhost, so a hostname that resolves to loopback is still refused.
    const byNameRun = await scheduleOperation(harness, 'by-name-op', 'by-name');
    assertOperationRefused(await history(harness, 'by-name-op', byNameRun), 'by-name-op');

    assert.deepEqual(received.map(url => new URL(url, 'http://receiver').pathname), [
      '/nexus/svc/op', '/async/svc/op', '/async/svc/op/cancel', '/nexus/svc/op',
    ]);
  } finally {
    await harness.close();
  }
});

test('a cancel request is checked again: an endpoint moved to a non-public host after start has its cancel refused', async () => {
  received.length = 0;
  const harness = await startWithAllowList('127.0.0.1:*');
  try {
    createEndpoint(harness, 'moving', `http://127.0.0.1:${receiverPort}/async`);
    const runId = await scheduleOperation(harness, 'moving-op', 'moving');
    const events = await history(harness, 'moving-op', runId);
    assert.ok(eventOfType(events, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED));
    assert.equal(harness.store.updateNexusEndpoint(endpointRecord('moving', `http://localhost:${receiverPort}/async`, 2), 1), true);

    await respondWithCommand(harness, 'moving-op', {
      commandType: CommandType.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
      requestCancelNexusOperationCommandAttributes: {
        scheduledEventId: eventOfType(events, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)!.eventId,
      },
    });
    await harness.service.processDueTimers();
    const cancelFailed = eventOfType(await history(harness, 'moving-op', runId),
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED);
    assert.ok(cancelFailed, 'the refused cancel request fails instead of being retried');
    assert.match(JSON.stringify(cancelFailed.nexusOperationCancelRequestFailedEventAttributes?.failure), /non-public address/);
    assert.deepEqual(received.map(url => new URL(url, 'http://receiver').pathname), ['/async/svc/op']);
  } finally {
    await harness.close();
  }
});

test('the Nexus external allow-list takes exact hosts only, and its rules match ports as callback rules do', async () => {
  const parse = (value: string) => nexusExternalAllowedAddressesFromEnvironment({ [nexusExternalAllowedAddressesVariable]: value });
  assert.deepEqual(parse(' 127.0.0.1:* , https://Nexus.Internal:8443/path,[fd00::1]:443,10.0.0.5 '),
    ['127.0.0.1:*', 'nexus.internal:8443', '[fd00::1]:443', '10.0.0.5']);
  assert.deepEqual(nexusExternalAllowedAddressesFromEnvironment({}), []);
  for (const wildcard of ['*', '*.internal:443', '10.0.*.*:80', 'https://*:8443']) {
    assert.throws(() => parse(wildcard), /wildcard rules never permit non-public addresses/, wildcard);
  }
  await assert.rejects(async () => {
    const harness = await startWithAllowList('*');
    await harness.close();
  }, /wildcard rules never permit non-public addresses/, 'a wildcard entry stops the service from starting');

  const hosts = (patterns: string[], url: string) => [...nexusExternalExactHosts(patterns, new URL(url))];
  assert.deepEqual(hosts(['10.0.0.5:8443'], 'https://10.0.0.5:8443/nexus'), ['10.0.0.5']);
  assert.deepEqual(hosts(['10.0.0.5:8443'], 'https://10.0.0.5:9443/nexus'), [], 'another port is not named');
  assert.deepEqual(hosts(['10.0.0.5'], 'https://10.0.0.5/nexus'), ['10.0.0.5'], 'no port means the default port');
  assert.deepEqual(hosts(['10.0.0.5'], 'https://10.0.0.5:8443/nexus'), []);
  assert.deepEqual(hosts(['10.0.0.5:*'], 'http://10.0.0.5/nexus'), ['10.0.0.5']);
  assert.deepEqual(hosts(['nexus.internal:443'], 'https://NEXUS.internal/x'), ['nexus.internal']);
  assert.deepEqual(hosts(['[fd00::1]:443'], 'https://[fd00::1]/x'), ['fd00:0:0:0:0:0:0:1']);
  assert.deepEqual(hosts(['10.0.0.5:*'], 'http://10.0.0.6/nexus'), []);
});

test('a proxied response keeps the content headers its body needs', async () => {
  const harness = await startWithAllowList(`127.0.0.1:${receiverPort}`);
  try {
    const endpointId = createEndpoint(harness, 'compressed', `http://127.0.0.1:${receiverPort}/compressed`);
    const response = await harness.service.handleNexusHttpRequest(endpointId, 'svc', 'op', false,
      new URL(`http://frontend/nexus/endpoints/${endpointId}/services/svc/op`),
      { 'content-type': 'application/json', 'accept-encoding': 'gzip' }, Buffer.from('{}'));
    assert.equal(response.statusCode, 200);
    assert.deepEqual(response.headers, {
      'content-type': 'application/json', 'content-encoding': 'gzip', 'content-language': 'fr',
    });
    assert.equal(gunzipSync(response.body).toString(), '{"ok":true}');
  } finally {
    await harness.close();
  }
});
