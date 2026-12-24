/**
 * How the REST gateway reads and writes protobuf JSON and turns an HTTP request into an RPC call: payload numbers,
 * null fields, base64 variants, header forwarding, request targets, and the status of an RPC error.
 */
import assert from 'node:assert/strict';
import { createServer, request as httpRequest } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { status, type Metadata } from '@grpc/grpc-js';
import { temporalProtoRoot } from '../src/temporal-proto.js';
import { RpcError } from '../src/transport/grpc.js';
import { TemporalHttpGateway, type HttpGatewayService } from '../src/transport/http-gateway.js';

interface CapturedCall {
  request: Record<string, unknown>;
  metadata: Metadata;
}
interface HttpReply {
  status: number;
  text: string;
}
type Handler = (call: CapturedCall, callback: (error: unknown, response?: unknown) => void) => void;
type Send = (method: string, target: string, body?: string, headers?: Record<string, string>) => Promise<HttpReply>;

const protoRoot = temporalProtoRoot as unknown as { lookupType(name: string): Record<string, unknown> };
const workflowServiceType = (name: string) => protoRoot.lookupType(`temporal.api.workflowservice.v1.${name}`);

/** Runs a gateway whose POST /start and GET /history echo their request, or do what `handler` does. */
async function withGateway(run: (send: Send, calls: CapturedCall[]) => Promise<void>, handler?: Handler): Promise<void> {
  const calls: CapturedCall[] = [];
  const echo: Handler = (call, callback) => callback(null, call.request);
  const handle: Handler = (call, callback) => {
    calls.push(call);
    (handler ?? echo)(call, callback);
  };
  const gateway = new TemporalHttpGateway([{
    reflection: {
      fullName: 'test.Service',
      methods: {
        Start: {
          name: 'Start', parsedOptions: [{ '(google.api.http)': { post: '/start', body: '*' } }],
          resolvedRequestType: workflowServiceType('StartWorkflowExecutionRequest'),
          resolvedResponseType: workflowServiceType('StartWorkflowExecutionRequest'),
        },
        History: {
          name: 'History', parsedOptions: [{ '(google.api.http)': { get: '/history' } }],
          resolvedRequestType: workflowServiceType('GetWorkflowExecutionHistoryRequest'),
          resolvedResponseType: workflowServiceType('GetWorkflowExecutionHistoryRequest'),
        },
      },
    } as unknown as HttpGatewayService['reflection'],
    serviceDefinition: { start: { path: '/test.Service/Start' }, history: { path: '/test.Service/History' } },
    handlers: { start: handle, history: handle } as unknown as HttpGatewayService['handlers'],
  }], { maxRequestBytes: 1024 * 1024, requestTimeoutMs: 5_000 });
  const server = createServer((request, response) => {
    void gateway.handleSafely(request, response).then(handled => {
      if (!handled) response.writeHead(404).end();
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const { port } = server.address() as AddressInfo;
  // node:http rather than fetch: it sends the target and the headers exactly as given.
  const send: Send = (method, target, body, headers = {}) => new Promise((resolve, reject) => {
    const request = httpRequest({
      host: '127.0.0.1', port, method, path: target, agent: false,
      headers: { ...(body === undefined ? {} : { 'content-type': 'application/json' }), ...headers },
    }, response => {
      const chunks: Buffer[] = [];
      response.on('data', (chunk: Buffer) => chunks.push(chunk));
      response.on('end', () => resolve({ status: response.statusCode ?? 0, text: Buffer.concat(chunks).toString('utf8') }));
    });
    request.on('error', reject);
    request.end(body);
  });
  try {
    await run(send, calls);
  } finally {
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
}

function payloadTexts(call: CapturedCall): string[] {
  const { payloads } = call.request.input as { payloads: Array<{ data: Uint8Array }> };
  return payloads.map(payload => Buffer.from(payload.data).toString('utf8'));
}

test('payload numbers keep the text they were written with, in requests and responses', async () => {
  const values = ['12345678901234567890', '9007199254740993', '{"id":-1234567890123456789,"ok":1}', '1.0', '-0', '1e400',
    '0.12345678901234567890', '[1,2.5]', '"1.0"'];
  await withGateway(async (send, calls) => {
    const reply = await send('POST', '/start', `{"input":[${values.join(',')}],"memo":{"fields":{"n":9007199254740993}}}`);
    assert.equal(reply.status, 200, reply.text);
    assert.deepEqual(payloadTexts(calls[0]!), values);
    assert.ok(reply.text.includes(`"input":[${values.join(',')}]`), reply.text);
    assert.ok(reply.text.includes('"n":9007199254740993'), reply.text);
    const pretty = await send('POST', '/start?pretty', '{"input":[9007199254740993]}');
    assert.match(pretty.text, /^ +9007199254740993$/m);
  });
});

test('numbers outside payloads are read as before', async () => {
  await withGateway(async (send, calls) => {
    const reply = await send('POST', '/start', JSON.stringify({ workflowId: 'w', attempt: 0 })
      .replace(',"attempt":0', ',"workflowIdReusePolicy":1.0,"retryPolicy":{"backoffCoefficient":2.0,"maximumAttempts":3.0},' +
        '"workflowRunTimeout":{"seconds":5.0},"priority":{"priorityKey":1e0}'));
    assert.equal(reply.status, 200, reply.text);
    const { request } = calls[0]!;
    assert.equal(request.workflowIdReusePolicy, 1);
    assert.deepEqual(request.retryPolicy, { backoffCoefficient: 2, maximumAttempts: 3 });
    assert.deepEqual(request.workflowRunTimeout, { seconds: 5, nanos: 0 });
    assert.deepEqual(request.priority, { priorityKey: 1 });
    for (const [body, message] of [
      ['{"workflowId":1.0}', 'workflowId must be a string'],
      ['{"retryPolicy":1.0}', 'retryPolicy must be a JSON object'],
      ['{"retryPolicy":{"maximumAttempts":1.5}}', 'maximumAttempts must be an exactly represented integer'],
    ] as const) {
      const rejected = await send('POST', '/start', body);
      assert.equal(rejected.status, 400, rejected.text);
      assert.equal((JSON.parse(rejected.text) as { message: string }).message, message);
    }
  });
});

test('a body nested too deeply is rejected whether or not it holds inexact numbers', async () => {
  await withGateway(async send => {
    for (const number of ['1', '1.0']) {
      const reply = await send('POST', '/start', `{"input":[${'['.repeat(100_000)}${number}${']'.repeat(100_000)}]}`);
      assert.equal(reply.status, 400);
      assert.match(reply.text, /maximum nesting depth of 256/);
    }
  });
});

test('null leaves a request field unset, except where null is a value', async () => {
  await withGateway(async (send, calls) => {
    const reply = await send('POST', '/start', JSON.stringify({
      workflowId: 'w', cronSchedule: null, memo: null, taskQueue: null, workflowRunTimeout: null, workflowIdReusePolicy: null,
      requestEagerExecution: null, links: null, workflowType: { name: null }, input: [null],
    }));
    assert.equal(reply.status, 200, reply.text);
    const { input, ...fields } = calls[0]!.request;
    assert.deepEqual(fields, { workflowId: 'w', workflowType: {} });
    const [payload] = (input as { payloads: Array<{ metadata: Record<string, Uint8Array> }> }).payloads;
    assert.equal(Buffer.from(payload!.metadata.encoding!).toString(), 'binary/null', 'a null payload is still a null payload');
    const inList = await send('POST', '/start', '{"links":[null]}');
    assert.equal(inList.status, 400, 'null is not a list element');
  });
});

test('bytes fields accept standard and URL-safe base64, padded or not', async () => {
  await withGateway(async (send, calls) => {
    const token = Buffer.from([0xff, 0xef, 0xfe, 0x01]);
    for (const text of ['/+/+AQ==', '/+/+AQ', '_-_-AQ==', '_-_-AQ']) {
      const reply = await send('GET', `/history?nextPageToken=${encodeURIComponent(text)}`);
      assert.equal(reply.status, 200, `${text}: ${reply.text}`);
      assert.deepEqual(Buffer.from(calls.at(-1)!.request.nextPageToken as Uint8Array), token, text);
    }
    for (const text of ['_-/+', 'AAAAA', 'AQ=', 'A===', 'AQ==AQ==', 'A Q=']) {
      const reply = await send('GET', `/history?nextPageToken=${encodeURIComponent(text)}`);
      assert.equal(reply.status, 400, text);
      assert.match(reply.text, /nextPageToken must be base64 encoded/);
    }
  });
});

test('headers that belong to the HTTP connection or that gRPC cannot carry stay out of the call metadata', async () => {
  await withGateway(async (send, calls) => {
    const reply = await send('GET', '/history', undefined, {
      connection: 'close, x-hop',
      'x-hop': 'only for this connection',
      'keep-alive': 'timeout=5',
      'proxy-connection': 'keep-alive',
      'http2-settings': 'AAMAAABkAARAAAAAAAIAAAAA',
      te: 'gzip',
      'x-city': 'S\u00e3o Paulo',
      'x-api-key': 'key',
      'client-name': 'temporal-test',
    });
    assert.equal(reply.status, 200, reply.text);
    const names = Object.keys(calls[0]!.metadata.getMap());
    assert.deepEqual(names.filter(name => ['x-api-key', 'client-name'].includes(name)).sort(), ['client-name', 'x-api-key']);
    for (const name of ['connection', 'x-hop', 'keep-alive', 'proxy-connection', 'http2-settings', 'te', 'x-city']) {
      assert.ok(!names.includes(name), name);
    }
    const upgrade = await send('GET', '/history', undefined, { connection: 'Upgrade, HTTP2-Settings', upgrade: 'h2c', 'http2-settings': 'AAMA' });
    assert.equal(upgrade.status, 200, upgrade.text);
    assert.equal(calls[1]!.metadata.get('upgrade').length, 0);
  });
});

test('an odd request target is a client error', async () => {
  await withGateway(async (send, calls) => {
    assert.equal((await send('GET', '//')).status, 404);
    assert.equal((await send('GET', '//other-host/history')).status, 404, 'the path is not read as a host name');
    const invalid = await send('GET', 'http://[bad/');
    assert.equal(invalid.status, 400, invalid.text);
    assert.equal(calls.length, 0);
    assert.equal((await send('GET', 'http://proxy.example/history')).status, 200, 'absolute-form targets still work');
  });
});

test('OUT_OF_RANGE is a client error', async () => {
  await withGateway(async send => {
    const reply = await send('GET', '/history');
    assert.equal(reply.status, 400);
    assert.deepEqual(JSON.parse(reply.text), { code: status.OUT_OF_RANGE, status: 'OUT_OF_RANGE', message: 'past the end' });
  }, (_call, callback) => callback(new RpcError(status.OUT_OF_RANGE, 'past the end')));
});
