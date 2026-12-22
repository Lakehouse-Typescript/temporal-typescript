import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { temporalProtoRoot } from '../src/temporal-proto.js';
import { TemporalHttpGateway, type HttpGatewayService } from '../src/transport/http-gateway.js';
import { PrometheusRpcMetrics } from '../src/transport/metrics.js';

test('accepts plain JSON and explicit protobuf payloads in HTTP requests', async () => {
  const root = temporalProtoRoot as unknown as { lookupType(name: string): Record<string, unknown> };
  type CapturedRequest = { input: { payloads: Array<{ metadata: Record<string, Buffer>; data?: Buffer }> } };
  const requests: CapturedRequest[] = [];
  const gateway = new TemporalHttpGateway([{
    reflection: {
      fullName: 'test.Service',
      methods: {
        Start: {
          name: 'Start', parsedOptions: [{ '(google.api.http)': { post: '/start', body: '*' } }],
          resolvedRequestType: root.lookupType('temporal.api.workflowservice.v1.StartWorkflowExecutionRequest'),
          resolvedResponseType: root.lookupType('temporal.api.workflowservice.v1.StartWorkflowExecutionRequest'),
        },
      },
    } as unknown as HttpGatewayService['reflection'],
    serviceDefinition: { start: { path: '/test.Service/Start' } },
    handlers: {
      start: (call: { request: Record<string, unknown> }, callback: (error: unknown, response?: unknown) => void) => {
        requests.push(call.request as unknown as CapturedRequest);
        callback(null, call.request);
      },
    } as unknown as HttpGatewayService['handlers'],
  }], { maxRequestBytes: 64 * 1024, requestTimeoutMs: 1000 });
  const server = createServer((request, response) => { void gateway.handleSafely(request, response); });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  try {
    const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/start`;
    const explicit = { metadata: { encoding: Buffer.from('json/plain').toString('base64') }, data: 'e30=' };
    const post = (body: unknown, contentType = 'application/json') => fetch(url, {
      method: 'POST', headers: { 'content-type': contentType }, body: JSON.stringify(body),
    });
    const response = await post({ input: [{ value: 42 }, 'hello', null, { _protoMessageType: 'example.Message', id: 1 }, explicit] });
    assert.equal(response.status, 200);
    assert.deepEqual((await response.json() as { input: unknown }).input, [
      { value: 42 }, 'hello', null, { _protoMessageType: 'example.Message', id: 1 }, {},
    ]);
    const payloads = requests[0]!.input.payloads;
    assert.deepEqual(payloads.map(payload => payload.metadata.encoding!.toString()), ['json/plain', 'json/plain', 'binary/null', 'json/protobuf', 'json/plain']);
    assert.equal(payloads[0]!.data!.toString(), '{"value":42}');
    assert.equal(payloads[3]!.metadata.messageType!.toString(), 'example.Message');
    assert.equal(payloads[4]!.data!.toString(), '{}');
    assert.equal((await post({ input: { payloads: [explicit] } }, 'application/json+no-payload-shorthand')).status, 200);
    assert.equal(requests[1]!.input.payloads[0]!.data!.toString(), '{}');
    const explicitResponse = await fetch(`${url}?pretty&noPayloadShorthand`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ input: ['hello'] }),
    });
    assert.equal(explicitResponse.status, 200);
    assert.match(explicitResponse.headers.get('content-type')!, /no-payload-shorthand/);
    assert.deepEqual((await explicitResponse.json() as { input: unknown }).input, {
      payloads: [{ metadata: { encoding: Buffer.from('json/plain').toString('base64') }, data: Buffer.from('"hello"').toString('base64') }],
    });
  } finally {
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
});

test('renders protobuf Any responses that use the wire type_url field', async () => {
  const metrics = new PrometheusRpcMetrics();
  const protoRoot = temporalProtoRoot as unknown as {
    google: { protobuf: { Empty: Record<string, unknown> } };
    lookupType(name: string): Record<string, unknown>;
  };
  const gateway = new TemporalHttpGateway([{
    reflection: {
      fullName: 'test.Service',
      methods: {
        Get: {
          name: 'Get',
          parsedOptions: [{ '(google.api.http)': { get: '/test' } }],
          resolvedRequestType: protoRoot.google.protobuf.Empty,
          resolvedResponseType: protoRoot.lookupType('temporal.api.protocol.v1.Message'),
        },
      },
    } as unknown as HttpGatewayService['reflection'],
    serviceDefinition: { get: { path: '/test.Service/Get' } },
    handlers: {
      get: (_call: unknown, callback: (error: unknown, response?: unknown) => void) => {
        callback(null, {
          body: {
            type_url: 'type.googleapis.com/example.UnknownMessage',
            value: new Uint8Array([1, 2]),
          },
        });
      },
    } as unknown as HttpGatewayService['handlers'],
  }], {
    maxRequestBytes: 1024,
    requestTimeoutMs: 1000,
    metrics,
  });
  const server = createServer((request, response) => {
    void gateway.handleSafely(request, response);
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });

  try {
    const address = server.address() as AddressInfo;
    const response = await fetch(`http://127.0.0.1:${address.port}/test`);
    assert.equal(response.status, 200);
    const json = await response.json() as { body: { '@type': string; value: string } };
    assert.equal(json.body['@type'], 'type.googleapis.com/example.UnknownMessage');
    assert.equal(json.body.value, 'AQI=');
    const exposition = metrics.render();
    assert.match(exposition, /temporal_http_api_requests_total\{method="GET",api="\/test\.Service\/Get",code="200"\} 1/);
    assert.match(exposition, /temporal_http_api_request_duration_seconds_count\{method="GET",api="\/test\.Service\/Get"\} 1/);
    assert.match(exposition, /temporal_http_api_active_requests\{method="GET",api="\/test\.Service\/Get"\} 0/);
  } finally {
    await new Promise<void>((resolve, reject) => {
      server.close(error => error ? reject(error) : resolve());
    });
  }
});
