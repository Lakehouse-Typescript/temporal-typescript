import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { temporalProtoRoot } from '../src/temporal-proto.js';
import { TemporalHttpGateway, type HttpGatewayService } from '../src/transport/http-gateway.js';
import { PrometheusRpcMetrics } from '../src/transport/metrics.js';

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
