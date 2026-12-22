import assert from 'node:assert/strict';
import { createServer, request as httpRequest, type Server as HttpServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { temporalProtoRoot } from '../src/temporal-proto.js';
import {
  assignOwnJsonProperties,
  classifyHttpPeer,
  defaultTrustLoopback,
  TemporalHttpGateway,
  type HttpGatewayOptions,
  type HttpGatewayService,
} from '../src/transport/http-gateway.js';

interface CapturedCall {
  request: Record<string, unknown>;
  metadataKeys: string[];
  peer: string;
  hasEventApi: boolean;
}

const protoRoot = temporalProtoRoot as unknown as { lookupType(name: string): Record<string, unknown> };

function gatewayService(captured: CapturedCall[]): HttpGatewayService {
  const handler = (call: Record<string, any>, callback: (error: unknown, response?: unknown) => void) => {
    captured.push({
      request: call.request as Record<string, unknown>,
      metadataKeys: Object.keys(call.metadata.getMap()),
      peer: call.getPeer() as string,
      hasEventApi: typeof call.on === 'function' && typeof call.removeListener === 'function',
    });
    callback(null, {});
  };
  return {
    reflection: {
      fullName: 'test.Service',
      methods: {
        Describe: {
          name: 'Describe',
          parsedOptions: [{ '(google.api.http)': { get: '/namespaces/{namespace}' } }],
          resolvedRequestType: protoRoot.lookupType('temporal.api.workflowservice.v1.DescribeNamespaceRequest'),
          resolvedResponseType: protoRoot.lookupType('temporal.api.workflowservice.v1.DescribeNamespaceResponse'),
        },
        Update: {
          name: 'Update',
          parsedOptions: [{ '(google.api.http)': { post: '/namespaces/{namespace}/update', body: '*' } }],
          resolvedRequestType: protoRoot.lookupType('temporal.api.workflowservice.v1.UpdateNamespaceRequest'),
          resolvedResponseType: protoRoot.lookupType('temporal.api.workflowservice.v1.UpdateNamespaceResponse'),
        },
      },
    } as unknown as HttpGatewayService['reflection'],
    serviceDefinition: {
      describe: { path: '/test.Service/Describe' },
      update: { path: '/test.Service/Update' },
    },
    handlers: { describe: handler, update: handler } as unknown as HttpGatewayService['handlers'],
  };
}

async function withGateway(
  options: Partial<HttpGatewayOptions>,
  run: (baseUrl: string, captured: CapturedCall[]) => Promise<void>,
): Promise<void> {
  const captured: CapturedCall[] = [];
  const gateway = new TemporalHttpGateway([gatewayService(captured)], {
    maxRequestBytes: 64 * 1024,
    requestTimeoutMs: 5_000,
    ...options,
  });
  const server: HttpServer = createServer((request, response) => {
    void gateway.handleSafely(request, response);
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  try {
    await run(`http://127.0.0.1:${(server.address() as AddressInfo).port}`, captured);
  } finally {
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
}

test('rejects __proto__, constructor, and prototype keys in a whole-body request', async () => {
  await withGateway({}, async (baseUrl, captured) => {
    for (const key of ['__proto__', 'constructor', 'prototype']) {
      const response = await fetch(`${baseUrl}/namespaces/orders/update`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: `{"${key}":{"namespace":"admin"}}`,
      });
      assert.equal(response.status, 400, key);
      assert.match((await response.json() as { message: string }).message, /reserved property/);
    }
    assert.equal(captured.length, 0);
  });
  const target: Record<string, unknown> = {};
  assignOwnJsonProperties(target, JSON.parse('{"namespace":"orders"}') as Record<string, unknown>);
  assert.equal(Object.getPrototypeOf(target), Object.prototype);
  assert.equal(target.namespace, 'orders');
});

test('path parameters win over query parameters and body fields', async () => {
  await withGateway({}, async (baseUrl, captured) => {
    assert.equal((await fetch(`${baseUrl}/namespaces/orders?namespace=billing`)).status, 200);
    const posted = await fetch(`${baseUrl}/namespaces/orders/update?namespace=billing`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ namespace: 'payroll' }),
    });
    assert.equal(posted.status, 200);
    assert.deepEqual(captured.map(call => call.request.namespace), ['orders', 'orders']);
  });
});

test('slow request bodies leave processing capacity for complete requests', async () => {
  await withGateway({ maxConcurrentRequests: 2 }, async (baseUrl, captured) => {
    const requests = Array.from({ length: 40 }, () => {
      const request = httpRequest(`${baseUrl}/namespaces/orders/update`, {
        method: 'POST', headers: { 'content-type': 'application/json', 'content-length': '20' },
      });
      request.on('error', () => {});
      request.write('{');
      return request;
    });
    try {
      await new Promise(resolve => setTimeout(resolve, 100));
      const response = await fetch(`${baseUrl}/namespaces/orders/update`, {
        method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
      });
      assert.equal(response.status, 200);
      assert.equal(captured.length, 1);
    } finally {
      for (const request of requests) request.destroy();
    }
  });
});

test('drops internal-only metadata headers and exposes a cancellable call with a host:port peer', async () => {
  await withGateway({}, async (baseUrl, captured) => {
    const response = await fetch(`${baseUrl}/namespaces/orders`, {
      headers: {
        'temporal-forwarded-principal-type-bin': Buffer.from('temporal').toString('base64'),
        'temporal-forwarded-principal-name-at-write-time-bin': Buffer.from('system').toString('base64'),
        'temporal-principal-type': 'temporal',
        'x-trace-id': 'abc',
      },
    });
    assert.equal(response.status, 200);
    assert.deepEqual(captured[0]!.metadataKeys.filter(key => key.startsWith('temporal-')), []);
    assert.ok(captured[0]!.metadataKeys.includes('x-trace-id'));
    assert.equal(captured[0]!.hasEventApi, true);
    assert.match(captured[0]!.peer, /^127\.0\.0\.1:\d+$/);
  });
});

test('loopback peers are not trusted when authorization is configured', async () => {
  await withGateway({ authorizationEnabled: true }, async baseUrl => {
    const response = await fetch(`${baseUrl}/namespaces/orders`);
    assert.equal(response.status, 426, 'a same-host proxy would otherwise make plaintext remote traffic look local');
  });
  await withGateway({ authorizationEnabled: true, trustLoopback: true }, async baseUrl => {
    assert.equal((await fetch(`${baseUrl}/namespaces/orders`)).status, 200);
  });
  await withGateway({}, async baseUrl => {
    assert.equal((await fetch(`${baseUrl}/namespaces/orders`)).status, 200, 'unauthenticated loopback development');
  });
});

test('loopback peers are not trusted when a trusted proxy is configured', async () => {
  await withGateway({ trustProxyTls: true, trustedProxyCidrs: ['10.0.0.0/8'] }, async baseUrl => {
    assert.equal((await fetch(`${baseUrl}/namespaces/orders`)).status, 401);
  });
});

test('classifies peers using forwarded headers only from trusted proxies', () => {
  const request = (remoteAddress: string, headers: Record<string, string> = {}, encrypted = false) =>
    ({ socket: { remoteAddress, encrypted }, headers }) as unknown as Parameters<typeof classifyHttpPeer>[0];
  const proxyPolicy = { trustProxyTls: true, trustedProxyCidrs: ['127.0.0.1/32'], trustLoopback: false };
  assert.deepEqual(classifyHttpPeer(request('127.0.0.1', {
    'x-forwarded-for': '203.0.113.9', 'x-forwarded-proto': 'https',
  }), proxyPolicy), { remote: true, encrypted: true, clientAddress: '203.0.113.9' });
  assert.equal(classifyHttpPeer(request('127.0.0.1', { 'x-forwarded-for': '127.0.0.1' }), proxyPolicy).remote, true);
  assert.equal(classifyHttpPeer(request('::1'), { ...proxyPolicy, trustProxyTls: false, trustLoopback: true }).remote, false);
  assert.equal(classifyHttpPeer(request('10.0.0.2', { 'x-forwarded-proto': 'https' }),
    { trustProxyTls: false, trustedProxyCidrs: [], trustLoopback: true }).encrypted, false);
  assert.equal(defaultTrustLoopback(false, false), true);
  assert.equal(defaultTrustLoopback(true, false), false);
  assert.equal(defaultTrustLoopback(false, true), false);
});
