/**
 * Authorization of Nexus HTTP ingress: an external-target endpoint belongs to no namespace and needs the system
 * `worker` role, and an authorization provider sees the request's headers as it does for gRPC and REST calls.
 */
import assert from 'node:assert/strict';
import { createServer, request as httpRequest } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import type { ServerConfig } from '../src/server/config.js';
import { createNexusIngress, type NexusIngressDependencies } from '../src/server/nexus-ingress.js';
import {
  defaultAuthorize,
  type AuthorizationClaims,
  type AuthorizationProvider,
} from '../src/transport/authorization.js';
import { ConcurrencyLimiter } from '../src/transport/concurrency-limiter.js';
import { InboundBodyBudget } from '../src/transport/inbound-body-budget.js';

const claimsByKey: Record<string, AuthorizationClaims> = {
  'system-worker': { namespaceRoles: {}, systemRole: 'worker' },
  'system-read': { namespaceRoles: {}, systemRole: 'read' },
  'orders-admin': { namespaceRoles: { orders: 'admin' } },
};

/** Serves one external-target endpoint (`external`) and one endpoint of the namespace `orders` (`worker`). */
async function withIngress(
  run: (call: (endpointId: string, headers: Record<string, string>) => Promise<number>, metadataSeen: string[][]) => Promise<void>,
): Promise<void> {
  const metadataSeen: string[][] = [];
  const authorizationProvider: AuthorizationProvider = {
    authenticate({ metadata }) {
      metadataSeen.push(Object.keys(metadata.getMap()));
      return claimsByKey[String(metadata.get('x-api-key')[0])] ?? null;
    },
    authorize: defaultAuthorize,
  };
  const loopback = { trustProxyTls: false, trustedProxyCidrs: [], trustLoopback: true };
  const ingress = createNexusIngress({
    config: { serviceRole: 'all', nexus: { callbackMaxRequestBytes: 1024, callbackMaxConcurrentRequests: 1 } } as unknown as ServerConfig,
    authorizationProvider,
    apiPeerPolicy: loopback,
    callbackPeerPolicy: loopback,
    nexusCallbackLimiter: undefined,
    httpConcurrencyLimiter: new ConcurrencyLimiter(4),
    requestBodyBudget: new InboundBodyBudget(1024 * 1024),
    frontendRateLimiter: { acquireNexusDispatchRequest: () => () => undefined } as unknown as NexusIngressDependencies['frontendRateLimiter'],
    historyClient: undefined,
    workflowService: {
      getNexusEndpointAuthorizationNamespace: (id: string) => Promise.resolve(id === 'worker' ? 'orders' : ''),
      handleNexusHttpRequest: () => Promise.resolve({ statusCode: 200, headers: {}, body: '{}' }),
    } as unknown as NexusIngressDependencies['workflowService'],
  });
  const server = createServer((request, response) => {
    const url = new URL(request.url ?? '/', 'http://localhost');
    const match = /^\/nexus\/endpoints\/([^/]+)\/services\/([^/]+)\/([^/]+)(\/cancel)?$/.exec(url.pathname);
    void ingress.handleNexusRequest(request, response, url, match, null);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  const call = (endpointId: string, headers: Record<string, string>): Promise<number> => new Promise((resolve, reject) => {
    const request = httpRequest({
      host: '127.0.0.1', port, method: 'POST', path: `/nexus/endpoints/${endpointId}/services/s/o`, agent: false, headers,
    }, response => {
      response.resume();
      response.on('end', () => resolve(response.statusCode ?? 0));
    });
    request.on('error', reject);
    request.end('{}');
  });
  try {
    await run(call, metadataSeen);
  } finally {
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
}

test('an external-target endpoint accepts the system worker role and no namespace role', async () => {
  await withIngress(async call => {
    assert.equal(await call('external', { 'x-api-key': 'system-worker' }), 200);
    assert.equal(await call('external', { 'x-api-key': 'system-read' }), 403);
    assert.equal(await call('external', { 'x-api-key': 'orders-admin' }), 403);
    assert.equal(await call('external', { 'x-api-key': 'unknown' }), 401);
    assert.equal(await call('external', {}), 401);
    assert.equal(await call('worker', { 'x-api-key': 'orders-admin' }), 200);
    assert.equal(await call('worker', { 'x-api-key': 'system-worker' }), 403);
  });
});

test('the provider sees request headers, without internal ones, and odd header values do not fail the call', async () => {
  await withIngress(async (call, metadataSeen) => {
    assert.equal(await call('external', {
      'x-api-key': 'system-worker',
      authorization: 'Bearer token',
      'keep-alive': 'timeout=5',
      'temporal-principal-type': 'temporal',
      'temporal-forwarded-principal-type-bin': 'cm9vdA==',
      'nexus-operation-token-bin': 'not base64!',
      'x-city': 'S\u00e3o Paulo',
      'client-name': 'caf\u00e9',
    }), 200);
    assert.deepEqual(metadataSeen[0]!.filter(name => name !== 'nexus-operation-token-bin').sort(), ['authorization', 'x-api-key']);
  });
});
