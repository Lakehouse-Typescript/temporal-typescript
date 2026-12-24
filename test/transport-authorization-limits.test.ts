import assert from 'node:assert/strict';
import { createServer, type Server as HttpServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, describe, test } from 'node:test';
import { Metadata, status, type sendUnaryData, type ServerUnaryCall } from '@grpc/grpc-js';
import { exportJWK, generateKeyPair, SignJWT } from 'jose';
import {
  acceptedTokenType,
  authenticateRequest,
  authorizationProviderFromEnvironment,
  authorizeServiceHandlers,
  defaultAuthorize,
  isJwksUnavailableError,
  isLoopbackUrlHostname,
  type AuthorizationClaims,
  type AuthorizationContext,
  type AuthorizationProvider,
} from '../src/transport/authorization.js';
import { FrontendRateLimiter } from '../src/transport/frontend-rate-limiter.js';
import { KeyedTokenBucketLimiter, peerHost } from '../src/transport/keyed-rate-limiter.js';
import { RpcError } from '../src/transport/grpc.js';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';

function context(authorization?: string, peer = '203.0.113.7:51234'): AuthorizationContext {
  const metadata = new Metadata();
  if (authorization) metadata.set('authorization', authorization);
  return {
    metadata,
    target: { apiName: '/x/Describe', serviceName: 'x', methodName: 'describeNamespace', namespace: 'default', request: {} },
    deadline: Date.now() + 5_000,
    peer,
  };
}

test('recognizes loopback JWKS hostnames including bracketed IPv6', () => {
  for (const host of ['localhost', '127.0.0.1', '127.8.9.10', '[::1]', '::1', 'LOCALHOST']) {
    assert.equal(isLoopbackUrlHostname(host), true, host);
  }
  for (const host of ['example.com', '128.0.0.1', '[::2]', '127.0.0.1.example.com']) {
    assert.equal(isLoopbackUrlHostname(host), false, host);
  }
  assert.equal(new URL('http://[::1]:8080/jwks').hostname, '[::1]', 'WHATWG URL keeps the brackets');
});

test('accepts only JWT access-token types', () => {
  for (const typ of [undefined, 'JWT', 'jwt', 'at+jwt', 'application/at+jwt']) assert.equal(acceptedTokenType(typ), true);
  for (const typ of ['dpop+jwt', 'logout+jwt', 'JOSE', '', 7]) assert.equal(acceptedTokenType(typ), false);
});

test('classifies key-server failures as unavailable', () => {
  const generic = Object.assign(new Error('Expected 200 OK from the JSON Web Key Set HTTP response'), {
    name: 'JOSEError', code: 'ERR_JOSE_GENERIC',
  });
  assert.equal(isJwksUnavailableError(generic), true);
  assert.equal(isJwksUnavailableError(Object.assign(new Error('bad'), { name: 'JWKSInvalid', code: 'ERR_JWKS_INVALID' })), true);
  assert.equal(isJwksUnavailableError(Object.assign(new Error('t'), { name: 'JWKSTimeout' })), true);
  assert.equal(isJwksUnavailableError(Object.assign(new Error('sig'), {
    name: 'JWSSignatureVerificationFailed', code: 'ERR_JWS_SIGNATURE_VERIFICATION_FAILED',
  })), false);
});

test('blocks a peer after repeated failed authentications without calling the provider', async () => {
  let calls = 0;
  const provider: AuthorizationProvider = {
    authenticate: () => {
      calls += 1;
      throw new RpcError(status.UNAUTHENTICATED, 'Invalid bearer token');
    },
    authorize: () => true,
  };
  const limiter = new KeyedTokenBucketLimiter({ ratePerSecond: 0.001, burst: 3 });
  for (let attempt = 0; attempt < 3; attempt += 1) {
    await assert.rejects(authenticateRequest(provider, context('Bearer bad'), limiter),
      (error: RpcError) => error.code === status.UNAUTHENTICATED);
  }
  await assert.rejects(authenticateRequest(provider, context('Bearer bad'), limiter),
    (error: RpcError) => error.code === status.RESOURCE_EXHAUSTED);
  assert.equal(calls, 3);
  // Another peer, and another port on a different host, are unaffected; the same host on a new port is not.
  await assert.rejects(authenticateRequest(provider, context('Bearer bad', '198.51.100.1:4000'), limiter),
    (error: RpcError) => error.code === status.UNAUTHENTICATED);
  await assert.rejects(authenticateRequest(provider, context('Bearer bad', '203.0.113.7:6000'), limiter),
    (error: RpcError) => error.code === status.RESOURCE_EXHAUSTED);
  assert.equal(peerHost('[2001:db8::1]:443'), '2001:db8::1');
  assert.equal(peerHost('2001:db8::1:443'), '2001:db8::1');
  assert.equal(peerHost('127.0.0.1:80'), '127.0.0.1');
});

test('successful authentications are not charged and provider crashes are unavailable', async () => {
  const limiter = new KeyedTokenBucketLimiter({ ratePerSecond: 0.001, burst: 1 });
  const ok: AuthorizationProvider = { authenticate: () => ({ namespaceRoles: {} }), authorize: () => true };
  for (let attempt = 0; attempt < 5; attempt += 1) await authenticateRequest(ok, context('Bearer good'), limiter);
  const broken: AuthorizationProvider = {
    authenticate: () => {
      throw new Error('database down');
    },
    authorize: () => true,
  };
  await assert.rejects(authenticateRequest(broken, context('Bearer good'), limiter),
    (error: RpcError) => error.code === status.UNAVAILABLE);
  assert.equal(limiter.isExhausted('203.0.113.7'), false);
});

test('bounds keyed limiter memory with LRU eviction', () => {
  const limiter = new KeyedTokenBucketLimiter({ ratePerSecond: 1, burst: 1, maxKeys: 3 });
  for (const key of ['a', 'b', 'c', 'd', 'e']) limiter.record(key);
  assert.equal(limiter.size, 3);
});

describe('caller-type operator priority', () => {
  const seenCallerTypes: string[] = [];
  const rateLimiter = new FrontendRateLimiter(new WorkflowTaskCompletionPaginationConfigProvider());
  (rateLimiter as unknown as { check: (...args: unknown[]) => Promise<void> }).check = async (
    _method: unknown, _request: unknown, callerType: unknown,
  ) => {
    seenCallerTypes.push(String(callerType));
  };
  const invoke = async (claims: AuthorizationClaims | undefined): Promise<void> => {
    const inner = rateLimiter.wrapHandlers({
      describeNamespace: ((_call: unknown, callback: sendUnaryData<unknown>) => callback(null, {})) as never,
    });
    const provider: AuthorizationProvider = { authenticate: () => claims ?? null, authorize: () => true };
    const handlers = claims === undefined ? inner : authorizeServiceHandlers({}, 'temporal.api.workflowservice.v1.WorkflowService',
      inner, provider, false, { failedAuthenticationLimiter: null });
    const metadata = new Metadata();
    metadata.set('caller-type', 'operator');
    const call = {
      request: { namespace: 'default' },
      metadata,
      cancelled: false,
      getPath: () => '/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace',
      getDeadline: () => Date.now() + 5_000,
      getPeer: () => '127.0.0.1:1234',
    } as unknown as ServerUnaryCall<Record<string, unknown>, unknown>;
    await new Promise<void>((resolve, reject) => {
      (handlers.describeNamespace as unknown as (c: unknown, cb: sendUnaryData<unknown>) => void)(call,
        error => error ? reject(error) : resolve());
    });
  };

  test('is ignored without authentication and for non-admin principals, and honored for admins', async () => {
    await invoke(undefined);
    await invoke({ namespaceRoles: { default: 'admin' } });
    await invoke({ namespaceRoles: {}, systemRole: 'admin' });
    assert.deepEqual(seenCallerTypes, ['', '', 'operator']);
  });

  test('caps namespace buckets', () => {
    const capped = new FrontendRateLimiter(new WorkflowTaskCompletionPaginationConfigProvider(), () => 1, 5);
    const getBucket = (capped as unknown as {
      getNamespaceBucket(key: string, capacity: number, now: number): unknown;
    }).getNamespaceBucket.bind(capped);
    for (let index = 0; index < 50; index += 1) getBucket(`ns-${index}`, 10, performance.now());
    assert.ok(capped.namespaceBucketCount <= 5);
  });
});

test('a request that names its namespace by ID is authorized for the namespace with that ID', async () => {
  const lookups: string[] = [];
  const claims: { current: AuthorizationClaims | null } = { current: null };
  const handlers = authorizeServiceHandlers({}, 'temporal.api.operatorservice.v1.OperatorService', {
    deleteNamespace: ((_call: unknown, callback: sendUnaryData<unknown>) => callback(null, {})) as never,
  }, { authenticate: () => claims.current, authorize: defaultAuthorize }, false, {
    failedAuthenticationLimiter: null,
    namespaceNameById: id => {
      lookups.push(id);
      return Promise.resolve(id === 'orders-id' ? 'orders' : undefined);
    },
  });
  const answer = (caller: AuthorizationClaims | null, request: Record<string, unknown>): Promise<number> => {
    claims.current = caller;
    const call = {
      request, metadata: new Metadata(), cancelled: false,
      getDeadline: () => Date.now() + 5_000, getPeer: () => '127.0.0.1:1234',
    };
    return new Promise(resolve => {
      (handlers.deleteNamespace as unknown as (c: unknown, cb: sendUnaryData<unknown>) => void)(call,
        error => resolve((error as RpcError | null)?.code ?? status.OK));
    });
  };
  const ordersAdmin: AuthorizationClaims = { namespaceRoles: { orders: 'admin' } };
  assert.equal(await answer(ordersAdmin, { namespace: '', namespaceId: 'orders-id' }), status.OK);
  assert.equal(await answer(ordersAdmin, { namespace: '', namespaceId: 'unknown-id' }), status.PERMISSION_DENIED);
  assert.equal(await answer({ namespaceRoles: { orders: 'write' } }, { namespaceId: 'orders-id' }), status.PERMISSION_DENIED);
  assert.equal(await answer({ namespaceRoles: { billing: 'admin' } }, { namespaceId: 'orders-id' }), status.PERMISSION_DENIED);
  assert.equal(await answer({ namespaceRoles: {}, systemRole: 'admin' }, { namespaceId: 'orders-id' }), status.PERMISSION_DENIED);
  lookups.length = 0;
  assert.equal(await answer(null, { namespaceId: 'orders-id' }), status.UNAUTHENTICATED);
  assert.equal(await answer(ordersAdmin, { namespace: 'billing', namespaceId: 'orders-id' }), status.PERMISSION_DENIED);
  assert.deepEqual(lookups, [], 'an ID is looked up only for an authenticated caller and when no name is given');
});

describe('JWT provider against a local JWKS server', () => {
  let jwksServer: HttpServer;
  let jwksStatus = 200;
  let jwksBody = '';
  let privateKey: CryptoKey;
  const savedEnvironment = { ...process.env };
  let provider: AuthorizationProvider;

  before(async () => {
    const keys = await generateKeyPair('ES256');
    privateKey = keys.privateKey;
    jwksBody = JSON.stringify({ keys: [{ ...await exportJWK(keys.publicKey), kid: 'k1', alg: 'ES256', use: 'sig' }] });
    jwksServer = createServer((_request, response) => {
      response.writeHead(jwksStatus, { 'content-type': 'application/json' }).end(jwksStatus === 200 ? jwksBody : '{}');
    });
    const host = await new Promise<string>(resolve => {
      jwksServer.once('error', () => jwksServer.listen(0, '127.0.0.1', () => resolve('127.0.0.1')));
      jwksServer.listen(0, '::1', () => resolve('[::1]'));
    });
    Object.assign(process.env, {
      TEMPORAL_AUTH_JWKS_URL: `http://${host}:${(jwksServer.address() as AddressInfo).port}/jwks`,
      TEMPORAL_AUTH_ISSUER: 'https://issuer.test',
      TEMPORAL_AUTH_AUDIENCE: 'temporal',
      TEMPORAL_AUTH_CLOCK_TOLERANCE_SECONDS: '0',
      TEMPORAL_AUTH_JWKS_CACHE_MS: '1',
    });
    provider = (await authorizationProviderFromEnvironment())!;
  });

  after(async () => {
    process.env = savedEnvironment;
    jwksServer.closeAllConnections();
    await new Promise<void>(resolve => jwksServer.close(() => resolve()));
  });

  const token = (typ: string | undefined): Promise<string> => new SignJWT({ permissions: ['default:read'] })
    .setProtectedHeader({ alg: 'ES256', kid: 'k1', ...(typ === undefined ? {} : { typ }) })
    .setIssuer('https://issuer.test')
    .setAudience('temporal')
    .setIssuedAt()
    .setExpirationTime('5m')
    .sign(privateKey);

  test('accepts JWT and at+jwt tokens with a zero clock tolerance', async () => {
    for (const typ of [undefined, 'JWT', 'at+jwt']) {
      const claims = await provider.authenticate(context(`Bearer ${await token(typ)}`));
      assert.equal(claims?.namespaceRoles.default, 'read');
    }
  });

  test('rejects tokens of another type', async () => {
    await assert.rejects(Promise.resolve(provider.authenticate(context(`Bearer ${await token('dpop+jwt')}`))),
      (error: RpcError) => error.code === status.UNAUTHENTICATED);
  });

  test('reports a failing key server as UNAVAILABLE rather than an invalid token', async () => {
    const freshKid = await new SignJWT({ permissions: ['default:read'] })
      .setProtectedHeader({ alg: 'ES256', kid: 'rotated' })
      .setIssuer('https://issuer.test').setAudience('temporal').setIssuedAt().setExpirationTime('5m')
      .sign(privateKey);
    jwksStatus = 503;
    try {
      await new Promise(resolve => setTimeout(resolve, 5));
      await assert.rejects(Promise.resolve(provider.authenticate(context(`Bearer ${freshKid}`))),
        (error: RpcError) => error.code === status.UNAVAILABLE);
    } finally {
      jwksStatus = 200;
    }
  });
});
