import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import {
  ChannelCredentials,
  Client,
  Server,
  ServerCredentials,
  status,
  type ServiceError,
} from '@grpc/grpc-js';
import {
  certificateIdentityAllowed,
  internalIdentityInterceptor,
  parseSubjectAltName,
  verifyInternalPeerIdentity,
} from '../src/transport/internal-identity.js';
import { PrometheusRpcMetrics, prometheusServerInterceptor } from '../src/transport/metrics.js';
import {
  loadGrpcSecurityConfig,
  validateHttpBindAddress,
  validateInternalBindAddressWithConfig,
} from '../src/transport/security.js';

test('parses Node subjectaltname strings including quoted values', () => {
  assert.deepEqual(parseSubjectAltName('DNS:history.internal, URI:spiffe://td/ns/temporal/sa/history, IP Address:10.0.0.1'), [
    { type: 'DNS', value: 'history.internal' },
    { type: 'URI', value: 'spiffe://td/ns/temporal/sa/history' },
    { type: 'IP Address', value: '10.0.0.1' },
  ]);
  assert.deepEqual(parseSubjectAltName('DNS:"a, b.example", DNS:c.example'), [
    { type: 'DNS', value: 'a, b.example' },
    { type: 'DNS', value: 'c.example' },
  ]);
  assert.deepEqual(parseSubjectAltName(undefined), []);
});

test('matches allow-list entries against URI SANs, DNS SANs, wildcards, and common names', () => {
  const identity = { dnsNames: ['history-0.temporal.svc'], uris: ['spiffe://td/history'], commonNames: ['history'] };
  assert.equal(certificateIdentityAllowed(identity, ['spiffe://td/history']), true);
  assert.equal(certificateIdentityAllowed(identity, ['spiffe://td/frontend']), false);
  assert.equal(certificateIdentityAllowed(identity, ['HISTORY-0.temporal.svc']), true);
  assert.equal(certificateIdentityAllowed(identity, ['*.temporal.svc']), true);
  assert.equal(certificateIdentityAllowed(identity, ['*.svc']), false, 'a wildcard covers exactly one label');
  assert.equal(certificateIdentityAllowed(identity, ['history']), true);
  assert.equal(certificateIdentityAllowed({ dnsNames: [], uris: [], commonNames: ['intruder'] }, ['history']), false);
});

test('rejects peers without a verified certificate', () => {
  assert.equal(verifyInternalPeerIdentity({}, ['history'])?.code, status.UNAUTHENTICATED);
  assert.equal(verifyInternalPeerIdentity(null, ['history'])?.code, status.UNAUTHENTICATED);
});

describe('internal TLS configuration', () => {
  const directory = mkdtempSync(join(tmpdir(), 'temporal-security-config-'));
  const pem = (name: string): string => {
    const path = join(directory, name);
    writeFileSync(path, `-----BEGIN CERTIFICATE-----\n${name}\n-----END CERTIFICATE-----\n`);
    return path;
  };
  after(() => rmSync(directory, { recursive: true, force: true }));

  test('falls back to the TEMPORAL_GRPC_TLS_* files when no internal files are configured', () => {
    const config = loadGrpcSecurityConfig({
      TEMPORAL_GRPC_TLS_CERT_FILE: pem('server.crt'),
      TEMPORAL_GRPC_TLS_KEY_FILE: pem('server.key'),
      TEMPORAL_GRPC_TLS_CA_FILE: pem('ca.crt'),
    });
    assert.equal(config.internal.serverCertificate?.toString(), config.frontend.serverCertificate?.toString());
    assert.equal(config.internal.trustedRoots?.toString(), config.frontend.trustedRoots?.toString());
    assert.equal(config.internal.requireClientCertificate, false);
    assert.equal(config.internal.outboundTlsEnabled, true);
  });

  test('uses separate internal files and requires client certificates with an internal CA', () => {
    const config = loadGrpcSecurityConfig({
      TEMPORAL_GRPC_TLS_CERT_FILE: pem('public.crt'),
      TEMPORAL_GRPC_TLS_KEY_FILE: pem('public.key'),
      TEMPORAL_INTERNAL_TLS_CERT_FILE: pem('internal.crt'),
      TEMPORAL_INTERNAL_TLS_KEY_FILE: pem('internal.key'),
      TEMPORAL_INTERNAL_TLS_CA_FILE: pem('internal-ca.crt'),
      TEMPORAL_INTERNAL_TLS_CLIENT_CERT_FILE: pem('internal-client.crt'),
      TEMPORAL_INTERNAL_TLS_CLIENT_KEY_FILE: pem('internal-client.key'),
    });
    assert.match(config.frontend.serverCertificate!.toString(), /public\.crt/);
    assert.match(config.internal.serverCertificate!.toString(), /internal\.crt/);
    assert.match(config.internal.clientCertificate!.toString(), /internal-client\.crt/);
    assert.equal(config.frontend.trustedRoots, undefined);
    assert.equal(config.internal.requireClientCertificate, true);
    assert.equal(config.frontend.requireClientCertificate, false);
  });

  test('rejects incomplete internal configuration', () => {
    assert.throws(() => loadGrpcSecurityConfig({ TEMPORAL_INTERNAL_TLS_CERT_FILE: pem('lonely.crt') }),
      /TEMPORAL_INTERNAL_TLS_CERT_FILE and TEMPORAL_INTERNAL_TLS_KEY_FILE/);
    assert.throws(() => loadGrpcSecurityConfig({
      TEMPORAL_INTERNAL_TLS_CERT_FILE: pem('a.crt'),
      TEMPORAL_INTERNAL_TLS_KEY_FILE: pem('a.key'),
      TEMPORAL_INTERNAL_TLS_CA_FILE: pem('a-ca.crt'),
      TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES: 'history.internal',
    }), /client certificate for internal calls/);
  });

  test('non-loopback internal listeners require mutual TLS and an identity allow-list', () => {
    const mtls = {
      TEMPORAL_INTERNAL_TLS_CERT_FILE: pem('m.crt'),
      TEMPORAL_INTERNAL_TLS_KEY_FILE: pem('m.key'),
      TEMPORAL_INTERNAL_TLS_CA_FILE: pem('m-ca.crt'),
      TEMPORAL_INTERNAL_TLS_CLIENT_CERT_FILE: pem('m-client.crt'),
      TEMPORAL_INTERNAL_TLS_CLIENT_KEY_FILE: pem('m-client.key'),
    };
    const none = loadGrpcSecurityConfig({});
    validateInternalBindAddressWithConfig('127.0.0.1:7235', 'TEMPORAL_MATCHING_ADDRESS', none);
    validateInternalBindAddressWithConfig('[::1]:7235', 'TEMPORAL_MATCHING_ADDRESS', none);
    assert.throws(() => validateInternalBindAddressWithConfig('0.0.0.0:7235', 'TEMPORAL_MATCHING_ADDRESS', none),
      /TEMPORAL_MATCHING_ADDRESS requires mutual TLS/);
    assert.throws(() => validateInternalBindAddressWithConfig('0.0.0.0:7235', 'TEMPORAL_MATCHING_ADDRESS',
      loadGrpcSecurityConfig(mtls)), /TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES/);
    validateInternalBindAddressWithConfig('0.0.0.0:7235', 'TEMPORAL_MATCHING_ADDRESS', loadGrpcSecurityConfig({
      ...mtls,
      TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES: 'spiffe://td/history, matching.internal',
    }));
  });

  test('non-loopback HTTP ingress requires authorization and HTTPS or a trusted proxy', () => {
    const secure = { tlsEnabled: true, trustProxyTls: false, trustedProxyCount: 0, hasAuthorizationProvider: true };
    validateHttpBindAddress('127.0.0.1', { ...secure, tlsEnabled: false, hasAuthorizationProvider: false });
    validateHttpBindAddress('[::1]', { ...secure, tlsEnabled: false, hasAuthorizationProvider: false });
    validateHttpBindAddress('0.0.0.0', secure);
    validateHttpBindAddress('10.1.2.3', { ...secure, tlsEnabled: false, trustProxyTls: true, trustedProxyCount: 1 });
    assert.throws(() => validateHttpBindAddress('0.0.0.0', { ...secure, hasAuthorizationProvider: false }),
      /TEMPORAL_HTTP_HOST requires TEMPORAL_AUTH_JWKS_URL/);
    assert.throws(() => validateHttpBindAddress('0.0.0.0', { ...secure, tlsEnabled: false }),
      /TEMPORAL_HTTP_HOST requires HTTPS/);
    assert.throws(() => validateHttpBindAddress('0.0.0.0', { ...secure, tlsEnabled: false, trustProxyTls: true }),
      /TEMPORAL_HTTP_HOST requires HTTPS/);
  });
});

function opensslAvailable(): boolean {
  try {
    execFileSync('openssl', ['version'], { stdio: 'ignore' });
    return true;
  } catch {
    return false;
  }
}

describe('internal identity interceptor over mutual TLS', { skip: !opensslAvailable() && 'openssl is not installed' }, () => {
  const directory = mkdtempSync(join(tmpdir(), 'temporal-mtls-'));
  const file = (name: string): string => join(directory, name);
  const openssl = (...args: string[]): void => {
    execFileSync('openssl', args, { cwd: directory, stdio: 'ignore' });
  };
  const issue = (name: string, subject: string, extensions: string): void => {
    writeFileSync(file(`${name}.ext`), extensions);
    openssl('req', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-nodes',
      '-keyout', file(`${name}.key`), '-out', file(`${name}.csr`), '-subj', subject);
    openssl('x509', '-req', '-in', file(`${name}.csr`), '-CA', file('ca.crt'), '-CAkey', file('ca.key'),
      '-set_serial', String(Date.now() + name.length), '-days', '1', '-out', file(`${name}.crt`),
      '-extfile', file(`${name}.ext`));
  };
  const method = {
    path: '/test.Echo/Echo',
    requestStream: false,
    responseStream: false,
    requestSerialize: (value: unknown) => Buffer.from(JSON.stringify(value)),
    requestDeserialize: (value: Buffer) => JSON.parse(value.toString()) as unknown,
    responseSerialize: (value: unknown) => Buffer.from(JSON.stringify(value)),
    responseDeserialize: (value: Buffer) => JSON.parse(value.toString()) as unknown,
  };
  let server: Server;
  let port = 0;

  before(async () => {
    openssl('req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-nodes',
      '-keyout', file('ca.key'), '-out', file('ca.crt'), '-subj', '/CN=temporal-test-ca', '-days', '1',
      '-addext', 'basicConstraints=critical,CA:TRUE', '-addext', 'keyUsage=critical,keyCertSign,cRLSign');
    issue('server', '/CN=server', 'subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth\n');
    issue('history', '/CN=history', 'subjectAltName=URI:spiffe://temporal/history,DNS:history.internal\nextendedKeyUsage=clientAuth\n');
    issue('intruder', '/CN=intruder', 'subjectAltName=DNS:intruder.internal\nextendedKeyUsage=clientAuth\n');
    // Same composition as the internal listeners: the metrics interceptor is innermost.
    server = new Server({ interceptors: [
      prometheusServerInterceptor(new PrometheusRpcMetrics()),
      internalIdentityInterceptor(['spiffe://temporal/history']),
    ] });
    server.addService({ echo: method } as never, {
      echo: (call: { request: unknown }, callback: (error: null, value: unknown) => void) => callback(null, call.request),
    });
    port = await new Promise<number>((resolve, reject) => {
      server.bindAsync('127.0.0.1:0', ServerCredentials.createSsl(readFileSync(file('ca.crt')), [{
        cert_chain: readFileSync(file('server.crt')),
        private_key: readFileSync(file('server.key')),
      }], true), (error, boundPort) => error ? reject(error) : resolve(boundPort));
    });
  });

  after(async () => {
    await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
    rmSync(directory, { recursive: true, force: true });
  });

  const call = (clientName: string | undefined): Promise<unknown> => {
    const credentials = ChannelCredentials.createSsl(
      readFileSync(file('ca.crt')),
      clientName ? readFileSync(file(`${clientName}.key`)) : null,
      clientName ? readFileSync(file(`${clientName}.crt`)) : null,
    );
    const client = new Client(`127.0.0.1:${port}`, credentials);
    return new Promise<unknown>((resolve, reject) => {
      client.makeUnaryRequest(method.path, method.requestSerialize, method.responseDeserialize, { ping: 1 },
        { deadline: Date.now() + 5_000 }, (error, response) => {
          client.close();
          if (error) reject(error);
          else resolve(response);
        });
    });
  };

  test('admits an allow-listed client certificate', async () => {
    assert.deepEqual(await call('history'), { ping: 1 });
  });

  test('rejects a certificate from the shared CA whose identity is not allow-listed', async () => {
    await assert.rejects(call('intruder'), (error: ServiceError) => error.code === status.PERMISSION_DENIED);
  });

  test('rejects a client without a certificate', async () => {
    await assert.rejects(call(undefined), (error: ServiceError) => error.code !== status.OK);
  });
});
