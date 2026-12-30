import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:net';
import { join } from 'node:path';
import { test } from 'node:test';
import Database from 'better-sqlite3';
import { nexusCallbackUrl } from '../src/history/nexus/nexus-http.js';
import { serverEnvironment } from '../src/server/embedded.js';
import { parseServerConfig } from '../src/server/config.js';
import {
  reserveServerAddresses,
  temporaryDataDirectory,
  workflowClient,
  type ServerAddresses,
} from './support/server-process.js';
import type { TemporalServer, TemporalServerConfig } from '../src/index.js';

function port(address: string): string {
  return address.slice(address.lastIndexOf(':') + 1);
}

function configuration(addresses: ServerAddresses, directory: string): TemporalServerConfig {
  return {
    TEMPORAL_SERVICE_ROLE: 'all',
    TEMPORAL_ADDRESS: addresses.frontendAddress,
    TEMPORAL_HISTORY_ADDRESS: addresses.historyAddress,
    TEMPORAL_HISTORY_TARGET: addresses.historyAddress,
    TEMPORAL_MATCHING_ADDRESS: addresses.matchingAddress,
    TEMPORAL_MATCHING_TARGET: addresses.matchingAddress,
    TEMPORAL_HISTORY_SERVICE_ADDRESS: addresses.historyServiceAddress,
    TEMPORAL_HISTORY_SERVICE_TARGET: addresses.historyServiceAddress,
    TEMPORAL_ADMIN_ADDRESS: addresses.adminAddress,
    TEMPORAL_HTTP_HOST: '127.0.0.1',
    TEMPORAL_HTTP_PORT: Number(port(addresses.httpAddress)),
    TEMPORAL_SHUTDOWN_TIMEOUT: { milliseconds: 30_000 },
    TEMPORAL_HEALTH_HOST: '127.0.0.1',
    TEMPORAL_HEALTH_PORT: port(addresses.healthAddress),
    TEMPORAL_METRICS_HOST: '127.0.0.1',
    TEMPORAL_METRICS_PORT: port(addresses.metricsAddress),
    TEMPORAL_PERSISTENCE_DRIVER: 'sqlite',
    TEMPORAL_DATABASE: join(directory, 'history.sqlite'),
    TEMPORAL_MATCHING_DATABASE: join(directory, 'matching.sqlite'),
    TEMPORAL_VERSION_CHECK_DISABLED: 'true',
    TEMPORAL_CLUSTER_HTTP_ADDRESS: undefined,
    TEMPORAL_NEXUS_CALLBACK_URL: undefined,
  };
}

function assertShardLease(directory: string, startedAt: number, duration: number): void {
  const db = new Database(join(directory, 'history.sqlite'), { readonly: true });
  try {
    const until = db.prepare<[], number>('SELECT lease_until FROM history_shards WHERE shard_id = 1').pluck().get();
    assert.ok(typeof until === 'number' && until >= startedAt + duration && until <= Date.now() + duration);
  } finally {
    db.close();
  }
}

function listen(server: Server, address: string): Promise<void> {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(Number(port(address)), '127.0.0.1', resolve);
  });
}

function stop(server: Server): Promise<void> {
  return new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
}

test('imports and runs independent servers without changing process state', { timeout: 90_000 }, async () => {
  const environment = { ...process.env };
  const consoleMethods = { ...console };
  const emitter: NodeJS.EventEmitter = process;
  const events = ['SIGINT', 'SIGTERM', 'uncaughtException'];
  const listeners = events.map(event => emitter.listeners(event));
  const { startTemporalServer } = await import('../src/index.js');
  const firstDirectory = temporaryDataDirectory();
  const secondDirectory = temporaryDataDirectory();
  let first: TemporalServer | undefined;
  let second: TemporalServer | undefined;
  let firstClient: ReturnType<typeof workflowClient> | undefined;
  let secondClient: ReturnType<typeof workflowClient> | undefined;
  try {
    const firstAddresses = await reserveServerAddresses();
    const secondAddresses = await reserveServerAddresses();
    const firstConfig = { ...configuration(firstAddresses, firstDirectory.path), TEMPORAL_HISTORY_SHARD_LEASE_MS: 3_000 };
    const secondConfig = { ...configuration(secondAddresses, secondDirectory.path), TEMPORAL_HISTORY_SHARD_LEASE_MS: '30000' };
    const startedAt = Date.now();
    const owned = await startTemporalServer({ config: firstConfig });
    first = owned;
    second = await startTemporalServer({ config: secondConfig });
    assertShardLease(firstDirectory.path, startedAt, 3_000);
    assertShardLease(secondDirectory.path, startedAt, 30_000);
    firstClient = workflowClient(firstAddresses.frontendAddress);
    secondClient = workflowClient(secondAddresses.frontendAddress);

    await firstClient.call('registerNamespace', {
      namespace: 'only-first', workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    await firstClient.call('describeNamespace', { namespace: 'only-first' });
    await assert.rejects(secondClient.call('describeNamespace', { namespace: 'only-first' }));

    const firstNexus = parseServerConfig(serverEnvironment(firstConfig)).nexus.callbackUrl;
    const secondNexus = parseServerConfig(serverEnvironment(secondConfig)).nexus.callbackUrl;
    assert.equal(nexusCallbackUrl('default', firstNexus),
      `http://${firstAddresses.httpAddress}/namespaces/default/nexus/callback`);
    assert.equal(nexusCallbackUrl('default', secondNexus),
      `http://${secondAddresses.httpAddress}/namespaces/default/nexus/callback`);

    const closing = owned[Symbol.asyncDispose]();
    assert.strictEqual(first.close(), closing);
    await closing;
    const health = await fetch(`http://${secondAddresses.healthAddress}/healthz`);
    assert.equal(health.status, 200);
    await secondClient.call('describeNamespace', { namespace: 'default' });
    assert.deepEqual({ ...process.env }, environment);
    for (const method of ['error', 'warn', 'info', 'log', 'debug'] as const) {
      assert.strictEqual(console[method], consoleMethods[method]);
    }
    for (const [index, event] of events.entries()) {
      assert.deepEqual(emitter.listeners(event), listeners[index]);
    }
  } finally {
    firstClient?.close();
    secondClient?.close();
    await Promise.allSettled([first?.close(), second?.close()]);
    firstDirectory.remove();
    secondDirectory.remove();
  }
});

test('a failed bind releases listeners and stores for a subsequent start', { timeout: 90_000 }, async () => {
  const { startTemporalServer } = await import('../src/index.js');
  const directory = temporaryDataDirectory();
  const addresses = await reserveServerAddresses();
  const config = configuration(addresses, directory.path);
  const blocker = createServer();
  let server: TemporalServer | undefined;
  try {
    await listen(blocker, addresses.frontendAddress);
    await assert.rejects(startTemporalServer({ config }), AggregateError);
    await stop(blocker);
    server = await startTemporalServer({ config });
    const health = await fetch(`http://${addresses.healthAddress}/healthz`);
    assert.equal(health.status, 200);
  } finally {
    if (blocker.listening) await stop(blocker);
    await server?.close();
    directory.remove();
  }
});

test('a failure before listeners are created releases startup resources', { timeout: 90_000 }, async () => {
  const { startTemporalServer } = await import('../src/index.js');
  const directory = temporaryDataDirectory();
  const addresses = await reserveServerAddresses();
  const config = configuration(addresses, directory.path);
  let server: TemporalServer | undefined;
  try {
    await assert.rejects(startTemporalServer({
      config: { ...config, TEMPORAL_CHASM_MODULES: join(directory.path, 'missing.js') },
    }), /Cannot find module/);
    server = await startTemporalServer({ config });
  } finally {
    await server?.close();
    directory.remove();
  }
});

test('rejects unsupported per-instance settings before startup', async () => {
  const { startTemporalServer } = await import('../src/index.js');
  await assert.rejects(startTemporalServer({
    config: { TEMPORAL_GRPC_TLS_CERT_FILE: 'certificate.pem' } as TemporalServerConfig,
  }), /Unsupported per-instance setting: TEMPORAL_GRPC_TLS_CERT_FILE/);
});

test('gRPC TLS variables set after the package was imported apply to the next start', { timeout: 90_000 }, async () => {
  const { startTemporalServer } = await import('../src/index.js');
  const directory = temporaryDataDirectory();
  const config = configuration(await reserveServerAddresses(), directory.path);
  const previous = process.env.TEMPORAL_GRPC_TLS_CA_FILE;
  let server: TemporalServer | undefined;
  try {
    process.env.TEMPORAL_GRPC_TLS_CA_FILE = join(directory.path, 'missing.pem');
    await assert.rejects(async () => { server = await startTemporalServer({ config }); }, /TEMPORAL_GRPC_TLS_CA_FILE cannot be read/);
    delete process.env.TEMPORAL_GRPC_TLS_CA_FILE;
    server = await startTemporalServer({ config });
  } finally {
    if (previous === undefined) delete process.env.TEMPORAL_GRPC_TLS_CA_FILE;
    else process.env.TEMPORAL_GRPC_TLS_CA_FILE = previous;
    await server?.close();
    directory.remove();
  }
});

test('embedded listener ports and durations use the CLI representation', () => {
  assert.deepEqual(serverEnvironment({
    TEMPORAL_HTTP_PORT: 8080,
    TEMPORAL_METRICS_PORT: '9090',
    TEMPORAL_SHUTDOWN_TIMEOUT: { milliseconds: 2_500 },
  }), { TEMPORAL_HTTP_PORT: '8080', TEMPORAL_METRICS_PORT: '9090', TEMPORAL_SHUTDOWN_TIMEOUT: '2500ms' });
  for (const value of [NaN, 0, 1.5, 65_536]) {
    assert.throws(() => serverEnvironment({ TEMPORAL_HTTP_PORT: value }), TypeError);
  }
  for (const milliseconds of [999, 1_000.1, 600_001]) {
    assert.throws(() => serverEnvironment({ TEMPORAL_SHUTDOWN_TIMEOUT: { milliseconds } }), TypeError);
  }
});

test('embedded lease durations use milliseconds and share CLI validation', () => {
  const settings = serverEnvironment({ TEMPORAL_HISTORY_SHARD_LEASE_MS: 3_000, TEMPORAL_MATCHING_HOST_LEASE_MS: 5_000 });
  assert.deepEqual(settings, { TEMPORAL_HISTORY_SHARD_LEASE_MS: '3000', TEMPORAL_MATCHING_HOST_LEASE_MS: '5000' });
  const config = parseServerConfig(settings);
  assert.equal(config.history.shardLeaseMs, 3_000);
  assert.equal(config.matching.hostLeaseMs, 5_000);
  for (const value of [2_999, 3_000.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => serverEnvironment({ TEMPORAL_HISTORY_SHARD_LEASE_MS: value }), TypeError);
    assert.throws(() => serverEnvironment({ TEMPORAL_MATCHING_HOST_LEASE_MS: value }), TypeError);
  }
});

test('embedded switches and lists preserve CLI semantics', () => {
  assert.deepEqual(serverEnvironment({
    TEMPORAL_METRICS_ENABLED: false,
    TEMPORAL_VERSION_CHECK_DISABLED: true,
    TEMPORAL_MATCHING_TARGETS: [' a:7235 ', 'b:7235'],
    TEMPORAL_CHASM_MODULES: [],
  }), {
    TEMPORAL_METRICS_ENABLED: 'false',
    TEMPORAL_VERSION_CHECK_DISABLED: 'true',
    TEMPORAL_MATCHING_TARGETS: 'a:7235,b:7235',
    TEMPORAL_CHASM_MODULES: '',
  });
  for (const targets of [[], [' '], ['a:1,b:2']]) {
    assert.throws(() => serverEnvironment({ TEMPORAL_MATCHING_TARGETS: targets }), TypeError);
  }
});
