import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { EnvironmentConfigError } from '../src/config/env.js';
import { DEFAULT_HISTORY_SHARD_COUNT } from '../src/history/history-shards.js';
import {
  parseServerConfig,
  type HostIdentity,
  type ServerConfig,
} from '../src/server/config.js';

const host: HostIdentity = { hostname: () => 'test-host', pid: 4242, randomUUID: () => 'fixed-uuid' };

function parse(env: Record<string, string>): ServerConfig {
  // A frozen environment proves the parser never writes back into what it reads.
  return parseServerConfig(Object.freeze({ ...env }), host);
}

function rejects(env: Record<string, string>, message: string | RegExp): void {
  assert.throws(() => parse(env), (error: unknown) => {
    assert.ok(error instanceof Error);
    if (typeof message === 'string') assert.equal(error.message, message);
    else assert.match(error.message, message);
    return true;
  });
}

test('an empty environment yields the single-process SQLite defaults', () => {
  const config = parse({});
  assert.equal(config.serviceRole, 'all');
  assert.deepEqual(config.roles, {
    runsFrontend: true,
    runsHistoryService: true,
    runsAdminService: true,
    runsMatching: true,
    runsBackgroundProcessors: true,
    runsHttpIngress: true,
    runsInternalHistoryApi: false,
    runsServiceHealth: true,
  });
  assert.equal(config.frontendAddress, '127.0.0.1:7233');
  assert.equal(config.adminAddress, '127.0.0.1:7237');
  assert.deepEqual(config.health, { host: '127.0.0.1', port: 7260 });
  assert.deepEqual(config.persistence, {
    driver: 'sqlite',
    databasePath: './temporal.sqlite',
    databaseUrl: undefined,
    cassandraHistoryShadowWriteEnabled: false,
    matchingDriver: 'sqlite',
    matchingDatabasePath: './temporal.sqlite.matching',
    matchingDatabaseUrl: undefined,
  });
  assert.equal(config.visibility.driver, 'persistence');
  assert.equal(config.visibility.externalEnabled, false);
  assert.equal(config.visibility.index, 'temporal-visibility');
  assert.equal(config.visibility.requestTimeoutMs, 10_000);
  assert.equal(config.visibility.storeName, 'sqlite');
  assert.equal(config.visibility.projectionTarget, 'default');
  assert.deepEqual(config.testService, { enabled: false, resetTimeSkippingOnStart: true });
  assert.deepEqual(config.matching, {
    address: '127.0.0.1:7235',
    targetAddresses: ['127.0.0.1:7235'],
    hostName: 'test-host',
    hostId: 'test-host-4242-fixed-uuid',
    advertiseAddress: '127.0.0.1:7235',
    hostLeaseMs: 15_000,
  });
  const { workflowUpdateLimitProvider, ...history } = config.history;
  assert.equal(typeof workflowUpdateLimitProvider, 'function');
  assert.deepEqual(history, {
    address: '127.0.0.1:7234',
    target: '127.0.0.1:7234',
    serviceAddress: '127.0.0.1:7236',
    serviceTarget: '127.0.0.1:7236',
    serviceAdvertiseAddress: '127.0.0.1:7236',
    shardCount: DEFAULT_HISTORY_SHARD_COUNT,
    shardLeaseMs: 15_000,
    singleSessionWorkers: false,
    multiSessionWorkers: false,
  });
  assert.deepEqual(config.cluster, {
    name: 'typescript',
    clusterId: 'temporal-typescript',
    initialFailoverVersion: 1,
    failoverVersionIncrement: 1,
    address: '127.0.0.1:7233',
    httpAddress: 'http://127.0.0.1:7243',
    namespaceDeleteDelayMs: 0,
    regionId: '',
    defaultNamespaceName: 'default',
  });
  assert.deepEqual(config.http, {
    host: '127.0.0.1',
    port: 7243,
    enableApi: true,
    apiMaxRequestBytes: 10 * 1024 * 1024,
    maxConcurrentRequests: 32,
    maxInFlightBodyBytes: 512 * 1024 * 1024,
    apiRequestTimeoutMs: 10_000,
    trustProxyTls: false,
    trustedProxies: [],
    tlsCertificatePath: undefined,
    tlsPrivateKeyPath: undefined,
    tlsEnabled: false,
    trustLoopback: undefined,
  });
  assert.deepEqual(config.nexus, {
    callbackUrl: 'http://127.0.0.1:7243',
    callbackMaxRequestBytes: 1024 * 1024,
    callbackMaxConcurrentRequests: 64,
    callbackRatePerNamespace: 100,
    callbackBurstPerNamespace: 200,
    retryPolicyFile: undefined,
    circuitBreakerSettingsFile: undefined,
  });
  assert.equal(config.replicationAuth, undefined);
  assert.deepEqual(config.health, { host: '127.0.0.1', port: 7260 });
  assert.equal(config.versionCheckDisabled, false);
  assert.equal(config.shutdownTimeoutMs, 30_000);
  assert.equal(config.dynamicConfigFilePath, undefined);
  assert.deepEqual(config.extensionModules, { workerController: [], archival: [], chasm: [] });
});

test('the persistence driver is inferred from the database URL scheme', () => {
  const postgres = parse({ TEMPORAL_DATABASE_URL: ' postgres://db/temporal ' });
  assert.equal(postgres.persistence.driver, 'postgres');
  assert.equal(postgres.persistence.databaseUrl, 'postgres://db/temporal');
  assert.equal(postgres.persistence.matchingDriver, 'sqlite');
  assert.equal(postgres.roles.runsInternalHistoryApi, true);
  assert.equal(postgres.visibility.storeName, 'postgres');
  assert.equal(parse({ TEMPORAL_DATABASE_URL: 'mysql2://db/temporal' }).persistence.driver, 'mysql');
  assert.equal(parse({
    TEMPORAL_PERSISTENCE_DRIVER: 'Cassandra',
  }).persistence.matchingDriver, 'cassandra');
  assert.equal(parse({
    TEMPORAL_MATCHING_DATABASE_URL: 'mysql://db/matching',
  }).persistence.matchingDriver, 'mysql');
});

test('role overrides select listeners, health ports, and default targets', () => {
  const matching = parse({
    TEMPORAL_SERVICE_ROLE: ' Matching ',
    TEMPORAL_MATCHING_ADDRESS: '0.0.0.0:9235',
    TEMPORAL_MATCHING_HEALTH_HOST: '10.0.0.5',
    TEMPORAL_MATCHING_HEALTH_PORT: '9261',
  });
  assert.equal(matching.serviceRole, 'matching');
  assert.equal(matching.roles.runsMatching, true);
  assert.equal(matching.roles.runsFrontend, false);
  assert.equal(matching.roles.runsBackgroundProcessors, false);
  assert.deepEqual(matching.matching.targetAddresses, ['127.0.0.1:9235']);
  assert.equal(matching.matching.advertiseAddress, 'test-host:9235');
  assert.deepEqual(matching.health, { host: '10.0.0.5', port: 9261 });
  assert.equal(matching.history.target, '127.0.0.1:7234');

  const api = parse({ TEMPORAL_SERVICE_ROLE: 'api', TEMPORAL_MATCHING_ADDRESS: '0.0.0.0:9235' });
  assert.deepEqual(api.matching.targetAddresses, ['127.0.0.1:7235']);
  assert.equal(api.roles.runsServiceHealth, false);
  assert.equal(api.roles.runsHttpIngress, true);

  const worker = parse({ TEMPORAL_SERVICE_ROLE: 'worker', TEMPORAL_DATABASE_URL: 'postgres://db/t' });
  assert.equal(worker.roles.runsInternalHistoryApi, true);
  assert.equal(worker.roles.runsServiceHealth, true);
  assert.equal(parse({ TEMPORAL_SERVICE_ROLE: 'worker' }).roles.runsServiceHealth, false);
});

test('explicit settings override the defaults', () => {
  const config = parse({
    TEMPORAL_ADDRESS: '0.0.0.0:8233',
    TEMPORAL_MATCHING_TARGETS: 'a:1, ,b:2',
    TEMPORAL_MATCHING_HOST_ID: ' matching-1 ',
    TEMPORAL_MATCHING_HOST_LEASE_MS: '3000',
    TEMPORAL_CLUSTER_NAME: ' east ',
    TEMPORAL_CLUSTER_ID: 'cluster-east',
    TEMPORAL_HISTORY_SHARD_COUNT: '16',
    TEMPORAL_HISTORY_SHARD_LEASE_MS: '4500',
    TEMPORAL_HTTP_PORT: '8443',
    TEMPORAL_HTTP_TLS_CERT_FILE: '/tls/cert.pem',
    TEMPORAL_HTTP_TLS_KEY_FILE: '/tls/key.pem',
    TEMPORAL_HTTP_API_TRUSTED_PROXIES: '10.0.0.0/8, 192.168.0.0/16',
    TEMPORAL_HTTP_API_TRUST_LOOPBACK: 'off',
    TEMPORAL_NEXUS_CALLBACK_RPS_PER_NAMESPACE: '0',
    TEMPORAL_NEXUS_CALLBACK_BURST_PER_NAMESPACE: 'ignored when the rate is zero',
    TEMPORAL_SHUTDOWN_TIMEOUT: '2m',
    TEMPORAL_ENABLE_TEST_SERVICE: 'TRUE',
    TEMPORAL_CHASM_MODULES: ' ./a.js ,, ./b.js ',
    TEMPORAL_DEFAULT_NAMESPACE: 'orders',
    TEMPORAL_REGION_ID: 'us-east-1',
  });
  assert.equal(config.cluster.address, '127.0.0.1:8233');
  assert.deepEqual(config.matching.targetAddresses, ['a:1', 'b:2']);
  assert.equal(config.matching.hostId, 'matching-1');
  assert.equal(config.matching.hostLeaseMs, 3000);
  assert.equal(config.cluster.name, 'east');
  assert.equal(config.cluster.clusterId, 'cluster-east');
  assert.equal(config.cluster.defaultNamespaceName, 'orders');
  assert.equal(config.cluster.regionId, 'us-east-1');
  assert.equal(config.history.shardCount, 16);
  assert.equal(config.history.shardLeaseMs, 4_500);
  assert.equal(config.http.tlsEnabled, true);
  assert.equal(config.cluster.httpAddress, 'https://127.0.0.1:8443');
  assert.deepEqual(config.http.trustedProxies, ['10.0.0.0/8', '192.168.0.0/16']);
  assert.equal(config.http.trustLoopback, false);
  assert.equal(config.nexus.callbackRatePerNamespace, 0);
  assert.equal(config.nexus.callbackBurstPerNamespace, undefined);
  assert.equal(config.shutdownTimeoutMs, 120_000);
  assert.equal(config.testService.enabled, true);
  assert.deepEqual(config.extensionModules.chasm, ['./a.js', './b.js']);
});

test('gRPC TLS files serve HTTP ingress when no HTTP TLS files are set', () => {
  const config = parse({ TEMPORAL_GRPC_TLS_CERT_FILE: '/grpc/cert.pem', TEMPORAL_GRPC_TLS_KEY_FILE: '/grpc/key.pem' });
  assert.equal(config.http.tlsCertificatePath, '/grpc/cert.pem');
  assert.equal(config.http.tlsPrivateKeyPath, '/grpc/key.pem');
  assert.equal(config.http.tlsEnabled, true);
  assert.equal(parse({
    TEMPORAL_GRPC_TLS_CERT_FILE: '/grpc/cert.pem',
    TEMPORAL_GRPC_TLS_KEY_FILE: '/grpc/key.pem',
    TEMPORAL_HTTP_TLS_ENABLED: 'false',
  }).http.tlsEnabled, false);
});

test('external visibility identifies its projection target by URL and index', () => {
  const config = parse({
    TEMPORAL_VISIBILITY_DRIVER: 'OpenSearch',
    TEMPORAL_VISIBILITY_URL: 'https://search:9200',
    TEMPORAL_VISIBILITY_INDEX: 'visibility-v2',
    TEMPORAL_VISIBILITY_USERNAME: 'temporal',
    TEMPORAL_VISIBILITY_PASSWORD: ' secret ',
  });
  assert.equal(config.visibility.driver, 'opensearch');
  assert.equal(config.visibility.externalEnabled, true);
  assert.equal(config.visibility.storeName, 'opensearch');
  assert.equal(config.visibility.password, ' secret ');
  assert.equal(config.visibility.projectionTarget,
    createHash('sha256').update('https://search:9200\0visibility-v2').digest('hex'));
  // API and Matching roles never write visibility, so they do not need the URL.
  assert.equal(parse({ TEMPORAL_VISIBILITY_DRIVER: 'elasticsearch', TEMPORAL_SERVICE_ROLE: 'api' })
    .visibility.externalEnabled, true);
});

test('invalid settings stop startup with the variable named', () => {
  const cases: Array<[Record<string, string>, string | RegExp]> = [
    [{ TEMPORAL_ENABLE_TEST_SERVICE: 'yes' }, 'TEMPORAL_ENABLE_TEST_SERVICE must be either true or false'],
    [{ TEMPORAL_TEST_SERVICE_RESET_ON_START: '1' }, 'TEMPORAL_TEST_SERVICE_RESET_ON_START must be either true or false'],
    [{ TEMPORAL_SERVICE_ROLE: 'frontend' }, 'TEMPORAL_SERVICE_ROLE must be one of: all, api, history, matching, worker'],
    [{ TEMPORAL_PERSISTENCE_DRIVER: 'oracle' }, 'TEMPORAL_PERSISTENCE_DRIVER must be sqlite, postgres, mysql, or cassandra'],
    [{ TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE: 'true' },
      'TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE requires TEMPORAL_PERSISTENCE_DRIVER=postgres or mysql'],
    [{ TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE: 'maybe' }, /TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE must be true or false/],
    [{ TEMPORAL_VISIBILITY_DRIVER: 'solr' }, 'TEMPORAL_VISIBILITY_DRIVER must be persistence, elasticsearch, or opensearch'],
    [{ TEMPORAL_VISIBILITY_DRIVER: 'elasticsearch' },
      'TEMPORAL_VISIBILITY_URL is required when TEMPORAL_VISIBILITY_DRIVER=elasticsearch'],
    [{ TEMPORAL_VISIBILITY_DRIVER: 'elasticsearch', TEMPORAL_VISIBILITY_URL: 'http://es', TEMPORAL_VISIBILITY_PASSWORD: 'x' },
      'TEMPORAL_VISIBILITY_PASSWORD requires TEMPORAL_VISIBILITY_USERNAME'],
    [{ TEMPORAL_MATCHING_PERSISTENCE_DRIVER: 'redis' },
      'TEMPORAL_MATCHING_PERSISTENCE_DRIVER must be sqlite, postgres, mysql, or cassandra'],
    [{ TEMPORAL_PERSISTENCE_DRIVER: 'cassandra', TEMPORAL_MATCHING_PERSISTENCE_DRIVER: 'sqlite' },
      'Cassandra History persistence requires Cassandra Matching persistence'],
    [{ TEMPORAL_MATCHING_PERSISTENCE_DRIVER: 'postgres' },
      'TEMPORAL_MATCHING_DATABASE_URL is required when TEMPORAL_MATCHING_PERSISTENCE_DRIVER=postgres'],
    [{ TEMPORAL_MATCHING_PERSISTENCE_DRIVER: 'sqlite', TEMPORAL_MATCHING_DATABASE_URL: 'postgres://db/m' },
      'TEMPORAL_MATCHING_DATABASE_URL requires a PostgreSQL or MySQL Matching driver'],
    [{ TEMPORAL_PERSISTENCE_DRIVER: 'mysql' }, 'TEMPORAL_DATABASE_URL is required when TEMPORAL_PERSISTENCE_DRIVER=mysql'],
    [{ TEMPORAL_PERSISTENCE_DRIVER: 'cassandra', TEMPORAL_DATABASE_URL: 'postgres://db/t' },
      'TEMPORAL_DATABASE_URL is not used by Cassandra; configure TEMPORAL_CASSANDRA_* instead'],
    [{ TEMPORAL_PERSISTENCE_DRIVER: 'mysql', TEMPORAL_DATABASE_URL: 'postgres://db/t' },
      'TEMPORAL_DATABASE_URL must use mysql:// when TEMPORAL_PERSISTENCE_DRIVER=mysql'],
    [{ TEMPORAL_PERSISTENCE_DRIVER: 'postgres', TEMPORAL_DATABASE_URL: 'mysql://db/t' },
      'TEMPORAL_DATABASE_URL must use a PostgreSQL connection string when TEMPORAL_PERSISTENCE_DRIVER=postgres'],
    [{ TEMPORAL_DATABASE_URL: 'mongodb://user:secret@db/t' },
      'TEMPORAL_DATABASE_URL must be a PostgreSQL or MySQL connection string, not mongodb://'],
    [{ TEMPORAL_MATCHING_DATABASE_URL: 'redis://user:secret@db/m' },
      'TEMPORAL_MATCHING_DATABASE_URL must be a PostgreSQL or MySQL connection string, not redis://'],
    [{ TEMPORAL_DATABASE: 'same.sqlite', TEMPORAL_MATCHING_DATABASE: './same.sqlite' },
      'TEMPORAL_MATCHING_DATABASE must be a separate SQLite file from TEMPORAL_DATABASE'],
    [{ TEMPORAL_MATCHING_TARGETS: ' , ' }, 'TEMPORAL_MATCHING_TARGETS must contain at least one host:port address'],
    [{ TEMPORAL_MATCHING_HOST_LEASE_MS: '2999' }, 'TEMPORAL_MATCHING_HOST_LEASE_MS must be an integer of at least 3000'],
    [{ TEMPORAL_HISTORY_SHARD_LEASE_MS: '2999' }, 'TEMPORAL_HISTORY_SHARD_LEASE_MS must be an integer of at least 3000'],
    [{ TEMPORAL_HISTORY_SHARD_LEASE_MS: '3000.5' }, 'TEMPORAL_HISTORY_SHARD_LEASE_MS must be an integer of at least 3000'],
    [{ TEMPORAL_HISTORY_SHARD_COUNT: '0' }, /^History shard count must be a positive safe integer/],
    [{ TEMPORAL_WORKFLOW_UPDATE_LIMITS: '{' }, 'TEMPORAL_WORKFLOW_UPDATE_LIMITS must contain valid JSON'],
    [{ TEMPORAL_HTTP_PORT: '70000' }, 'TEMPORAL_HTTP_PORT must be at most 65535'],
    [{ TEMPORAL_HTTP_TLS_CERT_FILE: '/tls/cert.pem' },
      'TEMPORAL_HTTP_TLS_CERT_FILE and TEMPORAL_HTTP_TLS_KEY_FILE must be configured together'],
    [{ TEMPORAL_HTTP_TLS_ENABLED: 'true' },
      'HTTP TLS requires a certificate and key from TEMPORAL_HTTP_TLS_CERT_FILE and TEMPORAL_HTTP_TLS_KEY_FILE'],
    [{ TEMPORAL_HTTP_API_TRUST_LOOPBACK: 'sometimes' }, /TEMPORAL_HTTP_API_TRUST_LOOPBACK must be true or false/],
    [{ TEMPORAL_NEXUS_CALLBACK_BURST_PER_NAMESPACE: '0' }, 'TEMPORAL_NEXUS_CALLBACK_BURST_PER_NAMESPACE must be at least 1'],
    [{ TEMPORAL_SHUTDOWN_TIMEOUT: '500ms' }, 'TEMPORAL_SHUTDOWN_TIMEOUT must be at least 1000 ms'],
    [{ TEMPORAL_INITIAL_FAILOVER_VERSION: '0' }, 'TEMPORAL_INITIAL_FAILOVER_VERSION must be a positive safe integer'],
    [{ TEMPORAL_CLUSTER_NAME: '   ' }, 'TEMPORAL_CLUSTER_NAME must not be empty'],
    [{ TEMPORAL_FAILOVER_VERSION_INCREMENT: '1.5' }, 'TEMPORAL_FAILOVER_VERSION_INCREMENT must be a positive safe integer'],
    [{ TEMPORAL_NAMESPACE_DELETE_DELAY_MS: '-1' }, 'TEMPORAL_NAMESPACE_DELETE_DELAY_MS must be a non-negative safe integer'],
  ];
  for (const [env, message] of cases) rejects(env, message);
  assert.throws(() => parse({ TEMPORAL_HEALTH_PORT: 'http' }), EnvironmentConfigError);
});

test('session-worker flags are parsed with the server config, not read later by the History service', () => {
  assert.deepEqual([parse({}).history.singleSessionWorkers, parse({}).history.multiSessionWorkers], [false, false]);
  const enabled = parse({ TEMPORAL_ENABLE_SINGLE_SESSION_WORKERS: 'true', TEMPORAL_ENABLE_MULTI_SESSION_WORKERS: '1' });
  assert.deepEqual([enabled.history.singleSessionWorkers, enabled.history.multiSessionWorkers], [true, true]);
  rejects({ TEMPORAL_ENABLE_MULTI_SESSION_WORKERS: 'sometimes' }, /TEMPORAL_ENABLE_MULTI_SESSION_WORKERS must be true or false/);
});

test('the first invalid setting in startup order is the one reported', () => {
  rejects({ TEMPORAL_SERVICE_ROLE: 'bad', TEMPORAL_CLUSTER_NAME: ' ' },
    'TEMPORAL_SERVICE_ROLE must be one of: all, api, history, matching, worker');
  rejects({ TEMPORAL_HISTORY_SHARD_COUNT: '-1', TEMPORAL_INITIAL_FAILOVER_VERSION: '0' },
    /^History shard count must be a positive safe integer/);
  // The failover checks run after every HTTP, Nexus, and health setting has been read.
  rejects({ TEMPORAL_INITIAL_FAILOVER_VERSION: '0', TEMPORAL_HEALTH_PORT: '0' }, 'TEMPORAL_HEALTH_PORT must be at least 1');
});

test('the Nexus callback URL defaults to the cluster HTTP address only when unset', () => {
  const config = parse({ TEMPORAL_HTTP_PORT: '9443' });
  assert.equal(config.nexus.callbackUrl, 'http://127.0.0.1:9443');
  assert.equal(parse({ TEMPORAL_NEXUS_CALLBACK_URL: '' }).nexus.callbackUrl, '');
  assert.equal(parse({ TEMPORAL_NEXUS_CALLBACK_URL: 'https://example.test' }).nexus.callbackUrl,
    'https://example.test');
});

test('a malformed setting read at request time stops the config at startup', () => {
  rejects({ TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS: '30s' }, /TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS must be an integer, got "30s"/);
});
