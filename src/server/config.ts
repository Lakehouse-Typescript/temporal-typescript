/**
 * Server settings read from the environment.
 *
 * `parseServerConfig` is a pure function of the environment and host identity. The host identity supplies default
 * Matching names and IDs and the advertised History address. The function reads every setting that the entry point
 * and role modules use directly, then throws startup errors in the order the server has always checked them. Settings owned by
 * other modules (logging, Prometheus, gRPC transport and TLS, authorization, store pools, dynamic config) are still
 * parsed by those modules when the server builds them.
 */
import { createHash, randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { resolve } from 'node:path';
import { envBoolean, envBytes, envDuration, envInteger, envPort, type Environment } from '../config/env.js';
import { validateRuntimeSettings } from '../config/runtime-settings.js';
import { DEFAULT_HISTORY_SHARD_COUNT, validateHistoryShardCount } from '../history/history-shards.js';
import { workflowUpdateLimitProviderFromJson, type WorkflowUpdateLimitProvider } from '../history/workflow-update-limits.js';
import { replicationMaxRequestBytes } from '../transport/grpc.js';
import { replicationAuthConfigFromEnvironment, type ReplicationAuthConfig } from '../transport/replication-auth.js';

export type ServiceRole = 'all' | 'api' | 'history' | 'matching' | 'worker';
export type PersistenceDriver = 'sqlite' | 'postgres' | 'mysql' | 'cassandra';
export type VisibilityDriver = 'persistence' | 'elasticsearch' | 'opensearch';

/** Host facts used for advertised addresses and default Matching names and IDs. */
export interface HostIdentity {
  hostname(): string;
  pid: number;
  randomUUID(): string;
}

export function processHostIdentity(): HostIdentity {
  return { hostname, pid: process.pid, randomUUID };
}

/** Which listeners and processors this process runs, derived from TEMPORAL_SERVICE_ROLE and the persistence driver. */
export interface ServerRoles {
  /** Public WorkflowService/OperatorService gRPC listener (TEMPORAL_ADDRESS). */
  runsFrontend: boolean;
  /** HistoryService listener (TEMPORAL_HISTORY_ADDRESS). */
  runsHistoryService: boolean;
  /** AdminService listener (TEMPORAL_ADMIN_ADDRESS). */
  runsAdminService: boolean;
  /** MatchingService listener and Matching task store. */
  runsMatching: boolean;
  /** Retention, schedules, replication, and other shared background processors. */
  runsBackgroundProcessors: boolean;
  /** HTTP API, Nexus, and replication ingress (TEMPORAL_HTTP_HOST:TEMPORAL_HTTP_PORT). */
  runsHttpIngress: boolean;
  /** Internal History API listener used by API-role frontends (TEMPORAL_HISTORY_SERVICE_ADDRESS). */
  runsInternalHistoryApi: boolean;
  /** GET /healthz listener. */
  runsServiceHealth: boolean;
}

export interface PersistenceConfig {
  driver: PersistenceDriver;
  databasePath: string;
  databaseUrl: string | undefined;
  cassandraHistoryShadowWriteEnabled: boolean;
  matchingDriver: PersistenceDriver;
  matchingDatabasePath: string;
  matchingDatabaseUrl: string | undefined;
}

export interface VisibilityConfig {
  driver: VisibilityDriver;
  /** True for Elasticsearch or OpenSearch visibility. */
  externalEnabled: boolean;
  url: string | undefined;
  index: string;
  username: string | undefined;
  password: string | undefined;
  token: string | undefined;
  requestTimeoutMs: number;
  maxResponseBytes: number;
  /** The visibility store reported to clients: the external driver, or the persistence driver. */
  storeName: string;
  /** Identifies the external index that the workflow visibility outbox projects into. */
  projectionTarget: string;
}

export interface MatchingConfig {
  address: string;
  targetAddresses: string[];
  hostName: string;
  hostId: string;
  advertiseAddress: string;
  hostLeaseMs: number;
}

export interface HistoryConfig {
  address: string;
  target: string;
  serviceAddress: string;
  serviceTarget: string;
  serviceAdvertiseAddress: string;
  shardCount: number;
  shardLeaseMs: number;
  workflowUpdateLimitProvider: WorkflowUpdateLimitProvider;
  /** TEMPORAL_ENABLE_SINGLE_SESSION_WORKERS */
  singleSessionWorkers: boolean;
  /** TEMPORAL_ENABLE_MULTI_SESSION_WORKERS */
  multiSessionWorkers: boolean;
}

export interface ClusterConfig {
  name: string;
  clusterId: string;
  initialFailoverVersion: number;
  failoverVersionIncrement: number;
  /** Frontend gRPC address advertised to other clusters. */
  address: string;
  /** Frontend HTTP address advertised to other clusters and used as the default Nexus callback URL. */
  httpAddress: string;
  namespaceDeleteDelayMs: number;
  regionId: string;
  defaultNamespaceName: string;
}

export interface HttpIngressConfig {
  host: string;
  port: number;
  enableApi: boolean;
  apiMaxRequestBytes: number;
  maxConcurrentRequests: number;
  maxInFlightBodyBytes: number;
  apiRequestTimeoutMs: number;
  trustProxyTls: boolean;
  trustedProxies: string[];
  tlsCertificatePath: string | undefined;
  tlsPrivateKeyPath: string | undefined;
  tlsEnabled: boolean;
  /** An explicit TEMPORAL_HTTP_API_TRUST_LOOPBACK; undefined applies each route's default. */
  trustLoopback: boolean | undefined;
}

export interface NexusConfig {
  /** Base URL sent to Nexus handlers for completion callbacks. */
  callbackUrl: string;
  callbackMaxRequestBytes: number;
  callbackMaxConcurrentRequests: number;
  callbackRatePerNamespace: number;
  /** Parsed only when the per-namespace callback rate is positive. */
  callbackBurstPerNamespace: number | undefined;
  retryPolicyFile: string | undefined;
  circuitBreakerSettingsFile: string | undefined;
}

export interface ExtensionModuleConfig {
  workerController: string[];
  archival: string[];
  chasm: string[];
}

export interface ServerConfig {
  serviceRole: ServiceRole;
  roles: ServerRoles;
  frontendAddress: string;
  adminAddress: string;
  persistence: PersistenceConfig;
  visibility: VisibilityConfig;
  testService: { enabled: boolean; resetTimeSkippingOnStart: boolean };
  matching: MatchingConfig;
  history: HistoryConfig;
  cluster: ClusterConfig;
  http: HttpIngressConfig;
  nexus: NexusConfig;
  replicationAuth: ReplicationAuthConfig | undefined;
  /** The GET /healthz listener for this role (the Matching role has its own host and port settings). */
  health: { host: string; port: number };
  versionCheckDisabled: boolean;
  shutdownTimeoutMs: number;
  dynamicConfigFilePath: string | undefined;
  extensionModules: ExtensionModuleConfig;
}

function moduleList(value: string | undefined): string[] {
  return (value ?? '').split(',').map(path => path.trim()).filter(Boolean);
}

/** Rejects the URL of an unsupported database, which would otherwise be used as a PostgreSQL connection string. */
function requireSqlDatabaseUrl(setting: string, url: string | undefined): void {
  const scheme = /^([a-z][a-z0-9+.-]*):\/\//i.exec(url ?? '')?.[1];
  if (scheme && !/^(?:postgres|postgresql|socket|mysql2?)$/i.test(scheme)) {
    throw new Error(`${setting} must be a PostgreSQL or MySQL connection string, not ${scheme}://`);
  }
}

function leaseDurationMs(env: Environment, setting: 'TEMPORAL_HISTORY_SHARD_LEASE_MS' | 'TEMPORAL_MATCHING_HOST_LEASE_MS'): number {
  const value = Number(env[setting] ?? 15_000);
  if (!Number.isSafeInteger(value) || value < 3_000) {
    throw new Error(`${setting} must be an integer of at least 3000`);
  }
  return value;
}

/** Reads and validates the server settings; throws on the first invalid value. */
export function parseServerConfig(env: Environment, host: HostIdentity = processHostIdentity()): ServerConfig {
  const parseBooleanSetting = (setting: string, fallback: boolean): boolean => envBoolean(setting, fallback, env);
  const parsePositiveSetting = (setting: string, fallback: number): number =>
    envInteger(setting, fallback, { min: 1 }, env);

  const address = env.TEMPORAL_ADDRESS ?? '127.0.0.1:7233';
  const databasePath = env.TEMPORAL_DATABASE ?? './temporal.sqlite';
  const databaseUrl = env.TEMPORAL_DATABASE_URL?.trim();
  const inferredPersistenceDriver = /^mysql2?:\/\//i.test(databaseUrl ?? '')
    ? 'mysql' : databaseUrl ? 'postgres' : 'sqlite';
  const persistenceDriver = (env.TEMPORAL_PERSISTENCE_DRIVER ?? inferredPersistenceDriver).trim().toLowerCase();
  const cassandraHistoryShadowWriteEnabled = parseBooleanSetting('TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE', false);
  const visibilityDriver = (env.TEMPORAL_VISIBILITY_DRIVER ?? 'persistence').trim().toLowerCase();
  const externalVisibilityEnabled = visibilityDriver === 'elasticsearch' || visibilityDriver === 'opensearch';
  const visibilityUrl = env.TEMPORAL_VISIBILITY_URL?.trim();
  const visibilityIndex = env.TEMPORAL_VISIBILITY_INDEX?.trim() || 'temporal-visibility';
  const visibilityUsername = env.TEMPORAL_VISIBILITY_USERNAME?.trim();
  const visibilityPassword = env.TEMPORAL_VISIBILITY_PASSWORD;
  const visibilityToken = env.TEMPORAL_VISIBILITY_TOKEN?.trim();
  const visibilityRequestTimeoutMs = parsePositiveSetting('TEMPORAL_VISIBILITY_REQUEST_TIMEOUT_MS', 10_000);
  const visibilityMaxResponseBytes = envBytes(
    'TEMPORAL_VISIBILITY_MAX_RESPONSE_BYTES', 64 * 1024 * 1024, { min: 1, max: 1024 * 1024 * 1024 }, env,
  );
  const visibilityStoreName = externalVisibilityEnabled ? visibilityDriver : persistenceDriver;
  const visibilityProjectionTarget = externalVisibilityEnabled
    ? createHash('sha256').update(`${visibilityUrl ?? ''}\0${visibilityIndex}`).digest('hex')
    : 'default';
  const matchingDatabasePath = env.TEMPORAL_MATCHING_DATABASE ?? `${databasePath}.matching`;
  const matchingDatabaseUrl = env.TEMPORAL_MATCHING_DATABASE_URL?.trim();
  const inferredMatchingDriver = /^mysql2?:\/\//i.test(matchingDatabaseUrl ?? '')
    ? 'mysql'
    : matchingDatabaseUrl ? 'postgres' : 'sqlite';
  const matchingPersistenceDriver = (env.TEMPORAL_MATCHING_PERSISTENCE_DRIVER ??
    (persistenceDriver === 'cassandra' ? 'cassandra' : inferredMatchingDriver)).trim().toLowerCase();
  const serviceRole = (env.TEMPORAL_SERVICE_ROLE ?? 'all').trim().toLowerCase();
  const visibilityBackendRole = serviceRole === 'all' || serviceRole === 'history' || serviceRole === 'worker';
  const testServiceFlag = env.TEMPORAL_ENABLE_TEST_SERVICE?.trim().toLowerCase();
  if (testServiceFlag && testServiceFlag !== 'true' && testServiceFlag !== 'false') {
    throw new Error('TEMPORAL_ENABLE_TEST_SERVICE must be either true or false');
  }
  const enableTestService = testServiceFlag === 'true';
  const testServiceResetFlag = env.TEMPORAL_TEST_SERVICE_RESET_ON_START?.trim().toLowerCase();
  if (testServiceResetFlag && testServiceResetFlag !== 'true' && testServiceResetFlag !== 'false') {
    throw new Error('TEMPORAL_TEST_SERVICE_RESET_ON_START must be either true or false');
  }
  const resetTestServiceTimeSkippingOnStart = testServiceResetFlag === 'true' ||
    (!enableTestService || persistenceDriver === 'sqlite' && (serviceRole === 'all' || serviceRole === 'history'));
  if (!['all', 'api', 'history', 'matching', 'worker'].includes(serviceRole)) {
    throw new Error('TEMPORAL_SERVICE_ROLE must be one of: all, api, history, matching, worker');
  }
  if (!['sqlite', 'postgres', 'mysql', 'cassandra'].includes(persistenceDriver)) {
    throw new Error('TEMPORAL_PERSISTENCE_DRIVER must be sqlite, postgres, mysql, or cassandra');
  }
  if (cassandraHistoryShadowWriteEnabled && persistenceDriver !== 'postgres' && persistenceDriver !== 'mysql') {
    throw new Error('TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE requires TEMPORAL_PERSISTENCE_DRIVER=postgres or mysql');
  }
  if (cassandraHistoryShadowWriteEnabled && (serviceRole === 'api' || serviceRole === 'matching')) {
    throw new Error('TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE must be enabled on an all, history, or worker role');
  }
  if (!['persistence', 'elasticsearch', 'opensearch'].includes(visibilityDriver)) {
    throw new Error('TEMPORAL_VISIBILITY_DRIVER must be persistence, elasticsearch, or opensearch');
  }
  if (externalVisibilityEnabled && visibilityBackendRole && !visibilityUrl) {
    throw new Error(`TEMPORAL_VISIBILITY_URL is required when TEMPORAL_VISIBILITY_DRIVER=${visibilityDriver}`);
  }
  if (externalVisibilityEnabled && visibilityBackendRole && visibilityPassword !== undefined && !visibilityUsername) {
    throw new Error('TEMPORAL_VISIBILITY_PASSWORD requires TEMPORAL_VISIBILITY_USERNAME');
  }
  if (!['sqlite', 'postgres', 'mysql', 'cassandra'].includes(matchingPersistenceDriver)) {
    throw new Error('TEMPORAL_MATCHING_PERSISTENCE_DRIVER must be sqlite, postgres, mysql, or cassandra');
  }
  if (persistenceDriver === 'cassandra' && matchingPersistenceDriver !== 'cassandra') {
    throw new Error('Cassandra History persistence requires Cassandra Matching persistence');
  }
  if ((matchingPersistenceDriver === 'postgres' || matchingPersistenceDriver === 'mysql') && !matchingDatabaseUrl &&
    (serviceRole === 'matching' || serviceRole === 'all')) {
    throw new Error(`TEMPORAL_MATCHING_DATABASE_URL is required when TEMPORAL_MATCHING_PERSISTENCE_DRIVER=${matchingPersistenceDriver}`);
  }
  if (matchingPersistenceDriver !== 'postgres' && matchingPersistenceDriver !== 'mysql' && matchingDatabaseUrl) {
    throw new Error('TEMPORAL_MATCHING_DATABASE_URL requires a PostgreSQL or MySQL Matching driver');
  }
  if ((persistenceDriver === 'postgres' || persistenceDriver === 'mysql') && !databaseUrl && serviceRole !== 'api' && serviceRole !== 'matching') {
    throw new Error(`TEMPORAL_DATABASE_URL is required when TEMPORAL_PERSISTENCE_DRIVER=${persistenceDriver}`);
  }
  if (persistenceDriver === 'cassandra' && databaseUrl) {
    throw new Error('TEMPORAL_DATABASE_URL is not used by Cassandra; configure TEMPORAL_CASSANDRA_* instead');
  }
  if (databaseUrl && persistenceDriver === 'mysql' && !/^mysql2?:\/\//i.test(databaseUrl)) {
    throw new Error('TEMPORAL_DATABASE_URL must use mysql:// when TEMPORAL_PERSISTENCE_DRIVER=mysql');
  }
  if (databaseUrl && persistenceDriver === 'postgres' && /^mysql2?:\/\//i.test(databaseUrl)) {
    throw new Error('TEMPORAL_DATABASE_URL must use a PostgreSQL connection string when TEMPORAL_PERSISTENCE_DRIVER=postgres');
  }
  requireSqlDatabaseUrl('TEMPORAL_DATABASE_URL', databaseUrl);
  requireSqlDatabaseUrl('TEMPORAL_MATCHING_DATABASE_URL', matchingDatabaseUrl);
  if (matchingPersistenceDriver === 'sqlite' && (serviceRole === 'matching' || serviceRole === 'all') && !matchingDatabaseUrl &&
    resolve(databasePath) === resolve(matchingDatabasePath)) {
    throw new Error('TEMPORAL_MATCHING_DATABASE must be a separate SQLite file from TEMPORAL_DATABASE');
  }
  const runsFrontend = serviceRole === 'all' || serviceRole === 'api';
  const runsHistoryService = serviceRole === 'all' || serviceRole === 'history';
  const runsAdminService = serviceRole === 'all' || serviceRole === 'history';
  const runsMatching = serviceRole === 'all' || serviceRole === 'matching';
  const runsBackgroundProcessors = serviceRole === 'all' || serviceRole === 'worker';
  const runsHttpIngress = serviceRole === 'all' || serviceRole === 'api';
  const runsInternalHistoryApi = serviceRole === 'history' ||
    ((serviceRole === 'all' || serviceRole === 'worker') && persistenceDriver !== 'sqlite');
  const matchingAddress = env.TEMPORAL_MATCHING_ADDRESS ?? '127.0.0.1:7235';
  const matchingTarget = env.TEMPORAL_MATCHING_TARGET ?? (serviceRole === 'all' || serviceRole === 'matching'
    ? matchingAddress.replace(/^0\.0\.0\.0:/, '127.0.0.1:')
    : '127.0.0.1:7235');
  const matchingTargets = env.TEMPORAL_MATCHING_TARGETS;
  const matchingTargetAddresses = matchingTargets === undefined
    ? [matchingTarget]
    : matchingTargets.split(',').map(target => target.trim()).filter(Boolean);
  if (matchingTargetAddresses.length === 0) {
    throw new Error('TEMPORAL_MATCHING_TARGETS must contain at least one host:port address');
  }
  const matchingHostName = env.TEMPORAL_MATCHING_OWNER_HOSTNAME?.trim() || host.hostname();
  const matchingHostId = env.TEMPORAL_MATCHING_HOST_ID?.trim() ||
    host.hostname() + '-' + host.pid + '-' + host.randomUUID();
  const matchingServiceAdvertiseAddress = env.TEMPORAL_MATCHING_SERVICE_ADVERTISE_ADDRESS?.trim() ||
    matchingAddress.replace(/^0\.0\.0\.0:/, host.hostname() + ':');
  const matchingHostLeaseMs = leaseDurationMs(env, 'TEMPORAL_MATCHING_HOST_LEASE_MS');
  const historyAddress = env.TEMPORAL_HISTORY_ADDRESS ?? '127.0.0.1:7234';
  const historyTarget = env.TEMPORAL_HISTORY_TARGET ?? (serviceRole === 'all'
    ? historyAddress.replace(/^0\.0\.0\.0:/, '127.0.0.1:')
    : '127.0.0.1:7234');
  const historyServiceAddress = env.TEMPORAL_HISTORY_SERVICE_ADDRESS ?? '127.0.0.1:7236';
  const historyServiceTarget = env.TEMPORAL_HISTORY_SERVICE_TARGET ?? '127.0.0.1:7236';
  const historyServiceAdvertiseAddress = env.TEMPORAL_HISTORY_SERVICE_ADVERTISE_ADDRESS?.trim() ||
    historyServiceAddress.replace(/^0\.0\.0\.0:/, host.hostname() + ':');
  const adminAddress = env.TEMPORAL_ADMIN_ADDRESS ?? '127.0.0.1:7237';
  // The server loads the authorization provider and validates the gRPC bind addresses here
  // (see listener-security.ts); both run after this function returns.
  const localClusterName = (env.TEMPORAL_CLUSTER_NAME ?? 'typescript').trim();
  const initialFailoverVersion = Number(env.TEMPORAL_INITIAL_FAILOVER_VERSION ?? 1);
  const failoverVersionIncrement = Number(env.TEMPORAL_FAILOVER_VERSION_INCREMENT ?? 1);
  const historyShardCount = Number(env.TEMPORAL_HISTORY_SHARD_COUNT ?? DEFAULT_HISTORY_SHARD_COUNT);
  validateHistoryShardCount(historyShardCount);
  const historyShardLeaseMs = leaseDurationMs(env, 'TEMPORAL_HISTORY_SHARD_LEASE_MS');
  const workflowUpdateLimitProvider = workflowUpdateLimitProviderFromJson(env.TEMPORAL_WORKFLOW_UPDATE_LIMITS);
  const namespaceDeleteDelayMs = Number(env.TEMPORAL_NAMESPACE_DELETE_DELAY_MS ?? 0);
  // Settings read where they are used: a malformed one stops the server here rather than falling back later.
  validateRuntimeSettings(env);
  const localClusterAddress = env.TEMPORAL_CLUSTER_ADDRESS ?? address.replace(/^0\.0\.0\.0:/, '127.0.0.1:');
  const callbackHost = env.TEMPORAL_HTTP_HOST ?? '127.0.0.1';
  const callbackPort = envPort('TEMPORAL_HTTP_PORT', 7243, {}, env);
  const enableHttpApi = parseBooleanSetting('TEMPORAL_ENABLE_HTTP_API', true);
  const httpApiMaxRequestBytes = envBytes(
    'TEMPORAL_HTTP_API_MAX_REQUEST_BYTES', 10 * 1024 * 1024, { min: 1, max: 1024 * 1024 * 1024 }, env,
  );
  const httpMaxConcurrentRequests = envInteger(
    'TEMPORAL_HTTP_MAX_CONCURRENT_REQUESTS', 32, { min: 1, max: 1024 }, env,
  );
  const httpMaxInFlightBodyBytes = envBytes(
    'TEMPORAL_HTTP_MAX_IN_FLIGHT_BODY_BYTES', 512 * 1024 * 1024,
    { min: 1, max: 64 * 1024 * 1024 * 1024 }, env,
  );
  const httpApiRequestTimeoutMs = parsePositiveSetting('TEMPORAL_HTTP_API_REQUEST_TIMEOUT_MS', 10_000);
  const httpApiTrustProxyTls = parseBooleanSetting('TEMPORAL_HTTP_API_TRUST_PROXY', false);
  const httpApiTrustedProxies = (env.TEMPORAL_HTTP_API_TRUSTED_PROXIES ?? '')
    .split(',').map(value => value.trim()).filter(Boolean);
  const httpTlsCertificatePath = env.TEMPORAL_HTTP_TLS_CERT_FILE?.trim() ||
    env.TEMPORAL_GRPC_TLS_CERT_FILE?.trim() || undefined;
  const httpTlsPrivateKeyPath = env.TEMPORAL_HTTP_TLS_KEY_FILE?.trim() ||
    env.TEMPORAL_GRPC_TLS_KEY_FILE?.trim() || undefined;
  if (Boolean(httpTlsCertificatePath) !== Boolean(httpTlsPrivateKeyPath)) {
    throw new Error('TEMPORAL_HTTP_TLS_CERT_FILE and TEMPORAL_HTTP_TLS_KEY_FILE must be configured together');
  }
  const httpTlsEnabled = parseBooleanSetting('TEMPORAL_HTTP_TLS_ENABLED', Boolean(httpTlsCertificatePath));
  if (httpTlsEnabled && (!httpTlsCertificatePath || !httpTlsPrivateKeyPath)) {
    throw new Error('HTTP TLS requires a certificate and key from TEMPORAL_HTTP_TLS_CERT_FILE and TEMPORAL_HTTP_TLS_KEY_FILE');
  }
  // An explicit TEMPORAL_HTTP_API_TRUST_LOOPBACK applies to every HTTP route. Otherwise loopback peers are local
  // only without a same-host proxy and, for bearer-token routes (REST API, Nexus endpoints), without authorization.
  const httpTrustLoopbackSetting = env.TEMPORAL_HTTP_API_TRUST_LOOPBACK?.trim()
    ? envBoolean('TEMPORAL_HTTP_API_TRUST_LOOPBACK', false, env)
    : undefined;
  const nexusCallbackMaxRequestBytes = envBytes(
    'TEMPORAL_NEXUS_CALLBACK_MAX_REQUEST_BYTES', 1024 * 1024, { min: 1024, max: 1024 * 1024 * 1024 }, env,
  );
  const nexusCallbackMaxConcurrentRequests = envInteger(
    'TEMPORAL_NEXUS_CALLBACK_MAX_CONCURRENT_REQUESTS', 64, { min: 1, max: 1024 }, env,
  );
  const nexusCallbackRatePerNamespace = envInteger(
    'TEMPORAL_NEXUS_CALLBACK_RPS_PER_NAMESPACE', 100, { min: 0, max: 1_000_000 }, env,
  );
  const nexusCallbackBurstPerNamespace = nexusCallbackRatePerNamespace > 0
    ? envInteger('TEMPORAL_NEXUS_CALLBACK_BURST_PER_NAMESPACE', nexusCallbackRatePerNamespace * 2,
      { min: 1, max: 10_000_000 }, env)
    : undefined;
  const replicationAuthConfig = replicationAuthConfigFromEnvironment(replicationMaxRequestBytes, env, { localClusterName });
  const versionCheckDisabled = envBoolean('TEMPORAL_VERSION_CHECK_DISABLED', false, env);
  const shutdownTimeoutMs = envDuration('TEMPORAL_SHUTDOWN_TIMEOUT', 30_000, { min: 1_000, max: 10 * 60_000 }, env);
  const healthHost = env.TEMPORAL_HEALTH_HOST ?? '127.0.0.1';
  const healthPort = envPort('TEMPORAL_HEALTH_PORT', 7260, {}, env);
  const matchingHealthHost = env.TEMPORAL_MATCHING_HEALTH_HOST ?? healthHost;
  const matchingHealthPort = envPort('TEMPORAL_MATCHING_HEALTH_PORT', 7261, {}, env);
  const serviceHealthHost = serviceRole === 'matching' ? matchingHealthHost : healthHost;
  const serviceHealthPort = serviceRole === 'matching' ? matchingHealthPort : healthPort;
  const runsServiceHealth = serviceRole === 'all' || serviceRole === 'history' || serviceRole === 'matching' ||
    (serviceRole === 'worker' && persistenceDriver !== 'sqlite');
  const localClusterHttpAddress = env.TEMPORAL_CLUSTER_HTTP_ADDRESS ?? `${httpTlsEnabled ? 'https' : 'http'}://127.0.0.1:${callbackPort}`;

  if (!Number.isSafeInteger(initialFailoverVersion) || initialFailoverVersion < 1) {
    throw new Error('TEMPORAL_INITIAL_FAILOVER_VERSION must be a positive safe integer');
  }
  if (!localClusterName) throw new Error('TEMPORAL_CLUSTER_NAME must not be empty');
  if (!Number.isSafeInteger(failoverVersionIncrement) || failoverVersionIncrement < 1) {
    throw new Error('TEMPORAL_FAILOVER_VERSION_INCREMENT must be a positive safe integer');
  }
  if (!Number.isSafeInteger(namespaceDeleteDelayMs) || namespaceDeleteDelayMs < 0) {
    throw new Error('TEMPORAL_NAMESPACE_DELETE_DELAY_MS must be a non-negative safe integer');
  }

  return {
    serviceRole: serviceRole as ServiceRole,
    roles: {
      runsFrontend,
      runsHistoryService,
      runsAdminService,
      runsMatching,
      runsBackgroundProcessors,
      runsHttpIngress,
      runsInternalHistoryApi,
      runsServiceHealth,
    },
    frontendAddress: address,
    adminAddress,
    persistence: {
      driver: persistenceDriver as PersistenceDriver,
      databasePath,
      databaseUrl,
      cassandraHistoryShadowWriteEnabled,
      matchingDriver: matchingPersistenceDriver as PersistenceDriver,
      matchingDatabasePath,
      matchingDatabaseUrl,
    },
    visibility: {
      driver: visibilityDriver as VisibilityDriver,
      externalEnabled: externalVisibilityEnabled,
      url: visibilityUrl,
      index: visibilityIndex,
      username: visibilityUsername,
      password: visibilityPassword,
      token: visibilityToken,
      requestTimeoutMs: visibilityRequestTimeoutMs,
      maxResponseBytes: visibilityMaxResponseBytes,
      storeName: visibilityStoreName,
      projectionTarget: visibilityProjectionTarget,
    },
    testService: { enabled: enableTestService, resetTimeSkippingOnStart: resetTestServiceTimeSkippingOnStart },
    matching: {
      address: matchingAddress,
      targetAddresses: matchingTargetAddresses,
      hostName: matchingHostName,
      hostId: matchingHostId,
      advertiseAddress: matchingServiceAdvertiseAddress,
      hostLeaseMs: matchingHostLeaseMs,
    },
    history: {
      address: historyAddress,
      target: historyTarget,
      serviceAddress: historyServiceAddress,
      serviceTarget: historyServiceTarget,
      serviceAdvertiseAddress: historyServiceAdvertiseAddress,
      shardCount: historyShardCount,
      shardLeaseMs: historyShardLeaseMs,
      workflowUpdateLimitProvider,
      singleSessionWorkers: envBoolean('TEMPORAL_ENABLE_SINGLE_SESSION_WORKERS', false, env),
      multiSessionWorkers: envBoolean('TEMPORAL_ENABLE_MULTI_SESSION_WORKERS', false, env),
    },
    cluster: {
      name: localClusterName,
      clusterId: env.TEMPORAL_CLUSTER_ID ?? `temporal-${localClusterName}`,
      initialFailoverVersion,
      failoverVersionIncrement,
      address: localClusterAddress,
      httpAddress: localClusterHttpAddress,
      namespaceDeleteDelayMs,
      regionId: env.TEMPORAL_REGION_ID ?? '',
      defaultNamespaceName: env.TEMPORAL_DEFAULT_NAMESPACE ?? 'default',
    },
    http: {
      host: callbackHost,
      port: callbackPort,
      enableApi: enableHttpApi,
      apiMaxRequestBytes: httpApiMaxRequestBytes,
      maxConcurrentRequests: httpMaxConcurrentRequests,
      maxInFlightBodyBytes: httpMaxInFlightBodyBytes,
      apiRequestTimeoutMs: httpApiRequestTimeoutMs,
      trustProxyTls: httpApiTrustProxyTls,
      trustedProxies: httpApiTrustedProxies,
      tlsCertificatePath: httpTlsCertificatePath,
      tlsPrivateKeyPath: httpTlsPrivateKeyPath,
      tlsEnabled: httpTlsEnabled,
      trustLoopback: httpTrustLoopbackSetting,
    },
    nexus: {
      callbackUrl: env.TEMPORAL_NEXUS_CALLBACK_URL ?? localClusterHttpAddress,
      callbackMaxRequestBytes: nexusCallbackMaxRequestBytes,
      callbackMaxConcurrentRequests: nexusCallbackMaxConcurrentRequests,
      callbackRatePerNamespace: nexusCallbackRatePerNamespace,
      callbackBurstPerNamespace: nexusCallbackBurstPerNamespace,
      retryPolicyFile: env.TEMPORAL_NEXUS_RETRY_POLICY_FILE?.trim(),
      circuitBreakerSettingsFile: env.TEMPORAL_NEXUS_CIRCUIT_BREAKER_SETTINGS_FILE?.trim(),
    },
    replicationAuth: replicationAuthConfig,
    health: { host: serviceHealthHost, port: serviceHealthPort },
    versionCheckDisabled,
    shutdownTimeoutMs,
    dynamicConfigFilePath: env.TEMPORAL_DYNAMIC_CONFIG_FILE_PATH?.trim(),
    extensionModules: {
      workerController: moduleList(env.TEMPORAL_WORKER_CONTROLLER_MODULES),
      archival: moduleList(env.TEMPORAL_ARCHIVAL_MODULES),
      chasm: moduleList(env.TEMPORAL_CHASM_MODULES),
    },
  };
}
