/**
 * Opens the History and Matching stores for this role and prepares the data every History host expects.
 *
 * `cassandra-driver` is an optional dependency, so the Cassandra modules are loaded with `import()` only when the
 * configuration uses Cassandra (`loadCassandraPersistence`). A SQLite, PostgreSQL, or MySQL server starts without it.
 */
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../history/workflow-task-completion-pagination.js';
import { randomUUID } from 'node:crypto';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../persistence/sqlite-store.js';
import { instrumentStoreLatency } from '../persistence/store-latency.js';
import { signalStoreWrites, StoreWriteSignal } from '../persistence/store-write-signal.js';
import { PostgresHistoryExecutionStore } from '../persistence/postgres-history-execution-store.js';
import { connectMySqlHistoryExecutionStore } from '../persistence/mysql-history-execution-store.js';
import { ElasticsearchVisibilityStore } from '../persistence/elasticsearch-visibility-store.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import type { CassandraConnection } from '../persistence/cassandra.js';
import type { CassandraHistoryStore } from '../persistence/cassandra-history.js';
import type { CassandraPrimaryHistoryRuntime } from '../persistence/cassandra-primary-history-runtime.js';
import { importOptionalPackage } from '../optional-package.js';
import { asyncifyMatchingTaskStore, type AsyncMatchingTaskStore } from '../matching/matching-task-store.js';
import { SQLiteMatchingTaskStore } from '../matching/sqlite-matching-task-store.js';
import { PostgresMatchingTaskStore } from '../matching/postgres-matching-task-store.js';
import { connectMySqlMatchingTaskStore } from '../matching/mysql-matching-task-store.js';
import type { CassandraMatchingTaskStore } from '../matching/cassandra-matching-task-store.js';
import { HistoryShardRequestRouter } from '../transport/history-shard-router.js';
import type { ServerConfig } from './config.js';
import type { RegisterStartupCleanup } from './startup-resources.js';

/**
 * Loads the Cassandra persistence modules. They need the optional package cassandra-driver; without it this fails with
 * a MissingOptionalPackageError naming the package, and startup stops there.
 */
export async function loadCassandraPersistence() {
  return importOptionalPackage(async () => {
    const [connection, historyStore, primaryRuntime, matchingStore] = await Promise.all([
      import('../persistence/cassandra.js'),
      import('../persistence/cassandra-history.js'),
      import('../persistence/cassandra-primary-history-runtime.js'),
      import('../matching/cassandra-matching-task-store.js'),
    ]);
    return {
      CassandraConnection: connection.CassandraConnection,
      cassandraConnectionConfigFromEnvironment: connection.cassandraConnectionConfigFromEnvironment,
      CassandraHistoryStore: historyStore.CassandraHistoryStore,
      CassandraPrimaryHistoryRuntime: primaryRuntime.CassandraPrimaryHistoryRuntime,
      CassandraMatchingTaskStore: matchingStore.CassandraMatchingTaskStore,
    };
  }, 'cassandra-driver', 'Cassandra persistence');
}

export interface HistoryPersistence {
  /** The History store every service uses, timed for temporal_persistence_latency_seconds; absent on API and Matching roles. */
  asyncStore: NativeAsyncEventStore | undefined;
  /** Notified after `asyncStore` calls that may have queued Matching tasks, to wake the outbox processor. */
  storeWrites: StoreWriteSignal;
  /** The uninstrumented Cassandra runtime, for the Cassandra-only outbox and Matching reader calls. */
  cassandraPrimaryStore: CassandraPrimaryHistoryRuntime | undefined;
  /** The Cassandra projection target of SQL History shadow writes. */
  cassandraHistoryStore: CassandraHistoryStore | undefined;
  cassandraHistoryConnection: CassandraConnection | undefined;
}

/**
 * Connects the History store for the configured driver. The per-namespace limit providers are set on the concrete
 * store before it is wrapped, so the asyncified and latency-instrumented store sees them from its first call.
 */
export async function openHistoryPersistence(
  config: ServerConfig,
  dynamicConfig: WorkflowTaskCompletionPaginationConfigProvider,
  prometheusMetrics: PrometheusRpcMetrics,
  registerCleanup?: RegisterStartupCleanup,
): Promise<HistoryPersistence> {
  const { serviceRole, persistence, visibility, cluster, history, roles } = config;
  const matchingTaskOutboxMode = serviceRole === 'history' || serviceRole === 'all'
    ? 'enabled' : 'leave';
  const workflowVisibilityOutboxMode: 'enabled' | 'disabled' = visibility.externalEnabled ? 'enabled' : 'disabled';
  const sqliteStore = serviceRole === 'api' || serviceRole === 'matching' || persistence.driver !== 'sqlite'
    ? undefined
    : new SQLiteEventStore(persistence.databasePath, cluster.name, cluster.initialFailoverVersion,
      cluster.failoverVersionIncrement, matchingTaskOutboxMode, history.shardCount,
      undefined, undefined, workflowVisibilityOutboxMode, visibility.projectionTarget);
  if (sqliteStore) registerCleanup?.(() => sqliteStore.close());
  const usesCassandraPrimary = persistence.driver === 'cassandra' && serviceRole !== 'api' && serviceRole !== 'matching';
  const cassandra = persistence.cassandraHistoryShadowWriteEnabled || usesCassandraPrimary
    ? await loadCassandraPersistence()
    : undefined;
  const cassandraHistoryConnection = cassandra && persistence.cassandraHistoryShadowWriteEnabled
    ? await cassandra.CassandraConnection.connect(cassandra.cassandraConnectionConfigFromEnvironment(),
      { initializeHistorySchema: true })
    : undefined;
  if (cassandraHistoryConnection) registerCleanup?.(() => cassandraHistoryConnection.close());
  const cassandraHistoryStore = cassandra && cassandraHistoryConnection
    ? new cassandra.CassandraHistoryStore(cassandraHistoryConnection)
    : undefined;
  const cassandraPrimaryStore = cassandra && usesCassandraPrimary
    ? await cassandra.CassandraPrimaryHistoryRuntime.connect(cassandra.cassandraConnectionConfigFromEnvironment(), {
      coordinator: {
        historyShardCount: history.shardCount,
        serviceAddress: history.serviceAdvertiseAddress,
        backgroundProcessor: roles.runsBackgroundProcessors,
      },
      namespaces: { localClusterName: cluster.name, initialFailoverVersion: cluster.initialFailoverVersion },
      failoverVersionIncrement: cluster.failoverVersionIncrement,
    })
    : undefined;
  if (cassandraPrimaryStore) registerCleanup?.(() => cassandraPrimaryStore.close());
  let sqlStore: PostgresHistoryExecutionStore | undefined;
  if (serviceRole !== 'api' && serviceRole !== 'matching' &&
    (persistence.driver === 'postgres' || persistence.driver === 'mysql')) {
    const sqlStoreOptions = {
      localClusterName: cluster.name,
      initialFailoverVersion: cluster.initialFailoverVersion,
      failoverVersionIncrement: cluster.failoverVersionIncrement,
      historyShardCount: history.shardCount,
      matchingTaskOutboxMode: 'enabled' as const,
      workflowVisibilityOutboxMode,
      workflowVisibilityOutboxTarget: visibility.projectionTarget,
      backgroundProcessor: roles.runsBackgroundProcessors,
      ...(roles.runsInternalHistoryApi ? { historyServiceAddress: history.serviceAdvertiseAddress } : {}),
      ...(cassandraHistoryStore ? { cassandraHistoryStore } : {}),
    };
    try {
      sqlStore = persistence.driver === 'postgres'
        ? await PostgresHistoryExecutionStore.connect(persistence.databaseUrl!, sqlStoreOptions)
        : await connectMySqlHistoryExecutionStore(persistence.databaseUrl!, sqlStoreOptions);
      if (sqlStore) {
        const openedStore = sqlStore;
        registerCleanup?.(() => openedStore.close());
      }
    } catch (error) {
      if (!registerCleanup) await cassandraHistoryConnection?.close();
      throw error;
    }
  }
  const workflowHistoryLimitsProvider = (namespaceName: string) =>
    dynamicConfig.historyLimitsForNamespace(namespaceName);
  const searchAttributeValueSizeLimitProvider = (namespaceName: string) =>
    dynamicConfig.searchAttributeValidationLimitsForNamespace(namespaceName).valueSizeBytes;
  const autoResetPointsLimitProvider = (namespaceName: string) =>
    dynamicConfig.maxAutoResetPointsForNamespace(namespaceName);
  sqliteStore?.setWorkflowHistoryLimitsProvider(workflowHistoryLimitsProvider);
  sqlStore?.setWorkflowHistoryLimitsProvider(workflowHistoryLimitsProvider);
  cassandraPrimaryStore?.setSearchAttributeValueSizeLimitProvider(searchAttributeValueSizeLimitProvider);
  sqliteStore?.setSearchAttributeValueSizeLimitProvider(searchAttributeValueSizeLimitProvider);
  sqlStore?.setSearchAttributeValueSizeLimitProvider(searchAttributeValueSizeLimitProvider);
  cassandraPrimaryStore?.setAutoResetPointsLimitProvider(autoResetPointsLimitProvider);
  sqliteStore?.setAutoResetPointsLimitProvider(autoResetPointsLimitProvider);
  sqlStore?.setAutoResetPointsLimitProvider(autoResetPointsLimitProvider);
  const uninstrumentedAsyncStore: NativeAsyncEventStore | undefined = sqliteStore
    ? asyncifySQLiteEventStore(sqliteStore)
    : sqlStore ?? cassandraPrimaryStore;
  // Times every History store call for temporal_persistence_latency_seconds (docs/operations.md).
  const instrumentedAsyncStore = uninstrumentedAsyncStore && instrumentStoreLatency(uninstrumentedAsyncStore,
    (operation, seconds, failed) => prometheusMetrics.recordPersistenceOperation(operation, seconds, failed));
  // Wakes the Matching task outbox processor after writes that may have queued tasks (store-write-signal.ts).
  const storeWrites = new StoreWriteSignal();
  const asyncStore = instrumentedAsyncStore && signalStoreWrites(instrumentedAsyncStore, storeWrites);
  await asyncStore?.setCustomSearchAttributesClusterScoped(visibility.externalEnabled);
  return { asyncStore, storeWrites, cassandraPrimaryStore, cassandraHistoryStore, cassandraHistoryConnection };
}

export interface HistoryData {
  /** Routes internal History API calls to the host that owns each shard (non-SQLite internal History API only). */
  historyShardRouter: HistoryShardRequestRouter | undefined;
  /** Elasticsearch or OpenSearch visibility, initialized; absent for persistence visibility. */
  externalVisibilityStore: ElasticsearchVisibilityStore | undefined;
}

/** Creates the shard router, ensures the default namespace exists, and initializes external visibility. */
export async function prepareHistoryData(
  config: ServerConfig,
  asyncStore: NativeAsyncEventStore | undefined,
  prometheusMetrics: PrometheusRpcMetrics,
  registerCleanup?: RegisterStartupCleanup,
): Promise<HistoryData> {
  const { visibility } = config;
  const historyShardRouter = config.persistence.driver !== 'sqlite' && config.roles.runsInternalHistoryApi && asyncStore
    ? new HistoryShardRequestRouter(asyncStore)
    : undefined;
  if (historyShardRouter) registerCleanup?.(() => historyShardRouter.close());
  await asyncStore?.ensureNamespace({
    // Cassandra stores namespace IDs as UUIDs. Other drivers retain the established `default` ID.
    id: config.persistence.driver === 'cassandra' ? randomUUID() : 'default',
    name: config.cluster.defaultNamespaceName,
    description: 'Default namespace',
    ownerEmail: '',
    retentionSeconds: 60 * 60 * 24,
    createdAt: Date.now(),
  });
  const uninstrumentedExternalVisibilityStore = visibility.externalEnabled && asyncStore
    ? new ElasticsearchVisibilityStore({
      url: visibility.url!,
      index: visibility.index,
      ...(visibility.username ? {
        username: visibility.username,
        ...(visibility.password === undefined ? {} : { password: visibility.password }),
      } : {}),
      ...(visibility.token ? { token: visibility.token } : {}),
      requestTimeoutMs: visibility.requestTimeoutMs,
      maxResponseBytes: visibility.maxResponseBytes,
    })
    : undefined;
  const externalVisibilityStore = uninstrumentedExternalVisibilityStore && instrumentStoreLatency(
    uninstrumentedExternalVisibilityStore,
    (operation, seconds, failed) => prometheusMetrics.recordVisibilityPersistenceOperation(operation, seconds, failed),
  );
  await externalVisibilityStore?.initialize();
  return { historyShardRouter, externalVisibilityStore };
}

export interface MatchingPersistence {
  /** The Matching task store, asyncified for SQLite; present on the Matching and all roles. */
  matchingTaskQueue: AsyncMatchingTaskStore | undefined;
  /** Lets Cassandra History read Matching task starts when this process has no Cassandra Matching store. */
  cassandraMatchingTaskReader: CassandraMatchingTaskStore | undefined;
}

/** Connects the Matching task store and gives Cassandra History its Matching task start reader. */
export async function openMatchingPersistence(
  config: ServerConfig,
  cassandraPrimaryStore: CassandraPrimaryHistoryRuntime | undefined,
  prometheusMetrics: PrometheusRpcMetrics,
  registerCleanup?: RegisterStartupCleanup,
): Promise<MatchingPersistence> {
  const { serviceRole, persistence, matching } = config;
  const historyShardCount = config.history.shardCount;
  const matchingHostOptions = {
    hostId: matching.hostId,
    hostName: matching.hostName,
    address: matching.advertiseAddress,
    leaseMs: matching.hostLeaseMs,
  };
  const runsMatching = serviceRole === 'matching' || serviceRole === 'all';
  const cassandra = cassandraPrimaryStore || (runsMatching && persistence.matchingDriver === 'cassandra')
    ? await loadCassandraPersistence()
    : undefined;
  const matchingTaskQueueStore = runsMatching
    ? cassandra && persistence.matchingDriver === 'cassandra'
      ? await cassandra.CassandraMatchingTaskStore.connect(
        cassandra.cassandraConnectionConfigFromEnvironment(), historyShardCount, matchingHostOptions,
      )
      : persistence.matchingDriver === 'postgres'
        ? await PostgresMatchingTaskStore.connect(persistence.matchingDatabaseUrl!, historyShardCount, matchingHostOptions)
        : persistence.matchingDriver === 'mysql'
          ? await connectMySqlMatchingTaskStore(persistence.matchingDatabaseUrl!, historyShardCount, matchingHostOptions)
          : new SQLiteMatchingTaskStore(persistence.matchingDatabasePath, historyShardCount, {
            hostName: matching.hostName,
            address: matching.advertiseAddress,
          })
    : undefined;
  if (matchingTaskQueueStore) registerCleanup?.(() => matchingTaskQueueStore.close());
  const uninstrumentedCassandraMatchingTaskReader = cassandra && cassandraPrimaryStore &&
    !(matchingTaskQueueStore instanceof cassandra.CassandraMatchingTaskStore)
    ? await cassandra.CassandraMatchingTaskStore.connectReader(cassandra.cassandraConnectionConfigFromEnvironment(),
      historyShardCount)
    : undefined;
  if (uninstrumentedCassandraMatchingTaskReader) {
    registerCleanup?.(() => uninstrumentedCassandraMatchingTaskReader.close());
  }
  const instrumentedMatchingTaskQueueStore = matchingTaskQueueStore && instrumentStoreLatency(
    matchingTaskQueueStore,
    (operation, seconds, failed) => prometheusMetrics.recordMatchingPersistenceOperation(operation, seconds, failed),
  );
  const cassandraMatchingTaskReader = uninstrumentedCassandraMatchingTaskReader && instrumentStoreLatency(
    uninstrumentedCassandraMatchingTaskReader,
    (operation, seconds, failed) => prometheusMetrics.recordMatchingPersistenceOperation(operation, seconds, failed),
  );
  if (cassandra && cassandraPrimaryStore) {
    cassandraPrimaryStore.setMatchingTaskStartReader(
      matchingTaskQueueStore instanceof cassandra.CassandraMatchingTaskStore
        ? instrumentedMatchingTaskQueueStore as CassandraMatchingTaskStore
        : cassandraMatchingTaskReader,
    );
  }
  const matchingTaskQueue = instrumentedMatchingTaskQueueStore instanceof SQLiteMatchingTaskStore
    ? asyncifyMatchingTaskStore(instrumentedMatchingTaskQueueStore)
    : instrumentedMatchingTaskQueueStore;
  return { matchingTaskQueue, cassandraMatchingTaskReader };
}
