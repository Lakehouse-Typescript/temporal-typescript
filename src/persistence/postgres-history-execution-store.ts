/**
 * PostgreSQL (and MySQL, through the MySQL compatibility pool) implementation of
 * NativeAsyncEventStore for the History service. This file keeps the store's lifecycle (connect,
 * initialize, close), workflow start, reset, termination, reads and deletion, history appends, the
 * history change listener, and the transaction helpers that every component shares (insertEvents,
 * insertTasks, assertNamespaceCanProgress, withOwnedWorkflowTransaction). Every other operation is
 * implemented by a component in a postgres-history-*.ts module; the public methods here delegate to
 * it, so the class's public interface is unchanged.
 *
 * Invariants:
 * - Components are created once, in field initializers, and reach this store only through the live
 *   host built by createComponentHost; the host reads fields at call time, so values assigned later
 *   in the constructor or in initialize() are what components see.
 * - Writes to workflow-scoped rows run in an owned-shard transaction (the coordinator's
 *   withOwnedShardsTransaction, or the store's withOwnedWorkflowTransaction), which locks and
 *   renews the History shard row and fails with HistoryShardOwnershipLostError when this host no
 *   longer holds the lease.
 * - assertNamespaceCanProgress runs inside the caller's transaction and locks the namespace row
 *   (FOR SHARE, or FOR UPDATE when asked), so a namespace cannot be deleted, deactivated or failed
 *   over to another cluster while the write that checked it is in flight.
 * - History events and tasks are written with batched multi-row INSERTs sized by
 *   SQL_INSERT_BATCH_ROWS.
 * - Methods named *InsideTransaction never open, commit or roll back a transaction: they run on the
 *   caller's client inside a transaction the caller already opened and fenced.
 */
import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { Pool, type PoolClient } from 'pg';
import { validateBufferedWorkflowEventsPage } from './buffered-workflow-events.js';
import { postgresWorkflowHistoryReadVersion } from './relational-history-read-version.js';
import {
  type ActivityPauseRecord,
  type ActivityExecutionStateRecord,
  type BatchOperationRecord,
  type CallbackDeliveryRecord,
  type ChasmExecutionKey,
  type ChasmExecutionFilter,
  type ChasmExecutionListEntry,
  type ChasmExecutionPage,
  type ChasmExecutionPageCursor,
  type ChasmExecutionRecord,
  type ChasmNodeRecord,
  type ChasmTaskRecord,
  type ChasmTransitionCommit,
  type ChasmUpdateWithStartCommit,
  type ChasmUpdateWithStartCommitResult,
  type LeasedTask,
  type InboundTaskQueueUserDataReplicationOutboxRecord,
  type ReplicationOutboxClaimResult,
  type ReplicationOutboxRecord,
  type TaskQueueUserDataReplicationResult,
  NamespaceProgressStoppedError,
  WorkflowHistoryConflictError,
  WorkflowHistoryLimitExceededError,
  type MatchingTaskOutboxRecord,
  type WorkerVersioningProjectionOutboxRecord,
  type MatchingTaskKind,
  type MatchingTaskSnapshot,
  type TaskKind,
  type NexusEndpointRecord,
  type NamespaceRecord,
  type NamespaceRestoreRecord,
  type NewNamespace,
  type NewChasmExecution,
  type NewTask,
  type RemoteClusterRecord,
  type ScheduleRecord,
  type TaskQueuePollerRecord,
  type WorkflowKey,
  type WorkflowListCursor,
  type WorkflowListPage,
  type WorkflowShardWorkflowPage,
  type WorkflowUpdateAdmissionCursor,
  type WorkflowUpdateAdmissionPage,
  type WorkflowUpdateAdmissionRecord,
  type WorkflowRecord,
  type WorkflowStart,
  type WorkflowStatus,
  type WorkflowSignalAppendResult,
  type WorkflowSignalAppendMutation,
  type WorkflowReopenMutation,
  type WorkflowRequestDeduplication,
  type WorkflowVersioningTransitionUpdate,
  type TaskStartInfo,
  type TaskStateRecord,
  type WorkerBuildIdPollerRecord,
  type WorkerDeploymentPollerRecord,
  type WorkerDeploymentRecord,
  type WorkerDeploymentVersionRecord,
  type WorkerHeartbeatRecord,
  type WorkerHeartbeatGroupRecord,
  type WorkflowFilter,
  type WorkflowRuleRecord,
  type WorkflowRuleListCursor,
  type WorkflowRuleExpirationUpdate,
} from '../domain.js';
import {
  activityOutcomeAttributes,
  assertBufferedHistoryPosition,
  assertHistoryEventVersionsNonDecreasing,
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  historyEvent,
  historyEventId,
  historyEventsForWorkflowStart,
  historyEventType,
  historyEventVersion,
  historyEventVersionNumber,
  historyEventWithId,
  historyEventsWithIds,
  historyEventWithVersion,
  historyVersionHistoryItems,
  isWorkflowTaskBufferableHistoryBatch,
  workflowHistoryClosesExecution,
} from '../history/events.js';
import {
  DEFAULT_MAX_AUTO_RESET_POINTS,
  DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  type AutoResetPointsLimitProvider,
  type SearchAttributeValueSizeLimitProvider,
} from '../history/workflow-versioning-search-attributes.js';
import {
  hasWorkflowUpdateHistoryEvent,
  WorkflowHistoryChangeNotifier,
  WorkflowStateChangeNotifier,
} from '../history/workflow-history-change-notifier.js';
import {
  defaultWorkflowHistoryLimits,
  logWorkflowHistoryLimitWarning,
  workflowHistoryLimitExceeded,
  type WorkflowHistoryLimitsProvider,
} from '../history/workflow-history-limits.js';
import {
  DEFAULT_HISTORY_SHARD_COUNT,
  validateHistoryShardCount,
  workflowHistoryShardId,
} from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { createPostgresPool, withPostgresTransaction } from './postgres.js';
import { PostgresHistoryShardCoordinator } from './postgres-history-shards.js';
import type { CassandraHistoryStore } from './cassandra-history.js';
import type {
  ActivityHeartbeatRecord,
  AsyncStartedEventFactory,
  AsyncTaskEligibility,
  AsyncTaskLeaseDuration,
  BackgroundQueueDepths,
  WorkflowHistoryBatch,
  WorkflowVersionHistories,
  CassandraHistoryOutboxBatchResult,
  BatchOperationCreationResult,
  BatchOperationListPage,
  BatchOperationListPosition,
  WorkerDeploymentListCursor,
  WorkerDeploymentListPage,
  WorkflowRuleCreationResult,
  WorkflowRuleListPage,
  WorkflowRuleListPosition,
  LeasedTaskStartResult,
  NativeAsyncEventStore,
  HistoryTaskRefreshOptions,
  TaskInvalidation,
  TaskInvalidations,
  StickyWorkflowTaskFallbackResult,
  TaskQueueConfigRecord,
  TaskQueueStatsRecord,
  WorkerConfigRecord,
  WorkflowStickyQueueUpdate,
  WorkerVersioningRulesRecord,
  WorkflowQueryRecord,
  WorkflowQueryEnqueueResult,
  WorkflowQueryTaskCreation,
  TestServiceTimeSkippingState,
  TestServiceSleepRegistration,
  HistoryShardInfo,
  HistoryTaskQuery,
  HistoryTaskQueueQuery,
  HistoryTaskQueueRecord,
  HistoryTaskRecord,
  HistoryTaskRemovalQuery,
  FrontendHostLease,
  ClusterServiceMember,
  CompleteSpeculativeWorkflowTaskOptions,
  CompleteTaskOptions,
} from './store.js';
import type { WorkflowVisibilityProjectionClaimResult } from './store.js';
import { isValidMatchingTaskFairnessWeight } from '../matching/matching-task-store.js';
import {
  workflowPriority,
  priorityValues,
  workflowTimeSkippingState,
  type WorkflowRow,
  workflowRecord,
  type TaskRow,
  matchingKinds,
  jsonValue,
  normalizeEventTimes,
} from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';
import { PostgresHistorySchema } from './postgres-history-schema.js';
import { PostgresNamespaceStore } from './postgres-history-namespaces.js';
import { PostgresRetentionStore } from './postgres-history-retention.js';
import { PostgresClusterMetadataStore } from './postgres-history-cluster-metadata.js';
import { PostgresScheduleStore } from './postgres-history-schedules.js';
import { PostgresBatchOperationStore } from './postgres-history-batch-operations.js';
import { PostgresNexusEndpointStore } from './postgres-history-nexus-endpoints.js';
import { PostgresWorkerDeploymentStore } from './postgres-history-worker-deployments.js';
import { PostgresWorkerMetadataStore } from './postgres-history-worker-metadata.js';
import { PostgresWorkerVersioningStore } from './postgres-history-worker-versioning.js';
import { PostgresWorkflowRuleStore } from './postgres-history-workflow-rules.js';
import { PostgresChasmStore } from './postgres-history-chasm.js';
import { PostgresTimeSkippingStore } from './postgres-history-time-skipping.js';
import { PostgresCassandraHistoryOutbox } from './postgres-history-cassandra-outbox.js';
import { PostgresActivityStateStore } from './postgres-history-activity-state.js';
import { PostgresWorkflowQueryStore } from './postgres-history-workflow-queries.js';
import { PostgresCallbackDeliveryStore } from './postgres-history-callbacks.js';
import { PostgresTaskQueueStore } from './postgres-history-task-queues.js';
import { PostgresWorkflowVisibilityStore } from './postgres-history-visibility.js';
import { PostgresArchivedWorkflowStore } from './postgres-history-archival.js';
import { PostgresReplicationStore } from './postgres-history-replication.js';
import { PostgresWorkflowUpdateAdmissionStore } from './postgres-history-update-admissions.js';
import { PostgresHistoryTaskAdminStore } from './postgres-history-task-admin.js';
import { PostgresTaskLifecycleStore } from './postgres-history-task-lifecycle.js';
import { completedWorkflowTaskStartedEventId } from './workflow-task-history.js';
import { workflowCloseRelationTasks } from './workflow-close-tasks.js';

export { CASSANDRA_HISTORY_OUTBOX_LEASE_MS } from './postgres-history-cassandra-outbox.js';
export { leasedTaskQueueMatches } from './postgres-history-task-lifecycle.js';

export interface PostgresHistoryExecutionStoreOptions {
  historyShardCount?: number;
  localClusterName?: string;
  initialFailoverVersion?: number;
  failoverVersionIncrement?: number;
  ownerId?: string;
  historyServiceAddress?: string;
  backgroundProcessor?: boolean;
  leaseMs?: number;
  debug?: boolean;
  poolSize?: number;
  ownsPool?: boolean;
  historyNotificationPool?: Pool;
  historyNotificationsSupported?: boolean;
  cassandraHistoryStore?: CassandraHistoryStore;
  matchingTaskOutboxMode?: 'enabled' | 'disabled';
  matchingTaskOutboxTriggers?: boolean;
  workflowVisibilityOutboxMode?: 'enabled' | 'disabled';
  workflowVisibilityOutboxTarget?: string;
  /**
   * Mixed into the schema fingerprint. A SQL dialect layer that rewrites DDL (the MySQL compatibility
   * layer) passes its own revision so that changes to its DDL translation re-run schema setup once.
   */
  schemaFingerprintSalt?: string;
}
/** Rows per multi-row INSERT; keeps statements far below the 65535 bind-parameter limit. */
const SQL_INSERT_BATCH_ROWS = 500;
const maximumHistoryPageFetchSize = 10_001;

/**
 * Relational History persistence stores workflow events, execution metadata,
 * durable tasks, and Matching snapshots through transaction-scoped operations.
 */
export class PostgresHistoryExecutionStore implements NativeAsyncEventStore {
  private readonly historyShardCount: number;
  private readonly localClusterName: string;
  private readonly initialFailoverVersion: number;
  private readonly failoverVersionIncrement: number;
  private readonly ownsPool: boolean;
  private readonly historyNotificationsSupported: boolean;
  private readonly matchingTaskOutboxEnabled: boolean;
  private readonly matchingTaskOutboxTriggersSupported: boolean;
  private readonly workflowVisibilityOutboxEnabled: boolean;
  private readonly workflowVisibilityOutboxTarget: string;
  private clusterSearchAttributesEnabled = false;
  private matchingTaskOutboxTriggersEnabled = false;
  private readonly schemaFingerprintSalt: string;
  private workflowHistoryLimitsProvider: WorkflowHistoryLimitsProvider = () => ({ ...defaultWorkflowHistoryLimits });
  private searchAttributeValueSizeLimitProvider: SearchAttributeValueSizeLimitProvider =
    () => DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES;
  private autoResetPointsLimitProvider: AutoResetPointsLimitProvider = () => DEFAULT_MAX_AUTO_RESET_POINTS;
  private readonly workflowHistoryChanges = new WorkflowHistoryChangeNotifier();
  private readonly workflowStateChanges = new WorkflowStateChangeNotifier();
  private readonly workflowUpdateChanges = new WorkflowHistoryChangeNotifier();
  private readonly historyNotificationPool: Pool | undefined;
  private readonly cassandraHistoryStore: CassandraHistoryStore | undefined;
  private historyNotificationClient: PoolClient | undefined;
  private historyNotificationReconnectTimer: ReturnType<typeof setTimeout> | undefined;
  private readonly coordinator: PostgresHistoryShardCoordinator;
  private started = false;
  private closed = false;
  private readonly componentHost: PostgresHistoryStoreHost = this.createComponentHost();
  private readonly schema = new PostgresHistorySchema(this.componentHost);
  private readonly namespaces = new PostgresNamespaceStore(this.componentHost);
  private readonly retention = new PostgresRetentionStore(this.componentHost);
  private readonly clusterMetadata = new PostgresClusterMetadataStore(this.componentHost);
  private readonly schedules = new PostgresScheduleStore(this.componentHost);
  private readonly batchOperations = new PostgresBatchOperationStore(this.componentHost);
  private readonly nexusEndpoints = new PostgresNexusEndpointStore(this.componentHost);
  private readonly workerDeployments = new PostgresWorkerDeploymentStore(this.componentHost);
  private readonly workerMetadata = new PostgresWorkerMetadataStore(this.componentHost);
  private readonly workerVersioning = new PostgresWorkerVersioningStore(this.componentHost);
  private readonly workflowRules = new PostgresWorkflowRuleStore(this.componentHost);
  private readonly chasm = new PostgresChasmStore(this.componentHost);
  private readonly timeSkipping = new PostgresTimeSkippingStore(this.componentHost);
  private readonly cassandraHistory = new PostgresCassandraHistoryOutbox(this.componentHost);
  private readonly activityState = new PostgresActivityStateStore(this.componentHost);
  private readonly workflowQueries = new PostgresWorkflowQueryStore(this.componentHost);
  private readonly callbacks = new PostgresCallbackDeliveryStore(this.componentHost);
  private readonly taskQueues = new PostgresTaskQueueStore(this.componentHost);
  private readonly visibility = new PostgresWorkflowVisibilityStore(this.componentHost);
  private readonly archival = new PostgresArchivedWorkflowStore(this.componentHost);
  private readonly replication = new PostgresReplicationStore(this.componentHost);
  private readonly updateAdmissions = new PostgresWorkflowUpdateAdmissionStore(this.componentHost);
  private readonly taskAdmin = new PostgresHistoryTaskAdminStore(this.componentHost);
  private readonly taskLifecycle = new PostgresTaskLifecycleStore(this.componentHost);

  setWorkflowHistoryLimitsProvider(provider: WorkflowHistoryLimitsProvider): void {
    this.workflowHistoryLimitsProvider = provider;
  }

  setSearchAttributeValueSizeLimitProvider(provider: SearchAttributeValueSizeLimitProvider): void {
    this.searchAttributeValueSizeLimitProvider = provider;
  }

  setAutoResetPointsLimitProvider(provider: AutoResetPointsLimitProvider): void {
    this.autoResetPointsLimitProvider = provider;
  }

  get customSearchAttributesAreClusterScoped(): boolean {
    return this.clusterSearchAttributesEnabled;
  }

  async setCustomSearchAttributesClusterScoped(enabled: boolean): Promise<void> {
    this.clusterSearchAttributesEnabled = enabled;
    if (enabled) {
      await withPostgresTransaction(this.pool, async client => {
      const rows = await client.query<{ namespace_id: string; attribute_name: string; indexed_value_type: number }>(
        `SELECT custom_search_attributes.namespace_id, attribute_name, indexed_value_type
          FROM custom_search_attributes JOIN namespaces ON namespaces.id = custom_search_attributes.namespace_id
          WHERE namespaces.state <> 3 ORDER BY custom_search_attributes.namespace_id, attribute_name`,
      );
      if (!rows.rowCount) return;
      const { attributes: current, conflictVersion } = await this.namespaces.clusterSearchAttributesInsideTransaction(client, true);
      const types = new Map<string, number | null>();
      for (const row of rows.rows) {
        const existing = types.get(row.attribute_name);
        if (existing === undefined) types.set(row.attribute_name, Number(row.indexed_value_type));
        else if (existing !== Number(row.indexed_value_type)) types.set(row.attribute_name, null);
      }
      const promoted = Object.fromEntries([...types]
        .filter(([name, type]) => type !== null && (current[name] === undefined || current[name] === type))
        .map(([name, type]) => [name, type as number]));
      const names = Object.keys(promoted);
      if (!names.length) return;
      const next = { ...current, ...promoted };
      if (names.some(name => current[name] === undefined)) {
        await this.namespaces.writeClusterSearchAttributesInsideTransaction(client, next, conflictVersion + 1);
      }
      const affected = await client.query<{ namespace_id: string }>(`SELECT DISTINCT custom_search_attributes.namespace_id
        FROM custom_search_attributes JOIN namespaces ON namespaces.id = custom_search_attributes.namespace_id
        WHERE namespaces.state <> 3 AND attribute_name = ANY($1::text[])`, [names]);
      await client.query(`DELETE FROM custom_search_attributes WHERE namespace_id IN
        (SELECT id FROM namespaces WHERE state <> 3) AND attribute_name = ANY($1::text[])`, [names]);
      for (const row of affected.rows) await this.replication.queueNamespaceReplicationInsideTransaction(client, row.namespace_id);
      });
      return;
    }
    await this.namespaces.restoreClusterSearchAttributesToNamespaces();
  }

  constructor(
    private readonly pool: Pool,
    options: PostgresHistoryExecutionStoreOptions = {},
  ) {
    this.historyShardCount = options.historyShardCount ?? DEFAULT_HISTORY_SHARD_COUNT;
    this.localClusterName = (options.localClusterName ?? process.env.TEMPORAL_CLUSTER_NAME ?? 'typescript').trim();
    this.initialFailoverVersion = options.initialFailoverVersion ?? Number(process.env.TEMPORAL_INITIAL_FAILOVER_VERSION ?? 1);
    this.failoverVersionIncrement = options.failoverVersionIncrement ?? Number(process.env.TEMPORAL_FAILOVER_VERSION_INCREMENT ?? 1);
    this.ownsPool = options.ownsPool ?? false;
    this.historyNotificationPool = options.historyNotificationPool;
    this.cassandraHistoryStore = options.cassandraHistoryStore;
    this.historyNotificationsSupported = options.historyNotificationsSupported ?? true;
    this.matchingTaskOutboxEnabled = options.matchingTaskOutboxMode !== 'disabled';
    this.matchingTaskOutboxTriggersSupported = options.matchingTaskOutboxTriggers ?? true;
    this.workflowVisibilityOutboxEnabled = options.workflowVisibilityOutboxMode === 'enabled';
    this.workflowVisibilityOutboxTarget = options.workflowVisibilityOutboxTarget?.trim() || 'default';
    this.schemaFingerprintSalt = options.schemaFingerprintSalt ?? '';
    validateHistoryShardCount(this.historyShardCount);
    if (!this.localClusterName) throw new Error('TEMPORAL_CLUSTER_NAME must not be empty');
    if (!Number.isSafeInteger(this.initialFailoverVersion) || this.initialFailoverVersion < 1) {
      throw new Error('TEMPORAL_INITIAL_FAILOVER_VERSION must be a positive safe integer');
    }
    if (!Number.isSafeInteger(this.failoverVersionIncrement) || this.failoverVersionIncrement < 1) {
      throw new Error('TEMPORAL_FAILOVER_VERSION_INCREMENT must be a positive safe integer');
    }
    this.coordinator = new PostgresHistoryShardCoordinator(pool, {
      historyShardCount: this.historyShardCount,
      ownerId: options.ownerId ?? process.env.TEMPORAL_HISTORY_HOST_ID ?? `${hostname()}-${process.pid}-${randomUUID()}`,
      ...(options.historyServiceAddress === undefined ? {} : { serviceAddress: options.historyServiceAddress }),
      backgroundProcessor: options.backgroundProcessor ?? true,
      ...(options.leaseMs === undefined ? {} : { leaseMs: options.leaseMs }),
      ...(options.debug === undefined ? {} : { debug: options.debug }),
    });
  }

  static async connect(
    connectionString: string,
    options: PostgresHistoryExecutionStoreOptions = {},
  ): Promise<PostgresHistoryExecutionStore> {
    const poolSize = options.poolSize ?? Number(process.env.TEMPORAL_HISTORY_PG_POOL_SIZE ?? 10);
    if (!Number.isSafeInteger(poolSize) || poolSize < 1) {
      throw new Error('TEMPORAL_HISTORY_PG_POOL_SIZE must be a positive safe integer');
    }
    const pool = createPostgresPool({
      connectionString,
      maxConnections: poolSize,
      applicationName: 'temporal-typescript-history',
      onIdleClientError: error => console.error('Unexpected idle PostgreSQL History client error', error),
    });
    const historyNotificationPool = createPostgresPool({
      connectionString,
      maxConnections: 1,
      applicationName: 'temporal-typescript-history-listener',
      onIdleClientError: error => console.error('Unexpected PostgreSQL History listener error', error),
    });
    return PostgresHistoryExecutionStore.connectWithPool(pool, {
      ...options,
      ownsPool: true,
      historyNotificationPool,
    });
  }

  static async connectWithPool(
    pool: Pool,
    options: PostgresHistoryExecutionStoreOptions = {},
  ): Promise<PostgresHistoryExecutionStore> {
    let store: PostgresHistoryExecutionStore | undefined;
    try {
      store = new PostgresHistoryExecutionStore(pool, options);
      await store.initialize();
      return store;
    } catch (error) {
      if (store) await store.close();
      else {
        await options.historyNotificationPool?.end();
        if (options.ownsPool) await pool.end();
      }
      throw error;
    }
  }

  async initialize(): Promise<void> {
    if (this.closed) throw new Error('History execution store is closed');
    if (this.started) return;
    await this.coordinator.start();
    await this.schema.initializeSchema();
    await this.workerVersioning.initializeWorkerVersioningProjectionOutbox();
    if (this.workflowVisibilityOutboxEnabled) await this.visibility.initializeWorkflowVisibilityProjectionOutbox();
    this.started = true;
    if (this.historyNotificationsSupported && this.historyNotificationPool) {
      await this.startHistoryNotificationListener();
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.historyNotificationReconnectTimer) clearTimeout(this.historyNotificationReconnectTimer);
    this.historyNotificationReconnectTimer = undefined;
    const historyNotificationClient = this.historyNotificationClient;
    this.historyNotificationClient = undefined;
    historyNotificationClient?.release(true);
    try {
      await this.coordinator.close();
    } finally {
      await this.historyNotificationPool?.end();
      if (this.ownsPool) await this.pool.end();
    }
  }

  async isHistoryShardOwner(): Promise<boolean> {
    if (this.closed || !this.started) return false;
    return this.coordinator.ownsAllShards();
  }

  async isHistoryClusterLeader(): Promise<boolean> {
    if (this.closed || !this.started) return false;
    return this.coordinator.isClusterLeader();
  }

  async hasOwnedHistoryShards(): Promise<boolean> {
    if (this.closed || !this.started) return false;
    return this.coordinator.ownsAnyShard();
  }

  async ownsHistoryShard(shardId: number): Promise<boolean> {
    if (this.closed || !this.started) return false;
    return this.coordinator.ownsShard(shardId);
  }

  async listOwnedHistoryShardIds(): Promise<number[]> {
    if (this.closed || !this.started) return [];
    return this.coordinator.ownedShardIds();
  }

  async listOwnedHistoryShardRanges() {
    if (this.closed || !this.started) return [];
    return this.coordinator.ownedShardRanges();
  }

  async getHistoryShardOwnerAddress(shardId: number): Promise<string | undefined> {
    if (this.closed || !this.started) return undefined;
    return this.coordinator.getShardOwnerAddress(shardId);
  }

  getBackgroundQueueDepths(now: number): Promise<BackgroundQueueDepths> {
    return this.taskAdmin.getBackgroundQueueDepths(now);
  }

  processCassandraHistoryOutboxBatch(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<CassandraHistoryOutboxBatchResult> {
    return this.cassandraHistory.processCassandraHistoryOutboxBatch(now, leaseMs, limit);
  }

  getHistoryShardInfo(shardId: number): Promise<HistoryShardInfo | undefined> {
    return this.taskAdmin.getHistoryShardInfo(shardId);
  }

  listOpenWorkflowsByHistoryShard(
    shardId: number,
    pageSize: number,
    pageToken?: string,
  ): Promise<WorkflowShardWorkflowPage> {
    return this.taskAdmin.listOpenWorkflowsByHistoryShard(shardId, pageSize, pageToken);
  }

  listWorkflowUpdateAdmissions(
    shardId: number,
    pageSize: number,
    cursor?: WorkflowUpdateAdmissionCursor,
  ): Promise<WorkflowUpdateAdmissionPage> {
    return this.updateAdmissions.listWorkflowUpdateAdmissions(shardId, pageSize, cursor);
  }

  reconcileWorkflowUpdateAdmissions(
    key: WorkflowKey,
    expectedNextEventId: number,
    admissions: WorkflowUpdateAdmissionRecord[],
  ): Promise<boolean> {
    return this.updateAdmissions.reconcileWorkflowUpdateAdmissions(key, expectedNextEventId, admissions);
  }

  getWorkflowUpdateAdmissionIndexVersion(shardId: number): Promise<number> {
    return this.updateAdmissions.getWorkflowUpdateAdmissionIndexVersion(shardId);
  }

  prepareWorkflowUpdateRecoveryPage(shardId: number, pageSize: number) {
    return this.updateAdmissions.prepareWorkflowUpdateRecoveryPage(shardId, pageSize);
  }

  prepareEmptyWorkflowUpdateRecoveryShards(shardIds: readonly number[]) {
    return this.updateAdmissions.prepareEmptyWorkflowUpdateRecoveryShards(shardIds);
  }

  setWorkflowUpdateAdmissionIndexVersion(shardId: number, version: number): Promise<void> {
    return this.updateAdmissions.setWorkflowUpdateAdmissionIndexVersion(shardId, version);
  }

  listHistoryTasks(query: HistoryTaskQuery): Promise<HistoryTaskRecord[]> {
    return this.taskAdmin.listHistoryTasks(query);
  }

  listTaskQueueTasks(query: HistoryTaskQueueQuery): Promise<HistoryTaskQueueRecord[]> {
    return this.taskAdmin.listTaskQueueTasks(query);
  }

  removeHistoryTask(query: HistoryTaskRemovalQuery): Promise<boolean> {
    return this.taskAdmin.removeHistoryTask(query);
  }

  async healthCheck(): Promise<void> {
    this.assertStarted();
    await this.pool.query('SELECT 1');
    if (!await this.coordinator.ownsAnyShard()) {
      throw new Error('History host does not own an active History shard');
    }
  }

  ensureNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    return this.namespaces.ensureNamespace(input);
  }

  getNamespaceById(namespaceId: string): Promise<NamespaceRecord | undefined> {
    return this.namespaces.getNamespaceById(namespaceId);
  }

  getNamespaceByName(name: string): Promise<NamespaceRecord | undefined> {
    return this.namespaces.getNamespaceByName(name);
  }

  updateNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    return this.namespaces.updateNamespace(input);
  }

  softDeleteNamespace(namespaceId: string): Promise<boolean> {
    return this.namespaces.softDeleteNamespace(namespaceId);
  }

  restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): Promise<boolean> {
    return this.namespaces.restoreNamespace(namespaceId, restore, expectedRestore);
  }

  getNamespaceRestore(namespaceId: string): Promise<NamespaceRestoreRecord | undefined> {
    return this.namespaces.getNamespaceRestore(namespaceId);
  }

  updateNamespaceRestore(
    namespaceId: string,
    expectedRunId: string,
    restore: NamespaceRestoreRecord,
  ): Promise<boolean> {
    return this.namespaces.updateNamespaceRestore(namespaceId, expectedRunId, restore);
  }

  hasPendingNamespaceSnapshot(namespaceId: string): Promise<boolean> {
    return this.namespaces.hasPendingNamespaceSnapshot(namespaceId);
  }

  deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): Promise<boolean> {
    return this.namespaces.deleteNamespace(namespaceId, temporaryName, deleteDelayMs);
  }

  processDueNamespaceDeletions(now: number, limit: number): Promise<number> {
    return this.retention.processDueNamespaceDeletions(now, limit);
  }

  listDueNamespaceMatchingCleanups(now: number, limit: number): Promise<string[]> {
    return this.retention.listDueNamespaceMatchingCleanups(now, limit);
  }

  finalizeNamespaceDeletion(namespaceId: string, now: number): Promise<boolean> {
    return this.retention.finalizeNamespaceDeletion(namespaceId, now);
  }

  listDueWorkflowRetention(now: number, limit: number, afterKey?: WorkflowKey): Promise<WorkflowKey[]> {
    return this.retention.listDueWorkflowRetention(now, limit, afterKey);
  }

  processDueWorkflowRetention(
    now: number,
    limit: number,
    eligibleKeys?: WorkflowKey[],
  ): Promise<{
    deletedExecutionCount: number;
    expiredQueryIds: string[];
  }> {
    return this.retention.processDueWorkflowRetention(now, limit, eligibleKeys);
  }

  scheduleChasmRetentionDeletions(now: number, limit: number, taskTypeId: number): Promise<number> {
    return this.retention.scheduleChasmRetentionDeletions(now, limit, taskTypeId);
  }

  listNamespaces(): Promise<NamespaceRecord[]> {
    return this.namespaces.listNamespaces();
  }

  upsertFrontendHost(lease: FrontendHostLease): Promise<void> {
    return this.clusterMetadata.upsertFrontendHost(lease);
  }

  countActiveFrontendHosts(now: number): Promise<number> {
    return this.clusterMetadata.countActiveFrontendHosts(now);
  }

  removeFrontendHost(hostId: string): Promise<void> {
    return this.clusterMetadata.removeFrontendHost(hostId);
  }

  upsertClusterServiceMember(member: ClusterServiceMember): Promise<void> {
    return this.clusterMetadata.upsertClusterServiceMember(member);
  }

  listActiveClusterServiceMembers(now: number): Promise<ClusterServiceMember[]> {
    return this.clusterMetadata.listActiveClusterServiceMembers(now);
  }

  removeClusterServiceMember(hostId: string): Promise<void> {
    return this.clusterMetadata.removeClusterServiceMember(hostId);
  }

  getServerVersionInfo(): Promise<string | undefined> {
    return this.clusterMetadata.getServerVersionInfo();
  }

  setServerVersionInfo(versionInfoJson: string): Promise<boolean> {
    return this.clusterMetadata.setServerVersionInfo(versionInfoJson);
  }

  listCustomSearchAttributes(namespaceId: string): Promise<Record<string, number>> {
    return this.namespaces.listCustomSearchAttributes(namespaceId);
  }

  addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): Promise<boolean> {
    return this.namespaces.addCustomSearchAttributes(namespaceId, attributes, typeLimits);
  }

  removeCustomSearchAttributes(namespaceId: string, names: string[]): Promise<boolean> {
    return this.namespaces.removeCustomSearchAttributes(namespaceId, names);
  }

  createSchedule(schedule: ScheduleRecord): Promise<boolean> {
    return this.schedules.createSchedule(schedule);
  }

  getSchedule(namespaceId: string, scheduleId: string): Promise<ScheduleRecord | undefined> {
    return this.schedules.getSchedule(namespaceId, scheduleId);
  }

  listSchedules(namespaceId: string, pageSize: number, offset: number): Promise<ScheduleRecord[]> {
    return this.schedules.listSchedules(namespaceId, pageSize, offset);
  }

  listSchedulesAfter(namespaceId: string, pageSize: number, afterScheduleId?: string): Promise<ScheduleRecord[]> {
    return this.schedules.listSchedulesAfter(namespaceId, pageSize, afterScheduleId);
  }

  listSchedulesByPaused(
    namespaceId: string,
    paused: boolean,
    pageSize: number,
    offset: number,
  ): Promise<ScheduleRecord[]> {
    return this.schedules.listSchedulesByPaused(namespaceId, paused, pageSize, offset);
  }

  listSchedulesByPausedAfter(
    namespaceId: string,
    paused: boolean,
    pageSize: number,
    afterScheduleId?: string,
  ): Promise<ScheduleRecord[]> {
    return this.schedules.listSchedulesByPausedAfter(namespaceId, paused, pageSize, afterScheduleId);
  }

  countSchedules(namespaceId: string): Promise<number> {
    return this.schedules.countSchedules(namespaceId);
  }

  countSchedulesByPaused(namespaceId: string, paused: boolean): Promise<number> {
    return this.schedules.countSchedulesByPaused(namespaceId, paused);
  }

  updateSchedule(schedule: ScheduleRecord, expectedConflictToken: Uint8Array): Promise<boolean> {
    return this.schedules.updateSchedule(schedule, expectedConflictToken);
  }

  claimDueSchedules(now: number, pageSize: number): Promise<ScheduleRecord[]> {
    return this.schedules.claimDueSchedules(now, pageSize);
  }

  deleteSchedule(namespaceId: string, scheduleId: string, expectedConflictToken?: Uint8Array): Promise<boolean> {
    return this.schedules.deleteSchedule(namespaceId, scheduleId, expectedConflictToken);
  }

  createBatchOperation(operation: BatchOperationRecord, maxConcurrent?: number): Promise<BatchOperationCreationResult> {
    return this.batchOperations.createBatchOperation(operation, maxConcurrent);
  }

  getBatchOperation(namespaceId: string, jobId: string): Promise<BatchOperationRecord | undefined> {
    return this.batchOperations.getBatchOperation(namespaceId, jobId);
  }

  listBatchOperations(namespaceId: string, pageSize: number, offset: number): Promise<BatchOperationRecord[]> {
    return this.batchOperations.listBatchOperations(namespaceId, pageSize, offset);
  }

  listBatchOperationPage(
    namespaceId: string,
    pageSize: number,
    position: BatchOperationListPosition,
    isVisible: (requestData: Uint8Array) => boolean,
  ): Promise<BatchOperationListPage> {
    return this.batchOperations.listBatchOperationPage(namespaceId, pageSize, position, isVisible);
  }

  countBatchOperations(namespaceId: string): Promise<number> {
    return this.batchOperations.countBatchOperations(namespaceId);
  }

  claimDueBatchOperations(now: number, pageSize: number, leaseMs: number): Promise<BatchOperationRecord[]> {
    return this.batchOperations.claimDueBatchOperations(now, pageSize, leaseMs);
  }

  updateBatchOperation(operation: BatchOperationRecord, expectedState: number): Promise<boolean> {
    return this.batchOperations.updateBatchOperation(operation, expectedState);
  }

  createNexusEndpoint(endpoint: NexusEndpointRecord): Promise<boolean> {
    return this.nexusEndpoints.createNexusEndpoint(endpoint);
  }

  getNexusEndpoint(id: string): Promise<NexusEndpointRecord | undefined> {
    return this.nexusEndpoints.getNexusEndpoint(id);
  }

  getNexusEndpointByName(name: string): Promise<NexusEndpointRecord | undefined> {
    return this.nexusEndpoints.getNexusEndpointByName(name);
  }

  listNexusEndpoints(name: string, pageSize: number, offset: number): Promise<NexusEndpointRecord[]> {
    return this.nexusEndpoints.listNexusEndpoints(name, pageSize, offset);
  }

  updateNexusEndpoint(endpoint: NexusEndpointRecord, expectedVersion: number): Promise<boolean> {
    return this.nexusEndpoints.updateNexusEndpoint(endpoint, expectedVersion);
  }

  deleteNexusEndpoint(id: string, expectedVersion: number): Promise<boolean> {
    return this.nexusEndpoints.deleteNexusEndpoint(id, expectedVersion);
  }

  upsertRemoteCluster(cluster: RemoteClusterRecord): Promise<void> {
    return this.clusterMetadata.upsertRemoteCluster(cluster);
  }

  deleteRemoteCluster(clusterName: string): Promise<boolean> {
    return this.clusterMetadata.deleteRemoteCluster(clusterName);
  }

  getRemoteClusterByName(clusterName: string): Promise<RemoteClusterRecord | undefined> {
    return this.clusterMetadata.getRemoteClusterByName(clusterName);
  }

  listRemoteClusters(pageSize: number, offset: number): Promise<RemoteClusterRecord[]> {
    return this.clusterMetadata.listRemoteClusters(pageSize, offset);
  }

  countRemoteClusters(): Promise<number> {
    return this.clusterMetadata.countRemoteClusters();
  }

  async claimReplicationOutbox(
    now: number,
    leaseMs: number,
  ): Promise<ReplicationOutboxRecord | undefined> {
    return this.replication.claimReplicationOutbox(now, leaseMs);
  }

  claimReplicationOutboxWithDiagnostics(
    now: number,
    leaseMs: number,
  ): Promise<ReplicationOutboxClaimResult> {
    return this.replication.claimReplicationOutboxWithDiagnostics(now, leaseMs);
  }

  completeReplicationOutbox(id: number, revision: number, leaseUntil: number): Promise<boolean> {
    return this.replication.completeReplicationOutbox(id, revision, leaseUntil);
  }

  retryReplicationOutbox(id: number, revision: number, leaseUntil: number, availableAt: number, error: string): Promise<boolean> {
    return this.replication.retryReplicationOutbox(id, revision, leaseUntil, availableAt, error);
  }

  queueTaskQueueUserDataReplication(
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    dataBase64: string,
  ): Promise<TaskQueueUserDataReplicationResult> {
    return this.replication.queueTaskQueueUserDataReplication(namespaceId, taskQueue, sourceVersion, dataBase64);
  }

  claimInboundTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<InboundTaskQueueUserDataReplicationOutboxRecord[]> {
    return this.replication.claimInboundTaskQueueUserDataReplicationOutbox(now, leaseMs, limit);
  }

  completeInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    return this.replication.completeInboundTaskQueueUserDataReplicationOutbox(namespaceId, taskQueue, revision, leaseUntil);
  }

  retryInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    return this.replication.retryInboundTaskQueueUserDataReplicationOutbox(
      namespaceId,
      taskQueue,
      revision,
      leaseUntil,
      availableAt,
      error,
    );
  }

  applyReplicationSnapshot(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence?: number,
  ): Promise<'applied' | 'stale' | 'deferred'> {
    return this.replication.applyReplicationSnapshot(senderClusterName, snapshot, snapshotSequence);
  }

  createWorkerDeployment(deployment: WorkerDeploymentRecord): Promise<boolean> {
    return this.workerDeployments.createWorkerDeployment(deployment);
  }

  getWorkerDeployment(namespaceId: string, name: string): Promise<WorkerDeploymentRecord | undefined> {
    return this.workerDeployments.getWorkerDeployment(namespaceId, name);
  }

  listWorkerDeployments(namespaceId: string, pageSize: number, offset: number): Promise<WorkerDeploymentRecord[]> {
    return this.workerDeployments.listWorkerDeployments(namespaceId, pageSize, offset);
  }

  listWorkerDeploymentsPage(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): Promise<WorkerDeploymentListPage> {
    return this.workerDeployments.listWorkerDeploymentsPage(namespaceId, pageSize, cursor);
  }

  countWorkerDeployments(namespaceId: string): Promise<number> {
    return this.workerDeployments.countWorkerDeployments(namespaceId);
  }

  updateWorkerDeployment(deployment: WorkerDeploymentRecord, expectedConflictVersion: number): Promise<boolean> {
    return this.workerDeployments.updateWorkerDeployment(deployment, expectedConflictVersion);
  }

  deleteWorkerDeployment(namespaceId: string, name: string): Promise<boolean> {
    return this.workerDeployments.deleteWorkerDeployment(namespaceId, name);
  }

  createWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): Promise<boolean> {
    return this.workerDeployments.createWorkerDeploymentVersion(version);
  }

  getWorkerDeploymentVersion(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentVersionRecord | undefined> {
    return this.workerDeployments.getWorkerDeploymentVersion(namespaceId, deploymentName, buildId);
  }

  listWorkerDeploymentVersions(namespaceId: string, deploymentName: string): Promise<WorkerDeploymentVersionRecord[]> {
    return this.workerDeployments.listWorkerDeploymentVersions(namespaceId, deploymentName);
  }

  updateWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): Promise<boolean> {
    return this.workerDeployments.updateWorkerDeploymentVersion(version);
  }

  deleteWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): Promise<boolean> {
    return this.workerDeployments.deleteWorkerDeploymentVersion(namespaceId, deploymentName, buildId);
  }

  observeWorkerDeploymentPoller(poller: WorkerDeploymentPollerRecord): Promise<void> {
    return this.workerDeployments.observeWorkerDeploymentPoller(poller);
  }

  listWorkerDeploymentPollers(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    return this.workerDeployments.listWorkerDeploymentPollers(namespaceId, deploymentName, buildId);
  }

  listWorkerDeploymentPollersByQueue(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    return this.workerDeployments.listWorkerDeploymentPollersByQueue(namespaceId, taskQueue, taskQueueType);
  }

  recordWorkerHeartbeatIfAbsent(heartbeat: WorkerHeartbeatRecord): Promise<boolean> {
    return this.workerMetadata.recordWorkerHeartbeatIfAbsent(heartbeat);
  }

  updateWorkerHeartbeatIfCurrent(current: WorkerHeartbeatRecord, next: WorkerHeartbeatRecord): Promise<boolean> {
    return this.workerMetadata.updateWorkerHeartbeatIfCurrent(current, next);
  }

  deleteWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): Promise<void> {
    return this.workerMetadata.deleteWorkerHeartbeat(namespaceId, workerInstanceKey);
  }

  deleteWorkerHeartbeatIfCurrent(heartbeat: WorkerHeartbeatRecord): Promise<boolean> {
    return this.workerMetadata.deleteWorkerHeartbeatIfCurrent(heartbeat);
  }

  pruneExpiredWorkerHeartbeats(namespaceId: string, cutoffTime: number, limit: number): Promise<number> {
    return this.workerMetadata.pruneExpiredWorkerHeartbeats(namespaceId, cutoffTime, limit);
  }

  getWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): Promise<WorkerHeartbeatRecord | undefined> {
    return this.workerMetadata.getWorkerHeartbeat(namespaceId, workerInstanceKey);
  }

  listWorkerHeartbeats(
    namespaceId: string,
    pageSize: number,
    offset: number,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<WorkerHeartbeatRecord[]> {
    return this.workerMetadata.listWorkerHeartbeats(namespaceId, pageSize, offset, minimumHeartbeatTime, filter);
  }

  countWorkerHeartbeats(
    namespaceId: string,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<number> {
    return this.workerMetadata.countWorkerHeartbeats(namespaceId, minimumHeartbeatTime, filter);
  }

  recordWorkerHeartbeatGroupIfAbsent(group: WorkerHeartbeatGroupRecord): Promise<boolean> {
    return this.workerMetadata.recordWorkerHeartbeatGroupIfAbsent(group);
  }

  updateWorkerHeartbeatGroupIfCurrent(
    current: WorkerHeartbeatGroupRecord,
    next: WorkerHeartbeatGroupRecord,
  ): Promise<boolean> {
    return this.workerMetadata.updateWorkerHeartbeatGroupIfCurrent(current, next);
  }

  getWorkerHeartbeatGroup(
    namespaceId: string,
    workerGroupingKey: string,
  ): Promise<WorkerHeartbeatGroupRecord | undefined> {
    return this.workerMetadata.getWorkerHeartbeatGroup(namespaceId, workerGroupingKey);
  }

  listExpiredWorkerHeartbeatGroups(now: number, limit: number): Promise<WorkerHeartbeatGroupRecord[]> {
    return this.workerMetadata.listExpiredWorkerHeartbeatGroups(now, limit);
  }

  observeTaskQueuePoller(poller: TaskQueuePollerRecord): Promise<void> {
    return this.workerMetadata.observeTaskQueuePoller(poller);
  }

  recordTaskQueuePollerTarget(poller: import('../domain.js').TaskQueuePollerTargetRecord): Promise<void> {
    return this.workerMetadata.recordTaskQueuePollerTarget(poller);
  }

  getTaskQueuePollerTargetSummary(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): Promise<{ totalTargetPollers: number; activePollerCount: number }> {
    return this.workerMetadata.getTaskQueuePollerTargetSummary(namespaceId, taskQueue, taskQueueType, sinceTime);
  }

  listTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): Promise<TaskQueuePollerRecord[]> {
    return this.workerMetadata.listTaskQueuePollers(namespaceId, taskQueue, taskQueueType, sinceTime);
  }

  deleteTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
    workerIdentity: string,
  ): Promise<number> {
    return this.workerMetadata.deleteTaskQueuePollers(
      namespaceId,
      taskQueue,
      taskQueueType,
      workerInstanceKey,
      workerIdentity,
    );
  }

  getTaskQueueStats(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
  ): Promise<TaskQueueStatsRecord> {
    return this.taskQueues.getTaskQueueStats(namespaceId, taskQueue, kinds, now, windowMs);
  }

  getTaskQueueConfig(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<TaskQueueConfigRecord | undefined> {
    return this.taskQueues.getTaskQueueConfig(namespaceId, taskQueue, taskQueueType);
  }

  setTaskQueueConfig(record: TaskQueueConfigRecord): Promise<void> {
    return this.taskQueues.setTaskQueueConfig(record);
  }

  getWorkerConfig(
    namespaceId: string,
    resourceId: string,
    workerInstanceKey?: string,
  ): Promise<Record<string, unknown>> {
    return this.workerMetadata.getWorkerConfig(namespaceId, resourceId, workerInstanceKey);
  }

  getWorkerConfigLayer(
    namespaceId: string,
    resourceId: string,
    workerInstanceKey?: string,
  ): Promise<Record<string, unknown>> {
    return this.workerMetadata.getWorkerConfigLayer(namespaceId, resourceId, workerInstanceKey);
  }

  setWorkerConfig(record: WorkerConfigRecord): Promise<void> {
    return this.workerMetadata.setWorkerConfig(record);
  }

  getWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string): Promise<string[][]> {
    return this.workerVersioning.getWorkerBuildIdCompatibility(namespaceId, taskQueue);
  }

  setWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    sets: string[][],
    updatedAt: number,
  ): Promise<void> {
    return this.workerVersioning.setWorkerBuildIdCompatibility(namespaceId, taskQueue, sets, updatedAt);
  }

  mutateWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    mutate: (sets: string[][]) => string[][],
    updatedAt: number,
  ): Promise<string[][]> {
    return this.workerVersioning.mutateWorkerBuildIdCompatibility(namespaceId, taskQueue, mutate, updatedAt);
  }

  getWorkerVersioningRules(namespaceId: string, taskQueue: string): Promise<WorkerVersioningRulesRecord> {
    return this.workerVersioning.getWorkerVersioningRules(namespaceId, taskQueue);
  }

  updateWorkerVersioningRules(record: WorkerVersioningRulesRecord, expectedVersion: number): Promise<boolean> {
    return this.workerVersioning.updateWorkerVersioningRules(record, expectedVersion);
  }

  observeWorkerBuildIdPoller(poller: WorkerBuildIdPollerRecord): Promise<void> {
    return this.workerVersioning.observeWorkerBuildIdPoller(poller);
  }

  hasWorkerBuildIdPoller(namespaceId: string, taskQueue: string, buildId: string): Promise<boolean> {
    return this.workerVersioning.hasWorkerBuildIdPoller(namespaceId, taskQueue, buildId);
  }

  listWorkerBuildIdPollers(
    namespaceId: string,
    taskQueue?: string,
    buildId?: string,
  ): Promise<WorkerBuildIdPollerRecord[]> {
    return this.workerVersioning.listWorkerBuildIdPollers(namespaceId, taskQueue, buildId);
  }

  listWorkerBuildIdTaskQueues(namespaceId: string, buildId: string): Promise<string[]> {
    return this.workerVersioning.listWorkerBuildIdTaskQueues(namespaceId, buildId);
  }

  listWorkerBuildIdVersioningTaskQueues(namespaceId: string, buildId: string): Promise<string[]> {
    return this.workerVersioning.listWorkerBuildIdVersioningTaskQueues(namespaceId, buildId);
  }

  createWorkflowRule(rule: WorkflowRuleRecord, maxWorkflowRules: number): Promise<WorkflowRuleCreationResult> {
    return this.workflowRules.createWorkflowRule(rule, maxWorkflowRules);
  }

  getWorkflowRule(namespaceId: string, ruleId: string): Promise<WorkflowRuleRecord | undefined> {
    return this.workflowRules.getWorkflowRule(namespaceId, ruleId);
  }

  getWorkflowRuleByRequest(namespaceId: string, requestId: string): Promise<WorkflowRuleRecord | undefined> {
    return this.workflowRules.getWorkflowRuleByRequest(namespaceId, requestId);
  }

  listWorkflowRules(namespaceId: string, pageSize: number, offset: number): Promise<WorkflowRuleRecord[]> {
    return this.workflowRules.listWorkflowRules(namespaceId, pageSize, offset);
  }

  listWorkflowRulesAfter(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkflowRuleListCursor,
  ): Promise<WorkflowRuleRecord[]> {
    return this.workflowRules.listWorkflowRulesAfter(namespaceId, pageSize, cursor);
  }

  listWorkflowRulesPage(
    namespaceId: string,
    pageSize: number,
    position: WorkflowRuleListPosition,
    isVisible: (record: WorkflowRuleRecord) => boolean,
  ): Promise<WorkflowRuleListPage> {
    return this.workflowRules.listWorkflowRulesPage(namespaceId, pageSize, position, isVisible);
  }

  listDueWorkflowRules(now: number, limit: number, namespaceIds: readonly string[]): Promise<WorkflowRuleRecord[]> {
    return this.workflowRules.listDueWorkflowRules(now, limit, namespaceIds);
  }

  setWorkflowRuleExpirations(namespaceId: string, updates: readonly WorkflowRuleExpirationUpdate[]): Promise<boolean> {
    return this.workflowRules.setWorkflowRuleExpirations(namespaceId, updates);
  }

  countWorkflowRules(namespaceId: string): Promise<number> {
    return this.workflowRules.countWorkflowRules(namespaceId);
  }

  deleteWorkflowRule(namespaceId: string, ruleId: string, expectedRuleData?: Uint8Array): Promise<boolean> {
    return this.workflowRules.deleteWorkflowRule(namespaceId, ruleId, expectedRuleData);
  }

  hasWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<boolean> {
    return this.workflowRules.hasWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId);
  }

  recordWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<void> {
    return this.workflowRules.recordWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId);
  }

  createChasmExecution(input: NewChasmExecution): Promise<boolean> {
    return this.chasm.createChasmExecution(input);
  }

  listChasmExecutions(
    filter: ChasmExecutionFilter,
    pageSize: number,
    offset: number,
  ): Promise<ChasmExecutionListEntry[]> {
    return this.chasm.listChasmExecutions(filter, pageSize, offset);
  }

  listChasmExecutionsPage(
    filter: ChasmExecutionFilter,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): Promise<ChasmExecutionPage> {
    return this.chasm.listChasmExecutionsPage(filter, pageSize, cursor);
  }

  visitChasmExecutions(
    filter: ChasmExecutionFilter,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void> {
    return this.chasm.visitChasmExecutions(filter, visitor);
  }

  listActiveChasmExecutions(namespaceId: string, archetypeId: number): Promise<ChasmExecutionListEntry[]> {
    return this.chasm.listActiveChasmExecutions(namespaceId, archetypeId);
  }

  countChasmExecutions(filter: ChasmExecutionFilter): Promise<number> {
    return this.chasm.countChasmExecutions(filter);
  }

  hasChasmExecutions(filter: ChasmExecutionFilter): Promise<boolean> {
    return this.chasm.hasChasmExecutions(filter);
  }

  getChasmExecutionWithVisibility(key: ChasmExecutionKey): Promise<ChasmExecutionListEntry | undefined> {
    return this.chasm.getChasmExecutionWithVisibility(key);
  }

  getChasmExecution(key: ChasmExecutionKey): Promise<ChasmExecutionRecord | undefined> {
    return this.chasm.getChasmExecution(key);
  }

  getCurrentChasmExecution(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
  ): Promise<ChasmExecutionRecord | undefined> {
    return this.chasm.getCurrentChasmExecution(namespaceId, businessId, archetypeId);
  }

  getChasmExecutionByCreateRequest(
    namespaceId: string, businessId: string, archetypeId: number, requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    return this.chasm.getChasmExecutionByCreateRequest(namespaceId, businessId, archetypeId, requestId);
  }

  getChasmUpdateWithStartRequest(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    return this.chasm.getChasmUpdateWithStartRequest(namespaceId, businessId, archetypeId, requestId);
  }

  listChasmNodes(key: ChasmExecutionKey): Promise<ChasmNodeRecord[]> {
    return this.chasm.listChasmNodes(key);
  }

  listChasmTasks(key: ChasmExecutionKey): Promise<ChasmTaskRecord[]> {
    return this.chasm.listChasmTasks(key);
  }

  getChasmTimeSkippingTarget(
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): Promise<{ blocked: boolean; targetTime?: number }> {
    return this.chasm.getChasmTimeSkippingTarget(taskTypeIds, now, targetTime, leaseNow, leaseMs);
  }

  leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow?: number,
  ): Promise<ChasmTaskRecord | undefined> {
    return this.chasm.leaseChasmTask(now, leaseMs, leaseOwner, taskTypeIds, leaseNow);
  }

  renewChasmTaskLease(id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number): Promise<boolean> {
    return this.chasm.renewChasmTaskLease(id, leaseOwner, attempt, now, leaseUntil);
  }

  completeChasmTask(id: string, leaseOwner: string, attempt: number): Promise<boolean> {
    return this.chasm.completeChasmTask(id, leaseOwner, attempt);
  }

  retryChasmTask(id: string, leaseOwner: string, attempt: number, availableAt: number): Promise<boolean> {
    return this.chasm.retryChasmTask(id, leaseOwner, attempt, availableAt);
  }

  scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number): Promise<boolean> {
    return this.chasm.scheduleChasmDeletion(key, taskTypeId, now);
  }

  deleteChasmExecution(taskId: string, leaseOwner: string, attempt: number, taskTypeId: number): Promise<boolean> {
    return this.chasm.deleteChasmExecution(taskId, leaseOwner, attempt, taskTypeId);
  }

  commitChasmTransition(input: ChasmTransitionCommit): Promise<boolean> {
    return this.chasm.commitChasmTransition(input);
  }

  commitChasmUpdateWithStart(input: ChasmUpdateWithStartCommit): Promise<ChasmUpdateWithStartCommitResult> {
    return this.chasm.commitChasmUpdateWithStart(input);
  }

  async startWorkflow(input: WorkflowStart): Promise<boolean> {
    this.assertStarted();
    if (input.events.length === 0) throw new Error('A workflow start must include its initial history event');
    if (!Number.isSafeInteger(input.taskScheduledEventId) || input.taskScheduledEventId < 1) {
      throw new Error('Workflow start task scheduled event ID must be a positive integer');
    }
    const shardId = workflowHistoryShardId(input.namespaceId, input.workflowId, this.historyShardCount);
    const startTasks: NewTask[] = [
      ...(input.scheduleWorkflowTask === false ? [] : [{
        namespaceId: input.namespaceId,
        workflowId: input.workflowId,
        runId: input.runId,
        kind: 'workflow' as const,
        taskQueue: input.startTaskQueue ?? input.taskQueue,
        scheduledEventId: input.taskScheduledEventId,
        availableAt: input.startTaskAvailableAt ?? input.startedAt,
      }]),
      ...(input.additionalTasks ?? []),
    ];
    const shardIds = [shardId, ...startTasks.map(task =>
      workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount))];
    let priority = workflowPriority(input.events[0]);
    for (const event of input.events) {
      const updatedPriority = eventAttributes(event, 'workflowExecutionOptionsUpdatedEventAttributes')?.priority as
        Record<string, unknown> | undefined;
      if (updatedPriority !== undefined) priority = priorityValues(updatedPriority);
    }
    const startAttributes = eventAttributes(input.events[0]!, 'workflowExecutionStartedEventAttributes');
    const inheritedSessionInfo = startAttributes?.inheritedSessionInfo as { workerQueue?: unknown } | undefined;
    const stickyTaskQueue = String(input.stickyTaskQueue ?? inheritedSessionInfo?.workerQueue ?? '');
    const executionTime = input.startedAt + durationMilliseconds(startAttributes?.firstWorkflowTaskBackoff);

    return this.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.assertNamespaceCanProgress(client, input.namespaceId);
      const current = await client.query<{ status: WorkflowStatus }>(`SELECT status FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2
        ORDER BY CASE WHEN status IN ('running', 'paused') THEN 0 ELSE 1 END,
          start_time DESC, run_id DESC LIMIT 1 FOR UPDATE`, [input.namespaceId, input.workflowId]);
      if (current.rows[0]?.status === 'running' || current.rows[0]?.status === 'paused') return false;
      if (input.requestId) {
        const duplicate = await client.query(`SELECT 1 FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND request_id = $3 LIMIT 1`,
        [input.namespaceId, input.workflowId, input.requestId]);
        if (duplicate.rowCount) return false;
      }
      const namespaceVersion = await client.query<{
        failover_version: string | number;
        is_global_namespace: boolean;
      }>('SELECT failover_version, is_global_namespace FROM namespaces WHERE id = $1', [input.namespaceId]);
      const namespaceFailoverVersion = namespaceVersion.rows[0]?.failover_version;
      if (namespaceFailoverVersion === undefined) {
        throw new Error(`Namespace ${input.namespaceId} was not found while starting workflow`);
      }
      const currentVersion = namespaceVersion.rows[0]!.is_global_namespace ? Number(namespaceFailoverVersion) : 0;
      const versionedEvents = historyEventsForWorkflowStart(
        input.events, currentVersion, input.newEventVersionStartId, input.startFailoverVersion,
      );
      const startFailoverVersion = input.startFailoverVersion === undefined
        ? historyEventVersionNumber(versionedEvents[0]!) ?? null : input.startFailoverVersion;
      if (startFailoverVersion !== null && (!Number.isSafeInteger(startFailoverVersion) || startFailoverVersion < 0)) {
        throw new RangeError('Workflow start failover version must be a non-negative safe integer');
      }

      await client.query(`INSERT INTO workflow_executions(
          namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
          request_id, status, next_event_id, start_time, start_failover_version, execution_time, close_time,
          history_size_bytes, state_transition_count,
          priority_key, fairness_key, fairness_weight, versioning_revision_number
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'running', $9, $10, $11, $12, NULL, 0, 1, $13, $14, $15, $16)`, [
        input.namespaceId,
        input.workflowId,
        input.runId,
        shardId,
        input.workflowType,
        input.taskQueue,
        stickyTaskQueue,
        input.requestId,
        input.taskScheduledEventId + 1,
        input.startedAt,
        startFailoverVersion,
        executionTime,
        priority.priorityKey,
        priority.fairnessKey,
        priority.fairnessWeight,
        input.versioningRevisionNumber ?? 0,
      ]);
      await this.insertEvents(client, input, versionedEvents, 1);
      if (input.activityExecutionState) {
        await this.activityState.setActivityExecutionStateInsideTransaction(client, input.activityExecutionState);
      }
      const appended = { firstEventId: 1, events: versionedEvents };
      for (const eventData of versionedEvents) {
        await this.visibility.indexSearchAttributeEvent(client, input, eventData, false, appended);
        await this.callbacks.registerCallbackDeliveriesFromEventInsideTransaction(client, input, eventData, input.workflowType);
      }
      if (workflowTimeSkippingState(versionedEvents) === true) {
        await client.query(`INSERT INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
          VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [input.namespaceId, input.workflowId, input.runId]);
      }

      if (startTasks.length) await this.insertTasks(client, startTasks, priority);
      await this.replication.queueWorkflowReplicationInsideTransaction(client, {
        namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId,
      });
      await this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(client, {
        namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId,
      });
      return true;
    });
  }

  async terminateWorkflowAndStartSuccessor(
    currentKey: WorkflowKey,
    expectedNextEventId: number,
    terminationEvents: Uint8Array[],
    terminationTasks: NewTask[],
    successor: WorkflowStart,
  ): Promise<boolean> {
    this.assertStarted();
    if (currentKey.namespaceId !== successor.namespaceId || currentKey.workflowId !== successor.workflowId ||
      currentKey.runId === successor.runId) {
      throw new TypeError('Workflow replacement must start a new run of the current workflow');
    }
    if (!Number.isSafeInteger(expectedNextEventId) || expectedNextEventId < 1 || terminationEvents.length === 0 ||
      historyEventId(terminationEvents[0]!) !== expectedNextEventId) {
      throw new RangeError('Workflow replacement termination event must match the current next event ID');
    }
    if (successor.events.length === 0 || !Number.isSafeInteger(successor.taskScheduledEventId) ||
      successor.taskScheduledEventId < 1 || successor.taskScheduledEventId !== successor.events.length) {
      throw new RangeError('Workflow replacement start history is invalid');
    }
    if (terminationTasks.some(task => task.namespaceId !== currentKey.namespaceId ||
      task.workflowId !== currentKey.workflowId || task.runId !== currentKey.runId)) {
      throw new TypeError('Workflow replacement termination tasks must belong to the current workflow run');
    }
    const startTasks = this.workflowStartTasks(successor);
    const shardIds = [
      workflowHistoryShardId(currentKey.namespaceId, currentKey.workflowId, this.historyShardCount),
      ...terminationTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount)),
      ...startTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount)),
    ];
    return this.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.assertNamespaceCanProgress(client, currentKey.namespaceId);
      const currentResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2
        ORDER BY CASE WHEN status IN ('running', 'paused') THEN 0 ELSE 1 END,
          start_time DESC, run_id DESC LIMIT 1 FOR UPDATE`,
      [currentKey.namespaceId, currentKey.workflowId]);
      const current = currentResult.rows[0];
      if (!current || current.run_id !== currentKey.runId ||
        current.status !== 'running' && current.status !== 'paused' ||
        Number(current.next_event_id) !== expectedNextEventId) return false;
      if (successor.requestId) {
        const duplicate = await client.query(`SELECT 1 FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND request_id = $3 LIMIT 1`,
        [successor.namespaceId, successor.workflowId, successor.requestId]);
        if (duplicate.rowCount) return false;
      }

      await this.appendHistoryInsideTransaction(client, currentKey, terminationEvents, terminationTasks, 'terminated');
      if (!await this.insertWorkflowInsideTransaction(client, successor)) {
        throw new Error(`Workflow ${successor.workflowId} became active during replacement`);
      }
      return true;
    });
  }

  async resetWorkflowExecution(
    currentKey: WorkflowKey | undefined,
    currentEvents: Uint8Array[],
    reset: WorkflowStart,
    invalidateCurrentTasks?: TaskInvalidations,
    currentTasks: NewTask[] = [],
  ): Promise<boolean> {
    this.assertStarted();
    const shardIds = [
      workflowHistoryShardId(reset.namespaceId, reset.workflowId, this.historyShardCount),
      ...(currentKey ? [workflowHistoryShardId(currentKey.namespaceId, currentKey.workflowId, this.historyShardCount)] : []),
      ...(reset.additionalTasks ?? []).map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount)),
    ];
    return this.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.assertNamespaceCanProgress(client, reset.namespaceId);
      const currentResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2
        ORDER BY CASE WHEN status IN ('running', 'paused') THEN 0 ELSE 1 END,
          start_time DESC, run_id DESC LIMIT 1 FOR UPDATE`, [reset.namespaceId, reset.workflowId]);
      const current = currentResult.rows[0];
      if ((current?.status === 'running' || current?.status === 'paused') &&
        (!currentKey || current.run_id !== currentKey.runId)) return false;
      if (currentKey) {
        const currentRunResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
        [currentKey.namespaceId, currentKey.workflowId, currentKey.runId]);
        const currentRun = currentRunResult.rows[0];
        if (!currentRun) return false;
        if (currentRun.status === 'running' || currentRun.status === 'paused') {
          await this.appendHistoryInsideTransaction(client, currentKey, currentEvents, currentTasks, 'terminated');
        }
        await this.invalidateTasksInsideTransaction(client, currentKey, invalidateCurrentTasks);
      }
      if (!await this.insertWorkflowInsideTransaction(client, reset)) {
        throw new Error(`Workflow ${reset.workflowId} became active during reset`);
      }
      if (currentKey) {
        await this.callbacks.carryWorkflowCallbacksInsideTransaction(client, currentKey, {
          namespaceId: reset.namespaceId,
          workflowId: reset.workflowId,
          runId: reset.runId,
        });
      }
      return true;
    });
  }

  async getWorkflow(key: WorkflowKey): Promise<WorkflowRecord | undefined> {
    this.assertStarted();
    const result = await this.pool.query<WorkflowRow>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    return result.rows[0] ? workflowRecord(result.rows[0]) : undefined;
  }

  async getWorkflowTaskVersion(key: WorkflowKey, scheduledEventId: number, taskId?: string): Promise<number | undefined> {
    this.assertStarted();
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) return undefined;
    const byId = taskId
      ? await this.pool.query<{ task_version: string | number | null }>(`SELECT task_version FROM tasks
          WHERE id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
            AND task_kind = 'workflow' AND scheduled_event_id = $5`,
      [taskId, key.namespaceId, key.workflowId, key.runId, scheduledEventId])
      : undefined;
    const result = byId?.rows[0]
      ? byId
      : await this.pool.query<{ task_version: string | number | null }>(`SELECT task_version FROM tasks
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'workflow'
            AND scheduled_event_id = $4 AND state IN ('queued', 'leased')
          ORDER BY created_at DESC, id DESC LIMIT 1`,
      [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    const version = result.rows[0]?.task_version;
    if (version === null || version === undefined) return undefined;
    const numericVersion = Number(version);
    return Number.isSafeInteger(numericVersion) && numericVersion >= 0 ? numericVersion : undefined;
  }

  async getWorkflowByStartRequest(namespaceId: string, workflowId: string, requestId: string): Promise<WorkflowRecord | undefined> {
    this.assertStarted();
    const result = await this.pool.query<WorkflowRow>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND request_id = $3`, [namespaceId, workflowId, requestId]);
    return result.rows[0] ? workflowRecord(result.rows[0]) : undefined;
  }

  async getCurrentWorkflow(namespaceId: string, workflowId: string): Promise<WorkflowRecord | undefined> {
    this.assertStarted();
    const result = await this.pool.query<WorkflowRow>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2
      ORDER BY CASE WHEN status IN ('running', 'paused') THEN 0 ELSE 1 END,
        start_time DESC, run_id DESC LIMIT 1`,
    [namespaceId, workflowId]);
    return result.rows[0] ? workflowRecord(result.rows[0]) : undefined;
  }

  listWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<WorkflowRecord[]> {
    return this.visibility.listWorkflows(namespaceId, filter, pageSize, offset);
  }

  listWorkflowsAcrossNamespaces(filter: WorkflowFilter, pageSize: number, offset: number): Promise<WorkflowRecord[]> {
    return this.visibility.listWorkflowsAcrossNamespaces(filter, pageSize, offset);
  }

  listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    return this.visibility.listWorkflowsPage(namespaceId, filter, pageSize, cursor);
  }

  listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    return this.visibility.listWorkflowsAcrossNamespacesPage(filter, pageSize, cursor);
  }

  countWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    return this.visibility.countWorkflows(namespaceId, filter);
  }

  countWorkflowsAcrossNamespaces(filter: WorkflowFilter): Promise<number> {
    return this.visibility.countWorkflowsAcrossNamespaces(filter);
  }

  countWorkflowsByStatus(
    namespaceId: string,
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.visibility.countWorkflowsByStatus(namespaceId, filter);
  }

  countWorkflowsAcrossNamespacesByStatus(
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.visibility.countWorkflowsAcrossNamespacesByStatus(filter);
  }

  countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    return this.visibility.countWorkflowsBySearchAttribute(namespaceId, filter, attributeName);
  }

  getArchivedWorkflow(
    key: WorkflowKey,
    includeHistory?: boolean,
  ): Promise<import('./store.js').ArchivedWorkflowExecutionRecord | undefined> {
    return this.archival.getArchivedWorkflow(key, includeHistory);
  }

  listArchivedWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<import('./store.js').ArchivedWorkflowExecutionRecord[]> {
    return this.archival.listArchivedWorkflows(namespaceId, filter, pageSize, offset);
  }

  listArchivedWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<import('./store.js').ArchivedWorkflowExecutionRecord>> {
    return this.archival.listArchivedWorkflowsPage(namespaceId, filter, pageSize, cursor);
  }

  countArchivedWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    return this.archival.countArchivedWorkflows(namespaceId, filter);
  }

  listTimeSkippingWorkflows(ownedOnly?: boolean): Promise<WorkflowRecord[]> {
    return this.timeSkipping.listTimeSkippingWorkflows(ownedOnly);
  }

  removeTimeSkippingWorkflow(key: WorkflowKey): Promise<void> {
    return this.timeSkipping.removeTimeSkippingWorkflow(key);
  }

  hasWorkflowInFlightTasks(key: WorkflowKey, upToTime?: number, allowWorkflowStartBackoff?: boolean): Promise<boolean> {
    return this.timeSkipping.hasWorkflowInFlightTasks(key, upToTime, allowWorkflowStartBackoff);
  }

  advanceWorkflowTimeSkippingTasks(
    key: WorkflowKey,
    targetTime: number,
    now: number,
    requireTestServiceTimeSkippingUnlocked?: boolean,
    allowWorkflowStartBackoff?: boolean,
    allowWorkflowTimeoutSkipping?: boolean,
  ): Promise<{ taskCount: number; targetTime?: number }> {
    return this.timeSkipping.advanceWorkflowTimeSkippingTasks(
      key,
      targetTime,
      now,
      requireTestServiceTimeSkippingUnlocked,
      allowWorkflowStartBackoff,
      allowWorkflowTimeoutSkipping,
    );
  }

  initializeTestServiceTimeSkipping(initialTime: number, enabled: boolean, reset: boolean): Promise<void> {
    return this.timeSkipping.initializeTestServiceTimeSkipping(initialTime, enabled, reset);
  }

  getTestServiceTimeSkippingState(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    return this.timeSkipping.getTestServiceTimeSkippingState(now);
  }

  lockTestServiceTimeSkipping(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    return this.timeSkipping.lockTestServiceTimeSkipping(now);
  }

  unlockTestServiceTimeSkipping(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    return this.timeSkipping.unlockTestServiceTimeSkipping(now);
  }

  advanceTestServiceTimeSkipping(targetTime: number, now: number): Promise<TestServiceTimeSkippingState | undefined> {
    return this.timeSkipping.advanceTestServiceTimeSkipping(targetTime, now);
  }

  createTestServiceSleep(
    id: string,
    durationMs: number,
    now: number,
    unlockTimeSkipping: boolean,
  ): Promise<TestServiceSleepRegistration | undefined> {
    return this.timeSkipping.createTestServiceSleep(id, durationMs, now, unlockTimeSkipping);
  }

  registerTestServiceSleep(
    id: string,
    targetTime: number,
    now: number,
  ): Promise<TestServiceTimeSkippingState | undefined> {
    return this.timeSkipping.registerTestServiceSleep(id, targetTime, now);
  }

  removeTestServiceSleep(id: string): Promise<void> {
    return this.timeSkipping.removeTestServiceSleep(id);
  }

  nextTestServiceSleepTarget(): Promise<number | undefined> {
    return this.timeSkipping.nextTestServiceSleepTarget();
  }

  countQueuedTasks(namespaceId: string, taskQueue: string, kind: NewTask['kind']): Promise<number> {
    return this.taskQueues.countQueuedTasks(namespaceId, taskQueue, kind);
  }

  hasQueuedWorkflowTask(key: WorkflowKey): Promise<boolean> {
    return this.taskQueues.hasQueuedWorkflowTask(key);
  }

  enqueueTask(task: NewTask): Promise<string> {
    return this.taskQueues.enqueueTask(task);
  }

  clearWorkflowStickyTaskQueue(key: WorkflowKey): Promise<boolean> {
    return this.taskQueues.clearWorkflowStickyTaskQueue(key);
  }

  listStaleStickyWorkflowTasks(namespaceId: string, taskQueue: string): Promise<WorkflowRecord[]> {
    return this.taskQueues.listStaleStickyWorkflowTasks(namespaceId, taskQueue);
  }

  listStaleStickyWorkflowTasksPage(namespaceId: string, taskQueue: string, pageSize: number, pageToken?: string) {
    return this.taskQueues.listStaleStickyWorkflowTasksPage(namespaceId, taskQueue, pageSize, pageToken);
  }

  clearStaleStickyWorkflowTask(key: WorkflowKey, expectedStickyTaskQueue: string): Promise<boolean> {
    return this.taskQueues.clearStaleStickyWorkflowTask(key, expectedStickyTaskQueue);
  }

  clearStaleStickyWorkflowTasks(
    namespaceId: string,
    taskQueue: string,
    shouldRedirect: (workflow: WorkflowRecord) => boolean,
  ): Promise<number> {
    return this.taskQueues.clearStaleStickyWorkflowTasks(namespaceId, taskQueue, shouldRedirect);
  }

  shutdownWorkerStickyTaskQueue(namespaceId: string, stickyTaskQueue: string): Promise<number> {
    return this.taskQueues.shutdownWorkerStickyTaskQueue(namespaceId, stickyTaskQueue);
  }

  rescheduleSessionWorkerLossTimeouts(namespaceId: string, workerQueue: string, availableAt: number): Promise<number> {
    return this.taskQueues.rescheduleSessionWorkerLossTimeouts(namespaceId, workerQueue, availableAt);
  }

  fallbackStickyWorkflowTask(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    expectedNextEventId: number,
    events: Uint8Array[],
    retryTask: NewTask,
  ): Promise<StickyWorkflowTaskFallbackResult> {
    return this.taskQueues.fallbackStickyWorkflowTask(
      taskToken,
      key,
      scheduledEventId,
      expectedNextEventId,
      events,
      retryTask,
    );
  }

  async deleteWorkflow(key: WorkflowKey): Promise<boolean> {
    this.assertStarted();
    return this.withOwnedWorkflowTransaction(key, async client => {
      await this.assertNamespaceCanProgress(client, key.namespaceId);
      await this.archival.archiveWorkflowInsideTransaction(client, key);
      const result = await client.query(`DELETE FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
          AND status NOT IN ('running', 'paused')`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (result.rowCount === 1) {
        await this.replication.queueWorkflowDeletionReplicationInsideTransaction(client, key);
        await this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(client, key);
      }
      return result.rowCount === 1;
    });
  }

  async forceDeleteWorkflow(key: WorkflowKey): Promise<boolean> {
    this.assertStarted();
    return this.withOwnedWorkflowTransaction(key, async client => {
      await this.assertNamespaceCanProgress(client, key.namespaceId);
      const live = await client.query(`SELECT 1 FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      const archived = await client.query(`SELECT 1 FROM archived_workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (live.rowCount === 0 && archived.rowCount === 0) return false;
      await this.cassandraHistory.queueCassandraHistoryDeletionOutbox(client, key);
      await this.replication.queueWorkflowExpirationReplicationInsideTransaction(client, key);
      await client.query(`DELETE FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
      await client.query(`DELETE FROM archived_workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(client, key);
      return true;
    });
  }

  async reopenWorkflow(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    status: WorkflowStatus,
    mutation?: WorkflowReopenMutation,
  ): Promise<WorkflowSignalAppendResult> {
    this.assertStarted();
    const shardIds = [
      workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount),
      ...newTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount)),
    ];
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const appended = await this.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.assertNamespaceCanProgress(client, key.namespaceId);
      const workflow = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      const current = workflow.rows[0];
      if (!current) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (mutation?.requestDeduplication) {
        const existingRequest = await client.query(`SELECT 1 FROM activity_execution_requests
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
        [key.namespaceId, key.workflowId, key.runId,
          mutation.requestDeduplication.requestType, mutation.requestDeduplication.requestId]);
        if (existingRequest.rowCount) return 'duplicate';
      }
      if (mutation?.expectedNextEventId !== undefined &&
        Number(current.next_event_id) !== mutation.expectedNextEventId) return 'retry';
      if (mutation?.requestDeduplication) {
        const inserted = await client.query(`INSERT INTO activity_execution_requests(
            namespace_id, workflow_id, run_id, request_type, request_id, created_at
          ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
        [key.namespaceId, key.workflowId, key.runId,
          mutation.requestDeduplication.requestType, mutation.requestDeduplication.requestId, Date.now()]);
        if (!inserted.rowCount) return 'duplicate';
      }
      const invalidated = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind IN ('activity', 'timeout')
          AND state IN ('queued', 'leased') RETURNING *`, [key.namespaceId, key.workflowId, key.runId]);
      for (const task of invalidated.rows) {
        if (matchingKinds.has(task.task_kind as MatchingTaskKind)) {
          await this.taskQueues.writeMatchingTaskSnapshot(client, task, 'completed');
        }
      }
      historyLimitExceeded = await this.appendHistoryInsideTransaction(client, key, events, newTasks, status);
      if (!historyLimitExceeded) {
        await client.query(`UPDATE workflow_executions SET status = $1, close_time = NULL
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
        [status, key.namespaceId, key.workflowId, key.runId]);
        if (mutation?.activityExecutionStateClearScheduledEventId !== undefined) {
          await client.query(`DELETE FROM activity_execution_states
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
          [key.namespaceId, key.workflowId, key.runId, mutation.activityExecutionStateClearScheduledEventId]);
        }
        if (mutation?.activityExecutionStateUpdate) {
          await this.activityState.setActivityExecutionStateInsideTransaction(client, mutation.activityExecutionStateUpdate);
        }
        if (mutation?.clearActivityExecutionOptions) {
          await client.query(`DELETE FROM activity_execution_options
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, key.runId]);
        }
        if (mutation?.activityHeartbeatCopy) {
          const heartbeat = mutation.activityHeartbeatCopy;
          if (!Number.isSafeInteger(heartbeat.fromScheduledEventId) || heartbeat.fromScheduledEventId < 1 ||
            !Number.isSafeInteger(heartbeat.toScheduledEventId) || heartbeat.toScheduledEventId < 1) {
            throw new RangeError('Activity heartbeat copy event IDs must be positive safe integers');
          }
          if (heartbeat.preserve) {
            await client.query(`INSERT INTO activity_heartbeats(
                namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count
              ) SELECT namespace_id, workflow_id, run_id, $1, details, updated_at, heartbeat_count
                FROM activity_heartbeats
                WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND scheduled_event_id = $5
              ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
                details = EXCLUDED.details, updated_at = EXCLUDED.updated_at,
                heartbeat_count = EXCLUDED.heartbeat_count`,
            [heartbeat.toScheduledEventId, key.namespaceId, key.workflowId, key.runId, heartbeat.fromScheduledEventId]);
          } else {
            await client.query(`DELETE FROM activity_heartbeats
              WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
            [key.namespaceId, key.workflowId, key.runId, heartbeat.toScheduledEventId]);
          }
        }
        if (mutation?.clearActivityExecutionRequestData) {
          await client.query(`DELETE FROM activity_execution_requests
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
          [key.namespaceId, key.workflowId, key.runId,
            mutation.clearActivityExecutionRequestData.requestType, mutation.clearActivityExecutionRequestData.requestId]);
        }
      }
      await this.replication.queueWorkflowReplicationInsideTransaction(client, key);
      return 'appended';
    });
    if (historyLimitExceeded) throw historyLimitExceeded;
    return appended;
  }

  async listHistory(key: WorkflowKey): Promise<Uint8Array[]> {
    this.assertStarted();
    if (this.cassandraHistoryStore) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        if (state) {
          const events: Uint8Array[] = [];
          let afterEventId = 0;
          while (afterEventId < state.expectedLastEventId) {
            const page = await this.cassandraHistory.readCassandraHistoryPage(key, state, afterEventId, 1000);
            if (!page || page.length === 0) break;
            events.push(...page);
            afterEventId += page.length;
          }
          if (events.length === state.expectedLastEventId) return events;
        }
      } catch {
        // The relational history remains available while the Cassandra projection recovers.
      }
    }
    const result = await this.pool.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
    [key.namespaceId, key.workflowId, key.runId]);
    return result.rows.map(row => new Uint8Array(row.event_data));
  }

  async listWorkflowHistoryBatchesPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
    archived = false,
    branchToken?: Uint8Array,
  ): Promise<WorkflowHistoryBatch[]> {
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0 ||
      !Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000) {
      throw new RangeError('History batch page request is invalid');
    }
    this.assertStarted();
    if (!archived && this.cassandraHistoryStore) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        if (state && (!branchToken || Buffer.from(state.branchToken).equals(Buffer.from(branchToken)))) {
          if (afterEventId >= state.expectedLastEventId) return [];
          let minimumNodeId = 1n;
          if (afterEventId > 0) {
            const preceding = await this.cassandraHistoryStore.readBranchNodeMetadata({
              branchToken: state.branchToken,
              minimumNodeId: 1n,
              maximumNodeId: BigInt(afterEventId) + 1n,
              pageSize: 1,
              reverseOrder: true,
            });
            minimumNodeId = preceding.nodes[0]?.nodeId ?? BigInt(afterEventId) + 1n;
          }
          const batches: WorkflowHistoryBatch[] = [];
          let nextPageToken: string | undefined;
          let expectedEventId = afterEventId + 1;
          do {
            const page = await this.cassandraHistoryStore.readBranchNodes({
              branchToken: state.branchToken,
              minimumNodeId,
              maximumNodeId: (1n << 63n) - 1n,
              pageSize: Math.max(32, Math.min(500, pageSize)),
              ...(nextPageToken ? { nextPageToken } : {}),
            });
            for (const node of page.nodes) {
              const events = node.events.filter(event => historyEventId(event) > afterEventId);
              if (!events.length) continue;
              for (const event of events) {
                if (historyEventId(event) !== expectedEventId) {
                  throw new Error(`Cassandra History projection is missing event ${expectedEventId}`);
                }
                expectedEventId += 1;
              }
              batches.push({
                firstEventId: historyEventId(events[0]!),
                lastEventId: historyEventId(events.at(-1)!),
                events: events.map(event => Uint8Array.from(event)),
                historyNodeId: node.nodeId.toString(),
              });
              if (batches.length >= pageSize) return batches;
            }
            nextPageToken = page.nextPageToken;
          } while (nextPageToken);
          if (expectedEventId - 1 !== state.expectedLastEventId) {
            throw new Error('Cassandra History projection ended before its recorded event tail');
          }
          return batches;
        }
      } catch {
        // SQL batches remain available while the Cassandra projection recovers.
      }
    }
    const batchTable = archived ? 'archived_workflow_history_batches' : 'workflow_history_batches';
    const eventTable = archived ? 'archived_workflow_events' : 'workflow_events';
    const result = await this.pool.query<{
      first_event_id: string | number;
      last_event_id: string | number;
      event_id: string | number;
      event_data: Buffer;
    }>(`WITH batches AS (
        SELECT first_event_id, last_event_id FROM ${batchTable}
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND last_event_id > $4
        ORDER BY first_event_id LIMIT $5
      ) SELECT batches.first_event_id, batches.last_event_id, events.event_id, events.event_data
        FROM batches JOIN ${eventTable} AS events
          ON events.namespace_id = $1 AND events.workflow_id = $2 AND events.run_id = $3
            AND events.event_id BETWEEN batches.first_event_id AND batches.last_event_id
        ORDER BY batches.first_event_id, events.event_id`,
    [key.namespaceId, key.workflowId, key.runId, afterEventId, pageSize]);
    const batches: WorkflowHistoryBatch[] = [];
    for (const row of result.rows) {
      const firstEventId = Number(row.first_event_id);
      const lastEventId = Number(row.last_event_id);
      const eventId = Number(row.event_id);
      if (eventId <= afterEventId) continue;
      let batch = batches.at(-1);
      if (!batch || batch.firstEventId !== firstEventId) {
        batch = { firstEventId, lastEventId, events: [] };
        batches.push(batch);
      }
      if (historyEventId(row.event_data) !== eventId ||
        (batch.events.length > 0 && historyEventId(batch.events.at(-1)!) + 1 !== eventId)) {
        throw new Error(`Workflow ${key.workflowId} has a malformed persisted History batch`);
      }
      batch.events.push(new Uint8Array(row.event_data));
    }
    for (const batch of batches) {
      if (batch.events.length > 0 && historyEventId(batch.events.at(-1)!) !== batch.lastEventId) {
        throw new Error(`Workflow ${key.workflowId} has an incomplete persisted History batch`);
      }
    }
    return batches;
  }

  async getWorkflowVersionHistories(key: WorkflowKey): Promise<WorkflowVersionHistories | undefined> {
    const workflow = await this.getWorkflow(key);
    const events = workflow ? await this.listHistory(key) : (await this.getArchivedWorkflow(key, true))?.history;
    if (!events?.length) return undefined;
    let branchToken: Uint8Array = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(key.runId)
      ? Buffer.from(key.runId.replaceAll('-', ''), 'hex')
      : Buffer.from(key.runId, 'utf8');
    if (this.cassandraHistoryStore) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        if (state) branchToken = state.branchToken;
      } catch {
        // Keep a stable linear branch token until the Cassandra projection is readable.
      }
    }
    return {
      currentVersionHistoryIndex: 0,
      histories: [{ branchToken, items: historyVersionHistoryItems(events) }],
    };
  }

  async listBufferedWorkflowEvents(key: WorkflowKey): Promise<Uint8Array[]> {
    const result = await this.pool.query<{ event_data: Uint8Array }>(`SELECT event_data FROM workflow_buffered_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY sequence_id`,
    [key.namespaceId, key.workflowId, key.runId]);
    return result.rows.map(row => new Uint8Array(row.event_data));
  }

  async listBufferedWorkflowEventsPage(key: WorkflowKey, afterSequenceId: number, limit: number):
    Promise<Array<{ sequenceId: number; eventData: Uint8Array }>> {
    validateBufferedWorkflowEventsPage(afterSequenceId, limit);
    const result = await this.pool.query<{ sequence_id: string | number; event_data: Uint8Array }>(`SELECT sequence_id, event_data
      FROM workflow_buffered_events WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND sequence_id > $4
      ORDER BY sequence_id LIMIT $5`, [key.namespaceId, key.workflowId, key.runId, afterSequenceId, limit]);
    return result.rows.map(row => ({ sequenceId: Number(row.sequence_id), eventData: new Uint8Array(row.event_data) }));
  }

  getBufferedWorkflowEventsReadVersion(key: WorkflowKey): Promise<string | undefined> {
    // Buffered events live in the relational store even when History uses a Cassandra projection.
    return postgresWorkflowHistoryReadVersion(this.pool, key);
  }

  async listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number, archived = false): Promise<Uint8Array[]> {
    this.assertStarted();
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0) {
      throw new RangeError('History page cursor must be a non-negative safe integer event ID');
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > maximumHistoryPageFetchSize) {
      throw new RangeError(`History page size must be an integer between 1 and ${maximumHistoryPageFetchSize}`);
    }
    if (!archived && this.cassandraHistoryStore) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        if (state) {
          const page = await this.cassandraHistory.readCassandraHistoryPage(key, state, afterEventId, pageSize);
          if (page) return page;
        }
      } catch {
        // The relational history remains available while the Cassandra projection recovers.
      }
    }
    const table = archived ? 'archived_workflow_events' : 'workflow_events';
    const result = await this.pool.query<{ event_data: Buffer }>(`SELECT event_data FROM ${table}
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id > $4
      ORDER BY event_id LIMIT $5`,
    [key.namespaceId, key.workflowId, key.runId, afterEventId, pageSize]);
    return result.rows.map(row => new Uint8Array(row.event_data));
  }

  async getWorkflowHistoryReadVersion(key: WorkflowKey): Promise<string | undefined> {
    this.assertStarted();
    if (this.cassandraHistoryStore) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        return state
          ? `${Buffer.from(state.branchToken).toString('hex')}:${state.expectedLastEventId}`
          : undefined;
      } catch {
        return undefined;
      }
    }
    return postgresWorkflowHistoryReadVersion(this.pool, key);
  }

  async listHistoryPageReverse(
    key: WorkflowKey,
    beforeEventId: number,
    pageSize: number,
    archived = false,
  ): Promise<Uint8Array[]> {
    this.assertStarted();
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId < 1) {
      throw new RangeError('Reverse History page cursor must be a positive safe integer event ID');
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > maximumHistoryPageFetchSize) {
      throw new RangeError(`Reverse History page size must be an integer between 1 and ${maximumHistoryPageFetchSize}`);
    }
    if (!archived && this.cassandraHistoryStore) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        if (state) {
          const page = await this.cassandraHistory.readCassandraHistoryReversePage(state, beforeEventId, pageSize);
          if (page) return page;
        }
      } catch {
        // The relational history remains available while the Cassandra projection recovers.
      }
    }
    const table = archived ? 'archived_workflow_events' : 'workflow_events';
    const result = await this.pool.query<{ event_data: Buffer }>(`SELECT event_data FROM ${table}
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id < $4
      ORDER BY event_id DESC LIMIT $5`,
    [key.namespaceId, key.workflowId, key.runId, beforeEventId, pageSize]);
    return result.rows.map(row => new Uint8Array(row.event_data));
  }

  async getWorkflowHistoryChangeVersion(key: WorkflowKey): Promise<number> {
    this.assertStarted();
    return this.workflowHistoryChanges.getVersion(key);
  }

  waitForWorkflowHistoryChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowHistoryChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  async getWorkflowStateChangeVersion(key: WorkflowKey): Promise<number> {
    this.assertStarted();
    return this.workflowStateChanges.getVersion(key);
  }

  waitForWorkflowStateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowStateChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  async notifyWorkflowStateChange(key: WorkflowKey): Promise<void> {
    this.workflowStateChanges.notify(key);
    if (!this.historyNotificationsSupported || !this.historyNotificationPool) return;
    try {
      await this.pool.query('SELECT pg_notify($1, $2)', [
        'temporal_workflow_state_updates', this.workflowStateChanges.key(key),
      ]);
    } catch {
      // Long-poll handlers re-read state on their bounded wait interval if notification delivery is unavailable.
    }
  }

  async getWorkflowUpdateChangeVersion(key: WorkflowKey): Promise<number> {
    this.assertStarted();
    return this.workflowUpdateChanges.getVersion(key);
  }

  waitForWorkflowUpdateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowUpdateChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  async getHistoryEvent(key: WorkflowKey, eventId: number): Promise<Uint8Array | undefined> {
    this.assertStarted();
    if (this.cassandraHistoryStore && Number.isSafeInteger(eventId) && eventId > 0) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        if (state) {
          if (eventId > state.expectedLastEventId) return undefined;
          const page = await this.cassandraHistory.readCassandraHistoryPage(key, state, eventId - 1, 1);
          if (page?.length === 1) return page[0];
        }
      } catch {
        // The relational history remains available while the Cassandra projection recovers.
      }
    }
    const result = await this.pool.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id = $4`,
    [key.namespaceId, key.workflowId, key.runId, eventId]);
    const row = result.rows[0];
    return row ? new Uint8Array(row.event_data) : undefined;
  }

  /** The started event of the last completed workflow task before `beforeEventId`; see `completedWorkflowTaskStartedEventId`. */
  async getPreviousWorkflowTaskStartedEventId(key: WorkflowKey, beforeEventId: number): Promise<number> {
    this.assertStarted();
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId <= 1) return 0;
    if (this.cassandraHistoryStore) {
      try {
        const state = await this.cassandraHistory.cassandraHistoryReadState(key);
        if (state) {
          const eventId = await this.cassandraHistory.previousWorkflowTaskStartedEventIdFromCassandra(state, beforeEventId);
          if (eventId !== undefined) return eventId;
        }
      } catch {
        // The relational history remains available while the Cassandra projection recovers.
      }
    }
    const pageSize = 256;
    let cursor = beforeEventId;
    for (;;) {
      const page = await this.pool.query<{ event_id: string | number; event_data: Buffer }>(`SELECT event_id, event_data
        FROM workflow_events
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id < $4
        ORDER BY event_id DESC LIMIT $5`, [key.namespaceId, key.workflowId, key.runId, cursor, pageSize]);
      for (const row of page.rows) {
        const startedEventId = completedWorkflowTaskStartedEventId(row.event_data);
        if (startedEventId !== undefined) return startedEventId;
      }
      if (page.rows.length < pageSize) return 0;
      cursor = Number(page.rows[page.rows.length - 1]!.event_id);
    }
  }

  recordActivityHeartbeat(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    details: Uint8Array,
    leaseMs: number,
    countHeartbeat?: boolean,
  ): Promise<boolean> {
    return this.activityState.recordActivityHeartbeat(
      taskToken,
      key,
      scheduledEventId,
      details,
      leaseMs,
      countHeartbeat,
    );
  }

  getActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): Promise<ActivityHeartbeatRecord | undefined> {
    return this.activityState.getActivityHeartbeat(key, scheduledEventId);
  }

  clearActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    return this.activityState.clearActivityHeartbeat(key, scheduledEventId);
  }

  copyActivityHeartbeat(
    key: WorkflowKey,
    fromScheduledEventId: number,
    toScheduledEventId: number,
    preserve: boolean,
  ): Promise<void> {
    return this.activityState.copyActivityHeartbeat(key, fromScheduledEventId, toScheduledEventId, preserve);
  }

  getActivityPause(key: WorkflowKey, scheduledEventId: number): Promise<ActivityPauseRecord | undefined> {
    return this.activityState.getActivityPause(key, scheduledEventId);
  }

  setActivityPause(pause: ActivityPauseRecord): Promise<void> {
    return this.activityState.setActivityPause(pause);
  }

  getActivityExecutionState(
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<ActivityExecutionStateRecord | undefined> {
    return this.activityState.getActivityExecutionState(key, scheduledEventId);
  }

  setActivityExecutionState(state: ActivityExecutionStateRecord): Promise<void> {
    return this.activityState.setActivityExecutionState(state);
  }

  clearActivityExecutionState(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    return this.activityState.clearActivityExecutionState(key, scheduledEventId);
  }

  refreshActivityTimeoutTasks(key: WorkflowKey, scheduledEventId: number, tasks: NewTask[]): Promise<void> {
    return this.activityState.refreshActivityTimeoutTasks(key, scheduledEventId, tasks);
  }

  getActivityExecutionOptions(key: WorkflowKey): Promise<Uint8Array | undefined> {
    return this.activityState.getActivityExecutionOptions(key);
  }

  setActivityExecutionOptions(key: WorkflowKey, optionsData: Uint8Array): Promise<void> {
    return this.activityState.setActivityExecutionOptions(key, optionsData);
  }

  clearActivityExecutionOptions(key: WorkflowKey): Promise<void> {
    return this.activityState.clearActivityExecutionOptions(key);
  }

  getScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<Uint8Array | undefined> {
    return this.activityState.getScheduledActivityOptions(key, scheduledEventId);
  }

  setScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number, optionsData: Uint8Array): Promise<void> {
    return this.activityState.setScheduledActivityOptions(key, scheduledEventId, optionsData);
  }

  clearScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    return this.activityState.clearScheduledActivityOptions(key, scheduledEventId);
  }

  hasActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<boolean> {
    return this.activityState.hasActivityExecutionRequest(key, requestType, requestId);
  }

  recordActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<void> {
    return this.activityState.recordActivityExecutionRequest(key, requestType, requestId);
  }

  getActivityExecutionRequestData(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
  ): Promise<Uint8Array | undefined> {
    return this.activityState.getActivityExecutionRequestData(key, requestType, requestId);
  }

  recordActivityExecutionRequestData(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
    requestData: Uint8Array,
  ): Promise<void> {
    return this.activityState.recordActivityExecutionRequestData(key, requestType, requestId, requestData);
  }

  clearActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): Promise<void> {
    return this.activityState.clearActivityExecutionRequestData(key, requestType, requestId);
  }

  updateQueuedActivityTask(
    key: WorkflowKey,
    scheduledEventId: number,
    taskQueue?: string,
    availableAt?: number,
    attempt?: number,
  ): Promise<void> {
    return this.activityState.updateQueuedActivityTask(key, scheduledEventId, taskQueue, availableAt, attempt);
  }

  enqueueWorkflowQuery(
    key: WorkflowKey,
    taskQueue: string,
    queryId: string,
    queryData: Uint8Array,
    expiresAt: number,
    createQueryTask: WorkflowQueryTaskCreation = true,
    historySummary?: import('../history/events.js').WorkflowQueryTaskPolicySummary,
    allowTerminated = false,
  ): Promise<WorkflowQueryEnqueueResult> {
    return this.workflowQueries.enqueueWorkflowQuery(
      key, taskQueue, queryId, queryData, expiresAt, createQueryTask, historySummary, allowTerminated,
    );
  }

  listPendingWorkflowQueries(key: WorkflowKey): Promise<WorkflowQueryRecord[]> {
    return this.workflowQueries.listPendingWorkflowQueries(key);
  }

  countPendingWorkflowQueries(key: WorkflowKey): Promise<number> {
    return this.workflowQueries.countPendingWorkflowQueries(key);
  }

  getWorkflowQuery(queryId: string): Promise<WorkflowQueryRecord | undefined> {
    return this.workflowQueries.getWorkflowQuery(queryId);
  }

  expireWorkflowQuery(queryId: string): Promise<void> {
    return this.workflowQueries.expireWorkflowQuery(queryId);
  }

  requeueWorkflowQuery(taskToken: string): Promise<boolean> {
    return this.workflowQueries.requeueWorkflowQuery(taskToken);
  }

  listCallbackDeliveries(
    key: WorkflowKey,
    trigger?: CallbackDeliveryRecord['trigger'],
  ): Promise<CallbackDeliveryRecord[]> {
    return this.callbacks.listCallbackDeliveries(key, trigger);
  }

  discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateId: string): Promise<void> {
    return this.callbacks.discardWorkflowUpdateCallbackDeliveries(key, updateId);
  }

  getCallbackDelivery(id: string): Promise<CallbackDeliveryRecord | undefined> {
    return this.callbacks.getCallbackDelivery(id);
  }

  leaseCallbackDelivery(
    namespaceId: string,
    now: number,
    leaseMs: number,
  ): Promise<CallbackDeliveryRecord | undefined> {
    return this.callbacks.leaseCallbackDelivery(namespaceId, now, leaseMs);
  }

  scheduleCallbackHandlerTask(deliveryId: string, leaseOwner: string, task: NewTask): Promise<boolean> {
    return this.callbacks.scheduleCallbackHandlerTask(deliveryId, leaseOwner, task);
  }

  finishCallbackHandlerTask(
    taskToken: string,
    completedAt: number,
    outcome: { success: boolean; permanentFailure?: boolean; retryAt?: number; failure?: Record<string, unknown> },
  ): Promise<boolean> {
    return this.callbacks.finishCallbackHandlerTask(taskToken, completedAt, outcome);
  }

  finishCallbackDelivery(
    id: string,
    leaseOwner: string,
    completedAt: number,
    outcome: {
      success: boolean;
      permanentFailure?: boolean;
      retryAt?: number;
      failure?: Record<string, unknown>;
      blockedReason?: string;
    },
  ): Promise<boolean> {
    return this.callbacks.finishCallbackDelivery(id, leaseOwner, completedAt, outcome);
  }

  getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: AsyncTaskEligibility,
  ): Promise<Record<number, TaskQueueStatsRecord>> {
    return this.taskQueues.getTaskQueueStatsByPriority(namespaceId, taskQueue, kinds, now, windowMs, eligibility);
  }

  async appendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[] = [],
    status?: WorkflowStatus,
    invalidateTasks?: TaskInvalidations,
  ): Promise<void> {
    this.assertStarted();
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const shardIds = [shardId, ...newTasks.map(task =>
      workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount))];
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    await this.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      historyLimitExceeded = await this.appendHistoryInsideTransaction(client, key, events, newTasks, status);
      await this.invalidateTasksInsideTransaction(client, key, invalidateTasks);
    });
    if (historyLimitExceeded) throw historyLimitExceeded;
  }

  async refreshHistoryTasks(
    key: WorkflowKey,
    tasks: NewTask[],
    expectedNextEventId: number,
    taskKinds: readonly TaskKind[],
    options?: HistoryTaskRefreshOptions,
  ): Promise<boolean> {
    this.assertStarted();
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const shardIds = [shardId, ...tasks.map(task =>
      workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount))];
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const refreshed = await this.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.assertNamespaceCanProgress(client, key.namespaceId);
      const workflow = await client.query<{ next_event_id: string | number; state_transition_count: string | number | null }>(
        `SELECT next_event_id, state_transition_count FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (!workflow.rowCount) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (Number(workflow.rows[0]!.next_event_id) !== expectedNextEventId) return false;
      if (options?.expectedStateTransitionCount !== undefined &&
        Number(workflow.rows[0]!.state_transition_count) !== options.expectedStateTransitionCount) return false;
      const invalidations: TaskInvalidation[] = [];
      if (taskKinds.length > 0) {
        const activeTasks = await client.query<{
          task_kind: string;
          scheduled_event_id: string | number;
        }>(`SELECT task_kind, scheduled_event_id FROM tasks
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = ANY($4::text[])
            AND state IN ('queued', 'leased') FOR UPDATE`,
        [key.namespaceId, key.workflowId, key.runId, taskKinds]);
        const seen = new Set<string>();
        for (const task of activeTasks.rows) {
          if (task.task_kind === 'activity' && options?.runningActivityIds.has(Number(task.scheduled_event_id))) continue;
          const identity = `${task.task_kind}:${task.scheduled_event_id}`;
          if (seen.has(identity)) continue;
          seen.add(identity);
          invalidations.push({
            kind: task.task_kind as TaskInvalidation['kind'],
            scheduledEventId: Number(task.scheduled_event_id),
            includeQueued: true,
          });
        }
      }
      await this.invalidateTasksInsideTransaction(client, key, invalidations);
      historyLimitExceeded = await this.appendHistoryInsideTransaction(client, key, [], tasks);
      return true;
    });
    if (historyLimitExceeded) throw historyLimitExceeded;
    return refreshed;
  }

  async appendSignalHistory(
    key: WorkflowKey,
    expectedNextEventId: number,
    events: Uint8Array[],
    newTasks: NewTask[] = [],
    status?: WorkflowStatus,
    requestDeduplication?: WorkflowRequestDeduplication,
    invalidateTasks?: TaskInvalidations,
    mutation?: WorkflowSignalAppendMutation,
  ): Promise<WorkflowSignalAppendResult> {
    this.assertStarted();
    const shardIds = [workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount),
      ...newTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount))];
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const result = await this.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.assertNamespaceCanProgress(client, key.namespaceId);
      const result = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      const workflow = result.rows[0];
      if (!workflow) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (requestDeduplication) {
        const existingRequest = await client.query(`SELECT 1 FROM activity_execution_requests
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
        [key.namespaceId, key.workflowId, key.runId,
          requestDeduplication.requestType, requestDeduplication.requestId]);
        if (existingRequest.rowCount) return 'duplicate';
      }
      if (Number(workflow.next_event_id) !== expectedNextEventId) return 'retry';
      if (mutation?.expectedStateTransitionCount !== undefined) {
        const expected = mutation.expectedStateTransitionCount;
        if (!Number.isSafeInteger(expected) || expected < 0) {
          throw new RangeError('Expected workflow state transition count must be a non-negative safe integer');
        }
        if (Number(workflow.state_transition_count ?? 0) !== expected) return 'retry';
      }
      if (mutation?.expectedActivityExecutionOptionsData !== undefined) {
        const expected = mutation.expectedActivityExecutionOptionsData;
        if (expected !== null && !(expected instanceof Uint8Array)) {
          throw new TypeError('Expected Activity execution options must be a byte array or null');
        }
        const row = await client.query<{ options_data: Buffer }>(`SELECT options_data FROM activity_execution_options
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
        const actual = row.rows[0]?.options_data;
        if (expected === null ? actual !== undefined : !actual || !Buffer.from(actual).equals(Buffer.from(expected))) {
          return 'retry';
        }
      }
      if (mutation?.expectedScheduledActivityOptionsData) {
        const { scheduledEventId, optionsData: expected } = mutation.expectedScheduledActivityOptionsData;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1 ||
          expected !== null && !(expected instanceof Uint8Array)) {
          throw new TypeError('Expected scheduled Activity options are invalid');
        }
        const row = await client.query<{ options_data: Buffer }>(`SELECT options_data FROM scheduled_activity_options
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        const actual = row.rows[0]?.options_data;
        if (expected === null ? actual !== undefined : !actual || !Buffer.from(actual).equals(Buffer.from(expected))) {
          return 'retry';
        }
      }
      if (requestDeduplication) {
        const inserted = await client.query(`INSERT INTO activity_execution_requests(
            namespace_id, workflow_id, run_id, request_type, request_id, created_at
          ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
        [key.namespaceId, key.workflowId, key.runId,
          requestDeduplication.requestType, requestDeduplication.requestId, Date.now()]);
        if (!inserted.rowCount) return 'duplicate';
      }
      const leasedWorkflowTask = !mutation?.workflowUpdateCallbacksCloseEvent && events.length > 0 &&
        (status === undefined || status === 'running' || status === 'paused') &&
        !workflowHistoryClosesExecution(events) ? await client.query(`SELECT 1 FROM tasks AS task
        LEFT JOIN workflow_events AS started ON started.namespace_id = task.namespace_id
          AND started.workflow_id = task.workflow_id AND started.run_id = task.run_id
          AND started.event_id = task.started_event_id
        WHERE task.namespace_id = $1 AND task.workflow_id = $2 AND task.run_id = $3
          AND task.task_kind = 'workflow' AND task.state IN ('leased', 'queued')
          AND (started.event_id IS NOT NULL OR task.transient_history_json IS NOT NULL) LIMIT 1`,
      [key.namespaceId, key.workflowId, key.runId]) : undefined;
      const eventsToAppend = leasedWorkflowTask?.rowCount ? [] : events;
      if (leasedWorkflowTask?.rowCount) {
        const sequenceResult = await client.query<{ sequence_id: string | number }>(`SELECT COALESCE(MAX(sequence_id), 0) AS sequence_id
          FROM workflow_buffered_events WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
        const nextSequence = Number(sequenceResult.rows[0]?.sequence_id ?? 0) + 1;
        for (let index = 0; index < events.length; index += 1) {
          await client.query(`INSERT INTO workflow_buffered_events(
              namespace_id, workflow_id, run_id, sequence_id, event_data
            ) VALUES ($1, $2, $3, $4, $5)`, [
            key.namespaceId, key.workflowId, key.runId, nextSequence + index,
            Buffer.from(historyEventWithId(events[index]!, 0)),
          ]);
        }
      }
      if (mutation?.replaceActivityTimeoutsForScheduledEventId !== undefined) {
        const scheduledEventId = mutation.replaceActivityTimeoutsForScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity timeout replacement event ID must be a positive safe integer');
        }
        await this.invalidateTasksInsideTransaction(client, key, {
          kind: 'timeout', scheduledEventId, includeQueued: true,
        });
      }
      if (mutation?.replaceActivityTasksForScheduledEventId !== undefined) {
        const scheduledEventId = mutation.replaceActivityTasksForScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity task replacement event ID must be a positive safe integer');
        }
        await this.invalidateTasksInsideTransaction(client, key, {
          kind: 'activity', scheduledEventId, includeQueued: true,
        });
      }
      if (mutation?.replaceWorkflowStartDelayTask) {
        await this.invalidateTasksInsideTransaction(client, key, {
          kind: 'timeout', scheduledEventId: 1, timeoutType: 'workflow-start-delay', includeQueued: true,
        });
      }
      historyLimitExceeded = await this.appendHistoryInsideTransaction(client, key, eventsToAppend, newTasks, status);
      if (!historyLimitExceeded && mutation?.workflowUpdateCallbacksCloseEvent) {
        await this.callbacks.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(
          client,
          key,
          mutation.workflowUpdateCallbacksCloseEvent.eventId,
          mutation.workflowUpdateCallbacksCloseEvent.eventTime,
        );
      }
      await this.invalidateTasksInsideTransaction(client, key, invalidateTasks);
      if (!historyLimitExceeded && mutation?.queuedActivityTaskUpdate) {
        const update = mutation.queuedActivityTaskUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1 ||
          (update.availableAt !== undefined && (!Number.isSafeInteger(update.availableAt) ||
            !Number.isFinite(new Date(update.availableAt).getTime()))) ||
          (update.attempt !== undefined && (!Number.isSafeInteger(update.attempt) || update.attempt < 0 ||
            update.attempt > 2_147_483_647)) ||
          (update.refreshPriority !== undefined && typeof update.refreshPriority !== 'boolean') ||
          (update.priority !== undefined && (!Number.isSafeInteger(update.priority.priorityKey) ||
            update.priority.priorityKey < 1 || update.priority.priorityKey > 5 ||
            typeof update.priority.fairnessKey !== 'string' ||
            Buffer.byteLength(update.priority.fairnessKey, 'utf8') > 64 ||
            !isValidMatchingTaskFairnessWeight(update.priority.fairnessWeight, true))) ||
          (update.taskQueue === undefined && update.availableAt === undefined && update.attempt === undefined &&
            update.refreshPriority !== true && update.priority === undefined) ||
          (update.taskQueue !== undefined && (typeof update.taskQueue !== 'string' || update.taskQueue.length === 0))) {
          throw new RangeError('Activity task update fields are invalid');
        }
        const updatedTasks = await client.query<TaskRow>(`UPDATE tasks SET task_queue = COALESCE($1::text, task_queue),
            available_at = COALESCE($2::bigint, available_at), attempt = COALESCE($3::integer, attempt)
          WHERE namespace_id = $4 AND workflow_id = $5 AND run_id = $6 AND scheduled_event_id = $7
            AND task_kind = 'activity' AND state = 'queued' RETURNING *`,
        [update.taskQueue ?? null, update.availableAt ?? null, update.attempt ?? null,
          key.namespaceId, key.workflowId, key.runId, update.scheduledEventId]);
        for (const task of updatedTasks.rows) {
          const priority = await this.taskQueues.taskPriority(client, {
            namespaceId: task.namespace_id,
            workflowId: task.workflow_id,
            runId: task.run_id,
            kind: task.task_kind,
            taskQueue: task.task_queue,
            scheduledEventId: Number(task.scheduled_event_id),
          }, {
            priorityKey: Number(task.priority_key),
            fairnessKey: task.fairness_key,
            fairnessWeight: Number(task.fairness_weight),
          });
          const reprioritized = await client.query<TaskRow>(`UPDATE tasks SET priority_key = $1,
              fairness_key = $2, fairness_weight = $3 WHERE id = $4 RETURNING *`,
          [priority.priorityKey, priority.fairnessKey, priority.fairnessWeight, task.id]);
          if (reprioritized.rows[0]) await this.taskQueues.writeMatchingTaskSnapshot(client, reprioritized.rows[0]);
        }
      }
      if (!historyLimitExceeded && mutation?.activityExecutionStateUpdate) {
        await this.activityState.setActivityExecutionStateInsideTransaction(client, mutation.activityExecutionStateUpdate);
      }
      if (!historyLimitExceeded && mutation?.activityExecutionStateClearScheduledEventId !== undefined) {
        const scheduledEventId = mutation.activityExecutionStateClearScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity execution state clear event ID must be a positive safe integer');
        }
        await this.activityState.clearActivityExecutionStateInsideTransaction(client, key, scheduledEventId);
      }
      if (!historyLimitExceeded && mutation?.activityExecutionOptionsUpdate !== undefined) {
        const optionsData = mutation.activityExecutionOptionsUpdate;
        if (optionsData === null) {
          const deleted = await client.query(`DELETE FROM activity_execution_options
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, key.runId]);
          if (deleted.rowCount) await client.query(`UPDATE workflow_executions
            SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, key.runId]);
        } else {
          if (!(optionsData instanceof Uint8Array)) throw new TypeError('Activity execution options must be a byte array');
          await client.query(`INSERT INTO activity_execution_options(namespace_id, workflow_id, run_id, options_data, updated_at)
            VALUES ($1, $2, $3, $4, $5) ON CONFLICT(namespace_id, workflow_id, run_id)
            DO UPDATE SET options_data = EXCLUDED.options_data, updated_at = EXCLUDED.updated_at`,
          [key.namespaceId, key.workflowId, key.runId, Buffer.from(optionsData), Date.now()]);
          await client.query(`UPDATE workflow_executions SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, key.runId]);
        }
      }
      if (!historyLimitExceeded && mutation?.scheduledActivityOptionsUpdate) {
        const update = mutation.scheduledActivityOptionsUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options event ID must be a positive safe integer');
        }
        if (update.optionsData === null) {
          const deleted = await client.query(`DELETE FROM scheduled_activity_options
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
          [key.namespaceId, key.workflowId, key.runId, update.scheduledEventId]);
          if (deleted.rowCount) await client.query(`UPDATE workflow_executions
            SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, key.runId]);
        } else {
          if (!(update.optionsData instanceof Uint8Array)) throw new TypeError('Scheduled Activity options must be a byte array');
          await client.query(`INSERT INTO scheduled_activity_options(
              namespace_id, workflow_id, run_id, scheduled_event_id, options_data, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
            DO UPDATE SET options_data = EXCLUDED.options_data, updated_at = EXCLUDED.updated_at`,
          [key.namespaceId, key.workflowId, key.runId, update.scheduledEventId,
            Buffer.from(update.optionsData), Date.now()]);
          await client.query(`UPDATE workflow_executions SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, key.runId]);
        }
      }
      if (!historyLimitExceeded && mutation?.activityPauseUpdate) {
        await this.activityState.setActivityPauseInsideTransaction(client, mutation.activityPauseUpdate, false);
      }
      if (!historyLimitExceeded && mutation?.workflowRuleApplicationUpdates) {
        for (const application of mutation.workflowRuleApplicationUpdates) {
          await this.workflowRules.recordWorkflowRuleApplicationInsideTransaction(
            client, key.namespaceId, application.ruleId, key, application.scheduledEventId, false,
          );
        }
      }
      if (!historyLimitExceeded && mutation?.activityHeartbeatUpdate) {
        const update = mutation.activityHeartbeatUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1 ||
          !(update.details instanceof Uint8Array) || !Number.isSafeInteger(update.updatedAt) || update.updatedAt < 0) {
          throw new TypeError('Activity heartbeat update is invalid');
        }
        await client.query(`INSERT INTO activity_heartbeats(
            namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count
          ) VALUES ($1, $2, $3, $4, $5, $6, 0)
          ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
            details = EXCLUDED.details, updated_at = EXCLUDED.updated_at`,
        [key.namespaceId, key.workflowId, key.runId, update.scheduledEventId,
          Buffer.from(update.details), update.updatedAt]);
        await client.query(`UPDATE workflow_executions
          SET state_transition_count = COALESCE(state_transition_count, 0) + 1
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
      }
      if (!historyLimitExceeded && mutation?.clearActivityHeartbeatScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearActivityHeartbeatScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity heartbeat clear event ID must be a positive safe integer');
        }
        const deleted = await client.query(`DELETE FROM activity_heartbeats
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        if (deleted.rowCount) await client.query(`UPDATE workflow_executions
          SET state_transition_count = COALESCE(state_transition_count, 0) + 1
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
      }
      if (!historyLimitExceeded && mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearScheduledActivityOptionsScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options clear event ID must be a positive safe integer');
        }
        const deleted = await client.query(`DELETE FROM scheduled_activity_options
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        if (deleted.rowCount) await client.query(`UPDATE workflow_executions
          SET state_transition_count = COALESCE(state_transition_count, 0) + 1
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
      }
      if (!historyLimitExceeded && mutation?.queuedActivityTaskUpdate?.refreshPriority) {
        const scheduledEventId = mutation.queuedActivityTaskUpdate.scheduledEventId;
        const queuedTasks = await client.query<TaskRow>(`SELECT * FROM tasks
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4
            AND task_kind = 'activity' AND state = 'queued'`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        for (const task of queuedTasks.rows) {
          const priority = await this.taskQueues.taskPriority(client, {
            namespaceId: task.namespace_id,
            workflowId: task.workflow_id,
            runId: task.run_id,
            kind: task.task_kind,
            taskQueue: task.task_queue,
            scheduledEventId: Number(task.scheduled_event_id),
          }, {
            priorityKey: Number(task.priority_key),
            fairnessKey: task.fairness_key,
            fairnessWeight: Number(task.fairness_weight),
          });
          const updated = await client.query<TaskRow>(`UPDATE tasks SET priority_key = $1,
              fairness_key = $2, fairness_weight = $3 WHERE id = $4 RETURNING *`,
          [priority.priorityKey, priority.fairnessKey, priority.fairnessWeight, task.id]);
          if (updated.rows[0]) await this.taskQueues.writeMatchingTaskSnapshot(client, updated.rows[0]);
        }
      }
      if (!historyLimitExceeded && mutation?.clearActivityExecutionRequestData) {
        await client.query(`DELETE FROM activity_execution_requests
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
        [key.namespaceId, key.workflowId, key.runId,
          mutation.clearActivityExecutionRequestData.requestType,
          mutation.clearActivityExecutionRequestData.requestId]);
      }
      if (!historyLimitExceeded && mutation?.activityExecutionRequestDataUpdates?.length) {
        for (const update of mutation.activityExecutionRequestDataUpdates) {
          if (!(update.requestData instanceof Uint8Array)) {
            throw new TypeError('Activity request data must be a byte array');
          }
          await client.query(`INSERT INTO activity_execution_requests(
              namespace_id, workflow_id, run_id, request_type, request_id, request_data, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT(namespace_id, workflow_id, run_id, request_type, request_id)
            DO UPDATE SET request_data = EXCLUDED.request_data, created_at = EXCLUDED.created_at`,
          [key.namespaceId, key.workflowId, key.runId, update.requestType, update.requestId,
            Buffer.from(update.requestData), Date.now()]);
        }
      }
      if (invalidateTasks || (!historyLimitExceeded && (
        mutation?.replaceActivityTimeoutsForScheduledEventId !== undefined ||
        mutation?.replaceActivityTasksForScheduledEventId !== undefined ||
        mutation?.replaceWorkflowStartDelayTask ||
        mutation?.activityPauseUpdate || mutation?.activityHeartbeatUpdate || mutation?.clearActivityHeartbeatScheduledEventId !== undefined ||
        mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined ||
        mutation?.activityExecutionOptionsUpdate !== undefined || mutation?.scheduledActivityOptionsUpdate !== undefined ||
        mutation?.queuedActivityTaskUpdate || mutation?.activityExecutionStateUpdate ||
        mutation?.activityExecutionStateClearScheduledEventId !== undefined ||
        mutation?.clearActivityExecutionRequestData || mutation?.activityExecutionRequestDataUpdates?.length ||
        mutation?.workflowRuleApplicationUpdates?.length
      ))) {
        await this.replication.queueWorkflowReplicationInsideTransaction(client, key);
      }
      return 'appended';
    });
    if (historyLimitExceeded) throw historyLimitExceeded;
    return result;
  }

  private async workerCommandTasksForWorkflowCloseInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    existingTasks: NewTask[],
  ): Promise<NewTask[]> {
    const scheduledEventIds = new Set(existingTasks
      .filter(task => task.kind === 'worker-command')
      .map(task => task.scheduledEventId));
    const queuedCommands = await client.query<{ scheduled_event_id: string | number }>(`SELECT scheduled_event_id FROM tasks
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'worker-command'
        AND task_queue <> '' AND worker_command_task_token IS NOT NULL AND state IN ('queued', 'leased')`,
    [key.namespaceId, key.workflowId, key.runId]);
    for (const task of queuedCommands.rows) scheduledEventIds.add(Number(task.scheduled_event_id));
    const activityStates = await client.query<{
      scheduled_event_id: string | number;
      state_json: ActivityExecutionStateRecord | string;
    }>(`SELECT scheduled_event_id, state_json FROM activity_execution_states
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    const tasks: NewTask[] = [];
    for (const row of activityStates.rows) {
      const scheduledEventId = Number(row.scheduled_event_id);
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId <= 0 || scheduledEventIds.has(scheduledEventId)) continue;
      const state = jsonValue<ActivityExecutionStateRecord>(row.state_json);
      if (state.state !== 'started' || !state.workerControlTaskQueue || !state.workerTaskToken) continue;
      tasks.push({
        ...key,
        kind: 'worker-command',
        taskQueue: state.workerControlTaskQueue,
        scheduledEventId,
        workerCommandTaskToken: state.workerTaskToken,
      });
      scheduledEventIds.add(scheduledEventId);
    }
    return tasks;
  }

  private async appendHistoryInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    status?: WorkflowStatus,
    versioningRevisionNumber?: number,
    versioningTransition?: WorkflowVersioningTransitionUpdate,
    enforceHistoryLimits = true,
    bufferedEventsAlreadyIncluded = false,
  ): Promise<WorkflowHistoryLimitExceededError | undefined> {
    await this.assertNamespaceCanProgress(client, key.namespaceId);
    const result = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId]);
    const workflow = result.rows[0];
    if (!workflow) throw new Error('Unknown workflow execution');
    const namespaceVersion = await client.query<{
      failover_version: string | number;
      is_global_namespace: boolean;
    }>('SELECT failover_version, is_global_namespace FROM namespaces WHERE id = $1', [key.namespaceId]);
    const namespaceRow = namespaceVersion.rows[0];
    if (!namespaceRow) throw new Error(`Namespace ${key.namespaceId} was not found while appending workflow history`);
    const namespaceEventVersion = namespaceRow.is_global_namespace ? Number(namespaceRow.failover_version) : 0;
    const eventId = Number(workflow.next_event_id);
    let effectiveStatus = status;
    let effectiveNewTasks = newTasks;
    let effectiveVersioningRevisionNumber = versioningRevisionNumber;
    let effectiveVersioningTransition = versioningTransition;
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const transientWorkflowTask = workflow.transient_workflow_task_json
      ? jsonValue(workflow.transient_workflow_task_json as string | NonNullable<WorkflowRecord['transientWorkflowTask']>)
      : undefined;
    let firstEventId = eventId;
    let eventsToAppend = events;
    if (isWorkflowTaskBufferableHistoryBatch(events) &&
      (status === undefined || status === 'running' || status === 'paused')) {
      const leasedWorkflowTask = await client.query(`SELECT 1 FROM tasks AS task
        LEFT JOIN workflow_events AS started ON started.namespace_id = task.namespace_id
          AND started.workflow_id = task.workflow_id AND started.run_id = task.run_id
          AND started.event_id = task.started_event_id
        WHERE task.namespace_id = $1 AND task.workflow_id = $2 AND task.run_id = $3
          AND task.task_kind = 'workflow' AND task.state IN ('leased', 'queued')
          AND (started.event_id IS NOT NULL OR task.transient_history_json IS NOT NULL) LIMIT 1`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (leasedWorkflowTask.rowCount) {
        assertBufferedHistoryPosition(events, eventId);
        const sequenceResult = await client.query<{ sequence_id: string | number }>(`SELECT COALESCE(MAX(sequence_id), 0) AS sequence_id
          FROM workflow_buffered_events WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
        const nextSequence = Number(sequenceResult.rows[0]?.sequence_id ?? 0) + 1;
        for (let index = 0; index < events.length; index += 1) {
          await client.query(`INSERT INTO workflow_buffered_events(
              namespace_id, workflow_id, run_id, sequence_id, event_data
            ) VALUES ($1, $2, $3, $4, $5)`, [
            key.namespaceId, key.workflowId, key.runId, nextSequence + index,
            Buffer.from(historyEventWithId(events[index]!, 0)),
          ]);
        }
        eventsToAppend = [];
      }
    }
    if (!transientWorkflowTask && eventsToAppend.length > 0) {
      const scheduledWorkflowTaskEventIds = new Set(eventsToAppend.flatMap(eventData => {
        const event = decodeHistoryEvent(eventData);
        return event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED
          ? [Number(event.eventId)] : [];
      }));
      const schedulesNewWorkflowTask = effectiveNewTasks.some(task =>
        task.kind === 'workflow' && task.namespaceId === key.namespaceId &&
        task.workflowId === key.workflowId && task.runId === key.runId &&
        scheduledWorkflowTaskEventIds.has(task.scheduledEventId));
      if (!bufferedEventsAlreadyIncluded &&
        (schedulesNewWorkflowTask || isWorkflowTaskBufferableHistoryBatch(eventsToAppend))) {
        const bufferedRows = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_buffered_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY sequence_id`,
        [key.namespaceId, key.workflowId, key.runId]);
        if (bufferedRows.rows.length > 0) {
          const eventIdOffset = bufferedRows.rows.length;
          eventsToAppend = historyEventsWithIds(
            [...bufferedRows.rows.map(row => new Uint8Array(row.event_data)), ...eventsToAppend], eventId,
          );
          effectiveNewTasks = effectiveNewTasks.map(task =>
            task.kind === 'workflow' && task.namespaceId === key.namespaceId &&
              task.workflowId === key.workflowId && task.runId === key.runId &&
              scheduledWorkflowTaskEventIds.has(task.scheduledEventId)
              ? { ...task, scheduledEventId: task.scheduledEventId + eventIdOffset }
              : task);
          await client.query(`DELETE FROM workflow_buffered_events
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, key.runId]);
        }
      }
    }
    let materializedTransient = false;
    if (transientWorkflowTask && eventsToAppend.length > 0) {
      const requestedFirstEventId = historyEventId(events[0]!);
      if (requestedFirstEventId === transientWorkflowTask.scheduledEventId) {
        const startedEvent = events[1] ? decodeHistoryEvent(events[1]!) : undefined;
        if (!startedEvent || Number(startedEvent.eventId) !== transientWorkflowTask.startedEventId ||
          startedEvent.eventType !== temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
          throw new WorkflowHistoryConflictError(transientWorkflowTask.startedEventId,
            Number(startedEvent?.eventId ?? requestedFirstEventId + 1));
        }
        firstEventId = transientWorkflowTask.scheduledEventId;
        materializedTransient = true;
      } else if (requestedFirstEventId === eventId) {
        const storedStart = await client.query(`SELECT 1 FROM workflow_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, transientWorkflowTask.startedEventId]);
        if (storedStart.rowCount) {
          materializedTransient = true;
        } else {
          const pending = await client.query<{ transient_history_json: string | null }>(`SELECT transient_history_json FROM tasks
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'workflow'
              AND scheduled_event_id = $4 AND transient_history_json IS NOT NULL AND state IN ('queued', 'leased')
            ORDER BY created_at DESC LIMIT 1`,
          [key.namespaceId, key.workflowId, key.runId, transientWorkflowTask.scheduledEventId]);
          const pendingJson = pending.rows[0]?.transient_history_json;
          if (pendingJson) {
            const suffix = (JSON.parse(pendingJson) as string[])
              .map(value => new Uint8Array(Buffer.from(value, 'base64')));
            eventsToAppend = [...suffix, ...events];
            firstEventId = transientWorkflowTask.scheduledEventId;
            await client.query(`UPDATE tasks SET transient_history_json = NULL
              WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'workflow'
                AND scheduled_event_id = $4 AND transient_history_json IS NOT NULL AND state IN ('queued', 'leased')`,
            [key.namespaceId, key.workflowId, key.runId, transientWorkflowTask.scheduledEventId]);
            materializedTransient = true;
          } else {
            throw new WorkflowHistoryConflictError(transientWorkflowTask.scheduledEventId, requestedFirstEventId);
          }
        }
      }
    }
    for (let index = 0; index < eventsToAppend.length; index++) {
      const expectedEventId = firstEventId + index;
      const actualEventId = historyEventId(eventsToAppend[index]!);
      if (actualEventId !== expectedEventId) {
        throw new WorkflowHistoryConflictError(expectedEventId, actualEventId);
      }
    }
    const previous = eventsToAppend.length > 0
      ? await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id DESC LIMIT 1`,
      [key.namespaceId, key.workflowId, key.runId])
      : undefined;
    const previousEvent = previous?.rows[0]?.event_data;
    const previousDecoded = previousEvent ? decodeHistoryEvent(previousEvent) : undefined;
    const previousVersion = previousEvent ? historyEventVersion(previousEvent, previousDecoded) : undefined;
    const currentEventVersion = namespaceRow.is_global_namespace ? namespaceEventVersion : previousVersion ?? 0;
    const previousTime = previousDecoded
      ? Number(previousDecoded.eventTime?.seconds ?? 0) * 1000 + Number(previousDecoded.eventTime?.nanos ?? 0) / 1_000_000
      : 0;
    let normalized = normalizeEventTimes(eventsToAppend, previousTime)
      .map(eventData => historyEventWithVersion(eventData, currentEventVersion));
    assertHistoryEventVersionsNonDecreasing(normalized, previousVersion);
    const terminalEventTypes = new Set([
      temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
      temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
      temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
      temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
      temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
      temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
    ]);
    const hasTerminalEvent = normalized.some(eventData =>
      terminalEventTypes.has(historyEventType(eventData)));
    const workflowIsOpen = workflow.status === 'running' || workflow.status === 'paused';
    const transactionRemainsOpen = effectiveStatus === undefined ||
      effectiveStatus === 'running' || effectiveStatus === 'paused';
    if (enforceHistoryLimits && workflowIsOpen && transactionRemainsOpen &&
      !hasTerminalEvent && normalized.length > 0) {
      const namespaceResult = await client.query<{ name: string }>('SELECT name FROM namespaces WHERE id = $1',
        [key.namespaceId]);
      const namespaceName = namespaceResult.rows[0]?.name ?? key.namespaceId;
      const limits = this.workflowHistoryLimitsProvider(namespaceName);
      const projectedSizeBytes = Number(workflow.history_size_bytes ?? 0) +
        normalized.reduce((size, event) => size + event.byteLength, 0);
      const projectedCount = firstEventId + normalized.length - 1;
      const sizeExceeded = projectedSizeBytes > limits.sizeErrorBytes;
      const countExceeded = projectedCount > limits.countError;
      const limitKind = workflowHistoryLimitExceeded(projectedSizeBytes, projectedCount, limits);
      if (sizeExceeded) {
        logWorkflowHistoryLimitWarning('size', namespaceName, key.workflowId, key.runId,
          projectedSizeBytes, projectedCount, limits.sizeErrorBytes, true);
      } else if (projectedSizeBytes > limits.sizeWarnBytes) {
        logWorkflowHistoryLimitWarning('size', namespaceName, key.workflowId, key.runId,
          projectedSizeBytes, projectedCount, limits.sizeWarnBytes);
      }
      if (!sizeExceeded && countExceeded) {
        logWorkflowHistoryLimitWarning('count', namespaceName, key.workflowId, key.runId,
          projectedSizeBytes, projectedCount, limits.countError, true);
      } else if (!sizeExceeded && projectedCount > limits.countWarn) {
        logWorkflowHistoryLimitWarning('count', namespaceName, key.workflowId, key.runId,
          projectedSizeBytes, projectedCount, limits.countWarn);
      }
      if (limitKind) {
        historyLimitExceeded = new WorkflowHistoryLimitExceededError(limitKind);
        const transientPrefixLength = materializedTransient && transientWorkflowTask &&
          eventsToAppend.length >= 2 &&
          historyEventId(eventsToAppend[0]!) === transientWorkflowTask.scheduledEventId
          ? 2 : 0;
        const transientPrefix = eventsToAppend.slice(0, transientPrefixLength);
        const terminationEventId = transientPrefixLength > 0
          ? firstEventId + transientPrefixLength
          : eventId;
        eventsToAppend = [
          ...transientPrefix,
          historyEvent(terminationEventId,
            temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
            'workflowExecutionTerminatedEventAttributes', {
              reason: historyLimitExceeded.message,
              identity: 'history-service',
              cause: 0,
            }),
        ];
        if (transientPrefixLength === 0) firstEventId = eventId;
        normalized = normalizeEventTimes(eventsToAppend, previousTime)
          .map(eventData => historyEventWithVersion(eventData, currentEventVersion));
        assertHistoryEventVersionsNonDecreasing(normalized, previousVersion);
        effectiveStatus = 'terminated';
        // The termination replaces the append, so none of its tasks apply; the close adds the tasks every
        // termination carries: the parent's child-close notification and the children's parent close policies
        // (worker-command tasks are added below for every terminal append).
        const history = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
        [key.namespaceId, key.workflowId, key.runId]);
        effectiveNewTasks = workflowCloseRelationTasks(key, history.rows.map(row => new Uint8Array(row.event_data)));
        effectiveVersioningRevisionNumber = undefined;
        effectiveVersioningTransition = undefined;
      }
    }
    await this.insertEvents(client, key, normalized, firstEventId);
    const appended = { firstEventId, events: normalized };
    for (const eventData of normalized) {
      await this.visibility.indexSearchAttributeEvent(client, key, eventData, false, appended);
      await this.callbacks.registerCallbackDeliveriesFromEventInsideTransaction(client, key, eventData, workflow.workflow_type);
      await this.callbacks.triggerCallbackDeliveriesFromEventInsideTransaction(client, key, workflow.workflow_type, eventData);
    }
    for (const eventData of normalized) {
      const event = decodeHistoryEvent(eventData);
      const attributes = activityOutcomeAttributes(eventData);
      if (!attributes) continue;
      const retrying = (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
        Number(attributes?.retryState ?? 0) === temporal.api.enums.v1.RetryState.RETRY_STATE_IN_PROGRESS;
      if (retrying) continue;
      const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
      if (scheduledEventId <= 0) continue;
      await this.activityState.clearActivityExecutionStateInsideTransaction(client, key, scheduledEventId);
    }
    const terminal = effectiveStatus !== undefined &&
      effectiveStatus !== 'running' && effectiveStatus !== 'paused';
    if (terminal || workflowHistoryClosesExecution(normalized)) await client.query(`DELETE FROM workflow_buffered_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    const finalTime = normalized.at(-1) ? decodeHistoryEvent(normalized.at(-1)!).eventTime : undefined;
    let versioningBehavior: number | undefined;
    for (const eventData of normalized) {
      if (historyEventType(eventData) !==
        temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) continue;
      versioningBehavior = Number(eventAttributes(eventData, 'workflowTaskCompletedEventAttributes')?.versioningBehavior ??
        temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED);
    }
    const closedAt = finalTime
      ? Math.max(Number(workflow.start_time),
        Number(finalTime.seconds ?? 0) * 1000 + Number(finalTime.nanos ?? 0) / 1_000_000)
      : Date.now();
    await client.query(`UPDATE workflow_executions SET next_event_id = $1,
        status = COALESCE($2, status), close_time = CASE WHEN $3 THEN $4 ELSE close_time END,
        state_transition_count = state_transition_count + 1,
        versioning_revision_number = COALESCE($5, versioning_revision_number),
        versioning_behavior = COALESCE($8, versioning_behavior),
        versioning_transition_active = COALESCE($6, versioning_transition_active),
        versioning_transition_target = CASE WHEN $6 IS NULL THEN versioning_transition_target
          WHEN $6 THEN $7::jsonb ELSE NULL END
      WHERE namespace_id = $9 AND workflow_id = $10 AND run_id = $11`,
    [firstEventId + normalized.length, effectiveStatus ?? null, terminal, closedAt,
      effectiveVersioningRevisionNumber ?? null, effectiveVersioningTransition?.active ?? null,
      effectiveVersioningTransition?.target == null ? null : JSON.stringify(effectiveVersioningTransition.target),
      versioningBehavior ?? null,
      key.namespaceId, key.workflowId, key.runId]);
    if (terminal) {
      await client.query(`UPDATE workflow_executions SET workflow_task_heartbeat_started_at = NULL
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
    }
    if (materializedTransient) {
      await client.query(`UPDATE workflow_executions SET transient_workflow_task_json = NULL
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
      await client.query(`UPDATE tasks SET transient_history_json = NULL
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'workflow'
          AND scheduled_event_id = $4 AND state IN ('queued', 'leased')`,
      [key.namespaceId, key.workflowId, key.runId, transientWorkflowTask!.scheduledEventId]);
    }
    const timeSkipping = workflowTimeSkippingState(normalized);
    const fastForwardCompleted = normalized.some(eventData => {
      const event = decodeHistoryEvent(eventData);
      return event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED &&
        eventAttributes(eventData,
          'workflowExecutionTimeSkippingTransitionedEventAttributes')?.disabledAfterFastForward === true;
    });
    const currentStatus = effectiveStatus ?? workflow.status;
    if (!fastForwardCompleted && timeSkipping === true && (currentStatus === 'running' || currentStatus === 'paused')) {
      await client.query(`INSERT INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
        VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [key.namespaceId, key.workflowId, key.runId]);
    } else if (timeSkipping === false || fastForwardCompleted || terminal) {
      await client.query(`DELETE FROM workflow_time_skipping
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`, [key.namespaceId, key.workflowId, key.runId]);
    }
    // A run is archived when it closes, as on SQLite: retention archival (WorkflowService.processDueWorkflowRetention)
    // reads the archived record of a closed run before deleting it, and reports a closed run without one as a failure.
    if (terminal) await this.archival.archiveWorkflowInsideTransaction(client, key);
    const tasksToInsert = terminal
      ? [...effectiveNewTasks, ...await this.workerCommandTasksForWorkflowCloseInsideTransaction(client, key, effectiveNewTasks)]
      : effectiveNewTasks;
    if (tasksToInsert.length) {
      for (const task of tasksToInsert) {
        if (task.kind !== 'workflow' || Number(task.attempt ?? 0) !== 0) continue;
        const stale = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL,
            lease_until = NULL, transient_history_json = NULL
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'workflow'
            AND attempt > 0 AND scheduled_event_id < $4 AND started_event_id IS NULL
            AND state IN ('queued', 'leased') RETURNING *`,
        [key.namespaceId, key.workflowId, key.runId, task.scheduledEventId]);
        for (const row of stale.rows) {
          if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
            await this.taskQueues.writeMatchingTaskSnapshot(client, row, 'completed');
          }
        }
      }
      await this.insertTasks(client, tasksToInsert, {
        priorityKey: Number(workflow.priority_key),
        fairnessKey: workflow.fairness_key,
        fairnessWeight: Number(workflow.fairness_weight),
      });
    }
    if (terminal && transientWorkflowTask) {
      await client.query(`UPDATE workflow_executions SET transient_workflow_task_json = NULL
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
    }
    if (terminal) await this.activityState.clearActivityExecutionStateInsideTransaction(client, key);
    for (const eventData of normalized) {
      const attributes = eventAttributes(eventData, 'workflowExecutionOptionsUpdatedEventAttributes');
      if (attributes?.priority === undefined) continue;
      const priority = priorityValues(attributes.priority as Record<string, unknown>);
      await client.query(`UPDATE workflow_executions SET priority_key = $1, fairness_key = $2, fairness_weight = $3
        WHERE namespace_id = $4 AND workflow_id = $5 AND run_id = $6`,
      [priority.priorityKey, priority.fairnessKey, priority.fairnessWeight,
        key.namespaceId, key.workflowId, key.runId]);
    }
    if (terminal) await this.taskQueues.completeOutstandingMatchingTasks(client, key);
    await this.replication.queueWorkflowReplicationInsideTransaction(client, key);
    await this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(client, key);
    return historyLimitExceeded;
  }

  leaseTaskAndAppendHistory(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: AsyncTaskLeaseDuration,
    buildStartedEvent: AsyncStartedEventFactory,
    canLease?: AsyncTaskEligibility,
    appendStartedEvent?: boolean,
    queueConfigOverrides?: Record<string, unknown>,
  ): Promise<{ task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined> {
    return this.taskLifecycle.leaseTaskAndAppendHistory(
      namespaceId,
      taskQueue,
      kind,
      owner,
      leaseMs,
      buildStartedEvent,
      canLease,
      appendStartedEvent,
      queueConfigOverrides,
    );
  }

  leaseTask(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number,
  ): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.leaseTask(namespaceId, taskQueue, kind, owner, leaseMs);
  }

  requeueExpiredTasks(now: number): Promise<number> {
    return this.taskLifecycle.requeueExpiredTasks(now);
  }

  getTaskState(
    key: WorkflowKey,
    scheduledEventId: number,
    kind: NewTask['kind'],
    timeoutType?: NewTask['timeoutType'],
  ): Promise<TaskStateRecord | undefined> {
    return this.taskLifecycle.getTaskState(key, scheduledEventId, kind, timeoutType);
  }

  getLeasedActivityTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getLeasedActivityTask(key, scheduledEventId);
  }

  getLeasedWorkflowTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getLeasedWorkflowTask(key, scheduledEventId);
  }

  completeTask(taskToken: string): Promise<void> {
    return this.taskLifecycle.completeTask(taskToken);
  }

  completeTaskAndAppendHistory(
    taskToken: string,
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteTaskOptions = {},
  ): Promise<boolean> {
    return this.taskLifecycle.completeTaskAndAppendHistory(
      taskToken,
      key,
      events,
      options,
    );
  }

  completeSpeculativeWorkflowTaskAndAppendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteSpeculativeWorkflowTaskOptions = {},
  ): Promise<boolean> {
    return this.taskLifecycle.completeSpeculativeWorkflowTaskAndAppendHistory(key, events, options);
  }

  getTaskStartInfo(taskId: string): Promise<TaskStartInfo | undefined> {
    return this.taskLifecycle.getTaskStartInfo(taskId);
  }

  getTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getTaskByToken(taskToken);
  }

  getNexusTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getNexusTaskByToken(taskToken);
  }

  startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined> {
    return this.taskLifecycle.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent);
  }

  startQueuedTaskAndAppendHistory(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
    expectedMatchingRevision: number,
  ): Promise<LeasedTaskStartResult | undefined> {
    return this.taskLifecycle.startQueuedTaskAndAppendHistory(
      taskId,
      taskToken,
      attempt,
      leaseUntil,
      requestId,
      buildStartedEvent,
      expectedMatchingRevision,
    );
  }

  leaseQueuedMatchingTask(
    taskId: string,
    expectedKind: Extract<MatchingTaskKind, 'workflow-query' | 'nexus' | 'nexus-cancel' | 'nexus-handler-callback'>,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    expectedMatchingRevision: number,
  ): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.leaseQueuedMatchingTask(
      taskId,
      expectedKind,
      taskToken,
      attempt,
      leaseUntil,
      requestId,
      expectedMatchingRevision,
    );
  }

  claimMatchingTaskOutbox(now: number, leaseMs: number, limit: number): Promise<MatchingTaskOutboxRecord[]> {
    return this.taskQueues.claimMatchingTaskOutbox(now, leaseMs, limit);
  }

  listMatchingTaskOutboxSnapshots(afterTaskId: string, limit: number): Promise<MatchingTaskSnapshot[]> {
    return this.taskQueues.listMatchingTaskOutboxSnapshots(afterTaskId, limit);
  }

  completeMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, undeliverableError?: string): Promise<boolean> {
    return this.taskQueues.completeMatchingTaskOutbox(taskId, revision, leaseUntil, undeliverableError);
  }

  retryMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, availableAt: number, error: string): Promise<boolean> {
    return this.taskQueues.retryMatchingTaskOutbox(taskId, revision, leaseUntil, availableAt, error);
  }

  claimWorkerVersioningProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkerVersioningProjectionOutboxRecord[]> {
    return this.workerVersioning.claimWorkerVersioningProjectionOutbox(now, leaseMs, limit);
  }

  completeWorkerVersioningProjectionOutbox(
    namespaceId: string, taskQueue: string, revision: number, leaseUntil: number,
    undeliverableError?: string,
  ): Promise<boolean> {
    return this.workerVersioning.completeWorkerVersioningProjectionOutbox(
      namespaceId, taskQueue, revision, leaseUntil, undeliverableError,
    );
  }

  retryWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    return this.workerVersioning.retryWorkerVersioningProjectionOutbox(
      namespaceId,
      taskQueue,
      revision,
      leaseUntil,
      availableAt,
      error,
    );
  }

  claimWorkflowVisibilityProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkflowVisibilityProjectionClaimResult['items']> {
    return this.visibility.claimWorkflowVisibilityProjectionOutbox(now, leaseMs, limit);
  }

  claimWorkflowVisibilityProjectionOutboxWithDiagnostics(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkflowVisibilityProjectionClaimResult> {
    return this.visibility.claimWorkflowVisibilityProjectionOutboxWithDiagnostics(now, leaseMs, limit);
  }

  completeWorkflowVisibilityProjectionOutbox(key: WorkflowKey, revision: number, leaseUntil: number): Promise<boolean> {
    return this.visibility.completeWorkflowVisibilityProjectionOutbox(key, revision, leaseUntil);
  }

  retryWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    return this.visibility.retryWorkflowVisibilityProjectionOutbox(key, revision, leaseUntil, availableAt, error);
  }

  getWorkflowVisibilitySnapshot(
    key: WorkflowKey,
  ): Promise<import('./workflow-visibility.js').WorkflowVisibilityDocument | undefined> {
    return this.visibility.getWorkflowVisibilitySnapshot(key);
  }

  private workflowStartTasks(input: WorkflowStart): NewTask[] {
    return [
      ...(input.scheduleWorkflowTask === false ? [] : [{
        namespaceId: input.namespaceId,
        workflowId: input.workflowId,
        runId: input.runId,
        kind: 'workflow' as const,
        taskQueue: input.startTaskQueue ?? input.taskQueue,
        scheduledEventId: input.taskScheduledEventId,
        availableAt: input.startTaskAvailableAt ?? input.startedAt,
      }]),
      ...(input.additionalTasks ?? []),
    ];
  }

  private async insertWorkflowInsideTransaction(client: PoolClient, input: WorkflowStart): Promise<boolean> {
    if (input.events.length === 0) throw new Error('A workflow start must include its initial history event');
    if (!Number.isSafeInteger(input.taskScheduledEventId) || input.taskScheduledEventId < 1) {
      throw new Error('Workflow start task scheduled event ID must be a positive integer');
    }
    await this.assertNamespaceCanProgress(client, input.namespaceId);
    const current = await client.query<{ status: WorkflowStatus }>(`SELECT status FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2
      ORDER BY CASE WHEN status IN ('running', 'paused') THEN 0 ELSE 1 END,
        start_time DESC, run_id DESC LIMIT 1 FOR UPDATE`,
    [input.namespaceId, input.workflowId]);
    if (current.rows[0]?.status === 'running' || current.rows[0]?.status === 'paused') return false;
    if (input.requestId) {
      const duplicate = await client.query(`SELECT 1 FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND request_id = $3 LIMIT 1`,
      [input.namespaceId, input.workflowId, input.requestId]);
      if (duplicate.rowCount) return false;
    }
    const shardId = workflowHistoryShardId(input.namespaceId, input.workflowId, this.historyShardCount);
    let priority = workflowPriority(input.events[0]);
    for (const event of input.events) {
      const updatedPriority = eventAttributes(event, 'workflowExecutionOptionsUpdatedEventAttributes')?.priority as
        Record<string, unknown> | undefined;
      if (updatedPriority !== undefined) priority = priorityValues(updatedPriority);
    }
    const startAttributes = eventAttributes(input.events[0]!, 'workflowExecutionStartedEventAttributes');
    const inheritedSessionInfo = startAttributes?.inheritedSessionInfo as { workerQueue?: unknown } | undefined;
    const stickyTaskQueue = String(input.stickyTaskQueue ?? inheritedSessionInfo?.workerQueue ?? '');
    const executionTime = input.startedAt + durationMilliseconds(startAttributes?.firstWorkflowTaskBackoff);
    const namespaceVersion = await client.query<{
      failover_version: string | number;
      is_global_namespace: boolean;
    }>('SELECT failover_version, is_global_namespace FROM namespaces WHERE id = $1', [input.namespaceId]);
    const namespaceFailoverVersion = namespaceVersion.rows[0]?.failover_version;
    if (namespaceFailoverVersion === undefined) {
      throw new Error(`Namespace ${input.namespaceId} was not found while starting workflow`);
    }
    const currentVersion = namespaceVersion.rows[0]!.is_global_namespace ? Number(namespaceFailoverVersion) : 0;
    const versionedEvents = historyEventsForWorkflowStart(
      input.events, currentVersion, input.newEventVersionStartId, input.startFailoverVersion,
    );
    const startFailoverVersion = input.startFailoverVersion === undefined
      ? historyEventVersionNumber(versionedEvents[0]!) ?? null : input.startFailoverVersion;
    if (startFailoverVersion !== null && (!Number.isSafeInteger(startFailoverVersion) || startFailoverVersion < 0)) {
      throw new RangeError('Workflow start failover version must be a non-negative safe integer');
    }
    await client.query(`INSERT INTO workflow_executions(
        namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
        sticky_schedule_to_start_timeout_ms, request_id, status, next_event_id, start_time, start_failover_version,
        execution_time, close_time,
        history_size_bytes, state_transition_count, priority_key, fairness_key, fairness_weight, versioning_revision_number
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8, 'running', $9, $10, $11, $12, NULL, 0, 1, $13, $14, $15, $16)`,
    [input.namespaceId, input.workflowId, input.runId, shardId, input.workflowType, input.taskQueue, stickyTaskQueue,
      input.requestId, input.taskScheduledEventId + 1, input.startedAt, startFailoverVersion, executionTime,
      priority.priorityKey, priority.fairnessKey, priority.fairnessWeight,
      input.versioningRevisionNumber ?? 0]);
    await this.insertEvents(client, input, versionedEvents, 1);
    const key = { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId };
    const appended = { firstEventId: 1, events: versionedEvents };
    for (const eventData of versionedEvents) {
      await this.visibility.indexSearchAttributeEvent(client, key, eventData, false, appended);
      await this.callbacks.registerCallbackDeliveriesFromEventInsideTransaction(client, key, eventData, input.workflowType);
    }
    if (workflowTimeSkippingState(versionedEvents) === true) {
      await client.query(`INSERT INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
        VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [input.namespaceId, input.workflowId, input.runId]);
    }
    const tasks = this.workflowStartTasks(input);
    if (tasks.length) await this.insertTasks(client, tasks, priority);
    await this.replication.queueWorkflowReplicationInsideTransaction(client, {
      namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId,
    });
    await this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(client, {
      namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId,
    });
    return true;
  }

  private async invalidateTasksInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    invalidations?: TaskInvalidations,
  ): Promise<void> {
    if (!invalidations) return;
    for (const invalidation of Array.isArray(invalidations) ? invalidations : [invalidations]) {
      let result;
      if (invalidation.kind === 'workflow') {
        await this.rollbackTransientWorkflowTaskInsideTransaction(
          client, key, invalidation.scheduledEventId, invalidation.startedEventId, invalidation.attempt,
        );
      }
      if (invalidation.includeQueued) {
        const clauses: string[] = [];
        const values: unknown[] = [key.namespaceId, key.workflowId, key.runId,
          invalidation.kind, invalidation.scheduledEventId];
        if (invalidation.timeoutType !== undefined) {
          values.push(invalidation.timeoutType);
          clauses.push(` AND timeout_type = $${values.length}`);
        }
        if (invalidation.attempt !== undefined) {
          values.push(invalidation.attempt);
          clauses.push(` AND attempt = $${values.length}`);
        }
        result = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL,
            transient_history_json = NULL
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
            AND task_kind = $4 AND scheduled_event_id = $5${clauses.join('')} AND state IN ('queued', 'leased') RETURNING *`,
        values);
      } else if (invalidation.startedEventId !== undefined) {
        const clauses: string[] = [];
        const values: unknown[] = [key.namespaceId, key.workflowId, key.runId, invalidation.kind,
          invalidation.scheduledEventId, invalidation.startedEventId];
        if (invalidation.timeoutType !== undefined) {
          values.push(invalidation.timeoutType);
          clauses.push(` AND timeout_type = $${values.length}`);
        }
        if (invalidation.attempt !== undefined) {
          values.push(invalidation.attempt);
          clauses.push(` AND attempt = $${values.length}`);
        }
        result = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL,
            transient_history_json = NULL
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = $4
            AND scheduled_event_id = $5 AND started_event_id = $6${clauses.join('')} AND state = 'leased' RETURNING *`,
        values);
      } else {
        continue;
      }
      for (const row of result.rows) {
        if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
          await this.taskQueues.writeMatchingTaskSnapshot(client, row, 'completed');
        }
      }
    }
  }

  private async rollbackTransientWorkflowTaskInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    scheduledEventId: number,
    startedEventId?: number,
    attempt?: number,
  ): Promise<void> {
    const result = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId]);
    const workflow = result.rows[0] ? workflowRecord(result.rows[0]) : undefined;
    const transient = workflow?.transientWorkflowTask;
    if (!workflow || !transient || transient.scheduledEventId !== scheduledEventId ||
      (startedEventId !== undefined && transient.startedEventId !== startedEventId) ||
      (attempt !== undefined && transient.attempt !== attempt)) return;
    const started = await client.query(`SELECT 1 FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id = $4`,
    [key.namespaceId, key.workflowId, key.runId, transient.startedEventId]);
    if (started.rowCount) return;
    if (workflow.nextEventId !== transient.startedEventId + 1) {
      throw new Error(`Cannot roll back transient workflow task ${scheduledEventId} after history advanced`);
    }
    await client.query(`UPDATE workflow_executions SET next_event_id = $1, transient_workflow_task_json = NULL
      WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
    [transient.scheduledEventId, key.namespaceId, key.workflowId, key.runId]);
    await client.query(`UPDATE tasks SET transient_history_json = NULL
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'workflow'
        AND scheduled_event_id = $4 AND started_event_id = $5`,
    [key.namespaceId, key.workflowId, key.runId, transient.scheduledEventId, transient.startedEventId]);
  }

  private async updateStickyTaskQueueInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    update: WorkflowStickyQueueUpdate | null,
    incrementTransition = true,
  ): Promise<void> {
    await this.assertNamespaceCanProgress(client, key.namespaceId);
    const execution = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId]);
    const workflow = execution.rows[0];
    if (!workflow) throw new Error('Unknown workflow execution');
    const now = Date.now();
    if (!update?.taskQueue) {
      if (!workflow.sticky_task_queue) return;
      const moved = await client.query<TaskRow>(`UPDATE tasks SET task_queue = $1, available_at = LEAST(available_at, $2)
        WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND task_kind = 'workflow'
          AND state = 'queued' AND task_queue = $6 RETURNING *`,
      [workflow.task_queue, now, key.namespaceId, key.workflowId, key.runId, workflow.sticky_task_queue]);
      for (const row of moved.rows) await this.taskQueues.writeMatchingTaskSnapshot(client, row);
      const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'timeout'
          AND timeout_type = 'workflow-sticky-schedule-to-start' AND state IN ('queued', 'leased') RETURNING *`,
      [key.namespaceId, key.workflowId, key.runId]);
      for (const row of completed.rows) {
        if (matchingKinds.has(row.task_kind as MatchingTaskKind)) await this.taskQueues.writeMatchingTaskSnapshot(client, row, 'completed');
      }
      await client.query(`UPDATE workflow_executions SET sticky_task_queue = '', sticky_schedule_to_start_timeout_ms = 0,
          state_transition_count = CASE WHEN $1 AND state_transition_count IS NOT NULL
            THEN state_transition_count + 1 ELSE state_transition_count END
        WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
      [incrementTransition, key.namespaceId, key.workflowId, key.runId]);
      await this.replication.queueWorkflowReplicationInsideTransaction(client, key);
      return;
    }
    const timeoutMs = Math.max(0, Math.floor(update.scheduleToStartTimeoutMs));
    await client.query(`UPDATE workflow_executions SET sticky_task_queue = $1, sticky_schedule_to_start_timeout_ms = $2,
        state_transition_count = CASE WHEN $3 AND state_transition_count IS NOT NULL
          THEN state_transition_count + 1 ELSE state_transition_count END
      WHERE namespace_id = $4 AND workflow_id = $5 AND run_id = $6`,
    [update.taskQueue, timeoutMs, incrementTransition, key.namespaceId, key.workflowId, key.runId]);
    const staleTimeouts = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'timeout'
        AND timeout_type = 'workflow-sticky-schedule-to-start' AND state IN ('queued', 'leased') RETURNING *`,
    [key.namespaceId, key.workflowId, key.runId]);
    for (const row of staleTimeouts.rows) {
      if (matchingKinds.has(row.task_kind as MatchingTaskKind)) await this.taskQueues.writeMatchingTaskSnapshot(client, row, 'completed');
    }
    const moved = await client.query<TaskRow>(`UPDATE tasks SET task_queue = $1, available_at = LEAST(available_at, $2)
      WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND task_kind = 'workflow' AND state = 'queued'
      RETURNING *`,
    [update.taskQueue, now, key.namespaceId, key.workflowId, key.runId]);
    for (const row of moved.rows) await this.taskQueues.writeMatchingTaskSnapshot(client, row);
    const sessionActivityIds = [...new Set(update.sessionActivityScheduledEventIds ?? [])]
      .filter(id => Number.isSafeInteger(id) && id > 0);
    if (sessionActivityIds.length) {
      const movedActivities = await client.query<TaskRow>(`UPDATE tasks SET task_queue = $1
        WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND task_kind = 'activity'
          AND state = 'queued' AND scheduled_event_id = ANY($5::bigint[]) RETURNING *`,
      [update.taskQueue, key.namespaceId, key.workflowId, key.runId, sessionActivityIds]);
      for (const row of movedActivities.rows) {
        const priority = await this.taskQueues.taskPriority(client, {
          namespaceId: row.namespace_id,
          workflowId: row.workflow_id,
          runId: row.run_id,
          kind: 'activity',
          taskQueue: row.task_queue,
          scheduledEventId: Number(row.scheduled_event_id),
        }, {
          priorityKey: Number(row.priority_key),
          fairnessKey: row.fairness_key,
          fairnessWeight: Number(row.fairness_weight),
        });
        const updated = await client.query<TaskRow>(`UPDATE tasks SET priority_key = $1, fairness_key = $2,
          fairness_weight = $3 WHERE id = $4 RETURNING *`,
        [priority.priorityKey, priority.fairnessKey, priority.fairnessWeight, row.id]);
        if (updated.rows[0]) await this.taskQueues.writeMatchingTaskSnapshot(client, updated.rows[0]);
      }
    }
    if (timeoutMs > 0) {
      const queued = await client.query<{ scheduled_event_id: string | number }>(`SELECT scheduled_event_id FROM tasks
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'workflow'
          AND task_queue = $4 AND state = 'queued'`,
      [key.namespaceId, key.workflowId, key.runId, update.taskQueue]);
      const priority = {
        priorityKey: Number(workflow.priority_key), fairnessKey: workflow.fairness_key,
        fairnessWeight: Number(workflow.fairness_weight),
      };
      await this.insertTasks(client, queued.rows.map(row => ({
        ...key, kind: 'timeout' as const, taskQueue: '',
        scheduledEventId: Number(row.scheduled_event_id),
        timeoutType: 'workflow-sticky-schedule-to-start' as const,
        availableAt: now + timeoutMs,
      })), priority);
    }
    await this.replication.queueWorkflowReplicationInsideTransaction(client, key);
  }

  private async insertEvents(
    client: PoolClient,
    key: WorkflowKey | WorkflowStart,
    events: Uint8Array[],
    firstEventId: number,
  ): Promise<void> {
    for (let offset = 0; offset < events.length; offset += SQL_INSERT_BATCH_ROWS) {
      const batch = events.slice(offset, offset + SQL_INSERT_BATCH_ROWS);
      const values: unknown[] = [key.namespaceId, key.workflowId, key.runId];
      const rows = batch.map((event, index) => {
        values.push(firstEventId + offset + index, Buffer.from(event));
        return `($1, $2, $3, $${values.length - 1}, $${values.length})`;
      });
      await client.query(`INSERT INTO workflow_events(namespace_id, workflow_id, run_id, event_id, event_data)
        VALUES ${rows.join(', ')}`, values);
    }
    if (events.length > 0) await client.query(`INSERT INTO workflow_history_batches(
        namespace_id, workflow_id, run_id, first_event_id, last_event_id
      ) VALUES ($1, $2, $3, $4, $5)`, [
      key.namespaceId, key.workflowId, key.runId, firstEventId, firstEventId + events.length - 1,
    ]);
    await this.updateAdmissions.applyWorkflowUpdateAdmissionChangesInsideTransaction(client, key, events);
    await this.cassandraHistory.queueCassandraHistoryOutbox(client, key, firstEventId, events.length);
    const historySizeBytes = events.reduce((size, event) => size + event.byteLength, 0);
    if (historySizeBytes > 0) await client.query(`UPDATE workflow_executions
      SET history_size_bytes = history_size_bytes + $1
      WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
    [historySizeBytes, key.namespaceId, key.workflowId, key.runId]);
    await this.indexWorkflowTaskStartedEvents(client, key, events);
    if (events.length > 0 && this.historyNotificationsSupported) {
      await client.query('SELECT pg_notify($1, $2)', [
        'temporal_workflow_history_updates', this.workflowHistoryChanges.key(key),
      ]);
      if (hasWorkflowUpdateHistoryEvent(events)) {
        await client.query('SELECT pg_notify($1, $2)', [
          'temporal_workflow_update_updates', this.workflowUpdateChanges.key(key),
        ]);
      }
    }
  }

  private async indexWorkflowTaskStartedEvents(
    client: PoolClient,
    key: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>,
    events: Uint8Array[],
  ): Promise<void> {
    const startedEventType = temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED;
    const startedEventIds = events.map(decodeHistoryEvent)
      .filter(event => event.eventType === startedEventType)
      .map(event => Number(event.eventId));
    for (let offset = 0; offset < startedEventIds.length; offset += SQL_INSERT_BATCH_ROWS) {
      const values: unknown[] = [key.namespaceId, key.workflowId, key.runId];
      const rows = startedEventIds.slice(offset, offset + SQL_INSERT_BATCH_ROWS).map(eventId => {
        values.push(eventId);
        return `($1, $2, $3, $${values.length})`;
      });
      await client.query(`INSERT INTO workflow_task_started_events(namespace_id, workflow_id, run_id, event_id)
        VALUES ${rows.join(', ')} ON CONFLICT DO NOTHING`, values);
    }
  }

  /**
   * Inserts tasks with one multi-row INSERT per batch. Per-task reads that remain are the ones whose
   * input differs per task (activity priority, workflow-task version); the namespace check runs once
   * per namespace.
   */
  private async insertTasks(
    client: PoolClient,
    tasks: NewTask[],
    priority: { priorityKey: number; fairnessKey: string; fairnessWeight: number },
  ): Promise<string[]> {
    const checkedNamespaces = new Set<string>();
    const prepared: Array<{
      task: NewTask;
      id: string;
      shardId: number;
      taskPriority: { priorityKey: number; fairnessKey: string; fairnessWeight: number };
      taskVersion: number | null;
      createdAt: number;
      availableAt: number;
      pollNamespaceId: string;
    }> = [];
    for (const task of tasks) {
      if (!checkedNamespaces.has(task.namespaceId)) {
        await this.assertNamespaceCanProgress(client, task.namespaceId);
        checkedNamespaces.add(task.namespaceId);
      }
      const taskPriority = await this.taskQueues.taskPriority(client, task, priority);
      const createdAt = Date.now();
      const taskVersionResult = task.kind === 'workflow'
        ? await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id <= $4
            ORDER BY event_id DESC LIMIT 1`,
        [task.namespaceId, task.workflowId, task.runId, task.scheduledEventId])
        : undefined;
      prepared.push({
        task,
        id: randomUUID(),
        shardId: workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount),
        taskPriority,
        taskVersion: taskVersionResult?.rows[0]
          ? historyEventVersionNumber(taskVersionResult.rows[0].event_data) ?? null : null,
        createdAt,
        availableAt: task.availableAt ?? createdAt,
        pollNamespaceId: task.taskQueueNamespaceId ?? task.namespaceId,
      });
    }

    const temporalTaskIds = new Map<string, string | number>();
    // 24 bound values per row.
    const rowsPerStatement = Math.floor(SQL_INSERT_BATCH_ROWS / 4);
    for (let offset = 0; offset < prepared.length; offset += rowsPerStatement) {
      const values: unknown[] = [];
      const rows = prepared.slice(offset, offset + rowsPerStatement).map(entry => {
        const { task, taskPriority } = entry;
        const first = values.length + 1;
        values.push(
          entry.id,
          task.namespaceId,
          entry.pollNamespaceId,
          task.workflowId,
          task.runId,
          entry.shardId,
          task.kind,
          task.taskQueue,
          task.scheduledEventId,
          entry.taskVersion,
          entry.availableAt,
          task.attempt ?? 0,
          task.timeoutType ?? null,
          task.triggerEventId ?? null,
          task.triggerAttempt ?? null,
          task.queryId ?? null,
          task.callbackDeliveryId ?? null,
          task.callbackDeliveryAttempt ?? null,
          task.workerCommandTaskToken ?? null,
          taskPriority.priorityKey,
          taskPriority.fairnessKey,
          taskPriority.fairnessWeight,
          task.resetAttempt ?? false,
          entry.createdAt,
        );
        const parameters = Array.from({ length: 24 }, (_, index) => `$${first + index}`);
        return `(${parameters[0]}, nextval('temporal_history_task_id_seq'), ${parameters.slice(1).join(', ')})`;
      });
      const inserted = await client.query<{ id: string; temporal_task_id: string | number }>(`INSERT INTO tasks(
          id, temporal_task_id, namespace_id, poll_namespace_id, workflow_id, run_id, history_shard_id,
          task_kind, task_queue, scheduled_event_id, task_version, available_at, attempt, timeout_type,
          trigger_event_id, trigger_attempt, query_id, callback_delivery_id, callback_delivery_attempt, worker_command_task_token,
          priority_key, fairness_key, fairness_weight, reset_attempt, created_at
        ) VALUES ${rows.join(', ')} RETURNING id, temporal_task_id`, values);
      for (const row of inserted.rows) temporalTaskIds.set(row.id, row.temporal_task_id);
    }

    for (const entry of prepared) {
      const { task, id, taskPriority } = entry;
      if (!matchingKinds.has(task.kind as MatchingTaskKind)) continue;
      const temporalTaskId = temporalTaskIds.get(id);
      if (temporalTaskId === undefined) throw new Error(`Task ${id} was not returned by its insert`);
      const row: TaskRow = {
        id,
        temporal_task_id: temporalTaskId,
        namespace_id: task.namespaceId,
        poll_namespace_id: entry.pollNamespaceId,
        workflow_id: task.workflowId,
        run_id: task.runId,
        history_shard_id: entry.shardId,
        task_kind: task.kind,
        task_queue: task.taskQueue,
        scheduled_event_id: task.scheduledEventId,
        task_version: entry.taskVersion,
        available_at: entry.availableAt,
        state: 'queued',
        task_token: null,
        lease_owner: null,
        lease_until: null,
        attempt: task.attempt ?? 0,
        started_event_id: null,
        start_request_id: '',
        transient_history_json: null,
        timeout_type: task.timeoutType ?? null,
        trigger_event_id: task.triggerEventId ?? null,
        trigger_attempt: task.triggerAttempt ?? null,
        query_id: task.queryId ?? null,
        callback_delivery_id: task.callbackDeliveryId ?? null,
        callback_delivery_attempt: task.callbackDeliveryAttempt ?? null,
        priority_key: taskPriority.priorityKey,
        fairness_key: taskPriority.fairnessKey,
        fairness_weight: taskPriority.fairnessWeight,
        reset_attempt: task.resetAttempt ?? false,
        versioning_revision_number: 0,
        created_at: entry.createdAt,
      };
      await this.taskQueues.recordTaskQueueMetricEvent(client, entry.pollNamespaceId, task.taskQueue, task.kind,
        'add', entry.createdAt, taskPriority.priorityKey, id);
      await this.taskQueues.writeMatchingTaskSnapshot(client, row);
    }
    return prepared.map(entry => entry.id);
  }

  private async assertNamespaceCanProgress(client: PoolClient, namespaceId: string, lockForUpdate = false): Promise<void> {
    const result = await client.query<{
      state: number;
      active_cluster_name: string;
      is_global_namespace: boolean;
    }>(`SELECT state, active_cluster_name, is_global_namespace FROM namespaces WHERE id = $1 ${lockForUpdate ? 'FOR UPDATE' : 'FOR SHARE'}`, [namespaceId]);
    const row = result.rows[0];
    if (!row) throw new Error(`Namespace ${namespaceId} was not found`);
    if (row.state !== 1 && row.state !== 2) throw new NamespaceProgressStoppedError(namespaceId, row.state);
    if (row.active_cluster_name !== this.localClusterName) {
      throw new NamespaceProgressStoppedError(namespaceId, row.state, row.active_cluster_name, this.localClusterName);
    }
  }

  private withOwnedWorkflowTransaction<T>(
    key: WorkflowKey,
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    return this.withOwnedWorkflowKeysTransaction([key], operation);
  }

  private withOwnedWorkflowKeysTransaction<T>(
    keys: readonly WorkflowKey[],
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    const shardIds = keys.map(key => workflowHistoryShardId(
      key.namespaceId, key.workflowId, this.historyShardCount,
    ));
    return this.coordinator.withOwnedShardsTransaction(shardIds, operation);
  }

  private async startHistoryNotificationListener(): Promise<void> {
    if (this.closed || !this.historyNotificationPool || this.historyNotificationClient) return;
    let client: PoolClient | undefined;
    try {
      client = await this.historyNotificationPool.connect();
      this.historyNotificationClient = client;
      client.on('notification', notification => {
        if (!notification.payload) return;
        if (notification.channel === 'temporal_workflow_history_updates') {
          this.workflowHistoryChanges.notifyHash(notification.payload);
          this.workflowStateChanges.notifyHash(notification.payload);
        } else if (notification.channel === 'temporal_workflow_state_updates') {
          this.workflowStateChanges.notifyHash(notification.payload);
        } else if (notification.channel === 'temporal_workflow_update_updates') {
          this.workflowUpdateChanges.notifyHash(notification.payload);
        }
      });
      client.on('error', error => this.handleHistoryNotificationListenerError(client!, error));
      client.on('end', () => this.handleHistoryNotificationListenerError(
        client!, new Error('PostgreSQL History notification connection ended'),
      ));
      await client.query('LISTEN temporal_workflow_history_updates');
      await client.query('LISTEN temporal_workflow_state_updates');
      await client.query('LISTEN temporal_workflow_update_updates');
    } catch (error) {
      if (client) this.handleHistoryNotificationListenerError(
        client, error instanceof Error ? error : new Error(String(error)),
      );
      else this.scheduleHistoryNotificationListenerReconnect();
    }
  }

  private handleHistoryNotificationListenerError(client: PoolClient, error: Error): void {
    if (this.historyNotificationClient !== client) return;
    this.historyNotificationClient = undefined;
    client.release(true);
    if (!this.closed) {
      console.error('PostgreSQL History notifications disconnected; long polls will recheck storage', error);
      this.scheduleHistoryNotificationListenerReconnect();
    }
  }

  private scheduleHistoryNotificationListenerReconnect(): void {
    if (this.closed || !this.historyNotificationPool || this.historyNotificationReconnectTimer) return;
    this.historyNotificationReconnectTimer = setTimeout(() => {
      this.historyNotificationReconnectTimer = undefined;
      void this.startHistoryNotificationListener();
    }, 1_000);
    this.historyNotificationReconnectTimer.unref();
  }

  private assertStarted(): void {
    if (this.closed) throw new Error('History execution store is closed');
    if (!this.started) throw new Error('History execution store has not been initialized');
  }

  /** Builds the live view of this store that its components use; every member reads or calls the store at call time. */
  private createComponentHost(): PostgresHistoryStoreHost {
    // eslint-disable-next-line @typescript-eslint/no-this-alias -- the host reads the store's private state lazily
    const store = this;
    return {
      get historyShardCount() { return store.historyShardCount; },
      get localClusterName() { return store.localClusterName; },
      get initialFailoverVersion() { return store.initialFailoverVersion; },
      get failoverVersionIncrement() { return store.failoverVersionIncrement; },
      get matchingTaskOutboxEnabled() { return store.matchingTaskOutboxEnabled; },
      get matchingTaskOutboxTriggersSupported() { return store.matchingTaskOutboxTriggersSupported; },
      get workflowVisibilityOutboxEnabled() { return store.workflowVisibilityOutboxEnabled; },
      get workflowVisibilityOutboxTarget() { return store.workflowVisibilityOutboxTarget; },
      get clusterSearchAttributesEnabled() { return store.clusterSearchAttributesEnabled; },
      get matchingTaskOutboxTriggersEnabled() { return store.matchingTaskOutboxTriggersEnabled; },
      set matchingTaskOutboxTriggersEnabled(value) { store.matchingTaskOutboxTriggersEnabled = value; },
      get schemaFingerprintSalt() { return store.schemaFingerprintSalt; },
      get searchAttributeValueSizeLimitProvider() { return store.searchAttributeValueSizeLimitProvider; },
      get autoResetPointsLimitProvider() { return store.autoResetPointsLimitProvider; },
      get cassandraHistoryStore() { return store.cassandraHistoryStore; },
      get coordinator() { return store.coordinator; },
      get pool() { return store.pool; },
      notifyWorkflowStateChange: (...args) => store.notifyWorkflowStateChange(...args),
      isHistoryShardOwner: (...args) => store.isHistoryShardOwner(...args),
      isHistoryClusterLeader: (...args) => store.isHistoryClusterLeader(...args),
      hasOwnedHistoryShards: (...args) => store.hasOwnedHistoryShards(...args),
      clusterSearchAttributesInsideTransaction: (...args) => store.namespaces.clusterSearchAttributesInsideTransaction(...args),
      writeClusterSearchAttributesInsideTransaction: (...args) => store.namespaces.writeClusterSearchAttributesInsideTransaction(...args),
      recordWorkflowRuleApplicationInsideTransaction: (...args) => store.workflowRules.recordWorkflowRuleApplicationInsideTransaction(...args),
      validateChasmExecutionRecord: (...args) => store.chasm.validateChasmExecutionRecord(...args),
      validateChasmNode: (...args) => store.chasm.validateChasmNode(...args),
      validateChasmTask: (...args) => store.chasm.validateChasmTask(...args),
      upsertChasmNodeInsideTransaction: (...args) => store.chasm.upsertChasmNodeInsideTransaction(...args),
      replaceChasmVisibilityInsideTransaction: (...args) => store.chasm.replaceChasmVisibilityInsideTransaction(...args),
      insertChasmTaskInsideTransaction: (...args) => store.chasm.insertChasmTaskInsideTransaction(...args),
      setActivityPauseInsideTransaction: (...args) => store.activityState.setActivityPauseInsideTransaction(...args),
      clearActivityExecutionStateInsideTransaction: (...args) => store.activityState.clearActivityExecutionStateInsideTransaction(...args),
      setActivityExecutionStateInsideTransaction: (...args) => store.activityState.setActivityExecutionStateInsideTransaction(...args),
      getActivityExecutionStateInsideTransaction: (...args) => store.activityState.getActivityExecutionStateInsideTransaction(...args),
      appendHistoryInsideTransaction: (...args) => store.appendHistoryInsideTransaction(...args),
      queueWorkerVersioningProjectionInsideTransaction: (...args) => store.workerVersioning.queueWorkerVersioningProjectionInsideTransaction(...args),
      queueWorkflowVisibilityProjectionInsideTransaction: (...args) => store.visibility.queueWorkflowVisibilityProjectionInsideTransaction(...args),
      archiveWorkflowInsideTransaction: (...args) => store.archival.archiveWorkflowInsideTransaction(...args),
      queueNamespaceReplicationInsideTransaction: (...args) => store.replication.queueNamespaceReplicationInsideTransaction(...args),
      queueWorkflowReplicationInsideTransaction: (...args) => store.replication.queueWorkflowReplicationInsideTransaction(...args),
      queueWorkflowExpirationReplicationInsideTransaction: (...args) => store.replication.queueWorkflowExpirationReplicationInsideTransaction(...args),
      rebuildWorkflowSearchAttributeValuesInsideTransaction: (...args) => store.visibility.rebuildWorkflowSearchAttributeValuesInsideTransaction(...args),
      workflowStartTasks: (...args) => store.workflowStartTasks(...args),
      insertWorkflowInsideTransaction: (...args) => store.insertWorkflowInsideTransaction(...args),
      invalidateTasksInsideTransaction: (...args) => store.invalidateTasksInsideTransaction(...args),
      rollbackTransientWorkflowTaskInsideTransaction: (...args) => store.rollbackTransientWorkflowTaskInsideTransaction(...args),
      updateStickyTaskQueueInsideTransaction: (...args) => store.updateStickyTaskQueueInsideTransaction(...args),
      registerCallbackDeliveriesFromEventInsideTransaction: (...args) => store.callbacks.registerCallbackDeliveriesFromEventInsideTransaction(...args),
      triggerCallbackDeliveriesFromEventInsideTransaction: (...args) => store.callbacks.triggerCallbackDeliveriesFromEventInsideTransaction(...args),
      carryWorkflowCallbacksInsideTransaction: (...args) => store.callbacks.carryWorkflowCallbacksInsideTransaction(...args),
      replaceSearchAttribute: (...args) => store.visibility.replaceSearchAttribute(...args),
      taskStartTransactionContext: (...args) => store.taskLifecycle.taskStartTransactionContext(...args),
      replaceWorkflowUpdateAdmissionsInsideTransaction: (...args) => store.updateAdmissions.replaceWorkflowUpdateAdmissionsInsideTransaction(...args),
      queueCassandraHistoryOutbox: (...args) => store.cassandraHistory.queueCassandraHistoryOutbox(...args),
      queueCassandraHistoryDeletionOutbox: (...args) => store.cassandraHistory.queueCassandraHistoryDeletionOutbox(...args),
      indexWorkflowTaskStartedEvents: (...args) => store.indexWorkflowTaskStartedEvents(...args),
      insertTasks: (...args) => store.insertTasks(...args),
      taskQueueRateBucketInsideTransaction: (...args) => store.taskQueues.taskQueueRateBucketInsideTransaction(...args),
      consumeTaskQueueRateBucketInsideTransaction: (...args) => store.taskQueues.consumeTaskQueueRateBucketInsideTransaction(...args),
      taskPriority: (...args) => store.taskQueues.taskPriority(...args),
      recordTaskQueueMetricEvent: (...args) => store.taskQueues.recordTaskQueueMetricEvent(...args),
      writeMatchingTaskSnapshot: (...args) => store.taskQueues.writeMatchingTaskSnapshot(...args),
      assertNamespaceCanProgress: (...args) => store.assertNamespaceCanProgress(...args),
      withOwnedWorkflowTransaction: (...args) => store.withOwnedWorkflowTransaction(...args),
      withOwnedWorkflowKeysTransaction: (...args) => store.withOwnedWorkflowKeysTransaction(...args),
      assertStarted: (...args) => store.assertStarted(...args),
    };
  }
}
