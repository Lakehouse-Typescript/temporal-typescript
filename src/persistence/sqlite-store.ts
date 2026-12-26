/**
 * SQLite implementation of the History event store (SQLiteEventStore), used for single-node and
 * test deployments; asyncifySQLiteEventStore adapts it to NativeAsyncEventStore. This file keeps
 * the constructor (open the database, register history_shard_lease_valid, set up the schema,
 * prepare the fixed statements, create the shard fence triggers), close, the prepared-statement
 * cache, workflow start, reset, termination, reads, deletion and reopening, history reads and
 * appends, task insertion, and the helpers every component shares (assertNamespaceCanProgress,
 * appendHistoryInsideTransaction, insertTask). Every other operation is implemented by a component
 * in a sqlite-store-*.ts module; the public methods here delegate to it, so the class's public
 * interface is unchanged.
 *
 * Invariants:
 * - All work is synchronous on the store's single better-sqlite3 connection. A transaction
 *   (host.db.transaction) runs to completion before any other call on the store; nested transaction
 *   functions become savepoints of the outer one.
 * - Async task-start transactions (withAsyncSqliteTransaction) hold BEGIN IMMEDIATE across awaits;
 *   asyncifySQLiteEventStore runs every proxied call through one queue, so no other proxied call
 *   runs inside them.
 * - Writes to workflow-scoped tables are also fenced by the History shard triggers (see
 *   sqlite-store-history-shards.ts): a write to a shard whose lease this process does not hold
 *   aborts with 'History shard ownership lost' and rolls the transaction back.
 * - assertNamespaceCanProgress(namespaceId, workflowId?) checks the workflow's shard lease (or
 *   every shard's when no workflow is given) and that the namespace is active in this cluster. Call
 *   it inside the transaction that writes.
 * - Components are created once, in field initializers, and reach this store only through the live
 *   host built by createComponentHost; the host reads fields at call time.
 */
import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import Database from 'better-sqlite3';
import { assertSqliteRuntimeSupported } from './sqlite-runtime.js';
import { validateBufferedWorkflowEventsPage } from './buffered-workflow-events.js';
import { cacheStatements } from './sqlite-statement-cache.js';
import { relationalHistoryReadVersion, sqliteHistoryReadVersionSql } from './relational-history-read-version.js';
import type { Database as DatabaseType, Statement } from 'better-sqlite3';
import {
  ChasmExecutionKey,
  ChasmExecutionFilter,
  ChasmExecutionListEntry,
  ChasmExecutionPage,
  ChasmExecutionPageCursor,
  ChasmExecutionRecord,
  ChasmNodeRecord,
  ChasmTaskRecord,
  ChasmTransitionCommit,
  ChasmUpdateWithStartCommit,
  ChasmUpdateWithStartCommitResult,
  HistoryShardOwnershipLostError,
  NamespaceProgressStoppedError,
  WorkflowHistoryConflictError,
  WorkflowHistoryLimitExceededError,
  type TaskKind,
} from '../domain.js';
import {
  activityOutcomeAttributes,
  assertBufferedHistoryPosition,
  assertHistoryEventVersionsNonDecreasing,
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  historyEvent,
  historyEventHeader,
  historyEventId,
  historyEventsForWorkflowStart,
  historyEventRetrySuccessorRunId,
  historyEventType,
  historyEventVersion,
  historyEventVersionNumber,
  historyEventWithId,
  historyEventsWithIds,
  historyEventWithVersion,
  historyVersionHistoryItems,
  isWorkflowTaskBufferableHistoryBatch,
  rememberHistoryEventHeader,
  timestamp,
  workflowHistoryClosesExecution,
} from '../history/events.js';
import {
  hasWorkflowUpdateHistoryEvent,
  WorkflowHistoryChangeNotifier,
  WorkflowStateChangeNotifier,
} from '../history/workflow-history-change-notifier.js';
import {
  DEFAULT_MAX_AUTO_RESET_POINTS,
  DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  type AutoResetPointsLimitProvider,
  type SearchAttributeValueSizeLimitProvider,
} from '../history/workflow-versioning-search-attributes.js';
import {
  defaultWorkflowHistoryLimits,
  logWorkflowHistoryLimitWarning,
  workflowHistoryLimitExceeded,
  type WorkflowHistoryLimitsProvider,
} from '../history/workflow-history-limits.js';
import { temporal } from '../temporal-proto.js';
import {
  isValidMatchingTaskFairnessWeight,
  matchingTaskFairnessWeight,
} from '../matching/matching-task-store.js';
import type {
  LeasedTask,
  CallbackDeliveryRecord,
  BatchOperationRecord,
  NamespaceRecord,
  NamespaceRestoreRecord,
  NexusEndpointRecord,
  ReplicationOutboxClaimResult,
  ReplicationOutboxRecord,
  InboundTaskQueueUserDataReplicationOutboxRecord,
  TaskQueueUserDataReplicationResult,
  MatchingTaskOutboxRecord,
  WorkerVersioningProjectionOutboxRecord,
  MatchingTaskKind,
  MatchingTaskSnapshot,
  RemoteClusterRecord,
  NewNamespace,
  NewChasmExecution,
  NewTask,
  TaskStartInfo,
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowShardWorkflowPage,
  WorkflowUpdateAdmissionCursor,
  WorkflowUpdateAdmissionPage,
  WorkflowUpdateAdmissionRecord,
  WorkflowRecord,
  WorkflowStart,
  WorkflowStatus,
  WorkflowSignalAppendResult,
  WorkflowSignalAppendMutation,
  WorkflowReopenMutation,
  WorkflowRequestDeduplication,
  ScheduleRecord,
  TaskStateRecord,
  WorkerDeploymentPollerRecord,
  WorkerDeploymentRecord,
  WorkerDeploymentVersionRecord,
  WorkerBuildIdPollerRecord,
  WorkerHeartbeatRecord,
  WorkerHeartbeatGroupRecord,
  WorkflowVersioningTransitionUpdate,
  TaskQueuePollerRecord,
  ActivityPauseRecord,
  ActivityExecutionStateRecord,
  WorkflowRuleRecord,
  WorkflowRuleListCursor,
  WorkflowRuleExpirationUpdate,
} from '../domain.js';
import type {
  ActivityHeartbeatRecord,
  AsyncStartedEventFactory,
  AsyncTaskEligibility,
  AsyncTaskLeaseDuration,
  EventStore,
  FrontendHostLease,
  ClusterServiceMember,
  StartedEventFactory,
  TaskEligibility,
  WorkflowQueryRecord,
  WorkflowQueryEnqueueResult,
  WorkflowQueryTaskCreation,
  WorkflowStickyQueueUpdate,
  StickyWorkflowTaskFallbackResult,
  HistoryTaskRefreshOptions,
  TaskInvalidation,
  TaskInvalidations,
  TaskStartTransactionContext,
  LeasedTaskStartResult,
  WorkflowTimeSkippingAdvanceResult,
  WorkflowHistoryBatch,
  WorkflowVersionHistories,
  WorkflowRetentionResult,
  BatchOperationCreationResult,
  BatchOperationListPage,
  BatchOperationListPosition,
  WorkerDeploymentListCursor,
  WorkerDeploymentListPage,
  WorkflowRuleListPage,
  WorkflowRuleListPosition,
  WorkflowRuleCreationResult,
  BackgroundQueueDepths,
  TaskQueueConfigRecord,
  WorkerConfigRecord,
  WorkerVersioningRulesRecord,
  TaskQueueStatsRecord,
  NativeAsyncEventStore,
  NativeAsyncTransactionMethods,
  TestServiceTimeSkippingState,
  TestServiceSleepRegistration,
  HistoryShardInfo,
  HistoryTaskQuery,
  HistoryTaskQueueQuery,
  HistoryTaskQueueRecord,
  HistoryTaskRecord,
  HistoryTaskRemovalQuery,
  CompleteSpeculativeWorkflowTaskOptions,
  CompleteTaskOptions,
} from './store.js';
import { asyncifyNativeEventStore } from './store.js';
import type { WorkflowVisibilityProjectionClaimResult } from './store.js';
import { systemSearchAttributes } from '../search-attributes.js';
import {
  DEFAULT_HISTORY_SHARD_COUNT,
  validateHistoryShardCount,
  workflowHistoryShardId,
} from '../history/history-shards.js';
import { type WorkflowRow, workflowRecord, type TaskRow, workflowPriorityValues } from './sqlite-store-rows.js';
import type {
  SQLiteAppendHistoryOptions,
  SQLiteEventStoreHost,
  SQLiteNamespaceProgress,
} from './sqlite-store-host.js';
import { SQLiteStoreSchema } from './sqlite-store-schema.js';
import { SQLiteHistoryShardLeases } from './sqlite-store-history-shards.js';
import { SQLiteNamespaceStore } from './sqlite-store-namespaces.js';
import { SQLiteRetentionStore } from './sqlite-store-retention.js';
import { SQLiteClusterMetadataStore } from './sqlite-store-cluster-metadata.js';
import { SQLiteScheduleStore } from './sqlite-store-schedules.js';
import { SQLiteBatchOperationStore } from './sqlite-store-batch-operations.js';
import { SQLiteNexusEndpointStore } from './sqlite-store-nexus-endpoints.js';
import { SQLiteWorkerDeploymentStore } from './sqlite-store-worker-deployments.js';
import { SQLiteWorkerMetadataStore } from './sqlite-store-worker-metadata.js';
import { SQLiteWorkerVersioningStore } from './sqlite-store-worker-versioning.js';
import { SQLiteWorkflowRuleStore } from './sqlite-store-workflow-rules.js';
import { SQLiteChasmStore } from './sqlite-store-chasm.js';
import { SQLiteTimeSkippingStore } from './sqlite-store-time-skipping.js';
import { SQLiteActivityStateStore } from './sqlite-store-activity-state.js';
import { SQLiteWorkflowQueryStore } from './sqlite-store-workflow-queries.js';
import { SQLiteCallbackDeliveryStore } from './sqlite-store-callbacks.js';
import { SQLiteTaskQueueStore } from './sqlite-store-task-queues.js';
import { SQLiteWorkflowVisibilityStore } from './sqlite-store-visibility.js';
import { SQLiteArchivedWorkflowStore } from './sqlite-store-archival.js';
import { SQLiteReplicationStore } from './sqlite-store-replication.js';
import { SQLiteWorkflowUpdateAdmissionStore } from './sqlite-store-update-admissions.js';
import { SQLiteHistoryTaskAdminStore } from './sqlite-store-task-admin.js';
import { SQLiteTaskLifecycleStore } from './sqlite-store-task-lifecycle.js';
import { completedWorkflowTaskStartedEventId } from './workflow-task-history.js';
import { workflowCloseRelationTasks } from './workflow-close-tasks.js';

function sqliteBytesView(bytes: Buffer): Uint8Array {
  return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

const maximumHistoryPageFetchSize = 10_001;

export class SQLiteEventStore implements EventStore {
  private readonly db: DatabaseType;
  private readonly localClusterName: string;
  private readonly initialFailoverVersion: number;
  private readonly failoverVersionIncrement: number;
  private readonly historyShardCount: number;
  private readonly workflowVisibilityOutboxEnabled: boolean;
  private readonly workflowVisibilityOutboxTarget: string;
  private readonly historyShardOwnerId: string;
  private readonly historyShardLeaseMs: number;
  private readonly debugHistoryShardLeases = process.env.TEMPORAL_HISTORY_SHARD_DEBUG === 'true';
  private workflowHistoryLimitsProvider: WorkflowHistoryLimitsProvider = () => ({ ...defaultWorkflowHistoryLimits });
  private searchAttributeValueSizeLimitProvider: SearchAttributeValueSizeLimitProvider =
    () => DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES;
  private autoResetPointsLimitProvider: AutoResetPointsLimitProvider = () => DEFAULT_MAX_AUTO_RESET_POINTS;
  private clusterSearchAttributesEnabled = false;
  private readonly workflowHistoryChanges = new WorkflowHistoryChangeNotifier();
  private readonly workflowStateChanges = new WorkflowStateChangeNotifier();
  private readonly workflowUpdateChanges = new WorkflowHistoryChangeNotifier();
  private historyShardLeaseTimer: ReturnType<typeof setInterval> | undefined;
  /** Prepared statements reused by {@link statement}; keyed by their SQL text. */
  private readonly preparedStatements = new Map<string, Statement>();
  private historyReadVersionStatement?: Statement;
  private readonly statements: {
    getNamespaceByName: Statement;
    getNamespaceById: Statement;
    getWorkflow: Statement;
    getCurrentWorkflow: Statement;
    eventsForWorkflow: Statement;
  };
  private readonly componentHost: SQLiteEventStoreHost = this.createComponentHost();
  private readonly schema = new SQLiteStoreSchema(this.componentHost);
  private readonly shardLeases = new SQLiteHistoryShardLeases(this.componentHost);
  private readonly namespaces = new SQLiteNamespaceStore(this.componentHost);
  private readonly retention = new SQLiteRetentionStore(this.componentHost);
  private readonly clusterMetadata = new SQLiteClusterMetadataStore(this.componentHost);
  private readonly schedules = new SQLiteScheduleStore(this.componentHost);
  private readonly batchOperations = new SQLiteBatchOperationStore(this.componentHost);
  private readonly nexusEndpoints = new SQLiteNexusEndpointStore(this.componentHost);
  private readonly workerDeployments = new SQLiteWorkerDeploymentStore(this.componentHost);
  private readonly workerMetadata = new SQLiteWorkerMetadataStore(this.componentHost);
  private readonly workerVersioning = new SQLiteWorkerVersioningStore(this.componentHost);
  private readonly workflowRules = new SQLiteWorkflowRuleStore(this.componentHost);
  private readonly chasm = new SQLiteChasmStore(this.componentHost);
  private readonly timeSkipping = new SQLiteTimeSkippingStore(this.componentHost);
  private readonly activityState = new SQLiteActivityStateStore(this.componentHost);
  private readonly workflowQueries = new SQLiteWorkflowQueryStore(this.componentHost);
  private readonly callbacks = new SQLiteCallbackDeliveryStore(this.componentHost);
  private readonly taskQueues = new SQLiteTaskQueueStore(this.componentHost);
  private readonly visibility = new SQLiteWorkflowVisibilityStore(this.componentHost);
  private readonly archival = new SQLiteArchivedWorkflowStore(this.componentHost);
  private readonly replication = new SQLiteReplicationStore(this.componentHost);
  private readonly updateAdmissions = new SQLiteWorkflowUpdateAdmissionStore(this.componentHost);
  private readonly taskAdmin = new SQLiteHistoryTaskAdminStore(this.componentHost);
  private readonly taskLifecycle = new SQLiteTaskLifecycleStore(this.componentHost);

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

  setCustomSearchAttributesClusterScoped(enabled: boolean): void {
    this.clusterSearchAttributesEnabled = enabled;
    if (enabled) this.namespaces.promoteNamespaceSearchAttributesToCluster();
    else this.namespaces.restoreClusterSearchAttributesToNamespaces();
  }

  constructor(
    filename: string,
    localClusterName = process.env.TEMPORAL_CLUSTER_NAME ?? 'typescript',
    initialFailoverVersion = Number(process.env.TEMPORAL_INITIAL_FAILOVER_VERSION ?? 1),
    failoverVersionIncrement = Number(process.env.TEMPORAL_FAILOVER_VERSION_INCREMENT ?? 1),
    matchingTaskOutboxMode: 'enabled' | 'disabled' | 'leave' = 'enabled',
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
    historyShardOwnerId = process.env.TEMPORAL_HISTORY_HOST_ID ?? `${hostname()}-${process.pid}-${randomUUID()}`,
    historyShardLeaseMs = Number(process.env.TEMPORAL_HISTORY_SHARD_LEASE_MS ?? 15_000),
    workflowVisibilityOutboxMode: 'enabled' | 'disabled' = 'disabled',
    workflowVisibilityOutboxTarget = 'default',
  ) {
    this.localClusterName = localClusterName.trim();
    this.initialFailoverVersion = initialFailoverVersion;
    this.failoverVersionIncrement = failoverVersionIncrement;
    this.historyShardCount = historyShardCount;
    this.workflowVisibilityOutboxEnabled = workflowVisibilityOutboxMode === 'enabled';
    this.workflowVisibilityOutboxTarget = workflowVisibilityOutboxTarget.trim() || 'default';
    this.historyShardOwnerId = historyShardOwnerId.trim();
    this.historyShardLeaseMs = historyShardLeaseMs;
    if (!this.localClusterName) throw new Error('TEMPORAL_CLUSTER_NAME must not be empty');
    if (!Number.isSafeInteger(this.initialFailoverVersion) || this.initialFailoverVersion < 1) {
      throw new Error('TEMPORAL_INITIAL_FAILOVER_VERSION must be a positive safe integer');
    }
    if (!Number.isSafeInteger(this.failoverVersionIncrement) || this.failoverVersionIncrement < 1) {
      throw new Error('TEMPORAL_FAILOVER_VERSION_INCREMENT must be a positive safe integer');
    }
    if (!this.historyShardOwnerId) throw new Error('TEMPORAL_HISTORY_HOST_ID must not be empty');
    if (!Number.isSafeInteger(this.historyShardLeaseMs) || this.historyShardLeaseMs < 3_000) {
      throw new Error('TEMPORAL_HISTORY_SHARD_LEASE_MS must be an integer of at least 3000');
    }
    validateHistoryShardCount(this.historyShardCount);
    const clusterNameSql = `'${this.localClusterName.replace(/'/g, "''")}'`;
    const localClustersJson = `'${JSON.stringify([{ clusterName: this.localClusterName }]).replace(/'/g, "''")}'`;
    assertSqliteRuntimeSupported();
    this.db = cacheStatements(new Database(filename));
    this.db.pragma('journal_mode = WAL');
    this.db.pragma('foreign_keys = ON');
    this.db.pragma('busy_timeout = 5000');
    // Register SQL functions before any migration statement: triggers created by earlier
    // process runs reference them, so preparing writes on an existing database needs them.
    this.db.function('history_shard_lease_valid', (shardId: number, rangeId: number, ownerId: string, leaseUntil: number) =>
      Number(this.shardLeases.historyShardLeaseIsValid(shardId, rangeId, ownerId, leaseUntil)));
    this.schema.initializeSchema(clusterNameSql, localClustersJson, matchingTaskOutboxMode);

    this.statements = {
      getNamespaceByName: this.db.prepare('SELECT * FROM namespaces WHERE name = ? AND state <> 3'),
      getNamespaceById: this.db.prepare('SELECT * FROM namespaces WHERE id = ? AND state <> 3'),
      getWorkflow: this.db.prepare(`
        SELECT * FROM workflow_executions
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
      `),
      getCurrentWorkflow: this.db.prepare(`
        SELECT * FROM workflow_executions
        WHERE namespace_id = ? AND workflow_id = ?
        ORDER BY CASE WHEN status IN ('running', 'paused') THEN 0 ELSE 1 END,
          start_time DESC, run_id DESC LIMIT 1
      `),
      eventsForWorkflow: this.db.prepare(`
        SELECT event_data FROM workflow_events
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        ORDER BY event_id ASC
      `),
    };
    this.shardLeases.createHistoryShardFencingTriggers();
  }

  close(): void {
    if (this.historyShardLeaseTimer) clearInterval(this.historyShardLeaseTimer);
    this.shardLeases.releaseHistoryShardLeases();
    this.preparedStatements.clear();
    this.db.close();
  }

  /**
   * Returns a prepared statement for `sql`, preparing it on first use. better-sqlite3 runs every
   * query synchronously on the event loop, so hot paths reuse statements instead of re-parsing
   * and re-planning their SQL on each call. Only pass SQL drawn from a small fixed set of texts
   * (no interpolated values); every distinct text stays cached until the store closes.
   */
  private statement(sql: string): Statement {
    let prepared = this.preparedStatements.get(sql);
    if (!prepared) {
      prepared = this.db.prepare(sql);
      this.preparedStatements.set(sql, prepared);
    }
    return prepared;
  }

  getBackgroundQueueDepths(now: number): BackgroundQueueDepths {
    return this.taskAdmin.getBackgroundQueueDepths(now);
  }

  isHistoryShardOwner(): boolean {
    return this.shardLeases.isHistoryShardOwner();
  }

  isHistoryClusterLeader(): boolean {
    return this.shardLeases.isHistoryClusterLeader();
  }

  hasOwnedHistoryShards(): boolean {
    return this.shardLeases.hasOwnedHistoryShards();
  }

  ownsHistoryShard(shardId: number): boolean {
    return this.shardLeases.ownsHistoryShard(shardId);
  }

  listOwnedHistoryShardIds(): number[] {
    return this.shardLeases.listOwnedHistoryShardIds();
  }

  getHistoryShardInfo(shardId: number): HistoryShardInfo | undefined {
    return this.taskAdmin.getHistoryShardInfo(shardId);
  }

  listOpenWorkflowsByHistoryShard(shardId: number, pageSize: number, pageToken?: string): WorkflowShardWorkflowPage {
    return this.taskAdmin.listOpenWorkflowsByHistoryShard(shardId, pageSize, pageToken);
  }

  listWorkflowUpdateAdmissions(
    shardId: number,
    pageSize: number,
    cursor?: WorkflowUpdateAdmissionCursor,
  ): WorkflowUpdateAdmissionPage {
    return this.updateAdmissions.listWorkflowUpdateAdmissions(shardId, pageSize, cursor);
  }

  reconcileWorkflowUpdateAdmissions(
    key: WorkflowKey,
    expectedNextEventId: number,
    admissions: WorkflowUpdateAdmissionRecord[],
  ): boolean {
    return this.updateAdmissions.reconcileWorkflowUpdateAdmissions(key, expectedNextEventId, admissions);
  }

  getWorkflowUpdateAdmissionIndexVersion(shardId: number): number {
    return this.updateAdmissions.getWorkflowUpdateAdmissionIndexVersion(shardId);
  }

  setWorkflowUpdateAdmissionIndexVersion(shardId: number, version: number): void {
    return this.updateAdmissions.setWorkflowUpdateAdmissionIndexVersion(shardId, version);
  }

  getHistoryShardOwnerAddress(_shardId: number): string | undefined {
    return this.shardLeases.getHistoryShardOwnerAddress(_shardId);
  }

  listHistoryTasks(query: HistoryTaskQuery): HistoryTaskRecord[] {
    return this.taskAdmin.listHistoryTasks(query);
  }

  listTaskQueueTasks(query: HistoryTaskQueueQuery): HistoryTaskQueueRecord[] {
    return this.taskAdmin.listTaskQueueTasks(query);
  }

  removeHistoryTask(query: HistoryTaskRemovalQuery): boolean {
    return this.taskAdmin.removeHistoryTask(query);
  }

  ensureNamespace(input: NewNamespace): NamespaceRecord {
    return this.namespaces.ensureNamespace(input);
  }

  updateNamespace(input: NewNamespace): NamespaceRecord {
    return this.namespaces.updateNamespace(input);
  }

  softDeleteNamespace(namespaceId: string): boolean {
    return this.namespaces.softDeleteNamespace(namespaceId);
  }

  restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): boolean {
    return this.namespaces.restoreNamespace(namespaceId, restore, expectedRestore);
  }

  getNamespaceRestore(namespaceId: string): NamespaceRestoreRecord | undefined {
    return this.namespaces.getNamespaceRestore(namespaceId);
  }

  updateNamespaceRestore(namespaceId: string, expectedRunId: string, restore: NamespaceRestoreRecord): boolean {
    return this.namespaces.updateNamespaceRestore(namespaceId, expectedRunId, restore);
  }

  hasPendingNamespaceSnapshot(namespaceId: string): boolean {
    return this.namespaces.hasPendingNamespaceSnapshot(namespaceId);
  }

  deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): boolean {
    return this.namespaces.deleteNamespace(namespaceId, temporaryName, deleteDelayMs);
  }

  processDueNamespaceDeletions(now: number, limit: number): number {
    return this.retention.processDueNamespaceDeletions(now, limit);
  }

  listDueNamespaceMatchingCleanups(now: number, limit: number): string[] {
    return this.retention.listDueNamespaceMatchingCleanups(now, limit);
  }

  finalizeNamespaceDeletion(namespaceId: string, now: number): boolean {
    return this.retention.finalizeNamespaceDeletion(namespaceId, now);
  }

  listDueWorkflowRetention(now: number, limit: number, afterKey?: WorkflowKey): WorkflowKey[] {
    return this.retention.listDueWorkflowRetention(now, limit, afterKey);
  }

  processDueWorkflowRetention(now: number, limit: number, eligibleKeys?: WorkflowKey[]): WorkflowRetentionResult {
    return this.retention.processDueWorkflowRetention(now, limit, eligibleKeys);
  }

  scheduleChasmRetentionDeletions(now: number, limit: number, taskTypeId: number): number {
    return this.retention.scheduleChasmRetentionDeletions(now, limit, taskTypeId);
  }

  getNamespaceByName(name: string): NamespaceRecord | undefined {
    return this.namespaces.getNamespaceByName(name);
  }

  getNamespaceById(id: string): NamespaceRecord | undefined {
    return this.namespaces.getNamespaceById(id);
  }

  listNamespaces(): NamespaceRecord[] {
    return this.namespaces.listNamespaces();
  }

  upsertFrontendHost(lease: FrontendHostLease): void {
    return this.clusterMetadata.upsertFrontendHost(lease);
  }

  countActiveFrontendHosts(now: number): number {
    return this.clusterMetadata.countActiveFrontendHosts(now);
  }

  removeFrontendHost(hostId: string): void {
    return this.clusterMetadata.removeFrontendHost(hostId);
  }

  upsertClusterServiceMember(member: ClusterServiceMember): void {
    return this.clusterMetadata.upsertClusterServiceMember(member);
  }

  listActiveClusterServiceMembers(now: number): ClusterServiceMember[] {
    return this.clusterMetadata.listActiveClusterServiceMembers(now);
  }

  removeClusterServiceMember(hostId: string): void {
    return this.clusterMetadata.removeClusterServiceMember(hostId);
  }

  getServerVersionInfo(): string | undefined {
    return this.clusterMetadata.getServerVersionInfo();
  }

  setServerVersionInfo(versionInfoJson: string): boolean {
    return this.clusterMetadata.setServerVersionInfo(versionInfoJson);
  }

  listCustomSearchAttributes(namespaceId: string): Record<string, number> {
    return this.namespaces.listCustomSearchAttributes(namespaceId);
  }

  addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): boolean {
    return this.namespaces.addCustomSearchAttributes(namespaceId, attributes, typeLimits);
  }

  removeCustomSearchAttributes(namespaceId: string, names: string[]): boolean {
    return this.namespaces.removeCustomSearchAttributes(namespaceId, names);
  }

  createSchedule(schedule: ScheduleRecord): boolean {
    return this.schedules.createSchedule(schedule);
  }

  getSchedule(namespaceId: string, scheduleId: string): ScheduleRecord | undefined {
    return this.schedules.getSchedule(namespaceId, scheduleId);
  }

  listSchedules(namespaceId: string, pageSize: number, offset: number): ScheduleRecord[] {
    return this.schedules.listSchedules(namespaceId, pageSize, offset);
  }

  listSchedulesAfter(namespaceId: string, pageSize: number, afterScheduleId?: string): ScheduleRecord[] {
    return this.schedules.listSchedulesAfter(namespaceId, pageSize, afterScheduleId);
  }

  listSchedulesByPaused(namespaceId: string, paused: boolean, pageSize: number, offset: number): ScheduleRecord[] {
    return this.schedules.listSchedulesByPaused(namespaceId, paused, pageSize, offset);
  }

  listSchedulesByPausedAfter(
    namespaceId: string,
    paused: boolean,
    pageSize: number,
    afterScheduleId?: string,
  ): ScheduleRecord[] {
    return this.schedules.listSchedulesByPausedAfter(namespaceId, paused, pageSize, afterScheduleId);
  }

  countSchedules(namespaceId: string): number {
    return this.schedules.countSchedules(namespaceId);
  }

  countSchedulesByPaused(namespaceId: string, paused: boolean): number {
    return this.schedules.countSchedulesByPaused(namespaceId, paused);
  }

  updateSchedule(schedule: ScheduleRecord, expectedConflictToken: Uint8Array): boolean {
    return this.schedules.updateSchedule(schedule, expectedConflictToken);
  }

  claimDueSchedules(now: number, pageSize: number): ScheduleRecord[] {
    return this.schedules.claimDueSchedules(now, pageSize);
  }

  deleteSchedule(namespaceId: string, scheduleId: string, expectedConflictToken?: Uint8Array): boolean {
    return this.schedules.deleteSchedule(namespaceId, scheduleId, expectedConflictToken);
  }

  createBatchOperation(operation: BatchOperationRecord, maxConcurrent?: number): BatchOperationCreationResult {
    return this.batchOperations.createBatchOperation(operation, maxConcurrent);
  }

  getBatchOperation(namespaceId: string, jobId: string): BatchOperationRecord | undefined {
    return this.batchOperations.getBatchOperation(namespaceId, jobId);
  }

  listBatchOperations(namespaceId: string, pageSize: number, offset: number): BatchOperationRecord[] {
    return this.batchOperations.listBatchOperations(namespaceId, pageSize, offset);
  }

  listBatchOperationPage(
    namespaceId: string,
    pageSize: number,
    position: BatchOperationListPosition,
    isVisible: (requestData: Uint8Array) => boolean,
  ): BatchOperationListPage {
    return this.batchOperations.listBatchOperationPage(namespaceId, pageSize, position, isVisible);
  }

  countBatchOperations(namespaceId: string): number {
    return this.batchOperations.countBatchOperations(namespaceId);
  }

  claimDueBatchOperations(now: number, pageSize: number, leaseMs: number): BatchOperationRecord[] {
    return this.batchOperations.claimDueBatchOperations(now, pageSize, leaseMs);
  }

  updateBatchOperation(operation: BatchOperationRecord, expectedState: number): boolean {
    return this.batchOperations.updateBatchOperation(operation, expectedState);
  }

  createNexusEndpoint(endpoint: NexusEndpointRecord): boolean {
    return this.nexusEndpoints.createNexusEndpoint(endpoint);
  }

  getNexusEndpoint(id: string): NexusEndpointRecord | undefined {
    return this.nexusEndpoints.getNexusEndpoint(id);
  }

  getNexusEndpointByName(name: string): NexusEndpointRecord | undefined {
    return this.nexusEndpoints.getNexusEndpointByName(name);
  }

  listNexusEndpoints(name: string, pageSize: number, offset: number): NexusEndpointRecord[] {
    return this.nexusEndpoints.listNexusEndpoints(name, pageSize, offset);
  }

  updateNexusEndpoint(endpoint: NexusEndpointRecord, expectedVersion: number): boolean {
    return this.nexusEndpoints.updateNexusEndpoint(endpoint, expectedVersion);
  }

  deleteNexusEndpoint(id: string, expectedVersion: number): boolean {
    return this.nexusEndpoints.deleteNexusEndpoint(id, expectedVersion);
  }

  upsertRemoteCluster(cluster: RemoteClusterRecord): void {
    return this.clusterMetadata.upsertRemoteCluster(cluster);
  }

  deleteRemoteCluster(clusterName: string): boolean {
    return this.clusterMetadata.deleteRemoteCluster(clusterName);
  }

  getRemoteClusterByName(clusterName: string): RemoteClusterRecord | undefined {
    return this.clusterMetadata.getRemoteClusterByName(clusterName);
  }

  listRemoteClusters(pageSize: number, offset: number): RemoteClusterRecord[] {
    return this.clusterMetadata.listRemoteClusters(pageSize, offset);
  }

  countRemoteClusters(): number {
    return this.clusterMetadata.countRemoteClusters();
  }

  claimReplicationOutbox(now: number, leaseMs: number): ReplicationOutboxRecord | undefined {
    return this.replication.claimReplicationOutbox(now, leaseMs);
  }

  claimReplicationOutboxWithDiagnostics(now: number, leaseMs: number): ReplicationOutboxClaimResult {
    return this.replication.claimReplicationOutboxWithDiagnostics(now, leaseMs);
  }

  completeReplicationOutbox(id: number, revision: number, leaseUntil: number): boolean {
    return this.replication.completeReplicationOutbox(id, revision, leaseUntil);
  }

  retryReplicationOutbox(id: number, revision: number, leaseUntil: number, availableAt: number, error: string): boolean {
    return this.replication.retryReplicationOutbox(id, revision, leaseUntil, availableAt, error);
  }

  queueTaskQueueUserDataReplication(
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    dataBase64: string,
  ): TaskQueueUserDataReplicationResult {
    return this.replication.queueTaskQueueUserDataReplication(namespaceId, taskQueue, sourceVersion, dataBase64);
  }

  claimInboundTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): InboundTaskQueueUserDataReplicationOutboxRecord[] {
    return this.replication.claimInboundTaskQueueUserDataReplicationOutbox(now, leaseMs, limit);
  }

  completeInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): boolean {
    return this.replication.completeInboundTaskQueueUserDataReplicationOutbox(namespaceId, taskQueue, revision, leaseUntil);
  }

  retryInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean {
    return this.replication.retryInboundTaskQueueUserDataReplicationOutbox(
      namespaceId,
      taskQueue,
      revision,
      leaseUntil,
      availableAt,
      error,
    );
  }

  claimMatchingTaskOutbox(now: number, leaseMs: number, limit: number): MatchingTaskOutboxRecord[] {
    return this.taskQueues.claimMatchingTaskOutbox(now, leaseMs, limit);
  }

  listMatchingTaskOutboxSnapshots(afterTaskId: string, limit: number): MatchingTaskSnapshot[] {
    return this.taskQueues.listMatchingTaskOutboxSnapshots(afterTaskId, limit);
  }

  completeMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, undeliverableError?: string): boolean {
    return this.taskQueues.completeMatchingTaskOutbox(taskId, revision, leaseUntil, undeliverableError);
  }

  retryMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, availableAt: number, error: string): boolean {
    return this.taskQueues.retryMatchingTaskOutbox(taskId, revision, leaseUntil, availableAt, error);
  }

  claimWorkerVersioningProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkerVersioningProjectionOutboxRecord[] {
    return this.workerVersioning.claimWorkerVersioningProjectionOutbox(now, leaseMs, limit);
  }

  completeWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    undeliverableError?: string,
  ): boolean {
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
  ): boolean {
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
  ): WorkflowVisibilityProjectionClaimResult['items'] {
    return this.visibility.claimWorkflowVisibilityProjectionOutbox(now, leaseMs, limit);
  }

  claimWorkflowVisibilityProjectionOutboxWithDiagnostics(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkflowVisibilityProjectionClaimResult {
    return this.visibility.claimWorkflowVisibilityProjectionOutboxWithDiagnostics(now, leaseMs, limit);
  }

  completeWorkflowVisibilityProjectionOutbox(key: WorkflowKey, revision: number, leaseUntil: number): boolean {
    return this.visibility.completeWorkflowVisibilityProjectionOutbox(key, revision, leaseUntil);
  }

  retryWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean {
    return this.visibility.retryWorkflowVisibilityProjectionOutbox(key, revision, leaseUntil, availableAt, error);
  }

  getWorkflowVisibilitySnapshot(
    key: WorkflowKey,
  ): import('./workflow-visibility.js').WorkflowVisibilityDocument | undefined {
    return this.visibility.getWorkflowVisibilitySnapshot(key);
  }

  applyReplicationSnapshot(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence?: number,
  ): 'applied' | 'stale' | 'deferred' {
    return this.replication.applyReplicationSnapshot(senderClusterName, snapshot, snapshotSequence);
  }

  createWorkerDeployment(deployment: WorkerDeploymentRecord): boolean {
    return this.workerDeployments.createWorkerDeployment(deployment);
  }

  getWorkerDeployment(namespaceId: string, name: string): WorkerDeploymentRecord | undefined {
    return this.workerDeployments.getWorkerDeployment(namespaceId, name);
  }

  listWorkerDeployments(namespaceId: string, pageSize: number, offset: number): WorkerDeploymentRecord[] {
    return this.workerDeployments.listWorkerDeployments(namespaceId, pageSize, offset);
  }

  listWorkerDeploymentsPage(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): WorkerDeploymentListPage {
    return this.workerDeployments.listWorkerDeploymentsPage(namespaceId, pageSize, cursor);
  }

  countWorkerDeployments(namespaceId: string): number {
    return this.workerDeployments.countWorkerDeployments(namespaceId);
  }

  updateWorkerDeployment(deployment: WorkerDeploymentRecord, expectedConflictVersion: number): boolean {
    return this.workerDeployments.updateWorkerDeployment(deployment, expectedConflictVersion);
  }

  deleteWorkerDeployment(namespaceId: string, name: string): boolean {
    return this.workerDeployments.deleteWorkerDeployment(namespaceId, name);
  }

  createWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): boolean {
    return this.workerDeployments.createWorkerDeploymentVersion(version);
  }

  getWorkerDeploymentVersion(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): WorkerDeploymentVersionRecord | undefined {
    return this.workerDeployments.getWorkerDeploymentVersion(namespaceId, deploymentName, buildId);
  }

  listWorkerDeploymentVersions(namespaceId: string, deploymentName: string): WorkerDeploymentVersionRecord[] {
    return this.workerDeployments.listWorkerDeploymentVersions(namespaceId, deploymentName);
  }

  updateWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): boolean {
    return this.workerDeployments.updateWorkerDeploymentVersion(version);
  }

  deleteWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): boolean {
    return this.workerDeployments.deleteWorkerDeploymentVersion(namespaceId, deploymentName, buildId);
  }

  observeWorkerDeploymentPoller(poller: WorkerDeploymentPollerRecord): void {
    return this.workerDeployments.observeWorkerDeploymentPoller(poller);
  }

  listWorkerDeploymentPollers(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): WorkerDeploymentPollerRecord[] {
    return this.workerDeployments.listWorkerDeploymentPollers(namespaceId, deploymentName, buildId);
  }

  listWorkerDeploymentPollersByQueue(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): WorkerDeploymentPollerRecord[] {
    return this.workerDeployments.listWorkerDeploymentPollersByQueue(namespaceId, taskQueue, taskQueueType);
  }

  recordWorkerHeartbeatIfAbsent(heartbeat: WorkerHeartbeatRecord): boolean {
    return this.workerMetadata.recordWorkerHeartbeatIfAbsent(heartbeat);
  }

  updateWorkerHeartbeatIfCurrent(current: WorkerHeartbeatRecord, next: WorkerHeartbeatRecord): boolean {
    return this.workerMetadata.updateWorkerHeartbeatIfCurrent(current, next);
  }

  deleteWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): void {
    return this.workerMetadata.deleteWorkerHeartbeat(namespaceId, workerInstanceKey);
  }

  deleteWorkerHeartbeatIfCurrent(heartbeat: WorkerHeartbeatRecord): boolean {
    return this.workerMetadata.deleteWorkerHeartbeatIfCurrent(heartbeat);
  }

  pruneExpiredWorkerHeartbeats(namespaceId: string, cutoffTime: number, limit: number): number {
    return this.workerMetadata.pruneExpiredWorkerHeartbeats(namespaceId, cutoffTime, limit);
  }

  getWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): WorkerHeartbeatRecord | undefined {
    return this.workerMetadata.getWorkerHeartbeat(namespaceId, workerInstanceKey);
  }

  listWorkerHeartbeats(
    namespaceId: string,
    pageSize: number,
    offset: number,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): WorkerHeartbeatRecord[] {
    return this.workerMetadata.listWorkerHeartbeats(namespaceId, pageSize, offset, minimumHeartbeatTime, filter);
  }

  countWorkerHeartbeats(
    namespaceId: string,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): number {
    return this.workerMetadata.countWorkerHeartbeats(namespaceId, minimumHeartbeatTime, filter);
  }

  recordWorkerHeartbeatGroupIfAbsent(group: WorkerHeartbeatGroupRecord): boolean {
    return this.workerMetadata.recordWorkerHeartbeatGroupIfAbsent(group);
  }

  updateWorkerHeartbeatGroupIfCurrent(current: WorkerHeartbeatGroupRecord, next: WorkerHeartbeatGroupRecord): boolean {
    return this.workerMetadata.updateWorkerHeartbeatGroupIfCurrent(current, next);
  }

  getWorkerHeartbeatGroup(namespaceId: string, workerGroupingKey: string): WorkerHeartbeatGroupRecord | undefined {
    return this.workerMetadata.getWorkerHeartbeatGroup(namespaceId, workerGroupingKey);
  }

  listExpiredWorkerHeartbeatGroups(now: number, limit: number): WorkerHeartbeatGroupRecord[] {
    return this.workerMetadata.listExpiredWorkerHeartbeatGroups(now, limit);
  }

  observeTaskQueuePoller(poller: TaskQueuePollerRecord): void {
    return this.workerMetadata.observeTaskQueuePoller(poller);
  }

  recordTaskQueuePollerTarget(poller: import('../domain.js').TaskQueuePollerTargetRecord): void {
    return this.workerMetadata.recordTaskQueuePollerTarget(poller);
  }

  getTaskQueuePollerTargetSummary(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): { totalTargetPollers: number; activePollerCount: number } {
    return this.workerMetadata.getTaskQueuePollerTargetSummary(namespaceId, taskQueue, taskQueueType, sinceTime);
  }

  listTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): TaskQueuePollerRecord[] {
    return this.workerMetadata.listTaskQueuePollers(namespaceId, taskQueue, taskQueueType, sinceTime);
  }

  deleteTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
    workerIdentity: string,
  ): number {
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
  ): import('./store.js').TaskQueueStatsRecord {
    return this.taskQueues.getTaskQueueStats(namespaceId, taskQueue, kinds, now, windowMs);
  }

  getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: import('./store.js').TaskEligibility,
  ): Record<number, import('./store.js').TaskQueueStatsRecord> {
    return this.taskQueues.getTaskQueueStatsByPriority(namespaceId, taskQueue, kinds, now, windowMs, eligibility);
  }

  getTaskQueueStatsByPriorityAsync(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: AsyncTaskEligibility,
  ): Promise<Record<number, TaskQueueStatsRecord>> {
    return this.taskQueues.getTaskQueueStatsByPriorityAsync(namespaceId, taskQueue, kinds, now, windowMs, eligibility);
  }

  getTaskQueueConfig(namespaceId: string, taskQueue: string, taskQueueType: number): TaskQueueConfigRecord | undefined {
    return this.taskQueues.getTaskQueueConfig(namespaceId, taskQueue, taskQueueType);
  }

  setTaskQueueConfig(record: TaskQueueConfigRecord): void {
    return this.taskQueues.setTaskQueueConfig(record);
  }

  getWorkerConfig(namespaceId: string, resourceId: string, workerInstanceKey?: string): Record<string, unknown> {
    return this.workerMetadata.getWorkerConfig(namespaceId, resourceId, workerInstanceKey);
  }

  getWorkerConfigLayer(namespaceId: string, resourceId: string, workerInstanceKey?: string): Record<string, unknown> {
    return this.workerMetadata.getWorkerConfigLayer(namespaceId, resourceId, workerInstanceKey);
  }

  setWorkerConfig(record: WorkerConfigRecord): void {
    return this.workerMetadata.setWorkerConfig(record);
  }

  getWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string): string[][] {
    return this.workerVersioning.getWorkerBuildIdCompatibility(namespaceId, taskQueue);
  }

  setWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string, sets: string[][], updatedAt: number): void {
    return this.workerVersioning.setWorkerBuildIdCompatibility(namespaceId, taskQueue, sets, updatedAt);
  }

  mutateWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    mutate: (sets: string[][]) => string[][],
    updatedAt: number,
  ): string[][] {
    return this.workerVersioning.mutateWorkerBuildIdCompatibility(namespaceId, taskQueue, mutate, updatedAt);
  }

  getWorkerVersioningRules(namespaceId: string, taskQueue: string): WorkerVersioningRulesRecord {
    return this.workerVersioning.getWorkerVersioningRules(namespaceId, taskQueue);
  }

  updateWorkerVersioningRules(record: WorkerVersioningRulesRecord, expectedVersion: number): boolean {
    return this.workerVersioning.updateWorkerVersioningRules(record, expectedVersion);
  }

  observeWorkerBuildIdPoller(poller: WorkerBuildIdPollerRecord): void {
    return this.workerVersioning.observeWorkerBuildIdPoller(poller);
  }

  hasWorkerBuildIdPoller(namespaceId: string, taskQueue: string, buildId: string): boolean {
    return this.workerVersioning.hasWorkerBuildIdPoller(namespaceId, taskQueue, buildId);
  }

  listWorkerBuildIdPollers(namespaceId: string, taskQueue?: string, buildId?: string): WorkerBuildIdPollerRecord[] {
    return this.workerVersioning.listWorkerBuildIdPollers(namespaceId, taskQueue, buildId);
  }

  listWorkerBuildIdTaskQueues(namespaceId: string, buildId: string): string[] {
    return this.workerVersioning.listWorkerBuildIdTaskQueues(namespaceId, buildId);
  }

  listWorkerBuildIdVersioningTaskQueues(namespaceId: string, buildId: string): string[] {
    return this.workerVersioning.listWorkerBuildIdVersioningTaskQueues(namespaceId, buildId);
  }

  createChasmExecution(input: NewChasmExecution): boolean {
    return this.chasm.createChasmExecution(input);
  }

  listChasmExecutions(filter: ChasmExecutionFilter, pageSize: number, offset: number): ChasmExecutionListEntry[] {
    return this.chasm.listChasmExecutions(filter, pageSize, offset);
  }

  listChasmExecutionsPage(
    filter: ChasmExecutionFilter,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): ChasmExecutionPage {
    return this.chasm.listChasmExecutionsPage(filter, pageSize, cursor);
  }

  visitChasmExecutions(
    filter: ChasmExecutionFilter,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void> {
    return this.chasm.visitChasmExecutions(filter, visitor);
  }

  listActiveChasmExecutions(namespaceId: string, archetypeId: number): ChasmExecutionListEntry[] {
    return this.chasm.listActiveChasmExecutions(namespaceId, archetypeId);
  }

  countChasmExecutions(filter: ChasmExecutionFilter): number {
    return this.chasm.countChasmExecutions(filter);
  }

  hasChasmExecutions(filter: ChasmExecutionFilter): boolean {
    return this.chasm.hasChasmExecutions(filter);
  }

  getChasmExecutionWithVisibility(key: ChasmExecutionKey): ChasmExecutionListEntry | undefined {
    return this.chasm.getChasmExecutionWithVisibility(key);
  }

  getChasmExecution(key: ChasmExecutionKey): ChasmExecutionRecord | undefined {
    return this.chasm.getChasmExecution(key);
  }

  getCurrentChasmExecution(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
  ): ChasmExecutionRecord | undefined {
    return this.chasm.getCurrentChasmExecution(namespaceId, businessId, archetypeId);
  }

  getChasmExecutionByCreateRequest(
    namespaceId: string, businessId: string, archetypeId: number, requestId: string,
  ): ChasmExecutionRecord | undefined {
    return this.chasm.getChasmExecutionByCreateRequest(namespaceId, businessId, archetypeId, requestId);
  }

  getChasmUpdateWithStartRequest(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    requestId: string,
  ): ChasmExecutionRecord | undefined {
    return this.chasm.getChasmUpdateWithStartRequest(namespaceId, businessId, archetypeId, requestId);
  }

  listChasmNodes(key: ChasmExecutionKey): ChasmNodeRecord[] {
    return this.chasm.listChasmNodes(key);
  }

  listChasmTasks(key: ChasmExecutionKey): ChasmTaskRecord[] {
    return this.chasm.listChasmTasks(key);
  }

  getChasmTimeSkippingTarget(
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): { blocked: boolean; targetTime?: number } {
    return this.chasm.getChasmTimeSkippingTarget(taskTypeIds, now, targetTime, leaseNow, leaseMs);
  }

  leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow?: number,
  ): ChasmTaskRecord | undefined {
    return this.chasm.leaseChasmTask(now, leaseMs, leaseOwner, taskTypeIds, leaseNow);
  }

  renewChasmTaskLease(id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number): boolean {
    return this.chasm.renewChasmTaskLease(id, leaseOwner, attempt, now, leaseUntil);
  }

  completeChasmTask(id: string, leaseOwner: string, attempt: number): boolean {
    return this.chasm.completeChasmTask(id, leaseOwner, attempt);
  }

  retryChasmTask(id: string, leaseOwner: string, attempt: number, availableAt: number): boolean {
    return this.chasm.retryChasmTask(id, leaseOwner, attempt, availableAt);
  }

  scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number): boolean {
    return this.chasm.scheduleChasmDeletion(key, taskTypeId, now);
  }

  deleteChasmExecution(taskId: string, leaseOwner: string, attempt: number, taskTypeId: number): boolean {
    return this.chasm.deleteChasmExecution(taskId, leaseOwner, attempt, taskTypeId);
  }

  commitChasmTransition(input: ChasmTransitionCommit): boolean {
    return this.chasm.commitChasmTransition(input);
  }

  commitChasmUpdateWithStart(input: ChasmUpdateWithStartCommit): ChasmUpdateWithStartCommitResult {
    return this.chasm.commitChasmUpdateWithStart(input);
  }

  startWorkflow(input: WorkflowStart): boolean {
    const start = this.db.transaction(() => this.insertWorkflowInsideTransaction(input));
    return start();
  }

  terminateWorkflowAndStartSuccessor(
    currentKey: WorkflowKey,
    expectedNextEventId: number,
    terminationEvents: Uint8Array[],
    terminationTasks: NewTask[],
    successor: WorkflowStart,
  ): boolean {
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
    const transaction = this.db.transaction(() => {
      const current = this.getCurrentWorkflow(currentKey.namespaceId, currentKey.workflowId);
      if (!current || current.runId !== currentKey.runId ||
        current.status !== 'running' && current.status !== 'paused') return false;
      const currentRun = this.getWorkflow(currentKey);
      if (!currentRun || currentRun.nextEventId !== expectedNextEventId) return false;
      if (successor.requestId && this.getWorkflowByStartRequest(
        successor.namespaceId, successor.workflowId, successor.requestId,
      )) return false;

      this.appendHistoryInsideTransaction(currentKey, terminationEvents, terminationTasks, 'terminated');
      if (!this.insertWorkflowInsideTransaction(successor)) {
        throw new Error(`Workflow ${successor.workflowId} became active during replacement`);
      }
      return true;
    });
    return transaction.immediate();
  }

  resetWorkflowExecution(
    currentKey: WorkflowKey | undefined,
    currentEvents: Uint8Array[],
    reset: WorkflowStart,
    invalidateCurrentTasks?: TaskInvalidations,
    currentTasks: NewTask[] = [],
  ): boolean {
    const transaction = this.db.transaction(() => {
      const current = this.getCurrentWorkflow(reset.namespaceId, reset.workflowId);
      if ((current?.status === 'running' || current?.status === 'paused') && (!currentKey || current.runId !== currentKey.runId)) return false;
      if (currentKey) {
        const currentRun = this.getWorkflow(currentKey);
        if (!currentRun) return false;
        if (currentRun.status === 'running' || currentRun.status === 'paused') {
          this.appendHistoryInsideTransaction(currentKey, currentEvents, currentTasks, 'terminated', reset);
        }
        this.invalidateTasksInsideTransaction(currentKey, invalidateCurrentTasks);
      }
      if (!this.insertWorkflowInsideTransaction(reset)) {
        throw new Error(`Workflow ${reset.workflowId} became active during reset`);
      }
      if (currentKey) this.callbacks.carryWorkflowCallbacksInsideTransaction(currentKey, reset);
      return true;
    });
    return transaction();
  }

  getCurrentWorkflow(namespaceId: string, workflowId: string): WorkflowRecord | undefined {
    const row = this.statements.getCurrentWorkflow.get(namespaceId, workflowId) as WorkflowRow | undefined;
    return row ? workflowRecord(row) : undefined;
  }

  listWorkflows(namespaceId: string, filter: WorkflowFilter, pageSize: number, offset: number): WorkflowRecord[] {
    return this.visibility.listWorkflows(namespaceId, filter, pageSize, offset);
  }

  listWorkflowsAcrossNamespaces(filter: WorkflowFilter, pageSize: number, offset: number): WorkflowRecord[] {
    return this.visibility.listWorkflowsAcrossNamespaces(filter, pageSize, offset);
  }

  listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<WorkflowRecord> {
    return this.visibility.listWorkflowsPage(namespaceId, filter, pageSize, cursor);
  }

  listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<WorkflowRecord> {
    return this.visibility.listWorkflowsAcrossNamespacesPage(filter, pageSize, cursor);
  }

  countWorkflows(namespaceId: string, filter: WorkflowFilter): number {
    return this.visibility.countWorkflows(namespaceId, filter);
  }

  countWorkflowsAcrossNamespaces(filter: WorkflowFilter): number {
    return this.visibility.countWorkflowsAcrossNamespaces(filter);
  }

  countWorkflowsByStatus(
    namespaceId: string,
    filter: WorkflowFilter,
  ): Array<{ status: WorkflowStatus; count: number }> {
    return this.visibility.countWorkflowsByStatus(namespaceId, filter);
  }

  countWorkflowsAcrossNamespacesByStatus(filter: WorkflowFilter): Array<{ status: WorkflowStatus; count: number }> {
    return this.visibility.countWorkflowsAcrossNamespacesByStatus(filter);
  }

  countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Array<{ value: string; count: number }> {
    return this.visibility.countWorkflowsBySearchAttribute(namespaceId, filter, attributeName);
  }

  getArchivedWorkflow(
    key: WorkflowKey,
    includeHistory?: boolean,
  ): import('./store.js').ArchivedWorkflowExecutionRecord | undefined {
    return this.archival.getArchivedWorkflow(key, includeHistory);
  }

  listArchivedWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): import('./store.js').ArchivedWorkflowExecutionRecord[] {
    return this.archival.listArchivedWorkflows(namespaceId, filter, pageSize, offset);
  }

  listArchivedWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<import('./store.js').ArchivedWorkflowExecutionRecord> {
    return this.archival.listArchivedWorkflowsPage(namespaceId, filter, pageSize, cursor);
  }

  countArchivedWorkflows(namespaceId: string, filter: WorkflowFilter): number {
    return this.archival.countArchivedWorkflows(namespaceId, filter);
  }

  listTimeSkippingWorkflows(_ownedOnly?: boolean): WorkflowRecord[] {
    return this.timeSkipping.listTimeSkippingWorkflows(_ownedOnly);
  }

  removeTimeSkippingWorkflow(key: WorkflowKey): void {
    return this.timeSkipping.removeTimeSkippingWorkflow(key);
  }

  hasWorkflowInFlightTasks(key: WorkflowKey, upToTime?: number, allowWorkflowStartBackoff?: boolean): boolean {
    return this.timeSkipping.hasWorkflowInFlightTasks(key, upToTime, allowWorkflowStartBackoff);
  }

  advanceWorkflowTimeSkippingTasks(
    key: WorkflowKey,
    targetTime: number,
    now: number,
    requireTestServiceTimeSkippingUnlocked?: boolean,
    allowWorkflowStartBackoff?: boolean,
    allowWorkflowTimeoutSkipping?: boolean,
  ): WorkflowTimeSkippingAdvanceResult {
    return this.timeSkipping.advanceWorkflowTimeSkippingTasks(
      key,
      targetTime,
      now,
      requireTestServiceTimeSkippingUnlocked,
      allowWorkflowStartBackoff,
      allowWorkflowTimeoutSkipping,
    );
  }

  initializeTestServiceTimeSkipping(initialTime: number, enabled: boolean, reset: boolean): void {
    return this.timeSkipping.initializeTestServiceTimeSkipping(initialTime, enabled, reset);
  }

  getTestServiceTimeSkippingState(now: number): TestServiceTimeSkippingState | undefined {
    return this.timeSkipping.getTestServiceTimeSkippingState(now);
  }

  lockTestServiceTimeSkipping(now: number): TestServiceTimeSkippingState | undefined {
    return this.timeSkipping.lockTestServiceTimeSkipping(now);
  }

  unlockTestServiceTimeSkipping(now: number): TestServiceTimeSkippingState | undefined {
    return this.timeSkipping.unlockTestServiceTimeSkipping(now);
  }

  advanceTestServiceTimeSkipping(targetTime: number, now: number): TestServiceTimeSkippingState | undefined {
    return this.timeSkipping.advanceTestServiceTimeSkipping(targetTime, now);
  }

  createTestServiceSleep(
    id: string,
    durationMs: number,
    now: number,
    unlockTimeSkipping: boolean,
  ): TestServiceSleepRegistration | undefined {
    return this.timeSkipping.createTestServiceSleep(id, durationMs, now, unlockTimeSkipping);
  }

  registerTestServiceSleep(id: string, targetTime: number, now: number): TestServiceTimeSkippingState | undefined {
    return this.timeSkipping.registerTestServiceSleep(id, targetTime, now);
  }

  removeTestServiceSleep(id: string): void {
    return this.timeSkipping.removeTestServiceSleep(id);
  }

  nextTestServiceSleepTarget(): number | undefined {
    return this.timeSkipping.nextTestServiceSleepTarget();
  }

  countQueuedTasks(namespaceId: string, taskQueue: string, kind: NewTask['kind']): number {
    return this.taskQueues.countQueuedTasks(namespaceId, taskQueue, kind);
  }

  hasQueuedWorkflowTask(key: WorkflowKey): boolean {
    return this.taskQueues.hasQueuedWorkflowTask(key);
  }

  recordActivityHeartbeat(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    details: Uint8Array,
    leaseMs: number,
    countHeartbeat?: boolean,
  ): boolean {
    return this.activityState.recordActivityHeartbeat(
      taskToken,
      key,
      scheduledEventId,
      details,
      leaseMs,
      countHeartbeat,
    );
  }

  getActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): ActivityHeartbeatRecord | undefined {
    return this.activityState.getActivityHeartbeat(key, scheduledEventId);
  }

  clearActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): void {
    return this.activityState.clearActivityHeartbeat(key, scheduledEventId);
  }

  copyActivityHeartbeat(
    key: WorkflowKey,
    fromScheduledEventId: number,
    toScheduledEventId: number,
    preserve: boolean,
  ): void {
    return this.activityState.copyActivityHeartbeat(key, fromScheduledEventId, toScheduledEventId, preserve);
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
  ): WorkflowQueryEnqueueResult {
    return this.workflowQueries.enqueueWorkflowQuery(
      key, taskQueue, queryId, queryData, expiresAt, createQueryTask, historySummary, allowTerminated,
    );
  }

  listPendingWorkflowQueries(key: WorkflowKey): WorkflowQueryRecord[] {
    return this.workflowQueries.listPendingWorkflowQueries(key);
  }

  countPendingWorkflowQueries(key: WorkflowKey): number {
    return this.workflowQueries.countPendingWorkflowQueries(key);
  }

  getWorkflowQuery(queryId: string): WorkflowQueryRecord | undefined {
    return this.workflowQueries.getWorkflowQuery(queryId);
  }

  expireWorkflowQuery(queryId: string): void {
    return this.workflowQueries.expireWorkflowQuery(queryId);
  }

  requeueWorkflowQuery(taskToken: string): boolean {
    return this.workflowQueries.requeueWorkflowQuery(taskToken);
  }

  createWorkflowRule(rule: WorkflowRuleRecord, maxWorkflowRules: number): WorkflowRuleCreationResult {
    return this.workflowRules.createWorkflowRule(rule, maxWorkflowRules);
  }

  getWorkflowRule(namespaceId: string, ruleId: string): WorkflowRuleRecord | undefined {
    return this.workflowRules.getWorkflowRule(namespaceId, ruleId);
  }

  getWorkflowRuleByRequest(namespaceId: string, requestId: string): WorkflowRuleRecord | undefined {
    return this.workflowRules.getWorkflowRuleByRequest(namespaceId, requestId);
  }

  listWorkflowRules(namespaceId: string, pageSize: number, offset: number): WorkflowRuleRecord[] {
    return this.workflowRules.listWorkflowRules(namespaceId, pageSize, offset);
  }

  listWorkflowRulesAfter(namespaceId: string, pageSize: number, cursor?: WorkflowRuleListCursor): WorkflowRuleRecord[] {
    return this.workflowRules.listWorkflowRulesAfter(namespaceId, pageSize, cursor);
  }

  listWorkflowRulesPage(
    namespaceId: string,
    pageSize: number,
    position: WorkflowRuleListPosition,
    isVisible: (record: WorkflowRuleRecord) => boolean,
  ): WorkflowRuleListPage {
    return this.workflowRules.listWorkflowRulesPage(namespaceId, pageSize, position, isVisible);
  }

  listDueWorkflowRules(now: number, limit: number, namespaceIds: readonly string[]): WorkflowRuleRecord[] {
    return this.workflowRules.listDueWorkflowRules(now, limit, namespaceIds);
  }

  setWorkflowRuleExpirations(namespaceId: string, updates: readonly WorkflowRuleExpirationUpdate[]): boolean {
    return this.workflowRules.setWorkflowRuleExpirations(namespaceId, updates);
  }

  countWorkflowRules(namespaceId: string): number {
    return this.workflowRules.countWorkflowRules(namespaceId);
  }

  deleteWorkflowRule(namespaceId: string, ruleId: string, expectedRuleData?: Uint8Array): boolean {
    return this.workflowRules.deleteWorkflowRule(namespaceId, ruleId, expectedRuleData);
  }

  hasWorkflowRuleApplication(namespaceId: string, ruleId: string, key: WorkflowKey, scheduledEventId: number): boolean {
    return this.workflowRules.hasWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId);
  }

  recordWorkflowRuleApplication(namespaceId: string, ruleId: string, key: WorkflowKey, scheduledEventId: number): void {
    return this.workflowRules.recordWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId);
  }

  getWorkflowByStartRequest(namespaceId: string, workflowId: string, requestId: string): WorkflowRecord | undefined {
    const row = this.db.prepare(`
      SELECT * FROM workflow_executions
      WHERE namespace_id = ? AND workflow_id = ? AND request_id = ?
    `).get(namespaceId, workflowId, requestId) as WorkflowRow | undefined;
    return row ? workflowRecord(row) : undefined;
  }

  getWorkflow(key: WorkflowKey): WorkflowRecord | undefined {
    const row = this.statements.getWorkflow.get(key.namespaceId, key.workflowId, key.runId) as WorkflowRow | undefined;
    return row ? workflowRecord(row) : undefined;
  }

  getWorkflowTaskVersion(key: WorkflowKey, scheduledEventId: number, taskId?: string): number | undefined {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) return undefined;
    const selectById = taskId
      ? this.db.prepare(`SELECT task_version FROM tasks WHERE id = ? AND namespace_id = ? AND workflow_id = ?
          AND run_id = ? AND task_kind = 'workflow' AND scheduled_event_id = ?`)
        .get(taskId, key.namespaceId, key.workflowId, key.runId, scheduledEventId) as { task_version: number | null } | undefined
      : undefined;
    const row = selectById ?? this.db.prepare(`SELECT task_version FROM tasks
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
        AND scheduled_event_id = ? AND state IN ('queued', 'leased')
      ORDER BY created_at DESC, id DESC LIMIT 1`)
      .get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as { task_version: number | null } | undefined;
    return row?.task_version === null || row === undefined ? undefined : Number(row.task_version);
  }

  clearWorkflowStickyTaskQueue(key: WorkflowKey): boolean {
    return this.taskQueues.clearWorkflowStickyTaskQueue(key);
  }

  clearStaleStickyWorkflowTasks(
    namespaceId: string,
    taskQueue: string,
    shouldRedirect: (workflow: WorkflowRecord) => boolean,
  ): number {
    return this.taskQueues.clearStaleStickyWorkflowTasks(namespaceId, taskQueue, shouldRedirect);
  }

  listStaleStickyWorkflowTasks(namespaceId: string, taskQueue: string): WorkflowRecord[] {
    return this.taskQueues.listStaleStickyWorkflowTasks(namespaceId, taskQueue);
  }

  listStaleStickyWorkflowTasksPage(namespaceId: string, taskQueue: string, pageSize: number, pageToken?: string) {
    return this.taskQueues.listStaleStickyWorkflowTasksPage(namespaceId, taskQueue, pageSize, pageToken);
  }

  clearStaleStickyWorkflowTask(key: WorkflowKey, expectedStickyTaskQueue: string): boolean {
    return this.taskQueues.clearStaleStickyWorkflowTask(key, expectedStickyTaskQueue);
  }

  shutdownWorkerStickyTaskQueue(namespaceId: string, stickyTaskQueue: string): number {
    return this.taskQueues.shutdownWorkerStickyTaskQueue(namespaceId, stickyTaskQueue);
  }

  rescheduleSessionWorkerLossTimeouts(namespaceId: string, workerQueue: string, availableAt: number): number {
    return this.taskQueues.rescheduleSessionWorkerLossTimeouts(namespaceId, workerQueue, availableAt);
  }

  fallbackStickyWorkflowTask(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    expectedNextEventId: number,
    events: Uint8Array[],
    retryTask: NewTask,
  ): StickyWorkflowTaskFallbackResult {
    return this.taskQueues.fallbackStickyWorkflowTask(
      taskToken,
      key,
      scheduledEventId,
      expectedNextEventId,
      events,
      retryTask,
    );
  }

  deleteWorkflow(key: WorkflowKey): boolean {
    return this.db.transaction(() => {
      this.assertNamespaceCanProgress(key.namespaceId);
      this.archival.archiveWorkflowInsideTransaction(key);
      const result = this.db.prepare(`
        DELETE FROM workflow_executions
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND status NOT IN ('running', 'paused')
      `).run(key.namespaceId, key.workflowId, key.runId);
      if (result.changes) {
        this.replication.queueWorkflowDeletionReplicationInsideTransaction(key);
        this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(key);
      }
      return result.changes > 0;
    })();
  }

  forceDeleteWorkflow(key: WorkflowKey): boolean {
    return this.db.transaction(() => {
      this.assertNamespaceCanProgress(key.namespaceId);
      const live = this.db.prepare(`SELECT 1 FROM workflow_executions
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`).get(key.namespaceId, key.workflowId, key.runId);
      const archived = this.db.prepare(`SELECT 1 FROM archived_workflow_executions
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`).get(key.namespaceId, key.workflowId, key.runId);
      if (!live && !archived) return false;
      this.replication.queueWorkflowExpirationReplicationInsideTransaction(key);
      this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(key);
      this.db.prepare(`DELETE FROM workflow_executions
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`).run(key.namespaceId, key.workflowId, key.runId);
      this.db.prepare(`DELETE FROM archived_workflow_executions
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`).run(key.namespaceId, key.workflowId, key.runId);
      return true;
    })();
  }

  listHistory(key: WorkflowKey): Uint8Array[] {
    const rows = this.statements.eventsForWorkflow.all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
    return rows.map(row => sqliteBytesView(row.event_data));
  }

  listWorkflowHistoryBatchesPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
    archived = false,
  ): WorkflowHistoryBatch[] {
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0 ||
      !Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000) {
      throw new RangeError('History batch page request is invalid');
    }
    const batchTable = archived ? 'archived_workflow_history_batches' : 'workflow_history_batches';
    const eventTable = archived ? 'archived_workflow_events' : 'workflow_events';
    const rows = this.statement(`WITH batches AS (
        SELECT first_event_id, last_event_id FROM ${batchTable}
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND last_event_id > ?
        ORDER BY first_event_id LIMIT ?
      ) SELECT batches.first_event_id, batches.last_event_id, events.event_id, events.event_data
        FROM batches JOIN ${eventTable} AS events
          ON events.namespace_id = ? AND events.workflow_id = ? AND events.run_id = ?
            AND events.event_id BETWEEN batches.first_event_id AND batches.last_event_id
        ORDER BY batches.first_event_id, events.event_id`)
      .all(key.namespaceId, key.workflowId, key.runId, afterEventId, pageSize,
        key.namespaceId, key.workflowId, key.runId) as Array<{
          first_event_id: number;
          last_event_id: number;
          event_id: number;
          event_data: Buffer;
        }>;
    const batches: WorkflowHistoryBatch[] = [];
    for (const row of rows) {
      if (row.event_id <= afterEventId) continue;
      let batch = batches.at(-1);
      if (!batch || batch.firstEventId !== row.first_event_id) {
        batch = { firstEventId: row.first_event_id, lastEventId: row.last_event_id, events: [] };
        batches.push(batch);
      }
      if (historyEventId(row.event_data) !== row.event_id ||
        (batch.events.length > 0 && historyEventId(batch.events.at(-1)!) + 1 !== row.event_id)) {
        throw new Error(`Workflow ${key.workflowId} has a malformed persisted History batch`);
      }
      batch.events.push(sqliteBytesView(row.event_data));
    }
    for (const batch of batches) {
      if (batch.events.length > 0 && historyEventId(batch.events.at(-1)!) !== batch.lastEventId) {
        throw new Error(`Workflow ${key.workflowId} has an incomplete persisted History batch`);
      }
    }
    return batches;
  }

  getWorkflowVersionHistories(key: WorkflowKey): WorkflowVersionHistories | undefined {
    const live = this.getWorkflow(key);
    const events = live ? this.listHistory(key) : this.getArchivedWorkflow(key, true)?.history;
    if (!events?.length) return undefined;
    const branchToken = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(key.runId)
      ? Buffer.from(key.runId.replaceAll('-', ''), 'hex')
      : Buffer.from(key.runId, 'utf8');
    return {
      currentVersionHistoryIndex: 0,
      histories: [{ branchToken, items: historyVersionHistoryItems(events) }],
    };
  }

  listBufferedWorkflowEvents(key: WorkflowKey): Uint8Array[] {
    const rows = this.statement(`SELECT event_data FROM workflow_buffered_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY sequence_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
    return rows.map(row => sqliteBytesView(row.event_data));
  }

  listBufferedWorkflowEventsPage(key: WorkflowKey, afterSequenceId: number, limit: number):
    Array<{ sequenceId: number; eventData: Uint8Array }> {
    validateBufferedWorkflowEventsPage(afterSequenceId, limit);
    const rows = this.statement(`SELECT sequence_id, event_data FROM workflow_buffered_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND sequence_id > ?
      ORDER BY sequence_id LIMIT ?`).all(key.namespaceId, key.workflowId, key.runId, afterSequenceId, limit) as
      Array<{ sequence_id: number; event_data: Buffer }>;
    return rows.map(row => ({ sequenceId: Number(row.sequence_id), eventData: sqliteBytesView(row.event_data) }));
  }

  getBufferedWorkflowEventsReadVersion(key: WorkflowKey): string | undefined {
    return this.getWorkflowHistoryReadVersion(key);
  }

  listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number, archived = false): Uint8Array[] {
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0) {
      throw new RangeError('History page cursor must be a non-negative safe integer event ID');
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > maximumHistoryPageFetchSize) {
      throw new RangeError(`History page size must be an integer between 1 and ${maximumHistoryPageFetchSize}`);
    }
    const table = archived ? 'archived_workflow_events' : 'workflow_events';
    const statement = this.statement(`SELECT event_data FROM ${table}
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id > ?
      ORDER BY event_id LIMIT ?`);
    try {
      statement.pluck(true);
      const events = statement.all(key.namespaceId, key.workflowId, key.runId, afterEventId, pageSize) as Buffer[];
      return events.map(sqliteBytesView);
    } finally {
      statement.pluck(false);
    }
  }

  getWorkflowHistoryReadVersion(key: WorkflowKey): string | undefined {
    const statement = this.historyReadVersionStatement ??= this.statement(sqliteHistoryReadVersionSql).raw(true);
    const row = statement.get(key.namespaceId, key.workflowId, key.runId) as
      [string | number, string | null, string | number | null, string | number | null] | undefined;
    if (row === undefined) return undefined;
    if (row[1] === null) {
      const nextEventId = Number(row[0]);
      return Number.isSafeInteger(nextEventId) && nextEventId >= 1 ? `0:${nextEventId - 1}` : undefined;
    }
    return relationalHistoryReadVersion({
      next_event_id: row[0], source_cluster_name: row[1], failover_version: row[2], snapshot_sequence: row[3],
    });
  }

  listHistoryPageReverse(key: WorkflowKey, beforeEventId: number, pageSize: number, archived = false): Uint8Array[] {
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId < 1) {
      throw new RangeError('Reverse History page cursor must be a positive safe integer event ID');
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > maximumHistoryPageFetchSize) {
      throw new RangeError(`Reverse History page size must be an integer between 1 and ${maximumHistoryPageFetchSize}`);
    }
    const table = archived ? 'archived_workflow_events' : 'workflow_events';
    const statement = this.statement(`SELECT event_data FROM ${table}
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id < ?
      ORDER BY event_id DESC LIMIT ?`);
    try {
      statement.pluck(true);
      const events = statement.all(key.namespaceId, key.workflowId, key.runId, beforeEventId, pageSize) as Buffer[];
      return events.map(sqliteBytesView);
    } finally {
      statement.pluck(false);
    }
  }

  getWorkflowHistoryChangeVersion(key: WorkflowKey): number {
    return this.workflowHistoryChanges.getVersion(key);
  }

  waitForWorkflowHistoryChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowHistoryChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  getWorkflowStateChangeVersion(key: WorkflowKey): number {
    return this.workflowStateChanges.getVersion(key);
  }

  waitForWorkflowStateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowStateChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  notifyWorkflowStateChange(key: WorkflowKey): void {
    this.workflowStateChanges.notify(key);
  }

  getWorkflowUpdateChangeVersion(key: WorkflowKey): number {
    return this.workflowUpdateChanges.getVersion(key);
  }

  waitForWorkflowUpdateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowUpdateChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  getHistoryEvent(key: WorkflowKey, eventId: number): Uint8Array | undefined {
    const row = this.db.prepare(`SELECT event_data FROM workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId, eventId) as { event_data: Buffer } | undefined;
    return row ? sqliteBytesView(row.event_data) : undefined;
  }

  /** The started event of the last completed workflow task before `beforeEventId`; see `completedWorkflowTaskStartedEventId`. */
  getPreviousWorkflowTaskStartedEventId(key: WorkflowKey, beforeEventId: number): number {
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId <= 1) return 0;
    const pageSize = 256;
    let cursor = beforeEventId;
    for (;;) {
      const rows = this.statement(`SELECT event_id, event_data FROM workflow_events
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id < ?
        ORDER BY event_id DESC LIMIT ?`)
        .all(key.namespaceId, key.workflowId, key.runId, cursor, pageSize) as Array<{
          event_id: number;
          event_data: Buffer;
        }>;
      for (const row of rows) {
        const startedEventId = completedWorkflowTaskStartedEventId(row.event_data);
        if (startedEventId !== undefined) return startedEventId;
      }
      if (rows.length < pageSize) return 0;
      cursor = rows[rows.length - 1]!.event_id;
    }
  }

  appendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[] = [],
    status?: WorkflowRecord['status'],
    invalidateTasks?: TaskInvalidations,
  ): void {
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    this.db.transaction(() => {
      historyLimitExceeded = this.appendHistoryInsideTransaction(key, events, newTasks, status);
      this.invalidateTasksInsideTransaction(key, invalidateTasks);
    })();
    if (historyLimitExceeded) throw historyLimitExceeded;
  }

  refreshHistoryTasks(
    key: WorkflowKey,
    tasks: NewTask[],
    expectedNextEventId: number,
    taskKinds: readonly TaskKind[],
    options?: HistoryTaskRefreshOptions,
  ): boolean {
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const refreshed = this.db.transaction(() => {
      const namespaceProgress = this.assertNamespaceCanProgress(key.namespaceId, key.workflowId);
      const workflow = this.getWorkflow(key);
      if (!workflow) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (workflow.nextEventId !== expectedNextEventId) return false;
      if (options?.expectedStateTransitionCount !== undefined &&
        workflow.stateTransitionCount !== options.expectedStateTransitionCount) return false;
      const invalidations: TaskInvalidation[] = [];
      if (taskKinds.length > 0) {
        const placeholders = taskKinds.map(() => '?').join(', ');
        const activeTasks = this.db.prepare(`SELECT DISTINCT task_kind, scheduled_event_id FROM tasks
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind IN (${placeholders})
            AND state IN ('queued', 'leased')`).all(
          key.namespaceId, key.workflowId, key.runId, ...taskKinds,
        ) as Array<{ task_kind: string; scheduled_event_id: number }>;
        for (const task of activeTasks) {
          const scheduledEventId = Number(task.scheduled_event_id);
          if (task.task_kind === 'activity' && options?.runningActivityIds.has(scheduledEventId)) continue;
          invalidations.push({ kind: task.task_kind as TaskInvalidation['kind'], scheduledEventId, includeQueued: true });
        }
      }
      this.invalidateTasksInsideTransaction(key, invalidations);
      historyLimitExceeded = this.appendHistoryInsideTransaction(
        key, [], tasks, undefined, undefined, undefined, undefined, { namespaceProgress },
      );
      return true;
    }).immediate();
    if (historyLimitExceeded) throw historyLimitExceeded;
    return refreshed;
  }

  appendSignalHistory(
    key: WorkflowKey,
    expectedNextEventId: number,
    events: Uint8Array[],
    newTasks: NewTask[] = [],
    status?: WorkflowStatus,
    requestDeduplication?: WorkflowRequestDeduplication,
    invalidateTasks?: TaskInvalidations,
    mutation?: WorkflowSignalAppendMutation,
  ): WorkflowSignalAppendResult {
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const result = this.db.transaction(() => {
      const namespaceProgress = this.assertNamespaceCanProgress(key.namespaceId, key.workflowId);
      const workflow = this.getWorkflow(key);
      if (!workflow) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (requestDeduplication) {
        const existingRequest = this.db.prepare(`SELECT 1 FROM activity_execution_requests
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId,
            requestDeduplication.requestType, requestDeduplication.requestId);
        if (existingRequest) return 'duplicate';
      }
      if (workflow.nextEventId !== expectedNextEventId) return 'retry';
      if (mutation?.expectedStateTransitionCount !== undefined) {
        const expected = mutation.expectedStateTransitionCount;
        if (!Number.isSafeInteger(expected) || expected < 0) {
          throw new RangeError('Expected workflow state transition count must be a non-negative safe integer');
        }
        if ((workflow.stateTransitionCount ?? 0) !== expected) return 'retry';
      }
      if (mutation?.expectedActivityExecutionOptionsData !== undefined) {
        const expected = mutation.expectedActivityExecutionOptionsData;
        if (expected !== null && !(expected instanceof Uint8Array)) {
          throw new TypeError('Expected Activity execution options must be a byte array or null');
        }
        const row = this.db.prepare(`SELECT options_data FROM activity_execution_options
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId) as { options_data: Buffer } | undefined;
        if (expected === null ? Boolean(row) : !row || !Buffer.from(row.options_data).equals(Buffer.from(expected))) {
          return 'retry';
        }
      }
      if (mutation?.expectedScheduledActivityOptionsData) {
        const { scheduledEventId, optionsData: expected } = mutation.expectedScheduledActivityOptionsData;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1 ||
          expected !== null && !(expected instanceof Uint8Array)) {
          throw new TypeError('Expected scheduled Activity options are invalid');
        }
        const row = this.db.prepare(`SELECT options_data FROM scheduled_activity_options
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as { options_data: Buffer } | undefined;
        if (expected === null ? Boolean(row) : !row || !Buffer.from(row.options_data).equals(Buffer.from(expected))) {
          return 'retry';
        }
      }
      if (requestDeduplication) {
        const inserted = this.db.prepare(`INSERT OR IGNORE INTO activity_execution_requests(
          namespace_id, workflow_id, run_id, request_type, request_id, created_at
        ) VALUES (?, ?, ?, ?, ?, ?)`)
          .run(key.namespaceId, key.workflowId, key.runId,
            requestDeduplication.requestType, requestDeduplication.requestId, Date.now());
        if (inserted.changes === 0) return 'duplicate';
      }
      const leasedWorkflowTask = !mutation?.workflowUpdateCallbacksCloseEvent && events.length > 0 &&
        (status === undefined || status === 'running' || status === 'paused') &&
        !workflowHistoryClosesExecution(events) && this.statement(`SELECT 1 FROM tasks AS task
        LEFT JOIN workflow_events AS started ON started.namespace_id = task.namespace_id
          AND started.workflow_id = task.workflow_id AND started.run_id = task.run_id
          AND started.event_id = task.started_event_id
        WHERE task.namespace_id = ? AND task.workflow_id = ? AND task.run_id = ?
          AND task.task_kind = 'workflow' AND task.state IN ('leased', 'queued')
          AND (started.event_id IS NOT NULL OR task.transient_history_json IS NOT NULL) LIMIT 1`)
        .get(key.namespaceId, key.workflowId, key.runId);
      const eventsToAppend = leasedWorkflowTask ? [] : events;
      if (leasedWorkflowTask) {
        const sequence = this.statement(`SELECT COALESCE(MAX(sequence_id), 0) AS sequence_id
          FROM workflow_buffered_events WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId) as { sequence_id: number };
        const insertBuffered = this.statement(`INSERT INTO workflow_buffered_events(
          namespace_id, workflow_id, run_id, sequence_id, event_data
        ) VALUES (?, ?, ?, ?, ?)`);
        events.forEach((event, index) => insertBuffered.run(
          key.namespaceId, key.workflowId, key.runId, Number(sequence.sequence_id) + index + 1,
          Buffer.from(historyEventWithId(event, 0)),
        ));
      }
      if (mutation?.replaceActivityTimeoutsForScheduledEventId !== undefined) {
        const scheduledEventId = mutation.replaceActivityTimeoutsForScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity timeout replacement event ID must be a positive safe integer');
        }
        this.invalidateTasksInsideTransaction(key, {
          kind: 'timeout', scheduledEventId, includeQueued: true,
        });
      }
      if (mutation?.replaceActivityTasksForScheduledEventId !== undefined) {
        const scheduledEventId = mutation.replaceActivityTasksForScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity task replacement event ID must be a positive safe integer');
        }
        this.invalidateTasksInsideTransaction(key, {
          kind: 'activity', scheduledEventId, includeQueued: true,
        });
      }
      if (mutation?.replaceWorkflowStartDelayTask) {
        this.invalidateTasksInsideTransaction(key, {
          kind: 'timeout', scheduledEventId: 1, timeoutType: 'workflow-start-delay', includeQueued: true,
        });
      }
      historyLimitExceeded = this.appendHistoryInsideTransaction(
        key, eventsToAppend, newTasks, status, undefined, undefined, undefined, { namespaceProgress, existingWorkflow: workflow },
      );
      if (!historyLimitExceeded && mutation?.workflowUpdateCallbacksCloseEvent) {
        this.callbacks.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(
          key,
          mutation.workflowUpdateCallbacksCloseEvent.eventId,
          mutation.workflowUpdateCallbacksCloseEvent.eventTime,
        );
      }
      this.invalidateTasksInsideTransaction(key, invalidateTasks);
      if (!historyLimitExceeded && mutation?.queuedActivityTaskUpdate) {
        const update = mutation.queuedActivityTaskUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1 ||
          (update.availableAt !== undefined && (!Number.isSafeInteger(update.availableAt) ||
            !Number.isFinite(new Date(update.availableAt).getTime()))) ||
          (update.attempt !== undefined && (!Number.isSafeInteger(update.attempt) || update.attempt < 0)) ||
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
        this.db.prepare(`UPDATE tasks SET task_queue = COALESCE(?, task_queue), available_at = COALESCE(?, available_at),
            attempt = COALESCE(?, attempt)
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
            AND task_kind = 'activity' AND state = 'queued'`)
          .run(update.taskQueue ?? null, update.availableAt ?? null, update.attempt ?? null,
            key.namespaceId, key.workflowId, key.runId, update.scheduledEventId);
        const queuedTasks = this.db.prepare(`SELECT * FROM tasks WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND scheduled_event_id = ? AND task_kind = 'activity' AND state = 'queued'`)
          .all(key.namespaceId, key.workflowId, key.runId, update.scheduledEventId) as TaskRow[];
        const updatePriority = this.db.prepare(`UPDATE tasks SET priority_key = ?, fairness_key = ?, fairness_weight = ? WHERE id = ?`);
        for (const task of queuedTasks) {
          const scheduling = this.taskSchedulingMetadata({
            namespaceId: task.namespace_id,
            workflowId: task.workflow_id,
            runId: task.run_id,
            kind: 'activity',
            taskQueue: task.task_queue,
            scheduledEventId: task.scheduled_event_id,
          });
          updatePriority.run(scheduling.priorityKey, scheduling.fairnessKey, scheduling.fairnessWeight, task.id);
        }
      }
      if (!historyLimitExceeded && mutation?.activityExecutionStateUpdate) {
        this.activityState.setActivityExecutionStateInsideTransaction(mutation.activityExecutionStateUpdate);
      }
      if (!historyLimitExceeded && mutation?.activityExecutionStateClearScheduledEventId !== undefined) {
        const scheduledEventId = mutation.activityExecutionStateClearScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity execution state clear event ID must be a positive safe integer');
        }
        this.activityState.clearActivityExecutionStateInsideTransaction(key, scheduledEventId);
      }
      if (!historyLimitExceeded && mutation?.activityHeartbeatUpdate) {
        const update = mutation.activityHeartbeatUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1 ||
          !(update.details instanceof Uint8Array) || !Number.isSafeInteger(update.updatedAt) || update.updatedAt < 0) {
          throw new TypeError('Activity heartbeat update is invalid');
        }
        this.db.prepare(`INSERT INTO activity_heartbeats(
            namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count
          ) VALUES (?, ?, ?, ?, ?, ?, 0)
          ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
            details = excluded.details, updated_at = excluded.updated_at`)
          .run(key.namespaceId, key.workflowId, key.runId, update.scheduledEventId,
            Buffer.from(update.details), update.updatedAt);
        this.db.prepare(`UPDATE workflow_executions SET state_transition_count = COALESCE(state_transition_count, 0) + 1
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId);
      }
      if (!historyLimitExceeded && mutation?.activityExecutionOptionsUpdate !== undefined) {
        const optionsData = mutation.activityExecutionOptionsUpdate;
        if (optionsData === null) {
          const deleted = this.db.prepare(`DELETE FROM activity_execution_options
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId);
          if (deleted.changes) this.db.prepare(`UPDATE workflow_executions
            SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId);
        } else {
          if (!(optionsData instanceof Uint8Array)) throw new TypeError('Activity execution options must be a byte array');
          this.db.prepare(`INSERT INTO activity_execution_options(namespace_id, workflow_id, run_id, options_data, updated_at)
            VALUES (?, ?, ?, ?, ?) ON CONFLICT(namespace_id, workflow_id, run_id)
            DO UPDATE SET options_data = excluded.options_data, updated_at = excluded.updated_at`)
            .run(key.namespaceId, key.workflowId, key.runId, Buffer.from(optionsData), Date.now());
          this.db.prepare(`UPDATE workflow_executions SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId);
        }
      }
      if (!historyLimitExceeded && mutation?.scheduledActivityOptionsUpdate) {
        const update = mutation.scheduledActivityOptionsUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options event ID must be a positive safe integer');
        }
        if (update.optionsData === null) {
          const deleted = this.db.prepare(`DELETE FROM scheduled_activity_options
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId, update.scheduledEventId);
          if (deleted.changes) this.db.prepare(`UPDATE workflow_executions
            SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId);
        } else {
          if (!(update.optionsData instanceof Uint8Array)) throw new TypeError('Scheduled Activity options must be a byte array');
          this.db.prepare(`INSERT INTO scheduled_activity_options(
              namespace_id, workflow_id, run_id, scheduled_event_id, options_data, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
            DO UPDATE SET options_data = excluded.options_data, updated_at = excluded.updated_at`)
            .run(key.namespaceId, key.workflowId, key.runId, update.scheduledEventId,
              Buffer.from(update.optionsData), Date.now());
          this.db.prepare(`UPDATE workflow_executions SET state_transition_count = COALESCE(state_transition_count, 0) + 1
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId);
        }
      }
      if (!historyLimitExceeded && mutation?.activityPauseUpdate) {
        this.activityState.setActivityPauseInsideTransaction(mutation.activityPauseUpdate, false);
      }
      if (!historyLimitExceeded && mutation?.workflowRuleApplicationUpdates) {
        for (const application of mutation.workflowRuleApplicationUpdates) {
          this.workflowRules.recordWorkflowRuleApplicationInsideTransaction(
            key.namespaceId, application.ruleId, key, application.scheduledEventId, false,
          );
        }
      }
      if (!historyLimitExceeded && mutation?.clearActivityHeartbeatScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearActivityHeartbeatScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity heartbeat clear event ID must be a positive safe integer');
        }
        const deleted = this.db.prepare(`DELETE FROM activity_heartbeats
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId);
        if (deleted.changes) this.db.prepare(`UPDATE workflow_executions
          SET state_transition_count = COALESCE(state_transition_count, 0) + 1
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId);
      }
      if (!historyLimitExceeded && mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearScheduledActivityOptionsScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options clear event ID must be a positive safe integer');
        }
        const deleted = this.db.prepare(`DELETE FROM scheduled_activity_options
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId);
        if (deleted.changes) this.db.prepare(`UPDATE workflow_executions
          SET state_transition_count = state_transition_count + 1
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
          .run(key.namespaceId, key.workflowId, key.runId);
      }
      if (!historyLimitExceeded && mutation?.queuedActivityTaskUpdate?.refreshPriority) {
        const scheduledEventId = mutation.queuedActivityTaskUpdate.scheduledEventId;
        const queuedTasks = this.db.prepare(`SELECT * FROM tasks WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND scheduled_event_id = ? AND task_kind = 'activity' AND state = 'queued'`)
          .all(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as TaskRow[];
        const updatePriority = this.db.prepare(`UPDATE tasks SET priority_key = ?, fairness_key = ?, fairness_weight = ? WHERE id = ?`);
        for (const task of queuedTasks) {
          const scheduling = this.taskSchedulingMetadata({
            namespaceId: task.namespace_id,
            workflowId: task.workflow_id,
            runId: task.run_id,
            kind: 'activity',
            taskQueue: task.task_queue,
            scheduledEventId: task.scheduled_event_id,
          });
          updatePriority.run(scheduling.priorityKey, scheduling.fairnessKey, scheduling.fairnessWeight, task.id);
        }
      }
      if (!historyLimitExceeded && mutation?.clearActivityExecutionRequestData) {
        this.db.prepare(`DELETE FROM activity_execution_requests
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId,
            mutation.clearActivityExecutionRequestData.requestType,
            mutation.clearActivityExecutionRequestData.requestId);
      }
      if (!historyLimitExceeded && mutation?.activityExecutionRequestDataUpdates?.length) {
        const updateRequestData = this.db.prepare(`INSERT INTO activity_execution_requests
          (namespace_id, workflow_id, run_id, request_type, request_id, request_data, created_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(namespace_id, workflow_id, run_id, request_type, request_id)
          DO UPDATE SET request_data = excluded.request_data, created_at = excluded.created_at`);
        for (const update of mutation.activityExecutionRequestDataUpdates) {
          if (!(update.requestData instanceof Uint8Array)) {
            throw new TypeError('Activity request data must be a byte array');
          }
          updateRequestData.run(key.namespaceId, key.workflowId, key.runId,
            update.requestType, update.requestId, Buffer.from(update.requestData), Date.now());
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
        this.replication.queueWorkflowReplicationInsideTransaction(key);
      }
      return 'appended';
    }).immediate();
    if (historyLimitExceeded) throw historyLimitExceeded;
    return result;
  }

  private invalidateTasksInsideTransaction(key: WorkflowKey, invalidateTasks?: TaskInvalidations): void {
    if (!invalidateTasks) return;
    for (const invalidation of Array.isArray(invalidateTasks) ? invalidateTasks : [invalidateTasks]) {
      if (invalidation.kind === 'workflow') {
        this.rollbackTransientWorkflowTaskInsideTransaction(
          key, invalidation.scheduledEventId, invalidation.startedEventId, invalidation.attempt,
        );
      }
      if (invalidation.includeQueued) {
        const timeoutTypeClause = invalidation.timeoutType === undefined ? '' : ' AND timeout_type = ?';
        const attemptClause = invalidation.attempt === undefined ? '' : ' AND attempt = ?';
        const values = [key.namespaceId, key.workflowId, key.runId,
          invalidation.kind, invalidation.scheduledEventId,
          ...(invalidation.timeoutType === undefined ? [] : [invalidation.timeoutType]),
          ...(invalidation.attempt === undefined ? [] : [invalidation.attempt])];
        this.statement(`
          UPDATE tasks
          SET state = 'completed', lease_owner = NULL, lease_until = NULL, transient_history_json = NULL
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND task_kind = ? AND scheduled_event_id = ?${timeoutTypeClause} AND state IN ('queued', 'leased')${attemptClause}
        `).run(...values);
      } else if (invalidation.startedEventId !== undefined) {
        const timeoutTypeClause = invalidation.timeoutType === undefined ? '' : ' AND timeout_type = ?';
        const attemptClause = invalidation.attempt === undefined ? '' : ' AND attempt = ?';
        const values = [key.namespaceId, key.workflowId, key.runId, invalidation.kind,
          invalidation.scheduledEventId, invalidation.startedEventId,
          ...(invalidation.timeoutType === undefined ? [] : [invalidation.timeoutType]),
          ...(invalidation.attempt === undefined ? [] : [invalidation.attempt])];
        this.statement(`
          UPDATE tasks
          SET state = 'completed', lease_owner = NULL, lease_until = NULL, transient_history_json = NULL
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND task_kind = ? AND scheduled_event_id = ? AND started_event_id = ?${timeoutTypeClause} AND state = 'leased'${attemptClause}
        `).run(...values);
      }
    }
  }

  private updateWorkflowReportedProblemsInsideTransaction(key: WorkflowKey, problems: string[]): void {
    const result = this.db.prepare(`UPDATE workflow_executions SET reported_problems_json = ?
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(JSON.stringify(problems), key.namespaceId, key.workflowId, key.runId);
    if (result.changes !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
    this.visibility.replaceWorkflowSearchAttributeInsideTransaction(
      key,
      'workflow_search_attribute_values',
      'TemporalReportedProblems',
      systemSearchAttributes.TemporalReportedProblems!,
      problems.length ? problems : null,
    );
  }

  private rollbackTransientWorkflowTaskInsideTransaction(
    key: WorkflowKey,
    scheduledEventId: number,
    startedEventId?: number,
    attempt?: number,
  ): void {
    const workflow = this.statement(`SELECT next_event_id, transient_workflow_task_json FROM workflow_executions
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId) as {
        next_event_id: number;
        transient_workflow_task_json: string | null;
      } | undefined;
    const transient = workflow?.transient_workflow_task_json
      ? JSON.parse(workflow.transient_workflow_task_json) as NonNullable<WorkflowRecord['transientWorkflowTask']>
      : undefined;
    if (!workflow || !transient || transient.scheduledEventId !== scheduledEventId ||
      (startedEventId !== undefined && transient.startedEventId !== startedEventId) ||
      (attempt !== undefined && transient.attempt !== attempt)) return;
    const started = this.db.prepare(`SELECT 1 FROM workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId, transient.startedEventId);
    if (started) return;
    if (workflow.next_event_id !== transient.startedEventId + 1) {
      throw new Error(`Cannot roll back transient workflow task ${scheduledEventId} after history advanced`);
    }
    this.db.prepare(`UPDATE workflow_executions SET next_event_id = ?, transient_workflow_task_json = NULL
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(transient.scheduledEventId, key.namespaceId, key.workflowId, key.runId);
    this.db.prepare(`UPDATE tasks SET transient_history_json = NULL
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
        AND scheduled_event_id = ? AND started_event_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId, transient.scheduledEventId, transient.startedEventId);
  }

  reopenWorkflow(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    status: WorkflowRecord['status'],
    mutation?: WorkflowReopenMutation,
  ): WorkflowSignalAppendResult {
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const result = this.db.transaction(() => {
      const namespaceProgress = this.assertNamespaceCanProgress(key.namespaceId, key.workflowId);
      const workflow = this.getWorkflow(key);
      if (!workflow) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (mutation?.requestDeduplication) {
        const existingRequest = this.db.prepare(`SELECT 1 FROM activity_execution_requests
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId, mutation.requestDeduplication.requestType,
            mutation.requestDeduplication.requestId);
        if (existingRequest) return 'duplicate';
      }
      if (mutation?.expectedNextEventId !== undefined && workflow.nextEventId !== mutation.expectedNextEventId) {
        return 'retry';
      }
      if (mutation?.requestDeduplication) {
        const inserted = this.db.prepare(`INSERT OR IGNORE INTO activity_execution_requests(
          namespace_id, workflow_id, run_id, request_type, request_id, created_at
        ) VALUES (?, ?, ?, ?, ?, ?)`).run(key.namespaceId, key.workflowId, key.runId,
          mutation.requestDeduplication.requestType, mutation.requestDeduplication.requestId, Date.now());
        if (inserted.changes === 0) return 'duplicate';
      }
      this.db.prepare(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind IN ('activity', 'timeout')
          AND state IN ('queued', 'leased')`).run(key.namespaceId, key.workflowId, key.runId);
      historyLimitExceeded = this.appendHistoryInsideTransaction(
        key, events, newTasks, status, undefined, undefined, undefined, { namespaceProgress, existingWorkflow: workflow },
      );
      if (!historyLimitExceeded) {
        this.db.prepare(`UPDATE workflow_executions SET status = ?, close_time = NULL
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`).run(status, key.namespaceId, key.workflowId, key.runId);
        if (mutation?.activityExecutionStateClearScheduledEventId !== undefined) {
          this.db.prepare(`DELETE FROM activity_execution_states
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId, mutation.activityExecutionStateClearScheduledEventId);
        }
        if (mutation?.activityExecutionStateUpdate) {
          this.activityState.setActivityExecutionStateInsideTransaction(mutation.activityExecutionStateUpdate);
        }
        if (mutation?.clearActivityExecutionOptions) {
          this.db.prepare(`DELETE FROM activity_execution_options
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId);
        }
        if (mutation?.activityHeartbeatCopy) {
          const heartbeat = mutation.activityHeartbeatCopy;
          if (!Number.isSafeInteger(heartbeat.fromScheduledEventId) || heartbeat.fromScheduledEventId < 1 ||
            !Number.isSafeInteger(heartbeat.toScheduledEventId) || heartbeat.toScheduledEventId < 1) {
            throw new RangeError('Activity heartbeat copy event IDs must be positive safe integers');
          }
          if (heartbeat.preserve) {
            this.db.prepare(`INSERT INTO activity_heartbeats(
                namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count
              ) SELECT namespace_id, workflow_id, run_id, ?, details, updated_at, heartbeat_count
                FROM activity_heartbeats
                WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
              ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
              DO UPDATE SET details = excluded.details, updated_at = excluded.updated_at,
                heartbeat_count = excluded.heartbeat_count`)
              .run(heartbeat.toScheduledEventId, key.namespaceId, key.workflowId, key.runId, heartbeat.fromScheduledEventId);
          } else {
            this.db.prepare(`DELETE FROM activity_heartbeats
              WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
              .run(key.namespaceId, key.workflowId, key.runId, heartbeat.toScheduledEventId);
          }
        }
        if (mutation?.clearActivityExecutionRequestData) {
          this.db.prepare(`DELETE FROM activity_execution_requests
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId,
              mutation.clearActivityExecutionRequestData.requestType, mutation.clearActivityExecutionRequestData.requestId);
        }
      }
      this.replication.queueWorkflowReplicationInsideTransaction(key);
      return 'appended';
    })();
    if (historyLimitExceeded) throw historyLimitExceeded;
    return result;
  }

  getActivityExecutionOptions(key: WorkflowKey): Uint8Array | undefined {
    return this.activityState.getActivityExecutionOptions(key);
  }

  setActivityExecutionOptions(key: WorkflowKey, optionsData: Uint8Array): void {
    return this.activityState.setActivityExecutionOptions(key, optionsData);
  }

  clearActivityExecutionOptions(key: WorkflowKey): void {
    return this.activityState.clearActivityExecutionOptions(key);
  }

  getScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Uint8Array | undefined {
    return this.activityState.getScheduledActivityOptions(key, scheduledEventId);
  }

  setScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number, optionsData: Uint8Array): void {
    return this.activityState.setScheduledActivityOptions(key, scheduledEventId, optionsData);
  }

  clearScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): void {
    return this.activityState.clearScheduledActivityOptions(key, scheduledEventId);
  }

  getActivityPause(key: WorkflowKey, scheduledEventId: number): ActivityPauseRecord | undefined {
    return this.activityState.getActivityPause(key, scheduledEventId);
  }

  setActivityPause(pause: ActivityPauseRecord): void {
    return this.activityState.setActivityPause(pause);
  }

  getActivityExecutionState(key: WorkflowKey, scheduledEventId: number): ActivityExecutionStateRecord | undefined {
    return this.activityState.getActivityExecutionState(key, scheduledEventId);
  }

  setActivityExecutionState(state: ActivityExecutionStateRecord): void {
    return this.activityState.setActivityExecutionState(state);
  }

  clearActivityExecutionState(key: WorkflowKey, scheduledEventId: number): void {
    return this.activityState.clearActivityExecutionState(key, scheduledEventId);
  }

  refreshActivityTimeoutTasks(key: WorkflowKey, scheduledEventId: number, tasks: NewTask[]): void {
    return this.activityState.refreshActivityTimeoutTasks(key, scheduledEventId, tasks);
  }

  hasActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): boolean {
    return this.activityState.hasActivityExecutionRequest(key, requestType, requestId);
  }

  recordActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): void {
    return this.activityState.recordActivityExecutionRequest(key, requestType, requestId);
  }

  getActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): Uint8Array | undefined {
    return this.activityState.getActivityExecutionRequestData(key, requestType, requestId);
  }

  recordActivityExecutionRequestData(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
    requestData: Uint8Array,
  ): void {
    return this.activityState.recordActivityExecutionRequestData(key, requestType, requestId, requestData);
  }

  clearActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): void {
    return this.activityState.clearActivityExecutionRequestData(key, requestType, requestId);
  }

  updateQueuedActivityTask(
    key: WorkflowKey,
    scheduledEventId: number,
    taskQueue?: string,
    availableAt?: number,
    attempt?: number,
  ): void {
    return this.activityState.updateQueuedActivityTask(key, scheduledEventId, taskQueue, availableAt, attempt);
  }

  enqueueTask(task: NewTask): string {
    return this.db.transaction(() => {
      this.assertNamespaceCanProgress(task.namespaceId);
      const id = this.insertTask(task);
      this.replication.queueWorkflowReplicationInsideTransaction(task);
      return id;
    })();
  }

  leaseTask(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number,
  ): LeasedTask | undefined {
    return this.taskLifecycle.leaseTask(namespaceId, taskQueue, kind, owner, leaseMs);
  }

  leaseTaskAndAppendHistory(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number | ((task: LeasedTask, workflow: WorkflowRecord, transaction?: TaskStartTransactionContext) => number),
    buildStartedEvent: StartedEventFactory,
    canLease?: TaskEligibility,
    appendStartedEvent?: boolean,
    queueConfigOverrides?: Record<string, unknown>,
  ): { task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined {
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

  leaseTaskAndAppendHistoryAsync(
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
    return this.taskLifecycle.leaseTaskAndAppendHistoryAsync(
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

  startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: StartedEventFactory,
    historyLimit?: { exceeded?: WorkflowHistoryLimitExceededError },
  ): LeasedTaskStartResult | undefined {
    return this.taskLifecycle.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent, historyLimit);
  }

  startLeasedTaskAndAppendHistoryAsync(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined> {
    return this.taskLifecycle.startLeasedTaskAndAppendHistoryAsync(taskToken, requestId, buildStartedEvent);
  }

  startQueuedTaskAndAppendHistoryAsync(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
    expectedMatchingRevision: number,
  ): Promise<LeasedTaskStartResult | undefined> {
    return this.taskLifecycle.startQueuedTaskAndAppendHistoryAsync(
      taskId,
      taskToken,
      attempt,
      leaseUntil,
      requestId,
      buildStartedEvent,
      expectedMatchingRevision,
    );
  }

  getTaskStartInfo(taskId: string): TaskStartInfo | undefined {
    return this.taskLifecycle.getTaskStartInfo(taskId);
  }

  startQueuedTaskAndAppendHistory(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: StartedEventFactory,
    expectedMatchingRevision: number,
  ): LeasedTaskStartResult | undefined {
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
  ): LeasedTask | undefined {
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

  getTaskByToken(taskToken: string): LeasedTask | undefined {
    return this.taskLifecycle.getTaskByToken(taskToken);
  }

  getNexusTaskByToken(taskToken: string): LeasedTask | undefined {
    return this.taskLifecycle.getNexusTaskByToken(taskToken);
  }

  getTaskState(
    key: WorkflowKey,
    scheduledEventId: number,
    kind: NewTask['kind'],
    timeoutType?: NewTask['timeoutType'],
  ): TaskStateRecord | undefined {
    return this.taskLifecycle.getTaskState(key, scheduledEventId, kind, timeoutType);
  }

  getLeasedActivityTask(key: WorkflowKey, scheduledEventId: number): LeasedTask | undefined {
    return this.taskLifecycle.getLeasedActivityTask(key, scheduledEventId);
  }

  getLeasedWorkflowTask(key: WorkflowKey, scheduledEventId: number): LeasedTask | undefined {
    return this.taskLifecycle.getLeasedWorkflowTask(key, scheduledEventId);
  }

  completeTask(taskToken: string): void {
    return this.taskLifecycle.completeTask(taskToken);
  }

  listCallbackDeliveries(key: WorkflowKey, trigger?: CallbackDeliveryRecord['trigger']): CallbackDeliveryRecord[] {
    return this.callbacks.listCallbackDeliveries(key, trigger);
  }

  discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateId: string): void {
    return this.callbacks.discardWorkflowUpdateCallbackDeliveries(key, updateId);
  }

  getCallbackDelivery(id: string): CallbackDeliveryRecord | undefined {
    return this.callbacks.getCallbackDelivery(id);
  }

  leaseCallbackDelivery(namespaceId: string, now: number, leaseMs: number): CallbackDeliveryRecord | undefined {
    return this.callbacks.leaseCallbackDelivery(namespaceId, now, leaseMs);
  }

  scheduleCallbackHandlerTask(deliveryId: string, leaseOwner: string, task: NewTask): boolean {
    return this.callbacks.scheduleCallbackHandlerTask(deliveryId, leaseOwner, task);
  }

  finishCallbackHandlerTask(
    taskToken: string,
    completedAt: number,
    outcome: { success: boolean; permanentFailure?: boolean; retryAt?: number; failure?: Record<string, unknown> },
  ): boolean {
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
  ): boolean {
    return this.callbacks.finishCallbackDelivery(id, leaseOwner, completedAt, outcome);
  }

  completeTaskAndAppendHistory(
    taskToken: string,
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteTaskOptions = {},
  ): boolean {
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
  ): boolean {
    return this.taskLifecycle.completeSpeculativeWorkflowTaskAndAppendHistory(key, events, options);
  }

  requeueExpiredTasks(now: number): number {
    return this.taskLifecycle.requeueExpiredTasks(now);
  }

  private assertNamespaceCanProgress(
    namespaceId: string,
    workflowId?: string,
    namespaceProgress?: SQLiteNamespaceProgress,
  ): SQLiteNamespaceProgress {
    if (workflowId !== undefined) {
      this.shardLeases.assertWorkflowShardOwnership(namespaceId, workflowId);
    } else if (!this.shardLeases.isHistoryShardOwner()) {
      const missingShard = Array.from({ length: this.historyShardCount }, (_, index) => index + 1)
        .find(shardId => !this.shardLeases.historyShardLeases.has(shardId)) ?? 1;
      const owner = this.statement('SELECT owner_id FROM history_shards WHERE shard_id = ?')
        .get(missingShard) as { owner_id: string } | undefined;
      throw new HistoryShardOwnershipLostError(missingShard, owner?.owner_id);
    }
    const row = namespaceProgress ?? this.statement(`SELECT id, state, active_cluster_name, failover_version, is_global_namespace
      FROM namespaces WHERE id = ?`).get(namespaceId) as SQLiteNamespaceProgress | undefined;
    if (!row || row.id !== namespaceId) throw new Error(`Namespace ${namespaceId} was not found`);
    if (row.state !== 1 && row.state !== 2) throw new NamespaceProgressStoppedError(namespaceId, row.state);
    if (row.active_cluster_name !== this.localClusterName) {
      throw new NamespaceProgressStoppedError(namespaceId, row.state, row.active_cluster_name, this.localClusterName);
    }
    return row;
  }

  private nextHistoryTaskId(): number {
    const row = this.statement(`UPDATE temporal_history_task_id_sequence SET current_id = current_id + 1
      WHERE singleton_id = 1 RETURNING current_id`).get() as { current_id: number } | undefined;
    if (!row || !Number.isSafeInteger(row.current_id) || row.current_id < 1) {
      throw new Error('Unable to allocate a safe Temporal task ID');
    }
    return row.current_id;
  }

  private workerCommandTasksForWorkflowCloseInsideTransaction(
    key: WorkflowKey,
    existingTasks: NewTask[],
  ): NewTask[] {
    const scheduledEventIds = new Set(existingTasks
      .filter(task => task.kind === 'worker-command')
      .map(task => task.scheduledEventId));
    const queuedCommands = this.db.prepare(`SELECT scheduled_event_id FROM tasks
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'worker-command'
        AND task_queue <> '' AND worker_command_task_token IS NOT NULL AND state IN ('queued', 'leased')`)
      .all(key.namespaceId, key.workflowId, key.runId) as
      Array<{ scheduled_event_id: number }>;
    for (const task of queuedCommands) scheduledEventIds.add(task.scheduled_event_id);
    const activityStates = this.db.prepare(`SELECT scheduled_event_id, state_json FROM activity_execution_states
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`).all(
      key.namespaceId, key.workflowId, key.runId,
    ) as Array<{ scheduled_event_id: number; state_json: string }>;
    const tasks: NewTask[] = [];
    for (const row of activityStates) {
      const scheduledEventId = Number(row.scheduled_event_id);
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId <= 0 || scheduledEventIds.has(scheduledEventId)) continue;
      const state = JSON.parse(row.state_json) as ActivityExecutionStateRecord;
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

  private insertTask(task: NewTask, scheduledVersion?: number | null): string {
    const id = randomUUID();
    const temporalTaskId = this.nextHistoryTaskId();
    const scheduling = this.taskSchedulingMetadata(task);
    const stickyExecution = task.kind === 'workflow'
      ? this.db.prepare(`SELECT sticky_task_queue, sticky_schedule_to_start_timeout_ms FROM workflow_executions
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .get(task.namespaceId, task.workflowId, task.runId) as { sticky_task_queue: string; sticky_schedule_to_start_timeout_ms: number } | undefined
      : undefined;
    const taskQueue = stickyExecution?.sticky_task_queue || task.taskQueue;
    const pollNamespaceId = task.taskQueueNamespaceId ?? task.namespaceId;
    const createdAt = Date.now();
    const availableAt = task.availableAt ?? createdAt;
    const taskVersion = task.kind === 'workflow'
      ? scheduledVersion === undefined ? this.workflowTaskVersion(task) : scheduledVersion
      : null;
    this.db.prepare(`
      INSERT INTO tasks(
        id, temporal_task_id, namespace_id, poll_namespace_id, workflow_id, run_id, history_shard_id, task_kind, task_queue,
        scheduled_event_id, task_version, available_at, started_event_id, attempt, timeout_type, trigger_event_id, trigger_attempt, created_at, query_id,
        callback_delivery_id, callback_delivery_attempt, worker_command_task_token,
        priority_key, fairness_key, fairness_weight, reset_attempt
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      id,
      temporalTaskId,
      task.namespaceId,
      pollNamespaceId,
      task.workflowId,
      task.runId,
      workflowHistoryShardId(task.namespaceId, task.workflowId, this.historyShardCount),
      task.kind,
      taskQueue,
      task.scheduledEventId,
      taskVersion,
      availableAt,
      task.attempt ?? 0,
      task.timeoutType ?? null,
      task.triggerEventId ?? null,
      task.triggerAttempt ?? null,
      createdAt,
      task.queryId ?? null,
      task.callbackDeliveryId ?? null,
      task.callbackDeliveryAttempt ?? null,
      task.workerCommandTaskToken ?? null,
      scheduling.priorityKey,
      scheduling.fairnessKey,
      scheduling.fairnessWeight,
      Number(task.resetAttempt ?? false),
    );
    this.taskQueues.recordTaskQueueMetricEvent(pollNamespaceId, taskQueue, task.kind, 'add', createdAt, scheduling.priorityKey, id);
    if (task.kind === 'workflow' && stickyExecution?.sticky_task_queue === taskQueue && stickyExecution.sticky_schedule_to_start_timeout_ms > 0) {
      this.insertTask({
        namespaceId: task.namespaceId,
        workflowId: task.workflowId,
        runId: task.runId,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: task.scheduledEventId,
        timeoutType: 'workflow-sticky-schedule-to-start',
        availableAt: Date.now() + stickyExecution.sticky_schedule_to_start_timeout_ms,
      });
    }
    return id;
  }

  private taskSchedulingMetadata(task: NewTask, rejectOversizedFairnessKey = true): { priorityKey: number; fairnessKey: string; fairnessWeight: number } {
    const workflowPriority = this.db.prepare(`SELECT priority_key, fairness_key, fairness_weight FROM workflow_executions
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(task.namespaceId, task.workflowId, task.runId) as {
        priority_key: number;
        fairness_key: string;
        fairness_weight: number;
      } | undefined;
    const scheduledEvent = task.kind === 'activity' && task.scheduledEventId > 0
      ? this.db.prepare(`SELECT event_data FROM workflow_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
        .get(task.namespaceId, task.workflowId, task.runId, task.scheduledEventId) as { event_data: Buffer } | undefined
      : undefined;
    const taskPriority = scheduledEvent
      ? eventAttributes(scheduledEvent.event_data, 'activityTaskScheduledEventAttributes')?.priority as Record<string, unknown> | undefined
      : undefined;
    const activityOptions = task.kind === 'activity'
      ? this.db.prepare(`SELECT options_data FROM scheduled_activity_options
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
        .get(task.namespaceId, task.workflowId, task.runId, task.scheduledEventId) as { options_data: Buffer } | undefined
        ?? this.db.prepare(`SELECT options_data FROM activity_execution_options
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .get(task.namespaceId, task.workflowId, task.runId) as { options_data: Buffer } | undefined
      : undefined;
    const optionPriority = activityOptions
      ? temporal.api.activity.v1.ActivityOptions.decode(activityOptions.options_data).priority as Record<string, unknown> | undefined
      : undefined;
    const priorityKey = Number(optionPriority?.priorityKey ?? 0) || Number(taskPriority?.priorityKey ?? 0) || workflowPriority?.priority_key || 3;
    let fairnessKey = String(optionPriority?.fairnessKey || taskPriority?.fairnessKey || workflowPriority?.fairness_key || '');
    const fairnessWeight = Number(optionPriority?.fairnessWeight ?? 0) || Number(taskPriority?.fairnessWeight ?? 0) || workflowPriority?.fairness_weight || 1;
    if (Buffer.byteLength(fairnessKey, 'utf8') > 64) {
      if (rejectOversizedFairnessKey) throw new Error('Task fairness keys are limited to 64 bytes');
      fairnessKey = '';
    }
    return {
      priorityKey: Math.max(1, Math.min(5, Math.trunc(priorityKey))),
      fairnessKey,
      fairnessWeight: matchingTaskFairnessWeight(fairnessWeight),
    };
  }

  private workflowTaskVersion(task: NewTask): number | null {
    const row = this.db.prepare(`SELECT event_data FROM workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id <= ?
      ORDER BY event_id DESC LIMIT 1`)
      .get(task.namespaceId, task.workflowId, task.runId, task.scheduledEventId) as
        { event_data: Buffer } | undefined;
    return row ? historyEventVersionNumber(row.event_data) ?? null : null;
  }

  private clearStickyTaskQueueInsideTransaction(
    key: WorkflowKey,
    expectedStickyTaskQueue?: string,
    incrementTransition = true,
    namespaceProgress?: SQLiteNamespaceProgress,
  ): boolean {
    this.assertNamespaceCanProgress(key.namespaceId, undefined, namespaceProgress);
    const execution = this.db.prepare(`SELECT task_queue, sticky_task_queue FROM workflow_executions
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId) as { task_queue: string; sticky_task_queue: string } | undefined;
    if (!execution?.sticky_task_queue || (expectedStickyTaskQueue && execution.sticky_task_queue !== expectedStickyTaskQueue)) return false;
    this.db.prepare(`UPDATE tasks SET task_queue = ?, available_at = MIN(available_at, ?)
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
        AND state = 'queued' AND task_queue = ?`)
      .run(execution.task_queue, Date.now(), key.namespaceId, key.workflowId, key.runId, execution.sticky_task_queue);
    this.db.prepare(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'timeout'
        AND timeout_type = 'workflow-sticky-schedule-to-start' AND state IN ('queued', 'leased')`)
      .run(key.namespaceId, key.workflowId, key.runId);
    this.db.prepare(`UPDATE workflow_executions SET sticky_task_queue = '', sticky_schedule_to_start_timeout_ms = 0,
        state_transition_count = CASE WHEN ? AND state_transition_count IS NOT NULL
          THEN state_transition_count + 1 ELSE state_transition_count END
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(Number(incrementTransition), key.namespaceId, key.workflowId, key.runId);
    this.replication.queueWorkflowReplicationInsideTransaction(key);
    return true;
  }

  private updateVersioningTransitionInsideTransaction(
    key: WorkflowKey,
    update: WorkflowVersioningTransitionUpdate,
  ): void {
    if (typeof update.active !== 'boolean') throw new Error('Workflow versioning transition must specify active');
    const target = update.active ? update.target ?? null : null;
    if (target && (!target.deploymentName.trim() || !target.buildId.trim())) {
      throw new Error('Workflow versioning transition target requires a deployment name and build ID');
    }
    const result = this.db.prepare(`UPDATE workflow_executions
      SET versioning_transition_active = ?, versioning_transition_target_json = ?
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(Number(update.active), target ? JSON.stringify(target) : null,
        key.namespaceId, key.workflowId, key.runId);
    if (result.changes !== 1) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
  }

  private updateStickyTaskQueueInsideTransaction(key: WorkflowKey, update: WorkflowStickyQueueUpdate | null): void {
    const namespaceProgress = this.assertNamespaceCanProgress(key.namespaceId);
    if (!update?.taskQueue) {
      this.clearStickyTaskQueueInsideTransaction(key, undefined, false, namespaceProgress);
      return;
    }
    const timeoutMs = Math.max(0, Math.floor(update.scheduleToStartTimeoutMs));
    this.db.prepare(`UPDATE workflow_executions SET sticky_task_queue = ?, sticky_schedule_to_start_timeout_ms = ?
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(update.taskQueue, timeoutMs, key.namespaceId, key.workflowId, key.runId);
    this.db.prepare(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'timeout'
        AND timeout_type = 'workflow-sticky-schedule-to-start' AND state IN ('queued', 'leased')`)
      .run(key.namespaceId, key.workflowId, key.runId);
    this.db.prepare(`UPDATE tasks SET task_queue = ?, available_at = MIN(available_at, ?)
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
        AND state = 'queued'`)
      .run(update.taskQueue, Date.now(), key.namespaceId, key.workflowId, key.runId);
    const sessionActivityIds = [...new Set(update.sessionActivityScheduledEventIds ?? [])]
      .filter(id => Number.isSafeInteger(id) && id > 0);
    for (let offset = 0; offset < sessionActivityIds.length; offset += 800) {
      const ids = sessionActivityIds.slice(offset, offset + 800);
      const placeholders = ids.map(() => '?').join(', ');
      this.db.prepare(`UPDATE tasks SET task_queue = ?
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'activity'
          AND state = 'queued' AND scheduled_event_id IN (${placeholders})`)
        .run(update.taskQueue, key.namespaceId, key.workflowId, key.runId, ...ids);
      const queuedActivities = this.db.prepare(`SELECT * FROM tasks
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'activity'
          AND state = 'queued' AND scheduled_event_id IN (${placeholders})`)
        .all(key.namespaceId, key.workflowId, key.runId, ...ids) as TaskRow[];
      const updatePriority = this.db.prepare(`UPDATE tasks SET priority_key = ?, fairness_key = ?, fairness_weight = ? WHERE id = ?`);
      for (const task of queuedActivities) {
        const scheduling = this.taskSchedulingMetadata({
          namespaceId: task.namespace_id,
          workflowId: task.workflow_id,
          runId: task.run_id,
          kind: 'activity',
          taskQueue: task.task_queue,
          scheduledEventId: task.scheduled_event_id,
        });
        updatePriority.run(scheduling.priorityKey, scheduling.fairnessKey, scheduling.fairnessWeight, task.id);
      }
    }
    if (timeoutMs > 0) {
      const queued = this.db.prepare(`SELECT scheduled_event_id FROM tasks WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND task_kind = 'workflow' AND task_queue = ? AND state = 'queued'`).all(
        key.namespaceId, key.workflowId, key.runId, update.taskQueue,
      ) as Array<{ scheduled_event_id: number }>;
      for (const task of queued) this.insertTask({
        ...key,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: task.scheduled_event_id,
        timeoutType: 'workflow-sticky-schedule-to-start',
        availableAt: Date.now() + timeoutMs,
      });
    }
    this.replication.queueWorkflowReplicationInsideTransaction(key);
  }

  private insertWorkflowInsideTransaction(input: WorkflowStart): boolean {
    const namespace = this.assertNamespaceCanProgress(input.namespaceId, input.workflowId);
    if (input.requestId && this.getWorkflowByStartRequest(input.namespaceId, input.workflowId, input.requestId)) return false;
    const current = this.statements.getCurrentWorkflow.get(input.namespaceId, input.workflowId) as WorkflowRow | undefined;
    if (current?.status === 'running' || current?.status === 'paused') return false;
    const startedAttributes = input.events[0]
      ? eventAttributes(input.events[0], 'workflowExecutionStartedEventAttributes') : undefined;
    const inheritedSessionInfo = startedAttributes?.inheritedSessionInfo as { workerQueue?: unknown } | undefined;
    const stickyTaskQueue = String(input.stickyTaskQueue ?? inheritedSessionInfo?.workerQueue ?? '');
    let priority = workflowPriorityValues(startedAttributes?.priority as Record<string, unknown> | undefined);
    for (const event of input.events) {
      const updatedPriority = eventAttributes(event, 'workflowExecutionOptionsUpdatedEventAttributes')?.priority as
        Record<string, unknown> | undefined;
      if (updatedPriority !== undefined) priority = workflowPriorityValues(updatedPriority);
    }
    const currentVersion = namespace.is_global_namespace ? namespace.failover_version : 0;
    const versionedEvents = historyEventsForWorkflowStart(
      input.events, currentVersion, input.newEventVersionStartId, input.startFailoverVersion,
    );
    const historySizeBytes = versionedEvents.reduce((size, event) => size + event.byteLength, 0);
    const startFailoverVersion = input.startFailoverVersion === undefined
      ? historyEventVersionNumber(versionedEvents[0]!) ?? null : input.startFailoverVersion;
    if (startFailoverVersion !== null && (!Number.isSafeInteger(startFailoverVersion) || startFailoverVersion < 0)) {
      throw new RangeError('Workflow start failover version must be a non-negative safe integer');
    }

    this.db.prepare(`
      INSERT INTO workflow_executions(
        namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
        sticky_schedule_to_start_timeout_ms, request_id, status, next_event_id, start_time, execution_time,
        close_time, history_size_bytes, state_transition_count, priority_key, fairness_key, fairness_weight,
        versioning_revision_number, start_failover_version
      ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, 'running', ?, ?, ?, NULL, ?, 1, ?, ?, ?, ?, ?)
    `).run(
      input.namespaceId, input.workflowId, input.runId,
      workflowHistoryShardId(input.namespaceId, input.workflowId, this.historyShardCount),
      input.workflowType, input.taskQueue, stickyTaskQueue,
      input.requestId, input.taskScheduledEventId + 1, input.startedAt,
      input.startedAt + durationMilliseconds(startedAttributes?.firstWorkflowTaskBackoff), historySizeBytes,
      priority.priorityKey, priority.fairnessKey, priority.fairnessWeight, input.versioningRevisionNumber ?? 0,
      startFailoverVersion,
    );

    const insertEvent = this.db.prepare(`
      INSERT INTO workflow_events(namespace_id, workflow_id, run_id, event_id, event_data)
      VALUES (?, ?, ?, ?, ?)
    `);
    versionedEvents.forEach((event, index) => insertEvent.run(
      input.namespaceId, input.workflowId, input.runId, index + 1, Buffer.from(event),
    ));
    if (versionedEvents.length > 0) {
      this.statement(`INSERT INTO workflow_history_batches(
        namespace_id, workflow_id, run_id, first_event_id, last_event_id
      ) VALUES (?, ?, ?, ?, ?)`)
        .run(input.namespaceId, input.workflowId, input.runId, 1, versionedEvents.length);
    }
    const key = { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId };
    if (input.activityExecutionState) this.activityState.setActivityExecutionStateInsideTransaction(input.activityExecutionState);
    this.indexWorkflowTaskStartedEventsInsideTransaction(key, versionedEvents);
    const appended = { firstEventId: 1, events: versionedEvents };
    for (const event of versionedEvents) {
      this.visibility.indexWorkflowSearchAttributeEventInsideTransaction(key, event, false, appended);
    }
    versionedEvents.forEach(event => this.callbacks.registerCallbackDeliveriesFromEventInsideTransaction(
      input, event, input.workflowType,
    ));
    if (this.schema.workflowTimeSkippingEnabled(versionedEvents) === true) {
      this.db.prepare(`INSERT OR IGNORE INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
        VALUES (?, ?, ?)`).run(input.namespaceId, input.workflowId, input.runId);
    }
    if (input.scheduleWorkflowTask !== false) this.insertTask({
      namespaceId: input.namespaceId,
      workflowId: input.workflowId,
      runId: input.runId,
      kind: 'workflow',
      taskQueue: input.startTaskQueue ?? input.taskQueue,
      scheduledEventId: input.taskScheduledEventId,
      availableAt: input.startTaskAvailableAt ?? input.startedAt,
    });
    for (const task of input.additionalTasks ?? []) this.insertTask(task);
    if (namespace.is_global_namespace === 1) {
      this.replication.queueWorkflowReplicationInsideTransaction({
        namespaceId: input.namespaceId,
        workflowId: input.workflowId,
        runId: input.runId,
      });
    }
    this.visibility.queueWorkflowVisibilityProjectionInsideTransaction({
      namespaceId: input.namespaceId,
      workflowId: input.workflowId,
      runId: input.runId,
    });
    return true;
  }

  private appendHistoryInsideTransaction(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[] = [],
    status?: WorkflowRecord['status'],
    successorWorkflow?: WorkflowStart,
    versioningRevisionNumber?: number,
    versioningTransition?: WorkflowVersioningTransitionUpdate,
    options: SQLiteAppendHistoryOptions = {},
  ): WorkflowHistoryLimitExceededError | undefined {
    const {
      enforceHistoryLimits = true,
      namespaceProgress,
      existingWorkflow,
      bufferedEventsAlreadyIncluded = false,
    } = options;
    const namespace = this.assertNamespaceCanProgress(key.namespaceId, key.workflowId, namespaceProgress);
    const record = existingWorkflow ?? this.getWorkflow(key);
    if (!record) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
    if (record.namespaceId !== key.namespaceId || record.workflowId !== key.workflowId || record.runId !== key.runId) {
      throw new Error(`Workflow record does not match ${key.workflowId}/${key.runId}`);
    }
    const namespaceEventVersion = namespace.is_global_namespace ? namespace.failover_version : 0;
    let effectiveStatus = status;
    let effectiveNewTasks = newTasks;
    let effectiveVersioningRevisionNumber = versioningRevisionNumber;
    let effectiveVersioningTransition = versioningTransition;
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    let firstEventId = record.nextEventId;
    let eventsToAppend = events;
    const decodedEvents = new WeakMap<Uint8Array, ReturnType<typeof decodeHistoryEvent>>();
    const decodeEvent = (eventData: Uint8Array): ReturnType<typeof decodeHistoryEvent> => {
      const cached = decodedEvents.get(eventData);
      if (cached) return cached;
      const event = decodeHistoryEvent(eventData);
      decodedEvents.set(eventData, event);
      return event;
    };
    if (isWorkflowTaskBufferableHistoryBatch(events) &&
      (status === undefined || status === 'running' || status === 'paused') &&
      this.statement(`SELECT 1 FROM tasks AS task
        LEFT JOIN workflow_events AS started ON started.namespace_id = task.namespace_id
          AND started.workflow_id = task.workflow_id AND started.run_id = task.run_id
          AND started.event_id = task.started_event_id
        WHERE task.namespace_id = ? AND task.workflow_id = ? AND task.run_id = ?
          AND task.task_kind = 'workflow' AND task.state IN ('leased', 'queued')
          AND (started.event_id IS NOT NULL OR task.transient_history_json IS NOT NULL) LIMIT 1`)
        .get(key.namespaceId, key.workflowId, key.runId)) {
      assertBufferedHistoryPosition(events, record.nextEventId);
      const sequence = this.statement(`SELECT COALESCE(MAX(sequence_id), 0) AS sequence_id
        FROM workflow_buffered_events WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .get(key.namespaceId, key.workflowId, key.runId) as { sequence_id: number };
      const insertBuffered = this.statement(`INSERT INTO workflow_buffered_events(
        namespace_id, workflow_id, run_id, sequence_id, event_data
      ) VALUES (?, ?, ?, ?, ?)`);
      events.forEach((event, index) => insertBuffered.run(
        key.namespaceId, key.workflowId, key.runId, Number(sequence.sequence_id) + index + 1,
        Buffer.from(historyEventWithId(event, 0)),
      ));
      eventsToAppend = [];
    }
    if (!record.transientWorkflowTask && eventsToAppend.length > 0) {
      const scheduledWorkflowTaskEventIds = new Set(eventsToAppend.flatMap(eventData => {
        const event = decodeEvent(eventData);
        return event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED
          ? [Number(event.eventId)] : [];
      }));
      const schedulesNewWorkflowTask = effectiveNewTasks.some(task =>
        task.kind === 'workflow' && task.namespaceId === key.namespaceId &&
        task.workflowId === key.workflowId && task.runId === key.runId &&
        scheduledWorkflowTaskEventIds.has(task.scheduledEventId));
      if (!bufferedEventsAlreadyIncluded &&
        (schedulesNewWorkflowTask || isWorkflowTaskBufferableHistoryBatch(eventsToAppend))) {
        const bufferedRows = this.statement(`SELECT event_data FROM workflow_buffered_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY sequence_id`)
          .all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
        if (bufferedRows.length > 0) {
          const eventIdOffset = bufferedRows.length;
          eventsToAppend = historyEventsWithIds(
            [...bufferedRows.map(row => new Uint8Array(row.event_data)), ...eventsToAppend], record.nextEventId,
          );
          effectiveNewTasks = effectiveNewTasks.map(task =>
            task.kind === 'workflow' && task.namespaceId === key.namespaceId &&
              task.workflowId === key.workflowId && task.runId === key.runId &&
              scheduledWorkflowTaskEventIds.has(task.scheduledEventId)
              ? { ...task, scheduledEventId: task.scheduledEventId + eventIdOffset }
              : task);
          this.statement(`DELETE FROM workflow_buffered_events
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
            .run(key.namespaceId, key.workflowId, key.runId);
        }
      }
    }
    const transient = record.transientWorkflowTask;
    let materializedTransient = false;
    if (transient && eventsToAppend.length > 0) {
      const requestedFirstEventId = historyEventId(events[0]!);
      if (requestedFirstEventId === transient.scheduledEventId) {
        const startedEvent = events[1] ? decodeEvent(events[1]) : undefined;
        if (!startedEvent || Number(startedEvent.eventId) !== transient.startedEventId ||
          startedEvent.eventType !== temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
          throw new WorkflowHistoryConflictError(transient.startedEventId,
            Number(startedEvent?.eventId ?? requestedFirstEventId + 1));
        }
        firstEventId = transient.scheduledEventId;
        materializedTransient = true;
      } else if (requestedFirstEventId === record.nextEventId) {
        const storedStart = this.statement(`SELECT 1 FROM workflow_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId, transient.startedEventId);
        if (storedStart) {
          materializedTransient = true;
        } else {
          const pending = this.statement(`SELECT transient_history_json FROM tasks
            WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
              AND scheduled_event_id = ? AND transient_history_json IS NOT NULL AND state IN ('queued', 'leased')
            ORDER BY created_at DESC LIMIT 1`)
            .get(key.namespaceId, key.workflowId, key.runId, transient.scheduledEventId) as
              { transient_history_json: string | null } | undefined;
          if (pending?.transient_history_json) {
            const suffix = (JSON.parse(pending.transient_history_json) as string[])
              .map(event => new Uint8Array(Buffer.from(event, 'base64')));
            eventsToAppend = [...suffix, ...events];
            firstEventId = transient.scheduledEventId;
            this.statement(`UPDATE tasks SET transient_history_json = NULL
              WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
                AND scheduled_event_id = ? AND transient_history_json IS NOT NULL AND state IN ('queued', 'leased')`)
              .run(key.namespaceId, key.workflowId, key.runId, transient.scheduledEventId);
            materializedTransient = true;
          } else {
            throw new WorkflowHistoryConflictError(transient.scheduledEventId, requestedFirstEventId);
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
    const previousEvent = this.statement(`SELECT event_data FROM workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id DESC LIMIT 1`)
      .get(key.namespaceId, key.workflowId, key.runId) as { event_data: Buffer } | undefined;
    const previousVersion = previousEvent
      ? historyEventVersion(previousEvent.event_data, decodeEvent(previousEvent.event_data)) : undefined;
    const currentEventVersion = namespace.is_global_namespace ? namespaceEventVersion : previousVersion ?? 0;
    let lastEventTime = 0;
    if (previousEvent) {
      const previous = decodeEvent(previousEvent.event_data);
      lastEventTime = Number(previous.eventTime?.seconds ?? 0) * 1000 + Number(previous.eventTime?.nanos ?? 0) / 1_000_000;
    }
    const normalizeEventData = (eventDataList: Uint8Array[]): Uint8Array[] => {
      let normalizedLastEventTime = lastEventTime;
      return eventDataList.map(eventData => {
        const event = decodeEvent(eventData);
        const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 +
          Number(event.eventTime?.nanos ?? 0) / 1_000_000;
        if (eventTime < normalizedLastEventTime) {
          const normalized = temporal.api.history.v1.HistoryEvent.encode({
            ...event,
            eventTime: timestamp(normalizedLastEventTime) as unknown as NonNullable<typeof event.eventTime>,
          }).finish();
          return new Uint8Array(normalized);
        }
        normalizedLastEventTime = eventTime;
        return eventData;
      });
    };
    const normalizeEventVersions = (eventDataList: Uint8Array[]): Uint8Array[] =>
      normalizeEventData(eventDataList).map(eventData => {
        const header = historyEventHeader(eventData);
        const event = decodeEvent(eventData);
        const versionedEvent = historyEventWithVersion(eventData, currentEventVersion, event);
        // An unchanged version copies the same bytes into the persisted event.
        if (eventData.buffer instanceof ArrayBuffer && String(event.version ?? 0) === String(currentEventVersion)) {
          decodedEvents.set(versionedEvent, event);
        }
        rememberHistoryEventHeader(versionedEvent, header);
        return versionedEvent;
      });
    let normalizedEvents = normalizeEventVersions(eventsToAppend);
    assertHistoryEventVersionsNonDecreasing(normalizedEvents, previousVersion, decodeEvent);
    const hasTerminalEvent = workflowHistoryClosesExecution(normalizedEvents);
    const workflowIsOpen = record.status === 'running' || record.status === 'paused';
    const transactionRemainsOpen = effectiveStatus === undefined ||
      effectiveStatus === 'running' || effectiveStatus === 'paused';
    if (enforceHistoryLimits && workflowIsOpen && transactionRemainsOpen &&
      !hasTerminalEvent && normalizedEvents.length > 0) {
      const namespaceName = this.namespaces.getNamespaceById(key.namespaceId)?.name ?? key.namespaceId;
      const limits = this.workflowHistoryLimitsProvider(namespaceName);
      const projectedSizeBytes = (record.historySizeBytes ?? 0) +
        normalizedEvents.reduce((size, event) => size + event.byteLength, 0);
      const projectedCount = firstEventId + normalizedEvents.length - 1;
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
        const transientPrefixLength = materializedTransient && transient &&
          eventsToAppend.length >= 2 &&
          historyEventId(eventsToAppend[0]!) === transient.scheduledEventId
          ? 2 : 0;
        const transientPrefix = eventsToAppend.slice(0, transientPrefixLength);
        const terminationEventId = transientPrefixLength > 0
          ? firstEventId + transientPrefixLength
          : record.nextEventId;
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
        if (transientPrefixLength === 0) firstEventId = record.nextEventId;
        normalizedEvents = normalizeEventVersions(eventsToAppend);
        assertHistoryEventVersionsNonDecreasing(normalizedEvents, previousVersion, decodeEvent);
        effectiveStatus = 'terminated';
        // The termination replaces the append, so none of its tasks apply; the close adds the tasks every
        // termination carries: the parent's child-close notification and the children's parent close policies
        // (worker-command tasks are added below for every terminal append).
        effectiveNewTasks = workflowCloseRelationTasks(key, this.listHistory(key));
        effectiveVersioningRevisionNumber = undefined;
        effectiveVersioningTransition = undefined;
      }
    }
    const insert = this.statement(`
      INSERT INTO workflow_events(namespace_id, workflow_id, run_id, event_id, event_data)
      VALUES (?, ?, ?, ?, ?)
    `);
    normalizedEvents.forEach((event, index) => insert.run(
      key.namespaceId,
      key.workflowId,
      key.runId,
      firstEventId + index,
      Buffer.from(event),
    ));
    if (normalizedEvents.length > 0) {
      this.statement(`INSERT INTO workflow_history_batches(
        namespace_id, workflow_id, run_id, first_event_id, last_event_id
      ) VALUES (?, ?, ?, ?, ?)`)
        .run(key.namespaceId, key.workflowId, key.runId, firstEventId, firstEventId + normalizedEvents.length - 1);
    }
    // Share the transaction's decoded events across the history indexes.
    this.updateAdmissions.applyWorkflowUpdateAdmissionChangesInsideTransaction(key, normalizedEvents, decodeEvent);
    this.indexWorkflowTaskStartedEventsInsideTransaction(key, normalizedEvents, decodeEvent);
    const appended = { firstEventId, events: normalizedEvents };
    for (const event of normalizedEvents) {
      this.visibility.indexWorkflowSearchAttributeEventInsideTransaction(key, event, false, appended);
    }
    for (const eventData of normalizedEvents) {
      this.callbacks.registerCallbackDeliveriesFromEventInsideTransaction(key, eventData, record.workflowType, decodeEvent);
    }
    for (const eventData of normalizedEvents) {
      const event = decodeEvent(eventData);
      const attributes = activityOutcomeAttributes(event);
      if (!attributes) continue;
      const retrying = (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
        Number(attributes?.retryState ?? 0) === temporal.api.enums.v1.RetryState.RETRY_STATE_IN_PROGRESS;
      if (retrying) continue;
      const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
      if (scheduledEventId <= 0) continue;
      this.activityState.clearActivityExecutionStateInsideTransaction(key, scheduledEventId);
    }
    const carriesWorkflowCallbacks = effectiveStatus === 'continued-as-new' || normalizedEvents.some(eventData =>
      historyEventType(eventData) === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW ||
      historyEventRetrySuccessorRunId(eventData) !== undefined);
    for (const eventData of normalizedEvents) {
      const event = decodeEvent(eventData);
      const eventId = Number(event.eventId ?? 0);
      const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
      if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT) {
        this.callbacks.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(key, eventId, eventTime);
        if (carriesWorkflowCallbacks) this.callbacks.setWorkflowCallbacksToStandbyInsideTransaction(key);
        else this.callbacks.triggerCallbackDeliveriesInsideTransaction(key, 'workflow-closed', eventId, eventTime);
      } else if (record.workflowType === '__temporal_standalone_activity__' && (
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
      )) {
        this.callbacks.triggerCallbackDeliveriesInsideTransaction(key, 'activity-closed', eventId, eventTime);
      } else if (record.workflowType === '__temporal_standalone_nexus_operation__' && (
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
        event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT
      )) {
        this.callbacks.triggerCallbackDeliveriesInsideTransaction(key, 'nexus-operation-completed', eventId, eventTime);
      } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW) {
        this.callbacks.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(key, eventId, eventTime);
      } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
        const updateId = String(event.workflowExecutionUpdateCompletedEventAttributes?.meta?.updateId ?? '');
        if (updateId) this.callbacks.triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(key, updateId, eventId, eventTime);
      } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
        const updateId = String(event.workflowExecutionUpdateRejectedEventAttributes?.protocolInstanceId ?? '');
        if (updateId) this.callbacks.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(key, updateId);
      }
      if (event.eventType !== temporal.api.enums.v1.EventType.EVENT_TYPE_TIMER_CANCELED) continue;
      const startedEventId = Number(event.timerCanceledEventAttributes?.startedEventId ?? 0);
      if (startedEventId <= 0) continue;
      this.statement(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'timer'
          AND scheduled_event_id = ? AND state IN ('queued', 'leased')`)
        .run(key.namespaceId, key.workflowId, key.runId, startedEventId);
    }
    const timeSkippingEnabled = this.schema.workflowTimeSkippingEnabled(normalizedEvents, decodeEvent);
    const fastForwardCompleted = normalizedEvents.some(eventData => {
      const event = decodeEvent(eventData);
      return event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED &&
        event.workflowExecutionTimeSkippingTransitionedEventAttributes?.disabledAfterFastForward === true;
    });
    if (!fastForwardCompleted && timeSkippingEnabled === true &&
      (!effectiveStatus || effectiveStatus === 'running' || effectiveStatus === 'paused')) {
      this.statement(`INSERT OR IGNORE INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
        VALUES (?, ?, ?)`).run(key.namespaceId, key.workflowId, key.runId);
    } else if (timeSkippingEnabled === false || fastForwardCompleted ||
      (effectiveStatus && effectiveStatus !== 'running' && effectiveStatus !== 'paused')) {
      this.statement(`DELETE FROM workflow_time_skipping
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId);
    }
    for (const eventData of normalizedEvents) {
      const options = decodeEvent(eventData).workflowExecutionOptionsUpdatedEventAttributes;
      if (options?.priority === undefined) continue;
      const priority = workflowPriorityValues(options.priority as Record<string, unknown>);
      this.statement(`UPDATE workflow_executions SET priority_key = ?, fairness_key = ?, fairness_weight = ?
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(priority.priorityKey, priority.fairnessKey, priority.fairnessWeight,
          key.namespaceId, key.workflowId, key.runId);
    }
    const finalEvent = normalizedEvents.at(-1);
    const finalEventTime = finalEvent ? decodeEvent(finalEvent).eventTime : undefined;
    let versioningBehavior: number | undefined;
    for (const eventData of normalizedEvents) {
      const event = decodeEvent(eventData);
      if (event.eventType !== temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) continue;
      versioningBehavior = Number(event.workflowTaskCompletedEventAttributes?.versioningBehavior ??
        temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED);
    }
    const closedAt = finalEventTime
      ? Math.max(record.startTime,
        Number(finalEventTime.seconds ?? 0) * 1000 + Number(finalEventTime.nanos ?? 0) / 1_000_000)
      : Date.now();
    this.statement(`
      UPDATE workflow_executions
      SET next_event_id = ?, status = COALESCE(?, status), close_time = CASE WHEN ? IS NULL THEN close_time ELSE ? END,
        versioning_revision_number = COALESCE(?, versioning_revision_number),
        versioning_behavior = COALESCE(?, versioning_behavior),
        history_size_bytes = history_size_bytes + ?, state_transition_count = state_transition_count + 1
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
    `).run(
      firstEventId + eventsToAppend.length,
      effectiveStatus ?? null,
      effectiveStatus && effectiveStatus !== 'running' && effectiveStatus !== 'paused' ? effectiveStatus : null,
      closedAt,
      effectiveVersioningRevisionNumber ?? null,
      versioningBehavior ?? null,
      normalizedEvents.reduce((size, event) => size + event.byteLength, 0),
      key.namespaceId,
      key.workflowId,
      key.runId,
    );
    if (effectiveStatus && effectiveStatus !== 'running' && effectiveStatus !== 'paused') {
      this.statement(`UPDATE workflow_executions SET workflow_task_heartbeat_started_at = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId);
    }
    if (materializedTransient) {
      this.statement(`UPDATE workflow_executions SET transient_workflow_task_json = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.statement(`UPDATE tasks SET transient_history_json = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
          AND scheduled_event_id = ? AND state IN ('queued', 'leased')`)
        .run(key.namespaceId, key.workflowId, key.runId, transient!.scheduledEventId);
    }
    if (effectiveVersioningTransition) this.updateVersioningTransitionInsideTransaction(key, effectiveVersioningTransition);
    if (effectiveStatus && effectiveStatus !== 'running' && effectiveStatus !== 'paused') {
      this.archival.archiveWorkflowInsideTransaction(key);
    }
    const terminal = effectiveStatus !== undefined &&
      effectiveStatus !== 'running' && effectiveStatus !== 'paused';
    if (terminal || hasTerminalEvent) this.statement(`DELETE FROM workflow_buffered_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId);
    const tasksToInsert = terminal
      ? [...effectiveNewTasks, ...this.workerCommandTasksForWorkflowCloseInsideTransaction(key, effectiveNewTasks)]
      : effectiveNewTasks;
    for (const task of tasksToInsert) {
      if (task.kind === 'workflow' && Number(task.attempt ?? 0) === 0) {
        this.statement(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL,
            transient_history_json = NULL
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'workflow'
            AND attempt > 0 AND scheduled_event_id < ? AND started_event_id IS NULL
            AND state IN ('queued', 'leased')`)
          .run(key.namespaceId, key.workflowId, key.runId, task.scheduledEventId);
      }
      // Events in this batch are already available in the transaction's decode cache.
      const scheduledEvent = task.kind === 'workflow' && task.namespaceId === key.namespaceId &&
        task.workflowId === key.workflowId && task.runId === key.runId
        ? normalizedEvents[task.scheduledEventId - firstEventId] : undefined;
      const scheduledVersion = scheduledEvent === undefined ? undefined
        : historyEventVersionNumber(scheduledEvent, decodeEvent(scheduledEvent)) ?? null;
      this.insertTask(task, scheduledVersion);
    }
    if (transient && effectiveStatus && effectiveStatus !== 'running' && effectiveStatus !== 'paused') {
      this.statement(`UPDATE workflow_executions SET transient_workflow_task_json = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId);
    }
    if (terminal) {
      this.statement(`
        UPDATE tasks
        SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state IN ('queued', 'leased')
          AND task_kind NOT IN ('child-close', 'parent-close', 'worker-command')
      `).run(key.namespaceId, key.workflowId, key.runId);
      this.activityState.clearActivityExecutionStateInsideTransaction(key);
    }
    if (namespace.is_global_namespace === 1) this.replication.queueWorkflowReplicationInsideTransaction(key);
    this.visibility.queueWorkflowVisibilityProjectionInsideTransaction(key);
    if (normalizedEvents.length > 0) queueMicrotask(() => {
      this.workflowHistoryChanges.notify(key);
      this.workflowStateChanges.notify(key);
      if (hasWorkflowUpdateHistoryEvent(normalizedEvents)) this.workflowUpdateChanges.notify(key);
    });
    return historyLimitExceeded;
  }

  private indexWorkflowTaskStartedEventsInsideTransaction(
    key: WorkflowKey,
    events: Uint8Array[],
    decodeEvent: (eventData: Uint8Array) => ReturnType<typeof decodeHistoryEvent> = decodeHistoryEvent,
  ): void {
    const startedEventType = temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED;
    const insert = this.statement(`INSERT OR IGNORE INTO workflow_task_started_events(
      namespace_id, workflow_id, run_id, event_id
    ) VALUES (?, ?, ?, ?)`);
    for (const eventData of events) {
      const event = decodeEvent(eventData);
      if (event.eventType === startedEventType) {
        insert.run(key.namespaceId, key.workflowId, key.runId, Number(event.eventId));
      }
    }
  }


  /** Builds the live view of this store that its components use; every member reads or calls the store at call time. */
  private createComponentHost(): SQLiteEventStoreHost {
    // eslint-disable-next-line @typescript-eslint/no-this-alias -- the host reads the store's private state lazily
    const store = this;
    return {
      get eventStore() { return store; },
      get db() { return store.db; },
      get localClusterName() { return store.localClusterName; },
      get initialFailoverVersion() { return store.initialFailoverVersion; },
      get failoverVersionIncrement() { return store.failoverVersionIncrement; },
      get historyShardCount() { return store.historyShardCount; },
      get workflowVisibilityOutboxEnabled() { return store.workflowVisibilityOutboxEnabled; },
      get workflowVisibilityOutboxTarget() { return store.workflowVisibilityOutboxTarget; },
      get historyShardOwnerId() { return store.historyShardOwnerId; },
      get archivedWorkflowBackfillComplete() { return store.schema.archivedWorkflowBackfillComplete; },
      get historyShardLeaseMs() { return store.historyShardLeaseMs; },
      get debugHistoryShardLeases() { return store.debugHistoryShardLeases; },
      get searchAttributeValueSizeLimitProvider() { return store.searchAttributeValueSizeLimitProvider; },
      get autoResetPointsLimitProvider() { return store.autoResetPointsLimitProvider; },
      get clusterSearchAttributesEnabled() { return store.clusterSearchAttributesEnabled; },
      get historyShardLeaseTimer() { return store.historyShardLeaseTimer; },
      set historyShardLeaseTimer(value) { store.historyShardLeaseTimer = value; },
      get statements() { return store.statements; },
      initializeWorkflowVisibilityProjectionOutbox: (...args) => store.visibility.initializeWorkflowVisibilityProjectionOutbox(...args),
      queueWorkerVersioningProjectionInsideTransaction: (...args) => store.workerVersioning.queueWorkerVersioningProjectionInsideTransaction(...args),
      initializeWorkerVersioningProjectionOutbox: (...args) => store.workerVersioning.initializeWorkerVersioningProjectionOutbox(...args),
      rebuildWorkflowSearchAttributeValuesInsideTransaction: (...args) => store.visibility.rebuildWorkflowSearchAttributeValuesInsideTransaction(...args),
      statement: (...args) => store.statement(...args),
      runArchivedWorkflowBackfill: (...args) => store.schema.runArchivedWorkflowBackfill(...args),
      isHistoryShardOwner: (...args) => store.shardLeases.isHistoryShardOwner(...args),
      refreshHistoryShardLeases: (...args) => store.shardLeases.refreshHistoryShardLeases(...args),
      assertHistoryShardOwnership: (...args) => store.shardLeases.assertHistoryShardOwnership(...args),
      assertWorkflowShardOwnership: (...args) => store.shardLeases.assertWorkflowShardOwnership(...args),
      getNamespaceById: (...args) => store.namespaces.getNamespaceById(...args),
      listCustomSearchAttributes: (...args) => store.namespaces.listCustomSearchAttributes(...args),
      clusterSearchAttributesInsideTransaction: (...args) => store.namespaces.clusterSearchAttributesInsideTransaction(...args),
      writeClusterSearchAttributesInsideTransaction: (...args) => store.namespaces.writeClusterSearchAttributesInsideTransaction(...args),
      queueWorkflowVisibilityProjectionInsideTransaction: (...args) => store.visibility.queueWorkflowVisibilityProjectionInsideTransaction(...args),
      queueWorkflowVisibilityProjectionBatchInsideTransaction: (...args) =>
        store.visibility.queueWorkflowVisibilityProjectionBatchInsideTransaction(...args),
      recordTaskQueueMetricEvent: (...args) => store.taskQueues.recordTaskQueueMetricEvent(...args),
      getTaskQueueConfig: (...args) => store.taskQueues.getTaskQueueConfig(...args),
      listChasmNodes: (...args) => store.chasm.listChasmNodes(...args),
      listChasmTasks: (...args) => store.chasm.listChasmTasks(...args),
      validateChasmExecutionRecord: (...args) => store.chasm.validateChasmExecutionRecord(...args),
      validateChasmNode: (...args) => store.chasm.validateChasmNode(...args),
      validateChasmTask: (...args) => store.chasm.validateChasmTask(...args),
      upsertChasmNodeInsideTransaction: (...args) => store.chasm.upsertChasmNodeInsideTransaction(...args),
      replaceChasmVisibilityInsideTransaction: (...args) => store.chasm.replaceChasmVisibilityInsideTransaction(...args),
      insertChasmTaskInsideTransaction: (...args) => store.chasm.insertChasmTaskInsideTransaction(...args),
      recordWorkflowRuleApplicationInsideTransaction: (...args) => store.workflowRules.recordWorkflowRuleApplicationInsideTransaction(...args),
      getWorkflow: (...args) => store.getWorkflow(...args),
      invalidateTasksInsideTransaction: (...args) => store.invalidateTasksInsideTransaction(...args),
      updateWorkflowReportedProblemsInsideTransaction: (...args) => store.updateWorkflowReportedProblemsInsideTransaction(...args),
      rollbackTransientWorkflowTaskInsideTransaction: (...args) => store.rollbackTransientWorkflowTaskInsideTransaction(...args),
      setActivityPauseInsideTransaction: (...args) => store.activityState.setActivityPauseInsideTransaction(...args),
      getActivityExecutionState: (...args) => store.activityState.getActivityExecutionState(...args),
      clearActivityExecutionStateInsideTransaction: (...args) => store.activityState.clearActivityExecutionStateInsideTransaction(...args),
      setActivityExecutionStateInsideTransaction: (...args) => store.activityState.setActivityExecutionStateInsideTransaction(...args),
      withAsyncSqliteTransaction: (...args) => store.taskLifecycle.withAsyncSqliteTransaction(...args),
      queueNamespaceReplicationInsideTransaction: (...args) => store.replication.queueNamespaceReplicationInsideTransaction(...args),
      queueWorkflowReplicationInsideTransaction: (...args) => store.replication.queueWorkflowReplicationInsideTransaction(...args),
      queueWorkflowExpirationReplicationInsideTransaction: (...args) => store.replication.queueWorkflowExpirationReplicationInsideTransaction(...args),
      assertNamespaceCanProgress: (...args) => store.assertNamespaceCanProgress(...args),
      nextHistoryTaskId: (...args) => store.nextHistoryTaskId(...args),
      insertTask: (...args) => store.insertTask(...args),
      taskSchedulingMetadata: (...args) => store.taskSchedulingMetadata(...args),
      taskQueueRateBucket: (...args) => store.taskQueues.taskQueueRateBucket(...args),
      consumeTaskQueueRateBucket: (...args) => store.taskQueues.consumeTaskQueueRateBucket(...args),
      clearStickyTaskQueueInsideTransaction: (...args) => store.clearStickyTaskQueueInsideTransaction(...args),
      updateStickyTaskQueueInsideTransaction: (...args) => store.updateStickyTaskQueueInsideTransaction(...args),
      insertWorkflowInsideTransaction: (...args) => store.insertWorkflowInsideTransaction(...args),
      replaceWorkflowUpdateAdmissionsInsideTransaction: (...args) => store.updateAdmissions.replaceWorkflowUpdateAdmissionsInsideTransaction(...args),
      appendHistoryInsideTransaction: (...args) => store.appendHistoryInsideTransaction(...args),
      indexWorkflowTaskStartedEventsInsideTransaction: (...args) => store.indexWorkflowTaskStartedEventsInsideTransaction(...args),
      registerCallbackDeliveriesFromEventInsideTransaction: (...args) => store.callbacks.registerCallbackDeliveriesFromEventInsideTransaction(...args),
      triggerCallbackDeliveriesInsideTransaction: (...args) => store.callbacks.triggerCallbackDeliveriesInsideTransaction(...args),
      triggerWorkflowUpdateCallbackDeliveriesInsideTransaction: (...args) => store.callbacks.triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(...args),
      discardWorkflowUpdateCallbackDeliveriesInsideTransaction: (...args) => store.callbacks.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(...args),
      resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction: (...args) => store.callbacks.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(...args),
      setWorkflowCallbacksToStandbyInsideTransaction: (...args) => store.callbacks.setWorkflowCallbacksToStandbyInsideTransaction(...args),
      carryWorkflowCallbacksInsideTransaction: (...args) => store.callbacks.carryWorkflowCallbacksInsideTransaction(...args),
      archiveWorkflowInsideTransaction: (...args) => store.archival.archiveWorkflowInsideTransaction(...args),
      workflowFilterSql: (...args) => store.visibility.workflowFilterSql(...args),
      workflowOrderSql: (...args) => store.visibility.workflowOrderSql(...args),
      compileVisibilityColumnPredicate: (...args) => store.visibility.compileVisibilityColumnPredicate(...args),
      listHistoryPageReverse: (...args) => store.listHistoryPageReverse(...args),
    };
  }
}

export function asyncifySQLiteEventStore(store: SQLiteEventStore): NativeAsyncEventStore {
  const transactions: NativeAsyncTransactionMethods = {
    getTaskQueueStatsByPriority: (...args) => store.getTaskQueueStatsByPriorityAsync(...args),
    leaseTaskAndAppendHistory: (...args) => store.leaseTaskAndAppendHistoryAsync(...args),
    startLeasedTaskAndAppendHistory: (...args) => store.startLeasedTaskAndAppendHistoryAsync(...args),
    startQueuedTaskAndAppendHistory: (...args) => store.startQueuedTaskAndAppendHistoryAsync(...args),
  };
  return asyncifyNativeEventStore(store, transactions);
}
