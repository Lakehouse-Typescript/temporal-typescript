/**
 * The view of SQLiteEventStore that its components use. The store builds one object of this type
 * (createComponentHost) whose getters and functions read the store's state and call its methods, or
 * another component's, at call time. Each component declares the subset it needs with a Pick of
 * this interface.
 *
 * Invariants: members are live, never snapshots; setters write through to the store. host.db is
 * read on every use, so code that replaces or patches the connection's methods affects components
 * too. eventStore is the SQLiteEventStore itself, passed where the original code passed the store
 * as a transaction context.
 */
import type { Database as DatabaseType, Statement } from 'better-sqlite3';
import type {
  AutoResetPointsLimitProvider,
  SearchAttributeValueSizeLimitProvider,
} from '../history/workflow-versioning-search-attributes.js';
import type {
  CallbackDeliveryRecord,
  NamespaceRecord,
  ChasmVisibilitySnapshot,
  NewTask,
  WorkflowFilter,
  WorkflowKey,
  WorkflowRecord,
  WorkflowStart,
  WorkflowVersioningTransitionUpdate,
  ActivityPauseRecord,
  ActivityExecutionStateRecord,
  VisibilityQueryOperator,
  VisibilityQueryValue,
  WorkflowHistoryLimitExceededError,
  ChasmExecutionKey,
  ChasmNodeRecord,
  ChasmTaskRecord,
  ChasmExecutionRecord,
} from '../domain.js';
import type { TaskInvalidations, WorkflowStickyQueueUpdate, TaskQueueConfigRecord } from './store.js';
import type { WorkflowSortExpression } from './workflow-visibility.js';
import type { SQLiteEventStore } from './sqlite-store.js';

export type SQLiteNamespaceProgress = {
  id: string;
  state: number;
  active_cluster_name: string;
  failover_version: number;
  is_global_namespace: number;
};

export type SQLiteAppendHistoryOptions = {
  enforceHistoryLimits?: boolean;
  namespaceProgress?: SQLiteNamespaceProgress;
  /** Workflow record already read by the active transaction. */
  existingWorkflow?: WorkflowRecord;
  /** A workflow task completion already placed its validated buffered events in this batch. */
  bufferedEventsAlreadyIncluded?: boolean;
};

export interface SQLiteEventStoreHost {
  // Configuration and live state of SQLiteEventStore.
  readonly eventStore: SQLiteEventStore;
  readonly db: DatabaseType;
  readonly localClusterName: string;
  readonly initialFailoverVersion: number;
  readonly failoverVersionIncrement: number;
  readonly historyShardCount: number;
  readonly workflowVisibilityOutboxEnabled: boolean;
  readonly workflowVisibilityOutboxTarget: string;
  readonly historyShardOwnerId: string;
  readonly historyShardLeaseMs: number;
  readonly debugHistoryShardLeases: boolean;
  readonly searchAttributeValueSizeLimitProvider: SearchAttributeValueSizeLimitProvider;
  readonly autoResetPointsLimitProvider: AutoResetPointsLimitProvider;
  readonly clusterSearchAttributesEnabled: boolean;
  historyShardLeaseTimer: ReturnType<typeof setInterval> | undefined;
  readonly statements: {
    getNamespaceByName: Statement;
    getNamespaceById: Statement;
    getWorkflow: Statement;
    getCurrentWorkflow: Statement;
    eventsForWorkflow: Statement;
  };

  // Implemented by SQLiteEventStore.
  statement(sql: string): Statement;
  getWorkflow(key: WorkflowKey): WorkflowRecord | undefined;
  listHistoryPageReverse(key: WorkflowKey, beforeEventId: number, pageSize: number, archived?: boolean): Uint8Array[];
  invalidateTasksInsideTransaction(key: WorkflowKey, invalidateTasks?: TaskInvalidations): void;
  updateWorkflowReportedProblemsInsideTransaction(key: WorkflowKey, problems: string[]): void;
  rollbackTransientWorkflowTaskInsideTransaction(
    key: WorkflowKey,
    scheduledEventId: number,
    startedEventId?: number,
    attempt?: number,
  ): void;
  assertNamespaceCanProgress(
    namespaceId: string,
    workflowId?: string,
    namespaceProgress?: SQLiteNamespaceProgress,
  ): SQLiteNamespaceProgress;
  nextHistoryTaskId(): number;
  insertTask(task: NewTask): string;
  taskSchedulingMetadata(
    task: NewTask,
    rejectOversizedFairnessKey?: boolean,
  ): { priorityKey: number; fairnessKey: string; fairnessWeight: number };
  clearStickyTaskQueueInsideTransaction(
    key: WorkflowKey,
    expectedStickyTaskQueue?: string,
    incrementTransition?: boolean,
    namespaceProgress?: SQLiteNamespaceProgress,
  ): boolean;
  updateStickyTaskQueueInsideTransaction(key: WorkflowKey, update: WorkflowStickyQueueUpdate | null): void;
  insertWorkflowInsideTransaction(input: WorkflowStart): boolean;
  appendHistoryInsideTransaction(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks?: NewTask[],
    status?: WorkflowRecord['status'],
    successorWorkflow?: WorkflowStart,
    versioningRevisionNumber?: number,
    versioningTransition?: WorkflowVersioningTransitionUpdate,
    options?: SQLiteAppendHistoryOptions,
  ): WorkflowHistoryLimitExceededError | undefined;
  indexWorkflowTaskStartedEventsInsideTransaction(key: WorkflowKey, events: Uint8Array[]): void;

  // Implemented by SQLiteStoreSchema.
  readonly archivedWorkflowBackfillComplete: boolean;
  runArchivedWorkflowBackfill(): void;

  // Implemented by SQLiteHistoryShardLeases.
  isHistoryShardOwner(): boolean;
  refreshHistoryShardLeases(): void;
  assertHistoryShardOwnership(shardId: number): void;
  assertWorkflowShardOwnership(namespaceId: string, workflowId: string): void;

  // Implemented by SQLiteNamespaceStore.
  getNamespaceById(id: string): NamespaceRecord | undefined;
  listCustomSearchAttributes(namespaceId: string): Record<string, number>;
  clusterSearchAttributesInsideTransaction(): { attributes: Record<string, number>; conflictVersion: number };
  writeClusterSearchAttributesInsideTransaction(attributes: Record<string, number>, conflictVersion: number): void;

  // Implemented by SQLiteWorkerVersioningStore.
  queueWorkerVersioningProjectionInsideTransaction(namespaceId: string, taskQueue: string): void;
  initializeWorkerVersioningProjectionOutbox(): void;

  // Implemented by SQLiteWorkflowRuleStore.
  recordWorkflowRuleApplicationInsideTransaction(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
    queueReplication?: boolean,
  ): void;

  // Implemented by SQLiteChasmStore.
  listChasmNodes(key: ChasmExecutionKey): ChasmNodeRecord[];
  listChasmTasks(key: ChasmExecutionKey): ChasmTaskRecord[];
  validateChasmExecutionRecord(record: ChasmExecutionRecord, transitionCount: number): void;
  validateChasmNode(record: ChasmExecutionRecord, node: ChasmNodeRecord, transitionCount: number): void;
  validateChasmTask(record: ChasmExecutionRecord, task: ChasmTaskRecord, transitionCount: number): void;
  upsertChasmNodeInsideTransaction(node: ChasmNodeRecord): void;
  replaceChasmVisibilityInsideTransaction(record: ChasmExecutionRecord, visibility: ChasmVisibilitySnapshot): void;
  insertChasmTaskInsideTransaction(task: ChasmTaskRecord): void;

  // Implemented by SQLiteActivityStateStore.
  setActivityPauseInsideTransaction(pause: ActivityPauseRecord, queueReplication?: boolean): void;
  getActivityExecutionState(key: WorkflowKey, scheduledEventId: number): ActivityExecutionStateRecord | undefined;
  clearActivityExecutionStateInsideTransaction(key: WorkflowKey, scheduledEventId?: number): number;
  setActivityExecutionStateInsideTransaction(state: ActivityExecutionStateRecord): void;

  // Implemented by SQLiteCallbackDeliveryStore.
  registerCallbackDeliveriesFromEventInsideTransaction(
    key: WorkflowKey,
    eventData: Uint8Array,
    workflowType: string,
  ): void;
  triggerCallbackDeliveriesInsideTransaction(
    key: WorkflowKey,
    trigger: CallbackDeliveryRecord['trigger'],
    eventId: number,
    eventTime: number,
  ): void;
  triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(
    key: WorkflowKey,
    updateId: string,
    eventId: number,
    eventTime: number,
  ): void;
  discardWorkflowUpdateCallbackDeliveriesInsideTransaction(key: WorkflowKey, updateId: string): void;
  resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(
    key: WorkflowKey,
    eventId: number,
    eventTime: number,
  ): void;
  setWorkflowCallbacksToStandbyInsideTransaction(key: WorkflowKey): void;
  carryWorkflowCallbacksInsideTransaction(from: WorkflowKey, to: WorkflowKey): void;

  // Implemented by SQLiteTaskQueueStore.
  recordTaskQueueMetricEvent(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    eventType: 'add' | 'dispatch',
    eventTime: number,
    priorityKey?: number,
    taskId?: string,
  ): void;
  getTaskQueueConfig(namespaceId: string, taskQueue: string, taskQueueType: number): TaskQueueConfigRecord | undefined;
  taskQueueRateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
  ): { tokens: number; updatedAt: number };
  consumeTaskQueueRateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    state: { tokens: number; updatedAt: number },
    now: number,
  ): void;

  // Implemented by SQLiteWorkflowVisibilityStore.
  initializeWorkflowVisibilityProjectionOutbox(): void;
  rebuildWorkflowSearchAttributeValuesInsideTransaction(key: WorkflowKey, archived: boolean): void;
  queueWorkflowVisibilityProjectionInsideTransaction(key: WorkflowKey): void;
  queueWorkflowVisibilityProjectionBatchInsideTransaction(
    namespaceId: string,
    limit: number,
    availableAt?: number,
  ): void;
  workflowFilterSql(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    archived?: boolean,
  ): { where: string; values: unknown[] };
  workflowOrderSql(
    filter: WorkflowFilter,
    indexTable: 'workflow_search_attribute_values' | 'archived_workflow_search_attribute_values',
    outerAlias: string,
    includeNamespaceTieBreaker?: boolean,
  ): { sql: string; values: unknown[]; expressions: WorkflowSortExpression[] };
  compileVisibilityColumnPredicate(
    column: string,
    operator: VisibilityQueryOperator,
    values: VisibilityQueryValue[],
  ): { sql: string; values: unknown[] };

  // Implemented by SQLiteArchivedWorkflowStore.
  archiveWorkflowInsideTransaction(key: WorkflowKey): void;

  // Implemented by SQLiteReplicationStore.
  queueNamespaceReplicationInsideTransaction(namespaceId: string, allowFailoverUpdate?: boolean): void;
  queueWorkflowReplicationInsideTransaction(key: WorkflowKey): void;
  queueWorkflowExpirationReplicationInsideTransaction(key: WorkflowKey): void;

  // Implemented by SQLiteWorkflowUpdateAdmissionStore.
  replaceWorkflowUpdateAdmissionsInsideTransaction(key: WorkflowKey, events: Uint8Array[]): void;

  // Implemented by SQLiteTaskLifecycleStore.
  withAsyncSqliteTransaction<T>(operation: () => Promise<T>): Promise<T>;
}
