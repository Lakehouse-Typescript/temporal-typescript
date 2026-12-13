/**
 * The view of PostgresHistoryExecutionStore that its components use. The store builds one object of
 * this type (createComponentHost) whose getters and functions read the store's state and call its
 * methods, or another component's, at call time. Each component declares the subset it needs with a
 * Pick of this interface.
 *
 * Invariants: members are live, never snapshots; setters write through to the store. Methods named
 * *InsideTransaction never open, commit or roll back a transaction: they run on the caller's client
 * inside a transaction the caller already opened and fenced.
 */
import type { Pool, PoolClient } from 'pg';
import type {
  ActivityPauseRecord,
  ActivityExecutionStateRecord,
  ChasmExecutionRecord,
  ChasmNodeRecord,
  ChasmTaskRecord,
  ChasmVisibilitySnapshot,
  WorkflowHistoryLimitExceededError,
  NewTask,
  WorkflowKey,
  WorkflowStart,
  WorkflowStatus,
  WorkflowVersioningTransitionUpdate,
} from '../domain.js';
import type {
  AutoResetPointsLimitProvider,
  SearchAttributeValueSizeLimitProvider,
} from '../history/workflow-versioning-search-attributes.js';
import type { PostgresHistoryShardCoordinator } from './postgres-history-shards.js';
import type { CassandraHistoryStore } from './cassandra-history.js';
import type { TaskInvalidations, WorkflowStickyQueueUpdate, AsyncTaskStartTransactionContext } from './store.js';
import type { TaskQueueRateBucketState, TaskRow } from './postgres-history-rows.js';

export interface PostgresHistoryStoreHost {
  // Configuration and live state of PostgresHistoryExecutionStore.
  readonly historyShardCount: number;
  readonly localClusterName: string;
  readonly initialFailoverVersion: number;
  readonly failoverVersionIncrement: number;
  readonly matchingTaskOutboxEnabled: boolean;
  readonly matchingTaskOutboxTriggersSupported: boolean;
  readonly workflowVisibilityOutboxEnabled: boolean;
  readonly workflowVisibilityOutboxTarget: string;
  readonly clusterSearchAttributesEnabled: boolean;
  matchingTaskOutboxTriggersEnabled: boolean;
  readonly schemaFingerprintSalt: string;
  readonly searchAttributeValueSizeLimitProvider: SearchAttributeValueSizeLimitProvider;
  readonly autoResetPointsLimitProvider: AutoResetPointsLimitProvider;
  readonly cassandraHistoryStore: CassandraHistoryStore | undefined;
  readonly coordinator: PostgresHistoryShardCoordinator;
  readonly pool: Pool;

  // Implemented by PostgresHistoryExecutionStore.
  isHistoryShardOwner(): Promise<boolean>;
  isHistoryClusterLeader(): Promise<boolean>;
  hasOwnedHistoryShards(): Promise<boolean>;
  appendHistoryInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    status?: WorkflowStatus,
    versioningRevisionNumber?: number,
    versioningTransition?: WorkflowVersioningTransitionUpdate,
    enforceHistoryLimits?: boolean,
    bufferedEventsAlreadyIncluded?: boolean,
  ): Promise<WorkflowHistoryLimitExceededError | undefined>;
  workflowStartTasks(input: WorkflowStart): NewTask[];
  insertWorkflowInsideTransaction(client: PoolClient, input: WorkflowStart): Promise<boolean>;
  invalidateTasksInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    invalidations?: TaskInvalidations,
  ): Promise<void>;
  rollbackTransientWorkflowTaskInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    scheduledEventId: number,
    startedEventId?: number,
    attempt?: number,
  ): Promise<void>;
  updateStickyTaskQueueInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    update: WorkflowStickyQueueUpdate | null,
    incrementTransition?: boolean,
  ): Promise<void>;
  indexWorkflowTaskStartedEvents(
    client: PoolClient,
    key: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>,
    events: Uint8Array[],
  ): Promise<void>;
  insertTasks(
    client: PoolClient,
    tasks: NewTask[],
    priority: { priorityKey: number; fairnessKey: string; fairnessWeight: number },
  ): Promise<string[]>;
  assertNamespaceCanProgress(client: PoolClient, namespaceId: string, lockForUpdate?: boolean): Promise<void>;
  withOwnedWorkflowTransaction<T>(key: WorkflowKey, operation: (client: PoolClient) => Promise<T>): Promise<T>;
  withOwnedWorkflowKeysTransaction<T>(
    keys: readonly WorkflowKey[],
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T>;
  assertStarted(): void;
  notifyWorkflowStateChange(key: WorkflowKey): Promise<void>;

  // Implemented by PostgresNamespaceStore.
  clusterSearchAttributesInsideTransaction(
    client: Pool | PoolClient,
    lock?: boolean | 'share',
  ): Promise<{ attributes: Record<string, number>; conflictVersion: number }>;
  writeClusterSearchAttributesInsideTransaction(
    client: PoolClient,
    attributes: Record<string, number>,
    conflictVersion: number,
  ): Promise<void>;

  // Implemented by PostgresWorkerVersioningStore.
  queueWorkerVersioningProjectionInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    availableAt: number,
  ): Promise<void>;

  // Implemented by PostgresWorkflowRuleStore.
  recordWorkflowRuleApplicationInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
    queueReplication?: boolean,
  ): Promise<void>;

  // Implemented by PostgresChasmStore.
  validateChasmExecutionRecord(record: ChasmExecutionRecord, transitionCount: number): void;
  validateChasmNode(record: ChasmExecutionRecord, node: ChasmNodeRecord, transitionCount: number): void;
  validateChasmTask(record: ChasmExecutionRecord, task: ChasmTaskRecord, transitionCount: number): void;
  upsertChasmNodeInsideTransaction(client: PoolClient, node: ChasmNodeRecord): Promise<void>;
  replaceChasmVisibilityInsideTransaction(
    client: PoolClient,
    record: ChasmExecutionRecord,
    visibility: ChasmVisibilitySnapshot,
  ): Promise<void>;
  insertChasmTaskInsideTransaction(client: PoolClient, task: ChasmTaskRecord): Promise<void>;

  // Implemented by PostgresCassandraHistoryOutbox.
  queueCassandraHistoryOutbox(
    client: PoolClient,
    key: WorkflowKey | WorkflowStart,
    firstEventId: number,
    eventCount: number,
  ): Promise<void>;
  queueCassandraHistoryDeletionOutbox(client: PoolClient, key: WorkflowKey): Promise<void>;

  // Implemented by PostgresActivityStateStore.
  setActivityPauseInsideTransaction(
    client: PoolClient,
    pause: ActivityPauseRecord,
    queueReplication?: boolean,
  ): Promise<void>;
  clearActivityExecutionStateInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    scheduledEventId?: number,
  ): Promise<number>;
  setActivityExecutionStateInsideTransaction(client: PoolClient, state: ActivityExecutionStateRecord): Promise<void>;
  getActivityExecutionStateInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<ActivityExecutionStateRecord | undefined>;

  // Implemented by PostgresCallbackDeliveryStore.
  registerCallbackDeliveriesFromEventInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    eventData: Uint8Array,
    workflowType: string,
  ): Promise<void>;
  triggerCallbackDeliveriesFromEventInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    workflowType: string,
    eventData: Uint8Array,
  ): Promise<void>;
  carryWorkflowCallbacksInsideTransaction(client: PoolClient, from: WorkflowKey, to: WorkflowKey): Promise<void>;

  // Implemented by PostgresTaskQueueStore.
  taskQueueRateBucketInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
  ): Promise<TaskQueueRateBucketState>;
  consumeTaskQueueRateBucketInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    state: TaskQueueRateBucketState,
    now: number,
  ): Promise<void>;
  taskPriority(
    client: PoolClient,
    task: NewTask,
    fallback: { priorityKey: number; fairnessKey: string; fairnessWeight: number },
    rejectOversizedFairnessKey?: boolean,
  ): Promise<{ priorityKey: number; fairnessKey: string; fairnessWeight: number }>;
  recordTaskQueueMetricEvent(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    eventType: 'add' | 'dispatch',
    eventTime: number,
    priorityKey: number,
    taskId?: string,
  ): Promise<void>;
  writeMatchingTaskSnapshot(client: PoolClient, row: TaskRow, state?: 'queued' | 'leased' | 'completed'): Promise<void>;

  // Implemented by PostgresWorkflowVisibilityStore.
  queueWorkflowVisibilityProjectionInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void>;
  rebuildWorkflowSearchAttributeValuesInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    archived: boolean,
  ): Promise<void>;
  replaceSearchAttribute(
    client: PoolClient,
    key: WorkflowKey,
    name: string,
    type: number,
    value: unknown,
    archived?: boolean,
  ): Promise<void>;

  // Implemented by PostgresArchivedWorkflowStore.
  archiveWorkflowInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void>;

  // Implemented by PostgresReplicationStore.
  queueNamespaceReplicationInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    allowFailoverUpdate?: boolean,
  ): Promise<void>;
  queueWorkflowReplicationInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void>;
  queueWorkflowExpirationReplicationInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void>;

  // Implemented by PostgresWorkflowUpdateAdmissionStore.
  replaceWorkflowUpdateAdmissionsInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    events: readonly Uint8Array[],
  ): Promise<void>;

  // Implemented by PostgresTaskLifecycleStore.
  taskStartTransactionContext(client: PoolClient): AsyncTaskStartTransactionContext;
}
