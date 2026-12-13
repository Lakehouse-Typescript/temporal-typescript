/**
 * The view of CassandraPrimaryHistoryRuntime that its components use. The runtime builds one object
 * of this type (createComponentHost) whose getters and functions read the runtime's state and call
 * its methods, or another component's, at call time. Each component declares the subset it needs
 * with a Pick of this interface.
 *
 * Invariants: members are live, never snapshots; setters write through to the runtime.
 */
import type { types } from 'cassandra-driver';
import type { CassandraConnection, CassandraStatement } from './cassandra.js';
import type { CassandraHistoryShardCoordinator } from './cassandra-history-coordinator.js';
import type { CassandraNamespaceStore } from './cassandra-namespaces.js';
import type { CassandraNamespaceFailoverFenceStore } from './cassandra-namespace-failover-fences.js';
import type { CassandraHistoryTaskIdAllocator } from './cassandra-history-task-ids.js';
import type { CassandraHistoryMatchingOutboxStore } from './cassandra-history-matching-outbox.js';
import type { CassandraHistoryTaskStore, CassandraHistoryTask } from './cassandra-history-tasks.js';
import type { CassandraHistoryCallbackStore } from './cassandra-history-callbacks.js';
import type { CassandraHistoryReplicationOutboxStore } from './cassandra-history-replication-outbox.js';
import type { CassandraHistoryTaskLeaseStore, CassandraHistoryTaskLease } from './cassandra-history-task-leases.js';
import type {
  CassandraWorkflowQueryStore,
  CassandraStoredWorkflowQuery,
  CassandraWorkflowQueryOutboxResult,
} from './cassandra-workflow-queries.js';
import type { CassandraActivityMetadataStore } from './cassandra-activity-metadata.js';
import type { CassandraWorkerDeploymentStore } from './cassandra-worker-deployments.js';
import type { CassandraWorkerVersioningStore } from './cassandra-worker-versioning.js';
import type { CassandraWorkflowRuleStore } from './cassandra-workflow-rules.js';
import type { CassandraWorkflowVisibilityStore } from './cassandra-workflow-visibility.js';
import type {
  AutoResetPointsLimitProvider,
  SearchAttributeValueSizeLimitProvider,
} from '../history/workflow-versioning-search-attributes.js';
import type { CassandraExecutionStore } from './cassandra-execution-store.js';
import type { CassandraScheduleStore } from './cassandra-schedules.js';
import type { CassandraBatchOperationStore } from './cassandra-batch-operations.js';
import type { CassandraChasmStore } from './cassandra-chasm-executions.js';
import type { CassandraWorkflowCurrentExecutionKey, CassandraWorkflowExecutionKey } from './cassandra-workflows.js';
import type { CassandraDecodedWorkflowRecord } from './cassandra-workflow-record-codec.js';
import type {
  AsyncTaskStartTransactionContext,
  TaskInvalidations,
  WorkflowQueryCompletion,
  WorkerDeploymentListCursor,
  WorkerDeploymentListPage,
  TaskQueueConfigRecord,
  WorkerVersioningRulesRecord,
  CompleteTaskOptions,
} from './store.js';
import type {
  WorkflowKey,
  MatchingTaskSnapshot,
  WorkflowTaskCompletionMutation,
  NewTask,
  WorkflowStatus,
  ActivityExecutionStateRecord,
  WorkflowSignalAppendResult,
  RemoteClusterRecord,
  NamespaceRecord,
  WorkerDeploymentRecord,
  WorkerDeploymentVersionRecord,
  WorkerDeploymentPollerRecord,
  WorkerBuildIdPollerRecord,
  WorkflowRuleRecord,
  ActivityPauseRecord,
  WorkflowUpdateAdmissionRecord,
  LeasedTask,
  WorkflowFilter,
} from '../domain.js';
import type { WorkflowHistoryChangeNotifier, WorkflowStateChangeNotifier } from '../history/workflow-history-change-notifier.js';
import type { CassandraWorkflowHistoryMutableStateUpdate } from './cassandra-primary-history-helpers.js';
import type { CassandraArchivedWorkflowPayload } from './cassandra-primary-history-archival.js';
import type { CassandraPrimaryHistoryRuntimeOptions } from './cassandra-primary-history-runtime.js';

export interface CassandraPrimaryHistoryRuntimeHost {
  // Configuration and live state of CassandraPrimaryHistoryRuntime.
  readonly executions: CassandraExecutionStore;
  readonly chasm: CassandraChasmStore;
  readonly namespaces: CassandraNamespaceStore;
  readonly namespaceFailoverFences: CassandraNamespaceFailoverFenceStore;
  readonly schedules: CassandraScheduleStore;
  readonly batchOperations: CassandraBatchOperationStore;
  readonly activityMetadata: CassandraActivityMetadataStore;
  readonly workerDeployments: CassandraWorkerDeploymentStore;
  readonly workerVersioning: CassandraWorkerVersioningStore;
  readonly workflowRules: CassandraWorkflowRuleStore;
  readonly workflowVisibility: CassandraWorkflowVisibilityStore;
  readonly localClusterName: string;
  readonly initialFailoverVersion: number;
  readonly failoverVersionIncrement: number;
  readonly taskIds: CassandraHistoryTaskIdAllocator;
  readonly historyTasks: CassandraHistoryTaskStore;
  readonly historyTaskLeases: CassandraHistoryTaskLeaseStore;
  readonly callbackDeliveries: CassandraHistoryCallbackStore;
  readonly replicationOutbox: CassandraHistoryReplicationOutboxStore;
  readonly workflowQueries: CassandraWorkflowQueryStore;
  readonly matchingOutbox: CassandraHistoryMatchingOutboxStore;
  readonly workflowHistoryChanges: WorkflowHistoryChangeNotifier;
  readonly workflowStateChanges: WorkflowStateChangeNotifier;
  readonly searchAttributeValueSizeLimitProvider: SearchAttributeValueSizeLimitProvider;
  readonly autoResetPointsLimitProvider: AutoResetPointsLimitProvider;
  readonly clusterSearchAttributesEnabled: boolean;
  readonly matchingTaskStartReader: CassandraPrimaryHistoryRuntimeOptions['matchingTaskStartReader'];
  readonly shardCoordinator: CassandraHistoryShardCoordinator;
  readonly connection: CassandraConnection;
  readonly historyShardCount: number;

  // Implemented by CassandraPrimaryHistoryRuntime.
  isHistoryClusterLeader(): Promise<boolean>;
  ownsHistoryShard(shardId: number): Promise<boolean>;
  prepareTaskInvalidationMutations(
    key: WorkflowKey,
    invalidateTasks?: TaskInvalidations,
    initialSnapshots?: readonly MatchingTaskSnapshot[],
    initialTasks?: readonly CassandraHistoryTask[],
  ): Promise<{ deleteTasks: CassandraHistoryTask[]; matchingTaskSnapshots: MatchingTaskSnapshot[] }>;
  prepareActivityPauseCompletionMutation(
    key: WorkflowKey,
    mutation: WorkflowTaskCompletionMutation | undefined,
  ): Promise<{ deleteTasks: CassandraHistoryTask[]; statements: CassandraStatement[] } | undefined>;
  appendWorkflowHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    requestedStatus?: WorkflowStatus,
    expectedNextEventId?: bigint,
    deleteTasks?: CassandraHistoryTask[],
    matchingTaskSnapshots?: readonly MatchingTaskSnapshot[],
    activityExecutionStateUpdate?: ActivityExecutionStateRecord | null,
    mutableStateUpdate?: CassandraWorkflowHistoryMutableStateUpdate,
  ): Promise<WorkflowSignalAppendResult>;
  getWorkflowRecord(key: CassandraWorkflowExecutionKey): Promise<CassandraDecodedWorkflowRecord | undefined>;
  deleteReportedProblemsStatement(key: CassandraWorkflowExecutionKey): CassandraStatement;
  getWorkflow(key: WorkflowKey): Promise<CassandraDecodedWorkflowRecord | undefined>;
  listRemoteClusters(pageSize: number, offset: number): Promise<RemoteClusterRecord[]>;
  getNamespaceById(namespaceId: string): Promise<NamespaceRecord | undefined>;
  listNamespaces(): Promise<NamespaceRecord[]>;
  getTaskQueueConfig(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<TaskQueueConfigRecord | undefined>;
  getWorkerDeployment(namespaceId: string, name: string): Promise<WorkerDeploymentRecord | undefined>;
  listWorkerDeployments(namespaceId: string, pageSize: number, offset: number): Promise<WorkerDeploymentRecord[]>;
  listWorkerDeploymentsPage(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): Promise<WorkerDeploymentListPage>;
  countWorkerDeployments(namespaceId: string): Promise<number>;
  listWorkerDeploymentVersions(namespaceId: string, deploymentName: string): Promise<WorkerDeploymentVersionRecord[]>;
  listWorkerDeploymentPollers(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentPollerRecord[]>;
  getWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string): Promise<string[][]>;
  getWorkerVersioningRules(namespaceId: string, taskQueue: string): Promise<WorkerVersioningRulesRecord>;
  hasWorkerBuildIdPoller(namespaceId: string, taskQueue: string, buildId: string): Promise<boolean>;
  listWorkerBuildIdPollers(
    namespaceId: string,
    taskQueue?: string,
    buildId?: string,
  ): Promise<WorkerBuildIdPollerRecord[]>;
  listWorkflowRules(namespaceId: string, pageSize: number, offset: number): Promise<WorkflowRuleRecord[]>;
  countWorkflowRules(namespaceId: string): Promise<number>;
  hasWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<boolean>;
  recordWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<void>;
  getActivityExecutionOptions(key: WorkflowKey): Promise<Uint8Array | undefined>;
  getScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<Uint8Array | undefined>;
  getActivityPause(key: WorkflowKey, scheduledEventId: number): Promise<ActivityPauseRecord | undefined>;
  withWorkflowWriteLock<T>(key: WorkflowKey, operation: () => Promise<T>): Promise<T>;
  withNamespaceReadLock<T>(namespaceId: string, operation: () => Promise<T>): Promise<T>;
  withNamespaceWriteLock<T>(namespaceId: string, operation: () => Promise<T>): Promise<T>;
  withNamespaceFailoverFence<T>(
    namespace: NamespaceRecord,
    allowInactive: boolean,
    operation: () => Promise<T>,
  ): Promise<T>;
  requiredRangeId(key: CassandraWorkflowCurrentExecutionKey): Promise<bigint>;
  requiredOwnedShardRangeId(shardId: number): Promise<bigint>;

  // Implemented by CassandraPrimaryUpdateAdmissions.
  workflowUpdateAdmissionInsertStatement(admission: WorkflowUpdateAdmissionRecord): CassandraStatement;
  writeWorkflowUpdateAdmissionStatements(statements: readonly CassandraStatement[]): Promise<void>;
  deleteWorkflowUpdateAdmissionsAfterCommit(key: WorkflowKey): Promise<void>;

  // Implemented by CassandraPrimaryWorkflowQueries.
  getWorkflowQuery(queryId: string): Promise<CassandraStoredWorkflowQuery | undefined>;
  expireWorkflowQuery(queryId: string): Promise<void>;
  processWorkflowQueryOutboxBatch(now: number, limit?: number): Promise<CassandraWorkflowQueryOutboxResult>;
  workflowQueryCompletionStatements(
    key: WorkflowKey,
    completions: readonly WorkflowQueryCompletion[],
  ): Promise<CassandraStatement[]>;

  // Implemented by CassandraPrimaryTaskLifecycle.
  getTaskByToken(taskToken: string): Promise<LeasedTask | undefined>;
  completeTaskAndAppendHistory(
    taskToken: string,
    key: WorkflowKey,
    events: Uint8Array[],
    options?: CompleteTaskOptions,
  ): Promise<boolean>;
  taskStartTransactionContext(): AsyncTaskStartTransactionContext;

  // Implemented by CassandraPrimaryHistoryTaskQueue.
  getLeasedHistoryTask(lease: CassandraHistoryTaskLease): Promise<CassandraHistoryTask | undefined>;
  leasedHistoryTask(
    lease: CassandraHistoryTaskLease,
    task: CassandraHistoryTask,
    availableAt?: number,
  ): LeasedTask | undefined;
  historyTaskAvailableAt(task: CassandraHistoryTask): number;

  // Implemented by CassandraPrimaryTaskQueues.
  isLocalActiveNamespace(namespaceId: string): Promise<boolean>;

  // Implemented by CassandraPrimaryArchival.
  getArchivedWorkflowPayload(key: WorkflowKey): Promise<CassandraArchivedWorkflowPayload | undefined>;
  removeArchivedWorkflowSortIndex(key: WorkflowKey, payload: CassandraArchivedWorkflowPayload): Promise<void>;
  removeArchivedWorkflowKeyIndex(key: WorkflowKey): Promise<void>;
  forEachArchivedWorkflowPayload(
    namespaceId: string,
    includeIncomplete: boolean,
    operation: (item: { key: WorkflowKey; payload: CassandraArchivedWorkflowPayload }) => void | boolean | Promise<void | boolean>,
  ): Promise<void>;
  readArchivedWorkflowHistoryPageForKey(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
  ): Promise<Uint8Array[]>;
  archiveWorkflowForDeletion(key: WorkflowKey): Promise<void>;

  // Implemented by CassandraPrimaryRetention.
  forEachWorkflowKeyForNamespace(
    namespaceIdValue: string,
    operation: (key: WorkflowKey) => void | boolean | Promise<void | boolean>,
  ): Promise<void>;

  // Implemented by CassandraPrimaryNamespaces.
  listCustomSearchAttributes(namespaceId: string): Promise<Record<string, number>>;

  // Implemented by CassandraPrimaryReplicationOutbound.
  streamNamespaceReplicationRows(
    query: string,
    parameters: readonly unknown[],
  ): AsyncGenerator<Record<string, unknown>>;
  namespacePartitionKeys(
    table: 'ts_task_queue_configs_by_namespace' | 'ts_worker_configs_by_resource' |
      'ts_workflow_sticky_queues_by_namespace_bucket' | 'ts_worker_deployment_pollers_by_queue' |
      'ts_workflow_visibility_sort_by_attribute_bucket_v2',
    otherKeys: readonly string[],
    namespaceId: types.Uuid,
  ): AsyncGenerator<Record<string, unknown>>;
  workflowReplicationOutboxStatements(
    key: WorkflowKey,
    shardId: number,
    rangeId: bigint,
    databaseRecordVersion: bigint,
  ): Promise<CassandraStatement[]>;
  enqueueNamespaceReplicationMarker(namespaceId: string, allowFailoverUpdate?: boolean): Promise<void>;
  enqueueNamespaceWorkflowMarkers(namespaceId: string): Promise<void>;
  workflowReplicationMarkerStatements(
    key: WorkflowKey,
    shardId: number,
    rangeId: bigint,
    databaseRecordVersion?: bigint,
  ): Promise<CassandraStatement[]>;

  // Implemented by CassandraPrimaryVisibility.
  countWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number>;

  // Implemented by CassandraPrimaryActivityState.
  getActivityExecutionState(
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<ActivityExecutionStateRecord | undefined>;
  setActivityPause(pause: ActivityPauseRecord): Promise<void>;

  // Implemented by CassandraPrimaryHistoryReads.
  readWorkflowHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number): Promise<Uint8Array[]>;
  listHistory(key: WorkflowKey): Promise<Uint8Array[]>;
  listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number, archived?: boolean): Promise<Uint8Array[]>;
  listHistoryPageReverse(key: WorkflowKey, beforeEventId: number, pageSize: number, archived?: boolean): Promise<Uint8Array[]>;
  getWorkflowHistoryReadVersion(key: WorkflowKey): Promise<string | undefined>;
  getHistoryEvent(key: WorkflowKey, eventId: number): Promise<Uint8Array | undefined>;
}
