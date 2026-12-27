/**
 * Cassandra implementation of the History runtime: coordinates Cassandra workflow writes with the
 * History shard lease and range fence, on top of the cassandra-*.ts stores (executions, namespaces,
 * CHASM, history tasks, outboxes and the rest). This file keeps construction and close, shard
 * ownership queries, workflow creation, update, start, reset, termination, signal and history
 * appends, workflow reads, reported problems, history task ID allocation, the delegations that map
 * directly onto one store, and the locking and fencing helpers that every component shares. Every
 * other operation is implemented by a component in a cassandra-primary-history-*.ts module; the
 * public methods here delegate to it, so the class's public interface is unchanged.
 *
 * Invariants:
 * - Writes to a workflow's rows are fenced by the History shard range ID: requiredRangeId (or
 *   requiredOwnedShardRangeId for a bare shard) throws HistoryShardOwnershipLostError unless this
 *   host owns the shard, and the range ID it returns is passed to the Cassandra stores as
 *   expectedShardRangeId, whose conditional (lightweight transaction) batches fail if another host
 *   has since taken the shard.
 * - Workflow writes use withWorkflowWriteLock, which holds the shared per-namespace lock and then
 *   serializes read-modify-write sequences for one (namespace, workflow, run) on this host. Cross-host
 *   exclusion comes from the range fence, not from either in-process lock.
 * - Namespace-wide changes and resource claims run under an exclusive per-namespace lock. History
 *   task starts and workflow writes use the shared lock so independent writes proceed concurrently
 *   while a namespace change waits.
 * - Components are created once, in field initializers, and reach this runtime only through the
 *   live host built by createComponentHost; the host reads fields at call time.
 */
import { AsyncLocalStorage } from 'node:async_hooks';
import { types } from 'cassandra-driver';
import { assertActivityAttempt, needsActivityStateCheck } from './activity-commit.js';
import type {
  CassandraConnectionConfig,
} from './cassandra.js';
import {
  CassandraConnection,
  cassandraConnectionConfigFromEnvironment,
  cassandraInt64,
  type CassandraStatement,
} from './cassandra.js';
import {
  CassandraHistoryShardCoordinator,
  type CassandraHistoryShardCoordinatorOptions,
} from './cassandra-history-coordinator.js';
import {
  CassandraNamespaceFailoverFenceStore,
  currentCassandraNamespaceFailoverFences,
  registerCassandraNamespaceFailoverFenceStore,
  withCassandraNamespaceFailoverFence,
} from './cassandra-namespace-failover-fences.js';
import {
  CassandraNamespaceStore,
  type CassandraNamespaceStoreOptions,
} from './cassandra-namespaces.js';
import {
  CassandraHistoryTaskIdAllocator,
  type CassandraHistoryTaskIdAllocatorOptions,
} from './cassandra-history-task-ids.js';
import {
  CassandraHistoryMatchingOutboxStore,
  type CassandraHistoryMatchingOutboxDispatcher,
} from './cassandra-history-matching-outbox.js';
import {
  CassandraHistoryTaskStore,
  cassandraHistoryTaskStatements,
  type CassandraHistoryTask,
  type CassandraHistoryTaskInput,
} from './cassandra-history-tasks.js';
import { CassandraHistoryCallbackStore } from './cassandra-history-callbacks.js';
import { CassandraRemoteClusterStore } from './cassandra-remote-clusters.js';
import { CassandraHistoryReplicationOutboxStore } from './cassandra-history-replication-outbox.js';
import { CassandraHistoryTaskLeaseStore } from './cassandra-history-task-leases.js';
import {
  CassandraWorkflowQueryStore,
  type CassandraStoredWorkflowQuery,
  type CassandraWorkflowQueryOutboxResult,
} from './cassandra-workflow-queries.js';
import { CassandraTaskQueueConfigStore } from './cassandra-task-queue-config.js';
import { CassandraClusterServiceMemberStore, CassandraFrontendHostStore } from './cassandra-frontend-hosts.js';
import { CassandraActivityMetadataStore } from './cassandra-activity-metadata.js';
import { CassandraWorkerDeploymentStore } from './cassandra-worker-deployments.js';
import { CassandraWorkerMetadataStore } from './cassandra-worker-metadata.js';
import { CassandraWorkerVersioningStore } from './cassandra-worker-versioning.js';
import { CassandraWorkflowRuleStore } from './cassandra-workflow-rules.js';
import { CassandraNexusEndpointStore } from './cassandra-nexus-endpoints.js';
import { CassandraWorkflowVisibilityStore } from './cassandra-workflow-visibility.js';
import {
  DEFAULT_MAX_AUTO_RESET_POINTS,
  DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  type AutoResetPointsLimitProvider,
  type SearchAttributeValueSizeLimitProvider,
} from '../history/workflow-versioning-search-attributes.js';
import {
  CassandraExecutionStore,
  type CassandraCreateWorkflowExecutionRequest,
  type CassandraUpdateWorkflowExecutionRequest,
} from './cassandra-execution-store.js';
import { CassandraScheduleStore } from './cassandra-schedules.js';
import { CassandraBatchOperationStore } from './cassandra-batch-operations.js';
import { CassandraChasmStore } from './cassandra-chasm-executions.js';
import {
  CASSANDRA_CURRENT_EXECUTION_RUN_ID,
  CASSANDRA_WORKFLOW_EXECUTION_ROW_TYPE,
  assertCassandraWorkflowDatabaseRecordVersion,
  type CassandraWorkflowCurrentExecutionKey,
  type CassandraWorkflowExecutionCreateInput,
  type CassandraWorkflowExecutionKey,
  type CassandraWorkflowExecutionRecord,
  type CassandraWorkflowExecutionUpdateInput,
  type CassandraCurrentExecutionRecord,
} from './cassandra-workflows.js';
import {
  decodeCassandraHistoryBranchToken,
  type CassandraHistoryBranchQuery,
  type CassandraHistoryNodeInput,
  type CassandraHistoryNodePage,
} from './cassandra-history.js';
import type { CassandraDecodedWorkflowRecord } from './cassandra-workflow-record-codec.js';
import {
  defaultWorkflowHistoryLimits,
  logWorkflowHistoryLimitWarning,
  workflowHistoryLimitExceeded,
  type WorkflowHistoryLimitsProvider,
} from '../history/workflow-history-limits.js';
import type {
  ActivityHeartbeatRecord,
  HistoryTaskQuery,
  HistoryTaskRecord,
  HistoryTaskRemovalQuery,
  AsyncStartedEventFactory,
  AsyncTaskEligibility,
  AsyncTaskLeaseDuration,
  LeasedTaskStartResult,
  NativeAsyncEventStore,
  TaskInvalidations,
  TaskQueueConfigRecord,
  WorkerConfigRecord,
  WorkerVersioningRulesRecord,
  WorkflowVisibilityProjectionClaimResult,
  BatchOperationCreationResult,
  BatchOperationListPage,
  BatchOperationListPosition,
  WorkerDeploymentListCursor,
  WorkerDeploymentListPage,
  WorkflowRuleCreationResult,
  WorkflowRuleListPage,
  WorkflowRuleListPosition,
  HistoryTaskRefreshOptions,
  TaskInvalidation,
  WorkflowRetentionResult,
  BackgroundQueueDepths,
  TaskQueueStatsRecord,
  ArchivedWorkflowExecutionRecord,
  TestServiceSleepRegistration,
  TestServiceTimeSkippingState,
  WorkflowTimeSkippingAdvanceResult,
  ChasmTimeSkippingTarget,
  FrontendHostLease,
  ClusterServiceMember,
  CompleteSpeculativeWorkflowTaskOptions,
  CompleteTaskOptions,
  WorkflowHistoryBatch,
  WorkflowVersionHistories,
  WorkflowQueryEnqueueResult,
  WorkflowQueryTaskCreation,
} from './store.js';
import {
  isValidMatchingTaskFairnessWeight,
  type CassandraMatchingTaskLeaseOptions,
} from '../matching/matching-task-store.js';
import {
  WorkflowBufferedEventsConflictError,
  WorkflowHistoryLimitExceededError,
  WorkflowHistoryConflictError,
  HistoryShardOwnershipLostError,
  NamespaceFailoverPendingError,
  type ActivityExecutionStateRecord,
  type MatchingTaskSnapshot,
  type MatchingTaskKind,
  type LeasedTask,
  type NewNamespace,
  type NewTask,
  type NamespaceRecord,
  type NamespaceRestoreRecord,
  type TaskKind,
  type TaskStateRecord,
  type WorkflowKey,
  type WorkflowShardWorkflowPage,
  type WorkflowUpdateAdmissionCursor,
  type WorkflowUpdateAdmissionPage,
  type WorkflowUpdateAdmissionRecord,
  type WorkflowFilter,
  type WorkflowListCursor,
  type WorkflowListPage,
  type WorkflowRecord,
  type ChasmExecutionKey,
  type ChasmExecutionFilter,
  type ChasmExecutionListEntry,
  type ChasmExecutionPage,
  type ChasmExecutionPageCursor,
  type ChasmExecutionRecord,
  type ChasmReplicationBusinessKey,
  type ChasmNodeRecord,
  type ChasmTaskRecord,
  type ChasmTransitionCommit,
  type ChasmUpdateWithStartCommit,
  type ChasmUpdateWithStartCommitResult,
  type NewChasmExecution,
  type WorkflowSignalAppendResult,
  type WorkflowSignalAppendMutation,
  type WorkflowReopenMutation,
  type WorkflowTaskCompletionMutation,
  type WorkflowRequestDeduplication,
  type WorkflowStart,
  type WorkflowStatus,
  type TaskStartInfo,
  type ScheduleRecord,
  type ActivityPauseRecord,
  type WorkerDeploymentPollerRecord,
  type WorkerDeploymentRecord,
  type WorkerDeploymentVersionRecord,
  type WorkerBuildIdPollerRecord,
  type WorkerHeartbeatRecord,
  type WorkerHeartbeatGroupRecord,
  type TaskQueuePollerRecord,
  type WorkerVersioningProjectionOutboxRecord,
  type NexusEndpointRecord,
  type RemoteClusterRecord,
  type WorkflowRuleRecord,
  type WorkflowRuleListCursor,
  type WorkflowRuleExpirationUpdate,
  type BatchOperationRecord,
  type CallbackDeliveryRecord,
  type ReplicationOutboxClaimResult,
  type ReplicationOutboxRecord,
  type InboundTaskQueueUserDataReplicationOutboxRecord,
  type TaskQueueUserDataReplicationResult,
  deferredActivityTimeoutAt,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { decodeWorkflowShardWorkflowCursor, encodeWorkflowShardWorkflowCursor } from './workflow-update-admissions.js';
import {
  hasWorkflowUpdateHistoryEvent,
  WorkflowHistoryChangeNotifier,
  WorkflowStateChangeNotifier,
} from '../history/workflow-history-change-notifier.js';
import {
  activityOutcomeAttributes,
  assertBufferedHistoryPosition,
  byteArrayListsEqual,
  durationMilliseconds,
  eventAttributes,
  historyEvent,
  historyEventId,
  historyEventType,
  historyEventsForWorkflowStart,
  historyEventVersion,
  historyEventWithId,
  historyEventWithVersion,
  isWorkflowTaskBufferableHistoryBatch,
  timestamp,
  workflowHistoryClosesExecution,
  workflowTaskHistoryState,
} from '../history/events.js';
import { temporal } from '../temporal-proto.js';
import { decodeCassandraHistoryTimerTask, encodeCassandraWorkflowStartTask } from './cassandra-history-task-codec.js';
import {
  getCassandraActivityExecutionState,
  encodeCassandraWorkflowRecord,
  readCassandraWorkflowVersionHistories,
  setCassandraActivityExecutionState,
  updateCassandraWorkflowRecordSnapshot,
} from './cassandra-workflow-record-codec.js';
import { CassandraRowType } from './cassandra-row-types.js';
import {
  workflowTimeSkippingState,
  workflowTimeSkippingIndexStatement,
  type CassandraWorkflowHistoryMutableStateUpdate,
  isMatchingTaskKind,
  completedMatchingTaskSnapshot,
  reviseMatchingTaskSnapshot,
  safeHistoryTaskNumber,
  historyEventTimeMilliseconds,
  terminalWorkflowStatus,
  workflowVersionAtEvent,
  reportedProblemsVisibilityTime,
} from './cassandra-primary-history-helpers.js';
import {
  type CassandraMatchingTaskOutboxProcessingResult,
  CassandraPrimaryTaskProcessing,
  type CassandraTransferTaskDispatcher,
  type CassandraTransferTaskProcessingResult,
  type CassandraInternalTransferTaskDispatcher,
  type CassandraOutboundTaskDispatcher,
  type CassandraTimerTaskDispatcher,
} from './cassandra-primary-history-task-processing.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';
import { CassandraPrimaryTimeSkipping } from './cassandra-primary-history-time-skipping.js';
import { CassandraPrimaryUpdateAdmissions } from './cassandra-primary-history-update-admissions.js';
import { CassandraPrimaryWorkflowQueries } from './cassandra-primary-history-queries.js';
import { CassandraPrimaryCallbacks } from './cassandra-primary-history-callbacks.js';
import { CassandraPrimaryTaskLifecycle } from './cassandra-primary-history-task-lifecycle.js';
import { CassandraPrimaryHistoryTaskQueue } from './cassandra-primary-history-history-tasks.js';
import { CassandraPrimaryTaskQueues } from './cassandra-primary-history-task-queues.js';
import { CassandraPrimaryArchival } from './cassandra-primary-history-archival.js';
import { CassandraPrimaryRetention } from './cassandra-primary-history-retention.js';
import { CassandraPrimaryNamespaces } from './cassandra-primary-history-namespaces.js';
import { CassandraPrimaryReplicationOutbound } from './cassandra-primary-history-replication-outbound.js';
import { CassandraPrimaryReplicationInbound } from './cassandra-primary-history-replication-inbound.js';
import { CassandraPrimaryVisibility } from './cassandra-primary-history-visibility.js';
import { CassandraPrimaryActivityState } from './cassandra-primary-history-activity-state.js';
import { CassandraPrimaryChasm } from './cassandra-primary-history-chasm.js';
import { CassandraPrimaryHistoryReads } from './cassandra-primary-history-history-reads.js';
import { workflowCloseRelationTasks } from './workflow-close-tasks.js';

const BACKGROUND_QUEUE_DEPTH_SHARD_CONCURRENCY = 16;
const NAMESPACE_SEARCH_ATTRIBUTE_READ_CONCURRENCY = 16;

export { type CassandraTransferTaskProcessingResult, type CassandraTransferTaskDispatcher, type CassandraMatchingTaskOutboxProcessingResult, type CassandraOutboundTaskKind, type CassandraOutboundTask, type CassandraOutboundTaskDispatcher, type CassandraTimerTask, type CassandraTimerTaskDispatcher, type CassandraInternalTransferTaskKind, type CassandraInternalTransferTask, type CassandraInternalTransferTaskDispatcher } from './cassandra-primary-history-task-processing.js';

export type CassandraPrimaryHistoryTaskInput = Omit<CassandraHistoryTaskInput, 'taskId'>;

export interface CassandraPrimaryHistoryRuntimeOptions {
  coordinator?: CassandraHistoryShardCoordinatorOptions;
  namespaces?: CassandraNamespaceStoreOptions;
  taskIds?: CassandraHistoryTaskIdAllocatorOptions;
  failoverVersionIncrement?: number;
  matchingTaskStartReader?: {
    getTaskStartInfo?(taskId: string): Promise<TaskStartInfo | undefined>;
    listCandidates?(
      namespaceId: string,
      taskQueue: string,
      kind: MatchingTaskKind,
      limit?: number,
    ): Promise<LeasedTask[]>;
    getTaskQueueBacklogStatsByPriority?(
      namespaceId: string,
      taskQueue: string,
      taskQueueTypes: readonly number[],
      now: number,
    ): Promise<Record<number, { approximateBacklogCount: number; approximateBacklogAgeMs: number }>>;
    listTaskQueueBacklogCandidates?(
      namespaceId: string,
      taskQueue: string,
      kinds: readonly MatchingTaskKind[],
      now: number,
    ): Promise<Array<{ task: LeasedTask; createdAt: number }>>;
    countQueuedTasks?(
      namespaceId: string,
      taskQueue: string,
      kind: MatchingTaskKind,
    ): Promise<number>;
    getTaskQueueMetricRates?(
      namespaceId: string,
      taskQueue: string,
      taskQueueTypes: readonly number[],
      now: number,
      windowMs: number,
    ): Promise<Record<number, { tasksAddRate: number; tasksDispatchRate: number }>>;
    listTaskQueueMetricEvents?(
      namespaceId: string,
      taskQueue: string,
      taskQueueTypes: readonly number[],
      now: number,
      windowMs: number,
    ): Promise<Array<{ priorityKey: number; eventType: 'add' | 'dispatch'; taskId: string }>>;
    getTaskForQueueMetrics?(taskId: string, now: number): Promise<LeasedTask | undefined>;
    leaseTask?(options: CassandraMatchingTaskLeaseOptions): Promise<LeasedTask | undefined>;
    getLeasedTaskSnapshotForStart?(
      taskId: string,
      taskToken: string,
      expectedHistoryRevision: number,
      now?: number,
    ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined>;
    getLeasedTaskSnapshotForStartByToken?(
      taskToken: string,
      now?: number,
      allowExpiredWorkflowQuery?: boolean,
      allowExpiredActivity?: boolean,
    ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined>;
    reserveTaskStart?(
      taskId: string,
      taskToken: string,
      expectedHistoryRevision: number,
      now?: number,
    ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined>;
    completeTaskByToken?(taskToken: string): Promise<boolean>;
    listWorkflowTaskSnapshots?(key: WorkflowKey): Promise<MatchingTaskSnapshot[]>;
    getLeasedTaskForStart(
      taskId: string,
      taskToken: string,
      expectedHistoryRevision: number,
      now?: number,
    ): Promise<LeasedTask | undefined>;
    renewActivityTaskLease?(
      taskToken: string,
      key: WorkflowKey,
      scheduledEventId: number,
      leaseMs: number,
      now?: number,
      allowExpiredLeasedActivity?: boolean,
    ): Promise<boolean>;
    setWorkflowQueryTaskLeaseUntil?(
      taskToken: string,
      queryId: string,
      leaseUntil: number,
      now?: number,
    ): Promise<boolean>;
  };
}
const reportedProblemsRowType = CassandraRowType.reportedProblems;
const reportedProblemsTaskId = -12n;

function completedActivityScheduledEventIds(events: readonly Uint8Array[]): Set<number> {
  const scheduledEventIds = new Set<number>();
  for (const eventData of events) {
    const event = temporal.api.history.v1.HistoryEvent.decode(eventData);
    const eventType = event.eventType;
    const attributes = activityOutcomeAttributes(eventData);
    if (!attributes) continue;
    const retrying = (eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
      eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
      Number(attributes?.retryState ?? 0) === temporal.api.enums.v1.RetryState.RETRY_STATE_IN_PROGRESS;
    if (retrying) continue;
    const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
    if (Number.isSafeInteger(scheduledEventId) && scheduledEventId > 0) scheduledEventIds.add(scheduledEventId);
  }
  return scheduledEventIds;
}

function withHistoryEventVersion(eventData: Uint8Array, version: bigint): Uint8Array {
  return historyEventWithVersion(eventData, version);
}

export type CassandraPrimaryHistoryRuntimeContract = Pick<NativeAsyncEventStore,
  | 'close'
  | 'setWorkflowHistoryLimitsProvider'
  | 'isHistoryShardOwner'
  | 'isHistoryClusterLeader'
  | 'hasOwnedHistoryShards'
  | 'ownsHistoryShard'
  | 'listOwnedHistoryShardIds'
  | 'getHistoryShardInfo'
  | 'listOpenWorkflowsByHistoryShard'
  | 'listWorkflowUpdateAdmissions'
  | 'reconcileWorkflowUpdateAdmissions'
  | 'getWorkflowUpdateAdmissionIndexVersion'
  | 'setWorkflowUpdateAdmissionIndexVersion'
  | 'getHistoryShardOwnerAddress'
  | 'ensureNamespace'
  | 'enqueueTask'
  | 'updateNamespace'
  | 'softDeleteNamespace'
  | 'restoreNamespace'
  | 'getNamespaceRestore'
  | 'updateNamespaceRestore'
  | 'hasPendingNamespaceSnapshot'
  | 'deleteNamespace'
  | 'processDueNamespaceDeletions'
  | 'upsertRemoteCluster'
  | 'deleteRemoteCluster'
  | 'listRemoteClusters'
  | 'getServerVersionInfo'
  | 'setServerVersionInfo'
  | 'countRemoteClusters'
  | 'claimReplicationOutbox'
  | 'applyReplicationSnapshot'
  | 'completeReplicationOutbox'
  | 'retryReplicationOutbox'
  | 'reopenWorkflow'
  | 'getNamespaceById'
  | 'getNamespaceByName'
  | 'listNamespaces'
  | 'listCustomSearchAttributes'
  | 'addCustomSearchAttributes'
  | 'removeCustomSearchAttributes'
  | 'listWorkflows'
  | 'listWorkflowsAcrossNamespaces'
  | 'listWorkflowsPage'
  | 'listWorkflowsAcrossNamespacesPage'
  | 'countWorkflowsAcrossNamespaces'
  | 'countWorkflowsByStatus'
  | 'countWorkflowsAcrossNamespacesByStatus'
  | 'countWorkflowsBySearchAttribute'
  | 'createBatchOperation'
  | 'getBatchOperation'
  | 'listBatchOperations'
  | 'countBatchOperations'
  | 'claimDueBatchOperations'
  | 'updateBatchOperation'
  | 'getWorkflow'
  | 'getArchivedWorkflow'
  | 'listArchivedWorkflows'
  | 'listArchivedWorkflowsPage'
  | 'countArchivedWorkflows'
  | 'listTimeSkippingWorkflows'
  | 'removeTimeSkippingWorkflow'
  | 'hasWorkflowInFlightTasks'
  | 'advanceWorkflowTimeSkippingTasks'
  | 'getChasmTimeSkippingTarget'
  | 'initializeTestServiceTimeSkipping'
  | 'getTestServiceTimeSkippingState'
  | 'lockTestServiceTimeSkipping'
  | 'unlockTestServiceTimeSkipping'
  | 'advanceTestServiceTimeSkipping'
  | 'createTestServiceSleep'
  | 'registerTestServiceSleep'
  | 'removeTestServiceSleep'
  | 'nextTestServiceSleepTarget'
  | 'updateQueuedActivityTask'
  | 'clearWorkflowStickyTaskQueue'
  | 'listStaleStickyWorkflowTasks'
  | 'listStaleStickyWorkflowTasksPage'
  | 'clearStaleStickyWorkflowTask'
  | 'clearStaleStickyWorkflowTasks'
  | 'shutdownWorkerStickyTaskQueue'
  | 'rescheduleSessionWorkerLossTimeouts'
  | 'getWorkflowByStartRequest'
  | 'getCurrentWorkflow'
  | 'createChasmExecution'
  | 'getChasmExecutionWithVisibility'
  | 'listChasmExecutions'
  | 'visitChasmExecutions'
  | 'hasChasmExecutions'
  | 'listActiveChasmExecutions'
  | 'countChasmExecutions'
  | 'getChasmExecution'
  | 'getCurrentChasmExecution'
  | 'getChasmExecutionByCreateRequest'
  | 'getChasmUpdateWithStartRequest'
  | 'listChasmNodes'
  | 'listChasmTasks'
  | 'leaseChasmTask'
  | 'renewChasmTaskLease'
  | 'completeChasmTask'
  | 'retryChasmTask'
  | 'scheduleChasmDeletion'
  | 'scheduleChasmRetentionDeletions'
  | 'deleteChasmExecution'
  | 'commitChasmTransition'
  | 'commitChasmUpdateWithStart'
  | 'listChasmReplicationBusinessKeys'
  | 'listHistory'
  | 'listHistoryPage'
  | 'listHistoryPageReverse'
  | 'getHistoryEvent'
  | 'getPreviousWorkflowTaskStartedEventId'
  | 'getWorkflowHistoryChangeVersion'
  | 'waitForWorkflowHistoryChange'
  | 'getWorkflowUpdateChangeVersion'
  | 'waitForWorkflowUpdateChange'
  | 'listMatchingTaskOutboxSnapshots'
  | 'getActivityExecutionState'
  | 'setActivityExecutionState'
  | 'clearActivityExecutionState'
  | 'getTaskStartInfo'
  | 'getLeasedActivityTask'
  | 'hasQueuedWorkflowTask'
  | 'startLeasedTaskAndAppendHistory'
  | 'startQueuedTaskAndAppendHistory'
  | 'leaseTask'
  | 'completeTask'
  | 'listCallbackDeliveries'
  | 'discardWorkflowUpdateCallbackDeliveries'
  | 'getCallbackDelivery'
  | 'leaseCallbackDelivery'
  | 'scheduleCallbackHandlerTask'
  | 'finishCallbackHandlerTask'
  | 'finishCallbackDelivery'
  | 'getTaskByToken'
  | 'getNexusTaskByToken'
  | 'getTaskState'
  | 'completeTaskAndAppendHistory'
  | 'completeSpeculativeWorkflowTaskAndAppendHistory'
  | 'enqueueWorkflowQuery'
  | 'listPendingWorkflowQueries'
  | 'countPendingWorkflowQueries'
  | 'getWorkflowQuery'
  | 'expireWorkflowQuery'
  | 'requeueWorkflowQuery'
  | 'listHistoryTasks'
  | 'removeHistoryTask'
  | 'startWorkflow'
  | 'resetWorkflowExecution'
  | 'appendHistory'
  | 'appendSignalHistory'
  | 'createSchedule'
  | 'getSchedule'
  | 'listSchedules'
  | 'listSchedulesAfter'
  | 'listSchedulesByPaused'
  | 'listSchedulesByPausedAfter'
  | 'countSchedules'
  | 'countSchedulesByPaused'
  | 'updateSchedule'
  | 'claimDueSchedules'
  | 'deleteSchedule'
  | 'getTaskQueueConfig'
  | 'setTaskQueueConfig'
  | 'createNexusEndpoint'
  | 'getNexusEndpoint'
  | 'getNexusEndpointByName'
  | 'listNexusEndpoints'
  | 'updateNexusEndpoint'
  | 'deleteNexusEndpoint'
  | 'recordWorkerHeartbeatIfAbsent'
  | 'updateWorkerHeartbeatIfCurrent'
  | 'deleteWorkerHeartbeat'
  | 'deleteWorkerHeartbeatIfCurrent'
  | 'pruneExpiredWorkerHeartbeats'
  | 'getWorkerHeartbeat'
  | 'listWorkerHeartbeats'
  | 'countWorkerHeartbeats'
  | 'recordWorkerHeartbeatGroupIfAbsent'
  | 'updateWorkerHeartbeatGroupIfCurrent'
  | 'getWorkerHeartbeatGroup'
  | 'listExpiredWorkerHeartbeatGroups'
  | 'observeTaskQueuePoller'
  | 'listTaskQueuePollers'
  | 'deleteTaskQueuePollers'
  | 'getWorkerConfig'
  | 'getWorkerConfigLayer'
  | 'setWorkerConfig'
  | 'getActivityExecutionOptions'
  | 'setActivityExecutionOptions'
  | 'clearActivityExecutionOptions'
  | 'getScheduledActivityOptions'
  | 'setScheduledActivityOptions'
  | 'clearScheduledActivityOptions'
  | 'hasActivityExecutionRequest'
  | 'recordActivityExecutionRequest'
  | 'getActivityExecutionRequestData'
  | 'recordActivityExecutionRequestData'
  | 'clearActivityExecutionRequestData'
  | 'recordActivityHeartbeat'
  | 'getActivityHeartbeat'
  | 'clearActivityHeartbeat'
  | 'copyActivityHeartbeat'
  | 'createWorkerDeployment'
  | 'getWorkerDeployment'
  | 'listWorkerDeployments'
  | 'countWorkerDeployments'
  | 'updateWorkerDeployment'
  | 'deleteWorkerDeployment'
  | 'createWorkerDeploymentVersion'
  | 'getWorkerDeploymentVersion'
  | 'listWorkerDeploymentVersions'
  | 'updateWorkerDeploymentVersion'
  | 'deleteWorkerDeploymentVersion'
  | 'observeWorkerDeploymentPoller'
  | 'listWorkerDeploymentPollers'
  | 'getWorkerBuildIdCompatibility'
  | 'setWorkerBuildIdCompatibility'
  | 'mutateWorkerBuildIdCompatibility'
  | 'getWorkerVersioningRules'
  | 'updateWorkerVersioningRules'
  | 'observeWorkerBuildIdPoller'
  | 'hasWorkerBuildIdPoller'
  | 'listWorkerBuildIdPollers'
  | 'listWorkerBuildIdTaskQueues'
  | 'listWorkerBuildIdVersioningTaskQueues'
  | 'claimWorkerVersioningProjectionOutbox'
  | 'completeWorkerVersioningProjectionOutbox'
  | 'retryWorkerVersioningProjectionOutbox'
  | 'claimWorkflowVisibilityProjectionOutbox'
  | 'completeWorkflowVisibilityProjectionOutbox'
  | 'retryWorkflowVisibilityProjectionOutbox'
  | 'getWorkflowVisibilitySnapshot'
  | 'forceDeleteWorkflow'
  | 'listDueWorkflowRetention'
  | 'processDueWorkflowRetention'
  | 'createWorkflowRule'
  | 'getWorkflowRule'
  | 'getWorkflowRuleByRequest'
  | 'listWorkflowRules'
  | 'countWorkflowRules'
  | 'countWorkflows'
  | 'deleteWorkflowRule'
  | 'hasWorkflowRuleApplication'
  | 'recordWorkflowRuleApplication'
  | 'getActivityPause'
  | 'setActivityPause'
  | 'refreshActivityTimeoutTasks'
> & {
  processMatchingTaskSnapshotOutboxBatch(
    now: number,
    dispatch: CassandraHistoryMatchingOutboxDispatcher,
    limit?: number,
  ): Promise<CassandraMatchingTaskOutboxProcessingResult>;
  processWorkflowQueryOutboxBatch(now: number, limit?: number): Promise<CassandraWorkflowQueryOutboxResult>;
  processWorkflowVisibilityProjectionBatch(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<{ processed: number; failures: number }>;
};

export type CassandraPrimaryCreateWorkflowExecutionRequest =
  Omit<CassandraCreateWorkflowExecutionRequest, 'mutableState'> & {
    mutableState: Omit<CassandraWorkflowExecutionCreateInput, 'expectedShardRangeId'>;
    historyTasks?: readonly CassandraPrimaryHistoryTaskInput[];
  };

type WithoutExpectedShardRange<T> = T extends { expectedShardRangeId: bigint }
  ? Omit<T, 'expectedShardRangeId'>
  : never;

type NamespaceLockMode = 'read' | 'write';

interface NamespaceLockState {
  readers: number;
  writer: boolean;
  queue: Array<{ mode: NamespaceLockMode; grant: () => void }>;
}

export type CassandraPrimaryUpdateWorkflowExecutionRequest =
  Omit<CassandraUpdateWorkflowExecutionRequest, 'mutableState'> & {
    mutableState: WithoutExpectedShardRange<CassandraWorkflowExecutionUpdateInput>;
    historyTasks?: readonly CassandraPrimaryHistoryTaskInput[];
  };

/** Coordinates Cassandra workflow writes with the History shard lease and range fence. */
export class CassandraPrimaryHistoryRuntime implements CassandraPrimaryHistoryRuntimeContract {
  private readonly executions: CassandraExecutionStore;
  private readonly chasm: CassandraChasmStore;
  private readonly namespaces: CassandraNamespaceStore;
  private readonly namespaceFailoverFences: CassandraNamespaceFailoverFenceStore;
  private readonly schedules: CassandraScheduleStore;
  private readonly batchOperations: CassandraBatchOperationStore;
  private readonly taskQueueConfigs: CassandraTaskQueueConfigStore;
  private readonly frontendHosts: CassandraFrontendHostStore;
  private readonly clusterServiceMembers: CassandraClusterServiceMemberStore;
  private readonly nexusEndpoints: CassandraNexusEndpointStore;
  private readonly activityMetadata: CassandraActivityMetadataStore;
  private readonly workerDeployments: CassandraWorkerDeploymentStore;
  private readonly workerMetadata: CassandraWorkerMetadataStore;
  private readonly workerVersioning: CassandraWorkerVersioningStore;
  private readonly workflowRules: CassandraWorkflowRuleStore;
  private readonly workflowVisibility: CassandraWorkflowVisibilityStore;
  private readonly localClusterName: string;
  private readonly initialFailoverVersion: number;
  private readonly failoverVersionIncrement: number;
  private readonly taskIds: CassandraHistoryTaskIdAllocator;
  private readonly historyTasks: CassandraHistoryTaskStore;
  private readonly historyTaskLeases: CassandraHistoryTaskLeaseStore;
  private readonly callbackDeliveries: CassandraHistoryCallbackStore;
  private readonly remoteClusters: CassandraRemoteClusterStore;
  private readonly replicationOutbox: CassandraHistoryReplicationOutboxStore;
  private readonly workflowQueries: CassandraWorkflowQueryStore;
  private readonly matchingOutbox: CassandraHistoryMatchingOutboxStore;
  private readonly workflowWriteQueues = new Map<string, Promise<void>>();
  private readonly namespaceLocks = new Map<string, NamespaceLockState>();
  private readonly namespaceLockContext = new AsyncLocalStorage<Map<string, NamespaceLockMode>>();
  private readonly workflowHistoryChanges = new WorkflowHistoryChangeNotifier();
  private readonly workflowStateChanges = new WorkflowStateChangeNotifier();
  private readonly workflowUpdateChanges = new WorkflowHistoryChangeNotifier();
  private workflowHistoryLimitsProvider: WorkflowHistoryLimitsProvider = () => ({ ...defaultWorkflowHistoryLimits });
  private searchAttributeValueSizeLimitProvider: SearchAttributeValueSizeLimitProvider =
    () => DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES;
  private autoResetPointsLimitProvider: AutoResetPointsLimitProvider = () => DEFAULT_MAX_AUTO_RESET_POINTS;
  private clusterSearchAttributesEnabled = false;
  private matchingTaskStartReader: CassandraPrimaryHistoryRuntimeOptions['matchingTaskStartReader'];
  readonly shardCoordinator: CassandraHistoryShardCoordinator;
  private readonly componentHost: CassandraPrimaryHistoryRuntimeHost = this.createComponentHost();
  private readonly timeSkipping = new CassandraPrimaryTimeSkipping(this.componentHost);
  private readonly updateAdmissions = new CassandraPrimaryUpdateAdmissions(this.componentHost);
  private readonly queryOutbox = new CassandraPrimaryWorkflowQueries(this.componentHost);
  private readonly callbacks = new CassandraPrimaryCallbacks(this.componentHost);
  private readonly taskLifecycle = new CassandraPrimaryTaskLifecycle(this.componentHost);
  private readonly taskProcessing = new CassandraPrimaryTaskProcessing(this.componentHost);
  private readonly historyTaskQueue = new CassandraPrimaryHistoryTaskQueue(this.componentHost);
  private readonly taskQueues = new CassandraPrimaryTaskQueues(this.componentHost);
  private readonly archival = new CassandraPrimaryArchival(this.componentHost);
  private readonly retention = new CassandraPrimaryRetention(this.componentHost);
  private readonly namespaceLifecycle = new CassandraPrimaryNamespaces(this.componentHost);
  private readonly replicationOutbound = new CassandraPrimaryReplicationOutbound(this.componentHost);
  private readonly replicationInbound = new CassandraPrimaryReplicationInbound(this.componentHost);
  private readonly visibility = new CassandraPrimaryVisibility(this.componentHost);
  private readonly activityState = new CassandraPrimaryActivityState(this.componentHost);
  private readonly chasmLifecycle = new CassandraPrimaryChasm(this.componentHost);
  private readonly historyReads = new CassandraPrimaryHistoryReads(this.componentHost);

  constructor(
    private readonly connection: CassandraConnection,
    options: CassandraPrimaryHistoryRuntimeOptions = {},
  ) {
    this.matchingTaskStartReader = options.matchingTaskStartReader;
    this.executions = new CassandraExecutionStore(connection);
    this.namespaces = new CassandraNamespaceStore(connection, options.namespaces);
    this.namespaceFailoverFences = new CassandraNamespaceFailoverFenceStore(connection);
    this.localClusterName = options.namespaces?.localClusterName ?? 'active';
    registerCassandraNamespaceFailoverFenceStore(connection, this.namespaceFailoverFences, async namespaceId => {
      const state = await this.namespaces.getNamespaceFailoverState(namespaceId);
      if (state.transition?.origin === 'replicated') throw new NamespaceFailoverPendingError(namespaceId);
      const namespace = state.namespace;
      if (!namespace) return undefined;
      return {
        namespaceId,
        failoverVersion: BigInt(namespace.failoverVersion),
        activeClusterName: namespace.replicationConfig.activeClusterName,
        localClusterName: this.localClusterName,
        allowInactive: false,
      };
    });
    this.initialFailoverVersion = options.namespaces?.initialFailoverVersion ?? 1;
    this.failoverVersionIncrement = options.failoverVersionIncrement ?? 1;
    if (!Number.isSafeInteger(this.initialFailoverVersion) || this.initialFailoverVersion < 0 ||
      !Number.isSafeInteger(this.failoverVersionIncrement) || this.failoverVersionIncrement < 1) {
      throw new RangeError('Cassandra replication failover version settings are invalid');
    }
    this.schedules = new CassandraScheduleStore(connection);
    this.batchOperations = new CassandraBatchOperationStore(connection, this.namespaces, this.localClusterName);
    this.taskQueueConfigs = new CassandraTaskQueueConfigStore(connection);
    this.frontendHosts = new CassandraFrontendHostStore(connection);
    this.clusterServiceMembers = new CassandraClusterServiceMemberStore(connection);
    this.nexusEndpoints = new CassandraNexusEndpointStore(connection);
    this.activityMetadata = new CassandraActivityMetadataStore(connection, () => this.historyShardCount);
    this.workerDeployments = new CassandraWorkerDeploymentStore(connection);
    this.workerMetadata = new CassandraWorkerMetadataStore(connection);
    this.workerVersioning = new CassandraWorkerVersioningStore(connection);
    this.workflowRules = new CassandraWorkflowRuleStore(connection);
    this.workflowVisibility = new CassandraWorkflowVisibilityStore(connection);
    this.taskIds = new CassandraHistoryTaskIdAllocator(connection, options.taskIds);
    this.chasm = new CassandraChasmStore(
      connection,
      () => this.historyShardCount,
      this.taskIds,
      (key, shardId, rangeId) => this.replicationOutbound.chasmReplicationMarkerStatements(key, shardId, rangeId),
    );
    this.historyTasks = new CassandraHistoryTaskStore(connection);
    this.historyTaskLeases = new CassandraHistoryTaskLeaseStore(connection);
    this.callbackDeliveries = new CassandraHistoryCallbackStore(connection);
    this.remoteClusters = new CassandraRemoteClusterStore(connection);
    this.replicationOutbox = new CassandraHistoryReplicationOutboxStore(connection);
    this.workflowQueries = new CassandraWorkflowQueryStore(connection);
    this.matchingOutbox = new CassandraHistoryMatchingOutboxStore(connection);
    this.shardCoordinator = new CassandraHistoryShardCoordinator(connection, options.coordinator);
  }

  static async connect(
    config: CassandraConnectionConfig = cassandraConnectionConfigFromEnvironment(),
    options: CassandraPrimaryHistoryRuntimeOptions = {},
  ): Promise<CassandraPrimaryHistoryRuntime> {
    const connection = await CassandraConnection.connect(config, {
      initializeHistorySchema: true,
      initializeNamespaceSchema: true,
    });
    const runtime = new CassandraPrimaryHistoryRuntime(connection, options);
    try {
      await runtime.shardCoordinator.start();
      const namespaces = await runtime.namespaces.listNamespaces();
      await runtime.workerVersioning.initializeProjectionOutbox(namespaces.map(namespace => namespace.id));
      await runtime.workerDeployments.backfillPollerQueueIndex(namespaces);
      return runtime;
    } catch (error) {
      await runtime.close().catch(() => undefined);
      throw error;
    }
  }

  get historyShardCount(): number {
    return this.shardCoordinator.numberOfShards;
  }

  setMatchingTaskStartReader(
    reader: CassandraPrimaryHistoryRuntimeOptions['matchingTaskStartReader'],
  ): void {
    this.matchingTaskStartReader = reader;
  }

  async getBackgroundQueueDepths(_now: number): Promise<BackgroundQueueDepths> {
    const ownedShards = await this.shardCoordinator.ownedShardIds();
    let inbound = 0;
    for (let offset = 0; offset < ownedShards.length; offset += BACKGROUND_QUEUE_DEPTH_SHARD_CONCURRENCY) {
      const shardBatch = ownedShards.slice(offset, offset + BACKGROUND_QUEUE_DEPTH_SHARD_CONCURRENCY);
      const counts = await Promise.allSettled(shardBatch.map(async shardId =>
        (await this.replicationOutbox.listInboundTaskQueueUserData(shardId, _now, 500)).length));
      for (const result of counts) {
        if (result.status === 'rejected') throw result.reason;
        inbound += result.value;
      }
    }
    return inbound ? { inbound_task_queue_user_data_replication_outbox: inbound } : {};
  }

  getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    _windowMs: number,
    eligibility?: AsyncTaskEligibility,
  ): Promise<Record<number, TaskQueueStatsRecord>> {
    return this.taskQueues.getTaskQueueStatsByPriority(namespaceId, taskQueue, kinds, now, _windowMs, eligibility);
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

  private async readNamespaceSearchAttributeRegistries(
    namespaces: readonly NamespaceRecord[],
  ): Promise<Array<{ namespaceId: string; attributes: Record<string, number> }>> {
    const registries: Array<{ namespaceId: string; attributes: Record<string, number> }> = [];
    for (let offset = 0; offset < namespaces.length; offset += NAMESPACE_SEARCH_ATTRIBUTE_READ_CONCURRENCY) {
      const results = await Promise.allSettled(namespaces.slice(
        offset, offset + NAMESPACE_SEARCH_ATTRIBUTE_READ_CONCURRENCY,
      ).map(async namespace => ({
        namespaceId: namespace.id,
        attributes: await this.workflowVisibility.listNamespaceCustomSearchAttributes(namespace.id),
      })));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        registries.push(result.value);
      }
    }
    return registries;
  }

  async setCustomSearchAttributesClusterScoped(enabled: boolean): Promise<void> {
    this.clusterSearchAttributesEnabled = enabled;
    if (!enabled) {
      this.workflowVisibility.setCustomSearchAttributesClusterScoped(false);
      const cluster = await this.workflowVisibility.listClusterCustomSearchAttributes();
      const entries = Object.entries(cluster.attributes);
      if (!entries.length) return;
      const namespaces = await this.namespaces.listNamespaces();
      const localRegistries = await this.readNamespaceSearchAttributeRegistries(namespaces);
      for (const registry of localRegistries) {
        for (const [name, type] of entries) {
          if (registry.attributes[name] !== undefined && registry.attributes[name] !== type) {
            throw new Error(`Cannot restore cluster Search Attribute ${name}: namespace ${registry.namespaceId} has a different type`);
          }
        }
      }
      for (const registry of localRegistries) {
        const additions = Object.fromEntries(entries.filter(([name]) => registry.attributes[name] === undefined));
        if (Object.keys(additions).length) {
          await this.workflowVisibility.addCustomSearchAttributes(registry.namespaceId, additions);
        }
      }
      await this.workflowVisibility.removeClusterCustomSearchAttributes(entries.map(([name]) => name));
      return;
    }
    const namespaces = await this.namespaces.listNamespaces();
    const registries = await this.readNamespaceSearchAttributeRegistries(namespaces);
    const types = new Map<string, number | null>();
    for (const registry of registries) {
      for (const [name, type] of Object.entries(registry.attributes)) {
        const current = types.get(name);
        if (current === undefined) types.set(name, type);
        else if (current !== type) types.set(name, null);
      }
    }
    const cluster = await this.workflowVisibility.listClusterCustomSearchAttributes();
    const promotable = Object.fromEntries([...types]
      .filter(([name, type]) => type !== null && (cluster.attributes[name] === undefined || cluster.attributes[name] === type))
      .map(([name, type]) => [name, type as number]));
    const additions = Object.fromEntries(Object.entries(promotable)
      .filter(([name]) => cluster.attributes[name] === undefined));
    if (Object.keys(additions).length) {
      const added = await this.workflowVisibility.addClusterCustomSearchAttributes(additions);
      const latest = await this.workflowVisibility.listClusterCustomSearchAttributes();
      if (!added && Object.entries(additions).some(([name, type]) => latest.attributes[name] !== type)) {
        throw new Error('Cassandra cluster Search Attributes changed while legacy definitions were being promoted');
      }
    }
    const promotedNames = new Set(Object.keys(promotable));
    for (const registry of registries) {
      const names = Object.keys(registry.attributes).filter(name => promotedNames.has(name));
      if (!names.length) continue;
      await this.workflowVisibility.removeCustomSearchAttributes(registry.namespaceId, names);
    }
    this.workflowVisibility.setCustomSearchAttributesClusterScoped(true);
  }

  getTaskStartInfo(taskId: string): Promise<TaskStartInfo | undefined> {
    return this.taskLifecycle.getTaskStartInfo(taskId);
  }

  hasQueuedWorkflowTask(key: WorkflowKey): Promise<boolean> {
    return this.taskQueues.hasQueuedWorkflowTask(key);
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
  ): Promise<WorkflowTimeSkippingAdvanceResult> {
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

  getLeasedActivityTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getLeasedActivityTask(key, scheduledEventId);
  }

  getLeasedWorkflowTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getLeasedWorkflowTask(key, scheduledEventId);
  }

  getLeasedMatchingTaskForStart(
    taskId: string,
    taskToken: string,
    expectedHistoryRevision: number,
    now?: number,
  ): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getLeasedMatchingTaskForStart(taskId, taskToken, expectedHistoryRevision, now);
  }

  getLeasedMatchingTaskSnapshotForStart(
    taskId: string,
    taskToken: string,
    expectedHistoryRevision: number,
    now?: number,
  ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined> {
    return this.taskLifecycle.getLeasedMatchingTaskSnapshotForStart(taskId, taskToken, expectedHistoryRevision, now);
  }

  async allocateHistoryTaskId(key: Pick<WorkflowKey, 'namespaceId' | 'workflowId'>): Promise<bigint> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const rangeId = await this.requiredRangeId({ ...key, shardId });
    return this.taskIds.allocate(shardId, rangeId);
  }

  async addHistoryTasks(
    shardId: number,
    tasks: readonly CassandraPrimaryHistoryTaskInput[],
  ): Promise<bigint[]> {
    if (tasks.length === 0) return [];
    const rangeId = await this.requiredOwnedShardRangeId(shardId);
    const allocatedTasks = await this.allocateTaskInputs(shardId, rangeId, tasks);
    await this.historyTasks.addTasks(shardId, rangeId, allocatedTasks);
    return allocatedTasks.map(task => task.taskId);
  }

  enqueueTask(task: NewTask): Promise<string> {
    return this.taskQueues.enqueueTask(task);
  }

  async updateQueuedActivityTask(
    key: WorkflowKey,
    scheduledEventId: number,
    taskQueue?: string,
    availableAt?: number,
    attempt?: number,
  ): Promise<void> {
    await this.taskQueues.updateQueuedActivityTask(key, scheduledEventId, taskQueue, availableAt, attempt);
    this.workflowStateChanges.notify(key);
  }

  listMatchingTaskOutboxSnapshots(afterTaskId: string, limit: number): Promise<MatchingTaskSnapshot[]> {
    return this.taskProcessing.listMatchingTaskOutboxSnapshots(afterTaskId, limit);
  }

  processMatchingTaskSnapshotOutboxBatch(
    now: number,
    dispatch: CassandraHistoryMatchingOutboxDispatcher,
    limit?: number,
  ): Promise<CassandraMatchingTaskOutboxProcessingResult> {
    return this.taskProcessing.processMatchingTaskSnapshotOutboxBatch(now, dispatch, limit);
  }

  ownsShard(shardId: number): Promise<boolean> {
    return this.shardCoordinator.ownsShard(shardId);
  }

  ownsAnyShard(): Promise<boolean> {
    return this.shardCoordinator.ownsAnyShard();
  }

  ownsAllShards(): Promise<boolean> {
    return this.shardCoordinator.ownsAllShards();
  }

  listOwnedShardIds(): Promise<number[]> {
    return this.shardCoordinator.ownedShardIds();
  }

  isHistoryShardOwner(): Promise<boolean> {
    return this.shardCoordinator.ownsAllShards();
  }

  isHistoryClusterLeader(): Promise<boolean> {
    return this.shardCoordinator.isClusterLeader();
  }

  hasOwnedHistoryShards(): Promise<boolean> {
    return this.shardCoordinator.ownsAnyShard();
  }

  ownsHistoryShard(shardId: number): Promise<boolean> {
    return this.shardCoordinator.ownsShard(shardId);
  }

  listOwnedHistoryShardIds(): Promise<number[]> {
    return this.shardCoordinator.ownedShardIds();
  }

  getHistoryShardOwnerAddress(shardId: number): Promise<string | undefined> {
    return this.shardCoordinator.getShardOwnerAddress(shardId);
  }

  getHistoryShardInfo(shardId: number) {
    return this.shardCoordinator.getHistoryShardInfo(shardId);
  }

  async listOpenWorkflowsByHistoryShard(
    shardId: number,
    pageSize: number,
    pageToken?: string,
  ): Promise<WorkflowShardWorkflowPage> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new RangeError('History shard workflow page size must be between 1 and 1000');
    }
    await this.requiredOwnedShardRangeId(shardId);
    let cursor = decodeWorkflowShardWorkflowCursor(pageToken);
    const records: WorkflowRecord[] = [];
    const queryLimit = Math.max(100, pageSize + 1);
    let hasMore = false;
    while (!hasMore) {
      const parameters: unknown[] = [shardId, CASSANDRA_WORKFLOW_EXECUTION_ROW_TYPE];
      const cursorClause = cursor
        ? 'AND (namespace_id, workflow_id, run_id) > (?, ?, ?)'
        : '';
      if (cursor) parameters.push(
        types.Uuid.fromString(cursor.namespaceId), cursor.workflowId, types.Uuid.fromString(cursor.runId),
      );
      parameters.push(queryLimit);
      const page = await this.connection.execute(`SELECT namespace_id, workflow_id, run_id FROM executions
        WHERE shard_id = ? AND type = ? ${cursorClause} LIMIT ?`, parameters, { fetchSize: queryLimit });
      if (page.rows.length === 0) break;
      let lastScanned: WorkflowKey | undefined;
      for (const row of page.rows) {
        const key: WorkflowKey = {
          namespaceId: String(row.namespace_id),
          workflowId: String(row.workflow_id),
          runId: String(row.run_id),
        };
        lastScanned = key;
        if (key.runId === CASSANDRA_CURRENT_EXECUTION_RUN_ID.toString()) continue;
        const workflow = await this.getWorkflow(key);
        if (!workflow || workflow.status !== 'running' && workflow.status !== 'paused') continue;
        records.push(workflow);
        if (records.length > pageSize) {
          hasMore = true;
          break;
        }
      }
      if (records.length > pageSize) break;
      if (!lastScanned || page.rows.length < queryLimit) break;
      cursor = lastScanned;
    }
    const pageRecords = records.slice(0, pageSize);
    const last = pageRecords.at(-1);
    return {
      records: pageRecords,
      ...(hasMore && last ? { nextPageToken: encodeWorkflowShardWorkflowCursor(last) } : {}),
    };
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

  setWorkflowUpdateAdmissionIndexVersion(shardId: number, version: number): Promise<void> {
    return this.updateAdmissions.setWorkflowUpdateAdmissionIndexVersion(shardId, version);
  }

  async createWorkflowExecution(
    request: CassandraPrimaryCreateWorkflowExecutionRequest,
  ): Promise<{ applied: boolean; branchToken: Uint8Array }> {
    return this.withNamespaceReadLock(request.mutableState.snapshot.namespaceId, () =>
      this.createWorkflowExecutionWithNamespaceLock(request));
  }

  private async createWorkflowExecutionWithNamespaceLock(
    request: CassandraPrimaryCreateWorkflowExecutionRequest,
  ): Promise<{ applied: boolean; branchToken: Uint8Array }> {
    const rangeId = await this.requiredRangeId(request.mutableState.snapshot);
    const workflowKey = {
      namespaceId: request.mutableState.snapshot.namespaceId,
      workflowId: request.mutableState.snapshot.workflowId,
      runId: request.mutableState.snapshot.runId,
    };
    const replicationStatements = await this.replicationOutbound.workflowReplicationOutboxStatements(
      workflowKey,
      request.mutableState.snapshot.shardId,
      rangeId,
      request.mutableState.snapshot.databaseRecordVersion,
    );
    const transactionId = await this.taskIds.allocate(request.mutableState.snapshot.shardId, rangeId);
    const allocatedTasks = await this.allocateTaskInputs(
      request.mutableState.snapshot.shardId,
      rangeId,
      request.historyTasks ?? [],
    );
    const { historyTasks: _historyTasks, ...executionRequest } = request;
    const result = await this.executions.createWorkflowExecution({
      ...executionRequest,
      firstHistoryNode: { ...request.firstHistoryNode, transactionId },
      mutableState: {
        ...request.mutableState,
        expectedShardRangeId: rangeId,
        ...(replicationStatements.length ? {
          additionalStatements: [...(request.mutableState.additionalStatements ?? []), ...replicationStatements],
        } : {}),
        ...(allocatedTasks.length ? {
          tasks: [...(request.mutableState.tasks ?? []), ...allocatedTasks],
        } : {}),
      },
    });
    if (result.applied) {
      this.workflowHistoryChanges.notify(request.mutableState.snapshot);
      this.workflowStateChanges.notify(request.mutableState.snapshot);
    }
    return result;
  }

  private async successorWorkflowExecutionRequest(
    input: WorkflowStart,
    key: WorkflowKey,
    expectedCurrentExecution: CassandraCurrentExecutionRecord,
    shardId: number,
    rangeId: bigint,
  ): Promise<CassandraCreateWorkflowExecutionRequest> {
    if (input.namespaceId !== key.namespaceId || input.workflowId !== key.workflowId || input.runId === key.runId ||
      expectedCurrentExecution.namespaceId !== key.namespaceId ||
      expectedCurrentExecution.workflowId !== key.workflowId || expectedCurrentExecution.runId !== key.runId ||
      workflowHistoryShardId(input.namespaceId, input.workflowId, this.historyShardCount) !== shardId) {
      throw new TypeError('Cassandra Continue-As-New must create a new run of the current workflow on its History shard');
    }
    if (input.events.length === 0) throw new TypeError('A successor workflow start must include its initial History event');
    if (!Number.isSafeInteger(input.taskScheduledEventId) || input.taskScheduledEventId < 1 ||
      input.taskScheduledEventId !== input.events.length) {
      throw new TypeError('Successor workflow task scheduled event ID must match the final initial History event');
    }

    const namespace = await this.namespaces.getNamespaceById(input.namespaceId);
    if (!namespace) throw new Error(`Namespace ${input.namespaceId} was not found`);
    const namespaceVersion = BigInt(namespace.isGlobalNamespace ? namespace.failoverVersion : 0);
    const versionedEvents = input.events.map(eventData => withHistoryEventVersion(eventData, namespaceVersion));
    const decodedEvents = versionedEvents.map((eventBytes, index) => {
      const event = temporal.api.history.v1.HistoryEvent.decode(eventBytes);
      if (cassandraInt64(event.eventId, 'successor workflow start event ID') !== BigInt(index + 1)) {
        throw new TypeError('Successor workflow start history event IDs must be sequential from 1');
      }
      return event;
    });
    if (decodedEvents[0]!.eventType !== temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
      throw new TypeError('Successor workflow start history must begin with WorkflowExecutionStarted');
    }
    let previousEventVersion = cassandraInt64(decodedEvents[0]!.version, 'successor workflow start event version');
    for (const event of decodedEvents.slice(1)) {
      const version = cassandraInt64(event.version, 'successor workflow start event version');
      if (version < previousEventVersion) throw new RangeError('Successor workflow start event versions cannot move backward');
      previousEventVersion = version;
    }

    const lastEventVersion = previousEventVersion;
    const startedAttributes = eventAttributes(versionedEvents[0]!, 'workflowExecutionStartedEventAttributes');
    const inheritedSessionInfo = startedAttributes?.inheritedSessionInfo as { workerQueue?: unknown } | undefined;
    const stickyTaskQueue = String(input.stickyTaskQueue ?? inheritedSessionInfo?.workerQueue ?? '');
    const record: WorkflowRecord = {
      namespaceId: input.namespaceId,
      workflowId: input.workflowId,
      runId: input.runId,
      historyShardId: shardId,
      workflowType: input.workflowType,
      taskQueue: input.taskQueue,
      stickyTaskQueue,
      stickyScheduleToStartTimeoutMs: 0,
      status: 'running',
      nextEventId: input.taskScheduledEventId + 1,
      startTime: input.startedAt,
      executionTime: input.startedAt + durationMilliseconds(startedAttributes?.firstWorkflowTaskBackoff),
      closeTime: null,
      historySizeBytes: versionedEvents.reduce((size, event) => size + event.byteLength, 0),
      stateTransitionCount: 1,
      versioningRevisionNumber: input.versioningRevisionNumber ?? 0,
    };
    let snapshot = encodeCassandraWorkflowRecord(record, {
      workflowLastWriteVersion: lastEventVersion,
      databaseRecordVersion: 1n,
      historyShardCount: this.historyShardCount,
      requestId: input.requestId,
    });
    if (input.activityExecutionState) {
      snapshot = {
        ...snapshot,
        maps: setCassandraActivityExecutionState(snapshot.maps, input.activityExecutionState),
      };
    }
    const startTasks = [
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
    const transactionId = await this.taskIds.allocate(shardId, rangeId);
    const historyTasks: CassandraHistoryTaskInput[] = [];
    for (const task of startTasks) {
      if (task.namespaceId !== input.namespaceId || task.workflowId !== input.workflowId || task.runId !== input.runId) {
        throw new TypeError('Successor workflow start tasks must belong to the workflow being created');
      }
      const taskId = await this.taskIds.allocate(shardId, rangeId);
      const taskVersion = cassandraInt64(
        decodedEvents[task.scheduledEventId - 1]?.version ?? lastEventVersion,
        'successor workflow start task version',
      );
      historyTasks.push(encodeCassandraWorkflowStartTask(task, taskId, taskVersion, input.startedAt));
    }

    const callbackEffects = await this.callbacks.callbackHistoryEffects(
      shardId,
      rangeId,
      { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId },
      input.workflowType,
      versionedEvents,
    );

    const mutableState: CassandraWorkflowExecutionCreateInput = {
      snapshot,
      expectedShardRangeId: rangeId,
      expectedCurrentExecution: {
        kind: 'previous',
        runId: expectedCurrentExecution.runId,
        workflowLastWriteVersion: expectedCurrentExecution.workflowLastWriteVersion,
        workflowState: expectedCurrentExecution.workflowState,
      },
      ...(historyTasks.length > 0 ? { tasks: historyTasks } : {}),
      additionalStatements: [
        this.workflowVisibility.outboxStatement(
          shardId,
          { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId },
          snapshot.databaseRecordVersion,
          input.startedAt,
        ),
        ...callbackEffects.statements,
      ],
    };
    return {
      mutableState,
      firstHistoryNode: {
        treeId: input.runId,
        nodeId: 1n,
        previousTransactionId: 0n,
        transactionId,
        events: versionedEvents,
      },
    };
  }

  async updateWorkflowExecution(
    request: CassandraPrimaryUpdateWorkflowExecutionRequest,
  ): Promise<{ applied: boolean; newBranchTokens: Uint8Array[] }> {
    return this.withNamespaceReadLock(request.mutableState.snapshot.namespaceId, () =>
      this.updateWorkflowExecutionWithNamespaceLock(request));
  }

  private async updateWorkflowExecutionWithNamespaceLock(
    request: CassandraPrimaryUpdateWorkflowExecutionRequest,
  ): Promise<{ applied: boolean; newBranchTokens: Uint8Array[] }> {
    assertCassandraWorkflowDatabaseRecordVersion(
      request.mutableState.expectedDatabaseRecordVersion,
      request.mutableState.snapshot.databaseRecordVersion,
    );
    const rangeId = await this.requiredRangeId(request.mutableState.snapshot);
    const workflowKey = {
      namespaceId: request.mutableState.snapshot.namespaceId,
      workflowId: request.mutableState.snapshot.workflowId,
      runId: request.mutableState.snapshot.runId,
    };
    const replicationStatements = await this.replicationOutbound.workflowReplicationOutboxStatements(
      workflowKey,
      request.mutableState.snapshot.shardId,
      rangeId,
      request.mutableState.snapshot.databaseRecordVersion,
    );
    const allocatedTasks = await this.allocateTaskInputs(
      request.mutableState.snapshot.shardId,
      rangeId,
      request.historyTasks ?? [],
    );
    const { historyTasks: _historyTasks, ...executionRequest } = request;
    const result = await this.executions.updateWorkflowExecution({
      ...executionRequest,
      mutableState: {
        ...request.mutableState,
        expectedShardRangeId: rangeId,
        ...(replicationStatements.length ? {
          additionalStatements: [...(request.mutableState.additionalStatements ?? []), ...replicationStatements],
        } : {}),
        ...(allocatedTasks.length ? {
          tasks: [...(request.mutableState.tasks ?? []), ...allocatedTasks],
        } : {}),
      },
    });
    if (result.applied) {
      this.workflowHistoryChanges.notify(request.mutableState.snapshot);
      this.workflowStateChanges.notify(request.mutableState.snapshot);
    }
    return result;
  }

  async startWorkflow(input: WorkflowStart): Promise<boolean> {
    return this.withNamespaceReadLock(input.namespaceId, () => this.startWorkflowWithNamespaceLock(input));
  }

  private async startWorkflowWithNamespaceLock(input: WorkflowStart): Promise<boolean> {
    if (input.events.length === 0) throw new Error('A workflow start must include its initial history event');
    if (!Number.isSafeInteger(input.taskScheduledEventId) || input.taskScheduledEventId < 1 ||
      input.taskScheduledEventId !== input.events.length) {
      throw new Error('Workflow start task scheduled event ID must match the final initial history event');
    }

    const shardId = workflowHistoryShardId(input.namespaceId, input.workflowId, this.historyShardCount);
    const key = { namespaceId: input.namespaceId, workflowId: input.workflowId, shardId };
    const rangeId = await this.requiredRangeId(key);
    const namespace = await this.namespaces.getNamespaceById(input.namespaceId);
    if (!namespace) throw new Error(`Namespace ${input.namespaceId} was not found`);
    const namespaceVersion = BigInt(namespace.isGlobalNamespace ? namespace.failoverVersion : 0);
    const versionStartId = input.newEventVersionStartId;
    if (versionStartId !== undefined && (!Number.isSafeInteger(versionStartId) || versionStartId < 1 ||
      versionStartId > input.taskScheduledEventId)) {
      throw new RangeError('New History event version start ID is invalid');
    }
    if (input.startFailoverVersion !== undefined && input.startFailoverVersion !== null &&
      (!Number.isSafeInteger(input.startFailoverVersion) || input.startFailoverVersion < 0)) {
      throw new RangeError('Workflow start failover version is invalid');
    }
    const priorResetEvent = versionStartId === undefined || versionStartId === 1
      ? undefined
      : input.events.find(eventData => historyEventId(eventData) === versionStartId - 1);
    const currentEventVersion = !namespace.isGlobalNamespace && priorResetEvent
      ? historyEventVersion(priorResetEvent) : namespaceVersion;
    const versionedEvents = historyEventsForWorkflowStart(
      input.events, currentEventVersion, versionStartId, input.startFailoverVersion,
    );
    const decodedEvents = versionedEvents.map((eventBytes, index) => {
      const event = temporal.api.history.v1.HistoryEvent.decode(eventBytes);
      const eventId = cassandraInt64(event.eventId, 'workflow start event ID');
      if (eventId !== BigInt(index + 1)) throw new TypeError('Workflow start history event IDs must be sequential from 1');
      return event;
    });
    if (decodedEvents[0]!.eventType !== temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
      throw new TypeError('Workflow start history must begin with WorkflowExecutionStarted');
    }
    const lastEventVersion = cassandraInt64(decodedEvents.at(-1)!.version, 'workflow start event version');
    let previousEventVersion = cassandraInt64(decodedEvents[0]!.version, 'workflow start event version');
    for (const event of decodedEvents.slice(1)) {
      const version = cassandraInt64(event.version, 'workflow start event version');
      if (version < previousEventVersion) throw new RangeError('Workflow start history event versions cannot move backward');
      previousEventVersion = version;
    }

    const currentExecution = await this.executions.getCurrentExecution(key);
    let expectedCurrentExecution: CassandraWorkflowExecutionCreateInput['expectedCurrentExecution'] = { kind: 'missing' };
    if (currentExecution) {
      const currentRecord = await this.executions.getWorkflowRecord({ ...key, runId: currentExecution.runId });
      if (!currentRecord) throw new Error(`Cassandra current workflow ${input.workflowId} has no execution record`);
      if (currentRecord.status === 'running' || currentRecord.status === 'paused') return false;
      expectedCurrentExecution = {
        kind: 'previous',
        runId: currentExecution.runId,
        workflowLastWriteVersion: currentExecution.workflowLastWriteVersion,
        workflowState: currentExecution.workflowState,
      };
    }
    if (input.requestId && await this.executions.getWorkflowRecordByStartRequest(key, input.requestId)) return false;

    const startedAttributes = eventAttributes(versionedEvents[0]!, 'workflowExecutionStartedEventAttributes');
    const inheritedSessionInfo = startedAttributes?.inheritedSessionInfo as { workerQueue?: unknown } | undefined;
    const stickyTaskQueue = String(input.stickyTaskQueue ?? inheritedSessionInfo?.workerQueue ?? '');
    const record: WorkflowRecord = {
      namespaceId: input.namespaceId,
      workflowId: input.workflowId,
      runId: input.runId,
      historyShardId: shardId,
      workflowType: input.workflowType,
      taskQueue: input.taskQueue,
      stickyTaskQueue,
      stickyScheduleToStartTimeoutMs: 0,
      status: 'running',
      nextEventId: input.taskScheduledEventId + 1,
      startTime: input.startedAt,
      executionTime: input.startedAt + durationMilliseconds(startedAttributes?.firstWorkflowTaskBackoff),
      closeTime: null,
      historySizeBytes: versionedEvents.reduce((size, event) => size + event.byteLength, 0),
      stateTransitionCount: 1,
      versioningRevisionNumber: input.versioningRevisionNumber ?? 0,
    };
    let snapshot = encodeCassandraWorkflowRecord(record, {
      workflowLastWriteVersion: lastEventVersion,
      databaseRecordVersion: 1n,
      historyShardCount: this.historyShardCount,
      requestId: input.requestId,
    });
    if (input.activityExecutionState) {
      snapshot = {
        ...snapshot,
        maps: setCassandraActivityExecutionState(snapshot.maps, input.activityExecutionState),
      };
    }

    const startTasks = [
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
    for (const task of startTasks) {
      if (task.namespaceId !== input.namespaceId || task.workflowId !== input.workflowId || task.runId !== input.runId) {
        throw new TypeError('Workflow start tasks must belong to the workflow being created');
      }
      const taskVersion = cassandraInt64(
        decodedEvents[task.scheduledEventId - 1]?.version ?? lastEventVersion,
        'workflow start task version',
      );
      encodeCassandraWorkflowStartTask(task, 1n, taskVersion, input.startedAt);
    }
    const firstHistoryTransactionId = await this.taskIds.allocate(shardId, rangeId);
    const historyTasks = [];
    for (const task of startTasks) {
      const taskId = await this.taskIds.allocate(shardId, rangeId);
      const taskVersion = cassandraInt64(
        decodedEvents[task.scheduledEventId - 1]?.version ?? lastEventVersion,
        'workflow start task version',
      );
      historyTasks.push(encodeCassandraWorkflowStartTask(task, taskId, taskVersion, input.startedAt));
    }

    const callbackEffects = await this.callbacks.callbackHistoryEffects(
      shardId,
      rangeId,
      { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId },
      input.workflowType,
      versionedEvents,
    );
    const replicationStatements = await this.replicationOutbound.workflowReplicationOutboxStatements(
      { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId },
      shardId,
      rangeId,
      snapshot.databaseRecordVersion,
    );

    const created = await this.executions.createWorkflowExecution({
      mutableState: {
        snapshot,
        expectedShardRangeId: rangeId,
        expectedCurrentExecution,
        additionalStatements: [
          this.workflowVisibility.outboxStatement(
            shardId,
            { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId },
            snapshot.databaseRecordVersion,
            input.startedAt,
          ),
          ...callbackEffects.statements,
          ...replicationStatements,
          ...(workflowTimeSkippingState(versionedEvents) === true
            ? [workflowTimeSkippingIndexStatement(
              { namespaceId: input.namespaceId, workflowId: input.workflowId, runId: input.runId }, shardId, true,
            )]
            : []),
        ],
        ...(historyTasks.length ? { tasks: historyTasks } : {}),
      },
      firstHistoryNode: {
        treeId: input.runId,
        nodeId: 1n,
        previousTransactionId: 0n,
        transactionId: firstHistoryTransactionId,
        events: versionedEvents,
      },
    });
    if (created.applied) this.workflowHistoryChanges.notify({
      namespaceId: input.namespaceId,
      workflowId: input.workflowId,
      runId: input.runId,
    });
    if (created.applied) this.workflowStateChanges.notify({
      namespaceId: input.namespaceId,
      workflowId: input.workflowId,
      runId: input.runId,
    });
    return created.applied;
  }

  async resetWorkflowExecution(
    currentKey: WorkflowKey | undefined,
    currentEvents: Uint8Array[],
    reset: WorkflowStart,
    invalidateCurrentTasks?: TaskInvalidation,
    currentTasks: NewTask[] = [],
  ): Promise<boolean> {
    const current = await this.getCurrentWorkflow(reset.namespaceId, reset.workflowId);
    const isOpen = (status: WorkflowStatus | undefined): boolean => status === 'running' || status === 'paused';
    if (isOpen(current?.status) && (!currentKey || current?.runId !== currentKey.runId)) return false;
    if (currentKey) {
      if (currentKey.namespaceId !== reset.namespaceId || currentKey.workflowId !== reset.workflowId) return false;
      const currentRun = await this.getWorkflow(currentKey);
      if (!currentRun) return false;
      if (isOpen(currentRun.status)) {
        if (current?.runId !== currentKey.runId) return false;
        return this.withWorkflowWriteLock(currentKey, async () => {
          const invalidationMutations = await this.prepareTaskInvalidationMutations(
            currentKey, invalidateCurrentTasks,
          );
          const result = await this.appendWorkflowHistory(currentKey, currentEvents, currentTasks, 'terminated', undefined,
            invalidationMutations.deleteTasks, invalidationMutations.matchingTaskSnapshots,
            undefined, { successorWorkflow: reset });
          if (result !== 'appended') throw new Error('Cassandra Workflow Reset unexpectedly requested a retry');
          return true;
        });
      }
    }
    return this.startWorkflow(reset);
  }

  async terminateWorkflowAndStartSuccessor(
    currentKey: WorkflowKey,
    expectedNextEventId: number,
    terminationEvents: Uint8Array[],
    terminationTasks: NewTask[],
    successor: WorkflowStart,
  ): Promise<boolean> {
    if (currentKey.namespaceId !== successor.namespaceId || currentKey.workflowId !== successor.workflowId ||
      currentKey.runId === successor.runId) {
      throw new TypeError('Workflow replacement must start a new run of the current workflow');
    }
    if (!Number.isSafeInteger(expectedNextEventId) || expectedNextEventId < 1 || terminationEvents.length === 0 ||
      Number(temporal.api.history.v1.HistoryEvent.decode(terminationEvents[0]!).eventId) !== expectedNextEventId) {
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
    const current = await this.getCurrentWorkflow(currentKey.namespaceId, currentKey.workflowId);
    if (!current || current.runId !== currentKey.runId ||
      current.status !== 'running' && current.status !== 'paused') return false;

    return this.withWorkflowWriteLock(currentKey, async () => {
      const latest = await this.getCurrentWorkflow(currentKey.namespaceId, currentKey.workflowId);
      const currentRun = await this.getWorkflow(currentKey);
      if (!latest || latest.runId !== currentKey.runId ||
        latest.status !== 'running' && latest.status !== 'paused' ||
        !currentRun || currentRun.status !== 'running' && currentRun.status !== 'paused' ||
        currentRun.nextEventId !== expectedNextEventId) return false;
      const shardId = workflowHistoryShardId(currentKey.namespaceId, currentKey.workflowId, this.historyShardCount);
      if (successor.requestId && await this.executions.getWorkflowRecordByStartRequest(
        { namespaceId: currentKey.namespaceId, workflowId: currentKey.workflowId, shardId },
        successor.requestId,
      )) return false;
      try {
        const result = await this.appendWorkflowHistory(
          currentKey,
          terminationEvents,
          terminationTasks,
          'terminated',
          BigInt(expectedNextEventId),
          [],
          [],
          undefined,
          { successorWorkflow: successor },
        );
        return result === 'appended';
      } catch (error) {
        if (error instanceof WorkflowHistoryConflictError) return false;
        throw error;
      }
    });
  }

  appendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[] = [],
    status?: WorkflowStatus,
    invalidateTasks?: TaskInvalidations,
    matchingTaskSnapshots: readonly MatchingTaskSnapshot[] = [],
  ): Promise<void> {
    return this.withWorkflowWriteLock(key, async () => {
      const invalidationMutations = await this.prepareTaskInvalidationMutations(key, invalidateTasks, matchingTaskSnapshots);
      const result = await this.appendWorkflowHistory(
        key, events, newTasks, status, undefined,
        invalidationMutations.deleteTasks, invalidationMutations.matchingTaskSnapshots,
      );
      if (result === 'retry') throw new Error('Cassandra History append unexpectedly requested a retry');
    });
  }

  async refreshHistoryTasks(
    key: WorkflowKey,
    tasks: NewTask[],
    expectedNextEventId: number,
    taskKinds: readonly TaskKind[],
    options?: HistoryTaskRefreshOptions,
  ): Promise<boolean> {
    return this.withWorkflowWriteLock(key, async () => {
      await this.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
      await this.requiredOwnedShardRangeId(shardId);
      const workflow = await this.executions.getWorkflowRecord({ ...key, shardId });
      if (!workflow) {
        throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      }
      if (Number(workflow.nextEventId) !== expectedNextEventId) return false;
      if (options?.expectedStateTransitionCount !== undefined &&
        workflow.stateTransitionCount !== options.expectedStateTransitionCount) return false;
      const existingTasks = await this.historyTasks.getTasksForWorkflow(shardId, key);
      const refreshKinds = new Set(taskKinds);
      const invalidations: TaskInvalidation[] = [];
      const seen = new Set<string>();
      for (const task of existingTasks) {
        const lookup = task.lookup;
        if (!lookup?.taskKind || !refreshKinds.has(lookup.taskKind) ||
          !Number.isSafeInteger(lookup.scheduledEventId) || lookup.scheduledEventId! < 0) continue;
        if (lookup.taskKind === 'activity' && options?.runningActivityIds.has(lookup.scheduledEventId!)) continue;
        const identity = `${lookup.taskKind}:${lookup.scheduledEventId}`;
        if (seen.has(identity)) continue;
        seen.add(identity);
        invalidations.push({ kind: lookup.taskKind, scheduledEventId: lookup.scheduledEventId!, includeQueued: true });
      }
      const invalidationMutations = await this.prepareTaskInvalidationMutations(key, invalidations, [], existingTasks);
      const result = await this.appendWorkflowHistory(
        key,
        [],
        tasks,
        undefined,
        BigInt(expectedNextEventId),
        invalidationMutations.deleteTasks,
        invalidationMutations.matchingTaskSnapshots,
      );
      return result !== 'retry';
    });
  }

  async reopenWorkflow(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    status: WorkflowStatus,
    mutation?: WorkflowReopenMutation,
  ): Promise<WorkflowSignalAppendResult> {
    await this.namespaces.assertNamespaceCanProgress(key.namespaceId);
    return this.withWorkflowWriteLock(key, async () => {
      if (mutation?.requestDeduplication && await this.activityMetadata.hasActivityExecutionRequest(
        key, mutation.requestDeduplication.requestType, mutation.requestDeduplication.requestId,
      )) return 'duplicate';
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
      const invalidations: TaskInvalidation[] = [];
      const seen = new Set<string>();
      const addInvalidation = (kind: TaskInvalidation['kind'], scheduledEventId: number): void => {
        const identity = `${kind}:${scheduledEventId}`;
        if (seen.has(identity)) return;
        seen.add(identity);
        invalidations.push({ kind, scheduledEventId, includeQueued: true });
      };

      const historyTasks = await this.historyTasks.getTasksForWorkflow(shardId, key);
      for (const task of historyTasks) {
        const lookup = task.lookup;
        if (lookup && typeof lookup.scheduledEventId === 'number' && Number.isSafeInteger(lookup.scheduledEventId) &&
          (lookup.taskKind === 'activity' || lookup.taskKind === 'timeout')) {
          addInvalidation(lookup.taskKind, lookup.scheduledEventId);
        }
      }

      const listSnapshots = this.matchingTaskStartReader?.listWorkflowTaskSnapshots;
      const snapshots = listSnapshots ? await listSnapshots.call(this.matchingTaskStartReader, key) : [];
      for (const snapshot of snapshots) {
        if (snapshot.kind === 'activity' && (snapshot.state === 'queued' || snapshot.state === 'leased')) {
          addInvalidation('activity', snapshot.scheduledEventId);
        }
      }

      const invalidationMutations = await this.prepareTaskInvalidationMutations(key, invalidations, snapshots);
      const additionalStatements: CassandraStatement[] = [];
      if (mutation?.requestDeduplication) additionalStatements.push(
        this.activityMetadata.activityExecutionRequestUpsertStatement(
          key, mutation.requestDeduplication.requestType, mutation.requestDeduplication.requestId,
        ),
      );
      if (mutation?.clearActivityExecutionOptions) {
        additionalStatements.push(this.activityMetadata.clearActivityExecutionOptionsStatement(key));
      }
      if (mutation?.clearActivityExecutionRequestData) {
        additionalStatements.push(this.activityMetadata.clearActivityExecutionRequestDataStatement(
          key, mutation.clearActivityExecutionRequestData.requestType,
          mutation.clearActivityExecutionRequestData.requestId,
        ));
      }
      if (mutation?.activityHeartbeatCopy) {
        const heartbeat = mutation.activityHeartbeatCopy;
        if (!Number.isSafeInteger(heartbeat.fromScheduledEventId) || heartbeat.fromScheduledEventId < 1 ||
          !Number.isSafeInteger(heartbeat.toScheduledEventId) || heartbeat.toScheduledEventId < 1) {
          throw new RangeError('Activity heartbeat copy event IDs must be positive safe integers');
        }
        if (!heartbeat.preserve) {
          additionalStatements.push(this.activityMetadata.clearActivityHeartbeatStatement(
            key, heartbeat.toScheduledEventId,
          ));
        } else {
          const value = await this.activityMetadata.getActivityHeartbeat(key, heartbeat.fromScheduledEventId);
          if (value) additionalStatements.push(this.activityMetadata.activityHeartbeatStatement(
            key, heartbeat.toScheduledEventId, value,
          ));
        }
      }
      const mutableStateUpdate: CassandraWorkflowHistoryMutableStateUpdate = {
        ...(mutation?.activityExecutionStateClearScheduledEventId === undefined ? {} : {
          activityExecutionStateClearScheduledEventIds: [mutation.activityExecutionStateClearScheduledEventId],
        }),
        ...(mutation?.clearActivityExecutionRequestData === undefined ? {} : {}),
        ...(additionalStatements.length ? { additionalStatements } : {}),
      };
      const result = await this.appendWorkflowHistory(
        key,
        events,
        newTasks,
        status,
        mutation?.expectedNextEventId === undefined ? undefined : BigInt(mutation.expectedNextEventId),
        invalidationMutations.deleteTasks,
        invalidationMutations.matchingTaskSnapshots,
        mutation?.activityExecutionStateUpdate,
        Object.keys(mutableStateUpdate).length ? mutableStateUpdate : undefined,
      );
      return result;
    });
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
    return this.queryOutbox.enqueueWorkflowQuery(
      key, taskQueue, queryId, queryData, expiresAt, createQueryTask, historySummary, allowTerminated,
    );
  }

  listPendingWorkflowQueries(key: WorkflowKey): Promise<CassandraStoredWorkflowQuery[]> {
    return this.queryOutbox.listPendingWorkflowQueries(key);
  }

  countPendingWorkflowQueries(key: WorkflowKey): Promise<number> {
    return this.queryOutbox.countPendingWorkflowQueries(key);
  }

  getWorkflowQuery(queryId: string): Promise<CassandraStoredWorkflowQuery | undefined> {
    return this.queryOutbox.getWorkflowQuery(queryId);
  }

  expireWorkflowQuery(queryId: string): Promise<void> {
    return this.queryOutbox.expireWorkflowQuery(queryId);
  }

  requeueWorkflowQuery(taskToken: string): Promise<boolean> {
    return this.queryOutbox.requeueWorkflowQuery(taskToken);
  }

  processWorkflowQueryOutboxBatch(now: number, limit?: number): Promise<CassandraWorkflowQueryOutboxResult> {
    return this.queryOutbox.processWorkflowQueryOutboxBatch(now, limit);
  }

  private async prepareTaskInvalidationMutations(
    key: WorkflowKey,
    invalidateTasks?: TaskInvalidations,
    initialSnapshots: readonly MatchingTaskSnapshot[] = [],
    initialTasks?: readonly CassandraHistoryTask[],
  ): Promise<{ deleteTasks: CassandraHistoryTask[]; matchingTaskSnapshots: MatchingTaskSnapshot[] }> {
    const invalidations = invalidateTasks === undefined
      ? [] : Array.isArray(invalidateTasks) ? invalidateTasks : [invalidateTasks];
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const deleteTasks = new Map<string, CassandraHistoryTask>();
    const snapshots = new Map<string, MatchingTaskSnapshot>();
    const addSnapshot = (snapshot: MatchingTaskSnapshot): void => {
      const current = snapshots.get(snapshot.id);
      if (!current || current.revision <= snapshot.revision) snapshots.set(snapshot.id, snapshot);
    };
    for (const snapshot of initialSnapshots) addSnapshot(snapshot);

    const needsMatchingSnapshots = invalidations.some(invalidation =>
      isMatchingTaskKind(invalidation.kind) &&
      (invalidation.includeQueued || invalidation.startedEventId !== undefined));
    let currentSnapshots: MatchingTaskSnapshot[] = [];
    let currentTasks = initialTasks;
    if (needsMatchingSnapshots) {
      const listSnapshots = this.matchingTaskStartReader?.listWorkflowTaskSnapshots;
      if (!listSnapshots) {
        throw new Error('Cassandra History task invalidation requires a Matching workflow task snapshot reader');
      }
      currentSnapshots = await listSnapshots.call(this.matchingTaskStartReader, key);
    }

    const invalidatedSnapshotIds = new Set<string>();
    for (const invalidation of invalidations) {
      if (invalidation.includeQueued) {
        currentTasks ??= await this.historyTasks.getTasksForWorkflow(shardId, key);
        for (const task of currentTasks) {
          const lookup = task.lookup;
          if (lookup?.taskKind !== invalidation.kind ||
            lookup.scheduledEventId !== invalidation.scheduledEventId ||
            (invalidation.timeoutType !== undefined && lookup.timeoutType !== invalidation.timeoutType) ||
            (invalidation.attempt !== undefined && lookup.attempt !== invalidation.attempt)) continue;
          const taskKey = `${task.kind}:${task.rowType}:${task.visibilityTimeMs}:${task.taskId}`;
          deleteTasks.set(taskKey, task);
        }
      }
      if (!isMatchingTaskKind(invalidation.kind) ||
        !invalidation.includeQueued && invalidation.startedEventId === undefined) continue;
      for (const snapshot of currentSnapshots) {
        if (invalidatedSnapshotIds.has(snapshot.id) || snapshot.namespaceId !== key.namespaceId ||
          snapshot.workflowId !== key.workflowId || snapshot.runId !== key.runId ||
          snapshot.kind !== invalidation.kind || snapshot.scheduledEventId !== invalidation.scheduledEventId ||
          (invalidation.attempt !== undefined && snapshot.attempt !== invalidation.attempt)) continue;
        const isInvalidated = invalidation.includeQueued
          ? snapshot.state === 'queued' || snapshot.state === 'leased'
          : snapshot.state === 'leased' && snapshot.startedEventId === invalidation.startedEventId;
        if (!isInvalidated) continue;
        addSnapshot(completedMatchingTaskSnapshot(snapshot));
        invalidatedSnapshotIds.add(snapshot.id);
      }
    }

    return { deleteTasks: [...deleteTasks.values()], matchingTaskSnapshots: [...snapshots.values()] };
  }

  private async prepareActivityPauseMutation(
    pause: ActivityPauseRecord,
    workflowRuleApplicationUpdates: NonNullable<WorkflowTaskCompletionMutation['workflowRuleApplicationUpdates']> = [],
    deferActivityTimeouts = pause.paused,
  ): Promise<{ deleteTasks: CassandraHistoryTask[]; statements: CassandraStatement[] }> {
    const key: WorkflowKey = {
      namespaceId: pause.namespaceId,
      workflowId: pause.workflowId,
      runId: pause.runId,
    };
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const deleteTasks = new Map<string, CassandraHistoryTask>();
    const statements: CassandraStatement[] = [];
    const previous = await this.activityMetadata.getActivityPause(key, pause.scheduledEventId);
    const applications = new Map<string, { ruleId: string; generation?: string }>();
    for (const application of [
      ...(previous?.appliedWorkflowRuleApplications ?? []),
      ...(pause.appliedWorkflowRuleApplications ?? []),
      ...workflowRuleApplicationUpdates.map(({ ruleId, generation }) => ({
        ruleId,
        ...(generation ? { generation } : {}),
      })),
    ]) applications.set(`${application.ruleId}\u0000${application.generation ?? ''}`, application);
    const pauseWithApplications: ActivityPauseRecord = {
      ...pause,
      appliedWorkflowRuleApplications: [...applications.values()],
    };
    if (pause.paused && deferActivityTimeouts) {
      const deferredAt = deferredActivityTimeoutAt(pause);
      if (!Number.isSafeInteger(deferredAt) || !Number.isFinite(new Date(deferredAt).getTime())) {
        throw new RangeError('Cassandra activity pause timeout deferral is outside the timestamp range');
      }
      const activityTimeouts = await this.historyTasks.getTasksForInvalidation(
        shardId, key, 'timeout', pause.scheduledEventId,
      );
      const replacements: CassandraHistoryTaskInput[] = [];
      for (const task of activityTimeouts) {
        const decoded = task.encoding === 'proto3' ? decodeCassandraHistoryTimerTask(task.payload) : undefined;
        if (!decoded || decoded.kind !== 'timeout' || !decoded.timeoutType?.startsWith('activity-')) continue;
        const lookup = task.lookup;
        if (!lookup || lookup.taskKind !== 'timeout' || lookup.scheduledEventId !== pause.scheduledEventId) {
          throw new TypeError('Cassandra activity timeout lookup does not match its pause record');
        }
        const deferredTask: NewTask = {
          ...key,
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId: lookup.scheduledEventId,
          triggerEventId: decoded.eventId,
          triggerAttempt: decoded.scheduleAttempt,
          attempt: lookup.attempt ?? decoded.scheduleAttempt,
          timeoutType: decoded.timeoutType,
          availableAt: deferredAt,
        };
        deleteTasks.set(`${task.kind}:${task.rowType}:${task.visibilityTimeMs}:${task.taskId}`, task);
        replacements.push(encodeCassandraWorkflowStartTask(deferredTask, task.taskId, decoded.version, deferredAt));
      }
      statements.push(...cassandraHistoryTaskStatements(shardId, replacements));
    }
    statements.push(await this.activityMetadata.activityPauseStatement(pauseWithApplications));
    return { deleteTasks: [...deleteTasks.values()], statements };
  }

  private async prepareActivityPauseCompletionMutation(
    key: WorkflowKey,
    mutation: WorkflowTaskCompletionMutation | undefined,
  ): Promise<{ deleteTasks: CassandraHistoryTask[]; statements: CassandraStatement[] } | undefined> {
    const applications = mutation?.workflowRuleApplicationUpdates ?? [];
    let pause = mutation?.activityPauseUpdate;
    if (!pause && applications.length > 0) {
      const scheduledEventId = applications[0]!.scheduledEventId;
      if (applications.some(application => application.scheduledEventId !== scheduledEventId)) {
        throw new TypeError('Cassandra workflow rule applications must target the same Activity');
      }
      pause = await this.activityMetadata.getActivityPause(key, scheduledEventId);
      if (!pause) throw new TypeError('Cassandra workflow rule applications require an Activity pause record');
    }
    if (!pause) return undefined;
    if (pause.namespaceId !== key.namespaceId || pause.workflowId !== key.workflowId || pause.runId !== key.runId ||
      applications.some(application => application.scheduledEventId !== pause!.scheduledEventId)) {
      throw new TypeError('Cassandra Activity pause mutation does not match its workflow rule applications');
    }
    return this.prepareActivityPauseMutation(pause, applications, Boolean(mutation?.activityPauseUpdate));
  }

  completeTask(taskToken: string): Promise<void> {
    return this.taskLifecycle.completeTask(taskToken);
  }

  getTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getTaskByToken(taskToken);
  }

  getNexusTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    return this.taskLifecycle.getNexusTaskByToken(taskToken);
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
    outcome: {
      success: boolean;
      permanentFailure?: boolean;
      retryAt?: number;
      failure?: Record<string, unknown>;
    },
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

  getTaskState(
    key: WorkflowKey,
    scheduledEventId: number,
    kind: NewTask['kind'],
    timeoutType?: NewTask['timeoutType'],
  ): Promise<TaskStateRecord | undefined> {
    return this.taskLifecycle.getTaskState(key, scheduledEventId, kind, timeoutType);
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

  startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined> {
    return this.taskLifecycle.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent);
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

  appendSignalHistory(
    key: WorkflowKey,
    expectedNextEventId: number,
    events: Uint8Array[],
    newTasks: NewTask[] = [],
    status?: WorkflowStatus,
    requestDeduplication?: WorkflowRequestDeduplication,
    invalidateTasks?: TaskInvalidations,
    mutation?: WorkflowSignalAppendMutation,
  ): Promise<WorkflowSignalAppendResult> {
    if (!Number.isSafeInteger(expectedNextEventId) || expectedNextEventId < 1) {
      throw new RangeError('Expected workflow next event ID must be a positive safe integer');
    }
    return this.withWorkflowWriteLock(key, async () => {
      const bufferEvents = !mutation?.workflowUpdateCallbacksCloseEvent && events.length > 0 &&
        (status === undefined || status === 'running' || status === 'paused') &&
        !workflowHistoryClosesExecution(events) &&
        (Boolean((await this.getWorkflow(key))?.transientWorkflowTask) ||
          workflowTaskHistoryState(await this.historyReads.listHistory(key)) === 'started');
      if (requestDeduplication && await this.activityMetadata.hasActivityExecutionRequest(
        key, requestDeduplication.requestType, requestDeduplication.requestId,
      )) return 'duplicate';
      if (mutation?.expectedStateTransitionCount !== undefined) {
        const expected = mutation.expectedStateTransitionCount;
        if (!Number.isSafeInteger(expected) || expected < 0) {
          throw new RangeError('Expected workflow state transition count must be a non-negative safe integer');
        }
        const workflow = await this.getWorkflow(key);
        if (!workflow) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
        if ((workflow.stateTransitionCount ?? 0) !== expected) return 'retry';
      }
      if (mutation?.expectedActivityExecutionOptionsData !== undefined) {
        const expected = mutation.expectedActivityExecutionOptionsData;
        if (expected !== null && !(expected instanceof Uint8Array)) {
          throw new TypeError('Expected Activity execution options must be a byte array or null');
        }
        const actual = await this.activityMetadata.getActivityExecutionOptions(key);
        if (expected === null ? actual !== undefined : !actual ||
          Buffer.compare(Buffer.from(actual), Buffer.from(expected)) !== 0) return 'retry';
      }
      if (mutation?.expectedScheduledActivityOptionsData) {
        const { scheduledEventId, optionsData: expected } = mutation.expectedScheduledActivityOptionsData;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1 ||
          expected !== null && !(expected instanceof Uint8Array)) {
          throw new TypeError('Expected scheduled Activity options are invalid');
        }
        const actual = await this.activityMetadata.getScheduledActivityOptions(key, scheduledEventId);
        if (expected === null ? actual !== undefined : !actual ||
          Buffer.compare(Buffer.from(actual), Buffer.from(expected)) !== 0) return 'retry';
      }
      const invalidations = invalidateTasks === undefined
        ? [] : Array.isArray(invalidateTasks) ? [...invalidateTasks] : [invalidateTasks];
      if (mutation?.replaceActivityTimeoutsForScheduledEventId !== undefined) {
        const scheduledEventId = mutation.replaceActivityTimeoutsForScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity timeout replacement event ID must be a positive safe integer');
        }
        invalidations.push({ kind: 'timeout', scheduledEventId, includeQueued: true });
      }
      if (mutation?.replaceActivityTasksForScheduledEventId !== undefined) {
        const scheduledEventId = mutation.replaceActivityTasksForScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity task replacement event ID must be a positive safe integer');
        }
        invalidations.push({ kind: 'activity', scheduledEventId, includeQueued: true });
      }
      if (mutation?.replaceWorkflowStartDelayTask) {
        invalidations.push({
          kind: 'timeout', scheduledEventId: 1, timeoutType: 'workflow-start-delay', includeQueued: true,
        });
      }
      const invalidationMutations = await this.prepareTaskInvalidationMutations(key, invalidations);
      const matchingTaskSnapshots = [...invalidationMutations.matchingTaskSnapshots];
      const activityPauseMutation = await this.prepareActivityPauseCompletionMutation(key, mutation);
      if (mutation?.queuedActivityTaskUpdate) {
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
          throw new RangeError('Cassandra Activity task update fields are invalid');
        }
        const listSnapshots = this.matchingTaskStartReader?.listWorkflowTaskSnapshots;
        if (!listSnapshots) throw new Error('Cassandra Activity task updates require a Matching task snapshot reader');
        const snapshots = await listSnapshots.call(this.matchingTaskStartReader, key);
        for (const snapshot of snapshots) {
          if (snapshot.kind !== 'activity' || snapshot.scheduledEventId !== update.scheduledEventId || snapshot.state !== 'queued') {
            continue;
          }
          matchingTaskSnapshots.push(reviseMatchingTaskSnapshot(snapshot, {
            ...(update.taskQueue === undefined ? {} : { taskQueue: update.taskQueue }),
            ...(update.availableAt === undefined ? {} : { availableAt: update.availableAt }),
            ...(update.attempt === undefined ? {} : { attempt: update.attempt }),
            ...(update.priority === undefined ? {} : {
              priorityKey: update.priority.priorityKey,
              fairnessKey: update.priority.fairnessKey,
              fairnessWeight: update.priority.fairnessWeight,
            }),
          }));
        }
      }
      const additionalStatements: CassandraStatement[] = [];
      if (requestDeduplication) additionalStatements.push(this.activityMetadata.activityExecutionRequestUpsertStatement(
        key, requestDeduplication.requestType, requestDeduplication.requestId,
      ));
      additionalStatements.push(...(activityPauseMutation?.statements ?? []));
      if (mutation?.clearActivityExecutionRequestData) {
        additionalStatements.push(this.activityMetadata.clearActivityExecutionRequestDataStatement(
          key,
          mutation.clearActivityExecutionRequestData.requestType,
          mutation.clearActivityExecutionRequestData.requestId,
        ));
      }
      if (mutation?.activityHeartbeatUpdate) {
        const update = mutation.activityHeartbeatUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1 ||
          !(update.details instanceof Uint8Array) || !Number.isSafeInteger(update.updatedAt) || update.updatedAt < 0) {
          throw new TypeError('Activity heartbeat update is invalid');
        }
        const previous = await this.activityMetadata.getActivityHeartbeat(key, update.scheduledEventId);
        additionalStatements.push(this.activityMetadata.activityHeartbeatStatement(key, update.scheduledEventId, {
          details: update.details,
          updatedAt: update.updatedAt,
          count: previous?.count ?? 0,
        }));
      }
      if (mutation?.clearActivityHeartbeatScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearActivityHeartbeatScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity heartbeat clear event ID must be a positive safe integer');
        }
        additionalStatements.push(this.activityMetadata.clearActivityHeartbeatStatement(key, scheduledEventId));
      }
      if (mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearScheduledActivityOptionsScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options clear event ID must be a positive safe integer');
        }
        additionalStatements.push(this.activityMetadata.clearScheduledActivityOptionsStatement(key, scheduledEventId));
      }
      if (mutation?.activityExecutionOptionsUpdate !== undefined) {
        const optionsData = mutation.activityExecutionOptionsUpdate;
        additionalStatements.push(optionsData === null
          ? this.activityMetadata.clearActivityExecutionOptionsStatement(key)
          : this.activityMetadata.activityExecutionOptionsStatement(key, optionsData));
      }
      if (mutation?.scheduledActivityOptionsUpdate) {
        const update = mutation.scheduledActivityOptionsUpdate;
        if (!Number.isSafeInteger(update.scheduledEventId) || update.scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options event ID must be a positive safe integer');
        }
        additionalStatements.push(update.optionsData === null
          ? this.activityMetadata.clearScheduledActivityOptionsStatement(key, update.scheduledEventId)
          : this.activityMetadata.scheduledActivityOptionsStatement(key, update.scheduledEventId, update.optionsData));
      }
      for (const update of mutation?.activityExecutionRequestDataUpdates ?? []) {
        additionalStatements.push(this.activityMetadata.activityExecutionRequestDataStatement(
          key, update.requestType, update.requestId, update.requestData,
        ));
      }
      const mutableStateUpdate: CassandraWorkflowHistoryMutableStateUpdate = {
        ...(bufferEvents ? { bufferedWorkflowEventsAppend: events } : {}),
        ...(mutation?.activityExecutionStateClearScheduledEventId === undefined ? {} : {
          activityExecutionStateClearScheduledEventId: mutation.activityExecutionStateClearScheduledEventId,
        }),
        ...(additionalStatements.length ? { additionalStatements } : {}),
      };
      return this.appendWorkflowHistory(
        key,
        bufferEvents ? [] : events,
        newTasks,
        status,
        BigInt(expectedNextEventId),
        [...invalidationMutations.deleteTasks, ...(activityPauseMutation?.deleteTasks ?? [])],
        matchingTaskSnapshots,
        mutation?.activityExecutionStateUpdate,
        Object.keys(mutableStateUpdate).length ? mutableStateUpdate : undefined,
        mutation?.workflowUpdateCallbacksCloseEvent,
      );
    });
  }

  private async appendWorkflowHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    requestedStatus?: WorkflowStatus,
    expectedNextEventId?: bigint,
    deleteTasks: CassandraHistoryTask[] = [],
    matchingTaskSnapshots: readonly MatchingTaskSnapshot[] = [],
    activityExecutionStateUpdate?: ActivityExecutionStateRecord | null,
    mutableStateUpdate?: CassandraWorkflowHistoryMutableStateUpdate,
    workflowUpdateCallbacksCloseEvent?: { eventId: number; eventTime: number },
  ): Promise<WorkflowSignalAppendResult> {
    if (events.length === 0 && newTasks.length === 0 && requestedStatus === undefined &&
      expectedNextEventId === undefined && deleteTasks.length === 0 && matchingTaskSnapshots.length === 0 &&
      activityExecutionStateUpdate === undefined && mutableStateUpdate === undefined) return 'appended';
    await this.namespaces.assertNamespaceCanProgress(key.namespaceId);
    const namespace = await this.namespaces.getNamespaceById(key.namespaceId);
    if (!namespace) throw new Error(`Namespace ${key.namespaceId} was not found`);
    const namespaceVersion = BigInt(namespace.isGlobalNamespace ? namespace.failoverVersion : 0);
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const rangeId = await this.requiredOwnedShardRangeId(shardId);
    const executionKey = { ...key, shardId };
    const execution = await this.executions.getWorkflowExecution(executionKey);
    if (!execution) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
    const decodedRecord = await this.executions.getWorkflowRecord(executionKey);
    if (!decodedRecord) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
    const condition = mutableStateUpdate?.activityCondition;
    if (condition && needsActivityStateCheck(condition, decodedRecord.nextEventId, decodedRecord.stateTransitionCount)) {
      for (const [id, expected] of condition.attempts ?? []) {
        const state = getCassandraActivityExecutionState(execution.maps, key, id);
        const token = state && await this.activityMetadata.getActivityTaskToken(key, id);
        assertActivityAttempt(decodedRecord.nextEventId, id, expected, state && token ? { ...state, workerTaskToken: token } : state);
      }
    }
    if (isWorkflowTaskBufferableHistoryBatch(events) &&
      (requestedStatus === undefined || requestedStatus === 'running' || requestedStatus === 'paused') &&
      (decodedRecord.transientWorkflowTask || workflowTaskHistoryState(await this.historyReads.listHistory(key)) === 'started')) {
      assertBufferedHistoryPosition(events, decodedRecord.nextEventId);
      mutableStateUpdate = {
        ...mutableStateUpdate,
        bufferedWorkflowEventsAppend: [...(mutableStateUpdate?.bufferedWorkflowEventsAppend ?? []), ...events],
      };
      events = [];
    }
    if (mutableStateUpdate?.expectedBufferedWorkflowEvents !== undefined) {
      const currentBufferedWorkflowEvents = this.bufferedWorkflowEventsFromBatches(execution.maps.bufferedEvents);
      if (!byteArrayListsEqual(mutableStateUpdate.expectedBufferedWorkflowEvents, currentBufferedWorkflowEvents)) {
        throw new WorkflowBufferedEventsConflictError(
          mutableStateUpdate.expectedBufferedWorkflowEvents.length, currentBufferedWorkflowEvents.length,
        );
      }
    }
    if (expectedNextEventId !== undefined && BigInt(decodedRecord.nextEventId) !== expectedNextEventId) return 'retry';

    const versionHistories = readCassandraWorkflowVersionHistories({
      ...execution,
      workflowLastWriteVersion: 0n,
      workflowState: 0,
    });
    const currentHistory = versionHistories?.histories[versionHistories.currentVersionHistoryIndex];
    if (!currentHistory) throw new Error(`Cassandra workflow ${key.workflowId} has no active History version branch`);
    const lastHistoryItem = currentHistory.items.at(-1);
    if (!lastHistoryItem) throw new Error(`Cassandra workflow ${key.workflowId} has an empty History version branch`);
    const previousWorkflowVersion = lastHistoryItem.version;
    const currentEventVersion = namespace.isGlobalNamespace ? namespaceVersion : previousWorkflowVersion;

    const currentExecution = await this.executions.getCurrentExecution({
      namespaceId: key.namespaceId,
      workflowId: key.workflowId,
      shardId,
    });
    const isCurrentExecution = currentExecution?.runId === key.runId;
    if (isCurrentExecution && currentExecution.workflowLastWriteVersion !== previousWorkflowVersion) {
      throw new Error(`Cassandra workflow ${key.workflowId} current execution version does not match its History`);
    }
    let successorRequest = mutableStateUpdate?.successorWorkflow
      ? currentExecution?.runId === key.runId
        ? await this.successorWorkflowExecutionRequest(
          mutableStateUpdate.successorWorkflow,
          key,
          currentExecution,
          shardId,
          rangeId,
        )
        : (() => { throw new Error('Cassandra Continue-As-New requires the completing workflow run to remain current'); })()
      : undefined;

    let expectedEventId = execution.nextEventId;
    let previousEventTime = 0;
    if (events.length > 0) {
      const previousEventId = safeHistoryTaskNumber(execution.nextEventId - 1n, 'previous event ID');
      const previousEventData = await this.historyReads.getHistoryEvent(key, previousEventId);
      if (!previousEventData) throw new Error(`Cassandra workflow ${key.workflowId} is missing its previous History event`);
      previousEventTime = historyEventTimeMilliseconds(
        temporal.api.history.v1.HistoryEvent.decode(previousEventData),
      );
    }
    const eventVersions = new Map<number, bigint>();
    let latestWorkflowVersion = previousWorkflowVersion;
    let normalizedEvents: Uint8Array[] = events.map(eventData => {
      if (!(eventData instanceof Uint8Array)) throw new TypeError('Cassandra workflow History events must be byte arrays');
      const event = temporal.api.history.v1.HistoryEvent.decode(eventData);
      const eventId = cassandraInt64(event.eventId, 'workflow History event ID');
      if (eventId !== expectedEventId) {
        throw new WorkflowHistoryConflictError(
          safeHistoryTaskNumber(expectedEventId, 'expected event ID'),
          safeHistoryTaskNumber(eventId, 'actual event ID'),
        );
      }
      const version = currentEventVersion;
      if (version < latestWorkflowVersion) throw new RangeError('Workflow History event versions cannot move backward');
      latestWorkflowVersion = version;
      const safeEventId = safeHistoryTaskNumber(eventId, 'event ID');
      eventVersions.set(safeEventId, version);
      expectedEventId += 1n;
      const eventTime = historyEventTimeMilliseconds(event);
      if (!Number.isSafeInteger(eventTime)) throw new RangeError('Workflow History event time exceeds safe integer milliseconds');
      const eventNeedsTimeNormalization = eventTime < previousEventTime;
      previousEventTime = Math.max(previousEventTime, eventTime);
      if (cassandraInt64(event.version, 'workflow History event version') === version && !eventNeedsTimeNormalization) {
        return Uint8Array.from(eventData);
      }
      return new Uint8Array(temporal.api.history.v1.HistoryEvent.encode({
        ...event,
        version: version.toString(),
        ...(eventNeedsTimeNormalization ? {
          eventTime: timestamp(previousEventTime) as unknown as NonNullable<typeof event.eventTime>,
        } : {}),
      } as unknown as Parameters<typeof temporal.api.history.v1.HistoryEvent.encode>[0]).finish());
    });

    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const workflowIsOpen = decodedRecord.status === 'running' || decodedRecord.status === 'paused';
    const transactionRemainsOpen = requestedStatus === undefined || requestedStatus === 'running' || requestedStatus === 'paused';
    const hasTerminalEvent = normalizedEvents.some(eventData =>
      terminalWorkflowStatus(temporal.api.history.v1.HistoryEvent.decode(eventData).eventType) !== undefined);
    if (workflowIsOpen && transactionRemainsOpen && !hasTerminalEvent && normalizedEvents.length > 0) {
      const namespaceName = (await this.namespaces.getNamespaceById(key.namespaceId))?.name ?? key.namespaceId;
      const limits = this.workflowHistoryLimitsProvider(namespaceName);
      const appendedSizeBytes = normalizedEvents.reduce((size, eventData) => size + eventData.byteLength, 0);
      const projectedSizeBytes = safeHistoryTaskNumber(
        BigInt(decodedRecord.historySizeBytes ?? 0) + BigInt(appendedSizeBytes),
        'projected workflow history size',
      );
      const projectedCount = safeHistoryTaskNumber(
        execution.nextEventId + BigInt(normalizedEvents.length) - 1n,
        'projected workflow history count',
      );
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
        normalizedEvents = [withHistoryEventVersion(historyEvent(
          safeHistoryTaskNumber(execution.nextEventId, 'workflow history termination event ID'),
          temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
          'workflowExecutionTerminatedEventAttributes',
          { reason: historyLimitExceeded.message, identity: 'history-service', cause: 0 },
          Math.max(Date.now(), previousEventTime),
        ), currentEventVersion)];
        eventVersions.clear();
        latestWorkflowVersion = currentEventVersion;
        eventVersions.set(safeHistoryTaskNumber(execution.nextEventId, 'workflow history termination event ID'), currentEventVersion);
        expectedEventId = execution.nextEventId + 1n;
        successorRequest = undefined;
      }
    }

    const inferredStatus = normalizedEvents.reduce<WorkflowStatus | undefined>((found, eventData) =>
      terminalWorkflowStatus(temporal.api.history.v1.HistoryEvent.decode(eventData).eventType) ?? found, undefined);
    const effectiveStatus = historyLimitExceeded ? 'terminated' : requestedStatus ?? inferredStatus ?? decodedRecord.status;
    // A History limit termination replaces the append, so none of its tasks apply; the close adds the tasks every
    // termination carries: the parent's child-close notification and the children's parent close policies
    // (worker-command tasks are added below for every terminal append).
    let effectiveNewTasks = historyLimitExceeded
      ? workflowCloseRelationTasks(key, await this.historyReads.listHistory(key))
      : newTasks;
    const effectiveMutableStateUpdate = historyLimitExceeded && mutableStateUpdate ? {
      ...(mutableStateUpdate.stickyTaskQueueUpdate === undefined ? {} : {
        stickyTaskQueueUpdate: mutableStateUpdate.stickyTaskQueueUpdate,
      }),
      ...(mutableStateUpdate.additionalStatements === undefined ? {} : {
        additionalStatements: mutableStateUpdate.additionalStatements,
      }),
      ...(mutableStateUpdate.activityExecutionStateClearScheduledEventId === undefined ? {} : {
        activityExecutionStateClearScheduledEventId: mutableStateUpdate.activityExecutionStateClearScheduledEventId,
      }),
      ...(mutableStateUpdate.activityExecutionStateClearScheduledEventIds === undefined ? {} : {
        activityExecutionStateClearScheduledEventIds: mutableStateUpdate.activityExecutionStateClearScheduledEventIds,
      }),
      ...(mutableStateUpdate.workflowTaskHeartbeatStartedAt === undefined ? {} : {
        workflowTaskHeartbeatStartedAt: mutableStateUpdate.workflowTaskHeartbeatStartedAt,
      }),
      ...(mutableStateUpdate.taskLeaseCompletion === undefined ? {} : {
        taskLeaseCompletion: mutableStateUpdate.taskLeaseCompletion,
      }),
      ...(mutableStateUpdate.bufferedWorkflowEventsAppend === undefined ? {} : {
        bufferedWorkflowEventsAppend: mutableStateUpdate.bufferedWorkflowEventsAppend,
      }),
      ...(mutableStateUpdate.expectedBufferedWorkflowEvents === undefined ? {} : {
        expectedBufferedWorkflowEvents: mutableStateUpdate.expectedBufferedWorkflowEvents,
      }),
      ...(mutableStateUpdate.clearBufferedWorkflowEvents === undefined ? {} : {
        clearBufferedWorkflowEvents: mutableStateUpdate.clearBufferedWorkflowEvents,
      }),
    } satisfies CassandraWorkflowHistoryMutableStateUpdate : mutableStateUpdate;
    const effectiveActivityExecutionStateUpdate = historyLimitExceeded && activityExecutionStateUpdate !== null
      ? undefined : activityExecutionStateUpdate;
    const isTerminal = effectiveStatus !== 'running' && effectiveStatus !== 'paused';
    const completedActivityEventIds = completedActivityScheduledEventIds(normalizedEvents);
    const activityStatesToRetain = new Map<number, ActivityExecutionStateRecord>();
    const retainedActivityState = (
      activityState: ActivityExecutionStateRecord | undefined,
    ): ActivityExecutionStateRecord | undefined => {
      if (!activityState || !(activityState.eagerExecutionAccepted || activityState.startedByPrincipal ||
        activityState.closedByPrincipal || activityState.lastWorkerPrincipal)) return undefined;
      return {
        ...key,
        scheduledEventId: activityState.scheduledEventId,
        attempt: activityState.attempt,
        state: 'scheduled',
        ...(activityState.eagerExecutionAccepted ? { eagerExecutionAccepted: true } : {}),
        ...(activityState.startedByPrincipal ? { startedByPrincipal: activityState.startedByPrincipal } : {}),
        ...(activityState.closedByPrincipal ? { closedByPrincipal: activityState.closedByPrincipal } : {}),
        ...(activityState.lastWorkerPrincipal ? { lastWorkerPrincipal: activityState.lastWorkerPrincipal } : {}),
      };
    };
    if (isTerminal) {
      for (const activityStateKey of execution.maps.activities.values.keys()) {
        const scheduledEventId = safeHistoryTaskNumber(activityStateKey, 'ActivityInfo scheduled event ID');
        const retainedState = retainedActivityState(
          getCassandraActivityExecutionState(execution.maps, key, scheduledEventId),
        );
        if (retainedState) activityStatesToRetain.set(scheduledEventId, retainedState);
      }
    }
    const updatedActivityState = retainedActivityState(effectiveActivityExecutionStateUpdate ?? undefined);
    if (updatedActivityState) {
      activityStatesToRetain.set(updatedActivityState.scheduledEventId, updatedActivityState);
    }
    if (effectiveActivityExecutionStateUpdate === null) {
      const scheduledEventId = effectiveMutableStateUpdate?.activityExecutionStateClearScheduledEventId;
      if (Number.isSafeInteger(scheduledEventId) && scheduledEventId! > 0) {
        completedActivityEventIds.add(scheduledEventId!);
      }
    }
    for (const scheduledEventId of effectiveMutableStateUpdate?.activityExecutionStateClearScheduledEventIds ?? []) {
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new TypeError('Cassandra ActivityInfo clear requires positive scheduled event IDs');
      }
      completedActivityEventIds.add(scheduledEventId);
    }
    const effectiveDeleteTasks = new Map<string, CassandraHistoryTask>();
    for (const task of deleteTasks) {
      effectiveDeleteTasks.set(`${task.kind}:${task.rowType}:${task.visibilityTimeMs}:${task.taskId}`, task);
    }
    const effectiveMatchingTaskSnapshots = new Map<string, MatchingTaskSnapshot>();
    for (const snapshot of matchingTaskSnapshots) effectiveMatchingTaskSnapshots.set(snapshot.id, snapshot);
    const stickyTaskQueueUpdate = effectiveMutableStateUpdate?.stickyTaskQueueUpdate;
    if (stickyTaskQueueUpdate !== undefined && !isTerminal) {
      const targetTaskQueue = stickyTaskQueueUpdate?.taskQueue || '';
      const sessionActivityScheduledEventIds = new Set<number>();
      for (const scheduledEventId of stickyTaskQueueUpdate?.sessionActivityScheduledEventIds ?? []) {
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Cassandra sticky session Activity scheduled event ID must be positive');
        }
        sessionActivityScheduledEventIds.add(scheduledEventId);
      }
      const listSnapshots = this.matchingTaskStartReader?.listWorkflowTaskSnapshots;
      if (!listSnapshots) {
        throw new Error('Cassandra sticky task queue updates require a Matching task snapshot reader');
      }
      const currentSnapshots = await listSnapshots.call(this.matchingTaskStartReader, key);
      const now = Date.now();
      for (const current of currentSnapshots) {
        if (current.state !== 'queued') continue;
        let nextTaskQueue: string | undefined;
        let nextAvailableAt: number | undefined;
        if (current.kind === 'workflow') {
          if (targetTaskQueue) {
            nextTaskQueue = targetTaskQueue;
            nextAvailableAt = Math.min(current.availableAt ?? now, now);
          } else if (decodedRecord.stickyTaskQueue && current.taskQueue === decodedRecord.stickyTaskQueue) {
            nextTaskQueue = decodedRecord.taskQueue;
            nextAvailableAt = Math.min(current.availableAt ?? now, now);
          }
        } else if (targetTaskQueue && current.kind === 'activity' &&
          sessionActivityScheduledEventIds.has(current.scheduledEventId)) {
          nextTaskQueue = targetTaskQueue;
        }
        if (nextTaskQueue === undefined || nextTaskQueue === current.taskQueue &&
          nextAvailableAt === current.availableAt) continue;
        const revised = reviseMatchingTaskSnapshot(current, {
          taskQueue: nextTaskQueue,
          ...(nextAvailableAt === undefined ? {} : { availableAt: nextAvailableAt }),
        });
        const existing = effectiveMatchingTaskSnapshots.get(revised.id);
        if (!existing || existing.revision < revised.revision) {
          effectiveMatchingTaskSnapshots.set(revised.id, revised);
        }
      }
      effectiveNewTasks = effectiveNewTasks.map(task => {
        if (task.kind === 'workflow') {
          return {
            ...task,
            taskQueue: targetTaskQueue || decodedRecord.taskQueue,
            availableAt: Math.min(task.availableAt ?? now, now),
          };
        }
        if (targetTaskQueue && task.kind === 'activity' &&
          sessionActivityScheduledEventIds.has(task.scheduledEventId)) {
          return { ...task, taskQueue: targetTaskQueue };
        }
        return task;
      });
      const currentHistoryTasks = await this.historyTasks.getTasksForWorkflow(shardId, key);
      for (const task of currentHistoryTasks) {
        if (task.kind !== 'timer') continue;
        const timerTask = decodeCassandraHistoryTimerTask(task.payload);
        if (timerTask?.timeoutType !== 'workflow-sticky-schedule-to-start') continue;
        effectiveDeleteTasks.set(`${task.kind}:${task.rowType}:${task.visibilityTimeMs}:${task.taskId}`, task);
      }
    }
    let terminalActivityTaskTokens = new Map<number, string>();
    if (isTerminal) {
      const terminalTaskExemptions = new Set<TaskKind>(['child-close', 'parent-close', 'worker-command']);
      const currentHistoryTasks = await this.historyTasks.getTasksForWorkflow(shardId, key);
      const existingWorkerCommandEventIds = new Set(effectiveNewTasks
        .filter(task => task.kind === 'worker-command')
        .map(task => task.scheduledEventId));
      for (const task of currentHistoryTasks) {
        const taskKind = task.lookup?.taskKind;
        const scheduledEventId = task.lookup?.scheduledEventId;
        if (taskKind === 'worker-command' && task.lookup?.taskQueue && task.lookup.workerCommandTaskToken &&
          Number.isSafeInteger(scheduledEventId) && scheduledEventId! > 0) {
          existingWorkerCommandEventIds.add(scheduledEventId!);
        }
        if (taskKind && !terminalTaskExemptions.has(taskKind)) {
          effectiveDeleteTasks.set(`${task.kind}:${task.rowType}:${task.visibilityTimeMs}:${task.taskId}`, task);
        }
      }
      terminalActivityTaskTokens = await this.activityMetadata.listActivityTaskTokens(key);
      if (effectiveActivityExecutionStateUpdate?.workerTaskToken) {
        terminalActivityTaskTokens.set(
          effectiveActivityExecutionStateUpdate.scheduledEventId,
          effectiveActivityExecutionStateUpdate.workerTaskToken,
        );
      }
      const activityScheduledEventIds = new Set([...execution.maps.activities.values.keys()].map(scheduledEventId =>
        safeHistoryTaskNumber(scheduledEventId, 'ActivityInfo scheduled event ID')));
      if (effectiveActivityExecutionStateUpdate) {
        activityScheduledEventIds.add(effectiveActivityExecutionStateUpdate.scheduledEventId);
      }
      for (const eventId of activityScheduledEventIds) {
        if (completedActivityEventIds.has(eventId) || existingWorkerCommandEventIds.has(eventId)) continue;
        const activityState = effectiveActivityExecutionStateUpdate?.scheduledEventId === eventId
          ? effectiveActivityExecutionStateUpdate
          : getCassandraActivityExecutionState(execution.maps, key, eventId);
        const workerTaskToken = terminalActivityTaskTokens.get(eventId);
        if (activityState?.state !== 'started' || !activityState.workerControlTaskQueue || !workerTaskToken) continue;
        effectiveNewTasks.push({
          ...key,
          kind: 'worker-command',
          taskQueue: activityState.workerControlTaskQueue,
          scheduledEventId: eventId,
          workerCommandTaskToken: workerTaskToken,
        });
      }
      const listSnapshots = this.matchingTaskStartReader?.listWorkflowTaskSnapshots;
      if (listSnapshots) {
        const currentSnapshots = await listSnapshots.call(this.matchingTaskStartReader, key);
        for (const current of currentSnapshots) {
          if (current.state !== 'queued' && current.state !== 'leased') continue;
          const completed = completedMatchingTaskSnapshot(current);
          const existing = effectiveMatchingTaskSnapshots.get(completed.id);
          if (!existing || existing.revision < completed.revision) {
            effectiveMatchingTaskSnapshots.set(completed.id, completed);
          }
        }
      }
    }
    const activityTaskTokenStatements = new Map<number, CassandraStatement>();
    if (effectiveActivityExecutionStateUpdate) {
      activityTaskTokenStatements.set(
        effectiveActivityExecutionStateUpdate.scheduledEventId,
        this.activityMetadata.activityTaskTokenStatement(
          key,
          effectiveActivityExecutionStateUpdate.scheduledEventId,
          effectiveActivityExecutionStateUpdate.workerTaskToken,
        ),
      );
    } else if (effectiveActivityExecutionStateUpdate === null) {
      const scheduledEventId = effectiveMutableStateUpdate?.activityExecutionStateClearScheduledEventId;
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId! < 1) {
        throw new TypeError('Cassandra ActivityInfo clear requires a positive scheduled event ID');
      }
      activityTaskTokenStatements.set(
        scheduledEventId!,
        this.activityMetadata.clearActivityTaskTokenStatement(key, scheduledEventId!),
      );
    }
    for (const scheduledEventId of completedActivityEventIds) {
      activityTaskTokenStatements.set(
        scheduledEventId,
        this.activityMetadata.clearActivityTaskTokenStatement(key, scheduledEventId),
      );
    }
    if (isTerminal) {
      for (const scheduledEventId of execution.maps.activities.values.keys()) {
        activityTaskTokenStatements.set(
          safeHistoryTaskNumber(scheduledEventId, 'ActivityInfo scheduled event ID'),
          this.activityMetadata.clearActivityTaskTokenStatement(
            key, safeHistoryTaskNumber(scheduledEventId, 'ActivityInfo scheduled event ID'),
          ),
        );
      }
      for (const scheduledEventId of terminalActivityTaskTokens.keys()) {
        activityTaskTokenStatements.set(
          scheduledEventId,
          this.activityMetadata.clearActivityTaskTokenStatement(key, scheduledEventId),
        );
      }
      if (effectiveActivityExecutionStateUpdate) {
        activityTaskTokenStatements.set(
          effectiveActivityExecutionStateUpdate.scheduledEventId,
          this.activityMetadata.clearActivityTaskTokenStatement(
            key, effectiveActivityExecutionStateUpdate.scheduledEventId,
          ),
        );
      }
    }
    const finalEventTime = normalizedEvents.length > 0
      ? historyEventTimeMilliseconds(temporal.api.history.v1.HistoryEvent.decode(normalizedEvents.at(-1)!))
      : Date.now();
    const timeSkipping = workflowTimeSkippingState(normalizedEvents);
    const nextHistorySizeBytes = BigInt(decodedRecord.historySizeBytes ?? 0) +
      BigInt(normalizedEvents.reduce((size, eventData) => size + eventData.byteLength, 0));
    const nextStateTransitionCount = BigInt(decodedRecord.stateTransitionCount ?? 0) + 1n;
    const nextDatabaseRecordVersion = execution.databaseRecordVersion + 1n;
    const scheduledWorkflowTask = effectiveNewTasks.find(task => task.kind === 'workflow');
    const startedWorkflowTask = matchingTaskSnapshots.find(task =>
      task.kind === 'workflow' && task.state === 'leased' && task.startedEventId !== undefined);
    const workflowTaskCompleted = normalizedEvents.some(event =>
      historyEventType(event) === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED);
    // Keep the current attempt in History's mutable state while Matching's outbox catches up.
    const workflowTaskAttempt = scheduledWorkflowTask ? (scheduledWorkflowTask.attempt ?? 0) + 1
      : startedWorkflowTask ? startedWorkflowTask.attempt ?? 1
      : workflowTaskCompleted ? 1 : undefined;
    const snapshot = updateCassandraWorkflowRecordSnapshot({
      ...execution,
      workflowLastWriteVersion: previousWorkflowVersion,
      workflowState: currentExecution?.workflowState ?? (decodedRecord.status === 'running' || decodedRecord.status === 'paused' ? 2 : 3),
    }, {
      status: effectiveStatus,
      nextEventId: expectedEventId,
      databaseRecordVersion: nextDatabaseRecordVersion,
      workflowLastWriteVersion: latestWorkflowVersion,
      historySizeBytes: nextHistorySizeBytes,
      stateTransitionCount: nextStateTransitionCount,
      ...(workflowTaskAttempt === undefined ? {} : { workflowTaskAttempt }),
      ...(isTerminal ? { transientWorkflowTaskHistory: null } :
        effectiveMutableStateUpdate?.transientWorkflowTaskHistory === undefined ? {} : {
          transientWorkflowTaskHistory: effectiveMutableStateUpdate.transientWorkflowTaskHistory,
        }),
      ...(effectiveMutableStateUpdate?.stickyTaskQueueUpdate === undefined ? {} : {
        stickyTaskQueue: effectiveMutableStateUpdate.stickyTaskQueueUpdate?.taskQueue ?? '',
        stickyScheduleToStartTimeoutMs: effectiveMutableStateUpdate.stickyTaskQueueUpdate?.scheduleToStartTimeoutMs ?? 0,
      }),
      ...(effectiveMutableStateUpdate?.workflowTaskAttemptsSinceLastSuccess === undefined ? {} : {
        workflowTaskAttemptsSinceLastSuccess: effectiveMutableStateUpdate.workflowTaskAttemptsSinceLastSuccess,
      }),
      ...(isTerminal || effectiveMutableStateUpdate?.workflowTaskHeartbeatStartedAt !== undefined ? {
        workflowTaskHeartbeatStartedAt: isTerminal
          ? null
          : effectiveMutableStateUpdate?.workflowTaskHeartbeatStartedAt ?? null,
      } : {}),
      ...(effectiveMutableStateUpdate?.versioningRevisionNumber === undefined ? {} : {
        versioningRevisionNumber: effectiveMutableStateUpdate.versioningRevisionNumber,
      }),
      ...(effectiveMutableStateUpdate?.versioningTransition === undefined ? {} : {
        versioningTransition: effectiveMutableStateUpdate.versioningTransition,
      }),
      closeTime: isTerminal
        ? normalizedEvents.length > 0 ? finalEventTime : decodedRecord.closeTime ?? finalEventTime
        : null,
    });
    if (effectiveActivityExecutionStateUpdate && (
      effectiveActivityExecutionStateUpdate.namespaceId !== key.namespaceId ||
      effectiveActivityExecutionStateUpdate.workflowId !== key.workflowId ||
      effectiveActivityExecutionStateUpdate.runId !== key.runId
    )) {
      throw new TypeError('Cassandra ActivityInfo start state must belong to the workflow being updated');
    }
    let updatedSnapshot = snapshot;
    if (effectiveActivityExecutionStateUpdate) {
      updatedSnapshot = {
        ...snapshot,
        maps: setCassandraActivityExecutionState(snapshot.maps, effectiveActivityExecutionStateUpdate),
      };
    } else if (effectiveActivityExecutionStateUpdate === null) {
      const scheduledEventId = effectiveMutableStateUpdate?.activityExecutionStateClearScheduledEventId;
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId! < 1) {
        throw new TypeError('Cassandra ActivityInfo clear requires a positive scheduled event ID');
      }
      const activities = new Map(snapshot.maps.activities.values);
      activities.delete(BigInt(scheduledEventId!));
      updatedSnapshot = {
        ...snapshot,
        maps: { ...snapshot.maps, activities: { ...snapshot.maps.activities, values: activities } },
      };
    }
    if (completedActivityEventIds.size > 0) {
      const activities = new Map(updatedSnapshot.maps.activities.values);
      for (const scheduledEventId of completedActivityEventIds) activities.delete(BigInt(scheduledEventId));
      updatedSnapshot = {
        ...updatedSnapshot,
        maps: { ...updatedSnapshot.maps, activities: { ...updatedSnapshot.maps.activities, values: activities } },
      };
    }
    if (isTerminal || effectiveMutableStateUpdate?.clearBufferedWorkflowEvents ||
      effectiveMutableStateUpdate?.bufferedWorkflowEventsAppend?.length) {
      const bufferedEvents = isTerminal || effectiveMutableStateUpdate?.clearBufferedWorkflowEvents
        ? [] : [...updatedSnapshot.maps.bufferedEvents];
      const appended = isTerminal ? undefined : effectiveMutableStateUpdate?.bufferedWorkflowEventsAppend;
      if (appended?.length) {
        const eventData = appended.map(data => temporal.api.history.v1.HistoryEvent.decode(historyEventWithId(data, 0)));
        bufferedEvents.push({
          encoding_type: 'proto3',
          version: 1,
          data: temporal.api.history.v1.History.encode({ events: eventData }).finish(),
        });
      }
      updatedSnapshot = { ...updatedSnapshot, maps: { ...updatedSnapshot.maps, bufferedEvents } };
    }
    if (isTerminal) {
      let maps: typeof updatedSnapshot.maps = {
        ...updatedSnapshot.maps,
        activities: { ...updatedSnapshot.maps.activities, values: new Map<bigint, Uint8Array>() },
      };
      for (const activityState of activityStatesToRetain.values()) {
        maps = setCassandraActivityExecutionState(maps, activityState);
      }
      updatedSnapshot = { ...updatedSnapshot, maps };
    }

    const allocatedTasks: CassandraHistoryTaskInput[] = [];
    for (const task of effectiveNewTasks) {
      if (task.namespaceId !== key.namespaceId || task.workflowId !== key.workflowId || task.runId !== key.runId) {
        throw new TypeError('Cassandra History append tasks must belong to the workflow being updated');
      }
      const taskId = await this.taskIds.allocate(shardId, rangeId);
      const version = workflowVersionAtEvent(decodedRecord, task.scheduledEventId, eventVersions, latestWorkflowVersion);
      allocatedTasks.push(encodeCassandraWorkflowStartTask(task, taskId, version, Date.now()));
    }

    let updateHistoryNodes: CassandraHistoryNodeInput[] = [];
    if (normalizedEvents.length > 0) {
      const branchInfo = decodeCassandraHistoryBranchToken(currentHistory.branchToken);
      const previousPage = await this.executions.readHistoryBranch({
        branchToken: currentHistory.branchToken,
        minimumNodeId: 1n,
        maximumNodeId: execution.nextEventId,
        pageSize: 1,
        reverseOrder: true,
      });
      const previousNode = previousPage.nodes[0];
      if (!previousNode) throw new Error(`Cassandra workflow ${key.workflowId} has no prior History node`);
      const transactionId = await this.taskIds.allocate(shardId, rangeId);
      if (transactionId <= previousNode.transactionId) {
        throw new Error('Cassandra workflow History transaction ID did not advance');
      }
      updateHistoryNodes = [{
        treeId: branchInfo.treeId,
        branchId: branchInfo.branchId,
        nodeId: execution.nextEventId,
        previousTransactionId: previousNode.transactionId,
        transactionId,
        events: normalizedEvents,
      }];
    }

    const callbackEffects = await this.callbacks.callbackHistoryEffects(
      shardId,
      rangeId,
      key,
      decodedRecord.workflowType,
      normalizedEvents,
      workflowUpdateCallbacksCloseEvent,
    );
    const replicationStatements = await this.replicationOutbound.workflowReplicationOutboxStatements(
      key,
      shardId,
      rangeId,
      updatedSnapshot.databaseRecordVersion,
    );
    if (successorRequest && mutableStateUpdate?.successorWorkflow && callbackEffects.carried.length > 0) {
      const carryStatements = await this.callbacks.callbackCarryStatements(
        shardId,
        rangeId,
        mutableStateUpdate.successorWorkflow,
        callbackEffects.carried,
      );
      successorRequest = {
        ...successorRequest,
        mutableState: {
          ...successorRequest.mutableState,
          additionalStatements: [
            ...(successorRequest.mutableState.additionalStatements ?? []),
            ...carryStatements,
          ],
        },
      };
    }

    const taskLeaseCompletion = effectiveMutableStateUpdate?.taskLeaseCompletion;
    const taskLeaseDeleteStatements = [...effectiveDeleteTasks.values()].flatMap(task => {
      if (taskLeaseCompletion && task.shardId === taskLeaseCompletion.historyShardId &&
        task.taskId === taskLeaseCompletion.taskId && task.lookup?.namespaceId === taskLeaseCompletion.namespaceId &&
        task.lookup.workflowId === taskLeaseCompletion.workflowId && task.lookup.runId === taskLeaseCompletion.runId) {
        return [];
      }
      const statement = this.historyTaskLeases.deleteStatementForTask(task);
      return statement ? [statement] : [];
    });
    const admissionPlan = this.updateAdmissions.workflowUpdateAdmissionPlan(key, normalizedEvents);
    const additionalStatements = [
      this.workflowVisibility.outboxStatement(shardId, key, nextDatabaseRecordVersion),
      ...replicationStatements,
      ...activityTaskTokenStatements.values(),
      ...taskLeaseDeleteStatements,
      ...callbackEffects.statements,
      ...(taskLeaseCompletion ? [this.historyTaskLeases.deleteStatement(taskLeaseCompletion)] : []),
      ...(effectiveMutableStateUpdate?.additionalStatements ?? []),
      ...(timeSkipping === true && !isTerminal
        ? [workflowTimeSkippingIndexStatement(key, shardId, true)]
        : timeSkipping === false || isTerminal
          ? [workflowTimeSkippingIndexStatement(key, shardId, false)]
          : []),
      ...(effectiveMutableStateUpdate?.reportedProblemsUpdate === undefined ? [] : [
        this.reportedProblemsStatement(executionKey, effectiveMutableStateUpdate.reportedProblemsUpdate),
      ]),
    ];
    const mutableState: CassandraWorkflowExecutionUpdateInput = {
      snapshot: updatedSnapshot,
      expectedDatabaseRecordVersion: execution.databaseRecordVersion,
      expectedShardRangeId: rangeId,
      ...(successorRequest
        ? { currentExecutionMode: 'ignore' as const }
        : isCurrentExecution
          ? { currentExecutionMode: 'update' as const, expectedCurrentRunId: key.runId }
          : { currentExecutionMode: 'ignore' as const }),
      ...(allocatedTasks.length > 0 ? { tasks: allocatedTasks } : {}),
      ...(effectiveDeleteTasks.size > 0 ? { deleteTasks: [...effectiveDeleteTasks.values()] } : {}),
      ...(additionalStatements.length > 0 ? { additionalStatements } : {}),
    };
    // Admission index rows live outside the executions partition; see workflowUpdateAdmissionPlan.
    await this.updateAdmissions.writeWorkflowUpdateAdmissionStatements(admissionPlan.beforeCommit);
    const updated = await this.executions.updateWorkflowExecution({
      mutableState,
      ...(updateHistoryNodes.length > 0 ? { updateHistoryNodes } : {}),
      ...(effectiveMatchingTaskSnapshots.size > 0
        ? { matchingTaskSnapshots: [...effectiveMatchingTaskSnapshots.values()] }
        : {}),
    }, successorRequest);
    if (updated.applied) {
      for (const group of admissionPlan.afterCommit) await this.updateAdmissions.writeWorkflowUpdateAdmissionStatements(group);
    }
    if (!updated.applied) {
      if (expectedNextEventId !== undefined) return 'retry';
      const latest = await this.executions.getWorkflowExecution(executionKey);
      if (mutableStateUpdate?.expectedBufferedWorkflowEvents !== undefined && latest) {
        const latestBufferedWorkflowEvents = this.bufferedWorkflowEventsFromBatches(latest.maps.bufferedEvents);
        if (!byteArrayListsEqual(mutableStateUpdate.expectedBufferedWorkflowEvents, latestBufferedWorkflowEvents)) {
          throw new WorkflowBufferedEventsConflictError(
            mutableStateUpdate.expectedBufferedWorkflowEvents.length, latestBufferedWorkflowEvents.length,
          );
        }
      }
      throw new WorkflowHistoryConflictError(
        safeHistoryTaskNumber(execution.nextEventId, 'expected event ID'),
        safeHistoryTaskNumber(latest?.nextEventId ?? execution.nextEventId, 'actual event ID'),
      );
    }
    if (normalizedEvents.length > 0) {
      this.workflowHistoryChanges.notify(key);
      this.workflowStateChanges.notify(key);
      if (hasWorkflowUpdateHistoryEvent(normalizedEvents)) this.workflowUpdateChanges.notify(key);
    }
    if (successorRequest && mutableStateUpdate?.successorWorkflow) {
      this.workflowHistoryChanges.notify({
        namespaceId: mutableStateUpdate.successorWorkflow.namespaceId,
        workflowId: mutableStateUpdate.successorWorkflow.workflowId,
        runId: mutableStateUpdate.successorWorkflow.runId,
      });
      this.workflowStateChanges.notify({
        namespaceId: mutableStateUpdate.successorWorkflow.namespaceId,
        workflowId: mutableStateUpdate.successorWorkflow.workflowId,
        runId: mutableStateUpdate.successorWorkflow.runId,
      });
    }
    if (historyLimitExceeded) throw historyLimitExceeded;
    return 'appended';
  }

  processTransferTasks(
    now: number,
    dispatch: CassandraTransferTaskDispatcher,
    limit?: number,
  ): Promise<CassandraTransferTaskProcessingResult> {
    return this.taskProcessing.processTransferTasks(now, dispatch, limit);
  }

  processInternalTransferTasks(
    now: number,
    dispatch: CassandraInternalTransferTaskDispatcher,
    limit?: number,
  ): Promise<CassandraTransferTaskProcessingResult> {
    return this.taskProcessing.processInternalTransferTasks(now, dispatch, limit);
  }

  processOutboundTasks(
    now: number,
    dispatch: CassandraOutboundTaskDispatcher,
    limit?: number,
  ): Promise<CassandraTransferTaskProcessingResult> {
    return this.taskProcessing.processOutboundTasks(now, dispatch, limit);
  }

  processTimerTasks(
    now: number,
    dispatch: CassandraTimerTaskDispatcher,
    limit?: number,
  ): Promise<CassandraTransferTaskProcessingResult> {
    return this.taskProcessing.processTimerTasks(now, dispatch, limit);
  }

  async getWorkflowExecution(
    key: CassandraWorkflowExecutionKey,
  ): Promise<CassandraWorkflowExecutionRecord | undefined> {
    this.assertWorkflowShard(key);
    return this.executions.getWorkflowExecution(key);
  }

  async getWorkflowRecord(
    key: CassandraWorkflowExecutionKey,
  ): Promise<CassandraDecodedWorkflowRecord | undefined> {
    this.assertWorkflowShard(key);
    const record = await this.executions.getWorkflowRecord(key);
    if (!record) return undefined;
    const reportedProblems = await this.readWorkflowReportedProblems(key);
    return reportedProblems === undefined ? record : { ...record, reportedProblems };
  }

  private reportedProblemsRowKey(key: CassandraWorkflowExecutionKey): unknown[] {
    this.assertWorkflowShard(key);
    return [
      key.shardId,
      reportedProblemsRowType,
      types.Uuid.fromString(key.namespaceId),
      key.workflowId,
      types.Uuid.fromString(key.runId),
      reportedProblemsVisibilityTime,
      reportedProblemsTaskId,
    ];
  }

  private async readWorkflowReportedProblems(
    key: CassandraWorkflowExecutionKey,
  ): Promise<string[] | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, this.reportedProblemsRowKey(key));
    const row = result.rows[0] as { task_data?: unknown; task_encoding?: unknown } | undefined;
    if (!row) return undefined;
    if (row.task_encoding !== 'json' || !(row.task_data instanceof Uint8Array)) {
      throw new TypeError('Cassandra workflow reported problems row has an invalid encoding or payload');
    }
    let decoded: unknown;
    try {
      decoded = JSON.parse(Buffer.from(row.task_data).toString('utf8')) as unknown;
    } catch (error) {
      throw new TypeError('Cassandra workflow reported problems payload is invalid JSON', { cause: error });
    }
    if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
      throw new TypeError('Cassandra workflow reported problems payload is invalid');
    }
    const payload = decoded as { formatVersion?: unknown; reportedProblems?: unknown };
    if (payload.formatVersion !== 1 || !Array.isArray(payload.reportedProblems) ||
      payload.reportedProblems.some(problem => typeof problem !== 'string')) {
      throw new TypeError('Cassandra workflow reported problems payload has invalid fields');
    }
    return [...payload.reportedProblems];
  }

  private reportedProblemsStatement(
    key: CassandraWorkflowExecutionKey,
    reportedProblems: readonly string[],
  ): CassandraStatement {
    if (!Array.isArray(reportedProblems) || reportedProblems.some(problem => typeof problem !== 'string')) {
      throw new TypeError('Cassandra workflow reported problems must be an array of strings');
    }
    return {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      parameters: [
        ...this.reportedProblemsRowKey(key),
        Buffer.from(JSON.stringify({ formatVersion: 1, reportedProblems }), 'utf8'),
        'json',
      ],
    };
  }

  private deleteReportedProblemsStatement(key: CassandraWorkflowExecutionKey): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: this.reportedProblemsRowKey(key),
    };
  }

  async getWorkflow(key: WorkflowKey): Promise<CassandraDecodedWorkflowRecord | undefined> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    return this.getWorkflowRecord({ ...key, shardId });
  }

  async listBufferedWorkflowEvents(key: WorkflowKey): Promise<Uint8Array[]> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const workflow = await this.executions.getWorkflowExecution({ ...key, shardId });
    if (!workflow) return [];
    return this.bufferedWorkflowEventsFromBatches(workflow.maps.bufferedEvents);
  }

  private bufferedWorkflowEventsFromBatches(
    batches: readonly { encoding_type: string; data: Uint8Array }[],
  ): Uint8Array[] {
    return batches.flatMap(batch => {
      if (batch.encoding_type !== 'proto3') {
        throw new TypeError(`Cassandra buffered event encoding ${batch.encoding_type} is not supported`);
      }
      const history = temporal.api.history.v1.History.decode(batch.data);
      return history.events.map(event => temporal.api.history.v1.HistoryEvent.encode(event).finish());
    });
  }

  async getWorkflowTaskVersion(key: WorkflowKey, scheduledEventId: number): Promise<number | undefined> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) return undefined;
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const persistedTasks = await this.historyTasks.getTasksForInvalidation(
      shardId, key, 'workflow', scheduledEventId,
    );
    const persistedVersions = new Set(persistedTasks.flatMap(task =>
      task.lookup?.version === undefined ? [] : [task.lookup.version]));
    if (persistedVersions.size === 1) {
      return [...persistedVersions][0]!;
    }
    if (persistedVersions.size > 1) return undefined;
    const workflow = await this.getWorkflow(key);
    const versionHistories = workflow?.historyVersionHistories;
    const currentHistory = versionHistories?.histories[versionHistories.currentVersionHistoryIndex];
    if (!workflow || !currentHistory?.items.length) return undefined;
    const version = workflowVersionAtEvent(workflow, scheduledEventId, new Map(), currentHistory.items.at(-1)!.version);
    const numericVersion = Number(version);
    return Number.isSafeInteger(numericVersion) && numericVersion > 0 ? numericVersion : undefined;
  }

  getArchivedWorkflow(
    key: WorkflowKey,
    includeHistory?: boolean,
  ): Promise<ArchivedWorkflowExecutionRecord | undefined> {
    return this.archival.getArchivedWorkflow(key, includeHistory);
  }

  listArchivedWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<ArchivedWorkflowExecutionRecord[]> {
    return this.archival.listArchivedWorkflows(namespaceId, filter, pageSize, offset);
  }

  listArchivedWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<ArchivedWorkflowExecutionRecord>> {
    return this.archival.listArchivedWorkflowsPage(namespaceId, filter, pageSize, cursor);
  }

  countArchivedWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    return this.archival.countArchivedWorkflows(namespaceId, filter);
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

  fallbackStickyWorkflowTask(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    expectedNextEventId: number,
    events: Uint8Array[],
    retryTask: NewTask,
  ): Promise<'requeued' | 'retry' | 'stale'> {
    return this.taskQueues.fallbackStickyWorkflowTask(
      taskToken,
      key,
      scheduledEventId,
      expectedNextEventId,
      events,
      retryTask,
    );
  }

  rescheduleSessionWorkerLossTimeouts(namespaceId: string, workerQueue: string, availableAt: number): Promise<number> {
    return this.taskQueues.rescheduleSessionWorkerLossTimeouts(namespaceId, workerQueue, availableAt);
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

  async getWorkflowByStartRequest(
    namespaceId: string,
    workflowId: string,
    requestId: string,
  ): Promise<CassandraDecodedWorkflowRecord | undefined> {
    const shardId = workflowHistoryShardId(namespaceId, workflowId, this.historyShardCount);
    const record = await this.executions.getWorkflowRecordByStartRequest({ namespaceId, workflowId, shardId }, requestId);
    return record ? this.getWorkflowRecord({ ...record, shardId }) : undefined;
  }

  async getCurrentExecution(
    key: CassandraWorkflowCurrentExecutionKey,
  ): Promise<CassandraCurrentExecutionRecord | undefined> {
    this.assertWorkflowShard(key);
    return this.executions.getCurrentExecution(key);
  }

  async getCurrentWorkflow(
    namespaceId: string,
    workflowId: string,
  ): Promise<CassandraDecodedWorkflowRecord | undefined> {
    const key = {
      namespaceId,
      workflowId,
      shardId: workflowHistoryShardId(namespaceId, workflowId, this.historyShardCount),
    };
    const current = await this.getCurrentExecution(key);
    return current
      ? this.getWorkflowRecord({ ...key, runId: current.runId })
      : undefined;
  }

  readHistoryBranch(query: CassandraHistoryBranchQuery): Promise<CassandraHistoryNodePage> {
    return this.historyReads.readHistoryBranch(query);
  }

  readWorkflowHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number): Promise<Uint8Array[]> {
    return this.historyReads.readWorkflowHistoryPage(key, afterEventId, pageSize);
  }

  listHistory(key: WorkflowKey): Promise<Uint8Array[]> {
    return this.historyReads.listHistory(key);
  }

  listWorkflowHistoryBatchesPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
    archived?: boolean,
    branchToken?: Uint8Array,
  ): Promise<WorkflowHistoryBatch[]> {
    return this.historyReads.listWorkflowHistoryBatchesPage(key, afterEventId, pageSize, archived, branchToken);
  }

  getWorkflowVersionHistories(key: WorkflowKey): Promise<WorkflowVersionHistories | undefined> {
    return this.historyReads.getWorkflowVersionHistories(key);
  }

  listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number, archived?: boolean): Promise<Uint8Array[]> {
    return this.historyReads.listHistoryPage(key, afterEventId, pageSize, archived);
  }

  getWorkflowHistoryReadVersion(key: WorkflowKey): Promise<string | undefined> {
    return this.historyReads.getWorkflowHistoryReadVersion(key);
  }

  listHistoryPageReverse(
    key: WorkflowKey,
    beforeEventId: number,
    pageSize: number,
    archived?: boolean,
  ): Promise<Uint8Array[]> {
    return this.historyReads.listHistoryPageReverse(key, beforeEventId, pageSize, archived);
  }

  getHistoryEvent(key: WorkflowKey, eventId: number): Promise<Uint8Array | undefined> {
    return this.historyReads.getHistoryEvent(key, eventId);
  }

  getPreviousWorkflowTaskStartedEventId(key: WorkflowKey, beforeEventId: number): Promise<number> {
    return this.historyReads.getPreviousWorkflowTaskStartedEventId(key, beforeEventId);
  }

  getWorkflowHistoryChangeVersion(key: WorkflowKey): Promise<number> {
    return Promise.resolve(this.workflowHistoryChanges.getVersion(key));
  }

  waitForWorkflowHistoryChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowHistoryChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  getWorkflowStateChangeVersion(key: WorkflowKey): Promise<number> {
    return Promise.resolve(this.workflowStateChanges.getVersion(key));
  }

  waitForWorkflowStateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowStateChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  getWorkflowUpdateChangeVersion(key: WorkflowKey): Promise<number> {
    return Promise.resolve(this.workflowUpdateChanges.getVersion(key));
  }

  waitForWorkflowUpdateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.workflowUpdateChanges.waitForChange(key, afterVersion, timeoutMs, signal);
  }

  listHistoryTasks(query: HistoryTaskQuery): Promise<HistoryTaskRecord[]> {
    return this.historyTaskQueue.listHistoryTasks(query);
  }

  leaseTask(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number,
    shouldStop?: () => boolean,
  ): Promise<LeasedTask | undefined> {
    return this.historyTaskQueue.leaseTask(namespaceId, taskQueue, kind, owner, leaseMs, shouldStop);
  }

  removeHistoryTask(query: HistoryTaskRemovalQuery): Promise<boolean> {
    return this.historyTaskQueue.removeHistoryTask(query);
  }

  deleteWorkflowExecution(
    key: CassandraWorkflowExecutionKey,
    additionalStatements?: readonly CassandraStatement[],
  ): Promise<void> {
    return this.retention.deleteWorkflowExecution(key, additionalStatements);
  }

  forceDeleteWorkflow(key: WorkflowKey): Promise<boolean> {
    return this.retention.forceDeleteWorkflow(key);
  }

  deleteWorkflow(key: WorkflowKey): Promise<boolean> {
    return this.retention.deleteWorkflow(key);
  }

  listDueWorkflowRetention(now: number, limit: number, afterKey?: WorkflowKey): Promise<WorkflowKey[]> {
    return this.retention.listDueWorkflowRetention(now, limit, afterKey);
  }

  processDueWorkflowRetention(
    now: number,
    limit: number,
    eligibleKeys?: WorkflowKey[],
  ): Promise<WorkflowRetentionResult> {
    return this.retention.processDueWorkflowRetention(now, limit, eligibleKeys);
  }

  deleteCurrentExecution(key: CassandraWorkflowCurrentExecutionKey, expectedRunId: string): Promise<boolean> {
    return this.retention.deleteCurrentExecution(key, expectedRunId);
  }

  ensureNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    return this.namespaceLifecycle.ensureNamespace(input);
  }

  updateNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    return this.namespaceLifecycle.updateNamespace(input);
  }

  processPendingNamespaceFailoverTransitions(limit = 100): Promise<number> {
    return this.namespaceLifecycle.processPendingNamespaceFailoverTransitions(limit);
  }

  processClusterSearchAttributeReplicationBatch(limit = 100): Promise<number> {
    return this.namespaceLifecycle.processClusterSearchAttributeReplicationBatch(limit);
  }

  softDeleteNamespace(namespaceId: string): Promise<boolean> {
    return this.namespaceLifecycle.softDeleteNamespace(namespaceId);
  }

  restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): Promise<boolean> {
    return this.namespaceLifecycle.restoreNamespace(namespaceId, restore, expectedRestore);
  }

  updateNamespaceRestore(
    namespaceId: string,
    expectedRunId: string,
    restore: NamespaceRestoreRecord,
  ): Promise<boolean> {
    return this.namespaceLifecycle.updateNamespaceRestore(namespaceId, expectedRunId, restore);
  }

  hasPendingNamespaceSnapshot(namespaceId: string): Promise<boolean> {
    return this.replicationOutbox.hasPendingNamespaceSnapshot(namespaceId, this.historyShardCount);
  }

  getNamespaceRestore(namespaceId: string): Promise<NamespaceRestoreRecord | undefined> {
    return this.namespaces.getNamespaceRestore(namespaceId);
  }

  deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): Promise<boolean> {
    return this.namespaceLifecycle.deleteNamespace(namespaceId, temporaryName, deleteDelayMs);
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

  private deleteNamespaceScopedResources(namespaceIdValue: string): Promise<void> {
    return this.retention.deleteNamespaceScopedResources(namespaceIdValue);
  }

  upsertRemoteCluster(cluster: RemoteClusterRecord): Promise<void> {
    return this.remoteClusters.upsert(cluster);
  }

  deleteRemoteCluster(clusterName: string): Promise<boolean> {
    return this.remoteClusters.delete(clusterName);
  }

  getRemoteClusterByName(clusterName: string): Promise<RemoteClusterRecord | undefined> {
    return this.remoteClusters.getRemoteClusterByName(clusterName);
  }

  listRemoteClusters(pageSize: number, offset: number): Promise<RemoteClusterRecord[]> {
    return this.remoteClusters.list(pageSize, offset);
  }

  countRemoteClusters(): Promise<number> {
    return this.remoteClusters.count();
  }

  private buildNamespaceReplicationSnapshot(
    namespaceId: string,
    markerSequence: number,
  ): Promise<{ snapshot: Record<string, unknown>; snapshotSequence: number } | undefined> {
    return this.replicationOutbound.buildNamespaceReplicationSnapshot(namespaceId, markerSequence);
  }

  private applyNamespaceReplicationResources(namespaceId: string, value: unknown): Promise<void> {
    return this.replicationInbound.applyNamespaceReplicationResources(namespaceId, value);
  }

  applyReplicationSnapshot(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence?: number,
  ): Promise<'applied' | 'stale' | 'deferred'> {
    return this.replicationInbound.applyReplicationSnapshot(senderClusterName, snapshot, snapshotSequence);
  }

  queueTaskQueueUserDataReplication(
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    dataBase64: string,
  ): Promise<TaskQueueUserDataReplicationResult> {
    return this.replicationOutbound.queueTaskQueueUserDataReplication(
      namespaceId,
      taskQueue,
      sourceVersion,
      dataBase64,
    );
  }

  claimInboundTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<InboundTaskQueueUserDataReplicationOutboxRecord[]> {
    return this.replicationOutbound.claimInboundTaskQueueUserDataReplicationOutbox(now, leaseMs, limit);
  }

  completeInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    return this.replicationOutbound.completeInboundTaskQueueUserDataReplicationOutbox(
      namespaceId, taskQueue, revision, leaseUntil,
    );
  }

  retryInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    return this.replicationOutbound.retryInboundTaskQueueUserDataReplicationOutbox(
      namespaceId,
      taskQueue,
      revision,
      leaseUntil,
      availableAt,
      error,
    );
  }

  claimReplicationOutbox(now: number, leaseMs: number): Promise<ReplicationOutboxRecord | undefined> {
    return this.replicationOutbound.claimReplicationOutbox(now, leaseMs);
  }

  claimReplicationOutboxWithDiagnostics(now: number, leaseMs: number): Promise<ReplicationOutboxClaimResult> {
    return this.replicationOutbound.claimReplicationOutboxWithDiagnostics(now, leaseMs);
  }

  completeReplicationOutbox(id: number, revision: number, leaseUntil: number): Promise<boolean> {
    return this.replicationOutbound.completeReplicationOutbox(id, revision, leaseUntil);
  }

  retryReplicationOutbox(id: number, revision: number, leaseUntil: number, availableAt: number, error: string): Promise<boolean> {
    return this.replicationOutbound.retryReplicationOutbox(id, revision, leaseUntil, availableAt, error);
  }

  getNamespaceById(namespaceId: string): Promise<NamespaceRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () => this.namespaces.getNamespaceById(namespaceId));
  }

  getNamespaceByName(name: string): Promise<NamespaceRecord | undefined> {
    return this.namespaces.getNamespaceByName(name);
  }

  listNamespaces(): Promise<NamespaceRecord[]> {
    return this.namespaces.listNamespaces();
  }

  upsertFrontendHost(lease: FrontendHostLease): Promise<void> {
    return this.frontendHosts.upsert(lease);
  }

  countActiveFrontendHosts(now: number): Promise<number> {
    return this.frontendHosts.countActive(now);
  }

  removeFrontendHost(hostId: string): Promise<void> {
    return this.frontendHosts.remove(hostId);
  }

  upsertClusterServiceMember(member: ClusterServiceMember): Promise<void> {
    return this.clusterServiceMembers.upsert(member);
  }

  listActiveClusterServiceMembers(now: number): Promise<ClusterServiceMember[]> {
    return this.clusterServiceMembers.listActive(now);
  }

  removeClusterServiceMember(hostId: string): Promise<void> {
    return this.clusterServiceMembers.remove(hostId);
  }

  async getServerVersionInfo(): Promise<string | undefined> {
    const result = await this.connection.execute(`SELECT version_info_json FROM ts_server_version_info
      WHERE singleton_id = ?`, [1]);
    const value = result.rows[0]?.version_info_json;
    return typeof value === 'string' ? value : undefined;
  }

  async setServerVersionInfo(versionInfoJson: string): Promise<boolean> {
    if (typeof versionInfoJson !== 'string' || !versionInfoJson.trim()) return false;
    await this.connection.execute(`INSERT INTO ts_server_version_info(singleton_id, version_info_json)
      VALUES (?, ?)`, [1, versionInfoJson]);
    return true;
  }

  listCustomSearchAttributes(namespaceId: string): Promise<Record<string, number>> {
    return this.withNamespaceReadLock(namespaceId, () => this.namespaceLifecycle.listCustomSearchAttributes(namespaceId));
  }

  addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): Promise<boolean> {
    return this.namespaceLifecycle.addCustomSearchAttributes(namespaceId, attributes, typeLimits);
  }

  removeCustomSearchAttributes(namespaceId: string, names: string[]): Promise<boolean> {
    return this.namespaceLifecycle.removeCustomSearchAttributes(namespaceId, names);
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

  countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    return this.visibility.countWorkflowsBySearchAttribute(namespaceId, filter, attributeName);
  }

  countWorkflowsAcrossNamespacesByStatus(
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.visibility.countWorkflowsAcrossNamespacesByStatus(filter);
  }

  processWorkflowVisibilityProjectionBatch(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<{ processed: number; failures: number }> {
    return this.visibility.processWorkflowVisibilityProjectionBatch(now, leaseMs, limit);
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

  async createSchedule(schedule: ScheduleRecord): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(schedule.namespaceId, () => this.schedules.createSchedule(schedule), changed => changed);
  }

  getSchedule(namespaceId: string, scheduleId: string): Promise<ScheduleRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () => this.schedules.getSchedule(namespaceId, scheduleId));
  }

  listSchedules(namespaceId: string, pageSize: number, offset: number): Promise<ScheduleRecord[]> {
    if (pageSize === 0) return this.schedules.listSchedules(namespaceId, pageSize, offset);
    return this.withNamespaceReadLock(namespaceId, () => this.schedules.listSchedules(namespaceId, pageSize, offset));
  }

  listSchedulesAfter(namespaceId: string, pageSize: number, afterScheduleId?: string): Promise<ScheduleRecord[]> {
    if (pageSize === 0) return this.schedules.listSchedulesAfter(namespaceId, pageSize, afterScheduleId);
    return this.withNamespaceReadLock(namespaceId, () =>
      this.schedules.listSchedulesAfter(namespaceId, pageSize, afterScheduleId));
  }

  listSchedulesByPaused(
    namespaceId: string,
    paused: boolean,
    pageSize: number,
    offset: number,
  ): Promise<ScheduleRecord[]> {
    if (pageSize === 0) return this.schedules.listSchedulesByPaused(namespaceId, paused, pageSize, offset);
    return this.withNamespaceReadLock(namespaceId, () =>
      this.schedules.listSchedulesByPaused(namespaceId, paused, pageSize, offset));
  }

  listSchedulesByPausedAfter(
    namespaceId: string,
    paused: boolean,
    pageSize: number,
    afterScheduleId?: string,
  ): Promise<ScheduleRecord[]> {
    if (pageSize === 0) return this.schedules.listSchedulesByPausedAfter(namespaceId, paused, pageSize, afterScheduleId);
    return this.withNamespaceReadLock(namespaceId, () =>
      this.schedules.listSchedulesByPausedAfter(namespaceId, paused, pageSize, afterScheduleId));
  }

  countSchedules(namespaceId: string): Promise<number> {
    return this.withNamespaceReadLock(namespaceId, () => this.schedules.countSchedules(namespaceId));
  }

  countSchedulesByPaused(namespaceId: string, paused: boolean): Promise<number> {
    return this.withNamespaceReadLock(namespaceId, () => this.schedules.countSchedulesByPaused(namespaceId, paused));
  }

  async updateSchedule(schedule: ScheduleRecord, expectedConflictToken: Uint8Array): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(
      schedule.namespaceId, () => this.schedules.updateSchedule(schedule, expectedConflictToken), changed => changed,
    );
  }

  async claimDueSchedules(now: number, pageSize: number): Promise<ScheduleRecord[]> {
    const namespaces = await this.namespaces.listNamespaces();
    const claimed = await this.schedules.claimDueSchedulesForNamespaces(
      namespaces,
      this.localClusterName,
      now,
      pageSize,
      (namespaceId, operation) => this.withNamespaceWriteLock(namespaceId, operation),
    );
    for (const namespaceId of new Set(claimed.map(schedule => schedule.namespaceId))) {
      await this.withNamespaceWriteLock(namespaceId, () => this.replicationOutbound.enqueueNamespaceReplicationMarker(namespaceId));
    }
    return claimed;
  }

  async deleteSchedule(namespaceId: string, scheduleId: string, expectedConflictToken?: Uint8Array): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(namespaceId,
      () => this.schedules.deleteSchedule(namespaceId, scheduleId, expectedConflictToken), changed => changed);
  }

  createBatchOperation(
    operation: BatchOperationRecord,
    maxConcurrent?: number,
  ): Promise<BatchOperationCreationResult> {
    return this.namespaceLifecycle.mutateNamespaceResource(operation.namespaceId,
      () => this.batchOperations.create(operation, maxConcurrent), result => result === 'created');
  }

  getBatchOperation(namespaceId: string, jobId: string): Promise<BatchOperationRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () => this.batchOperations.get(namespaceId, jobId));
  }

  listBatchOperations(namespaceId: string, pageSize: number, offset: number): Promise<BatchOperationRecord[]> {
    return this.withNamespaceReadLock(namespaceId, () => this.batchOperations.list(namespaceId, pageSize, offset));
  }

  listBatchOperationPage(
    namespaceId: string,
    pageSize: number,
    position: BatchOperationListPosition,
    isVisible: (requestData: Uint8Array) => boolean,
  ): Promise<BatchOperationListPage> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.batchOperations.listPage(namespaceId, pageSize, position, isVisible));
  }

  countBatchOperations(namespaceId: string): Promise<number> {
    return this.withNamespaceReadLock(namespaceId, () => this.batchOperations.count(namespaceId));
  }

  claimDueBatchOperations(now: number, pageSize: number, leaseMs: number): Promise<BatchOperationRecord[]> {
    return this.batchOperations.claimDue(now, pageSize, leaseMs, (namespaceId, claim) =>
      this.withNamespaceWriteLock(namespaceId, async () => {
        const namespace = await this.namespaces.getNamespaceById(namespaceId);
        if (!namespace || (namespace.state !== 1 && namespace.state !== 2) ||
          namespace.replicationConfig.activeClusterName !== this.localClusterName) return undefined;
        await this.namespaces.assertNamespaceCanProgress(namespaceId);
        const operation = await claim();
        if (operation) await this.replicationOutbound.enqueueNamespaceReplicationMarker(namespaceId);
        return operation;
      }), (namespaceId, operation) => this.withNamespaceReadLock(namespaceId, operation));
  }

  updateBatchOperation(operation: BatchOperationRecord, expectedState: number): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(
      operation.namespaceId, () => this.batchOperations.update(operation, expectedState), changed => changed,
    );
  }

  getTaskQueueConfig(namespaceId: string, taskQueue: string, taskQueueType: number): Promise<TaskQueueConfigRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.taskQueueConfigs.getTaskQueueConfig(namespaceId, taskQueue, taskQueueType));
  }

  createNexusEndpoint(endpoint: NexusEndpointRecord): Promise<boolean> {
    return this.nexusEndpoints.create(endpoint);
  }

  getNexusEndpoint(id: string): Promise<NexusEndpointRecord | undefined> {
    return this.nexusEndpoints.get(id);
  }

  getNexusEndpointByName(name: string): Promise<NexusEndpointRecord | undefined> {
    return this.nexusEndpoints.getByName(name);
  }

  listNexusEndpoints(name: string, pageSize: number, offset: number): Promise<NexusEndpointRecord[]> {
    return this.nexusEndpoints.list(name, pageSize, offset);
  }

  updateNexusEndpoint(endpoint: NexusEndpointRecord, expectedVersion: number): Promise<boolean> {
    return this.nexusEndpoints.update(endpoint, expectedVersion);
  }

  deleteNexusEndpoint(id: string, expectedVersion: number): Promise<boolean> {
    return this.nexusEndpoints.delete(id, expectedVersion);
  }

  recordWorkerHeartbeatIfAbsent(heartbeat: WorkerHeartbeatRecord): Promise<boolean> {
    return this.withNamespaceReadLock(heartbeat.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(heartbeat.namespaceId);
      return this.workerMetadata.recordWorkerHeartbeatIfAbsent(heartbeat);
    });
  }

  updateWorkerHeartbeatIfCurrent(current: WorkerHeartbeatRecord, next: WorkerHeartbeatRecord): Promise<boolean> {
    return this.withNamespaceReadLock(current.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(current.namespaceId);
      return this.workerMetadata.updateWorkerHeartbeatIfCurrent(current, next);
    });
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
    return minimumHeartbeatTime === undefined
      ? this.workerMetadata.listWorkerHeartbeats(namespaceId, pageSize, offset, filter)
      : this.workerMetadata.listWorkerHeartbeatsWithExpiry(namespaceId, pageSize, offset, minimumHeartbeatTime, filter);
  }

  countWorkerHeartbeats(
    namespaceId: string,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<number> {
    return this.workerMetadata.countWorkerHeartbeats(namespaceId, minimumHeartbeatTime, filter);
  }

  recordWorkerHeartbeatGroupIfAbsent(group: WorkerHeartbeatGroupRecord): Promise<boolean> {
    return this.withNamespaceReadLock(group.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(group.namespaceId);
      return this.workerMetadata.recordWorkerHeartbeatGroupIfAbsent(group);
    });
  }

  updateWorkerHeartbeatGroupIfCurrent(
    current: WorkerHeartbeatGroupRecord,
    next: WorkerHeartbeatGroupRecord,
  ): Promise<boolean> {
    return this.withNamespaceReadLock(current.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(current.namespaceId);
      return this.workerMetadata.updateWorkerHeartbeatGroupIfCurrent(current, next);
    });
  }

  getWorkerHeartbeatGroup(namespaceId: string, workerGroupingKey: string): Promise<WorkerHeartbeatGroupRecord | undefined> {
    return this.workerMetadata.getWorkerHeartbeatGroup(namespaceId, workerGroupingKey);
  }

  listExpiredWorkerHeartbeatGroups(now: number, limit: number): Promise<WorkerHeartbeatGroupRecord[]> {
    return this.workerMetadata.listExpiredWorkerHeartbeatGroups(now, limit);
  }

  observeTaskQueuePoller(poller: TaskQueuePollerRecord): Promise<void> {
    return this.withNamespaceReadLock(poller.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(poller.namespaceId);
      await this.workerMetadata.observeTaskQueuePoller(poller);
    });
  }

  recordTaskQueuePollerTarget(poller: import('../domain.js').TaskQueuePollerTargetRecord): Promise<void> {
    return this.withNamespaceReadLock(poller.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(poller.namespaceId);
      await this.workerMetadata.recordTaskQueuePollerTarget(poller);
    });
  }

  getTaskQueuePollerTargetSummary(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): Promise<import('../domain.js').TaskQueuePollerTargetSummary> {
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
      namespaceId, taskQueue, taskQueueType, workerInstanceKey, workerIdentity,
    );
  }

  getWorkerConfig(namespaceId: string, resourceId: string, workerInstanceKey = ''): Promise<Record<string, unknown>> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerMetadata.getWorkerConfig(namespaceId, resourceId, workerInstanceKey));
  }

  getWorkerConfigLayer(namespaceId: string, resourceId: string, workerInstanceKey = ''): Promise<Record<string, unknown>> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerMetadata.getWorkerConfigLayer(namespaceId, resourceId, workerInstanceKey));
  }

  async setWorkerConfig(record: WorkerConfigRecord): Promise<void> {
    return this.namespaceLifecycle.mutateNamespaceResource(record.namespaceId, () => this.workerMetadata.setWorkerConfig(record));
  }

  async createWorkerDeployment(record: WorkerDeploymentRecord): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(record.namespaceId,
      () => this.workerDeployments.createWorkerDeployment(record), changed => changed);
  }

  getWorkerDeployment(namespaceId: string, name: string): Promise<WorkerDeploymentRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () => this.workerDeployments.getWorkerDeployment(namespaceId, name));
  }

  listWorkerDeployments(namespaceId: string, pageSize: number, offset: number): Promise<WorkerDeploymentRecord[]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerDeployments.listWorkerDeployments(namespaceId, pageSize, offset));
  }

  listWorkerDeploymentsPage(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): Promise<WorkerDeploymentListPage> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerDeployments.listWorkerDeploymentsPage(namespaceId, pageSize, cursor));
  }

  countWorkerDeployments(namespaceId: string): Promise<number> {
    return this.withNamespaceReadLock(namespaceId, () => this.workerDeployments.countWorkerDeployments(namespaceId));
  }

  async updateWorkerDeployment(record: WorkerDeploymentRecord, expectedConflictVersion: number): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(record.namespaceId,
      () => this.workerDeployments.updateWorkerDeployment(record, expectedConflictVersion), changed => changed);
  }

  async deleteWorkerDeployment(namespaceId: string, name: string): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(namespaceId,
      () => this.workerDeployments.deleteWorkerDeployment(namespaceId, name), changed => changed);
  }

  async createWorkerDeploymentVersion(record: WorkerDeploymentVersionRecord): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(record.namespaceId,
      () => this.workerDeployments.createWorkerDeploymentVersion(record), changed => changed);
  }

  getWorkerDeploymentVersion(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentVersionRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerDeployments.getWorkerDeploymentVersion(namespaceId, deploymentName, buildId));
  }

  listWorkerDeploymentVersions(namespaceId: string, deploymentName: string): Promise<WorkerDeploymentVersionRecord[]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerDeployments.listWorkerDeploymentVersions(namespaceId, deploymentName));
  }

  async updateWorkerDeploymentVersion(record: WorkerDeploymentVersionRecord): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(record.namespaceId,
      () => this.workerDeployments.updateWorkerDeploymentVersion(record), changed => changed);
  }

  async deleteWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(namespaceId,
      () => this.workerDeployments.deleteWorkerDeploymentVersion(namespaceId, deploymentName, buildId), changed => changed);
  }

  async observeWorkerDeploymentPoller(record: WorkerDeploymentPollerRecord): Promise<void> {
    await this.withNamespaceReadLock(record.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(record.namespaceId);
      await this.workerDeployments.observeWorkerDeploymentPoller(record);
    });
  }

  listWorkerDeploymentPollers(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerDeployments.listWorkerDeploymentPollers(namespaceId, deploymentName, buildId));
  }

  listWorkerDeploymentPollersByQueue(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerDeployments.listWorkerDeploymentPollersByQueue(namespaceId, taskQueue, taskQueueType));
  }

  getWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string): Promise<string[][]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerVersioning.getWorkerBuildIdCompatibility(namespaceId, taskQueue));
  }

  async setWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    sets: string[][],
    updatedAt: number,
  ): Promise<void> {
    return this.namespaceLifecycle.mutateNamespaceResource(
      namespaceId, () => this.workerVersioning.setWorkerBuildIdCompatibility(namespaceId, taskQueue, sets, updatedAt),
    );
  }

  mutateWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    mutate: (sets: string[][]) => string[][],
    updatedAt: number,
  ): Promise<string[][]> {
    return this.namespaceLifecycle.mutateNamespaceResource(namespaceId,
      () => this.workerVersioning.mutateWorkerBuildIdCompatibility(namespaceId, taskQueue, mutate, updatedAt));
  }

  getWorkerVersioningRules(namespaceId: string, taskQueue: string): Promise<WorkerVersioningRulesRecord> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerVersioning.getWorkerVersioningRules(namespaceId, taskQueue));
  }

  async updateWorkerVersioningRules(record: WorkerVersioningRulesRecord, expectedVersion: number): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(record.namespaceId,
      () => this.workerVersioning.updateWorkerVersioningRules(record, expectedVersion), changed => changed);
  }

  observeWorkerBuildIdPoller(record: WorkerBuildIdPollerRecord): Promise<void> {
    return this.withNamespaceReadLock(record.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(record.namespaceId);
      await this.workerVersioning.observeWorkerBuildIdPoller(record);
    });
  }

  hasWorkerBuildIdPoller(namespaceId: string, taskQueue: string, buildId: string): Promise<boolean> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerVersioning.hasWorkerBuildIdPoller(namespaceId, taskQueue, buildId));
  }

  listWorkerBuildIdPollers(
    namespaceId: string,
    taskQueue?: string,
    buildId?: string,
  ): Promise<WorkerBuildIdPollerRecord[]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerVersioning.listWorkerBuildIdPollers(namespaceId, taskQueue, buildId));
  }

  listWorkerBuildIdTaskQueues(namespaceId: string, buildId: string): Promise<string[]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerVersioning.listWorkerBuildIdTaskQueues(namespaceId, buildId));
  }

  listWorkerBuildIdVersioningTaskQueues(namespaceId: string, buildId: string): Promise<string[]> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workerVersioning.listWorkerBuildIdVersioningTaskQueues(namespaceId, buildId));
  }

  claimWorkerVersioningProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkerVersioningProjectionOutboxRecord[]> {
    return this.workerVersioning.claimWorkerVersioningProjectionOutbox(
      now, leaseMs, limit, (...args) => this.withNamespaceReadLock(...args),
    );
  }

  completeWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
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
      namespaceId, taskQueue, revision, leaseUntil, availableAt, error,
    );
  }

  async createWorkflowRule(
    rule: WorkflowRuleRecord,
    maxWorkflowRules: number,
  ): Promise<WorkflowRuleCreationResult> {
    return this.namespaceLifecycle.mutateNamespaceResource(rule.namespaceId,
      () => this.workflowRules.createWorkflowRule(rule, maxWorkflowRules), result => result === 'created');
  }

  getWorkflowRule(namespaceId: string, ruleId: string): Promise<WorkflowRuleRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () => this.workflowRules.getWorkflowRule(namespaceId, ruleId));
  }

  getWorkflowRuleByRequest(namespaceId: string, requestId: string): Promise<WorkflowRuleRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () => this.workflowRules.getWorkflowRuleByRequest(namespaceId, requestId));
  }

  listWorkflowRules(namespaceId: string, pageSize: number, offset: number): Promise<WorkflowRuleRecord[]> {
    return this.withNamespaceReadLock(namespaceId, () => this.workflowRules.listWorkflowRules(namespaceId, pageSize, offset));
  }

  listWorkflowRulesAfter(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkflowRuleListCursor,
  ): Promise<WorkflowRuleRecord[]> {
    return this.withNamespaceReadLock(namespaceId,
      () => this.workflowRules.listWorkflowRulesAfter(namespaceId, pageSize, cursor));
  }

  listWorkflowRulesPage(
    namespaceId: string,
    pageSize: number,
    position: WorkflowRuleListPosition,
    isVisible: (record: WorkflowRuleRecord) => boolean,
  ): Promise<WorkflowRuleListPage> {
    return this.withNamespaceReadLock(namespaceId,
      () => this.workflowRules.listWorkflowRulesPage(namespaceId, pageSize, position, isVisible));
  }

  listWorkflowRulesForExpirationBackfill(
    namespaceId: string,
    pageSize: number,
    pageState?: Uint8Array,
  ): Promise<{ records: WorkflowRuleRecord[]; pageState?: Uint8Array }> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.workflowRules.listWorkflowRulesForExpirationBackfill(namespaceId, pageSize, pageState));
  }

  listDueWorkflowRules(now: number, limit: number, namespaceIds: readonly string[]): Promise<WorkflowRuleRecord[]> {
    return this.workflowRules.listDueWorkflowRules(now, limit, namespaceIds,
      (namespaceId, operation) => this.withNamespaceWriteLock(namespaceId, operation));
  }

  async setWorkflowRuleExpirations(
    namespaceId: string,
    updates: readonly WorkflowRuleExpirationUpdate[],
  ): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(namespaceId,
      () => this.workflowRules.setWorkflowRuleExpirations(namespaceId, updates), changed => changed);
  }

  countWorkflowRules(namespaceId: string): Promise<number> {
    return this.withNamespaceReadLock(namespaceId, () => this.workflowRules.countWorkflowRules(namespaceId));
  }

  async deleteWorkflowRule(namespaceId: string, ruleId: string, expectedRuleData?: Uint8Array): Promise<boolean> {
    return this.namespaceLifecycle.mutateNamespaceResource(namespaceId,
      () => this.workflowRules.deleteWorkflowRule(namespaceId, ruleId, expectedRuleData), changed => changed);
  }

  async hasWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<boolean> {
    return this.withNamespaceReadLock(namespaceId, async () => {
      const pause = await this.activityMetadata.getActivityPause(key, scheduledEventId);
      if (!pause) return false;
      if (pause.appliedWorkflowRuleApplications !== undefined) {
        return this.workflowRules.hasWorkflowRuleApplicationInPause(namespaceId, ruleId, pause);
      }
      return this.workflowRules.hasWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId);
    });
  }

  async recordWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<void> {
    if (namespaceId !== key.namespaceId) {
      throw new TypeError('Workflow Rule application namespace does not match its workflow key');
    }
    await this.withWorkflowWriteLock(key, async () => {
      await this.namespaces.assertNamespaceCanProgress(namespaceId);
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new RangeError('Cassandra Workflow Rule scheduled event ID must be positive');
      }
      const rule = await this.workflowRules.getWorkflowRule(namespaceId, ruleId);
      if (!rule) throw new Error(`Workflow Rule ${ruleId} was not found`);
      if (!rule.generation) throw new TypeError(`Cassandra Workflow Rule ${ruleId} has no generation`);
      const pause = await this.activityMetadata.getActivityPause(key, scheduledEventId);
      const now = Date.now();
      const applications = new Map((pause?.appliedWorkflowRuleApplications ?? []).map(application => [
        `${application.ruleId}\u0000${application.generation ?? ''}`,
        application,
      ]));
      applications.set(`${rule.ruleId}\u0000${rule.generation}`, {
        ruleId: rule.ruleId,
        generation: rule.generation,
      });
      const pauseToPersist: ActivityPauseRecord = pause ?? {
        ...key,
        scheduledEventId,
        paused: false,
        resetAttempts: false,
        pausedAt: 0,
        identity: '',
        reason: '',
        updatedAt: now,
      };
      await this.activityState.commitActivityMetadataMutation(key, await this.activityMetadata.activityPauseStatement({
        ...pauseToPersist,
        updatedAt: now,
        appliedWorkflowRuleApplications: [...applications.values()],
      }));
      await this.workflowRules.recordWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId);
    });
  }

  async setTaskQueueConfig(record: TaskQueueConfigRecord): Promise<void> {
    return this.namespaceLifecycle.mutateNamespaceResource(record.namespaceId, () => this.taskQueueConfigs.setTaskQueueConfig(record));
  }

  getActivityExecutionOptions(key: WorkflowKey): Promise<Uint8Array | undefined> {
    return this.activityMetadata.getActivityExecutionOptions(key);
  }

  setActivityExecutionOptions(key: WorkflowKey, optionsData: Uint8Array): Promise<void> {
    return this.activityState.setActivityExecutionOptions(key, optionsData);
  }

  clearActivityExecutionOptions(key: WorkflowKey): Promise<void> {
    return this.activityState.clearActivityExecutionOptions(key);
  }

  getScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<Uint8Array | undefined> {
    return this.activityMetadata.getScheduledActivityOptions(key, scheduledEventId);
  }

  setScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number, optionsData: Uint8Array): Promise<void> {
    return this.activityState.setScheduledActivityOptions(key, scheduledEventId, optionsData);
  }

  clearScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    return this.activityState.clearScheduledActivityOptions(key, scheduledEventId);
  }

  hasActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<boolean> {
    return this.activityMetadata.hasActivityExecutionRequest(key, requestType, requestId);
  }

  recordActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<void> {
    return this.activityState.recordActivityExecutionRequest(key, requestType, requestId);
  }

  getActivityExecutionRequestData(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
  ): Promise<Uint8Array | undefined> {
    return this.activityMetadata.getActivityExecutionRequestData(key, requestType, requestId);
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
    return this.activityMetadata.getActivityHeartbeat(key, scheduledEventId);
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
    return this.activityMetadata.getActivityPause(key, scheduledEventId);
  }

  setActivityPause(pause: ActivityPauseRecord): Promise<void> {
    return this.activityState.setActivityPause(pause);
  }

  refreshActivityTimeoutTasks(key: WorkflowKey, scheduledEventId: number, tasks: NewTask[]): Promise<void> {
    return this.activityState.refreshActivityTimeoutTasks(key, scheduledEventId, tasks);
  }

  async createChasmExecution(input: NewChasmExecution): Promise<boolean> {
    return this.withNamespaceReadLock(input.record.namespaceId, async () => {
      await this.namespaces.assertNamespaceCanProgress(input.record.namespaceId);
      const rangeId = await this.requiredOwnedShardRangeId(input.record.historyShardId);
      return this.chasm.createChasmExecution(input, rangeId);
    });
  }

  listChasmReplicationBusinessKeys(namespaceId: string): Promise<ChasmReplicationBusinessKey[]> {
    return this.withNamespaceReadLock(namespaceId, () => this.chasm.listNamespaceBusinessKeys(namespaceId));
  }

  getChasmExecutionWithVisibility(key: ChasmExecutionKey): Promise<ChasmExecutionListEntry | undefined> {
    return this.withNamespaceReadLock(key.namespaceId, () => this.chasm.getChasmExecutionWithVisibility(key));
  }

  listChasmExecutions(
    filter: ChasmExecutionFilter,
    pageSize: number,
    offset: number,
  ): Promise<ChasmExecutionListEntry[]> {
    return this.withNamespaceReadLock(filter.namespaceId, () => this.chasm.listChasmExecutions(filter, pageSize, offset));
  }

  listChasmExecutionsPage(
    filter: ChasmExecutionFilter,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): Promise<ChasmExecutionPage> {
    return this.withNamespaceReadLock(filter.namespaceId, () =>
      this.chasm.listChasmExecutionsPage(filter, pageSize, cursor));
  }

  visitChasmExecutions(
    filter: ChasmExecutionFilter,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void> {
    return this.withNamespaceReadLock(filter.namespaceId, () => this.chasm.visitChasmExecutions(filter, visitor));
  }

  hasChasmExecutions(filter: ChasmExecutionFilter): Promise<boolean> {
    return this.withNamespaceReadLock(filter.namespaceId, () => this.chasm.hasChasmExecutions(filter));
  }

  listActiveChasmExecutions(namespaceId: string, archetypeId: number): Promise<ChasmExecutionListEntry[]> {
    return this.withNamespaceReadLock(namespaceId, () => this.chasm.listActiveChasmExecutions(namespaceId, archetypeId));
  }

  countChasmExecutions(filter: ChasmExecutionFilter): Promise<number> {
    return this.withNamespaceReadLock(filter.namespaceId, () => this.chasm.countChasmExecutions(filter));
  }

  getChasmExecution(key: ChasmExecutionKey): Promise<ChasmExecutionRecord | undefined> {
    return this.withNamespaceReadLock(key.namespaceId, () => this.chasm.getChasmExecution(key));
  }

  getCurrentChasmExecution(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
  ): Promise<ChasmExecutionRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.chasm.getCurrentChasmExecution(namespaceId, businessId, archetypeId));
  }

  getChasmExecutionByCreateRequest(
    namespaceId: string, businessId: string, archetypeId: number, requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.chasm.getChasmExecutionByCreateRequest(namespaceId, businessId, archetypeId, requestId));
  }

  getChasmUpdateWithStartRequest(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    return this.withNamespaceReadLock(namespaceId, () =>
      this.chasm.getChasmUpdateWithStartRequest(namespaceId, businessId, archetypeId, requestId));
  }

  listChasmNodes(key: ChasmExecutionKey): Promise<ChasmNodeRecord[]> {
    return this.withNamespaceReadLock(key.namespaceId, () => this.chasm.listChasmNodes(key));
  }

  listChasmTasks(key: ChasmExecutionKey): Promise<ChasmTaskRecord[]> {
    return this.withNamespaceReadLock(key.namespaceId, () => this.chasm.listChasmTasks(key));
  }

  getChasmTimeSkippingTarget(
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): Promise<ChasmTimeSkippingTarget> {
    return this.chasmLifecycle.getChasmTimeSkippingTarget(taskTypeIds, now, targetTime, leaseNow, leaseMs);
  }

  leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow?: number,
  ): Promise<ChasmTaskRecord | undefined> {
    return this.chasmLifecycle.leaseChasmTask(now, leaseMs, leaseOwner, taskTypeIds, leaseNow);
  }

  renewChasmTaskLease(id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number): Promise<boolean> {
    return this.chasmLifecycle.renewChasmTaskLease(id, leaseOwner, attempt, now, leaseUntil);
  }

  completeChasmTask(id: string, leaseOwner: string, attempt: number): Promise<boolean> {
    return this.chasmLifecycle.completeChasmTask(id, leaseOwner, attempt);
  }

  retryChasmTask(id: string, leaseOwner: string, attempt: number, availableAt: number): Promise<boolean> {
    return this.chasmLifecycle.retryChasmTask(id, leaseOwner, attempt, availableAt);
  }

  scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number): Promise<boolean> {
    return this.chasmLifecycle.scheduleChasmDeletion(key, taskTypeId, now);
  }

  scheduleChasmRetentionDeletions(now: number, limit: number, taskTypeId: number): Promise<number> {
    return this.chasmLifecycle.scheduleChasmRetentionDeletions(now, limit, taskTypeId);
  }

  deleteChasmExecution(taskId: string, leaseOwner: string, attempt: number, taskTypeId: number): Promise<boolean> {
    return this.chasmLifecycle.deleteChasmExecution(taskId, leaseOwner, attempt, taskTypeId);
  }

  commitChasmTransition(input: ChasmTransitionCommit): Promise<boolean> {
    return this.chasmLifecycle.commitChasmTransition(input);
  }

  commitChasmUpdateWithStart(input: ChasmUpdateWithStartCommit): Promise<ChasmUpdateWithStartCommitResult> {
    return this.chasmLifecycle.commitChasmUpdateWithStart(input);
  }

  async requeueExpiredTasks(now: number): Promise<number> {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra expired task sweep time is invalid');
    return 0;
  }

  async close(): Promise<void> {
    let closeError: unknown;
    try {
      await this.shardCoordinator.close();
    } catch (error) {
      closeError = error;
    }
    try {
      await this.connection.close();
    } catch (error) {
      closeError ??= error;
    }
    if (closeError !== undefined) throw closeError;
  }

  private async withWorkflowWriteLock<T>(key: WorkflowKey, operation: () => Promise<T>): Promise<T> {
    return this.withNamespaceReadLock(key.namespaceId, async () => {
      const lockKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
      const previous = this.workflowWriteQueues.get(lockKey) ?? Promise.resolve();
      let release!: () => void;
      const current = new Promise<void>(resolve => { release = resolve; });
      const tail = previous.then(() => current);
      this.workflowWriteQueues.set(lockKey, tail);
      await previous;
      try {
        return await operation();
      } finally {
        release();
        if (this.workflowWriteQueues.get(lockKey) === tail) this.workflowWriteQueues.delete(lockKey);
      }
    });
  }

  private withNamespaceReadLock<T>(namespaceId: string, operation: () => Promise<T>): Promise<T> {
    return this.withNamespaceLock(namespaceId, 'read', operation);
  }

  private withNamespaceWriteLock<T>(namespaceId: string, operation: () => Promise<T>): Promise<T> {
    return this.withNamespaceLock(namespaceId, 'write', operation);
  }

  withNamespaceFailoverFence<T>(
    namespace: NamespaceRecord,
    allowInactive: boolean,
    operation: () => Promise<T>,
  ): Promise<T> {
    return withCassandraNamespaceFailoverFence({
      namespaceId: namespace.id,
      failoverVersion: BigInt(namespace.failoverVersion),
      activeClusterName: namespace.replicationConfig.activeClusterName,
      localClusterName: this.localClusterName,
      allowInactive,
    }, operation);
  }

  private withNamespaceLock<T>(
    namespaceId: string,
    mode: NamespaceLockMode,
    operation: () => Promise<T>,
  ): Promise<T> {
    namespaceId = types.Uuid.fromString(namespaceId).toString();
    const parentLockContext = this.namespaceLockContext.getStore();
    const heldMode = parentLockContext?.get(namespaceId);
    if (heldMode) {
      if (mode === 'write' && heldMode === 'read') {
        return Promise.reject(new Error('Cassandra namespace lock cannot be upgraded from read to write'));
      }
      return this.namespaceLockContext.run(new Map(parentLockContext), () =>
        this.runWithNamespaceFailoverContext(namespaceId, mode, operation));
    }

    let state = this.namespaceLocks.get(namespaceId);
    if (!state) {
      state = { readers: 0, writer: false, queue: [] };
      this.namespaceLocks.set(namespaceId, state);
    }

    return new Promise<T>((resolve, reject) => {
      const grant = (): void => {
        if (mode === 'read') state!.readers += 1;
        else state!.writer = true;
        const lockContext = new Map(parentLockContext);
        lockContext.set(namespaceId, mode);
        const result = this.namespaceLockContext.run(lockContext, () => Promise.resolve()
          .then(() => this.runWithNamespaceFailoverContext(namespaceId, mode, operation)));
        void result.then(value => {
          this.releaseNamespaceLock(namespaceId, state!, mode);
          resolve(value);
        }, error => {
          this.releaseNamespaceLock(namespaceId, state!, mode);
          reject(error);
        });
      };
      if (state!.queue.length === 0 && !state!.writer && (mode === 'read' || state!.readers === 0)) {
        grant();
      } else {
        state!.queue.push({ mode, grant });
      }
    });
  }

  private async runWithNamespaceFailoverContext<T>(
    namespaceId: string,
    mode: NamespaceLockMode,
    operation: () => Promise<T>,
  ): Promise<T> {
    if (currentCassandraNamespaceFailoverFences().has(namespaceId.toLowerCase())) return operation();
    const state = await this.namespaces.getNamespaceFailoverState(namespaceId);
    if (mode === 'write' && state.transition?.origin === 'replicated') {
      throw new NamespaceFailoverPendingError(namespaceId);
    }
    const namespace = state.namespace;
    if (!namespace) return operation();
    return this.withNamespaceFailoverFence(namespace, false, operation);
  }

  private releaseNamespaceLock(namespaceId: string, state: NamespaceLockState, mode: NamespaceLockMode): void {
    if (mode === 'read') state.readers -= 1;
    else state.writer = false;
    if (state.writer) return;

    if (state.readers > 0) {
      while (state.queue[0]?.mode === 'read') state.queue.shift()!.grant();
      return;
    }

    const next = state.queue.shift();
    if (next) {
      next.grant();
      if (next.mode === 'read') {
        while (state.queue[0]?.mode === 'read') state.queue.shift()!.grant();
      }
      return;
    }
    if (this.namespaceLocks.get(namespaceId) === state) this.namespaceLocks.delete(namespaceId);
  }

  private async requiredRangeId(key: CassandraWorkflowCurrentExecutionKey): Promise<bigint> {
    const shardId = this.assertWorkflowShard(key);
    await this.namespaces.assertNamespaceCanProgress(key.namespaceId);
    return this.requiredOwnedShardRangeId(shardId);
  }

  private async allocateTaskInputs(
    shardId: number,
    rangeId: bigint,
    tasks: readonly CassandraPrimaryHistoryTaskInput[],
  ): Promise<CassandraHistoryTaskInput[]> {
    const taskIds = await this.taskIds.allocateMany(shardId, rangeId, tasks.length);
    return tasks.map((task, index) => ({ ...task, taskId: taskIds[index]! }));
  }

  private async requiredOwnedShardRangeId(shardId: number): Promise<bigint> {
    if (!Number.isSafeInteger(shardId) || shardId < 1 || shardId > this.historyShardCount) {
      throw new RangeError(`Cassandra History shard ID ${shardId} is outside the configured shard range`);
    }
    const rangeId = await this.shardCoordinator.ownedShardRangeId(shardId);
    if (rangeId === undefined) {
      throw new HistoryShardOwnershipLostError(shardId);
    }
    return rangeId;
  }

  private assertWorkflowShard(key: CassandraWorkflowCurrentExecutionKey): number {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    if (key.shardId !== shardId) {
      throw new RangeError(`Cassandra workflow ${key.workflowId} belongs to History shard ${shardId}, not ${key.shardId}`);
    }
    return shardId;
  }

  /** Builds the live view of this store that its components use; every member reads or calls the store at call time. */
  private createComponentHost(): CassandraPrimaryHistoryRuntimeHost {
    // eslint-disable-next-line @typescript-eslint/no-this-alias -- the host reads the store's private state lazily
    const store = this;
    return {
      get executions() { return store.executions; },
      get chasm() { return store.chasm; },
      get namespaces() { return store.namespaces; },
      get namespaceFailoverFences() { return store.namespaceFailoverFences; },
      get schedules() { return store.schedules; },
      get batchOperations() { return store.batchOperations; },
      get activityMetadata() { return store.activityMetadata; },
      get workerDeployments() { return store.workerDeployments; },
      get workerVersioning() { return store.workerVersioning; },
      get workflowRules() { return store.workflowRules; },
      get workflowVisibility() { return store.workflowVisibility; },
      get localClusterName() { return store.localClusterName; },
      get initialFailoverVersion() { return store.initialFailoverVersion; },
      get failoverVersionIncrement() { return store.failoverVersionIncrement; },
      get taskIds() { return store.taskIds; },
      get historyTasks() { return store.historyTasks; },
      get historyTaskLeases() { return store.historyTaskLeases; },
      get callbackDeliveries() { return store.callbackDeliveries; },
      get replicationOutbox() { return store.replicationOutbox; },
      get workflowQueries() { return store.workflowQueries; },
      get matchingOutbox() { return store.matchingOutbox; },
      get workflowHistoryChanges() { return store.workflowHistoryChanges; },
      get workflowStateChanges() { return store.workflowStateChanges; },
      get searchAttributeValueSizeLimitProvider() { return store.searchAttributeValueSizeLimitProvider; },
      get autoResetPointsLimitProvider() { return store.autoResetPointsLimitProvider; },
      get clusterSearchAttributesEnabled() { return store.clusterSearchAttributesEnabled; },
      get matchingTaskStartReader() { return store.matchingTaskStartReader; },
      get shardCoordinator() { return store.shardCoordinator; },
      get connection() { return store.connection; },
      get historyShardCount() { return store.historyShardCount; },
      isHistoryClusterLeader: (...args) => store.isHistoryClusterLeader(...args),
      ownsHistoryShard: (...args) => store.ownsHistoryShard(...args),
      getWorkflowQuery: (...args) => store.queryOutbox.getWorkflowQuery(...args),
      expireWorkflowQuery: (...args) => store.queryOutbox.expireWorkflowQuery(...args),
      processWorkflowQueryOutboxBatch: (...args) => store.queryOutbox.processWorkflowQueryOutboxBatch(...args),
      prepareTaskInvalidationMutations: (...args) => store.prepareTaskInvalidationMutations(...args),
      prepareActivityPauseCompletionMutation: (...args) => store.prepareActivityPauseCompletionMutation(...args),
      workflowQueryCompletionStatements: (...args) => store.queryOutbox.workflowQueryCompletionStatements(...args),
      getTaskByToken: (...args) => store.taskLifecycle.getTaskByToken(...args),
      completeTaskAndAppendHistory: (...args) => store.taskLifecycle.completeTaskAndAppendHistory(...args),
      taskStartTransactionContext: (...args) => store.taskLifecycle.taskStartTransactionContext(...args),
      workflowUpdateAdmissionInsertStatement: (...args) => store.updateAdmissions.workflowUpdateAdmissionInsertStatement(...args),
      writeWorkflowUpdateAdmissionStatements: (...args) => store.updateAdmissions.writeWorkflowUpdateAdmissionStatements(...args),
      deleteWorkflowUpdateAdmissionsAfterCommit: (...args) => store.updateAdmissions.deleteWorkflowUpdateAdmissionsAfterCommit(...args),
      appendWorkflowHistory: (...args) => store.appendWorkflowHistory(...args),
      getWorkflowRecord: (...args) => store.getWorkflowRecord(...args),
      deleteReportedProblemsStatement: (...args) => store.deleteReportedProblemsStatement(...args),
      getWorkflow: (...args) => store.getWorkflow(...args),
      getArchivedWorkflowPayload: (...args) => store.archival.getArchivedWorkflowPayload(...args),
      removeArchivedWorkflowSortIndex: (...args) => store.archival.removeArchivedWorkflowSortIndex(...args),
      removeArchivedWorkflowKeyIndex: (...args) => store.archival.removeArchivedWorkflowKeyIndex(...args),
      forEachArchivedWorkflowPayload: (...args) => store.archival.forEachArchivedWorkflowPayload(...args),
      readArchivedWorkflowHistoryPageForKey: (...args) => store.archival.readArchivedWorkflowHistoryPageForKey(...args),
      isLocalActiveNamespace: (...args) => store.taskQueues.isLocalActiveNamespace(...args),
      getActivityExecutionState: (...args) => store.activityState.getActivityExecutionState(...args),
      readWorkflowHistoryPage: (...args) => store.historyReads.readWorkflowHistoryPage(...args),
      listHistory: (...args) => store.historyReads.listHistory(...args),
      listHistoryPage: (...args) => store.historyReads.listHistoryPage(...args),
      listHistoryPageReverse: (...args) => store.historyReads.listHistoryPageReverse(...args),
      getWorkflowHistoryReadVersion: (...args) => store.historyReads.getWorkflowHistoryReadVersion(...args),
      getHistoryEvent: (...args) => store.historyReads.getHistoryEvent(...args),
      getLeasedHistoryTask: (...args) => store.historyTaskQueue.getLeasedHistoryTask(...args),
      leasedHistoryTask: (...args) => store.historyTaskQueue.leasedHistoryTask(...args),
      historyTaskAvailableAt: (...args) => store.historyTaskQueue.historyTaskAvailableAt(...args),
      archiveWorkflowForDeletion: (...args) => store.archival.archiveWorkflowForDeletion(...args),
      forEachWorkflowKeyForNamespace: (...args) => store.retention.forEachWorkflowKeyForNamespace(...args),
      listRemoteClusters: (...args) => store.listRemoteClusters(...args),
      streamNamespaceReplicationRows: (...args) => store.replicationOutbound.streamNamespaceReplicationRows(...args),
      namespacePartitionKeys: (...args) => store.replicationOutbound.namespacePartitionKeys(...args),
      workflowReplicationOutboxStatements: (...args) => store.replicationOutbound.workflowReplicationOutboxStatements(...args),
      enqueueNamespaceReplicationMarker: (...args) => store.replicationOutbound.enqueueNamespaceReplicationMarker(...args),
      enqueueNamespaceWorkflowMarkers: (...args) => store.replicationOutbound.enqueueNamespaceWorkflowMarkers(...args),
      workflowReplicationMarkerStatements: (...args) => store.replicationOutbound.workflowReplicationMarkerStatements(...args),
      getNamespaceById: (...args) => store.getNamespaceById(...args),
      listNamespaces: (...args) => store.listNamespaces(...args),
      listCustomSearchAttributes: (...args) => store.namespaceLifecycle.listCustomSearchAttributes(...args),
      countWorkflows: (...args) => store.visibility.countWorkflows(...args),
      getTaskQueueConfig: (...args) => store.getTaskQueueConfig(...args),
      getWorkerDeployment: (...args) => store.getWorkerDeployment(...args),
      listWorkerDeployments: (...args) => store.listWorkerDeployments(...args),
      listWorkerDeploymentsPage: (...args) => store.listWorkerDeploymentsPage(...args),
      countWorkerDeployments: (...args) => store.countWorkerDeployments(...args),
      listWorkerDeploymentVersions: (...args) => store.listWorkerDeploymentVersions(...args),
      listWorkerDeploymentPollers: (...args) => store.listWorkerDeploymentPollers(...args),
      getWorkerBuildIdCompatibility: (...args) => store.getWorkerBuildIdCompatibility(...args),
      getWorkerVersioningRules: (...args) => store.getWorkerVersioningRules(...args),
      hasWorkerBuildIdPoller: (...args) => store.hasWorkerBuildIdPoller(...args),
      listWorkerBuildIdPollers: (...args) => store.listWorkerBuildIdPollers(...args),
      listWorkflowRules: (...args) => store.listWorkflowRules(...args),
      countWorkflowRules: (...args) => store.countWorkflowRules(...args),
      hasWorkflowRuleApplication: (...args) => store.hasWorkflowRuleApplication(...args),
      recordWorkflowRuleApplication: (...args) => store.recordWorkflowRuleApplication(...args),
      getActivityExecutionOptions: (...args) => store.getActivityExecutionOptions(...args),
      getScheduledActivityOptions: (...args) => store.getScheduledActivityOptions(...args),
      getActivityPause: (...args) => store.getActivityPause(...args),
      setActivityPause: (...args) => store.activityState.setActivityPause(...args),
      withWorkflowWriteLock: (...args) => store.withWorkflowWriteLock(...args),
      withNamespaceReadLock: (...args) => store.withNamespaceReadLock(...args),
      withNamespaceWriteLock: (...args) => store.withNamespaceWriteLock(...args),
      withNamespaceFailoverFence: (...args) => store.withNamespaceFailoverFence(...args),
      requiredRangeId: (...args) => store.requiredRangeId(...args),
      requiredOwnedShardRangeId: (...args) => store.requiredOwnedShardRangeId(...args),
    };
  }
}
