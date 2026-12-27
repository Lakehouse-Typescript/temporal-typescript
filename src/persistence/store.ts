import { AsyncLocalStorage } from 'node:async_hooks';
import type { ActivityCommitCondition } from './activity-commit.js';
import type {
  LeasedTask,
  CallbackDeliveryRecord,
  ChasmExecutionKey,
  ChasmReplicationBusinessKey,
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
  TaskKind,
  ScheduleRecord,
  TaskStateRecord,
  WorkerDeploymentPollerRecord,
  WorkerDeploymentRecord,
  WorkerDeploymentVersionRecord,
  WorkerBuildIdPollerRecord,
  WorkerHeartbeatRecord,
  WorkerHeartbeatGroupRecord,
  TaskQueuePollerRecord,
  TaskQueuePollerTargetRecord,
  TaskQueuePollerTargetSummary,
  ActivityPauseRecord,
  ActivityExecutionStateRecord,
  WorkflowRuleRecord,
  WorkflowRuleExpirationUpdate,
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowRuleListCursor,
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
  WorkflowTaskCompletionMutation,
  WorkflowRequestDeduplication,
  WorkflowVersioningTransitionUpdate,
  TaskStartInfo,
  TimeoutKind,
} from '../domain.js';
import type { WorkflowHistoryLimitsProvider } from '../history/workflow-history-limits.js';
import type { WorkflowQueryTaskPolicySummary } from '../history/events.js';
import type { WorkflowVisibilityDocument } from './workflow-visibility.js';

export interface StartedEventResult {
  eventData: Uint8Array;
  transientHistoryEvents?: Uint8Array[];
  startedEventId?: number;
  tasks?: NewTask[];
  deferHistoryEvent?: boolean;
  activityExecutionStateUpdate?: ActivityExecutionStateRecord | null;
  versioningRevisionNumber?: number;
  versioningTransition?: WorkflowVersioningTransitionUpdate;
}

export interface LeasedTaskStartResult {
  task: LeasedTask;
  workflow: WorkflowRecord;
  eventId: number;
  eventData: Uint8Array;
}

export interface ActivityHeartbeatRecord {
  details: Uint8Array;
  updatedAt: number;
  count: number;
}

export interface WorkflowQueryRecord {
  queryId: string;
  queryData: Uint8Array;
  resultData?: Uint8Array;
  state: 'pending' | 'completed' | 'expired';
  expiresAt: number;
}

export type WorkflowQueryTaskCreation = boolean | 'when-needed';

export type WorkflowQueryEnqueueResult = 'enqueued' | 'workflow-terminated';

export interface WorkflowQueryCompletion {
  queryId: string;
  resultData: Uint8Array;
}

export interface WorkflowHistoryBatch {
  firstEventId: number;
  lastEventId: number;
  events: Uint8Array[];
  historyNodeId?: string;
}

export interface WorkflowVersionHistoryItem {
  eventId: bigint;
  version: bigint;
}

export interface WorkflowVersionHistory {
  branchToken: Uint8Array;
  items: WorkflowVersionHistoryItem[];
}

export interface WorkflowVersionHistories {
  currentVersionHistoryIndex: number;
  histories: WorkflowVersionHistory[];
}

export interface HistoryShardRange {
  shardId: number;
  rangeId: number;
}

export interface HistoryShardInfo extends HistoryShardRange {
  ownerId: string;
  leaseUntil: number;
}

export interface HistoryTaskRangeKey {
  taskId: string;
  fireTime?: number;
}

export type HistoryTaskKind = TaskKind | 'replication' | 'visibility' | 'archival';

export interface HistoryTaskQuery {
  shardId: number;
  taskKinds: HistoryTaskKind[];
  useFireTime: boolean;
  inclusiveMin?: HistoryTaskRangeKey;
  exclusiveMax?: HistoryTaskRangeKey;
  after?: HistoryTaskRangeKey;
  limit: number;
}

export interface HistoryTaskRemovalQuery {
  shardId: number;
  taskKinds: HistoryTaskKind[];
  taskId: string;
  fireTime?: number;
}

export interface HistoryTaskQueueQuery {
  namespaceId: string;
  taskQueue: string;
  taskKinds: TaskKind[];
  onlyQueued?: boolean;
  priorityKey?: number;
  inclusiveMinTaskId?: string;
  exclusiveMaxTaskId?: string;
  afterTaskId?: string;
  limit: number;
}

export interface StaleStickyWorkflowTaskPage {
  records: WorkflowRecord[];
  nextPageToken?: string;
}

export interface HistoryTaskQueueRecord {
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskId: string;
  kind: TaskKind;
  scheduledEventId: number;
  createdAt: number;
  priorityKey: number;
  fairnessKey: string;
  fairnessWeight: number;
}

export interface HistoryTaskRecord {
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskId: string;
  kind: HistoryTaskKind;
  timeoutType?: TimeoutKind;
  /** Original Temporal persistence task type when a backend decodes a task directly. */
  temporalTaskType?: number;
  fireTime: number;
  version: number;
}

type TaskStartTransactionMethods =
  | 'listHistory'
  | 'getNamespaceById'
  | 'getWorkerDeployment'
  | 'listWorkerDeployments'
  | 'countWorkerDeployments'
  | 'listWorkerDeploymentVersions'
  | 'listWorkerDeploymentPollers'
  | 'listWorkerDeploymentsPage'
  | 'getTaskQueueConfig'
  | 'getActivityExecutionOptions'
  | 'getActivityExecutionState'
  | 'getScheduledActivityOptions'
  | 'getActivityPause'
  | 'getWorkflowQuery'
  | 'expireWorkflowQuery'
  | 'setActivityPause'
  | 'countWorkflowRules'
  | 'hasWorkflowRuleApplication'
  | 'getWorkerBuildIdCompatibility'
  | 'getWorkerVersioningRules'
  | 'listCustomSearchAttributes'
  | 'hasWorkerBuildIdPoller'
  | 'listWorkerBuildIdPollers'
  | 'listWorkflowRules'
  | 'recordWorkflowRuleApplication'
  | 'countWorkflows';

type TaskStartHistoryCacheMethods = 'listHistoryPage' | 'getWorkflowHistoryReadVersion';

export type TaskStartTransactionContext = Pick<EventStore, TaskStartTransactionMethods> &
  Partial<Pick<EventStore, TaskStartHistoryCacheMethods>>;

export type StartedEventFactory = (
  task: LeasedTask,
  workflow: WorkflowRecord,
  eventId: number,
  startedAt: number,
  transaction: TaskStartTransactionContext,
) => Uint8Array | StartedEventResult;

export interface WorkflowStickyQueueUpdate {
  taskQueue: string;
  scheduleToStartTimeoutMs: number;
  sessionActivityScheduledEventIds?: number[];
}

export interface WorkflowVisibilityProjectionOutboxItem extends WorkflowKey {
  revision: number;
  attempts: number;
  leaseUntil: number;
}

export interface WorkflowVisibilityProjectionClaimResult {
  items: WorkflowVisibilityProjectionOutboxItem[];
  failures: number;
}

export interface HistoryTaskRefreshOptions {
  /** Activity starts and buffered results can change the task plan without advancing the next event ID. */
  expectedStateTransitionCount: number | undefined;
  /** These activities keep their worker tokens while their timeout tasks are rebuilt. */
  runningActivityIds: ReadonlySet<number>;
}

export interface TaskInvalidation {
  kind: NewTask['kind'];
  scheduledEventId: number;
  timeoutType?: TimeoutKind;
  startedEventId?: number;
  attempt?: number;
  includeQueued?: boolean;
}

export type TaskInvalidations = TaskInvalidation | TaskInvalidation[];

export type StickyWorkflowTaskFallbackResult = 'requeued' | 'retry' | 'stale';

export interface WorkflowTimeSkippingAdvanceResult {
  taskCount: number;
  targetTime?: number;
}

export interface TestServiceTimeSkippingState {
  enabled: boolean;
  lockCount: number;
  currentTime: number;
}

export interface ChasmTimeSkippingTarget {
  blocked: boolean;
  targetTime?: number;
}

export interface TestServiceSleepRegistration {
  targetTime: number;
  state: TestServiceTimeSkippingState;
}

export interface TaskQueueConfigRecord {
  namespaceId: string;
  taskQueue: string;
  taskQueueType: number;
  config: Record<string, unknown>;
  updatedAt: number;
}

export interface TaskQueueStatsRecord {
  approximateBacklogCount: number;
  approximateBacklogAgeMs: number;
  tasksAddRate: number;
  tasksDispatchRate: number;
}

export interface WorkerConfigRecord {
  namespaceId: string;
  resourceId: string;
  workerInstanceKey: string;
  config: Record<string, unknown>;
  updatedAt: number;
}

export interface WorkerVersioningRulesRecord {
  namespaceId: string;
  taskQueue: string;
  assignmentRules: Array<Record<string, unknown>>;
  compatibleRedirectRules: Array<Record<string, unknown>>;
  conflictVersion: number;
  updatedAt: number;
  workerBuildIdCompatibilityUpdatedAt?: number;
}

export interface ArchivedWorkflowExecutionRecord {
  workflow: WorkflowRecord;
  history: Uint8Array[];
  archivedAt: number;
}

export type TaskEligibility = (
  task: LeasedTask,
  workflow: WorkflowRecord,
  transaction?: TaskStartTransactionContext,
) => boolean;

export interface WorkflowRetentionResult {
  deletedExecutionCount: number;
  expiredQueryIds: string[];
}

export type BatchOperationCreationResult = 'created' | 'already-exists' | 'max-concurrent';

export interface BatchOperationListCursor {
  startTime: number;
  jobId: string;
}

export interface BatchOperationListPosition {
  offset: number;
  after?: BatchOperationListCursor;
}

export interface BatchOperationListPage {
  records: BatchOperationRecord[];
  hasMore: boolean;
  nextOffset: number;
  nextCursor?: BatchOperationListCursor;
}

export interface WorkflowRuleListPosition {
  offset: number;
  cursor?: WorkflowRuleListCursor;
}

export interface WorkflowRuleListPage {
  records: WorkflowRuleRecord[];
  hasMore: boolean;
  nextOffset: number;
  nextCursor?: WorkflowRuleListCursor;
}

export interface WorkerDeploymentListCursor {
  deploymentName: string;
}

export interface WorkerDeploymentListPage {
  records: WorkerDeploymentRecord[];
  hasMore: boolean;
  nextCursor?: WorkerDeploymentListCursor;
}
export type WorkflowRuleCreationResult = 'created' | 'already-exists' | 'max-rules';

export type BackgroundQueueName =
  | 'history_timers'
  | 'schedules'
  | 'batch_operations'
  | 'namespace_deletions'
  | 'replication_outbox'
  | 'matching_task_outbox'
  | 'cassandra_history_outbox'
  | 'cassandra_history_deletion_outbox'
  | 'worker_versioning_projection_outbox'
  | 'visibility_projection_outbox'
  | 'chasm_tasks'
  | 'matching_tasks'
  | 'task_queue_user_data_replication_outbox'
  | 'inbound_task_queue_user_data_replication_outbox';

export type BackgroundQueueDepths = Partial<Record<BackgroundQueueName, number>>;

export interface FrontendHostLease {
  hostId: string;
  serviceAddress: string;
  leaseUntil: number;
}

export type ClusterServiceRole = 'frontend' | 'history' | 'matching' | 'worker';

export interface ClusterServiceMember {
  hostId: string;
  role: ClusterServiceRole;
  rpcAddress: string;
  rpcPort: number;
  sessionStartedAt: number;
  lastHeartbeatAt: number;
  leaseUntil: number;
}

/**
 * What completing a task changes besides appending its events, all in the same transaction as the append. Every
 * field is optional: undefined leaves that part of the workflow as it is, and null, where allowed, clears it.
 */
export interface CompleteTaskOptions {
  /** Check the workflow version under the write lock even when the completion appends no events. */
  expectedWorkflowVersion?: Pick<WorkflowRecord, 'nextEventId' | 'stateTransitionCount'>;
  /** The activity state that must still hold when a leased timeout commits. */
  activityTimeoutCheck?: { kind: 'unstarted' } | { kind: 'heartbeat'; updatedAt: number | undefined } | undefined;
  /** Validate the History and activity state used to decide a cancellation or retry. */
  activityCondition?: ActivityCommitCondition | undefined;
  /** Execution that owns the completing task when it differs from the workflow receiving appended history. */
  taskKey?: WorkflowKey | undefined;
  /** Tasks to create. */
  newTasks?: NewTask[] | undefined;
  /** The workflow's new status, for a completion that closes or pauses it. */
  status?: WorkflowRecord['status'] | undefined;
  /** Other tasks of the workflow that this completion makes obsolete. */
  invalidateTasks?: TaskInvalidations | undefined;
  /** A run started in the same transaction: continue-as-new, a retry or the next cron run. */
  successorWorkflow?: WorkflowStart | undefined;
  /** Results of Workflow Queries answered with this completion. */
  queryCompletions?: WorkflowQueryCompletion[] | undefined;
  /** Replaces the timeout tasks of the activity with this scheduled event ID by those in `newTasks`. */
  replaceActivityTimeoutsForScheduledEventId?: number | undefined;
  /** Sets the workflow's sticky task queue, or clears it (null). */
  stickyTaskQueueUpdate?: WorkflowStickyQueueUpdate | null | undefined;
  /** The workflow's new worker-versioning revision number. */
  versioningRevisionNumber?: number | undefined;
  /** Starts, completes or cancels the workflow's worker-versioning transition. */
  versioningTransition?: WorkflowVersioningTransitionUpdate | undefined;
  /** Sets an activity's execution state, or deletes it (null). */
  activityExecutionStateUpdate?: ActivityExecutionStateRecord | null | undefined;
  /** The workflow's new TemporalReportedProblems search attribute values. */
  reportedProblemsUpdate?: string[] | undefined;
  /** The workflow's new count of workflow task attempts since its last successful one. */
  workflowTaskAttemptsSinceLastSuccessUpdate?: number | undefined;
  /** Further per-workflow state changes (activity pause, request data, workflow rule applications). */
  mutation?: WorkflowTaskCompletionMutation | undefined;
  /** When the workflow's current workflow task started heartbeating, or null to clear it. */
  workflowTaskHeartbeatStartedAtUpdate?: number | null | undefined;
  /** Clears input events that were durably buffered while the completed Workflow Task was running. */
  clearBufferedWorkflowEvents?: boolean | undefined;
  /** Input events observed before constructing this completion, checked atomically before the commit. */
  expectedBufferedWorkflowEvents?: readonly Uint8Array[] | undefined;
}

/**
 * What completing a speculative Workflow Task changes along with appending its events. A speculative task has no
 * task row or token, so this is the part of {@link CompleteTaskOptions} that does not concern the completed task.
 */
export type CompleteSpeculativeWorkflowTaskOptions = Pick<CompleteTaskOptions,
  | 'newTasks' | 'status' | 'successorWorkflow' | 'stickyTaskQueueUpdate' | 'invalidateTasks' | 'activityCondition'
  | 'versioningRevisionNumber' | 'versioningTransition' | 'reportedProblemsUpdate'
  | 'workflowTaskAttemptsSinceLastSuccessUpdate' | 'workflowTaskHeartbeatStartedAtUpdate'>;

export interface EventStore {
  close(): void;
  setWorkflowHistoryLimitsProvider?(provider: WorkflowHistoryLimitsProvider): void;
  getBackgroundQueueDepths(now: number): BackgroundQueueDepths;
  isHistoryShardOwner(): boolean;
  isHistoryClusterLeader(): boolean;
  hasOwnedHistoryShards(): boolean;
  ownsHistoryShard(shardId: number): boolean;
  listOwnedHistoryShardIds(): number[];
  getHistoryShardInfo(shardId: number): HistoryShardInfo | undefined;
  listOpenWorkflowsByHistoryShard(
    shardId: number,
    pageSize: number,
    pageToken?: string,
  ): WorkflowShardWorkflowPage;
  listWorkflowUpdateAdmissions(
    shardId: number,
    pageSize: number,
    cursor?: WorkflowUpdateAdmissionCursor,
  ): WorkflowUpdateAdmissionPage;
  reconcileWorkflowUpdateAdmissions(
    key: WorkflowKey,
    expectedNextEventId: number,
    admissions: WorkflowUpdateAdmissionRecord[],
  ): boolean;
  getWorkflowUpdateAdmissionIndexVersion(shardId: number): number;
  setWorkflowUpdateAdmissionIndexVersion(shardId: number, version: number): void;
  getHistoryShardOwnerAddress(shardId: number): string | undefined;
  listHistoryTasks(query: HistoryTaskQuery): HistoryTaskRecord[];
  removeHistoryTask(query: HistoryTaskRemovalQuery): boolean;
  listTaskQueueTasks(query: HistoryTaskQueueQuery): HistoryTaskQueueRecord[];
  createChasmExecution(input: NewChasmExecution): boolean;
  getChasmExecutionWithVisibility(key: ChasmExecutionKey): ChasmExecutionListEntry | undefined;
  listChasmExecutions(filter: ChasmExecutionFilter, pageSize: number, offset: number): ChasmExecutionListEntry[];
  listChasmExecutionsPage(
    filter: ChasmExecutionFilter,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): ChasmExecutionPage;
  visitChasmExecutions(
    filter: ChasmExecutionFilter,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void>;
  hasChasmExecutions(filter: ChasmExecutionFilter): boolean;
  listActiveChasmExecutions(namespaceId: string, archetypeId: number): ChasmExecutionListEntry[];
  countChasmExecutions(filter: ChasmExecutionFilter): number;
  getChasmExecution(key: ChasmExecutionKey): ChasmExecutionRecord | undefined;
  getCurrentChasmExecution(namespaceId: string, businessId: string, archetypeId: number): ChasmExecutionRecord | undefined;
  getChasmExecutionByCreateRequest(
    namespaceId: string, businessId: string, archetypeId: number, requestId: string,
  ): ChasmExecutionRecord | undefined;
  getChasmUpdateWithStartRequest(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    requestId: string,
  ): ChasmExecutionRecord | undefined;
  listChasmNodes(key: ChasmExecutionKey): ChasmNodeRecord[];
  listChasmTasks(key: ChasmExecutionKey): ChasmTaskRecord[];
  leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow?: number,
  ): ChasmTaskRecord | undefined;
  getChasmTimeSkippingTarget(
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): ChasmTimeSkippingTarget;
  renewChasmTaskLease(id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number): boolean;
  completeChasmTask(id: string, leaseOwner: string, attempt: number): boolean;
  retryChasmTask(id: string, leaseOwner: string, attempt: number, availableAt: number): boolean;
  scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number): boolean;
  deleteChasmExecution(taskId: string, leaseOwner: string, attempt: number, taskTypeId: number): boolean;
  commitChasmTransition(input: ChasmTransitionCommit): boolean;
  commitChasmUpdateWithStart(input: ChasmUpdateWithStartCommit): ChasmUpdateWithStartCommitResult;
  listChasmReplicationBusinessKeys?(namespaceId: string): ChasmReplicationBusinessKey[];
  ensureNamespace(input: NewNamespace): NamespaceRecord;
  updateNamespace(input: NewNamespace): NamespaceRecord;
  softDeleteNamespace(namespaceId: string): boolean;
  restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): boolean;
  getNamespaceRestore(namespaceId: string): NamespaceRestoreRecord | undefined;
  updateNamespaceRestore(
    namespaceId: string,
    expectedRunId: string,
    restore: NamespaceRestoreRecord,
  ): boolean;
  hasPendingNamespaceSnapshot(namespaceId: string): boolean;
  deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): boolean;
  processDueNamespaceDeletions(now: number, limit: number): number;
  listDueNamespaceMatchingCleanups(now: number, limit: number): string[];
  finalizeNamespaceDeletion(namespaceId: string, now: number): boolean;
  listDueWorkflowRetention(now: number, limit: number, afterKey?: WorkflowKey): WorkflowKey[];
  processDueWorkflowRetention(now: number, limit: number, eligibleKeys?: WorkflowKey[]): WorkflowRetentionResult;
  scheduleChasmRetentionDeletions(now: number, limit: number, taskTypeId: number): number;
  getNamespaceByName(name: string): NamespaceRecord | undefined;
  getNamespaceById(id: string): NamespaceRecord | undefined;
  listNamespaces(): NamespaceRecord[];
  upsertFrontendHost(lease: FrontendHostLease): void;
  countActiveFrontendHosts(now: number): number;
  removeFrontendHost(hostId: string): void;
  upsertClusterServiceMember(member: ClusterServiceMember): void;
  listActiveClusterServiceMembers(now: number): ClusterServiceMember[];
  removeClusterServiceMember(hostId: string): void;
  getServerVersionInfo(): string | undefined;
  setServerVersionInfo(versionInfoJson: string): boolean;
  customSearchAttributesAreClusterScoped: boolean;
  setCustomSearchAttributesClusterScoped(enabled: boolean): void;
  listCustomSearchAttributes(namespaceId: string): Record<string, number>;
  addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): boolean;
  removeCustomSearchAttributes(namespaceId: string, names: string[]): boolean;
  createSchedule(schedule: ScheduleRecord): boolean;
  getSchedule(namespaceId: string, scheduleId: string): ScheduleRecord | undefined;
  listSchedules(namespaceId: string, pageSize: number, offset: number): ScheduleRecord[];
  listSchedulesAfter(namespaceId: string, pageSize: number, afterScheduleId?: string): ScheduleRecord[];
  listSchedulesByPaused(namespaceId: string, paused: boolean, pageSize: number, offset: number): ScheduleRecord[];
  listSchedulesByPausedAfter(
    namespaceId: string,
    paused: boolean,
    pageSize: number,
    afterScheduleId?: string,
  ): ScheduleRecord[];
  countSchedules(namespaceId: string): number;
  countSchedulesByPaused(namespaceId: string, paused: boolean): number;
  updateSchedule(schedule: ScheduleRecord, expectedConflictToken: Uint8Array): boolean;
  claimDueSchedules(now: number, pageSize: number): ScheduleRecord[];
  deleteSchedule(namespaceId: string, scheduleId: string, expectedConflictToken?: Uint8Array): boolean;
  createBatchOperation(operation: BatchOperationRecord, maxConcurrent?: number): BatchOperationCreationResult;
  getBatchOperation(namespaceId: string, jobId: string): BatchOperationRecord | undefined;
  listBatchOperations(namespaceId: string, pageSize: number, offset: number): BatchOperationRecord[];
  listBatchOperationPage(
    namespaceId: string,
    pageSize: number,
    position: BatchOperationListPosition,
    isVisible: (requestData: Uint8Array) => boolean,
  ): BatchOperationListPage;
  countBatchOperations(namespaceId: string): number;
  claimDueBatchOperations(now: number, pageSize: number, leaseMs: number): BatchOperationRecord[];
  updateBatchOperation(operation: BatchOperationRecord, expectedState: number): boolean;
  createNexusEndpoint(endpoint: NexusEndpointRecord): boolean;
  getNexusEndpoint(id: string): NexusEndpointRecord | undefined;
  getNexusEndpointByName(name: string): NexusEndpointRecord | undefined;
  listNexusEndpoints(name: string, pageSize: number, offset: number): NexusEndpointRecord[];
  updateNexusEndpoint(endpoint: NexusEndpointRecord, expectedVersion: number): boolean;
  deleteNexusEndpoint(id: string, expectedVersion: number): boolean;
  upsertRemoteCluster(cluster: RemoteClusterRecord): void;
  deleteRemoteCluster(clusterName: string): boolean;
  getRemoteClusterByName(clusterName: string): RemoteClusterRecord | undefined;
  listRemoteClusters(pageSize: number, offset: number): RemoteClusterRecord[];
  countRemoteClusters(): number;
  claimReplicationOutbox(now: number, leaseMs: number): ReplicationOutboxRecord | undefined;
  claimReplicationOutboxWithDiagnostics?(
    now: number,
    leaseMs: number,
  ): ReplicationOutboxClaimResult | Promise<ReplicationOutboxClaimResult>;
  completeReplicationOutbox(id: number, revision: number, leaseUntil: number): boolean;
  retryReplicationOutbox(id: number, revision: number, leaseUntil: number, availableAt: number, error: string): boolean;
  queueTaskQueueUserDataReplication(
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    dataBase64: string,
  ): TaskQueueUserDataReplicationResult;
  claimInboundTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): InboundTaskQueueUserDataReplicationOutboxRecord[];
  completeInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): boolean;
  retryInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean;
  claimMatchingTaskOutbox(now: number, leaseMs: number, limit: number): MatchingTaskOutboxRecord[];
  listMatchingTaskOutboxSnapshots(afterTaskId: string, limit: number): MatchingTaskSnapshot[];
  /**
   * Marks the task's snapshot delivered up to `revision`. Pass `undeliverableError` when the snapshot can never be
   * delivered (Matching rejected it as invalid): the row is retired all the same, and keeps the error for operators.
   */
  completeMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, undeliverableError?: string): boolean;
  retryMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, availableAt: number, error: string): boolean;
  claimWorkerVersioningProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkerVersioningProjectionOutboxRecord[];
  /** Retires the projection revision. Pass an error when Matching rejected its immutable payload as invalid. */
  completeWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    undeliverableError?: string,
  ): boolean;
  retryWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean;
  claimWorkflowVisibilityProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkflowVisibilityProjectionClaimResult['items'];
  claimWorkflowVisibilityProjectionOutboxWithDiagnostics?(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkflowVisibilityProjectionClaimResult | Promise<WorkflowVisibilityProjectionClaimResult>;
  completeWorkflowVisibilityProjectionOutbox(key: WorkflowKey, revision: number, leaseUntil: number): boolean;
  retryWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean;
  getWorkflowVisibilitySnapshot(key: WorkflowKey): WorkflowVisibilityDocument | undefined;
  getTaskStartInfo(taskId: string): TaskStartInfo | undefined;
  startQueuedTaskAndAppendHistory(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: StartedEventFactory,
    expectedMatchingRevision: number,
  ): LeasedTaskStartResult | undefined;
  leaseQueuedMatchingTask(
    taskId: string,
    expectedKind: Extract<MatchingTaskKind, 'workflow-query' | 'nexus' | 'nexus-cancel' | 'nexus-handler-callback'>,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    expectedMatchingRevision: number,
  ): LeasedTask | undefined;
  applyReplicationSnapshot(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence?: number,
  ): 'applied' | 'stale' | 'deferred';
  createWorkerDeployment(deployment: WorkerDeploymentRecord): boolean;
  getWorkerDeployment(namespaceId: string, name: string): WorkerDeploymentRecord | undefined;
  listWorkerDeployments(namespaceId: string, pageSize: number, offset: number): WorkerDeploymentRecord[];
  listWorkerDeploymentsPage(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): WorkerDeploymentListPage;
  countWorkerDeployments(namespaceId: string): number;
  updateWorkerDeployment(deployment: WorkerDeploymentRecord, expectedConflictVersion: number): boolean;
  deleteWorkerDeployment(namespaceId: string, name: string): boolean;
  createWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): boolean;
  getWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): WorkerDeploymentVersionRecord | undefined;
  listWorkerDeploymentVersions(namespaceId: string, deploymentName: string): WorkerDeploymentVersionRecord[];
  updateWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): boolean;
  deleteWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): boolean;
  createWorkflowRule(rule: WorkflowRuleRecord, maxWorkflowRules: number): WorkflowRuleCreationResult;
  getWorkflowRule(namespaceId: string, ruleId: string): WorkflowRuleRecord | undefined;
  getWorkflowRuleByRequest(namespaceId: string, requestId: string): WorkflowRuleRecord | undefined;
  listWorkflowRules(namespaceId: string, pageSize: number, offset: number): WorkflowRuleRecord[];
  listWorkflowRulesPage(
    namespaceId: string,
    pageSize: number,
    position: WorkflowRuleListPosition,
    isVisible: (record: WorkflowRuleRecord) => boolean,
  ): WorkflowRuleListPage;
  listDueWorkflowRules(now: number, limit: number, namespaceIds: readonly string[]): WorkflowRuleRecord[];
  setWorkflowRuleExpirations(
    namespaceId: string,
    updates: readonly WorkflowRuleExpirationUpdate[],
  ): boolean;
  countWorkflowRules(namespaceId: string): number;
  deleteWorkflowRule(namespaceId: string, ruleId: string, expectedRuleData?: Uint8Array): boolean;
  hasWorkflowRuleApplication(namespaceId: string, ruleId: string, key: WorkflowKey, scheduledEventId: number): boolean;
  recordWorkflowRuleApplication(namespaceId: string, ruleId: string, key: WorkflowKey, scheduledEventId: number): void;
  observeWorkerDeploymentPoller(poller: WorkerDeploymentPollerRecord): void;
  listWorkerDeploymentPollers(namespaceId: string, deploymentName: string, buildId: string): WorkerDeploymentPollerRecord[];
  listWorkerDeploymentPollersByQueue(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): WorkerDeploymentPollerRecord[];
  recordWorkerHeartbeatIfAbsent(heartbeat: WorkerHeartbeatRecord): boolean;
  updateWorkerHeartbeatIfCurrent(current: WorkerHeartbeatRecord, next: WorkerHeartbeatRecord): boolean;
  getWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): WorkerHeartbeatRecord | undefined;
  deleteWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): void;
  deleteWorkerHeartbeatIfCurrent(heartbeat: WorkerHeartbeatRecord): boolean;
  pruneExpiredWorkerHeartbeats(namespaceId: string, cutoffTime: number, limit: number): number;
  listWorkerHeartbeats(
    namespaceId: string,
    pageSize: number,
    offset: number,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): WorkerHeartbeatRecord[];
  countWorkerHeartbeats(
    namespaceId: string,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): number;
  recordWorkerHeartbeatGroupIfAbsent(group: WorkerHeartbeatGroupRecord): boolean;
  updateWorkerHeartbeatGroupIfCurrent(
    current: WorkerHeartbeatGroupRecord,
    next: WorkerHeartbeatGroupRecord,
  ): boolean;
  getWorkerHeartbeatGroup(namespaceId: string, workerGroupingKey: string): WorkerHeartbeatGroupRecord | undefined;
  listExpiredWorkerHeartbeatGroups(now: number, limit: number): WorkerHeartbeatGroupRecord[];
  observeTaskQueuePoller(poller: TaskQueuePollerRecord): void;
  recordTaskQueuePollerTarget(poller: TaskQueuePollerTargetRecord): void;
  getTaskQueuePollerTargetSummary(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): TaskQueuePollerTargetSummary;
  listTaskQueuePollers(namespaceId: string, taskQueue: string, taskQueueType: number, sinceTime: number): TaskQueuePollerRecord[];
  deleteTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
    workerIdentity: string,
  ): number;
  getTaskQueueStats(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
  ): TaskQueueStatsRecord;
  getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: TaskEligibility,
  ): Record<number, TaskQueueStatsRecord>;
  getTaskQueueConfig(namespaceId: string, taskQueue: string, taskQueueType: number): TaskQueueConfigRecord | undefined;
  setTaskQueueConfig(record: TaskQueueConfigRecord): void;
  getWorkerConfig(namespaceId: string, resourceId: string, workerInstanceKey?: string): Record<string, unknown>;
  getWorkerConfigLayer(namespaceId: string, resourceId: string, workerInstanceKey?: string): Record<string, unknown>;
  setWorkerConfig(record: WorkerConfigRecord): void;
  getWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string): string[][];
  setWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string, sets: string[][], updatedAt: number): void;
  mutateWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    mutate: (sets: string[][]) => string[][],
    updatedAt: number,
  ): string[][];
  getWorkerVersioningRules(namespaceId: string, taskQueue: string): WorkerVersioningRulesRecord;
  updateWorkerVersioningRules(record: WorkerVersioningRulesRecord, expectedVersion: number): boolean;
  observeWorkerBuildIdPoller(poller: WorkerBuildIdPollerRecord): void;
  hasWorkerBuildIdPoller(namespaceId: string, taskQueue: string, buildId: string): boolean;
  listWorkerBuildIdPollers(namespaceId: string, taskQueue?: string, buildId?: string): WorkerBuildIdPollerRecord[];
  listWorkerBuildIdVersioningTaskQueues(namespaceId: string, buildId: string): string[];
  listWorkerBuildIdTaskQueues(namespaceId: string, buildId: string): string[];
  startWorkflow(input: WorkflowStart): boolean;
  terminateWorkflowAndStartSuccessor(
    currentKey: WorkflowKey,
    expectedNextEventId: number,
    terminationEvents: Uint8Array[],
    terminationTasks: NewTask[],
    successor: WorkflowStart,
  ): boolean;
  resetWorkflowExecution(
    currentKey: WorkflowKey | undefined,
    currentEvents: Uint8Array[],
    reset: WorkflowStart,
    invalidateCurrentTasks?: TaskInvalidation,
    currentTasks?: NewTask[],
  ): boolean;
  getWorkflowByStartRequest(namespaceId: string, workflowId: string, requestId: string): WorkflowRecord | undefined;
  getCurrentWorkflow(namespaceId: string, workflowId: string): WorkflowRecord | undefined;
  listWorkflows(namespaceId: string, filter: WorkflowFilter, pageSize: number, offset: number): WorkflowRecord[];
  listWorkflowsAcrossNamespaces(filter: WorkflowFilter, pageSize: number, offset: number): WorkflowRecord[];
  listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<WorkflowRecord>;
  listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<WorkflowRecord>;
  countWorkflows(namespaceId: string, filter: WorkflowFilter): number;
  countWorkflowsAcrossNamespaces(filter: WorkflowFilter): number;
  countWorkflowsByStatus(namespaceId: string, filter: WorkflowFilter): Array<{ status: WorkflowStatus; count: number }>;
  countWorkflowsAcrossNamespacesByStatus(filter: WorkflowFilter): Array<{ status: WorkflowStatus; count: number }>;
  countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Array<{ value: string; count: number }>;
  getArchivedWorkflow(key: WorkflowKey, includeHistory?: boolean): ArchivedWorkflowExecutionRecord | undefined;
  listArchivedWorkflows(namespaceId: string, filter: WorkflowFilter, pageSize: number, offset: number): ArchivedWorkflowExecutionRecord[];
  listArchivedWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<ArchivedWorkflowExecutionRecord>;
  countArchivedWorkflows(namespaceId: string, filter: WorkflowFilter): number;
  listTimeSkippingWorkflows(ownedOnly?: boolean): WorkflowRecord[];
  removeTimeSkippingWorkflow(key: WorkflowKey): void;
  hasWorkflowInFlightTasks(key: WorkflowKey, upToTime?: number, allowWorkflowStartBackoff?: boolean): boolean;
  advanceWorkflowTimeSkippingTasks(
    key: WorkflowKey,
    targetTime: number,
    now: number,
    requireTestServiceTimeSkippingUnlocked?: boolean,
    allowWorkflowStartBackoff?: boolean,
    allowWorkflowTimeoutSkipping?: boolean,
  ): WorkflowTimeSkippingAdvanceResult;
  initializeTestServiceTimeSkipping(initialTime: number, enabled: boolean, reset: boolean): void;
  getTestServiceTimeSkippingState(now: number): TestServiceTimeSkippingState | undefined;
  lockTestServiceTimeSkipping(now: number): TestServiceTimeSkippingState | undefined;
  unlockTestServiceTimeSkipping(now: number): TestServiceTimeSkippingState | undefined;
  advanceTestServiceTimeSkipping(targetTime: number, now: number): TestServiceTimeSkippingState | undefined;
  createTestServiceSleep(id: string, durationMs: number, now: number, unlockTimeSkipping: boolean): TestServiceSleepRegistration | undefined;
  registerTestServiceSleep(id: string, targetTime: number, now: number): TestServiceTimeSkippingState | undefined;
  removeTestServiceSleep(id: string): void;
  nextTestServiceSleepTarget(): number | undefined;
  countQueuedTasks(namespaceId: string, taskQueue: string, kind: NewTask['kind']): number;
  hasQueuedWorkflowTask(key: WorkflowKey): boolean;
  recordActivityHeartbeat(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    details: Uint8Array,
    leaseMs: number,
    countHeartbeat?: boolean,
  ): boolean;
  getActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): ActivityHeartbeatRecord | undefined;
  clearActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): void;
  copyActivityHeartbeat(key: WorkflowKey, fromScheduledEventId: number, toScheduledEventId: number, preserve: boolean): void;
  getActivityPause(key: WorkflowKey, scheduledEventId: number): ActivityPauseRecord | undefined;
  setActivityPause(pause: ActivityPauseRecord): void;
  getActivityExecutionState(key: WorkflowKey, scheduledEventId: number): ActivityExecutionStateRecord | undefined;
  setActivityExecutionState(state: ActivityExecutionStateRecord): void;
  clearActivityExecutionState(key: WorkflowKey, scheduledEventId: number): void;
  refreshActivityTimeoutTasks(key: WorkflowKey, scheduledEventId: number, tasks: NewTask[]): void;
  enqueueWorkflowQuery(
    key: WorkflowKey,
    taskQueue: string,
    queryId: string,
    queryData: Uint8Array,
    expiresAt: number,
    createQueryTask?: WorkflowQueryTaskCreation,
    historySummary?: WorkflowQueryTaskPolicySummary,
    allowTerminated?: boolean,
  ): WorkflowQueryEnqueueResult;
  listPendingWorkflowQueries(key: WorkflowKey): WorkflowQueryRecord[];
  countPendingWorkflowQueries(key: WorkflowKey): number;
  getWorkflowQuery(queryId: string): WorkflowQueryRecord | undefined;
  expireWorkflowQuery(queryId: string): void;
  requeueWorkflowQuery(taskToken: string): boolean;
  getWorkflow(key: WorkflowKey): WorkflowRecord | undefined;
  getWorkflowTaskVersion(key: WorkflowKey, scheduledEventId: number, taskId?: string): number | undefined;
  clearWorkflowStickyTaskQueue(key: WorkflowKey): boolean;
  listStaleStickyWorkflowTasks(namespaceId: string, taskQueue: string): WorkflowRecord[];
  listStaleStickyWorkflowTasksPage(
    namespaceId: string,
    taskQueue: string,
    pageSize: number,
    pageToken?: string,
  ): StaleStickyWorkflowTaskPage;
  clearStaleStickyWorkflowTask(key: WorkflowKey, expectedStickyTaskQueue: string): boolean;
  clearStaleStickyWorkflowTasks(
    namespaceId: string,
    taskQueue: string,
    shouldRedirect: (workflow: WorkflowRecord) => boolean,
  ): number;
  shutdownWorkerStickyTaskQueue(namespaceId: string, stickyTaskQueue: string): number;
  rescheduleSessionWorkerLossTimeouts(namespaceId: string, workerQueue: string, availableAt: number): number;
  fallbackStickyWorkflowTask(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    expectedNextEventId: number,
    events: Uint8Array[],
    retryTask: NewTask,
  ): StickyWorkflowTaskFallbackResult;
  deleteWorkflow(key: WorkflowKey): boolean;
  forceDeleteWorkflow(key: WorkflowKey): boolean;
  listHistory(key: WorkflowKey): Uint8Array[];
  listBufferedWorkflowEvents(key: WorkflowKey): Uint8Array[];
  /** Reads the ordered tail of the buffer using its durable sequence IDs. */
  listBufferedWorkflowEventsPage?(key: WorkflowKey, afterSequenceId: number, limit: number):
    Array<{ sequenceId: number; eventData: Uint8Array }>;
  getBufferedWorkflowEventsReadVersion?(key: WorkflowKey): string | undefined;
  listWorkflowHistoryBatchesPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
    archived?: boolean,
    branchToken?: Uint8Array,
  ): WorkflowHistoryBatch[];
  getWorkflowVersionHistories(key: WorkflowKey): WorkflowVersionHistories | undefined;
  listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number, archived?: boolean): Uint8Array[];
  getWorkflowHistoryReadVersion?(key: WorkflowKey): string | undefined;
  listHistoryPageReverse(key: WorkflowKey, beforeEventId: number, pageSize: number, archived?: boolean): Uint8Array[];
  getWorkflowHistoryChangeVersion(key: WorkflowKey): number;
  waitForWorkflowHistoryChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void>;
  getWorkflowStateChangeVersion(key: WorkflowKey): number;
  waitForWorkflowStateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void>;
  getWorkflowUpdateChangeVersion(key: WorkflowKey): number;
  waitForWorkflowUpdateChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void>;
  getHistoryEvent(key: WorkflowKey, eventId: number): Uint8Array | undefined;
  getPreviousWorkflowTaskStartedEventId(key: WorkflowKey, beforeEventId: number): number;
  appendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks?: NewTask[],
    status?: WorkflowRecord['status'],
    invalidateTasks?: TaskInvalidations,
  ): void;
  refreshHistoryTasks(
    key: WorkflowKey,
    tasks: NewTask[],
    expectedNextEventId: number,
    taskKinds: readonly TaskKind[],
    options?: HistoryTaskRefreshOptions,
  ): boolean;
  appendSignalHistory(
    key: WorkflowKey,
    expectedNextEventId: number,
    events: Uint8Array[],
    newTasks?: NewTask[],
    status?: WorkflowStatus,
    requestDeduplication?: WorkflowRequestDeduplication,
    invalidateTasks?: TaskInvalidations,
    mutation?: WorkflowSignalAppendMutation,
  ): WorkflowSignalAppendResult;
  reopenWorkflow(
    key: WorkflowKey,
    events: Uint8Array[],
    newTasks: NewTask[],
    status: WorkflowRecord['status'],
    mutation?: WorkflowReopenMutation,
  ): WorkflowSignalAppendResult;
  getActivityExecutionOptions(key: WorkflowKey): Uint8Array | undefined;
  setActivityExecutionOptions(key: WorkflowKey, optionsData: Uint8Array): void;
  clearActivityExecutionOptions(key: WorkflowKey): void;
  getScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Uint8Array | undefined;
  setScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number, optionsData: Uint8Array): void;
  clearScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): void;
  hasActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): boolean;
  recordActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): void;
  getActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): Uint8Array | undefined;
  recordActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string, requestData: Uint8Array): void;
  clearActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): void;
  updateQueuedActivityTask(key: WorkflowKey, scheduledEventId: number, taskQueue?: string, availableAt?: number, attempt?: number): void;
  enqueueTask(task: NewTask): string;
  leaseTask(namespaceId: string, taskQueue: string, kind: NewTask['kind'], owner: string, leaseMs: number,
    shouldStop?: () => boolean): LeasedTask | undefined;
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
  ): { task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined;
  startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: StartedEventFactory,
  ): LeasedTaskStartResult | undefined;
  getTaskByToken(taskToken: string): LeasedTask | undefined;
  getNexusTaskByToken(taskToken: string): LeasedTask | undefined;
  getTaskState(
    key: WorkflowKey,
    scheduledEventId: number,
    kind: NewTask['kind'],
    timeoutType?: NewTask['timeoutType'],
  ): TaskStateRecord | undefined;
  getLeasedWorkflowTask(key: WorkflowKey, scheduledEventId: number): LeasedTask | undefined;
  getLeasedActivityTask(key: WorkflowKey, scheduledEventId: number): LeasedTask | undefined;
  completeTask(taskToken: string): void;
  listCallbackDeliveries(key: WorkflowKey, trigger?: CallbackDeliveryRecord['trigger']): CallbackDeliveryRecord[];
  discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateId: string): void;
  getCallbackDelivery(id: string): CallbackDeliveryRecord | undefined;
  leaseCallbackDelivery(namespaceId: string, now: number, leaseMs: number): CallbackDeliveryRecord | undefined;
  scheduleCallbackHandlerTask(deliveryId: string, leaseOwner: string, task: NewTask): boolean;
  finishCallbackHandlerTask(
    taskToken: string,
    completedAt: number,
    outcome: { success: boolean; permanentFailure?: boolean; retryAt?: number; failure?: Record<string, unknown> },
  ): boolean;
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
  ): boolean;
  completeTaskAndAppendHistory(
    taskToken: string,
    key: WorkflowKey,
    events: Uint8Array[],
    options?: CompleteTaskOptions,
  ): boolean;
  completeSpeculativeWorkflowTaskAndAppendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    options?: CompleteSpeculativeWorkflowTaskOptions,
  ): boolean;
  requeueExpiredTasks(now: number): number;
}

export type AsyncEventStore = {
  [K in keyof EventStore]: EventStore[K] extends (...args: infer A) => infer R
    ? (...args: A) => Promise<Awaited<R>>
    : EventStore[K];
};

type AsyncMethods<T> = {
  [K in keyof T]: T[K] extends (...args: infer A) => infer R
    ? (...args: A) => Promise<Awaited<R>>
    : never;
};

type AsyncTaskStartHistoryCacheMethods = {
  listHistoryPage: (...args: Parameters<EventStore['listHistoryPage']>) =>
    Promise<Awaited<ReturnType<EventStore['listHistoryPage']>>>;
  getWorkflowHistoryReadVersion: (
    ...args: Parameters<NonNullable<EventStore['getWorkflowHistoryReadVersion']>>
  ) => Promise<Awaited<ReturnType<NonNullable<EventStore['getWorkflowHistoryReadVersion']>>>>;
};

/**
 * Transaction-scoped reads and writes exposed to async task-start callbacks.
 * Implementations must bind every method to the transaction that also records
 * the task lease and workflow history event.
 */
export type AsyncTaskStartTransactionContext = AsyncMethods<Pick<EventStore, TaskStartTransactionMethods>> &
  Partial<AsyncTaskStartHistoryCacheMethods>;

export function asyncTaskStartTransactionContext(
  transaction: TaskStartTransactionContext,
): AsyncTaskStartTransactionContext {
  return new Proxy(transaction, {
    get(target, property) {
      const value: unknown = Reflect.get(target, property, target);
      if (typeof value !== 'function') return value;
      return (...args: unknown[]) => Promise.resolve().then(() => Reflect.apply(value, target, args));
    },
  }) as unknown as AsyncTaskStartTransactionContext;
}

export type AsyncStartedEventFactory = (
  task: LeasedTask,
  workflow: WorkflowRecord,
  eventId: number,
  startedAt: number,
  transaction: AsyncTaskStartTransactionContext,
) => Uint8Array | StartedEventResult | Promise<Uint8Array | StartedEventResult>;

export type AsyncTaskEligibility = (
  task: LeasedTask,
  workflow: WorkflowRecord,
  transaction?: AsyncTaskStartTransactionContext,
) => boolean | Promise<boolean>;

export type AsyncTaskLeaseDuration = number | ((
  task: LeasedTask,
  workflow: WorkflowRecord,
  transaction?: AsyncTaskStartTransactionContext,
) => number | Promise<number>);

/**
 * Native asynchronous implementations use this contract for storage calls
 * whose callbacks participate in a database transaction. `AsyncEventStore`
 * remains the adapter shape for synchronous stores such as SQLite while those
 * stores are migrated to the same transaction boundary.
 */
export type NativeAsyncEventStore = Omit<AsyncEventStore,
  | 'listChasmReplicationBusinessKeys'
  | 'listBufferedWorkflowEventsPage'
  | 'getBufferedWorkflowEventsReadVersion'
  | 'getWorkflowHistoryReadVersion'
  | 'getTaskQueueStatsByPriority'
  | 'leaseTaskAndAppendHistory'
  | 'startLeasedTaskAndAppendHistory'
  | 'startQueuedTaskAndAppendHistory'
  | 'listTaskQueueTasks'
  | 'claimMatchingTaskOutbox'
  | 'completeMatchingTaskOutbox'
  | 'retryMatchingTaskOutbox'
> & {
  /** Returns the ranges currently verified as owned in one storage read. */
  listOwnedHistoryShardRanges?(): Promise<HistoryShardRange[]>;
  /** Initializes an empty shard's index and reads the first page under one shard lease. */
  prepareWorkflowUpdateRecoveryPage?(shardId: number, pageSize: number):
    Promise<{ indexVersion: number; page?: WorkflowUpdateAdmissionPage }>;
  /** Initializes and returns shards with no admission state, under their local ownership locks. */
  prepareEmptyWorkflowUpdateRecoveryShards?(shardIds: readonly number[]): Promise<Map<number, number>>;
  listBufferedWorkflowEventsPage?(key: WorkflowKey, afterSequenceId: number, limit: number):
    Promise<Array<{ sequenceId: number; eventData: Uint8Array }>>;
  getBufferedWorkflowEventsReadVersion?(key: WorkflowKey): Promise<string | undefined>;
  getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: AsyncTaskEligibility,
  ): Promise<Record<number, TaskQueueStatsRecord>>;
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
  ): Promise<{ task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined>;
  startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined>;
  startQueuedTaskAndAppendHistory(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
    expectedMatchingRevision: number,
  ): Promise<LeasedTaskStartResult | undefined>;
  getWorkflowHistoryReadVersion?(key: WorkflowKey): Promise<string | undefined>;
  listChasmReplicationBusinessKeys?(namespaceId: string): Promise<ChasmReplicationBusinessKey[]>;
} & Partial<Pick<AsyncEventStore,
  | 'listTaskQueueTasks'
  | 'claimMatchingTaskOutbox'
  | 'completeMatchingTaskOutbox'
  | 'retryMatchingTaskOutbox'
>> & Partial<CassandraHistoryOutboxStore>;

export interface CassandraHistoryOutboxBatchResult {
  processed: number;
  failures: number;
}

export interface CassandraHistoryOutboxStore {
  processCassandraHistoryOutboxBatch(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<CassandraHistoryOutboxBatchResult>;
}

export type NativeAsyncTransactionMethods = Pick<NativeAsyncEventStore,
  | 'getTaskQueueStatsByPriority'
  | 'leaseTaskAndAppendHistory'
  | 'startLeasedTaskAndAppendHistory'
  | 'startQueuedTaskAndAppendHistory'
>;

export function asyncifyNativeEventStore(
  store: EventStore,
  transactions: NativeAsyncTransactionMethods,
): NativeAsyncEventStore {
  let pending = Promise.resolve();
  const visitorContext = new AsyncLocalStorage<{ allowReads: boolean }>();
  const visitorReadMethods = new Set<PropertyKey>([
    'getChasmExecution',
    'getChasmExecutionWithVisibility',
    'listChasmNodes',
  ]);
  const schedule = <T>(operation: () => T | Promise<T>, visitor = false): Promise<T> => {
    const result = pending.then(() => {
      if (!visitor) return operation();
      const context = { allowReads: false };
      return visitorContext.run(context, async () => {
        try {
          return await operation();
        } finally {
          context.allowReads = false;
        }
      });
    });
    pending = result.then(() => undefined, () => undefined);
    return result;
  };

  return new Proxy(store, {
    get(target, property) {
      const transactionMethod: unknown = Reflect.get(transactions, property, transactions);
      if (typeof transactionMethod === 'function') {
        return (...args: unknown[]) => schedule(() => Reflect.apply(transactionMethod, transactions, args));
      }
      const value: unknown = Reflect.get(target, property, target);
      if (typeof value !== 'function') return value;
      if (property === 'waitForWorkflowHistoryChange' || property === 'waitForWorkflowStateChange' ||
        property === 'waitForWorkflowUpdateChange') {
        return (...args: unknown[]) => Reflect.apply(value, target, args);
      }
      if (property === 'visitChasmExecutions') {
        return (...args: unknown[]) => {
          const visitor = args[1] as (entry: ChasmExecutionListEntry) => void | Promise<void>;
          let started = false;
          let releaseQueueSlot: (() => void) | undefined;
          const visitEntry = async (entry: ChasmExecutionListEntry): Promise<void> => {
            releaseQueueSlot?.();
            releaseQueueSlot = undefined;
            if (!started) {
              started = true;
              pending = Promise.resolve();
            }
            const context = visitorContext.getStore();
            if (context) context.allowReads = true;
            try {
              await visitor(entry);
            } finally {
              if (context) context.allowReads = false;
            }
            const queuedOperations = pending;
            const queueSlot = new Promise<void>(resolve => { releaseQueueSlot = resolve; });
            pending = queuedOperations.then(() => queueSlot);
            await queuedOperations;
          };
          return schedule(() => Reflect.apply(value, target, [args[0], visitEntry]), true)
            .finally(() => releaseQueueSlot?.());
        };
      }
      return (...args: unknown[]) => {
        const operation = () => Reflect.apply(value, target, args);
        if (visitorContext.getStore()?.allowReads && visitorReadMethods.has(property)) {
          return Promise.resolve().then(operation);
        }
        return schedule(operation);
      };
    },
  }) as unknown as NativeAsyncEventStore;
}

export function asyncifyEventStore(store: EventStore): AsyncEventStore {
  return new Proxy(store, {
    get(target, property, receiver) {
      const value: unknown = Reflect.get(target, property, receiver);
      if (typeof value !== 'function') return value;
      return (...args: unknown[]) => Promise.resolve().then(() => Reflect.apply(value, target, args));
    },
  }) as unknown as AsyncEventStore;
}
