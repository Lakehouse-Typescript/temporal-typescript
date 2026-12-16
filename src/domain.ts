export type WorkflowStatus =
  | 'running'
  | 'completed'
  | 'failed'
  | 'canceled'
  | 'terminated'
  | 'continued-as-new'
  | 'timed-out'
  | 'paused';

export type WorkflowSignalAppendResult = 'appended' | 'retry' | 'duplicate';

export type WorkflowRequestDeduplication = Readonly<{
  requestType: string;
  requestId: string;
}>;

export type TaskKind =
  | 'workflow'
  | 'workflow-query'
  | 'activity'
  | 'timer'
  | 'timeout'
  | 'child-start'
  | 'child-close'
  | 'parent-close'
  | 'external-signal'
  | 'external-cancel'
  | 'nexus'
  | 'nexus-cancel'
  | 'nexus-handler-callback'
  | 'nexus-external'
  | 'nexus-external-cancel'
  | 'nexus-http-callback'
  | 'worker-command';
export const workflowTaskRefreshKinds = [
  'workflow',
  'activity',
  'timer',
  'timeout',
  'child-start',
  'child-close',
  'parent-close',
  'external-signal',
  'external-cancel',
  'nexus',
  'nexus-cancel',
  'nexus-external',
  'nexus-external-cancel',
  'worker-command',
] as const satisfies readonly TaskKind[];
export type MatchingTaskKind = Extract<TaskKind,
  'workflow' | 'workflow-query' | 'activity' | 'nexus' | 'nexus-cancel' | 'nexus-handler-callback'>;
export type MatchingTaskDropReason = 'not_found' | 'expired_read' | 'auto_reset';
export type TaskStatus = 'queued' | 'leased' | 'completed';
export type CallbackDeliveryState = 'standby' | 'scheduled' | 'backing-off' | 'failed' | 'succeeded' | 'blocked';
export type CallbackTriggerKind =
  | 'workflow-closed'
  | 'activity-closed'
  | 'nexus-operation-completed'
  | 'workflow-update-completed';

export interface CallbackDeliveryRecord extends WorkflowKey {
  id: string;
  callback: Record<string, unknown>;
  trigger: CallbackTriggerKind;
  updateId?: string;
  registrationEventId: number;
  callbackIndex: number;
  registrationTime: number;
  state: CallbackDeliveryState;
  attempt: number;
  lastAttemptCompleteTime?: number;
  lastAttemptFailure?: Record<string, unknown>;
  nextAttemptScheduleTime?: number;
  blockedReason: string;
  requestId: string;
  triggerEventId?: number;
  leaseOwner?: string;
  leaseUntil?: number;
}
export interface TaskStateRecord {
  state: TaskStatus;
  attempt: number;
  availableAt: number;
  triggerEventId?: number;
}
export type TimeoutKind =
  | 'workflow-execution'
  | 'workflow-run'
  | 'workflow-start-delay'
  | 'workflow-task'
  | 'workflow-sticky-schedule-to-start'
  | 'session-worker-loss'
  | 'activity-schedule-to-close'
  | 'activity-schedule-to-start'
  | 'activity-start-to-close'
  | 'activity-heartbeat'
  | 'nexus-schedule-to-close'
  | 'nexus-schedule-to-start'
  | 'nexus-start-to-close';

export interface WorkflowKey {
  namespaceId: string;
  workflowId: string;
  runId: string;
}

export interface WorkflowUpdateAdmissionRecord extends WorkflowKey {
  updateId: string;
  admittedEventId: number;
  admittedAt: number;
}

export interface WorkflowUpdateAdmissionCursor extends WorkflowKey {
  updateId: string;
}

export interface WorkflowUpdateAdmissionPage {
  records: WorkflowUpdateAdmissionRecord[];
  nextCursor?: WorkflowUpdateAdmissionCursor;
}

export interface WorkflowShardWorkflowPage {
  records: WorkflowRecord[];
  nextPageToken?: string;
}

export interface SpeculativeWorkflowTask extends WorkflowKey {
  taskQueue: string;
  createdAt: number;
  attempt: number;
}

export const SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT_MS = 5_000;

export interface WorkflowRecord extends WorkflowKey {
  historyShardId?: number;
  /** The request ID of the StartWorkflowExecution (or signal-with-start, reset, continue-as-new) that created the run. */
  startRequestId?: string;
  startFailoverVersion?: number;
  workflowType: string;
  taskQueue: string;
  stickyTaskQueue: string;
  stickyScheduleToStartTimeoutMs: number;
  status: WorkflowStatus;
  nextEventId: number;
  startTime: number;
  executionTime?: number;
  closeTime: number | null;
  historySizeBytes?: number;
  stateTransitionCount?: number;
  workflowTaskAttempt?: number;
  workflowTaskAttemptsSinceLastSuccess?: number;
  workflowTaskHeartbeatStartedAt?: number;
  reportedProblems?: string[];
  versioningRevisionNumber?: number;
  versioningTransitionActive?: boolean;
  versioningTransitionTarget?: WorkerDeploymentTargetRecord | null;
  transientWorkflowTask?: {
    scheduledEventId: number;
    startedEventId: number;
    attempt: number;
  };
}

export type ChasmLifecycleState = 'running' | 'paused' | 'completed' | 'failed';
export type ChasmNodeKind = 'component' | 'data' | 'collection' | 'pointer';
export type ChasmTaskKind = 'pure' | 'side-effect' | 'system';
export type ChasmTaskStatus = 'queued' | 'leased' | 'completed';

export interface ChasmExecutionKey {
  namespaceId: string;
  businessId: string;
  runId: string;
  archetypeId: number;
}

export type ChasmRefConsistencyLevel = 'execution-last-update' | 'component-creation' | 'current-run';

export interface ChasmComponentRef {
  key: ChasmExecutionKey;
  path: string[];
  initialTransitionCount: number;
  lastUpdateTransitionCount: number;
}

export interface ChasmExecutionRecord extends ChasmExecutionKey {
  historyShardId: number;
  createRequestId: string;
  state: ChasmLifecycleState;
  transitionCount: number;
  startTime: number;
  lastUpdateTime: number;
  closeTime?: number;
  data?: Uint8Array;
  dataEncoding: string;
}

export interface ChasmNodeRecord extends ChasmExecutionKey {
  path: string[];
  typeId: number;
  kind: ChasmNodeKind;
  initialTransitionCount: number;
  lastUpdateTransitionCount: number;
  metadata: Uint8Array;
  metadataEncoding: string;
  data?: Uint8Array;
  dataEncoding: string;
}

export interface ChasmTaskRecord extends ChasmExecutionKey {
  id: string;
  path: string[];
  taskTypeId: number;
  kind: ChasmTaskKind;
  destination: string;
  scheduledTime?: number;
  availableAt: number;
  transitionCount: number;
  transitionOffset: number;
  state: ChasmTaskStatus;
  attempt: number;
  data?: Uint8Array;
  dataEncoding: string;
  leaseOwner?: string;
  leaseUntil?: number;
}

export interface ChasmTaskClaim {
  id: string;
  leaseOwner: string;
  attempt: number;
}

export interface ChasmVisibilitySnapshot {
  memo?: Uint8Array;
  searchAttributes: Record<string, unknown>;
  searchAttributeTypes: Record<string, number>;
}

export interface ChasmExecutionFilter {
  namespaceId: string;
  archetypeId: number;
  businessId?: string;
  runId?: string;
  state?: ChasmLifecycleState;
  startTimeAfter?: number;
  startTimeBefore?: number;
  closeTimeAfter?: number;
  closeTimeBefore?: number;
  visibilityQuery?: VisibilityQueryExpression;
  orderBy?: VisibilityOrder[];
}

export interface ChasmExecutionPageCursor {
  businessId: string;
  runId: string;
  historyShardId?: number;
}

export interface ChasmExecutionPage {
  records: ChasmExecutionListEntry[];
  hasMore: boolean;
  nextCursor?: ChasmExecutionPageCursor;
}

export interface ChasmExecutionListEntry extends ChasmExecutionRecord {
  memo?: Uint8Array;
  searchAttributes: Record<string, unknown>;
}

export interface ChasmUpdateRequestRecord extends ChasmExecutionKey {
  requestId: string;
  runId: string;
  created: boolean;
}

export interface ChasmExecutionReplicationSnapshot {
  record: ChasmExecutionRecord;
  nodes: ChasmNodeRecord[];
  tasks: ChasmTaskRecord[];
  current?: boolean;
  visibility?: ChasmVisibilitySnapshot;
  updateRequests: ChasmUpdateRequestRecord[];
}

export interface ChasmNamespaceReplicationSnapshot {
  executions: ChasmExecutionReplicationSnapshot[];
}

export interface ChasmReplicationBusinessKey {
  businessId: string;
  archetypeId: number;
}

export interface NewChasmExecution {
  record: ChasmExecutionRecord;
  nodes: ChasmNodeRecord[];
  tasks?: ChasmTaskRecord[];
  visibility?: ChasmVisibilitySnapshot;
}

export interface ChasmTransitionCommit {
  record: ChasmExecutionRecord;
  expectedTransitionCount: number;
  upsertNodes: ChasmNodeRecord[];
  deleteNodePaths: string[][];
  tasks: ChasmTaskRecord[];
  completedTask?: ChasmTaskClaim;
  visibility?: ChasmVisibilitySnapshot;
}

export type ChasmUpdateWithStartCommit =
  | { start: NewChasmExecution; update?: never; requestId?: string }
  | { update: ChasmTransitionCommit; start?: never; requestId?: string };

export interface ChasmUpdateWithStartCommitResult {
  outcome: 'started' | 'updated' | 'retry' | 'deduplicated';
  created: boolean;
  execution?: ChasmExecutionRecord;
}

export interface WorkerDeploymentTargetRecord {
  deploymentName: string;
  buildId: string;
}

export interface WorkflowVersioningTransitionUpdate {
  active: boolean;
  target?: WorkerDeploymentTargetRecord | null;
}

export interface ClusterReplicationConfigRecord {
  clusterName: string;
}

export interface NamespaceFailoverStatusRecord {
  failoverTime: number;
  failoverVersion: number;
}

export interface NamespaceReplicationConfigRecord {
  activeClusterName: string;
  clusters: ClusterReplicationConfigRecord[];
}

export interface WorkflowFilter {
  includeInternal?: boolean;
  status?: WorkflowStatus;
  openOnly?: boolean;
  excludeRunning?: boolean;
  workflowId?: string;
  runId?: string;
  workflowType?: string;
  taskQueue?: string;
  startTimeAfter?: number;
  startTimeBefore?: number;
  closeTimeAfter?: number;
  closeTimeBefore?: number;
  visibilityQuery?: VisibilityQueryExpression;
  visibilityQuerySpecified?: boolean;
  orderBy?: VisibilityOrder[];
}

export type WorkflowSortValue = string | number | boolean | null;

export interface WorkflowListCursor {
  sortValues: WorkflowSortValue[];
}

export interface WorkflowListPage<T> {
  records: T[];
  cursors: WorkflowListCursor[];
  /** Cursor after the last record scanned, including records omitted while loading page contents. */
  nextCursor?: WorkflowListCursor;
}

export interface VisibilityOrder {
  attributeName: string;
  attributeType: number;
  direction: 'ASC' | 'DESC';
}

export type VisibilityQueryOperator =
  | '=' | '!=' | '>' | '>=' | '<' | '<=' | 'IN' | 'NOT IN' | 'BETWEEN'
  | 'STARTS_WITH' | 'NOT STARTS_WITH' | 'IS NULL' | 'IS NOT NULL';

export type VisibilityQueryValue = string | number | boolean;

export type VisibilityQueryExpression =
  | {
      kind: 'predicate';
      attributeName: string;
      attributeType: number;
      operator: VisibilityQueryOperator;
      values: VisibilityQueryValue[];
    }
  | { kind: 'and' | 'or'; left: VisibilityQueryExpression; right: VisibilityQueryExpression }
  | { kind: 'not'; expression: VisibilityQueryExpression };

export interface WorkflowStart {
  namespaceId: string;
  workflowId: string;
  runId: string;
  requestId: string;
  workflowType: string;
  taskQueue: string;
  startedAt: number;
  events: Uint8Array[];
  taskScheduledEventId: number;
  startFailoverVersion?: number | null;
  newEventVersionStartId?: number;
  versioningRevisionNumber?: number;
  stickyTaskQueue?: string;
  startTaskQueue?: string;
  additionalTasks?: NewTask[];
  startTaskAvailableAt?: number;
  scheduleWorkflowTask?: boolean;
  activityExecutionState?: ActivityExecutionStateRecord;
}

export interface NewTask extends WorkflowKey {
  kind: TaskKind;
  taskQueue: string;
  taskQueueNamespaceId?: string;
  scheduledEventId: number;
  workerCommandTaskToken?: string;
  availableAt?: number;
  attempt?: number;
  timeoutType?: TimeoutKind;
  triggerEventId?: number;
  triggerAttempt?: number;
  queryId?: string;
  callbackDeliveryId?: string;
  callbackDeliveryAttempt?: number;
  resetAttempt?: boolean;
}

export interface LeasedTask extends NewTask {
  id: string;
  partitionId?: number;
  historyShardId?: number;
  taskToken: string;
  leaseOwner: string;
  leaseUntil: number;
  attempt: number;
  startedEventId?: number;
  matchingTaskRevision?: number;
  temporalTaskId?: string;
  priorityKey?: number;
  versioningRevisionNumber?: number;
  speculative?: boolean;
  transientHistory?: Uint8Array[];
}

export interface MatchingTaskSnapshot extends NewTask {
  id: string;
  historyShardId?: number;
  temporalTaskId?: string;
  kind: MatchingTaskKind;
  pollNamespaceId: string;
  createdAt: number;
  priorityKey: number;
  fairnessKey: string;
  fairnessWeight: number;
  state: TaskStatus | 'deleted';
  taskToken?: string;
  leaseOwner?: string;
  leaseUntil?: number;
  startedEventId?: number | null;
  versioningRevisionNumber?: number;
  versioningBehavior?: number;
  revision: number;
}

export interface MatchingTaskSnapshotCursor {
  historyShardId?: number;
  temporalTaskId: string;
  taskId: string;
}

export function matchingTaskSnapshotCursor(
  snapshot: Pick<MatchingTaskSnapshot, 'id' | 'temporalTaskId' | 'historyShardId'>,
): string {
  return JSON.stringify({
    ...(Number.isSafeInteger(snapshot.historyShardId) && snapshot.historyShardId! > 0
      ? { historyShardId: snapshot.historyShardId } : {}),
    temporalTaskId: snapshot.temporalTaskId ?? '0',
    taskId: snapshot.id,
  });
}

export function parseMatchingTaskSnapshotCursor(value: string): MatchingTaskSnapshotCursor | undefined {
  if (!value) return undefined;
  let cursor: unknown;
  try {
    cursor = JSON.parse(value) as unknown;
  } catch {
    return { temporalTaskId: '0', taskId: value };
  }
  if (!cursor || typeof cursor !== 'object') return undefined;
  const parsed = cursor as Partial<MatchingTaskSnapshotCursor>;
  if (typeof parsed.taskId !== 'string' || !parsed.taskId ||
    typeof parsed.temporalTaskId !== 'string' || !/^(0|[1-9][0-9]*)$/.test(parsed.temporalTaskId) ||
    parsed.historyShardId !== undefined && (!Number.isSafeInteger(parsed.historyShardId) ||
      parsed.historyShardId! < 1 || parsed.historyShardId! > 2_147_483_647)) {
    return undefined;
  }
  try {
    if (BigInt(parsed.temporalTaskId) > 9_223_372_036_854_775_807n) return undefined;
  } catch {
    return undefined;
  }
  return {
    ...(parsed.historyShardId === undefined ? {} : { historyShardId: parsed.historyShardId }),
    temporalTaskId: parsed.temporalTaskId,
    taskId: parsed.taskId,
  };
}

export interface MatchingTaskOutboxRecord {
  snapshot: MatchingTaskSnapshot;
  attempts: number;
  leaseUntil: number;
}

export interface WorkerVersioningProjectionPayload {
  workerBuildIdCompatibility: string[][];
  workerBuildIdCompatibilityUpdatedAt: number;
  assignmentRules: Array<Record<string, unknown>>;
  compatibleRedirectRules: Array<Record<string, unknown>>;
  conflictVersion: number;
  updatedAt: number;
}

export interface WorkerVersioningProjectionOutboxRecord {
  namespaceId: string;
  taskQueue: string;
  revision: number;
  attempts: number;
  payloadJson: string;
  leaseUntil: number;
}

export interface TaskStartInfo extends NewTask {
  id: string;
  attempt: number;
  startedEventId?: number;
}

export interface NamespaceBadBinaryInfoRecord {
  reason: string;
  operator: string;
  createTime: number | null;
}

export type NamespaceBadBinariesRecord = Record<string, NamespaceBadBinaryInfoRecord>;

export interface NamespaceRecord {
  id: string;
  name: string;
  description: string;
  ownerEmail: string;
  retentionSeconds: number;
  configVersion: number;
  state: number;
  createdAt: number;
  data: Record<string, string>;
  badBinaries: NamespaceBadBinariesRecord;
  replicationConfig: NamespaceReplicationConfigRecord;
  failoverVersion: number;
  failoverHistory: NamespaceFailoverStatusRecord[];
  isGlobalNamespace: boolean;
  historyArchivalState: number;
  historyArchivalUri: string;
  visibilityArchivalState: number;
  visibilityArchivalUri: string;
  customSearchAttributeAliases?: Record<string, string>;
}

export class NamespaceProgressStoppedError extends Error {
  constructor(namespaceId: string, state: number, activeClusterName?: string, localClusterName?: string) {
    super(activeClusterName && localClusterName && activeClusterName !== localClusterName
      ? `Namespace ${namespaceId} is active on cluster ${activeClusterName}; cluster ${localClusterName} cannot make workflow progress`
      : state === 4
        ? `Namespace ${namespaceId} is soft-deleted and workflow progress is paused`
        : `Namespace ${namespaceId} is not available for workflow progress`);
    this.name = 'NamespaceProgressStoppedError';
  }
}

export class NamespaceConfigConflictError extends Error {
  constructor(readonly namespaceId: string, readonly expectedConfigVersion: number, readonly actualConfigVersion: number) {
    super(`Namespace ${namespaceId} changed from config version ${expectedConfigVersion} to ${actualConfigVersion} during update`);
    this.name = 'NamespaceConfigConflictError';
  }
}

export class NamespaceFailoverFenceLostError extends Error {
  constructor(readonly namespaceId: string, readonly expectedFailoverVersion: number, readonly actualFailoverVersion: number | undefined) {
    super(`Namespace ${namespaceId} failover fence changed from ${expectedFailoverVersion} to ${actualFailoverVersion ?? 'missing'}`);
    this.name = 'NamespaceFailoverFenceLostError';
  }
}

export class NamespaceFailoverPendingError extends Error {
  constructor(readonly namespaceId: string) {
    super(`Namespace ${namespaceId} has a failover in progress`);
    this.name = 'NamespaceFailoverPendingError';
  }
}

export class NamespaceReplicationPendingError extends Error {
  constructor(namespaceId: string, pendingCount: number) {
    super(`Namespace ${namespaceId} has ${pendingCount} replication update${pendingCount === 1 ? '' : 's'} awaiting acknowledgement`);
    this.name = 'NamespaceReplicationPendingError';
  }
}

export class HistoryShardOwnershipLostError extends Error {
  constructor(shardId: number, ownerId?: string) {
    super(ownerId
      ? `History shard ownership lost for shard ${shardId}; current owner is ${ownerId}`
      : `History shard ownership lost for shard ${shardId}`);
    this.name = 'HistoryShardOwnershipLostError';
    this.shardId = shardId;
    this.ownerId = ownerId;
  }

  readonly shardId: number;
  readonly ownerId: string | undefined;
}

/**
 * Matching rejected a task snapshot as invalid (INVALID_ARGUMENT), so delivering the same revision again cannot
 * succeed. Outboxes retire that revision, keeping the error, instead of retrying it.
 */
export class UndeliverableMatchingSnapshotError extends Error {
  constructor(cause: unknown) {
    super(`Matching rejected the task snapshot: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
    this.name = 'UndeliverableMatchingSnapshotError';
  }
}

export class WorkflowHistoryConflictError extends Error {
  constructor(readonly expectedEventId: number, readonly actualEventId: number) {
    super('Workflow history changed while the operation was being committed');
    this.name = 'WorkflowHistoryConflictError';
  }
}

export class WorkflowBufferedEventsConflictError extends WorkflowHistoryConflictError {
  constructor(expectedCount: number, actualCount: number) {
    super(expectedCount, actualCount);
    this.message = 'Workflow input arrived while the Workflow Task was being committed';
    this.name = 'WorkflowBufferedEventsConflictError';
  }
}

export type WorkflowHistoryLimitKind = 'size' | 'count';

export class WorkflowHistoryLimitExceededError extends Error {
  constructor(readonly limitKind: WorkflowHistoryLimitKind) {
    super(limitKind === 'size'
      ? 'Workflow history size exceeds limit.'
      : 'Workflow history count exceeds limit.');
    this.name = 'WorkflowHistoryLimitExceededError';
  }
}

export class SearchAttributeTypeLimitExceededError extends Error {
  constructor(readonly attributeType: number, readonly limit: number) {
    super(`Search Attribute type ${attributeType} exceeds its limit of ${limit}`);
    this.name = 'SearchAttributeTypeLimitExceededError';
  }
}

export interface NamespaceRestoreRecord {
  state: number;
  hostCluster: string;
  startTime: number;
  closeTime: number | null;
  runId: string;
  totalExecutionCount: number;
  processedExecutionCount: number;
  executionCursor?: WorkflowListCursor;
  chasmArchetypeIds?: number[];
  chasmArchetypeIndex?: number;
  chasmExecutionOffset?: number;
  chasmExecutionCursor?: ChasmExecutionPageCursor;
}

export interface NewNamespace {
  id: string;
  name: string;
  description: string;
  ownerEmail: string;
  retentionSeconds: number;
  createdAt: number;
  /** Config version read before building an update; omitted for namespace creation. */
  expectedConfigVersion?: number;
  data?: Record<string, string>;
  badBinaries?: NamespaceBadBinariesRecord;
  state?: number;
  replicationConfig?: NamespaceReplicationConfigRecord;
  failoverVersion?: number;
  failoverHistory?: NamespaceFailoverStatusRecord[];
  isGlobalNamespace?: boolean;
  historyArchivalState?: number;
  historyArchivalUri?: string;
  visibilityArchivalState?: number;
  visibilityArchivalUri?: string;
  customSearchAttributeAliases?: Record<string, string>;
}

export interface ScheduleRecord {
  namespaceId: string;
  scheduleId: string;
  scheduleData: Uint8Array;
  paused?: boolean;
  infoData: Uint8Array;
  memoData: Uint8Array;
  searchAttributesData: Uint8Array;
  conflictToken: Uint8Array;
  nextScheduledTime: number | null;
  nextScheduledActionTime: number | null;
  nextActionTime: number | null;
  bufferedTime: number | null;
  bufferedScheduledTime: number | null;
  manualActionsData: string;
  actionCount: number;
  createdAt: number;
  updatedAt: number;
}

export interface BatchOperationRecord {
  namespaceId: string;
  jobId: string;
  requestData: Uint8Array;
  executionsData: Uint8Array;
  progressData: Uint8Array;
  operationType: number;
  state: number;
  startTime: number;
  closeTime: number | null;
  nextActionTime: number | null;
  reason: string;
}

export interface WorkerDeploymentRecord {
  namespaceId: string;
  name: string;
  infoData: Uint8Array;
  conflictVersion: number;
  createRequestId: string;
  createdAt: number;
}

export interface NexusEndpointRecord {
  id: string;
  name: string;
  endpointData: Uint8Array;
  version: number;
  createdAt: number;
  updatedAt: number | null;
}

export interface RemoteClusterRecord {
  clusterName: string;
  clusterId: string;
  initialFailoverVersion: number;
  failoverVersionIncrement: number;
  historyShardCount: number;
  frontendAddress: string;
  adminAddress: string;
  frontendHttpAddress: string;
  connectionEnabled: boolean;
  replicationEnabled: boolean;
  createdAt: number;
  updatedAt: number;
}

export interface ReplicationOutboxRecord {
  id: number;
  peerClusterName: string;
  namespaceId: string;
  workflowId: string;
  runId: string;
  revision: number;
  snapshotSequence: number;
  attempts: number;
  snapshotJson: string;
  leaseUntil: number;
}

export interface ReplicationOutboxClaimResult {
  item?: ReplicationOutboxRecord;
  failures: number;
}

export type TaskQueueUserDataReplicationResult = 'queued' | 'deferred' | 'ignored' | 'stale';

export interface InboundTaskQueueUserDataReplicationOutboxRecord {
  namespaceId: string;
  taskQueue: string;
  revision: number;
  dataBase64: string;
  attempts: number;
  leaseUntil: number;
}

export interface WorkerDeploymentVersionRecord {
  namespaceId: string;
  deploymentName: string;
  buildId: string;
  infoData: Uint8Array;
  createRequestId: string;
  createdAt: number;
}

export interface WorkerDeploymentPollerRecord {
  namespaceId: string;
  deploymentName: string;
  buildId: string;
  taskQueue: string;
  taskQueueType: number;
  identity: string;
  workerInstanceKey: string;
  lastPollTime: number;
}

export interface WorkerBuildIdPollerRecord {
  namespaceId: string;
  taskQueue: string;
  buildId: string;
  taskQueueType: number;
  identity: string;
  workerInstanceKey: string;
  lastPollTime: number;
}

export interface WorkerHeartbeatRecord {
  namespaceId: string;
  workerInstanceKey: string;
  workerGroupingKey: string;
  isSystemWorker?: boolean;
  heartbeatData: Uint8Array;
  heartbeatTime: number;
}

export interface WorkerHeartbeatPendingExpiryRun {
  runId: string;
  heartbeatTimeoutMs: number;
  leaseExpiresAt: number;
  activityTaskTokens: string[];
}

export interface WorkerHeartbeatGroupRecord {
  namespaceId: string;
  workerGroupingKey: string;
  runId: string;
  revision: number;
  currentVersion: string;
  lastAckToken: string;
  lastRequestDigest: string;
  heartbeatTime: number;
  heartbeatTimeoutMs: number;
  leaseExpiresAt: number | null;
  expiryScanAt: number | null;
  state: 'active' | 'expiring' | 'expired';
  activityTaskTokens: string[];
  pendingExpiryRuns: WorkerHeartbeatPendingExpiryRun[];
}

export function workerHeartbeatGroupExpiryScanTime(group: WorkerHeartbeatGroupRecord): number | null {
  const times = [
    ...(group.state === 'active' && group.leaseExpiresAt !== null ? [group.leaseExpiresAt] : []),
    ...group.pendingExpiryRuns.map(run => run.leaseExpiresAt),
  ];
  return times.length ? Math.min(...times) : null;
}

export interface TaskQueuePollerRecord {
  namespaceId: string;
  taskQueue: string;
  taskQueueType: number;
  identity: string;
  workerInstanceKey: string;
  lastPollTime: number;
  targetPollers?: number;
  ratePerSecond: number;
  workerVersionCapabilitiesData?: Uint8Array;
  deploymentOptionsData?: Uint8Array;
}

export interface TaskQueuePollerTargetRecord {
  namespaceId: string;
  taskQueue: string;
  taskQueueType: number;
  identity: string;
  workerInstanceKey: string;
  lastPollTime: number;
  targetPollers: number;
}

export interface TaskQueuePollerTargetSummary {
  totalTargetPollers: number;
  activePollerCount: number;
}

export interface ActivityExecutionStateRecord extends WorkflowKey {
  scheduledEventId: number;
  attempt: number;
  state: 'scheduled' | 'started';
  startedAt?: number;
  identity?: string;
  requestId?: string;
  eagerExecutionAccepted?: boolean;
  startedByPrincipal?: ActivityExecutionPrincipalRecord;
  closedByPrincipal?: ActivityExecutionPrincipalRecord;
  lastWorkerPrincipal?: ActivityExecutionPrincipalRecord | null;
  workerVersion?: Record<string, unknown>;
  lastFailure?: Record<string, unknown>;
  lastWorkerIdentity?: string;
  lastStartedTime?: number;
  lastAttemptCompleteTime?: number;
  currentAttemptScheduledTime?: number;
  nextAttemptScheduleTime?: number;
  workerControlTaskQueue?: string;
  workerTaskToken?: string;
}

export interface ActivityExecutionPrincipalRecord {
  type: string;
  nameAtWriteTime: string;
}

export interface WorkflowSignalAppendMutation {
  expectedStateTransitionCount?: number;
  workflowUpdateCallbacksCloseEvent?: {
    eventId: number;
    eventTime: number;
  };
  expectedActivityExecutionOptionsData?: Uint8Array | null;
  expectedScheduledActivityOptionsData?: {
    scheduledEventId: number;
    optionsData: Uint8Array | null;
  };
  activityExecutionStateUpdate?: ActivityExecutionStateRecord;
  activityExecutionStateClearScheduledEventId?: number;
  activityHeartbeatUpdate?: {
    scheduledEventId: number;
    details: Uint8Array;
    updatedAt: number;
  };
  activityPauseUpdate?: ActivityPauseRecord;
  workflowRuleApplicationUpdates?: Array<{
    ruleId: string;
    scheduledEventId: number;
    generation?: string;
  }>;
  clearActivityHeartbeatScheduledEventId?: number;
  clearScheduledActivityOptionsScheduledEventId?: number;
  activityExecutionOptionsUpdate?: Uint8Array | null;
  scheduledActivityOptionsUpdate?: {
    scheduledEventId: number;
    optionsData: Uint8Array | null;
  };
  replaceActivityTimeoutsForScheduledEventId?: number;
  replaceActivityTasksForScheduledEventId?: number;
  replaceWorkflowStartDelayTask?: boolean;
  clearActivityExecutionRequestData?: {
    requestType: string;
    requestId: string;
  };
  activityExecutionRequestDataUpdates?: Array<{
    requestType: string;
    requestId: string;
    requestData: Uint8Array;
  }>;
  queuedActivityTaskUpdate?: {
    scheduledEventId: number;
    availableAt?: number;
    attempt?: number;
    taskQueue?: string;
    refreshPriority?: boolean;
    priority?: {
      priorityKey: number;
      fairnessKey: string;
      fairnessWeight: number;
    };
  };
}

export interface WorkflowReopenMutation {
  expectedNextEventId?: number;
  requestDeduplication?: WorkflowRequestDeduplication;
  activityExecutionStateClearScheduledEventId?: number;
  activityExecutionStateUpdate?: ActivityExecutionStateRecord;
  activityHeartbeatCopy?: {
    fromScheduledEventId: number;
    toScheduledEventId: number;
    preserve: boolean;
  };
  clearActivityExecutionOptions?: boolean;
  clearActivityExecutionRequestData?: {
    requestType: string;
    requestId: string;
  };
}

export interface WorkflowTaskCompletionMutation {
  clearActivityExecutionRequestData?: {
    requestType: string;
    requestId: string;
  };
  activityPauseUpdate?: ActivityPauseRecord;
  clearActivityHeartbeatScheduledEventId?: number;
  clearScheduledActivityOptionsScheduledEventId?: number;
  workflowRuleApplicationUpdates?: Array<{
    ruleId: string;
    scheduledEventId: number;
    generation?: string;
  }>;
}

export interface ActivityPauseRecord extends WorkflowKey {
  scheduledEventId: number;
  paused: boolean;
  resetAttempts: boolean;
  pausedAt: number;
  identity: string;
  reason: string;
  updatedAt: number;
  appliedWorkflowRuleApplications?: Array<{
    ruleId: string;
    generation?: string;
  }>;
}

export interface WorkflowRuleRecord {
  namespaceId: string;
  ruleId: string;
  ruleData: Uint8Array;
  createRequestId: string;
  scanJobId: string;
  createdAt: number;
  expirationTime: number | null;
  generation?: string;
}

export interface WorkflowRuleListCursor {
  createdAt: number;
  ruleId: string;
}

export interface WorkflowRuleExpirationUpdate {
  ruleId: string;
  expectedRuleData: Uint8Array;
  expirationTime: number;
}
