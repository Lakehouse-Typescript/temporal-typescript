import { randomBytes, randomUUID } from 'node:crypto';
import { forEachConcurrent } from '../async-concurrency.js';
import { requireSafeInteger } from '../persistence/cassandra-shared.js';
import type { LeasedTask, MatchingTaskKind, MatchingTaskSnapshot, TaskStartInfo, WorkflowKey } from '../domain.js';
import { compareStringsOrdinal } from '../string-order.js';
import { leaseRefreshIntervalMs, monotonicNow } from '../timers.js';
import { chasmActivityTaskToken, parseChasmActivityTaskId } from './chasm-activity-task.js';
import {
  CassandraConnection,
  cassandraInt64,
  DEFAULT_CASSANDRA_REQUEST_TIMEOUT_MS,
} from '../persistence/cassandra.js';
import type { CassandraConnectionConfig, CassandraStatement } from '../persistence/cassandra.js';
import {
  DEFAULT_HISTORY_SHARD_COUNT,
  HISTORY_SHARD_HASH_ALGORITHM,
  validateHistoryShardCount,
  workflowHistoryShardId,
} from '../history/history-shards.js';
import {
  allocateMatchingTaskPass,
  MatchingFairnessProbeCache,
  matchingFairCandidates,
  matchingFairnessCandidatePageSize,
  isValidMatchingTaskFairnessWeight,
  matchingTaskFairnessFinish,
  matchingTaskFairnessPassDitherOffset,
  matchingTaskFairnessVirtualTime,
  matchingTaskFairnessVirtualTimeKey,
  matchingTaskFairnessWeight,
  matchingTaskKindsForQueueType,
  matchingTaskQueueType,
  matchingTaskPollerHistoryMs,
  type AsyncMatchingTaskStore,
  type MatchingTaskCandidateCursor,
  type CassandraMatchingTaskLeaseOptions,
  type MatchingTaskCandidatePage,
  type MatchingTaskCandidatePageQuery,
  type MatchingTaskPollerOptions,
  type MatchingTaskQueueQuery,
  type MatchingTaskQueueRecord,
  type MatchingTaskQueueUserDataRecord,
  type MatchingTaskQueueUserDataReplicationOutboxRecord,
  type WorkerVersioningProjectionApplyResult,
} from './matching-task-store.js';
import { MatchingTaskQueueChangeNotifier } from './task-queue-change-notifier.js';
import {
  matchingPartitionOwnerFor,
  type MatchingPartitionOwner,
  type MatchingServiceHost,
} from './matching-partition-ownership.js';
import {
  matchingTaskPartitionIndex,
  matchingTaskQueueNearestActiveAncestor,
  matchingTaskQueueParentPartitionIndex,
  matchingTaskQueuePartitionCount,
} from './task-queue-partitions.js';

const membershipPartition = 0;
const stateId = 1;
const configId = 1;
const maximumInt64 = 9_223_372_036_854_775_807n;
const taskQueueMetricBucketMs = 10_000;
const taskQueueMetricEventTypes = ['add', 'dispatch'] as const;
const taskQueueMetricRetentionMs = 5 * 60_000;
type TaskQueueMetadataKeyKind = 'lock' | 'fairness' | 'fairness-v2' | 'rate-limit' | 'metric-event';
const matchingTaskQueueTypes = [...new Set([
  matchingTaskQueueType('workflow'),
  matchingTaskQueueType('activity'),
  matchingTaskQueueType('nexus'),
])];
const taskQueueIndexCacheLimit = 50_000;
const minimumQueueLockLeaseMs = 5_000;
const queueLockLeaseGraceMs = 5_000;
const matchingTaskStartReservationMs = 60_000;

function queueLockLeaseDurationMs(requestTimeoutMs: number | undefined): number {
  const timeoutMs = requestTimeoutMs ?? DEFAULT_CASSANDRA_REQUEST_TIMEOUT_MS;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 ||
    timeoutMs > (Number.MAX_SAFE_INTEGER - queueLockLeaseGraceMs) / 2) {
    throw new RangeError('Cassandra request timeout is too large for a Matching queue lock lease');
  }
  return Math.max(minimumQueueLockLeaseMs, timeoutMs * 2 + queueLockLeaseGraceMs);
}
const taskQueueMetricRetentionSeconds = Math.ceil(taskQueueMetricRetentionMs / 1_000);

export interface CassandraMatchingHostOptions {
  hostId?: string;
  hostName?: string;
  address?: string;
  leaseMs?: number;
}

type CassandraMatchingHostRecord = MatchingServiceHost;

function timestampMs(value: unknown, field: string): number {
  const time = value instanceof Date ? value.getTime() : Number(value);
  if (!Number.isSafeInteger(time) || time < 0) throw new TypeError(`Cassandra Matching ${field} must be a valid timestamp`);
  return time;
}

interface PendingTaskPassWrite {
  taskId: string;
  revision: number;
  subqueueIndex: number;
  nonce: string;
}

function pendingTaskPassWriteToken(taskId: string, revision: number, subqueueIndex: number): string {
  return Buffer.from(JSON.stringify({ taskId, revision, subqueueIndex, nonce: randomUUID() } satisfies PendingTaskPassWrite))
    .toString('base64url');
}

function pendingTaskPassWriteFromToken(token: string): PendingTaskPassWrite | undefined {
  try {
    const value = JSON.parse(Buffer.from(token, 'base64url').toString('utf8')) as Partial<PendingTaskPassWrite>;
    if (typeof value.taskId !== 'string' || !value.taskId || !Number.isSafeInteger(value.revision) ||
      !Number.isSafeInteger(value.subqueueIndex) || typeof value.nonce !== 'string' || !value.nonce) return undefined;
    return value as PendingTaskPassWrite;
  } catch {
    return undefined;
  }
}

function cassandraTextSet(value: unknown, field: string): Set<string> {
  if (value === null || value === undefined) return new Set();
  if (typeof value !== 'object' || !(Symbol.iterator in value)) {
    throw new TypeError(`Cassandra Matching ${field} must be a set`);
  }
  const result = new Set<string>();
  for (const item of value as Iterable<unknown>) {
    if (typeof item !== 'string') throw new TypeError(`Cassandra Matching ${field} contains a non-string value`);
    result.add(item);
  }
  return result;
}

function hostRecord(row: Record<string, unknown> | undefined): CassandraMatchingHostRecord | undefined {
  if (!row) return undefined;
  if (typeof row.host_id !== 'string' || typeof row.host_name !== 'string' || typeof row.service_address !== 'string') {
    throw new TypeError('Cassandra Matching membership row has invalid host fields');
  }
  return {
    hostId: row.host_id,
    hostName: row.host_name,
    address: row.service_address,
    leaseUntil: timestampMs(row.lease_until, 'host lease'),
    ...(typeof row.instance_id === 'string' ? { instanceId: row.instance_id } : {}),
  };
}

function leaseTtlSeconds(leaseMs: number): number {
  return Math.max(1, Math.ceil(leaseMs / 1_000));
}

const taskKinds: readonly MatchingTaskKind[] = [
  'workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback',
];
const matchingBucketCount = 64;
const taskIdColumns = [
  'revision', 'deleted', 'temporal_task_id', 'namespace_id', 'poll_namespace_id', 'workflow_id', 'run_id',
  'history_shard_id', 'task_kind', 'task_queue', 'scheduled_event_id', 'available_at', 'created_at', 'attempt',
  'priority_key', 'partition_id', 'subqueue_index', 'task_pass', 'fairness_key', 'fairness_weight', 'state',
  'task_token', 'lease_owner', 'lease_until', 'started_event_id', 'history_revision', 'timeout_type', 'trigger_event_id',
  'query_id', 'callback_delivery_id', 'callback_delivery_attempt', 'reset_attempt', 'versioning_revision_number',
] as const;

interface CassandraMatchingTaskRow {
  task_id: string;
  revision: bigint;
  deleted: boolean;
  temporal_task_id: bigint | null;
  namespace_id: string | null;
  poll_namespace_id: string | null;
  workflow_id: string | null;
  run_id: string | null;
  history_shard_id: number | null;
  task_kind: MatchingTaskKind | null;
  task_queue: string | null;
  scheduled_event_id: bigint | null;
  available_at: bigint | null;
  created_at: bigint | null;
  attempt: number | null;
  priority_key: number | null;
  partition_id: number | null;
  subqueue_index: number | null;
  task_pass: bigint | null;
  fairness_key: string | null;
  fairness_weight: number | null;
  state: 'queued' | 'leased' | 'started' | null;
  task_token: string | null;
  lease_owner: string | null;
  lease_until: bigint | null;
  started_event_id: bigint | null;
  history_revision: bigint | null;
  timeout_type: string | null;
  trigger_event_id: bigint | null;
  query_id: string | null;
  callback_delivery_id: string | null;
  callback_delivery_attempt: number | null;
  reset_attempt: boolean | null;
  versioning_revision_number: bigint | null;
}

interface CassandraTaskQueueMetricPartition {
  taskQueueType: number;
  bucketStart: number;
  priorityKey: number;
}

interface CassandraTaskQueueMetricEvent {
  priorityKey: number;
  eventType: 'add' | 'dispatch';
  taskId: string;
}

interface CassandraTaskQueueBacklogCandidate {
  task: LeasedTask;
  createdAt: number;
}

function maybeInt64(value: unknown, field: string): bigint | null {
  return value === null || value === undefined ? null : cassandraInt64(value, field);
}

function maybeNumber(value: unknown, field: string): number | null {
  if (value === null || value === undefined) return null;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) throw new TypeError(`Cassandra Matching ${field} is outside the safe integer range`);
  return parsed;
}

function matchingTaskRow(value: Record<string, unknown>): CassandraMatchingTaskRow {
  if (typeof value.task_id !== 'string') throw new TypeError('Cassandra Matching task row has an invalid task ID');
  if (typeof value.deleted !== 'boolean') throw new TypeError(`Cassandra Matching task ${value.task_id} has an invalid deletion state`);
  return {
    task_id: value.task_id,
    revision: cassandraInt64(value.revision, 'task revision'),
    deleted: value.deleted,
    temporal_task_id: maybeInt64(value.temporal_task_id, 'Temporal task ID'),
    namespace_id: typeof value.namespace_id === 'string' ? value.namespace_id : null,
    poll_namespace_id: typeof value.poll_namespace_id === 'string' ? value.poll_namespace_id : null,
    workflow_id: typeof value.workflow_id === 'string' ? value.workflow_id : null,
    run_id: typeof value.run_id === 'string' ? value.run_id : null,
    history_shard_id: maybeNumber(value.history_shard_id, 'History shard ID'),
    task_kind: typeof value.task_kind === 'string' ? value.task_kind as MatchingTaskKind : null,
    task_queue: typeof value.task_queue === 'string' ? value.task_queue : null,
    scheduled_event_id: maybeInt64(value.scheduled_event_id, 'scheduled event ID'),
    available_at: maybeInt64(value.available_at, 'task availability time'),
    created_at: maybeInt64(value.created_at, 'task creation time'),
    attempt: maybeNumber(value.attempt, 'task attempt'),
    priority_key: maybeNumber(value.priority_key, 'task priority'),
    partition_id: maybeNumber(value.partition_id, 'task partition'),
    subqueue_index: maybeNumber(value.subqueue_index, 'task subqueue'),
    task_pass: maybeInt64(value.task_pass, 'task pass'),
    fairness_key: typeof value.fairness_key === 'string' ? value.fairness_key : null,
    fairness_weight: value.fairness_weight === null || value.fairness_weight === undefined
      ? null : Number(value.fairness_weight),
    state: value.state === 'queued' || value.state === 'leased' || value.state === 'started' ? value.state : null,
    task_token: typeof value.task_token === 'string' ? value.task_token : null,
    lease_owner: typeof value.lease_owner === 'string' ? value.lease_owner : null,
    lease_until: maybeInt64(value.lease_until, 'task lease expiration'),
    started_event_id: maybeInt64(value.started_event_id, 'started event ID'),
    history_revision: maybeInt64(value.history_revision, 'History task revision'),
    timeout_type: typeof value.timeout_type === 'string' ? value.timeout_type : null,
    trigger_event_id: maybeInt64(value.trigger_event_id, 'task trigger event ID'),
    query_id: typeof value.query_id === 'string' ? value.query_id : null,
    callback_delivery_id: typeof value.callback_delivery_id === 'string' ? value.callback_delivery_id : null,
    callback_delivery_attempt: maybeNumber(value.callback_delivery_attempt, 'callback attempt'),
    reset_attempt: typeof value.reset_attempt === 'boolean' ? value.reset_attempt : null,
    versioning_revision_number: maybeInt64(value.versioning_revision_number, 'versioning revision'),
  };
}

function toLeasedTask(row: CassandraMatchingTaskRow, token: string, owner: string, leaseUntil: number, attempt: number): LeasedTask {
  if (row.deleted || !row.namespace_id || !row.poll_namespace_id || !row.workflow_id || !row.run_id || !row.task_kind ||
    !row.task_queue || row.scheduled_event_id === null || row.available_at === null || row.history_shard_id === null) {
    throw new TypeError(`Cassandra Matching task ${row.task_id} is missing required task fields`);
  }
  return {
    id: row.task_id,
    ...(row.partition_id === null ? {} : { partitionId: row.partition_id }),
    namespaceId: row.namespace_id,
    ...(row.poll_namespace_id !== row.namespace_id ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
    workflowId: row.workflow_id,
    runId: row.run_id,
    kind: row.task_kind,
    taskQueue: row.task_queue,
    scheduledEventId: safeNumber(row.scheduled_event_id, 'scheduled event ID'),
    availableAt: safeNumber(row.available_at, 'task availability time'),
    ...(row.trigger_event_id === null ? {} : { triggerEventId: safeNumber(row.trigger_event_id, 'trigger event ID') }),
    ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type as NonNullable<LeasedTask['timeoutType']> }),
    ...(row.query_id === null ? {} : { queryId: row.query_id }),
    ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
    ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: row.callback_delivery_attempt }),
    ...(row.reset_attempt ? { resetAttempt: true } : {}),
    historyShardId: row.history_shard_id,
    taskToken: token,
    leaseOwner: owner,
    leaseUntil,
    attempt,
    ...(row.priority_key === null ? {} : { priorityKey: row.priority_key }),
    matchingTaskRevision: safeNumber(row.history_revision ?? row.revision, 'History task revision'),
    ...(row.temporal_task_id === null ? {} : { temporalTaskId: row.temporal_task_id.toString() }),
    ...(row.started_event_id === null ? {} : { startedEventId: safeNumber(row.started_event_id, 'started event ID') }),
    versioningRevisionNumber: safeNumber(row.versioning_revision_number ?? 0n, 'versioning revision'),
  };
}

function taskStartInfoFromRow(row: CassandraMatchingTaskRow): TaskStartInfo | undefined {
  if (row.deleted || !row.namespace_id || !row.workflow_id || !row.run_id || !row.task_kind || !row.task_queue ||
    row.scheduled_event_id === null || row.available_at === null) return undefined;
  return {
    id: row.task_id,
    namespaceId: row.namespace_id,
    ...(row.poll_namespace_id && row.poll_namespace_id !== row.namespace_id
      ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
    workflowId: row.workflow_id,
    runId: row.run_id,
    kind: row.task_kind,
    taskQueue: row.task_queue,
    scheduledEventId: safeNumber(row.scheduled_event_id, 'scheduled event ID'),
    availableAt: safeNumber(row.available_at, 'task available time'),
    attempt: row.attempt ?? 0,
    ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type as NonNullable<TaskStartInfo['timeoutType']> }),
    ...(row.trigger_event_id === null ? {} : { triggerEventId: safeNumber(row.trigger_event_id, 'trigger event ID') }),
    ...(row.query_id === null ? {} : { queryId: row.query_id }),
    ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
    ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: row.callback_delivery_attempt }),
    ...(row.reset_attempt ? { resetAttempt: true } : {}),
    ...(row.started_event_id === null ? {} : { startedEventId: safeNumber(row.started_event_id, 'started event ID') }),
  };
}

function matchingTaskSnapshotFromRow(row: CassandraMatchingTaskRow): MatchingTaskSnapshot {
  if (row.deleted || !row.temporal_task_id || !row.namespace_id || !row.poll_namespace_id || !row.workflow_id ||
    !row.run_id || !row.task_kind || !row.task_queue || row.scheduled_event_id === null ||
    row.available_at === null || row.created_at === null || row.priority_key === null || row.fairness_key === null ||
    row.fairness_weight === null || row.history_shard_id === null || row.revision <= 0n) {
    throw new TypeError(`Cassandra Matching task ${row.task_id} is missing snapshot fields`);
  }
  return {
    id: row.task_id,
    temporalTaskId: row.temporal_task_id.toString(),
    historyShardId: row.history_shard_id,
    namespaceId: row.namespace_id,
    pollNamespaceId: row.poll_namespace_id,
    ...(row.poll_namespace_id !== row.namespace_id ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
    workflowId: row.workflow_id,
    runId: row.run_id,
    kind: row.task_kind,
    taskQueue: row.task_queue,
    scheduledEventId: safeNumber(row.scheduled_event_id, 'scheduled event ID'),
    availableAt: safeNumber(row.available_at, 'task available time'),
    createdAt: safeNumber(row.created_at, 'task creation time'),
    attempt: row.attempt ?? 0,
    ...(row.trigger_event_id === null ? {} : { triggerEventId: safeNumber(row.trigger_event_id, 'trigger event ID') }),
    ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type as NonNullable<MatchingTaskSnapshot['timeoutType']> }),
    ...(row.query_id === null ? {} : { queryId: row.query_id }),
    ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
    ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: row.callback_delivery_attempt }),
    ...(row.reset_attempt ? { resetAttempt: true } : {}),
    priorityKey: row.priority_key,
    fairnessKey: row.fairness_key,
    fairnessWeight: row.fairness_weight,
    state: row.state === 'started' ? 'leased' : row.state ?? 'queued',
    ...(row.task_token === null ? {} : { taskToken: row.task_token }),
    ...(row.lease_owner === null ? {} : { leaseOwner: row.lease_owner }),
    ...(row.lease_until === null ? {} : { leaseUntil: safeNumber(row.lease_until, 'task lease expiration') }),
    ...(row.started_event_id === null ? {} : { startedEventId: safeNumber(row.started_event_id, 'started event ID') }),
    versioningRevisionNumber: safeNumber(row.versioning_revision_number ?? 0n, 'versioning revision'),
    revision: safeNumber(row.revision, 'task revision'),
  };
}

interface CassandraMatchingOutboxRow {
  revision: bigint;
  sentRevision: bigint;
  userDataVersion: bigint;
  dataBase64: string;
  userDataUpdatedAt: number;
  prepared: boolean;
  attempts: number;
  availableAt: number;
  leaseUntil: number;
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra Matching ${field} is outside the safe integer range`);
}

function bucketFor(value: string): number {
  return matchingTaskPartitionIndex(value, matchingBucketCount);
}

function compareCassandraText(left: string, right: string): number {
  let leftOffset = 0;
  let rightOffset = 0;
  while (leftOffset < left.length && rightOffset < right.length) {
    const leftCodePoint = left.codePointAt(leftOffset)!;
    const rightCodePoint = right.codePointAt(rightOffset)!;
    const leftValue = leftCodePoint >= 0xd800 && leftCodePoint <= 0xdfff ? 0xfffd : leftCodePoint;
    const rightValue = rightCodePoint >= 0xd800 && rightCodePoint <= 0xdfff ? 0xfffd : rightCodePoint;
    if (leftValue !== rightValue) return leftValue - rightValue;
    leftOffset += leftCodePoint > 0xffff ? 2 : 1;
    rightOffset += rightCodePoint > 0xffff ? 2 : 1;
  }
  return leftOffset === left.length ? (rightOffset === right.length ? 0 : -1) : 1;
}

function compareCandidateRows(left: CassandraMatchingTaskRow, right: CassandraMatchingTaskRow, fifo: boolean): number {
  return (left.priority_key ?? 0) - (right.priority_key ?? 0) ||
    (fifo ? 0 : compareCassandraText(left.fairness_key ?? '', right.fairness_key ?? '')) ||
    Number(left.created_at ?? 0n) - Number(right.created_at ?? 0n) ||
    compareCassandraText(left.task_id, right.task_id);
}

function compareCandidateCursors(left: MatchingTaskCandidateCursor, right: MatchingTaskCandidateCursor, fifo: boolean): number {
  return left.priorityKey - right.priorityKey ||
    (fifo ? 0 : compareCassandraText(left.fairnessKey, right.fairnessKey)) ||
    left.createdAt - right.createdAt ||
    compareCassandraText(left.taskId, right.taskId) ||
    compareBigInts(BigInt(left.revision ?? '0'), BigInt(right.revision ?? '0'));
}

function compareBigInts(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function validateUserDataUpdate(expectedVersion: number, updatedAt: number): void {
  if (!Number.isSafeInteger(expectedVersion) || expectedVersion < 0 || !Number.isSafeInteger(expectedVersion + 1)) {
    throw new Error('Task queue user data version must be a non-negative safe integer');
  }
  if (!Number.isSafeInteger(updatedAt) || updatedAt < 0) {
    throw new Error('Task queue user data updatedAt must be a non-negative safe integer');
  }
}

function userDataCasStatement(
  namespaceId: string,
  taskQueue: string,
  currentVersion: number | undefined,
  nextVersion: number,
  dataBase64: string,
  updatedAt: number,
): CassandraStatement {
  if (currentVersion === undefined) {
    return {
      query: `INSERT INTO ts_matching_task_queue_user_data(namespace_id, task_queue, version, data_base64, updated_at)
        VALUES (?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [namespaceId, taskQueue, BigInt(nextVersion), dataBase64, BigInt(updatedAt)],
    };
  }
  return {
    query: `UPDATE ts_matching_task_queue_user_data SET version = ?, data_base64 = ?, updated_at = ?
      WHERE namespace_id = ? AND task_queue = ? IF version = ?`,
    parameters: [BigInt(nextVersion), dataBase64, BigInt(updatedAt), namespaceId, taskQueue, BigInt(currentVersion)],
  };
}

function outboxCasStatement(
  namespaceId: string,
  taskQueue: string,
  current: CassandraMatchingOutboxRow | undefined,
  revision: bigint,
  userDataVersion: number,
  dataBase64: string,
  availableAt: number,
  userDataUpdatedAt: number,
): CassandraStatement {
  if (!current) {
    return {
      query: `INSERT INTO ts_matching_task_queue_user_data_outbox(
          namespace_id, task_queue, revision, sent_revision, user_data_version, data_base64,
          user_data_updated_at, prepared, attempts, available_at, lease_until, last_error
        ) VALUES (?, ?, ?, 0, ?, ?, ?, false, 0, ?, 0, '') IF NOT EXISTS`,
      parameters: [namespaceId, taskQueue, revision, BigInt(userDataVersion), dataBase64,
        BigInt(userDataUpdatedAt), BigInt(availableAt)],
    };
  }
  return {
    query: `UPDATE ts_matching_task_queue_user_data_outbox SET revision = ?, user_data_version = ?,
        data_base64 = ?, user_data_updated_at = ?, prepared = false, attempts = 0,
        available_at = ?, lease_until = 0, last_error = ''
      WHERE namespace_id = ? AND task_queue = ? IF revision = ? AND sent_revision = ?`,
    parameters: [revision, BigInt(userDataVersion), dataBase64, BigInt(userDataUpdatedAt), BigInt(availableAt),
      namespaceId, taskQueue, current.revision, current.sentRevision],
  };
}

function projectionCasStatement(
  namespaceId: string,
  taskQueue: string,
  currentRevision: unknown,
  nextRevision: bigint,
): CassandraStatement {
  if (currentRevision === undefined) {
    return {
      query: `INSERT INTO ts_matching_worker_versioning_projection(namespace_id, task_queue, source_revision)
        VALUES (?, ?, ?) IF NOT EXISTS`,
      parameters: [namespaceId, taskQueue, nextRevision],
    };
  }
  return {
    query: `UPDATE ts_matching_worker_versioning_projection SET source_revision = ?
      WHERE namespace_id = ? AND task_queue = ? IF source_revision = ?`,
    parameters: [nextRevision, namespaceId, taskQueue, cassandraInt64(currentRevision, 'projection revision')],
  };
}

/** Cassandra-backed Matching membership and queue-partition ownership coordination. */
export class CassandraMatchingTaskStore implements AsyncMatchingTaskStore {
  private readonly taskQueueChanges = new MatchingTaskQueueChangeNotifier();
  private readonly fairnessProbes = new MatchingFairnessProbeCache();
  private readonly namespaceTaskQueueIndexCache = new Set<string>();
  private readonly taskQueueMetadataKeyCache = new Set<string>();
  private readonly historyShardCount: number;
  private readonly hostId: string;
  private readonly hostInstanceId = randomUUID();
  private readonly hostName: string;
  private readonly serviceAddress: string;
  private readonly leaseMs: number;
  private readonly queueLockLeaseMs: number;
  private readonly managesHostLease: boolean;
  private leaseRefreshTimer: ReturnType<typeof setInterval> | undefined;
  private leaseRefresh: Promise<void> | undefined;
  private closed = false;

  private constructor(
    private readonly connection: CassandraConnection,
    historyShardCount: number,
    options: CassandraMatchingHostOptions,
    managesHostLease = true,
  ) {
    validateHistoryShardCount(historyShardCount);
    this.historyShardCount = historyShardCount;
    this.hostId = (options.hostId ?? process.env.TEMPORAL_MATCHING_HOST_ID ??
      `${process.pid}-${randomUUID()}`).trim();
    this.hostName = (options.hostName ?? process.env.TEMPORAL_MATCHING_OWNER_HOSTNAME ??
      process.env.HOSTNAME ?? 'localhost').trim();
    this.serviceAddress = (options.address ?? process.env.TEMPORAL_MATCHING_SERVICE_ADVERTISE_ADDRESS ??
      process.env.TEMPORAL_MATCHING_ADDRESS ?? '127.0.0.1:7235').trim();
    this.leaseMs = options.leaseMs ?? Number(process.env.TEMPORAL_MATCHING_HOST_LEASE_MS ?? 15_000);
    this.queueLockLeaseMs = queueLockLeaseDurationMs(this.connection.requestTimeoutMs);
    this.managesHostLease = managesHostLease;
    if (!this.hostId || !this.hostName || !this.serviceAddress) {
      throw new Error('Matching host ID, name, and service address must be configured');
    }
    if (!Number.isSafeInteger(this.leaseMs) || this.leaseMs < 3_000) {
      throw new Error('TEMPORAL_MATCHING_HOST_LEASE_MS must be an integer of at least 3000');
    }
  }

  static async connect(
    config?: CassandraConnectionConfig,
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
    hostOptions: CassandraMatchingHostOptions = {},
  ): Promise<CassandraMatchingTaskStore> {
    const connection = await CassandraConnection.connect(config, { initializeMatchingSchema: true });
    let store: CassandraMatchingTaskStore | undefined;
    try {
      store = new CassandraMatchingTaskStore(connection, historyShardCount, hostOptions);
      await store.initialize();
      await store.refreshHostLease();
      store.startHostLeaseRefresh();
      return store;
    } catch (error) {
      if (store) await store.close();
      else await connection.close();
      throw error;
    }
  }

  static async connectReader(
    config?: CassandraConnectionConfig,
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
  ): Promise<CassandraMatchingTaskStore> {
    const connection = await CassandraConnection.connect(config, { initializeMatchingSchema: true });
    let store: CassandraMatchingTaskStore | undefined;
    try {
      store = new CassandraMatchingTaskStore(connection, historyShardCount, {}, false);
      await store.initialize();
      return store;
    } catch (error) {
      if (store) await store.close();
      else await connection.close();
      throw error;
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.taskQueueChanges.close();
    if (this.leaseRefreshTimer) clearInterval(this.leaseRefreshTimer);
    this.leaseRefreshTimer = undefined;
    try {
      await this.leaseRefresh?.catch(() => undefined);
      if (this.managesHostLease) await this.releaseHostLease();
    } finally {
      await this.connection.close();
    }
  }

  async healthCheck(): Promise<void> {
    this.assertOpen();
    const result = await this.connection.execute(
      'SELECT bootstrap_complete FROM ts_matching_task_store_state WHERE state_id = ?', [stateId],
    );
    const ready = result.rows[0]?.bootstrap_complete;
    if (ready !== true) throw new Error('Cassandra Matching task store is not ready');
    const hostResult = await this.connection.execute(`SELECT lease_until, instance_id FROM ts_matching_service_hosts
      WHERE membership_partition = ? AND host_id = ?`, [membershipPartition, this.hostId]);
    // Host rows carry a TTL: an unrenewed lease disappears instead of going stale.
    const host = hostResult.rows[0] === undefined ? undefined : hostRecord({
      host_id: this.hostId,
      host_name: this.hostName,
      service_address: this.serviceAddress,
      lease_until: hostResult.rows[0]?.lease_until,
      instance_id: hostResult.rows[0]?.instance_id,
    });
    if (!host || host.leaseUntil <= Date.now() || hostResult.rows[0]?.instance_id !== this.hostInstanceId) {
      throw new Error('Cassandra Matching host ownership lease is not active in this process');
    }
  }

  async getTaskQueueChangeVersion(namespaceId: string, taskQueue: string): Promise<number> {
    this.assertOpen();
    const result = await this.connection.execute(`SELECT version FROM ts_matching_task_queue_change_versions
      WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]);
    const version = result.rows[0]?.version;
    if (version === undefined) return 0;
    const parsed = cassandraInt64(version, 'task queue change version');
    if (parsed < 0n || parsed > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError('Cassandra Matching task queue change version is outside the safe integer range');
    }
    return Number(parsed);
  }

  async getTaskQueueMetricRates(
    namespaceId: string,
    taskQueue: string,
    taskQueueTypes: readonly number[],
    now: number,
    windowMs: number,
  ): Promise<Record<number, { tasksAddRate: number; tasksDispatchRate: number }>> {
    this.assertOpen();
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra Matching task metric time is invalid');
    const safeWindowMs = Math.max(1, Math.floor(windowMs));
    if (!Number.isSafeInteger(safeWindowMs)) throw new RangeError('Cassandra Matching task metric window is invalid');
    const queueTypes = [...new Set(taskQueueTypes)];
    if (queueTypes.length === 0) return {};

    const counts = new Map<number, { adds: number; dispatches: number }>();
    const partitions: CassandraTaskQueueMetricPartition[] = [];
    for (const taskQueueType of queueTypes) {
      partitions.push(...await this.listTaskQueueMetricPartitions(
        namespaceId, taskQueue, taskQueueType, now, safeWindowMs,
      ));
    }
    await forEachConcurrent(partitions, 16, async partition => {
      const from = Math.max(now - safeWindowMs, partition.bucketStart);
      const until = Math.min(now, partition.bucketStart + taskQueueMetricBucketMs - 1);
      if (from > until) return;
      // event_type is the first clustering column: an event_time range is only valid once it is fixed.
      for (const eventType of taskQueueMetricEventTypes) {
        const result = await this.connection.execute(`SELECT COUNT(*) AS event_count
          FROM ts_matching_task_queue_metric_events
          WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket_start = ?
            AND priority_key = ? AND event_type = ? AND event_time >= ? AND event_time <= ?`, [
          namespaceId, taskQueue, partition.taskQueueType, BigInt(partition.bucketStart), partition.priorityKey,
          eventType, BigInt(from), BigInt(until),
        ]);
        const eventCount = safeNumber(result.rows[0]?.event_count ?? 0n, 'task queue metric event count');
        if (eventCount === 0) continue;
        const current = counts.get(partition.priorityKey) ?? { adds: 0, dispatches: 0 };
        if (eventType === 'add') current.adds += eventCount;
        else current.dispatches += eventCount;
        counts.set(partition.priorityKey, current);
      }
    });

    return Object.fromEntries([...counts].map(([priorityKey, value]) => [priorityKey, {
      tasksAddRate: value.adds * 1_000 / safeWindowMs,
      tasksDispatchRate: value.dispatches * 1_000 / safeWindowMs,
    }]));
  }

  async getTaskQueueBacklogStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    taskQueueTypes: readonly number[],
    now: number,
    partitionId?: number,
  ): Promise<Record<number, { approximateBacklogCount: number; approximateBacklogAgeMs: number }>> {
    this.assertOpen();
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra Matching task backlog time is invalid');
    const queueTypes = [...new Set(taskQueueTypes)];
    if (queueTypes.length === 0) return {};

    const prioritiesByQueueType = await Promise.all(queueTypes.map(async taskQueueType => {
      const result = await this.connection.execute(`SELECT priority_key FROM ts_matching_task_priority_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, [namespaceId, taskQueue, taskQueueType]);
      return {
        taskQueueType,
        priorityKeys: [...new Set(result.rows.map(row => safeNumber(row.priority_key, 'task backlog priority')))],
      };
    }));
    if (partitionId !== undefined && (!Number.isSafeInteger(partitionId) || partitionId < 0 ||
      partitionId >= matchingTaskQueuePartitionCount)) {
      throw new RangeError('Cassandra Matching task backlog partition is invalid');
    }
    const partitionIds = partitionId === undefined
      ? Array.from({ length: matchingTaskQueuePartitionCount }, (_, index) => index)
      : [partitionId];
    const partitions = prioritiesByQueueType.flatMap(({ taskQueueType, priorityKeys }) => priorityKeys.flatMap(priorityKey =>
      partitionIds.map(partitionIdValue => ({ taskQueueType, partitionId: partitionIdValue, priorityKey })),
    ));
    const backlogByPriority = new Map<number, { count: number; oldestCreatedAt: number }>();
    await forEachConcurrent(partitions, 24, async partition => {
      const [queuedResult, expiredResult] = await Promise.all([
        this.connection.execute(`SELECT COUNT(*) AS backlog_count,
          MIN(created_at) AS oldest_backlog_at
        FROM ts_matching_tasks_by_queue_backlog
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
          AND priority_key = ? AND available_at <= ?`, [
          namespaceId, taskQueue, partition.taskQueueType, partition.partitionId, partition.priorityKey, BigInt(now),
        ]),
        this.connection.execute(`SELECT COUNT(*) AS backlog_count,
          MIN(created_at) AS oldest_backlog_at
        FROM ts_matching_tasks_by_queue_expiry
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
          AND priority_key = ? AND lease_until <= ?`, [
          namespaceId, taskQueue, partition.taskQueueType, partition.partitionId, partition.priorityKey, BigInt(now),
        ]),
      ]);
      const queuedRow = queuedResult.rows[0];
      const expiredRow = expiredResult.rows[0];
      if (!queuedRow && !expiredRow) return;
      const queuedCount = safeNumber(queuedRow?.backlog_count ?? 0, 'queued task backlog count');
      const expiredCount = safeNumber(expiredRow?.backlog_count ?? 0, 'expired task backlog count');
      const count = safeNumber(queuedCount + expiredCount, 'task backlog count');
      if (count === 0) return;
      const oldestTimes = [queuedRow?.oldest_backlog_at, expiredRow?.oldest_backlog_at]
        .filter((value): value is string | number | bigint => value !== null && value !== undefined)
        .map(value => safeNumber(value, 'oldest task creation time'));
      if (oldestTimes.length === 0) return;
      const oldestCreatedAt = Math.min(...oldestTimes);
      const current = backlogByPriority.get(partition.priorityKey) ?? { count: 0, oldestCreatedAt };
      current.count = safeNumber(current.count + count, 'task backlog count');
      current.oldestCreatedAt = Math.min(current.oldestCreatedAt, oldestCreatedAt);
      backlogByPriority.set(partition.priorityKey, current);
    });

    return Object.fromEntries([...backlogByPriority].map(([priorityKey, backlog]) => [priorityKey, {
      approximateBacklogCount: backlog.count,
      approximateBacklogAgeMs: Math.max(0, now - backlog.oldestCreatedAt),
    }]));
  }

  async countQueuedTasks(namespaceId: string, taskQueue: string, kind: MatchingTaskKind): Promise<number> {
    this.assertOpen();
    if (!taskKinds.includes(kind)) return 0;
    const counts = new Map<number, number>();
    const partitions = Array.from({ length: matchingTaskQueuePartitionCount }, (_, partitionId) => partitionId);
    await forEachConcurrent(partitions, 24, async partitionId => {
      const result = await this.connection.execute(`SELECT COUNT(*) AS queued_count
        FROM ts_matching_tasks_by_queue_kind_queued
        WHERE namespace_id = ? AND task_queue = ? AND task_kind = ? AND partition_id = ?`,
      [namespaceId, taskQueue, kind, partitionId]);
      const count = safeNumber(result.rows[0]?.queued_count ?? 0, 'queued task count');
      counts.set(partitionId, count);
    });
    return [...counts.values()].reduce((total, count) => safeNumber(total + count, 'queued task count'), 0);
  }

  async listTaskQueueBacklogCandidates(
    namespaceId: string,
    taskQueue: string,
    kinds: readonly MatchingTaskKind[],
    now: number,
  ): Promise<CassandraTaskQueueBacklogCandidate[]> {
    this.assertOpen();
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra Matching task backlog time is invalid');
    const matchingKinds = [...new Set(kinds)];
    const queueTypes = [...new Set(matchingKinds.map(matchingTaskQueueType))];
    if (queueTypes.length === 0) return [];

    const partitions: Array<{ taskQueueType: number; partitionId: number; priorityKey: number }> = [];
    for (const taskQueueType of queueTypes) {
      const priorities = await this.connection.execute(`SELECT priority_key FROM ts_matching_task_priority_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, [namespaceId, taskQueue, taskQueueType]);
      const priorityKeys = new Set(priorities.rows.map(row => safeNumber(row.priority_key, 'task backlog priority')));
      for (const priorityKey of priorityKeys) {
        for (let partitionId = 0; partitionId < matchingTaskQueuePartitionCount; partitionId += 1) {
          partitions.push({ taskQueueType, partitionId, priorityKey });
        }
      }
    }

    const indexedCandidates: Array<{
      taskId: string;
      revision: bigint;
      taskQueueType: number;
      partitionId: number;
      priorityKey: number;
      state: 'queued' | 'leased';
    }> = [];
    await forEachConcurrent(partitions, 16, async partition => {
      const [queuedRows, expiredRows] = await Promise.all([
        this.readAllPages(`SELECT task_id, revision FROM ts_matching_tasks_by_queue_backlog
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
          AND priority_key = ? AND available_at <= ?`, [
          namespaceId, taskQueue, partition.taskQueueType, partition.partitionId, partition.priorityKey, BigInt(now),
        ], 500),
        this.readAllPages(`SELECT task_id, revision FROM ts_matching_tasks_by_queue_expiry
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
          AND priority_key = ? AND lease_until <= ?`, [
          namespaceId, taskQueue, partition.taskQueueType, partition.partitionId, partition.priorityKey, BigInt(now),
        ], 500),
      ]);
      for (const [rows, state] of [[queuedRows, 'queued'], [expiredRows, 'leased']] as const) {
        for (const row of rows) {
        if (typeof row.task_id !== 'string') continue;
        indexedCandidates.push({
          taskId: row.task_id,
          revision: cassandraInt64(row.revision, 'task backlog index revision'),
          ...partition,
          state,
        });
        }
      }
    });

    const candidates: CassandraTaskQueueBacklogCandidate[] = [];
    const seen = new Set<string>();
    const leaseUntil = Number.isSafeInteger(now + 60_000) ? now + 60_000 : now;
    await forEachConcurrent(indexedCandidates, 32, async indexed => {
      if (seen.has(indexed.taskId)) return;
      const row = await this.getTaskById(indexed.taskId);
      const isQueued = row?.state === 'queued' && row.available_at !== null && row.available_at <= BigInt(now);
      const isExpiredLease = row?.state === 'leased' && row.lease_until !== null &&
        row.lease_until <= BigInt(now) && row.available_at !== null && row.available_at <= BigInt(now);
      if (!row || row.deleted || indexed.state === 'queued' && !isQueued ||
        indexed.state === 'leased' && !isExpiredLease || row.poll_namespace_id !== namespaceId ||
        row.task_queue !== taskQueue || !row.task_kind || !matchingKinds.includes(row.task_kind) ||
        matchingTaskQueueType(row.task_kind) !== indexed.taskQueueType ||
        row.partition_id !== indexed.partitionId || row.priority_key !== indexed.priorityKey ||
        row.created_at === null || row.revision !== indexed.revision) return;
      seen.add(indexed.taskId);
      candidates.push({
        task: toLeasedTask(row, 'eligibility-check', 'matching', leaseUntil, (row.attempt ?? 0) + 1),
        createdAt: safeNumber(row.created_at, 'task creation time'),
      });
    });
    return candidates;
  }

  async listTaskQueueMetricEvents(
    namespaceId: string,
    taskQueue: string,
    taskQueueTypes: readonly number[],
    now: number,
    windowMs: number,
  ): Promise<CassandraTaskQueueMetricEvent[]> {
    this.assertOpen();
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra Matching task metric time is invalid');
    const safeWindowMs = Math.max(1, Math.floor(windowMs));
    if (!Number.isSafeInteger(safeWindowMs)) throw new RangeError('Cassandra Matching task metric window is invalid');
    const queueTypes = [...new Set(taskQueueTypes)];
    if (queueTypes.length === 0) return [];

    const partitions: CassandraTaskQueueMetricPartition[] = [];
    for (const taskQueueType of queueTypes) {
      partitions.push(...await this.listTaskQueueMetricPartitions(
        namespaceId, taskQueue, taskQueueType, now, safeWindowMs,
      ));
    }
    const events: CassandraTaskQueueMetricEvent[] = [];
    await forEachConcurrent(partitions, 16, async partition => {
      const from = Math.max(now - safeWindowMs, partition.bucketStart);
      const until = Math.min(now, partition.bucketStart + taskQueueMetricBucketMs - 1);
      if (from > until) return;
      for (const eventType of taskQueueMetricEventTypes) {
        let pageState: Buffer | undefined;
        do {
          const result = await this.connection.execute(`SELECT task_id
            FROM ts_matching_task_queue_metric_events
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket_start = ?
              AND priority_key = ? AND event_type = ? AND event_time >= ? AND event_time <= ?`, [
            namespaceId, taskQueue, partition.taskQueueType, BigInt(partition.bucketStart), partition.priorityKey,
            eventType, BigInt(from), BigInt(until),
          ], { fetchSize: 1_000, ...(pageState ? { pageState } : {}) });
          for (const row of result.rows) {
            if (typeof row.task_id !== 'string' || !row.task_id) continue;
            events.push({ priorityKey: partition.priorityKey, eventType, taskId: row.task_id });
          }
          pageState = result.pageState ? Buffer.from(result.pageState, 'hex') : undefined;
        } while (pageState);
      }
    });
    return events;
  }

  async getTaskForQueueMetrics(taskId: string, now: number): Promise<LeasedTask | undefined> {
    this.assertOpen();
    if (!taskId || !Number.isSafeInteger(now) || now < 0) return undefined;
    const row = await this.getTaskById(taskId);
    if (!row || !row.namespace_id || !row.poll_namespace_id || !row.workflow_id || !row.run_id || !row.task_kind ||
      !row.task_queue || row.scheduled_event_id === null || row.available_at === null || row.history_shard_id === null) {
      return undefined;
    }
    const leaseUntil = row.lease_until === null ? now + 1 : safeNumber(row.lease_until, 'task metric lease expiration');
    return toLeasedTask({ ...row, deleted: false }, row.task_token ?? 'queue-stats', row.lease_owner ?? 'queue-stats',
      leaseUntil, row.attempt ?? 0);
  }

  async waitForTaskQueueChange(
    namespaceId: string,
    taskQueue: string,
    afterVersion: number,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<void> {
    const deadline = monotonicNow() + Math.max(0, timeoutMs);
    while (!signal?.aborted) {
      if (await this.getTaskQueueChangeVersion(namespaceId, taskQueue) !== afterVersion) return;
      const remaining = deadline - monotonicNow();
      if (remaining <= 0) return;
      const localVersion = this.taskQueueChanges.getVersion(namespaceId, taskQueue);
      await this.taskQueueChanges.waitForChange(namespaceId, taskQueue, localVersion,
        Math.min(remaining, 250), signal);
    }
  }

  async publishTaskQueueChange(namespaceId: string, taskQueue: string): Promise<void> {
    this.assertOpen();
    if (await this.isNamespaceDeleted(namespaceId)) {
      this.taskQueueChanges.notify(namespaceId, taskQueue);
      await this.deleteNamespaceTaskQueueMetadata(namespaceId, taskQueue);
      return;
    }
    await this.writeNamespaceTaskQueueIndex(namespaceId, taskQueue);
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const current = await this.connection.execute(`SELECT version FROM ts_matching_task_queue_change_versions
        WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]);
      const existing = current.rows[0]?.version;
      if (existing === undefined) {
        const inserted = await this.connection.execute(`INSERT INTO ts_matching_task_queue_change_versions(
            namespace_id, task_queue, version
          ) VALUES (?, ?, 1) IF NOT EXISTS`, [namespaceId, taskQueue], this.connection.conditionalOptions());
        if (!inserted.wasApplied()) continue;
      } else {
        const previous = cassandraInt64(existing, 'task queue change version');
        if (previous < 0n || previous >= maximumInt64) {
          throw new RangeError('Cassandra Matching task queue change version exceeded the bigint range');
        }
        const updated = await this.connection.execute(`UPDATE ts_matching_task_queue_change_versions
          SET version = ? WHERE namespace_id = ? AND task_queue = ? IF version = ?`,
        [previous + 1n, namespaceId, taskQueue, previous], this.connection.conditionalOptions());
        if (!updated.wasApplied()) continue;
      }
      if (await this.isNamespaceDeleted(namespaceId)) {
        await this.deleteNamespaceTaskQueueMetadata(namespaceId, taskQueue);
        this.taskQueueChanges.notify(namespaceId, taskQueue);
        return;
      }
      this.taskQueueChanges.notify(namespaceId, taskQueue);
      return;
    }
    throw new Error(`Cassandra Matching task queue ${taskQueue} changed during 12 version updates`);
  }

  async getTaskQueuePartitionOwners(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<MatchingPartitionOwner[]> {
    this.assertOpen();
    if (await this.isNamespaceDeleted(namespaceId)) return [];
    await this.writeNamespaceTaskQueueIndex(namespaceId, taskQueue);
    for (let retry = 0; retry < 3; retry += 1) {
      const now = Date.now();
      const hosts = await this.listLiveHosts(now);
      if (hosts.length === 0) throw new Error('No live Cassandra Matching hosts are registered');
      const currentResult = await this.connection.execute(`SELECT partition_id, owner_id
        FROM ts_matching_partition_owners WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`,
      [namespaceId, taskQueue, taskQueueType]);
      const currentOwners = new Map<number, string>(currentResult.rows.map(row => [
        Number(row.partition_id), String(row.owner_id),
      ]));

      const owners: MatchingPartitionOwner[] = [];
      let retryWithLiveHosts = false;
      for (let partitionId = 0; partitionId < matchingTaskQueuePartitionCount; partitionId += 1) {
        const selected = matchingPartitionOwnerFor(namespaceId, taskQueue, taskQueueType, partitionId, hosts);
        if (!selected) throw new Error(`Matching partition ${partitionId} has no live owner`);
        const currentOwner = currentOwners.get(partitionId);
        const ownerId = currentOwner === selected.hostId
          ? currentOwner
          : await this.ensurePartitionOwner(namespaceId, taskQueue, taskQueueType, partitionId, selected.hostId, now);
        const ownerHost = hosts.find(host => host.hostId === ownerId);
        if (!ownerHost || ownerHost.leaseUntil <= Date.now()) {
          retryWithLiveHosts = true;
          break;
        }
        const parentPartitionId = matchingTaskQueueParentPartitionIndex(partitionId);
        owners.push({
          partitionId,
          ...(parentPartitionId === undefined ? {} : { parentPartitionId }),
          hostId: ownerHost.hostId,
          hostName: ownerHost.hostName,
          address: ownerHost.address,
          leaseUntil: ownerHost.leaseUntil,
        });
      }
      if (!retryWithLiveHosts) {
        if (await this.isNamespaceDeleted(namespaceId)) {
          await this.deleteNamespaceTaskQueueMetadata(namespaceId, taskQueue);
          return [];
        }
        return owners;
      }
    }
    throw new Error(`Cassandra Matching partition owners for ${taskQueue} changed during 3 assignment attempts`);
  }

  async getOwnedTaskQueuePartitions(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<number[]> {
    this.assertOpen();
    if (await this.isNamespaceDeleted(namespaceId)) return [];
    const [owners, host] = await Promise.all([
      this.connection.execute(`SELECT partition_id, owner_id FROM ts_matching_partition_owners
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, [namespaceId, taskQueue, taskQueueType]),
      this.connection.execute(`SELECT lease_until, instance_id FROM ts_matching_service_hosts
        WHERE membership_partition = ? AND host_id = ?`, [membershipPartition, this.hostId]),
    ]);
    if (host.rows[0]?.lease_until === undefined ||
      timestampMs(host.rows[0].lease_until, 'host lease') <= Date.now() ||
      host.rows[0]?.instance_id !== this.hostInstanceId) return [];
    return owners.rows.filter(row => row.owner_id === this.hostId)
      .map(row => Number(row.partition_id))
      .filter(partitionId => Number.isSafeInteger(partitionId) && partitionId >= 0 &&
        partitionId < matchingTaskQueuePartitionCount);
  }

  async registerTaskQueuePoller(options: MatchingTaskPollerOptions): Promise<void> {
    this.assertOpen();
    if (!options.pollerId || !Number.isSafeInteger(options.partitionId) || options.partitionId < 0 ||
      options.partitionId >= matchingTaskQueuePartitionCount || !options.identity ||
      !Number.isSafeInteger(options.leaseMs) || options.leaseMs < 1_000) {
      throw new Error('Matching poller registration is invalid');
    }
    if (await this.isNamespaceDeleted(options.namespaceId)) return;
    await this.writeNamespaceTaskQueueIndex(options.namespaceId, options.taskQueue);
    if (await this.isNamespaceDeleted(options.namespaceId)) {
      await this.deleteNamespaceTaskQueueMetadata(options.namespaceId, options.taskQueue);
      return;
    }
    if (!await this.hasCurrentHostSession()) {
      throw new Error('Cassandra Matching host ownership lease is not active in this process');
    }
    const now = Date.now();
    const key = [options.namespaceId, options.taskQueue, options.taskQueueType];
    const prior = await this.connection.execute(`SELECT host_id, host_instance_id, lease_until FROM ts_matching_task_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? AND poller_id = ?`,
    [...key, options.partitionId, options.pollerId]);
    const oldHost = prior.rows[0]?.host_id;
    const oldLeaseUntil = prior.rows[0]?.lease_until;
    await this.connection.execute(`INSERT INTO ts_matching_task_pollers(
        namespace_id, task_queue, task_queue_type, partition_id, poller_id, host_id, lease_until, history_until,
        identity, worker_instance_key, host_instance_id
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?`, [
      ...key,
      options.partitionId,
      options.pollerId,
      this.hostId,
      new Date(now + options.leaseMs),
      new Date(now + matchingTaskPollerHistoryMs),
      options.identity,
      options.workerInstanceKey,
      this.hostInstanceId,
      leaseTtlSeconds(matchingTaskPollerHistoryMs),
    ]);
    const newlyActive = oldHost !== this.hostId || prior.rows[0]?.host_instance_id !== this.hostInstanceId ||
      !oldLeaseUntil || timestampMs(oldLeaseUntil, 'poller lease') <= now;
    if (await this.isNamespaceDeleted(options.namespaceId)) {
      await this.deleteNamespaceTaskQueueMetadata(options.namespaceId, options.taskQueue);
      return;
    }
    if (newlyActive) await this.publishTaskQueueChange(options.namespaceId, options.taskQueue);
  }

  async unregisterTaskQueuePoller(options: MatchingTaskPollerOptions): Promise<void> {
    this.assertOpen();
    if (!await this.hasCurrentHostSession()) return;
    const now = Date.now();
    const prior = await this.connection.execute(`SELECT host_id, host_instance_id, lease_until FROM ts_matching_task_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? AND poller_id = ?`,
    [options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId, options.pollerId]);
    const oldLeaseUntil = prior.rows[0]?.lease_until;
    if (prior.rows[0]?.host_id !== this.hostId || prior.rows[0]?.host_instance_id !== this.hostInstanceId ||
      oldLeaseUntil === undefined ||
      timestampMs(oldLeaseUntil, 'poller lease') <= now) return;
    const result = await this.connection.execute(`UPDATE ts_matching_task_pollers USING TTL ? SET
        lease_until = ?, history_until = ?, identity = ?, worker_instance_key = ?
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? AND poller_id = ?
      IF host_id = ? AND lease_until = ? AND host_instance_id = ?`, [leaseTtlSeconds(matchingTaskPollerHistoryMs), new Date(now),
      new Date(now + matchingTaskPollerHistoryMs), options.identity, options.workerInstanceKey,
      options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId, options.pollerId,
      this.hostId, oldLeaseUntil, this.hostInstanceId], this.connection.conditionalOptions());
    if (result.wasApplied()) await this.publishTaskQueueChange(options.namespaceId, options.taskQueue);
  }

  async getTaskQueuePollerPartitions(namespaceId: string, taskQueue: string, taskQueueType: number): Promise<number[]> {
    this.assertOpen();
    const result = await this.connection.execute(`SELECT partition_id, poller_id, host_id, host_instance_id, lease_until
      FROM ts_matching_task_pollers WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`,
    [namespaceId, taskQueue, taskQueueType]);
    const now = Date.now();
    const hosts = new Map((await this.listLiveHosts(now)).map(host => [host.hostId, host.instanceId]));
    return [...new Set(result.rows.filter(row => row.lease_until !== undefined &&
      timestampMs(row.lease_until, 'poller lease') > now &&
      hosts.get(String(row.host_id)) === row.host_instance_id).map(row => Number(row.partition_id)))].sort((a, b) => a - b);
  }

  async listTaskQueuePartitionPollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): Promise<Array<{ identity: string; workerInstanceKey: string }>> {
    this.assertOpen();
    if (!Number.isSafeInteger(partitionId) || partitionId < 0 || partitionId >= matchingTaskQueuePartitionCount ||
      !Number.isSafeInteger(now) || now < 0) {
      throw new RangeError('Cassandra Matching partition poller query is invalid');
    }
    const result = await this.connection.execute(`SELECT identity, worker_instance_key, history_until
      FROM ts_matching_task_pollers WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?`,
    [namespaceId, taskQueue, taskQueueType, partitionId]);
    return result.rows.filter(row => typeof row.identity === 'string' &&
      row.identity.length > 0 && row.history_until !== undefined &&
      timestampMs(row.history_until, 'poller history') > now).map(row => ({
      identity: String(row.identity),
      workerInstanceKey: String(row.worker_instance_key ?? ''),
    }));
  }

  async getTaskQueuePartitionBacklogStats(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): Promise<{ approximateBacklogCount: number; approximateBacklogAgeMs: number }> {
    const kinds = matchingTaskKindsForQueueType(taskQueueType);
    if (kinds.length === 0 || !Number.isSafeInteger(partitionId) || partitionId < 0 ||
      partitionId >= matchingTaskQueuePartitionCount) {
      throw new RangeError('Matching partition backlog query is invalid');
    }
    const byPriority = await this.getTaskQueueBacklogStatsByPriority(
      namespaceId, taskQueue, [taskQueueType], now, partitionId,
    );
    return Object.values(byPriority).reduce((total, stats) => ({
      approximateBacklogCount: total.approximateBacklogCount + stats.approximateBacklogCount,
      approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, stats.approximateBacklogAgeMs),
    }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0 });
  }

  async getQueueDepth(now: number): Promise<number> {
    return (await this.getQueueBacklogStats(now)).approximateBacklogCount;
  }

  async getQueueBacklogStats(now: number) {
    this.assertOpen();
    const ids = new Set<string>();
    for (let bucket = 0; bucket < matchingBucketCount; bucket += 1) {
      const queued = await this.readAllPages(`SELECT task_id FROM ts_matching_tasks_by_state
        WHERE bucket = ? AND state = 'queued' AND available_at <= ?`, [bucket, BigInt(now)], 500);
      const expired = await this.readAllPages(`SELECT task_id FROM ts_matching_tasks_by_expiry
        WHERE bucket = ? AND lease_until <= ?`, [bucket, BigInt(now)], 500);
      for (const row of [...queued, ...expired]) if (typeof row.task_id === 'string') ids.add(row.task_id);
    }
    let depth = 0;
    let oldest = now;
    await forEachConcurrent([...ids], 32, async id => {
      const row = await this.getTaskById(id);
      if (!row || row.deleted || row.available_at === null) return;
      if (row.state === 'queued' && row.available_at <= BigInt(now)) depth += 1;
      else if (row.state === 'leased' && row.lease_until !== null && row.lease_until <= BigInt(now) &&
        row.available_at <= BigInt(now)) depth += 1;
      else return;
      if (row.created_at !== null) oldest = Math.min(oldest, Number(row.created_at));
    });
    return { approximateBacklogCount: depth, approximateBacklogAgeMs: now - oldest };
  }

  async getTaskQueueUserDataReplicationOutboxDepth(now: number): Promise<number> {
    this.assertOpen();
    let depth = 0;
    const countedOutboxes = new Set<string>();
    for (let bucket = 0; bucket < matchingBucketCount; bucket += 1) {
      const indexed = await this.readAllPages(`SELECT available_at, namespace_id, task_queue, revision
        FROM ts_matching_task_user_data_outbox_work WHERE bucket = ? AND available_at <= ?`,
      [bucket, BigInt(now)], 500);
      for (const row of indexed) {
        if (typeof row.namespace_id !== 'string' || typeof row.task_queue !== 'string') continue;
        const revision = cassandraInt64(row.revision, 'outbox index revision');
        const availableAt = cassandraInt64(row.available_at, 'outbox index availability');
        const outbox = await this.getOutboxRow(row.namespace_id, row.task_queue);
        // The work index is written before the canonical intent. Keep entries whose intent
        // has not appeared yet so a concurrent depth scan cannot erase an in-flight write.
        if (!outbox || outbox.revision < revision) continue;
        if (outbox.revision > revision || outbox.sentRevision >= outbox.revision) {
          await this.deleteOutboxWork(row.namespace_id, row.task_queue, safeNumber(availableAt, 'outbox index availability'), revision);
          continue;
        }
        const currentWorkAt = Math.max(outbox.availableAt, outbox.leaseUntil);
        if (availableAt !== BigInt(currentWorkAt)) {
          await this.writeOutboxWork(row.namespace_id, row.task_queue, currentWorkAt, outbox.revision);
          await this.deleteOutboxWork(row.namespace_id, row.task_queue, safeNumber(availableAt, 'outbox index availability'), revision);
        }
        if (outbox.prepared && outbox.sentRevision < outbox.revision &&
          outbox.availableAt <= now && outbox.leaseUntil <= now) {
          const key = `${row.namespace_id}\0${row.task_queue}\0${outbox.revision}`;
          if (!countedOutboxes.has(key)) {
            countedOutboxes.add(key);
            depth += 1;
          }
        }
      }
    }
    return depth;
  }

  async needsBootstrap(): Promise<boolean> {
    this.assertOpen();
    const result = await this.connection.execute(`SELECT bootstrap_complete FROM ts_matching_task_store_state
      WHERE state_id = ?`, [stateId]);
    if (typeof result.rows[0]?.bootstrap_complete !== 'boolean') {
      throw new Error('Cassandra Matching task store state is missing');
    }
    return result.rows[0].bootstrap_complete === false;
  }

  async completeBootstrap(): Promise<void> {
    this.assertOpen();
    await this.connection.execute(`UPDATE ts_matching_task_store_state SET bootstrap_complete = true
      WHERE state_id = ?`, [stateId]);
  }

  async applySnapshot(snapshot: MatchingTaskSnapshot): Promise<{ changed: boolean; added: boolean }> {
    this.assertOpen();
    if (!snapshot || !snapshot.id || !Number.isSafeInteger(snapshot.revision) || snapshot.revision < 1) {
      throw new Error('Matching task snapshot is incomplete');
    }
    if (!['queued', 'leased', 'completed', 'deleted'].includes(snapshot.state)) {
      throw new Error('Matching task snapshot has an invalid state');
    }
    const removesTask = snapshot.state === 'deleted' || snapshot.state === 'completed';
    let historyShardId: number | undefined;

    if (!removesTask) {
      if (!taskKinds.includes(snapshot.kind) || !snapshot.namespaceId || !snapshot.pollNamespaceId || !snapshot.workflowId ||
        !snapshot.runId || !snapshot.taskQueue || !Number.isSafeInteger(snapshot.scheduledEventId) ||
        !Number.isSafeInteger(snapshot.availableAt) || !Number.isSafeInteger(snapshot.createdAt) ||
        !Number.isSafeInteger(snapshot.attempt) || !Number.isSafeInteger(snapshot.priorityKey) ||
        snapshot.priorityKey < 1 || snapshot.priorityKey > 5 ||
        typeof snapshot.fairnessKey !== 'string' || !isValidMatchingTaskFairnessWeight(snapshot.fairnessWeight) ||
        (snapshot.kind === 'workflow-query' && !snapshot.queryId)) {
        throw new Error('Matching task snapshot has invalid task metadata');
      }
      if (typeof snapshot.temporalTaskId !== 'string' || !/^[1-9][0-9]*$/.test(snapshot.temporalTaskId) ||
        cassandraInt64(snapshot.temporalTaskId, 'Temporal task ID') <= 0n) {
        throw new Error('Matching task snapshot has an invalid Temporal task ID');
      }
      const expectedShardId = workflowHistoryShardId(snapshot.namespaceId, snapshot.workflowId, this.historyShardCount);
      historyShardId = snapshot.historyShardId ?? expectedShardId;
      if (!Number.isSafeInteger(historyShardId) || historyShardId !== expectedShardId) {
        throw new Error('Matching task snapshot has an invalid History shard ID');
      }
    }

    if (!removesTask) {
      const deletedNamespaces = await this.deletedSnapshotNamespaces(snapshot);
      if (deletedNamespaces.length > 0) {
        const changed = await this.tombstoneTaskForDeletedNamespace(snapshot.id, deletedNamespaces);
        return { changed, added: false };
      }
    }

    for (let attempt = 0; attempt < 12; attempt += 1) {
      const existing = await this.getTaskById(snapshot.id);
      const snapshotRevision = BigInt(snapshot.revision);
      // A terminal projection at the same revision can race an earlier start projection.
      if (existing && (existing.revision > snapshotRevision ||
        existing.revision === snapshotRevision && (!removesTask || existing.deleted))) {
        if (!existing.deleted) {
          await this.writeTaskIndexes(existing);
          await this.clearPendingTaskPassWritesForTask(existing);
          await this.recordTaskQueueAddMetric(existing);
        } else {
          await this.clearPendingTaskPassWritesForTask(existing);
          await this.finishTaskDeletion(existing, snapshot.id);
        }
        return { changed: false, added: false };
      }
      const hasActiveLease = existing && !existing.deleted &&
        (existing.state === 'leased' || existing.state === 'started') && existing.task_token !== null &&
        existing.lease_until !== null && existing.lease_until > BigInt(Date.now());
      // History's newer query revision fences the old attempt, so the queued snapshot can take over now.
      const replacesWorkflowQueryLease = snapshot.state === 'queued' && snapshot.kind === 'workflow-query' &&
        existing?.task_kind === 'workflow-query' && existing.query_id === snapshot.queryId;
      if (snapshot.state === 'queued' && hasActiveLease && !replacesWorkflowQueryLease) {
        // Keep the active token valid and let the outbox retry this projection after the lease ends.
        if (existing.available_at !== null &&
          BigInt(snapshot.availableAt!) < existing.available_at) {
          const changed = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET available_at = ?
            WHERE task_id = ? IF revision = ? AND state = ? AND task_token = ? AND lease_until = ? AND deleted = false`,
          [BigInt(snapshot.availableAt!), snapshot.id, existing.revision,
            existing.state, existing.task_token, existing.lease_until], this.connection.conditionalOptions());
          if (!changed.wasApplied()) continue;
          if (existing.poll_namespace_id && existing.task_queue) {
            await this.publishTaskQueueChange(existing.poll_namespace_id, existing.task_queue);
          }
        }
        throw new Error('Task snapshot update is waiting for its active Matching lease to finish');
      }
      const liveExisting = existing && !existing.deleted ? existing : undefined;
      if (removesTask) {
        const applied = await this.saveTaskTombstone(snapshot.id, BigInt(snapshot.revision), existing);
        if (!applied) continue;
        if (liveExisting) await this.finishTaskDeletion(liveExisting, snapshot.id);
        return { changed: true, added: false };
      }

      if (historyShardId === undefined) throw new Error('Matching task snapshot has no validated History shard ID');
      const taskQueueType = matchingTaskQueueType(snapshot.kind);
      const metadataChanged = !liveExisting || liveExisting.poll_namespace_id !== snapshot.pollNamespaceId ||
        liveExisting.task_queue !== snapshot.taskQueue ||
        matchingTaskQueueType(liveExisting.task_kind ?? snapshot.kind) !== taskQueueType ||
        liveExisting.priority_key !== snapshot.priorityKey || liveExisting.fairness_key !== snapshot.fairnessKey ||
        liveExisting.fairness_weight !== snapshot.fairnessWeight;
      const partitionId = liveExisting?.partition_id ?? matchingTaskPartitionIndex(snapshot.id);
      let subqueueIndex: number;
      let taskPass = 0n;
      let reservation: { key: readonly unknown[]; subqueueIndex: number; token: string } | undefined;
      let saveAttemptInFlight = false;
      let rowSaved = false;
      let subqueueIndexWritten = false;
      try {
        const canReuseTaskPass = Boolean(liveExisting && !metadataChanged &&
          liveExisting.task_pass !== null && liveExisting.task_pass > 0n);
        if (canReuseTaskPass && liveExisting) {
          subqueueIndex = liveExisting.subqueue_index ?? 0;
          taskPass = liveExisting.task_pass!;
        } else {
          subqueueIndex = await this.ensureSubqueue(snapshot.pollNamespaceId, snapshot.taskQueue, taskQueueType, snapshot.priorityKey);
        }
        const key = [snapshot.pollNamespaceId, snapshot.taskQueue, taskQueueType];
        const token = pendingTaskPassWriteToken(snapshot.id, snapshot.revision, subqueueIndex);
        await this.reserveTaskPassWrite(key, subqueueIndex, token);
        reservation = { key, subqueueIndex, token };
        if (!canReuseTaskPass) {
          taskPass = await this.allocateTaskPass(snapshot.pollNamespaceId, snapshot.taskQueue, taskQueueType,
            snapshot.priorityKey, snapshot.fairnessKey, snapshot.fairnessWeight, subqueueIndex);
        }

        const row = this.snapshotRow(snapshot, {
          historyShardId,
          partitionId,
          subqueueIndex,
          taskPass,
          taskQueueType,
        });
        const currentLeaseUntil = liveExisting?.lease_until;
        // History may publish the start after a heartbeat; keep the later expiry for this same token.
        const preservesCurrentLease = Boolean(liveExisting && snapshot.state === 'leased' &&
          snapshot.startedEventId !== undefined && snapshot.startedEventId !== null &&
          liveExisting.task_token !== null && liveExisting.task_token === row.task_token &&
          liveExisting.lease_owner !== null && (liveExisting.state === 'leased' || liveExisting.state === 'started') &&
          currentLeaseUntil !== null && currentLeaseUntil !== undefined);
        if (preservesCurrentLease && currentLeaseUntil !== null && currentLeaseUntil !== undefined &&
          currentLeaseUntil > (row.lease_until ?? 0n)) {
          row.lease_until = currentLeaseUntil;
        }
        saveAttemptInFlight = true;
        const applied = await this.saveTaskRow(row, existing, preservesCurrentLease);
        saveAttemptInFlight = false;
        if (!applied) continue;
        rowSaved = true;
        if (liveExisting) await this.deleteTaskIndexes(liveExisting, preservesCurrentLease);
        if (liveExisting && metadataChanged) await this.advanceSubqueueAck(liveExisting, snapshot.id);
        await this.writeTaskIndexes(row);
        subqueueIndexWritten = true;
        const deletedNamespaces = await this.deletedSnapshotNamespaces(snapshot);
        if (deletedNamespaces.length > 0) {
          await this.deleteTaskIndexes(row);
          const changed = await this.tombstoneTaskForDeletedNamespace(snapshot.id, deletedNamespaces);
          return { changed, added: false };
        }
        const latest = await this.getTaskById(snapshot.id);
        if (latest && latest.revision > row.revision) {
          const latestKeepsTaskToken = !latest.deleted && (latest.state === 'leased' || latest.state === 'started') &&
            row.task_token !== null && latest.task_token === row.task_token;
          await this.deleteTaskIndexes(row, latestKeepsTaskToken);
          if (!latest.deleted) await this.writeTaskIndexes(latest);
          await this.clearPendingTaskPassWritesForTask(latest);
        } else {
          await this.clearPendingTaskPassWritesForTask(row);
          await this.recordTaskQueueAddMetric(latest ?? row);
        }
        if (reservation && liveExisting) await this.advanceSubqueueAck(liveExisting, snapshot.id);
        await this.publishTaskQueueChange(snapshot.pollNamespaceId, snapshot.taskQueue);
        return { changed: true, added: !liveExisting };
      } finally {
        if (reservation && !saveAttemptInFlight && (!rowSaved || subqueueIndexWritten)) {
          await this.releaseTaskPassWrite(reservation.key, reservation.subqueueIndex, reservation.token);
        }
      }
    }
    throw new Error(`Cassandra Matching task ${snapshot.id} changed during 12 snapshot updates`);
  }

  async dropQueuedTask(taskId: string): Promise<{ namespaceId: string; taskQueue: string } | undefined> {
    this.assertOpen();
    const now = Date.now();
    let row = await this.getTaskById(taskId);
    if (row?.deleted) {
      await this.finishTaskDeletion(row, taskId);
      return undefined;
    }
    const isExpiredLease = row?.state === 'leased' && row.lease_until !== null &&
      row.lease_until <= BigInt(now) && row.available_at !== null && row.available_at <= BigInt(now);
    if (!row || (row.state !== 'queued' && !isExpiredLease) || !row.poll_namespace_id || !row.task_queue) {
      return undefined;
    }
    const stateCondition = isExpiredLease ? ' AND lease_until = ?' : '';
    const deleted = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET deleted = true
      WHERE task_id = ? IF revision = ? AND state = ? AND deleted = false${stateCondition}`,
    [taskId, row.revision, row.state, ...(isExpiredLease ? [row.lease_until!] : [])], this.connection.conditionalOptions());
    if (!deleted.wasApplied()) {
      row = await this.getTaskById(taskId);
      if (row?.deleted) await this.finishTaskDeletion(row, taskId);
      return undefined;
    }
    await this.finishTaskDeletion(row, taskId);
    return { namespaceId: row.poll_namespace_id, taskQueue: row.task_queue };
  }

  async getTaskQueueUserData(namespaceId: string, taskQueue: string): Promise<MatchingTaskQueueUserDataRecord | undefined> {
    this.assertOpen();
    const result = await this.connection.execute(`SELECT version, data_base64, updated_at
      FROM ts_matching_task_queue_user_data WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]);
    const row = result.rows[0];
    if (!row) return undefined;
    return {
      namespaceId,
      taskQueue,
      version: safeNumber(row.version, 'task queue user data version'),
      dataBase64: String(row.data_base64 ?? ''),
      updatedAt: safeNumber(row.updated_at, 'task queue user data update time'),
    };
  }

  async isNamespaceDeleted(namespaceId: string): Promise<boolean> {
    this.assertOpen();
    const result = await this.connection.execute(`SELECT deleted FROM ts_matching_namespace_lifecycle
      WHERE namespace_id = ?`, [namespaceId]);
    return result.rows[0]?.deleted === true;
  }

  private async deletedSnapshotNamespaces(snapshot: MatchingTaskSnapshot): Promise<string[]> {
    return this.deletedNamespaces([snapshot.namespaceId, snapshot.pollNamespaceId]);
  }

  private async deletedTaskNamespaces(row: CassandraMatchingTaskRow): Promise<string[]> {
    return this.deletedNamespaces([row.namespace_id ?? '', row.poll_namespace_id ?? '']);
  }

  private async deletedNamespaces(namespaceValues: readonly string[]): Promise<string[]> {
    const namespaceIds = [...new Set(namespaceValues.filter(Boolean))].sort(compareStringsOrdinal);
    const deleted = await Promise.all(namespaceIds.map(async namespaceId =>
      await this.isNamespaceDeleted(namespaceId) ? namespaceId : undefined));
    return deleted.filter((namespaceId): namespaceId is string => namespaceId !== undefined);
  }

  private async tombstoneTaskForDeletedNamespace(taskId: string, namespaceIds: readonly string[]): Promise<boolean> {
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const row = await this.getTaskById(taskId);
      if (!row || (!namespaceIds.includes(row.namespace_id ?? '') &&
        !namespaceIds.includes(row.poll_namespace_id ?? ''))) return false;
      if (row.deleted) {
        await this.finishTaskDeletion(row, taskId);
        return true;
      }
      if (!await this.saveTaskTombstone(taskId, row.revision, row)) continue;
      await this.finishTaskDeletion({ ...row, deleted: true }, taskId);
      return true;
    }
    throw new Error(`Cassandra Matching task ${taskId} changed during 12 namespace deletion checks`);
  }

  async deleteNamespaceUserData(namespaceId: string): Promise<void> {
    this.assertOpen();
    const userDataRows = await this.readAllPages(`SELECT task_queue FROM ts_matching_task_queue_user_data
      WHERE namespace_id = ?`, [namespaceId], 500);
    const projectionRows = await this.readAllPages(`SELECT task_queue FROM ts_matching_worker_versioning_projection
      WHERE namespace_id = ?`, [namespaceId], 500);
    await this.connection.execute(`INSERT INTO ts_matching_namespace_lifecycle(namespace_id, deleted)
      VALUES (?, true) IF NOT EXISTS`, [namespaceId], this.connection.conditionalOptions());
    const indexedQueues = await this.readAllPages(`SELECT task_queue FROM ts_matching_namespace_task_queues
      WHERE namespace_id = ?`, [namespaceId], 500);
    const taskQueues = new Set([...userDataRows, ...projectionRows, ...indexedQueues]
      .map(row => String(row.task_queue)).filter(Boolean));
    await this.clearNamespaceUserData(namespaceId);
    await forEachConcurrent([...taskQueues], 8, async taskQueue => {
      await this.deleteNamespaceTaskQueueMetadata(namespaceId, taskQueue);
      this.taskQueueChanges.notify(namespaceId, taskQueue);
    });
  }

  async updateTaskQueueUserData(
    namespaceId: string,
    taskQueue: string,
    expectedVersion: number,
    dataBase64: string,
    updatedAt: number,
    replicate = true,
  ): Promise<MatchingTaskQueueUserDataRecord | undefined> {
    this.assertOpen();
    validateUserDataUpdate(expectedVersion, updatedAt);
    if (await this.isNamespaceDeleted(namespaceId)) return undefined;
    for (let attempt = 0; attempt < 12; attempt += 1) {
      let outbox = replicate ? await this.getOutboxRow(namespaceId, taskQueue) : undefined;
      if (outbox && !outbox.prepared && outbox.sentRevision < outbox.revision) {
        if (!await this.settleTaskQueueUserDataOutboxIntent(namespaceId, taskQueue)) return undefined;
        outbox = await this.getOutboxRow(namespaceId, taskQueue);
      }
      const current = await this.getTaskQueueUserData(namespaceId, taskQueue);
      if ((current?.version ?? 0) !== expectedVersion) {
        if (current?.version === expectedVersion + 1 && current.dataBase64 === dataBase64 && current.updatedAt === updatedAt) {
          return current;
        }
        return undefined;
      }
      const nextVersion = expectedVersion + 1;
      const nextOutboxRevision = outbox ? outbox.revision + 1n : 1n;
      if (replicate) {
        await this.writeOutboxWork(namespaceId, taskQueue, updatedAt, nextOutboxRevision);
        const intent = outboxCasStatement(namespaceId, taskQueue, outbox, nextOutboxRevision,
          nextVersion, dataBase64, updatedAt, updatedAt);
        const prepared = await this.connection.execute(intent.query, intent.parameters, this.connection.conditionalOptions());
        if (!prepared.wasApplied()) {
          const latest = await this.getOutboxRow(namespaceId, taskQueue);
          if (!latest || latest.revision < nextOutboxRevision) {
            await this.deleteOutboxWork(namespaceId, taskQueue, updatedAt, nextOutboxRevision);
          }
          continue;
        }
      }

      const dataUpdate = userDataCasStatement(namespaceId, taskQueue, current?.version,
        nextVersion, dataBase64, updatedAt);
      const applied = await this.connection.execute(dataUpdate.query, dataUpdate.parameters,
        this.connection.conditionalOptions());
      if (!applied.wasApplied()) {
        if (replicate && !await this.settleTaskQueueUserDataOutboxIntent(namespaceId, taskQueue)) {
          throw new Error(`Cassandra Matching user data outbox ${taskQueue} could not be settled`);
        }
        const latest = await this.getTaskQueueUserData(namespaceId, taskQueue);
        if (latest?.version === nextVersion && latest.dataBase64 === dataBase64 && latest.updatedAt === updatedAt) {
          return latest;
        }
        return undefined;
      }

      if (replicate) {
        const ready = await this.setTaskQueueUserDataOutboxPrepared(namespaceId, taskQueue, nextOutboxRevision);
        if (!ready) {
          const settled = await this.settleTaskQueueUserDataOutboxIntent(namespaceId, taskQueue);
          if (!settled) throw new Error(`Cassandra Matching user data outbox ${taskQueue} could not be committed`);
        }
        if (outbox) await this.deleteOutboxWork(namespaceId, taskQueue,
          Math.max(outbox.availableAt, outbox.leaseUntil), outbox.revision);
      }
      if (await this.isNamespaceDeleted(namespaceId)) {
        await this.clearNamespaceUserData(namespaceId);
        await this.publishTaskQueueChange(namespaceId, taskQueue);
        return undefined;
      }
      await this.publishTaskQueueChange(namespaceId, taskQueue);
      return { namespaceId, taskQueue, version: nextVersion, dataBase64, updatedAt };
    }
    return undefined;
  }

  async claimTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<MatchingTaskQueueUserDataReplicationOutboxRecord[]> {
    this.assertOpen();
    const boundedLimit = Math.max(1, Math.min(500, Math.floor(limit)));
    const candidates: Array<{ namespaceId: string; taskQueue: string; revision: bigint; availableAt: bigint }> = [];
    for (let bucket = 0; bucket < matchingBucketCount; bucket += 1) {
      const rows = await this.readAllPages(`SELECT available_at, namespace_id, task_queue, revision
        FROM ts_matching_task_user_data_outbox_work WHERE bucket = ? AND available_at <= ?`,
      [bucket, BigInt(now)], 500);
      for (const row of rows) {
        if (typeof row.namespace_id === 'string' && typeof row.task_queue === 'string') {
          candidates.push({ namespaceId: row.namespace_id, taskQueue: row.task_queue,
            revision: cassandraInt64(row.revision, 'outbox index revision'),
            availableAt: cassandraInt64(row.available_at, 'outbox index availability') });
        }
      }
    }
    candidates.sort((a, b) => a.availableAt < b.availableAt ? -1 : a.availableAt > b.availableAt ? 1 :
      compareStringsOrdinal(a.namespaceId, b.namespaceId) || compareStringsOrdinal(a.taskQueue, b.taskQueue));
    const claimed: MatchingTaskQueueUserDataReplicationOutboxRecord[] = [];
    for (const candidate of candidates) {
      if (claimed.length >= boundedLimit) break;
      let current = await this.getOutboxRow(candidate.namespaceId, candidate.taskQueue);
      if (!current || current.revision < candidate.revision) continue;
      if (current.revision > candidate.revision || current.sentRevision >= current.revision) {
        await this.deleteOutboxWork(candidate.namespaceId, candidate.taskQueue,
          safeNumber(candidate.availableAt, 'outbox work time'), candidate.revision);
        continue;
      }
      if (!current.prepared) {
        const settled = await this.settleTaskQueueUserDataOutboxIntent(candidate.namespaceId, candidate.taskQueue);
        if (!settled) continue;
        current = await this.getOutboxRow(candidate.namespaceId, candidate.taskQueue);
        if (!current || current.revision !== candidate.revision || !current.prepared ||
          current.sentRevision >= current.revision) continue;
      }
      const currentWorkAt = Math.max(current.availableAt, current.leaseUntil);
      if (currentWorkAt > now) {
        if (candidate.availableAt !== BigInt(currentWorkAt)) {
          await this.writeOutboxWork(candidate.namespaceId, candidate.taskQueue, currentWorkAt, current.revision);
          await this.deleteOutboxWork(candidate.namespaceId, candidate.taskQueue,
            safeNumber(candidate.availableAt, 'outbox work time'), candidate.revision);
        }
        continue;
      }
      const leaseUntil = now + leaseMs;
      await this.writeOutboxWork(candidate.namespaceId, candidate.taskQueue, leaseUntil, candidate.revision);
      const claim = await this.connection.execute(`UPDATE ts_matching_task_queue_user_data_outbox
        SET lease_until = ? WHERE namespace_id = ? AND task_queue = ?
        IF revision = ? AND sent_revision = ? AND available_at = ? AND lease_until = ?`,
      [BigInt(leaseUntil), candidate.namespaceId, candidate.taskQueue, current.revision, current.sentRevision,
        BigInt(current.availableAt), BigInt(current.leaseUntil)], this.connection.conditionalOptions());
      if (!claim.wasApplied()) continue;
      await this.deleteOutboxWork(candidate.namespaceId, candidate.taskQueue,
        safeNumber(candidate.availableAt, 'outbox work time'), candidate.revision);
      if (candidate.availableAt !== BigInt(currentWorkAt)) {
        await this.deleteOutboxWork(candidate.namespaceId, candidate.taskQueue, currentWorkAt, candidate.revision);
      }
      claimed.push({
        namespaceId: candidate.namespaceId,
        taskQueue: candidate.taskQueue,
        revision: safeNumber(current.revision, 'outbox revision'),
        version: safeNumber(current.userDataVersion, 'outbox user data version'),
        dataBase64: current.dataBase64,
        attempts: current.attempts,
        leaseUntil,
      });
    }
    return claimed;
  }

  async completeTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    this.assertOpen();
    const current = await this.getOutboxRow(namespaceId, taskQueue);
    if (!current || !current.prepared || current.revision < BigInt(revision) ||
      current.sentRevision >= BigInt(revision) || current.leaseUntil !== leaseUntil) return false;
    const result = await this.connection.execute(`UPDATE ts_matching_task_queue_user_data_outbox
      SET sent_revision = ?, lease_until = 0 WHERE namespace_id = ? AND task_queue = ?
      IF revision = ? AND sent_revision = ? AND prepared = true AND lease_until = ?`,
    [BigInt(revision), namespaceId, taskQueue, current.revision, current.sentRevision, BigInt(leaseUntil)],
    this.connection.conditionalOptions());
    if (!result.wasApplied()) return false;
    if (current.revision === BigInt(revision)) {
      await this.deleteOutboxWork(namespaceId, taskQueue, Math.max(current.availableAt, current.leaseUntil), current.revision);
    }
    return true;
  }

  async retryTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    this.assertOpen();
    if (!Number.isSafeInteger(availableAt) || availableAt < 0) {
      throw new Error('Task queue user data outbox retry time must be a non-negative safe integer');
    }
    const current = await this.getOutboxRow(namespaceId, taskQueue);
    if (!current || !current.prepared || current.revision !== BigInt(revision) ||
      current.sentRevision >= current.revision || current.leaseUntil !== leaseUntil) return false;
    const nextAttempts = current.attempts + 1;
    await this.writeOutboxWork(namespaceId, taskQueue, availableAt, current.revision);
    const result = await this.connection.execute(`UPDATE ts_matching_task_queue_user_data_outbox
      SET attempts = ?, available_at = ?, lease_until = 0, last_error = ?
      WHERE namespace_id = ? AND task_queue = ?
      IF revision = ? AND sent_revision = ? AND prepared = true AND available_at = ? AND lease_until = ?`,
    [nextAttempts, BigInt(availableAt), error.slice(0, 2_000), namespaceId, taskQueue,
      current.revision, current.sentRevision, BigInt(current.availableAt), BigInt(leaseUntil)],
    this.connection.conditionalOptions());
    if (!result.wasApplied()) return false;
    await this.deleteOutboxWork(namespaceId, taskQueue, Math.max(current.availableAt, current.leaseUntil), current.revision);
    await this.deleteOutboxWork(namespaceId, taskQueue, current.availableAt, current.revision);
    await this.writeOutboxWork(namespaceId, taskQueue, availableAt, current.revision);
    return true;
  }

  async applyWorkerVersioningProjection(
    namespaceId: string,
    taskQueue: string,
    sourceRevision: number,
    expectedUserDataVersion: number,
    dataBase64: string,
    updatedAt: number,
  ): Promise<WorkerVersioningProjectionApplyResult> {
    this.assertOpen();
    if (!Number.isSafeInteger(sourceRevision) || sourceRevision < 1) {
      throw new Error('Worker versioning projection revision must be a positive safe integer');
    }
    validateUserDataUpdate(expectedUserDataVersion, updatedAt);
    if (await this.isNamespaceDeleted(namespaceId)) return 'stale';
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const outbox = await this.getOutboxRow(namespaceId, taskQueue);
      if (outbox && !outbox.prepared && outbox.sentRevision < outbox.revision) {
        if (!await this.settleTaskQueueUserDataOutboxIntent(namespaceId, taskQueue)) return 'conflict';
      }
      const projectionResult = await this.connection.execute(`SELECT source_revision
        FROM ts_matching_worker_versioning_projection WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]);
      const source = projectionResult.rows[0]?.source_revision;
      const currentSourceRevision = source === undefined ? 0n : cassandraInt64(source, 'projection revision');
      if (currentSourceRevision >= BigInt(sourceRevision)) return 'stale';
      const userData = await this.getTaskQueueUserData(namespaceId, taskQueue);
      const nextUserDataVersion = expectedUserDataVersion + 1;
      const userDataAlreadyApplied = userData?.version === nextUserDataVersion &&
        userData.dataBase64 === dataBase64 && userData.updatedAt === updatedAt;
      if (!userDataAlreadyApplied && (userData?.version ?? 0) !== expectedUserDataVersion) return 'conflict';
      if (!userDataAlreadyApplied) {
        const update = userDataCasStatement(namespaceId, taskQueue, userData?.version,
          nextUserDataVersion, dataBase64, updatedAt);
        const applied = await this.connection.execute(update.query, update.parameters, this.connection.conditionalOptions());
        if (!applied.wasApplied()) continue;
      }
      const projection = projectionCasStatement(namespaceId, taskQueue, source, BigInt(sourceRevision));
      const result = await this.connection.execute(projection.query, projection.parameters, this.connection.conditionalOptions());
      if (!result.wasApplied()) continue;
      if (await this.isNamespaceDeleted(namespaceId)) {
        await this.clearNamespaceUserData(namespaceId);
        await this.publishTaskQueueChange(namespaceId, taskQueue);
        return 'stale';
      }
      await this.publishTaskQueueChange(namespaceId, taskQueue);
      return 'applied';
    }
    return 'conflict';
  }

  async listCandidates(
    namespaceId: string,
    taskQueue: string,
    kind: MatchingTaskKind,
    limit = 512,
    partitionId?: number,
    partitionIds?: readonly number[],
  ): Promise<LeasedTask[]> {
    return (await this.listCandidatePage({ namespaceId, taskQueue, kind, limit,
      ...(partitionId === undefined ? {} : { partitionId }),
      ...(partitionIds === undefined ? {} : { partitionIds }),
    })).candidates;
  }

  async listCandidatePage(query: MatchingTaskCandidatePageQuery): Promise<MatchingTaskCandidatePage> {
    this.assertOpen();
    const now = Date.now();
    const requestedLimit = query.limit ?? 512;
    const boundedLimit = Number.isFinite(requestedLimit)
      ? Math.max(1, Math.min(512, Math.floor(requestedLimit)))
      : 512;
    if (query.partitionId !== undefined && query.partitionIds !== undefined) throw new Error('Specify either one Matching partition or a partition set');
    if (query.orderByFifo && query.after?.afterFairnessKey) throw new Error('FIFO cursors cannot skip fairness keys');
    if (query.partitionIds?.length === 0) return { candidates: [] };
    const selected = query.partitionId !== undefined ? [query.partitionId]
      : query.partitionIds === undefined ? Array.from({ length: matchingTaskQueuePartitionCount }, (_, index) => index)
        : [...new Set(query.partitionIds)];
    if (selected.some(partition => !Number.isSafeInteger(partition) || partition < 0 ||
      partition >= matchingTaskQueuePartitionCount)) {
      throw new Error('Matching candidate partition is outside the configured partition range');
    }
    const rawScanBudget = 1_024;
    const maxContinuationPageStates = 8;
    const fetchSize = Math.max(1, Math.min(Math.floor(rawScanBudget / selected.length),
      query.includeCursors ? boundedLimit : rawScanBudget));
    const fifo = query.orderByFifo === true;
    const compareCursors = (left: MatchingTaskCandidateCursor, right: MatchingTaskCandidateCursor) =>
      compareCandidateCursors(left, right, fifo);
    const indexTable = fifo ? 'ts_matching_tasks_by_queue_fifo' : 'ts_matching_tasks_by_queue';
    const clustering = fifo ? 'priority_key, created_at, task_id, revision'
      : 'priority_key, fairness_key, created_at, task_id, revision';
    const after = query.after && !query.after.startFromHead ? query.after : undefined;
    const cursorFilter = after
      ? after.afterFairnessKey ? 'AND (priority_key, fairness_key) > (?, ?)'
        : after.revision === undefined
        ? fifo ? 'AND (priority_key, created_at, task_id) > (?, ?, ?)'
          : 'AND (priority_key, fairness_key, created_at, task_id) > (?, ?, ?, ?)'
        : `AND (${clustering}) > (${fifo ? '?, ?, ?, ?' : '?, ?, ?, ?, ?'})`
      : '';
    const baseParameters: unknown[] = [query.namespaceId, query.taskQueue, matchingTaskQueueType(query.kind)];
    if (after) {
      baseParameters.push(after.priorityKey);
      if (!fifo) baseParameters.push(after.fairnessKey);
      if (!after.afterFairnessKey) {
        baseParameters.push(BigInt(after.createdAt), after.taskId);
        if (after.revision !== undefined) baseParameters.push(cassandraInt64(after.revision, 'candidate index revision'));
      }
    }
    const storedPageStates = query.after?.cassandraPageStates ?? {};
    const resumedPartitions = selected.filter(partition =>
      typeof storedPageStates[String(partition)] === 'string' && storedPageStates[String(partition)]!.length > 0);
    const firstPartitions = resumedPartitions.length > 0 ? resumedPartitions : selected;
    const continuationCursor = (pageStates: Array<readonly [string, string]>): MatchingTaskCandidateCursor => {
      const cursorBase: MatchingTaskCandidateCursor = query.after
        ? {
          priorityKey: query.after.priorityKey,
          fairnessKey: query.after.fairnessKey,
          createdAt: query.after.createdAt,
          taskId: query.after.taskId,
          ...(query.after.revision === undefined ? {} : { revision: query.after.revision }),
          ...(query.after.startFromHead ? { startFromHead: true } : {}),
          ...(query.after.afterFairnessKey ? { afterFairnessKey: true } : {}),
        }
        : { priorityKey: 0, fairnessKey: '', createdAt: 0, taskId: '', revision: '0', startFromHead: true };
      const boundedPageStates = [...pageStates]
        .sort((left, right) => Number(left[0]) - Number(right[0]))
        .slice(0, maxContinuationPageStates);
      return { ...cursorBase, cassandraPageStates: Object.fromEntries(boundedPageStates) };
    };
    const byPartition: Array<{
      partitionId: number;
      indexedRows: Array<{ taskId: string; revision: bigint; cursor: MatchingTaskCandidateCursor }>;
      candidates: Array<{ row: CassandraMatchingTaskRow; cursor: MatchingTaskCandidateCursor }>;
      lastScanned?: MatchingTaskCandidateCursor;
      hasMore: boolean;
      emptyPageState?: string;
    }> = [];

    const readPartition = async (currentPartition: number, pageStateToken?: string): Promise<void> => {
      const page = await this.connection.execute(`SELECT ${clustering}
        FROM ${indexTable}
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? ${cursorFilter}`,
      [...baseParameters.slice(0, 3), currentPartition, ...baseParameters.slice(3)], {
        fetchSize,
        ...(pageStateToken ? { pageState: Buffer.from(pageStateToken, 'base64url') } : {}),
      });
      const indexedRows = page.rows as unknown as Array<Record<string, unknown>>;
      const indexed = indexedRows.map(value => {
        if (typeof value.task_id !== 'string' || (!fifo && typeof value.fairness_key !== 'string')) {
          throw new Error('Cassandra Matching candidate index returned a row with an invalid clustering key');
        }
        const revision = cassandraInt64(value.revision, 'task index revision');
        return {
          cursor: {
            priorityKey: safeNumber(value.priority_key, 'candidate priority'),
            fairnessKey: fifo ? '' : value.fairness_key as string,
            createdAt: safeNumber(value.created_at, 'candidate creation time'),
            taskId: value.task_id,
            revision: revision.toString(),
          } satisfies MatchingTaskCandidateCursor,
          taskId: value.task_id,
          revision,
        };
      });
      const pageStateBuffer = page.pageState?.length
        ? typeof page.pageState === 'string' ? Buffer.from(page.pageState, 'hex') : Buffer.from(page.pageState)
        : undefined;
      const nextPageState = pageStateBuffer?.toString('base64url');
      if (indexed.length === 0) {
        if (nextPageState && pageStateToken === nextPageState) {
          throw new Error('Cassandra Matching candidate index did not advance its empty-page continuation state');
        }
        byPartition.push({
          partitionId: currentPartition,
          indexedRows: [],
          candidates: [],
          hasMore: Boolean(nextPageState),
          ...(nextPageState ? { emptyPageState: nextPageState } : {}),
        });
        return;
      }
      const lastScanned = indexed.map(value => value.cursor).sort(compareCursors).at(-1);
      byPartition.push({
        partitionId: currentPartition,
        indexedRows: indexed,
        candidates: [],
        ...(lastScanned ? { lastScanned } : {}),
        hasMore: Boolean(nextPageState),
      });
    };

    await forEachConcurrent(firstPartitions, 24, async currentPartition =>
      readPartition(currentPartition, storedPageStates[String(currentPartition)]));
    let emptyPageStates = byPartition.filter(partition => partition.emptyPageState)
      .map(partition => [String(partition.partitionId), partition.emptyPageState!] as const);
    if (emptyPageStates.length > 0) {
      return {
        candidates: [],
        nextCursor: continuationCursor(emptyPageStates),
      };
    }

    const remainingPartitions = selected.filter(partition => !firstPartitions.includes(partition));
    await forEachConcurrent(remainingPartitions, 24, readPartition);
    emptyPageStates = byPartition.filter(partition => partition.emptyPageState)
      .map(partition => [String(partition.partitionId), partition.emptyPageState!] as const);
    if (emptyPageStates.length > 0) {
      return {
        candidates: [],
        nextCursor: continuationCursor(emptyPageStates),
      };
    }

    const partitionsById = new Map(byPartition.map(partition => [partition.partitionId, partition]));
    const indexedRows = byPartition.flatMap(partition => partition.indexedRows.map(indexedRow => ({
      partitionId: partition.partitionId,
      ...indexedRow,
    })));
    const unfinishedPartitions = byPartition.filter(partition => partition.hasMore);
    const frontier = unfinishedPartitions.length > 0
      ? unfinishedPartitions.map(partition => partition.lastScanned)
        .filter((cursor): cursor is MatchingTaskCandidateCursor => cursor !== undefined)
        .sort(compareCursors)[0]
      : byPartition.map(partition => partition.lastScanned)
        .filter((cursor): cursor is MatchingTaskCandidateCursor => cursor !== undefined)
        .sort(compareCursors).at(-1);
    const isReadyIndexRow = (row: CassandraMatchingTaskRow | undefined, indexedRow: (typeof indexedRows)[number]) => {
      if (!row || row.deleted || row.poll_namespace_id !== query.namespaceId || row.task_queue !== query.taskQueue ||
        row.task_kind !== query.kind || row.partition_id !== indexedRow.partitionId || row.revision !== indexedRow.revision) return false;
      const isQueued = row.state === 'queued' && row.available_at !== null && row.available_at <= BigInt(now);
      const isExpiredLease = row.state === 'leased' && row.lease_until !== null &&
        row.lease_until <= BigInt(now) && row.available_at !== null && row.available_at <= BigInt(now);
      return isQueued || isExpiredLease;
    };
    if (query.includeCursors) {
      // A small probe needs only its first live rows, even when every partition has a page.
      const ordered = indexedRows.filter(row => frontier === undefined || compareCursors(row.cursor, frontier) <= 0)
        .sort((left, right) => compareCursors(left.cursor, right.cursor));
      const live: Array<{ row: CassandraMatchingTaskRow; cursor: MatchingTaskCandidateCursor }> = [];
      for (let offset = 0; offset < ordered.length && live.length < boundedLimit; offset += boundedLimit) {
        const batch = ordered.slice(offset, offset + boundedLimit);
        const fetched = new Array<CassandraMatchingTaskRow | undefined>(batch.length);
        await forEachConcurrent(batch.map((indexedRow, index) => ({ indexedRow, index })), 32, async ({ indexedRow, index }) => {
          fetched[index] = await this.getTaskById(indexedRow.taskId);
        });
        for (let index = 0; index < batch.length && live.length < boundedLimit; index += 1) {
          const indexedRow = batch[index]!;
          const row = fetched[index];
          if (row && isReadyIndexRow(row, indexedRow)) live.push({ row, cursor: indexedRow.cursor });
        }
      }
      const nextCursor = live.length === boundedLimit ? live.at(-1)?.cursor : frontier;
      return {
        candidates: live.map(({ row }) => toLeasedTask(row, 'eligibility-check', 'matching', Date.now() + 60_000,
          (row.attempt ?? 0) + 1)),
        cursors: live.map(candidate => candidate.cursor),
        ...(unfinishedPartitions.length ? { hasMore: true } : {}),
        ...(nextCursor === undefined ? {} : { nextCursor }),
      };
    }
    await forEachConcurrent(indexedRows, 32, async indexedRow => {
      const row = await this.getTaskById(indexedRow.taskId);
      if (!row || !isReadyIndexRow(row, indexedRow)) return;
      partitionsById.get(indexedRow.partitionId)?.candidates.push({ row, cursor: indexedRow.cursor });
    });

    const rows = byPartition.flatMap(partition => partition.candidates)
      .filter(candidate => frontier === undefined || compareCursors(candidate.cursor, frontier) <= 0)
      .sort((left, right) => compareCandidateRows(left.row, right.row, fifo) || compareCursors(left.cursor, right.cursor))
      .slice(0, boundedLimit);
    const candidates = rows.map(({ row }) => toLeasedTask(row, 'eligibility-check', 'matching', Date.now() + 60_000,
      (row.attempt ?? 0) + 1));
    const nextCursor = rows.length === boundedLimit ? rows.at(-1)?.cursor : frontier;
    return {
      candidates,
      ...(query.includeCursors ? { cursors: rows.map(candidate => candidate.cursor) } : {}),
    ...(unfinishedPartitions.length ? { hasMore: true } : {}),
      ...(nextCursor === undefined ? {} : { nextCursor }),
    };
  }

  async listTaskQueueTasks(query: MatchingTaskQueueQuery): Promise<MatchingTaskQueueRecord[]> {
    this.assertOpen();
    const taskKindsForType = matchingTaskKindsForQueueType(query.taskQueueType);
    if (taskKindsForType.length === 0 || query.limit <= 0) return [];
    const minimumPass = cassandraInt64(query.inclusiveMinPass, 'minimum task pass');
    const statement = `SELECT task_id, temporal_task_id, task_pass FROM ts_matching_tasks_by_subqueue
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ? AND task_pass >= ?`;
    const parameters = [query.namespaceId, query.taskQueue, query.taskQueueType, query.subqueue, minimumPass];
    const afterPass = query.afterTaskPass === undefined ? undefined : cassandraInt64(query.afterTaskPass, 'after task pass');
    const afterId = query.afterTaskId === undefined ? undefined : cassandraInt64(query.afterTaskId, 'after task ID');
    const minId = query.inclusiveMinTaskId === undefined ? undefined : cassandraInt64(query.inclusiveMinTaskId, 'minimum task ID');
    const maxId = query.exclusiveMaxTaskId === undefined ? undefined : cassandraInt64(query.exclusiveMaxTaskId, 'maximum task ID');
    const result: MatchingTaskQueueRecord[] = [];
    const seenTaskIds = new Set<string>();
    const maximumResults = Math.max(1, Math.min(1_001, Math.floor(query.limit)));
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(statement, parameters, {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      const indexedRows = page.rows as unknown as Array<Record<string, unknown>>;
      const resolved = new Array<MatchingTaskQueueRecord | undefined>(indexedRows.length);
      await forEachConcurrent(indexedRows.map((indexed, index) => ({ indexed, index })), 32, async item => {
        const indexed = item.indexed;
        if (typeof indexed.task_id !== 'string' || seenTaskIds.has(indexed.task_id)) return;
        const taskId = cassandraInt64(indexed.temporal_task_id, 'Temporal task ID');
        const taskPass = cassandraInt64(indexed.task_pass, 'task pass');
        if (minId !== undefined && taskId < minId || maxId !== undefined && taskId >= maxId ||
          afterPass !== undefined && afterId !== undefined &&
            (taskPass < afterPass || taskPass === afterPass && taskId <= afterId)) return;
        const row = await this.getTaskById(indexed.task_id);
        if (!row || row.deleted || !['queued', 'leased'].includes(row.state ?? '') ||
          row.poll_namespace_id !== query.namespaceId || row.task_queue !== query.taskQueue ||
          !row.task_kind || !taskKindsForType.includes(row.task_kind) || row.subqueue_index !== query.subqueue ||
          row.temporal_task_id !== taskId || row.task_pass !== taskPass || row.priority_key === null ||
          row.fairness_key === null || row.fairness_weight === null || row.namespace_id === null ||
          row.workflow_id === null || row.run_id === null || row.scheduled_event_id === null || row.created_at === null) return;
        resolved[item.index] = {
          namespaceId: row.namespace_id,
          workflowId: row.workflow_id,
          runId: row.run_id,
          scheduledEventId: safeNumber(row.scheduled_event_id, 'scheduled event ID'),
          createdAt: safeNumber(row.created_at, 'task creation time'),
          priorityKey: row.priority_key,
          fairnessKey: row.fairness_key,
          fairnessWeight: row.fairness_weight,
          taskId: taskId.toString(),
          taskPass: taskPass.toString(),
        };
      });
      for (let index = 0; index < resolved.length; index += 1) {
        const record = resolved[index];
        const taskId = indexedRows[index]?.task_id;
        if (!record || typeof taskId !== 'string' || seenTaskIds.has(taskId)) continue;
        seenTaskIds.add(taskId);
        result.push(record);
        if (result.length >= maximumResults) break;
      }
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState && result.length < maximumResults);
    return result;
  }

  async leaseTask(options: CassandraMatchingTaskLeaseOptions): Promise<LeasedTask | undefined> {
    this.assertOpen();
    if (await this.isNamespaceDeleted(options.namespaceId)) return undefined;
    if (options.partitionId === undefined) return undefined;
    if (options.candidateIds?.length === 0) return undefined;
    if (options.pollerPartitionId !== undefined && !options.pollerId) return undefined;
    if (!await this.ownsTaskPartition(options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId)) return undefined;
    const now = Date.now();
    if (options.pollerPartitionId !== undefined) {
      if (!await this.ownsTaskPartition(options.namespaceId, options.taskQueue, options.taskQueueType, options.pollerPartitionId)) return undefined;
      const poller = await this.connection.execute(`SELECT host_id, host_instance_id, lease_until FROM ts_matching_task_pollers
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? AND poller_id = ?`,
      [options.namespaceId, options.taskQueue, options.taskQueueType, options.pollerPartitionId, options.pollerId]);
      if (poller.rows[0]?.host_id !== this.hostId || poller.rows[0]?.host_instance_id !== this.hostInstanceId ||
        timestampMs(poller.rows[0]?.lease_until, 'poller lease') <= now) return undefined;
      const activePartitions = new Set(await this.getTaskQueuePollerPartitions(options.namespaceId, options.taskQueue, options.taskQueueType));
      if (matchingTaskQueueNearestActiveAncestor(options.partitionId, activePartitions) !== options.pollerPartitionId) return undefined;
    }

    const concurrencyLimit = Number(options.queueConfig.queueConcurrencyLimit?.concurrencyLimit?.concurrentTasks);
    const queueRateLimit = options.queueConfig.queueRateLimit?.rateLimit?.requestsPerSecond;
    const fairnessRateLimit = options.queueConfig.fairnessEnabled === true
      ? options.queueConfig.fairnessKeysRateLimitDefault?.rateLimit?.requestsPerSecond : undefined;
    const lockPartition = Number.isFinite(concurrencyLimit) || Number.isFinite(queueRateLimit) ||
      Number.isFinite(fairnessRateLimit) ? -1 : options.partitionId;
    const lockToken = randomUUID();
    if (!await this.acquireQueueLock(options.namespaceId, options.taskQueue, options.taskQueueType, lockPartition, lockToken)) return undefined;
    let taskLeaseOutcomeUnknown = false;
    try {
      if (!await this.ownsTaskPartition(options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId)) {
        return undefined;
      }
      if (Number.isFinite(concurrencyLimit)) {
        const activeTaskLimit = Math.max(0, concurrencyLimit);
        const activeCount = await this.countActiveQueueTaskRows(
          options.namespaceId, options.taskQueue, options.taskQueueType, activeTaskLimit, now,
        );
        if (activeCount >= activeTaskLimit) return undefined;
      }
      if (typeof queueRateLimit === 'number' && Number.isFinite(queueRateLimit)) {
        const available = await this.consumeRateBucket(options.namespaceId, options.taskQueue, options.taskQueueType,
          0, '', Math.max(0, queueRateLimit), Date.now(), false);
        if (!available) {
          options.onRateLimited?.();
          return undefined;
        }
      }

      let candidateIds = options.candidateIds === undefined ? undefined : [...new Set(options.candidateIds)];
      if (!candidateIds) {
        const fairnessEnabled = options.queueConfig.fairnessEnabled === true;
        const query: MatchingTaskCandidatePageQuery = { namespaceId: options.namespaceId, taskQueue: options.taskQueue,
          kind: options.kind, limit: fairnessEnabled ? matchingFairnessCandidatePageSize : 512,
          partitionId: options.partitionId, orderByFifo: !fairnessEnabled };
        const first = await this.listCandidatePage(query);
        const collected = fairnessEnabled
          ? await matchingFairCandidates(query, first, probe => this.listCandidatePage(probe), this.fairnessProbes.get(query))
          : undefined;
        if (collected) this.fairnessProbes.set(query, collected.probes);
        const page = collected?.page ?? first;
        candidateIds = page.candidates.map(candidate => candidate.id);
      }
      const candidateRows = new Array<CassandraMatchingTaskRow | undefined>(candidateIds.length);
      await forEachConcurrent(candidateIds.map((candidateId, index) => ({ candidateId, index })), 32, async ({ candidateId, index }) => {
        candidateRows[index] = await this.getTaskById(candidateId);
      });
      const fairnessEnabled = options.queueConfig.fairnessEnabled === true;
      const weightOverrides = (options.queueConfig.fairnessWeightOverrides ?? {}) as Record<string, number>;
      const fairnessStateKeys = new Map<string, { priorityKey: number | null; fairnessKey: string }>();
      const eligibleRows: Array<{
        row: CassandraMatchingTaskRow;
        fairnessKey: string;
        leaseMs: number;
        weight: number;
      }> = [];
      for (const row of candidateRows) {
        if (!row || row.deleted || row.poll_namespace_id !== options.namespaceId ||
          row.task_queue !== options.taskQueue || row.task_kind !== options.kind || row.partition_id !== options.partitionId ||
          row.available_at === null || row.available_at > BigInt(now)) continue;
        const isExpiredLease = row.state === 'leased' && row.lease_until !== null && row.lease_until <= BigInt(now);
        if (row.state !== 'queued' && !isExpiredLease) continue;
        const provisional = toLeasedTask(row, 'eligibility-check', options.owner, now + 60_000, (row.attempt ?? 0) + 1);
        const decision = options.eligibleTasks?.get(row.task_id) ?? options.eligible?.(provisional) ??
          (options.eligibleAsync ? await options.eligibleAsync(provisional) : undefined);
        if (!decision?.eligible) continue;
        const fairnessKey = fairnessEnabled ? row.fairness_key ?? '' : '';
        const weight = fairnessEnabled
          ? matchingTaskFairnessWeight(Number(weightOverrides[fairnessKey] ?? row.fairness_weight ?? 1)) : 1;
        const priorityKey = row.priority_key;
        for (const stateKey of [fairnessKey, ...(fairnessEnabled ? [matchingTaskFairnessVirtualTimeKey] : [])]) {
          fairnessStateKeys.set(JSON.stringify([priorityKey, stateKey]), { priorityKey, fairnessKey: stateKey });
        }
        eligibleRows.push({ row, fairnessKey, leaseMs: Math.max(1_000, decision.leaseMs ?? options.leaseMs), weight });
      }
      const fairnessStates = new Map<string, { virtualFinish: number; updatedAt: number }>();
      await forEachConcurrent([...fairnessStateKeys.entries()], 32, async ([key, { priorityKey, fairnessKey }]) => {
        const stateResult = await this.connection.execute(`SELECT virtual_finish, updated_at
          FROM ts_matching_task_fairness_state_v2 WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
            AND partition_id = ? AND priority_key = ? AND fairness_key = ?`,
        [options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId, priorityKey, fairnessKey]);
        const state = stateResult.rows[0];
        if (state) fairnessStates.set(key, {
          virtualFinish: Number(state.virtual_finish),
          updatedAt: safeNumber(state.updated_at, 'fairness state update time'),
        });
      });
      const fairnessStateNow = Date.now();
      const eligible: Array<{
        row: CassandraMatchingTaskRow;
        fairnessKey: string;
        leaseMs: number;
        weight: number;
        virtualFinish: number;
        hasFairnessState: boolean;
        initialVirtualFinishOffset: number;
        finish: number;
      }> = [];
      for (const candidate of eligibleRows) {
        const stateKey = JSON.stringify([candidate.row.priority_key, candidate.fairnessKey]);
        const state = fairnessStates.get(stateKey);
        const hasFairnessState = state !== undefined && state.updatedAt >= fairnessStateNow - 60_000;
        const virtualFinish = hasFairnessState ? state.virtualFinish : 0;
        const initialVirtualFinishOffset = fairnessEnabled && options.queueConfig.fairnessPassDither === true && !hasFairnessState
          ? matchingTaskFairnessPassDitherOffset(candidate.fairnessKey, candidate.weight) : 0;
        eligible.push({ row: candidate.row, fairnessKey: candidate.fairnessKey, leaseMs: candidate.leaseMs, weight: candidate.weight,
          virtualFinish, hasFairnessState, initialVirtualFinishOffset, finish: 0 });
      }
      const byPriority = new Map<number, typeof eligible>();
      for (const candidate of eligible) {
        const priority = candidate.row.priority_key ?? 0;
        const group = byPriority.get(priority) ?? [];
        group.push(candidate);
        byPriority.set(priority, group);
      }
      for (const group of byPriority.values()) {
        const stored = fairnessStates.get(JSON.stringify([group[0]!.row.priority_key, matchingTaskFairnessVirtualTimeKey]));
        const activeVirtualTime = matchingTaskFairnessVirtualTime(group,
          stored && stored.updatedAt >= fairnessStateNow - 60_000 ? stored.virtualFinish : undefined);
        for (const candidate of group) {
          candidate.finish = matchingTaskFairnessFinish(activeVirtualTime, candidate);
        }
      }
      // Ties break on the effective fairness key: with fairness disabled every task shares the key '', so equal
      // priorities lease oldest first whatever fairness key the task carries.
      eligible.sort((left, right) => {
        const createdAtOrder = (left.row.created_at ?? 0n) - (right.row.created_at ?? 0n);
        return (left.row.priority_key ?? 0) - (right.row.priority_key ?? 0) || left.finish - right.finish ||
          compareStringsOrdinal(left.fairnessKey, right.fairnessKey) ||
          (createdAtOrder < 0n ? -1 : createdAtOrder > 0n ? 1 : 0) ||
          compareStringsOrdinal(left.row.task_id, right.row.task_id);
      });

      const fairnessRate = options.queueConfig.fairnessEnabled === true
        ? options.queueConfig.fairnessKeysRateLimitDefault?.rateLimit?.requestsPerSecond : undefined;
      for (const selected of eligible) {
        if (typeof fairnessRate === 'number' && Number.isFinite(fairnessRate)) {
          const allowed = await this.consumeRateBucket(options.namespaceId, options.taskQueue, options.taskQueueType,
            1, selected.row.fairness_key ?? '', Math.max(0, fairnessRate) * selected.weight, Date.now(), false);
          if (!allowed) {
            options.onRateLimited?.();
            continue;
          }
        }
        const reservedRateBuckets: Array<{ scope: number; fairnessKey: string; requestsPerSecond: number }> = [];
        const reserveRateBucket = async (scope: number, fairnessKey: string, requestsPerSecond: number): Promise<boolean> => {
          const reserved = await this.consumeRateBucket(options.namespaceId, options.taskQueue, options.taskQueueType,
            scope, fairnessKey, requestsPerSecond, Date.now(), true);
          if (reserved) reservedRateBuckets.push({ scope, fairnessKey, requestsPerSecond });
          return reserved;
        };
        const refundRateBuckets = async (): Promise<void> => {
          for (const bucket of reservedRateBuckets) {
            await this.refundRateBucket(options.namespaceId, options.taskQueue, options.taskQueueType,
              bucket.scope, bucket.fairnessKey, bucket.requestsPerSecond, Date.now());
          }
          reservedRateBuckets.length = 0;
        };
        if (!await this.renewQueueLock(options.namespaceId, options.taskQueue, options.taskQueueType,
          lockPartition, lockToken)) return undefined;
        if (typeof queueRateLimit === 'number' && Number.isFinite(queueRateLimit)) {
          const available = await reserveRateBucket(0, '', Math.max(0, queueRateLimit));
          if (!available) {
            options.onRateLimited?.();
            return undefined;
          }
        }
        if (typeof fairnessRate === 'number' && Number.isFinite(fairnessRate)) {
          const available = await reserveRateBucket(1, selected.row.fairness_key ?? '',
            Math.max(0, fairnessRate) * selected.weight);
          if (!available) {
            await refundRateBuckets();
            options.onRateLimited?.();
            continue;
          }
        }
        if (!await this.renewQueueLock(options.namespaceId, options.taskQueue, options.taskQueueType,
          lockPartition, lockToken)) {
          await refundRateBuckets();
          return undefined;
        }
        const leaseNow = Date.now();
        const token = parseChasmActivityTaskId(selected.row.task_id)
          ? chasmActivityTaskToken(selected.row.task_id)
          : randomBytes(32).toString('base64url');
        const leaseUntil = leaseNow + selected.leaseMs;
        const attempt = (selected.row.attempt ?? 0) + 1;
        const reclaimingExpiredLease = selected.row.state === 'leased';
        if (selected.row.priority_key !== null) {
          await this.writeTaskQueueMetadataKey(options.namespaceId, options.taskQueue, options.taskQueueType,
            'fairness-v2', options.partitionId, selected.row.priority_key);
        }
        if (await this.isNamespaceDeleted(options.namespaceId)) {
          await this.deleteNamespaceTaskQueueMetadata(options.namespaceId, options.taskQueue);
          return undefined;
        }
        taskLeaseOutcomeUnknown = true;
        const changed = await this.connection.execute(`UPDATE ts_matching_tasks_by_id
          SET state = 'leased', task_token = ?, lease_owner = ?, lease_until = ?, attempt = ?, started_event_id = null
          WHERE task_id = ? IF revision = ? AND state = ? AND deleted = false${reclaimingExpiredLease ? ' AND lease_until = ?' : ''}`,
        [token, options.owner, BigInt(leaseUntil), attempt, selected.row.task_id, selected.row.revision,
          selected.row.state, ...(reclaimingExpiredLease ? [selected.row.lease_until!] : [])],
        this.connection.conditionalOptions());
        taskLeaseOutcomeUnknown = false;
        if (!changed.wasApplied()) {
          await refundRateBuckets();
          continue;
        }
        await this.recordTaskQueueMetricEvent({
          namespaceId: options.namespaceId,
          taskQueue: options.taskQueue,
          taskQueueType: options.taskQueueType,
          priorityKey: selected.row.priority_key ?? 0,
          eventType: 'dispatch',
          eventTime: leaseNow,
          eventId: `${selected.row.task_id}:${attempt}`,
          taskId: selected.row.task_id,
        });
        await this.deleteTaskStateIndexes(selected.row);
        for (const stateKey of [selected.fairnessKey, ...(fairnessEnabled ? [matchingTaskFairnessVirtualTimeKey] : [])]) {
          await this.connection.execute(`INSERT INTO ts_matching_task_fairness_state_v2(
              namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key, virtual_finish, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [
            options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId,
            selected.row.priority_key, stateKey, selected.finish, BigInt(leaseNow),
          ]);
        }
        await this.writeTaskIndexes({ ...selected.row, state: 'leased', task_token: token,
          lease_owner: options.owner, lease_until: BigInt(leaseUntil), attempt });
        if (await this.isNamespaceDeleted(options.namespaceId)) {
          await this.tombstoneTaskForDeletedNamespace(selected.row.task_id, [options.namespaceId]);
          return undefined;
        }
        return toLeasedTask({ ...selected.row, state: 'leased', task_token: token,
          lease_owner: options.owner, lease_until: BigInt(leaseUntil), attempt }, token, options.owner, leaseUntil, attempt);
      }
      return undefined;
    } finally {
      if (!taskLeaseOutcomeUnknown) {
        await this.releaseQueueLock(options.namespaceId, options.taskQueue, options.taskQueueType, lockPartition, lockToken);
      }
    }
  }

  async completeTask(taskId: string, taskToken?: string): Promise<void> {
    this.assertOpen();
    let row = await this.getTaskById(taskId);
    if (!row) return;
    if (!row.deleted) {
      if (taskToken !== undefined && row.task_token !== taskToken) return;
      const result = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET deleted = true
        WHERE task_id = ? IF revision = ?${taskToken === undefined ? '' : ' AND task_token = ?'}`,
      [taskId, row.revision, ...(taskToken === undefined ? [] : [taskToken])], this.connection.conditionalOptions());
      if (!result.wasApplied()) {
        row = await this.getTaskById(taskId);
        if (!row?.deleted) return;
      }
    }
    await this.finishTaskDeletion(row, taskId);
  }

  async completeTaskByToken(taskToken: string): Promise<boolean> {
    this.assertOpen();
    if (!taskToken) return false;
    const indexed = await this.connection.execute(
      'SELECT task_id FROM ts_matching_tasks_by_token WHERE task_token = ?', [taskToken],
    );
    const taskId = indexed.rows[0]?.task_id;
    if (typeof taskId !== 'string' || !taskId) return false;
    const row = await this.getTaskById(taskId);
    if (!row) {
      await this.deleteTaskTokenIndex(taskToken, taskId);
      return false;
    }
    if (row.deleted) {
      await this.finishTaskDeletion(row, taskId);
      await this.deleteTaskTokenIndex(taskToken, taskId);
      return false;
    }
    const startedWorkerTask = row.state === 'started' &&
      (row.task_kind === 'workflow' || row.task_kind === 'activity');
    if (row.task_token !== taskToken || (row.state !== 'leased' && row.state !== 'started') ||
      row.lease_until === null || (row.lease_until <= BigInt(Date.now()) && !startedWorkerTask)) {
      await this.deleteTaskTokenIndex(taskToken, taskId);
      return false;
    }
    const completed = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET deleted = true
      WHERE task_id = ? IF revision = ? AND task_token = ? AND state = ? AND deleted = false`,
    [taskId, row.revision, taskToken, row.state], this.connection.conditionalOptions());
    if (!completed.wasApplied()) {
      const latest = await this.getTaskById(taskId);
      if (latest?.deleted) await this.finishTaskDeletion(latest, taskId);
      return false;
    }
    await this.finishTaskDeletion(row, taskId);
    return true;
  }

  async getTaskStartInfo(taskId: string): Promise<TaskStartInfo | undefined> {
    this.assertOpen();
    if (!taskId) return undefined;
    const row = await this.getTaskById(taskId);
    if (row) {
      const deletedNamespaces = await this.deletedTaskNamespaces(row);
      if (deletedNamespaces.length > 0) {
        await this.tombstoneTaskForDeletedNamespace(taskId, deletedNamespaces);
        return undefined;
      }
    }
    return row ? taskStartInfoFromRow(row) : undefined;
  }

  async getLeasedTaskForStart(
    taskId: string,
    taskToken: string,
    expectedHistoryRevision: number,
    now = Date.now(),
  ): Promise<LeasedTask | undefined> {
    return (await this.getLeasedTaskSnapshotForStart(taskId, taskToken, expectedHistoryRevision, now))?.task;
  }

  async getLeasedTaskSnapshotForStartByToken(
    taskToken: string,
    now = Date.now(),
    allowExpiredWorkflowQuery = false,
    allowExpiredActivity = false,
  ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined> {
    this.assertOpen();
    if (!taskToken || !Number.isSafeInteger(now) || now < 0) return undefined;
    const indexed = await this.connection.execute(
      'SELECT task_id FROM ts_matching_tasks_by_token WHERE task_token = ?', [taskToken],
    );
    const taskId = indexed.rows[0]?.task_id;
    if (typeof taskId !== 'string' || !taskId) return undefined;
    const row = await this.getTaskById(taskId);
    if (!row || row.deleted || row.task_token !== taskToken) {
      await this.deleteTaskTokenIndex(taskToken, taskId);
      return undefined;
    }
    const revision = safeNumber(row.history_revision ?? row.revision, 'History task revision');
    return this.getLeasedTaskSnapshotForStart(
      taskId, taskToken, revision, now, allowExpiredWorkflowQuery, allowExpiredActivity,
    );
  }

  async listWorkflowTaskSnapshots(key: WorkflowKey): Promise<MatchingTaskSnapshot[]> {
    this.assertOpen();
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.historyShardCount);
    const indexed = await this.readAllPages(`SELECT task_id, revision FROM ts_matching_tasks_by_workflow
      WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`,
    [shardId, key.namespaceId, key.workflowId, key.runId], 500);
    const snapshots = new Map<string, MatchingTaskSnapshot>();
    await forEachConcurrent(indexed, 32, async entry => {
      if (typeof entry.task_id !== 'string') return;
      const indexedRevision = cassandraInt64(entry.revision, 'workflow task index revision');
      const row = await this.getTaskById(entry.task_id);
      if (!row || row.deleted || row.revision !== indexedRevision || row.history_shard_id !== shardId ||
        row.namespace_id !== key.namespaceId || row.workflow_id !== key.workflowId || row.run_id !== key.runId ||
        !['queued', 'leased', 'started'].includes(row.state ?? '')) return;
      snapshots.set(row.task_id, matchingTaskSnapshotFromRow(row));
    });
    return [...snapshots.values()].sort((left, right) =>
      left.scheduledEventId - right.scheduledEventId || compareStringsOrdinal(left.kind, right.kind) ||
      (left.attempt ?? 0) - (right.attempt ?? 0) || compareStringsOrdinal(left.id, right.id));
  }

  async getLeasedTaskSnapshotForStart(
    taskId: string,
    taskToken: string,
    expectedHistoryRevision: number,
    now = Date.now(),
    allowExpiredWorkflowQuery = false,
    allowExpiredActivity = false,
  ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined> {
    this.assertOpen();
    if (!taskId || !taskToken || !Number.isSafeInteger(expectedHistoryRevision) || expectedHistoryRevision < 1 ||
      !Number.isSafeInteger(now) || now < 0) return undefined;
    const row = await this.getTaskById(taskId);
    if (row) {
      const deletedNamespaces = await this.deletedTaskNamespaces(row);
      if (deletedNamespaces.length > 0) {
        await this.tombstoneTaskForDeletedNamespace(taskId, deletedNamespaces);
        return undefined;
      }
    }
    const leaseCheckNow = Math.max(now, Date.now());
    const startedWorkerTask = row?.state === 'started' &&
      (row.task_kind === 'workflow' || row.task_kind === 'activity');
    const validExpiredWorkflowQuery = allowExpiredWorkflowQuery && row?.state === 'leased' &&
      row.task_kind === 'workflow-query';
    const validExpiredActivity = allowExpiredActivity && row?.state === 'leased' && row.task_kind === 'activity';
    if (!row || row.deleted || (row.state !== 'leased' && row.state !== 'started') || row.task_token !== taskToken ||
      !row.lease_owner || row.lease_until === null ||
      (row.lease_until <= BigInt(leaseCheckNow) && !startedWorkerTask &&
        !validExpiredWorkflowQuery && !validExpiredActivity) ||
      row.history_revision !== BigInt(expectedHistoryRevision) || row.revision !== BigInt(expectedHistoryRevision)) {
      return undefined;
    }
    return {
      task: toLeasedTask(row, taskToken, row.lease_owner, safeNumber(row.lease_until, 'task lease expiration'),
        row.attempt ?? 0),
      snapshot: matchingTaskSnapshotFromRow(row),
    };
  }

  async reserveTaskStart(
    taskId: string,
    taskToken: string,
    expectedHistoryRevision: number,
    now = Date.now(),
  ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined> {
    this.assertOpen();
    if (!taskId || !taskToken || !Number.isSafeInteger(expectedHistoryRevision) || expectedHistoryRevision < 1 ||
      !Number.isSafeInteger(now) || now < 0) return undefined;
    const row = await this.getTaskById(taskId);
    if (row) {
      const deletedNamespaces = await this.deletedTaskNamespaces(row);
      if (deletedNamespaces.length > 0) {
        await this.tombstoneTaskForDeletedNamespace(taskId, deletedNamespaces);
        return undefined;
      }
    }
    if (!row || row.deleted || row.state !== 'leased' || row.task_token !== taskToken || !row.lease_owner ||
      row.lease_until === null || row.history_revision !== BigInt(expectedHistoryRevision) ||
      row.revision !== BigInt(expectedHistoryRevision)) return undefined;
    const reservationNow = Math.max(now, Date.now());
    const currentLeaseUntil = cassandraInt64(row.lease_until, 'task lease expiration');
    if (currentLeaseUntil <= BigInt(reservationNow)) return undefined;
    if (!Number.isSafeInteger(reservationNow + matchingTaskStartReservationMs)) {
      throw new RangeError('Cassandra Matching task start reservation is outside the safe integer range');
    }
    const nextLeaseUntil = BigInt(Math.max(
      safeNumber(currentLeaseUntil, 'task lease expiration'), reservationNow + matchingTaskStartReservationMs,
    ));
    if (nextLeaseUntil > currentLeaseUntil) {
      const changed = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET lease_until = ?
        WHERE task_id = ? IF revision = ? AND history_revision = ? AND task_token = ?
          AND state = 'leased' AND lease_until = ? AND deleted = false`,
      [nextLeaseUntil, taskId, row.revision, row.history_revision, taskToken, currentLeaseUntil],
      this.connection.conditionalOptions());
      if (!changed.wasApplied()) return undefined;
    }
    const reservedRow = { ...row, lease_until: nextLeaseUntil };
    await this.writeTaskExpiryIndexes(reservedRow);
    if (nextLeaseUntil > currentLeaseUntil) await this.deleteTaskExpiryIndexes(row);
    return {
      task: toLeasedTask(reservedRow, taskToken, row.lease_owner, safeNumber(nextLeaseUntil, 'task lease expiration'),
        row.attempt ?? 0),
      snapshot: matchingTaskSnapshotFromRow(reservedRow),
    };
  }

  async renewActivityTaskLease(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    leaseMs: number,
    now = Date.now(),
    allowExpiredLeasedActivity = false,
  ): Promise<boolean> {
    this.assertOpen();
    if (!taskToken || !Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1 ||
      !Number.isSafeInteger(leaseMs) || leaseMs < 0 || !Number.isSafeInteger(now) || now < 0) {
      throw new TypeError('Cassandra Matching activity heartbeat lease request is invalid');
    }
    const indexed = await this.connection.execute(
      'SELECT task_id FROM ts_matching_tasks_by_token WHERE task_token = ?', [taskToken],
    );
    const taskId = indexed.rows[0]?.task_id;
    if (typeof taskId !== 'string' || !taskId) return false;
    // A start projection can advance revision/state without replacing the token, so retry on the current row.
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const row = await this.getTaskById(taskId);
      if (row) {
        const deletedNamespaces = await this.deletedTaskNamespaces(row);
        if (deletedNamespaces.length > 0) {
          await this.tombstoneTaskForDeletedNamespace(taskId, deletedNamespaces);
          return false;
        }
      }
      if (!row || row.deleted || (row.state !== 'leased' && row.state !== 'started') || row.task_kind !== 'activity' ||
        row.task_token !== taskToken || row.namespace_id !== key.namespaceId || row.workflow_id !== key.workflowId ||
        row.run_id !== key.runId || row.scheduled_event_id !== BigInt(scheduledEventId) || row.lease_until === null) {
        return false;
      }
      const currentLeaseUntil = cassandraInt64(row.lease_until, 'task lease expiration');
      const renewalNow = Math.max(now, Date.now());
      const startedActivityAttempt = row.state === 'started' && row.task_kind === 'activity';
      // History uses this override only after validating the active Activity attempt under its workflow lock.
      const validatedExpiredActivity = allowExpiredLeasedActivity && row.state === 'leased' &&
        row.task_kind === 'activity';
      if (currentLeaseUntil <= BigInt(renewalNow) && !startedActivityAttempt && !validatedExpiredActivity) return false;
      if (leaseMs > 0 && !Number.isSafeInteger(renewalNow + leaseMs)) {
        throw new RangeError('Cassandra Matching activity task lease expiration is outside the safe integer range');
      }
      const nextLeaseUntil = leaseMs === 0 ? currentLeaseUntil : BigInt(renewalNow + leaseMs);
      if (nextLeaseUntil <= currentLeaseUntil) return true;
      const changed = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET lease_until = ?
        WHERE task_id = ? IF revision = ? AND task_token = ? AND state = ? AND lease_until = ? AND deleted = false`,
      [nextLeaseUntil, row.task_id, row.revision, taskToken, row.state, currentLeaseUntil],
      this.connection.conditionalOptions());
      if (!changed.wasApplied()) continue;
      const renewedRow = { ...row, lease_until: nextLeaseUntil };
      await this.writeTaskExpiryIndexes(renewedRow);
      await this.deleteTaskExpiryIndexes(row);
      return true;
    }
    return false;
  }

  async setWorkflowQueryTaskLeaseUntil(
    taskToken: string,
    queryId: string,
    leaseUntil: number,
    now = Date.now(),
  ): Promise<boolean> {
    this.assertOpen();
    if (!taskToken || !queryId || !Number.isSafeInteger(leaseUntil) || !Number.isSafeInteger(now) || now < 0) {
      throw new TypeError('Cassandra Matching Workflow Query lease request is invalid');
    }
    const indexed = await this.connection.execute(
      'SELECT task_id FROM ts_matching_tasks_by_token WHERE task_token = ?', [taskToken],
    );
    const taskId = indexed.rows[0]?.task_id;
    if (typeof taskId !== 'string' || !taskId) return false;
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const row = await this.getTaskById(taskId);
      if (row) {
        const deletedNamespaces = await this.deletedTaskNamespaces(row);
        if (deletedNamespaces.length > 0) {
          await this.tombstoneTaskForDeletedNamespace(taskId, deletedNamespaces);
          return false;
        }
      }
      if (!row || row.deleted || row.state !== 'leased' || row.task_kind !== 'workflow-query' ||
        row.query_id !== queryId || row.task_token !== taskToken || row.lease_until === null) return false;
      const currentLeaseUntil = cassandraInt64(row.lease_until, 'task lease expiration');
      const renewalNow = Math.max(now, Date.now());
      if (currentLeaseUntil <= BigInt(renewalNow) || leaseUntil <= renewalNow) return false;
      const nextLeaseUntil = BigInt(leaseUntil);
      if (nextLeaseUntil === currentLeaseUntil) return true;
      const changed = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET lease_until = ?
        WHERE task_id = ? IF revision = ? AND task_token = ? AND state = 'leased' AND lease_until = ? AND deleted = false`,
      [nextLeaseUntil, row.task_id, row.revision, taskToken, currentLeaseUntil], this.connection.conditionalOptions());
      if (!changed.wasApplied()) continue;
      const renewedRow = { ...row, lease_until: nextLeaseUntil };
      await this.writeTaskExpiryIndexes(renewedRow);
      await this.deleteTaskExpiryIndexes(row);
      return true;
    }
    return false;
  }

  async releaseTask(taskId: string, taskToken: string): Promise<void> {
    this.assertOpen();
    const row = await this.getTaskById(taskId);
    if (row) {
      const deletedNamespaces = await this.deletedTaskNamespaces(row);
      if (deletedNamespaces.length > 0) {
        await this.tombstoneTaskForDeletedNamespace(taskId, deletedNamespaces);
        return;
      }
    }
    if (!row || row.deleted || row.state !== 'leased' || row.task_token !== taskToken) return;
    const result = await this.connection.execute(`UPDATE ts_matching_tasks_by_id
      SET state = 'queued', task_token = null, lease_owner = null, lease_until = null
      WHERE task_id = ? IF revision = ? AND task_token = ? AND state = 'leased' AND deleted = false`,
    [taskId, row.revision, taskToken], this.connection.conditionalOptions());
    if (!result.wasApplied()) return;
    await this.deleteTaskStateIndexes(row);
    const released = { ...row, state: 'queued' as const, task_token: null, lease_owner: null, lease_until: null };
    await this.writeTaskIndexes(released);
    if (row.poll_namespace_id && row.task_queue) await this.publishTaskQueueChange(row.poll_namespace_id, row.task_queue);
  }

  private async readAllPages(
    query: string,
    parameters: readonly unknown[],
    fetchSize: number,
  ): Promise<Array<Record<string, unknown>>> {
    const rows: Array<Record<string, unknown>> = [];
    let pageState: Buffer | undefined;
    do {
      const result = await this.connection.execute(query, parameters, {
        fetchSize: Math.max(1, fetchSize),
        ...(pageState ? { pageState } : {}),
      });
      rows.push(...result.rows as unknown as Array<Record<string, unknown>>);
      pageState = result.pageState ? Buffer.from(result.pageState, 'hex') : undefined;
    } while (pageState);
    return rows;
  }

  private async getTaskById(taskId: string): Promise<CassandraMatchingTaskRow | undefined> {
    const result = await this.connection.execute('SELECT * FROM ts_matching_tasks_by_id WHERE task_id = ?', [taskId]);
    const row = result.rows[0];
    return row ? matchingTaskRow(row as unknown as Record<string, unknown>) : undefined;
  }

  private snapshotRow(snapshot: MatchingTaskSnapshot, input: {
    historyShardId: number;
    partitionId: number;
    subqueueIndex: number;
    taskPass: bigint;
    taskQueueType: number;
  }): CassandraMatchingTaskRow {
    const isStarted = snapshot.state === 'leased' && snapshot.startedEventId !== undefined && snapshot.startedEventId !== null;
    return {
      task_id: snapshot.id,
      revision: BigInt(snapshot.revision),
      deleted: false,
      temporal_task_id: cassandraInt64(snapshot.temporalTaskId, 'Temporal task ID'),
      namespace_id: snapshot.namespaceId,
      poll_namespace_id: snapshot.pollNamespaceId,
      workflow_id: snapshot.workflowId,
      run_id: snapshot.runId,
      history_shard_id: input.historyShardId,
      task_kind: snapshot.kind,
      task_queue: snapshot.taskQueue,
      scheduled_event_id: BigInt(snapshot.scheduledEventId),
      available_at: BigInt(snapshot.availableAt!),
      created_at: BigInt(snapshot.createdAt),
      attempt: snapshot.attempt ?? 0,
      priority_key: snapshot.priorityKey,
      partition_id: input.partitionId,
      subqueue_index: input.subqueueIndex,
      task_pass: input.taskPass,
      fairness_key: snapshot.fairnessKey,
      fairness_weight: snapshot.fairnessWeight,
      state: isStarted ? 'started' : snapshot.state === 'leased' ? 'leased' : 'queued',
      task_token: snapshot.taskToken ?? null,
      lease_owner: snapshot.leaseOwner ?? null,
      lease_until: snapshot.leaseUntil === undefined ? null : BigInt(snapshot.leaseUntil),
      started_event_id: snapshot.startedEventId === undefined || snapshot.startedEventId === null
        ? null : BigInt(snapshot.startedEventId),
      history_revision: BigInt(snapshot.revision),
      timeout_type: snapshot.timeoutType ?? null,
      trigger_event_id: snapshot.triggerEventId === undefined ? null : BigInt(snapshot.triggerEventId),
      query_id: snapshot.queryId ?? null,
      callback_delivery_id: snapshot.callbackDeliveryId ?? null,
      callback_delivery_attempt: snapshot.callbackDeliveryAttempt ?? null,
      reset_attempt: Boolean(snapshot.resetAttempt),
      versioning_revision_number: BigInt(snapshot.versioningRevisionNumber ?? 0),
    };
  }

  private async recordTaskQueueAddMetric(row: CassandraMatchingTaskRow): Promise<void> {
    if (row.deleted || !row.poll_namespace_id || !row.task_queue || !row.task_kind || row.priority_key === null ||
      row.created_at === null) return;
    await this.recordTaskQueueMetricEvent({
      namespaceId: row.poll_namespace_id,
      taskQueue: row.task_queue,
      taskQueueType: matchingTaskQueueType(row.task_kind),
      priorityKey: row.priority_key,
      eventType: 'add',
      eventTime: safeNumber(row.created_at, 'task creation time'),
      eventId: row.task_id,
      taskId: row.task_id,
    });
  }

  private async recordTaskQueueMetricEvent(input: {
    namespaceId: string;
    taskQueue: string;
    taskQueueType: number;
    priorityKey: number;
    eventType: 'add' | 'dispatch';
    eventTime: number;
    eventId: string;
    taskId: string;
  }): Promise<void> {
    const { namespaceId, taskQueue, taskQueueType, priorityKey, eventType, eventTime, eventId, taskId } = input;
    if (!namespaceId || !taskQueue || !eventId || !taskId || !Number.isSafeInteger(eventTime) || eventTime < 0 ||
      !Number.isSafeInteger(priorityKey) || !Number.isSafeInteger(taskQueueType)) return;
    const ageMs = Math.max(0, Date.now() - eventTime);
    const ttlSeconds = Math.ceil((taskQueueMetricRetentionMs - ageMs) / 1_000);
    if (ttlSeconds < 1) return;
    const bucketStart = Math.floor(eventTime / taskQueueMetricBucketMs) * taskQueueMetricBucketMs;
    const expiresAt = eventTime + taskQueueMetricRetentionMs;
    if (!Number.isSafeInteger(expiresAt)) return;
    await this.writeTaskQueueMetadataKey(namespaceId, taskQueue, taskQueueType,
      'metric-event', BigInt(bucketStart), priorityKey,
      Math.min(taskQueueMetricRetentionSeconds, ttlSeconds) + Math.ceil(taskQueueMetricBucketMs / 1_000));
    await Promise.all([
      this.connection.execute(`INSERT INTO ts_matching_task_queue_metric_events(
          namespace_id, task_queue, task_queue_type, bucket_start, priority_key, event_type, event_time,
          event_id, task_id, event_marker
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1) USING TTL ?`, [
        namespaceId, taskQueue, taskQueueType, BigInt(bucketStart), priorityKey, eventType, BigInt(eventTime),
        eventId, taskId, Math.min(taskQueueMetricRetentionSeconds, ttlSeconds),
      ]),
      this.connection.execute(`INSERT INTO ts_matching_task_queue_metric_buckets(
          namespace_id, task_queue, task_queue_type, bucket_start, priority_key, expires_at
        ) VALUES (?, ?, ?, ?, ?, ?) USING TTL ?`, [
        namespaceId, taskQueue, taskQueueType, BigInt(bucketStart), priorityKey, BigInt(expiresAt),
        Math.min(taskQueueMetricRetentionSeconds, ttlSeconds),
      ]),
    ]);
  }

  private async listTaskQueueMetricPartitions(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    now: number,
    windowMs: number,
  ): Promise<CassandraTaskQueueMetricPartition[]> {
    const earliestBucket = Math.floor(Math.max(0, now - windowMs) / taskQueueMetricBucketMs) * taskQueueMetricBucketMs;
    const latestBucket = Math.floor(now / taskQueueMetricBucketMs) * taskQueueMetricBucketMs;
    const result = await this.connection.execute(`SELECT bucket_start, priority_key
      FROM ts_matching_task_queue_metric_buckets
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
        AND bucket_start >= ? AND bucket_start <= ?`, [
      namespaceId, taskQueue, taskQueueType, BigInt(earliestBucket), BigInt(latestBucket),
    ]);
    return result.rows.map(row => ({
      taskQueueType,
      bucketStart: safeNumber(row.bucket_start, 'task metric bucket start'),
      priorityKey: safeNumber(row.priority_key, 'task metric priority'),
    }));
  }

  private async saveTaskTombstone(
    taskId: string,
    revision: bigint,
    existing: CassandraMatchingTaskRow | undefined,
  ): Promise<boolean> {
    if (!existing) {
      const result = await this.connection.execute(`INSERT INTO ts_matching_tasks_by_id(task_id, revision, deleted)
        VALUES (?, ?, true) IF NOT EXISTS`, [taskId, revision], this.connection.conditionalOptions());
      return result.wasApplied();
    }
    const result = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET revision = ?, deleted = true
      WHERE task_id = ? IF revision = ?`, [revision, taskId, existing.revision], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  private async saveTaskRow(
    row: CassandraMatchingTaskRow,
    previous: CassandraMatchingTaskRow | undefined,
    guardLeaseState = false,
  ): Promise<boolean> {
    const values = taskIdColumns.map(column => row[column] ?? null);
    if (!previous) {
      const columns = ['task_id', ...taskIdColumns];
      const placeholders = columns.map(() => '?').join(', ');
      const result = await this.connection.execute(`INSERT INTO ts_matching_tasks_by_id(${columns.join(', ')})
        VALUES (${placeholders}) IF NOT EXISTS`, [row.task_id, ...values], this.connection.conditionalOptions());
      return result.wasApplied();
    }
    const assignments = taskIdColumns.map(column => `${column} = ?`).join(', ');
    const leaseCondition = guardLeaseState
      ? ' AND state = ? AND task_token = ? AND lease_owner = ? AND lease_until = ?'
      : '';
    const leaseParameters = guardLeaseState
      ? [previous.state, previous.task_token, previous.lease_owner, previous.lease_until]
      : [];
    const result = await this.connection.execute(`UPDATE ts_matching_tasks_by_id SET ${assignments}
      WHERE task_id = ? IF revision = ?${leaseCondition}`,
    [...values, row.task_id, previous.revision, ...leaseParameters], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  private async writeTaskIndexes(row: CassandraMatchingTaskRow): Promise<void> {
    const auxiliaryWrites: Promise<unknown>[] = [];
    if (!row.deleted && row.history_shard_id !== null && row.namespace_id && row.workflow_id && row.run_id &&
      row.task_kind && row.scheduled_event_id !== null) {
      auxiliaryWrites.push(this.connection.execute(`INSERT INTO ts_matching_tasks_by_workflow(
          history_shard_id, namespace_id, workflow_id, run_id, task_kind, scheduled_event_id, task_id, revision
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [row.history_shard_id, row.namespace_id, row.workflow_id,
        row.run_id, row.task_kind, row.scheduled_event_id, row.task_id, row.revision]));
    }
    if (!row.deleted && row.task_token && (row.state === 'leased' || row.state === 'started')) {
      auxiliaryWrites.push(this.connection.execute(`INSERT INTO ts_matching_tasks_by_token(task_token, task_id)
        VALUES (?, ?)`, [row.task_token, row.task_id]));
    }
    if (!row.deleted && row.state === 'queued' && row.poll_namespace_id && row.task_queue && row.task_kind &&
      row.partition_id !== null) {
      auxiliaryWrites.push(this.writeQueuedTaskKindIndex(row));
    }
    if (row.deleted || !row.poll_namespace_id || !row.task_queue || row.task_kind === null ||
      row.partition_id === null || row.priority_key === null || row.fairness_key === null ||
      row.created_at === null || row.subqueue_index === null || row.task_pass === null || row.temporal_task_id === null) {
      await Promise.all(auxiliaryWrites);
      return;
    }
    const taskQueueType = matchingTaskQueueType(row.task_kind);
    const indexWrites: Promise<unknown>[] = [...auxiliaryWrites,
      this.connection.execute(`INSERT INTO ts_matching_tasks_by_queue(
          namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key, created_at, task_id, revision
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue, taskQueueType,
        row.partition_id, row.priority_key, row.fairness_key, row.created_at, row.task_id, row.revision]),
      this.writeTaskFifoIndex(row),
      this.connection.execute(`INSERT INTO ts_matching_tasks_by_subqueue(
          namespace_id, task_queue, task_queue_type, subqueue_index, task_pass, temporal_task_id, task_id, revision
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue, taskQueueType,
        row.subqueue_index, row.task_pass, row.temporal_task_id, row.task_id, row.revision]),
    ];
    const bucket = bucketFor(row.task_id);
    if (row.state === 'queued' && row.available_at !== null) {
      indexWrites.push(this.connection.execute(`INSERT INTO ts_matching_tasks_by_state(
          bucket, state, available_at, task_id, revision
        ) VALUES (?, 'queued', ?, ?, ?)`, [bucket, row.available_at, row.task_id, row.revision]));
      indexWrites.push(this.connection.execute(`INSERT INTO ts_matching_tasks_by_queue_backlog(
          namespace_id, task_queue, task_queue_type, partition_id, priority_key, available_at, task_id, revision, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue, taskQueueType,
        row.partition_id, row.priority_key, row.available_at, row.task_id, row.revision, row.created_at]));
    }
    indexWrites.push(this.writeTaskExpiryIndexes(row));
    await Promise.all(indexWrites);
  }

  private async writeTaskFifoIndex(row: CassandraMatchingTaskRow): Promise<void> {
    if (row.deleted || !row.poll_namespace_id || !row.task_queue || !row.task_kind || row.partition_id === null ||
      row.priority_key === null || row.created_at === null) return;
    await this.connection.execute(`INSERT INTO ts_matching_tasks_by_queue_fifo(
        namespace_id, task_queue, task_queue_type, partition_id, priority_key, created_at, task_id, revision
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue,
      matchingTaskQueueType(row.task_kind), row.partition_id, row.priority_key, row.created_at, row.task_id, row.revision]);
  }

  private async writeTaskExpiryIndexes(row: CassandraMatchingTaskRow): Promise<void> {
    if (row.deleted || row.state !== 'leased' || row.lease_until === null) return;
    const writes: Promise<unknown>[] = [this.connection.execute(`INSERT INTO ts_matching_tasks_by_expiry(
        bucket, lease_until, task_id, revision
      ) VALUES (?, ?, ?, ?)`, [bucketFor(row.task_id), row.lease_until, row.task_id, row.revision])];
    if (row.poll_namespace_id && row.task_queue && row.task_kind && row.partition_id !== null &&
      row.priority_key !== null && row.created_at !== null) {
      writes.push(this.connection.execute(`INSERT INTO ts_matching_tasks_by_queue_expiry(
          namespace_id, task_queue, task_queue_type, partition_id, priority_key, lease_until,
          task_id, revision, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue,
        matchingTaskQueueType(row.task_kind), row.partition_id, row.priority_key, row.lease_until,
        row.task_id, row.revision, row.created_at]));
    }
    await Promise.all(writes);
  }

  private async deleteTaskExpiryIndexes(row: CassandraMatchingTaskRow): Promise<void> {
    if (row.state !== 'leased' || row.lease_until === null) return;
    const deletes: Promise<unknown>[] = [this.connection.execute(`DELETE FROM ts_matching_tasks_by_expiry
        WHERE bucket = ? AND lease_until = ? AND task_id = ? AND revision = ?`,
    [bucketFor(row.task_id), row.lease_until, row.task_id, row.revision])];
    if (row.poll_namespace_id && row.task_queue && row.task_kind && row.partition_id !== null &&
      row.priority_key !== null) {
      deletes.push(this.connection.execute(`DELETE FROM ts_matching_tasks_by_queue_expiry
          WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
            AND priority_key = ? AND lease_until = ? AND task_id = ? AND revision = ?`, [
        row.poll_namespace_id, row.task_queue, matchingTaskQueueType(row.task_kind), row.partition_id,
        row.priority_key, row.lease_until, row.task_id, row.revision,
      ]));
    }
    await Promise.all(deletes);
  }

  private async deleteTaskStateIndexes(row: CassandraMatchingTaskRow, preserveTaskTokenIndex = false): Promise<void> {
    const bucket = bucketFor(row.task_id);
    const deletes: Promise<unknown>[] = [];
    if (row.state === 'queued' && row.poll_namespace_id && row.task_queue && row.task_kind &&
      row.partition_id !== null) {
      deletes.push(this.connection.execute(`DELETE FROM ts_matching_tasks_by_queue_kind_queued
        WHERE namespace_id = ? AND task_queue = ? AND task_kind = ? AND partition_id = ? AND task_id = ?`, [
        row.poll_namespace_id, row.task_queue, row.task_kind, row.partition_id, row.task_id,
      ]));
    }
    if (row.state === 'queued' && row.available_at !== null) {
      deletes.push(this.connection.execute(`DELETE FROM ts_matching_tasks_by_state
        WHERE bucket = ? AND state = 'queued' AND available_at = ? AND task_id = ? AND revision = ?`,
      [bucket, row.available_at, row.task_id, row.revision]));
      if (row.poll_namespace_id && row.task_queue && row.task_kind && row.partition_id !== null &&
        row.priority_key !== null) {
        deletes.push(this.connection.execute(`DELETE FROM ts_matching_tasks_by_queue_backlog
          WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
            AND priority_key = ? AND available_at = ? AND task_id = ? AND revision = ?`, [
          row.poll_namespace_id, row.task_queue, matchingTaskQueueType(row.task_kind), row.partition_id,
          row.priority_key, row.available_at, row.task_id, row.revision,
        ]));
      }
    }
    deletes.push(this.deleteTaskExpiryIndexes(row));
    if (row.task_token && !preserveTaskTokenIndex) deletes.push(this.deleteTaskTokenIndex(row.task_token, row.task_id));
    if (row.history_shard_id !== null && row.namespace_id && row.workflow_id && row.run_id &&
      row.task_kind && row.scheduled_event_id !== null) {
      deletes.push(this.connection.execute(`DELETE FROM ts_matching_tasks_by_workflow
        WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND task_kind = ? AND scheduled_event_id = ? AND task_id = ? AND revision = ?`,
      [row.history_shard_id, row.namespace_id, row.workflow_id, row.run_id, row.task_kind,
        row.scheduled_event_id, row.task_id, row.revision]));
    }
    await Promise.all(deletes);
  }

  private async deleteTaskTokenIndex(taskToken: string, taskId: string): Promise<void> {
    await this.connection.execute(`DELETE FROM ts_matching_tasks_by_token WHERE task_token = ? IF task_id = ?`,
      [taskToken, taskId], this.connection.conditionalOptions());
  }

  private async deleteTaskIndexes(row: CassandraMatchingTaskRow, preserveTaskTokenIndex = false): Promise<void> {
    await this.deleteTaskStateIndexes(row, preserveTaskTokenIndex);
    if (!row.poll_namespace_id || !row.task_queue || !row.task_kind || row.partition_id === null ||
      row.priority_key === null || row.fairness_key === null || row.created_at === null ||
      row.subqueue_index === null || row.task_pass === null || row.temporal_task_id === null) return;
    const taskQueueType = matchingTaskQueueType(row.task_kind);
    await Promise.all([
      this.connection.execute(`DELETE FROM ts_matching_tasks_by_queue WHERE namespace_id = ? AND task_queue = ?
        AND task_queue_type = ? AND partition_id = ? AND priority_key = ? AND fairness_key = ?
        AND created_at = ? AND task_id = ? AND revision = ?`, [row.poll_namespace_id, row.task_queue,
        taskQueueType, row.partition_id, row.priority_key, row.fairness_key, row.created_at, row.task_id, row.revision]),
      this.connection.execute(`DELETE FROM ts_matching_tasks_by_queue_fifo WHERE namespace_id = ? AND task_queue = ?
        AND task_queue_type = ? AND partition_id = ? AND priority_key = ? AND created_at = ? AND task_id = ?
        AND revision = ?`, [row.poll_namespace_id, row.task_queue, taskQueueType, row.partition_id,
        row.priority_key, row.created_at, row.task_id, row.revision]),
      this.connection.execute(`DELETE FROM ts_matching_tasks_by_subqueue WHERE namespace_id = ? AND task_queue = ?
        AND task_queue_type = ? AND subqueue_index = ? AND task_pass = ? AND temporal_task_id = ?
        AND task_id = ? AND revision = ?`, [row.poll_namespace_id, row.task_queue, taskQueueType,
        row.subqueue_index, row.task_pass, row.temporal_task_id, row.task_id, row.revision]),
    ]);
  }

  private async finishTaskDeletion(row: CassandraMatchingTaskRow, taskId: string): Promise<void> {
    const deletedRow = row.deleted ? row : { ...row, deleted: true };
    await this.deleteTaskIndexes(deletedRow);
    if (deletedRow.poll_namespace_id && deletedRow.task_queue &&
      await this.isNamespaceDeleted(deletedRow.poll_namespace_id)) {
      await this.deleteNamespaceTaskQueueMetadata(deletedRow.poll_namespace_id, deletedRow.task_queue);
      this.taskQueueChanges.notify(deletedRow.poll_namespace_id, deletedRow.task_queue);
      return;
    }
    await this.advanceSubqueueAck({ ...deletedRow, deleted: false }, taskId);
    if (deletedRow.poll_namespace_id && deletedRow.task_queue) {
      await this.publishTaskQueueChange(deletedRow.poll_namespace_id, deletedRow.task_queue);
    }
  }

  private async ensureSubqueue(namespaceId: string, taskQueue: string, taskQueueType: number, priorityKey: number): Promise<number> {
    await this.writeNamespaceTaskQueueIndex(namespaceId, taskQueue);
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const key = [namespaceId, taskQueue, taskQueueType];
      const lookup = await this.connection.execute(`SELECT subqueue_index FROM ts_matching_task_priority_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ?`, [...key, priorityKey]);
      if (lookup.rows[0]) {
        const subqueueIndex = safeNumber(lookup.rows[0].subqueue_index, 'task subqueue');
        await this.ensureSubqueueStateRow(key, subqueueIndex, priorityKey);
        return subqueueIndex;
      }
      const state = await this.connection.execute(`SELECT next_subqueue_index FROM ts_matching_task_queue_state
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, key);
      if (!state.rows[0]) {
        const initialized = await this.connection.execute(`INSERT INTO ts_matching_task_queue_state(
            namespace_id, task_queue, task_queue_type, next_subqueue_index
          ) VALUES (?, ?, ?, 0) IF NOT EXISTS`, key, this.connection.conditionalOptions());
        if (!initialized.wasApplied()) continue;
        continue;
      }
      const currentState = safeNumber(state.rows[0].next_subqueue_index, 'next subqueue index');
      if (currentState >= Number.MAX_SAFE_INTEGER) throw new RangeError('Cassandra Matching subqueue index exceeded the safe integer range');
      const allocated = await this.connection.execute(`UPDATE ts_matching_task_queue_state SET next_subqueue_index = ?
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? IF next_subqueue_index = ?`,
      [currentState + 1, ...key, currentState], this.connection.conditionalOptions());
      if (!allocated.wasApplied()) continue;

      const inserted = await this.connection.execute(`INSERT INTO ts_matching_task_priority_subqueues(
          namespace_id, task_queue, task_queue_type, priority_key, subqueue_index
        ) VALUES (?, ?, ?, ?, ?) IF NOT EXISTS`, [...key, priorityKey, currentState], this.connection.conditionalOptions());
      if (inserted.wasApplied()) {
        await this.ensureSubqueueStateRow(key, currentState, priorityKey);
        return currentState;
      }

      const winner = await this.connection.execute(`SELECT subqueue_index FROM ts_matching_task_priority_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ?`, [...key, priorityKey]);
      if (winner.rows[0]) {
        const subqueueIndex = safeNumber(winner.rows[0].subqueue_index, 'task subqueue');
        await this.ensureSubqueueStateRow(key, subqueueIndex, priorityKey);
        return subqueueIndex;
      }
    }
    throw new Error(`Cassandra Matching priority ${priorityKey} changed during 12 subqueue allocations`);
  }

  private async ensureSubqueueStateRow(
    queueKey: readonly unknown[],
    subqueueIndex: number,
    priorityKey: number,
  ): Promise<void> {
    const inserted = await this.connection.execute(`INSERT INTO ts_matching_task_subqueues(
        namespace_id, task_queue, task_queue_type, subqueue_index, priority_key, ack_pass
      ) VALUES (?, ?, ?, ?, ?, 0) IF NOT EXISTS`, [...queueKey, subqueueIndex, priorityKey],
    this.connection.conditionalOptions());
    if (inserted.wasApplied()) return;
    const current = await this.connection.execute(`SELECT priority_key FROM ts_matching_task_subqueues
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`,
    [...queueKey, subqueueIndex]);
    if (!current.rows[0] || Number(current.rows[0].priority_key) !== priorityKey) {
      throw new Error(`Cassandra Matching subqueue ${subqueueIndex} has conflicting priority metadata`);
    }
  }

  private async reserveTaskPassWrite(
    queueKey: readonly unknown[],
    subqueueIndex: number,
    token: string,
  ): Promise<void> {
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const current = await this.connection.execute(`SELECT ack_pass, pending_pass_writes FROM ts_matching_task_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`,
      [...queueKey, subqueueIndex]);
      const row = current.rows[0];
      if (!row) throw new Error(`Cassandra Matching subqueue ${subqueueIndex} is missing`);
      const ackPass = cassandraInt64(row.ack_pass, 'task subqueue ack pass');
      const pendingWrites = cassandraTextSet(row.pending_pass_writes, 'pending task pass writes');
      if (pendingWrites.has(token)) return;
      pendingWrites.add(token);
      const updated = await this.connection.execute(`UPDATE ts_matching_task_subqueues
        SET pending_pass_writes = ? WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?
        IF ack_pass = ? AND pending_pass_writes = ?`,
      [pendingWrites, ...queueKey, subqueueIndex, ackPass, pendingWrites.size ? row.pending_pass_writes : null],
      this.connection.conditionalOptions());
      if (updated.wasApplied()) return;
    }
    throw new Error(`Cassandra Matching subqueue ${subqueueIndex} changed during 12 pass reservations`);
  }

  private async releaseTaskPassWrite(
    queueKey: readonly unknown[],
    subqueueIndex: number,
    token: string,
  ): Promise<void> {
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const current = await this.connection.execute(`SELECT pending_pass_writes FROM ts_matching_task_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`,
      [...queueKey, subqueueIndex]);
      const row = current.rows[0];
      if (!row) return;
      const pendingWrites = cassandraTextSet(row.pending_pass_writes, 'pending task pass writes');
      if (!pendingWrites.delete(token)) return;
      const nextPendingWrites = pendingWrites.size ? pendingWrites : null;
      const updated = await this.connection.execute(`UPDATE ts_matching_task_subqueues SET pending_pass_writes = ?
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?
        IF pending_pass_writes = ?`, [nextPendingWrites, ...queueKey, subqueueIndex,
        pendingWrites.size ? row.pending_pass_writes : null],
      this.connection.conditionalOptions());
      if (updated.wasApplied()) return;
    }
    throw new Error(`Cassandra Matching subqueue ${subqueueIndex} changed during 12 pass reservation releases`);
  }

  private async clearPendingTaskPassWritesForTask(row: CassandraMatchingTaskRow): Promise<void> {
    if (!row.poll_namespace_id || !row.task_queue || !row.task_kind || row.subqueue_index === null) return;
    await this.clearPendingTaskPassWritesForTaskId([
      row.poll_namespace_id, row.task_queue, matchingTaskQueueType(row.task_kind),
    ], row.subqueue_index, row.task_id, row.revision);
  }

  private async clearPendingTaskPassWritesForTaskId(
    queueKey: readonly unknown[],
    subqueueIndex: number,
    taskId: string,
    maxRevision: bigint,
  ): Promise<void> {
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const current = await this.connection.execute(`SELECT pending_pass_writes FROM ts_matching_task_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`,
      [...queueKey, subqueueIndex]);
      const row = current.rows[0];
      if (!row) return;
      const pendingWrites = cassandraTextSet(row.pending_pass_writes, 'pending task pass writes');
      const nextPendingWrites = new Set([...pendingWrites].filter(token => {
        const reservation = pendingTaskPassWriteFromToken(token);
        return !reservation || reservation.taskId !== taskId || reservation.subqueueIndex !== subqueueIndex ||
          BigInt(reservation.revision) > maxRevision;
      }));
      if (nextPendingWrites.size === pendingWrites.size) return;
      const updated = await this.connection.execute(`UPDATE ts_matching_task_subqueues SET pending_pass_writes = ?
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?
        IF pending_pass_writes = ?`, [nextPendingWrites.size ? nextPendingWrites : null, ...queueKey, subqueueIndex,
        pendingWrites.size ? row.pending_pass_writes : null], this.connection.conditionalOptions());
      if (updated.wasApplied()) return;
    }
    throw new Error(`Cassandra Matching subqueue ${subqueueIndex} changed during 12 task reservation cleanups`);
  }

  private async reconcilePendingTaskPassWrites(
    queueKey: readonly unknown[],
    subqueueIndex: number,
    pendingWrites: ReadonlySet<string>,
  ): Promise<void> {
    for (const token of pendingWrites) {
      const reservation = pendingTaskPassWriteFromToken(token);
      if (!reservation || reservation.subqueueIndex !== subqueueIndex) continue;
      const task = await this.getTaskById(reservation.taskId);
      if (!task) continue;
      const reservationRevision = BigInt(reservation.revision);
      let canClear = task.revision > reservationRevision;
      if (task.revision === reservationRevision) {
        const taskIsInSubqueue = !task.deleted && task.poll_namespace_id === queueKey[0] &&
          task.task_queue === queueKey[1] && task.task_kind !== null &&
          matchingTaskQueueType(task.task_kind) === Number(queueKey[2]) && task.subqueue_index === subqueueIndex;
        if (!taskIsInSubqueue) {
          canClear = true;
        } else if (task.task_pass !== null && task.temporal_task_id !== null) {
          const indexed = await this.connection.execute(`SELECT task_id FROM ts_matching_tasks_by_subqueue
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?
              AND task_pass = ? AND temporal_task_id = ? AND task_id = ? AND revision = ? LIMIT 1`,
          [...queueKey, subqueueIndex, task.task_pass, task.temporal_task_id, task.task_id, task.revision]);
          canClear = indexed.rows.length > 0;
        }
      }
      if (canClear) await this.releaseTaskPassWrite(queueKey, subqueueIndex, token);
    }
  }

  private async allocateTaskPass(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    priorityKey: number,
    fairnessKey: string,
    fairnessWeight: number,
    subqueueIndex: number,
  ): Promise<bigint> {
    const queueKey = [namespaceId, taskQueue, taskQueueType];
    await this.writeTaskQueueMetadataKey(namespaceId, taskQueue, taskQueueType, 'fairness', priorityKey);
    const ackResult = await this.connection.execute(`SELECT ack_pass FROM ts_matching_task_subqueues
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`, [...queueKey, subqueueIndex]);
    if (!ackResult.rows[0]) throw new Error(`Cassandra Matching subqueue ${subqueueIndex} is missing`);
    const ackPass = cassandraInt64(ackResult.rows[0].ack_pass, 'task subqueue ack pass');
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const state = await this.connection.execute(`SELECT next_pass FROM ts_matching_task_fairness_state
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ? AND fairness_key = ?`,
      [...queueKey, priorityKey, fairnessKey]);
      const current = state.rows[0]?.next_pass;
      if (current === undefined) {
        const created = await this.connection.execute(`INSERT INTO ts_matching_task_fairness_state(
            namespace_id, task_queue, task_queue_type, priority_key, fairness_key, virtual_finish, next_pass, updated_at
          ) VALUES (?, ?, ?, ?, ?, 0, 0, ?) IF NOT EXISTS`,
        [...queueKey, priorityKey, fairnessKey, BigInt(Date.now())], this.connection.conditionalOptions());
        if (!created.wasApplied()) continue;
        continue;
      }
      const nextPass = cassandraInt64(current, 'next task fairness pass');
      const allocated = allocateMatchingTaskPass(ackPass, nextPass, fairnessWeight);
      const saved = await this.connection.execute(`UPDATE ts_matching_task_fairness_state
        SET next_pass = ?, updated_at = ? WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
          AND priority_key = ? AND fairness_key = ? IF next_pass = ?`,
      [allocated, BigInt(Date.now()), ...queueKey, priorityKey, fairnessKey, nextPass], this.connection.conditionalOptions());
      if (saved.wasApplied()) return allocated;
    }
    throw new Error(`Cassandra Matching fairness pass for ${fairnessKey} changed during 12 allocations`);
  }

  private async advanceSubqueueAck(row: CassandraMatchingTaskRow, excludedTaskId: string): Promise<void> {
    if (row.deleted || row.poll_namespace_id === null || row.task_queue === null || row.task_kind === null ||
      row.subqueue_index === null || row.task_pass === null || row.task_pass <= 0n) return;
    const taskQueueType = matchingTaskQueueType(row.task_kind);
    const key = [row.poll_namespace_id, row.task_queue, taskQueueType];
    let subqueue = await this.connection.execute(`SELECT ack_pass, pending_pass_writes FROM ts_matching_task_subqueues
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`,
    [...key, row.subqueue_index]);
    if (!subqueue.rows[0]) return;
    let pendingWrites = cassandraTextSet(subqueue.rows[0].pending_pass_writes, 'pending task pass writes');
    if (pendingWrites.size) {
      await this.reconcilePendingTaskPassWrites(key, row.subqueue_index, pendingWrites);
      subqueue = await this.connection.execute(`SELECT ack_pass, pending_pass_writes FROM ts_matching_task_subqueues
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`,
      [...key, row.subqueue_index]);
      if (!subqueue.rows[0]) return;
      pendingWrites = cassandraTextSet(subqueue.rows[0].pending_pass_writes, 'pending task pass writes');
      if (pendingWrites.size) return;
    }
    const existingAck = cassandraInt64(subqueue.rows[0].ack_pass, 'task subqueue ack pass');
    if (row.task_pass <= existingAck) return;
    const pendingIndexes = await this.readAllPages(`SELECT task_id FROM ts_matching_tasks_by_subqueue
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ? AND task_pass < ?`,
    [...key, row.subqueue_index, row.task_pass], 500);
    for (const indexed of pendingIndexes) {
      if (typeof indexed.task_id !== 'string' || indexed.task_id === excludedTaskId) continue;
      const candidate = await this.getTaskById(indexed.task_id);
      if (candidate && !candidate.deleted && candidate.poll_namespace_id === row.poll_namespace_id &&
        candidate.task_queue === row.task_queue && candidate.task_kind !== null &&
        matchingTaskQueueType(candidate.task_kind) === taskQueueType && candidate.subqueue_index === row.subqueue_index &&
        candidate.task_pass !== null && candidate.task_pass < row.task_pass) return;
    }
    let hasTaskAtOrAboveCurrentPass = false;
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT task_id FROM ts_matching_tasks_by_subqueue
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ? AND task_pass >= ?`,
      [...key, row.subqueue_index, row.task_pass], {
        fetchSize: 100,
        ...(pageState ? { pageState } : {}),
      });
      const indexedRows = page.rows as unknown as Array<Record<string, unknown>>;
      for (const indexed of indexedRows) {
        if (typeof indexed.task_id !== 'string' || indexed.task_id === excludedTaskId) continue;
        const candidate = await this.getTaskById(indexed.task_id);
        if (candidate && !candidate.deleted && candidate.poll_namespace_id === row.poll_namespace_id &&
          candidate.task_queue === row.task_queue && candidate.task_kind !== null &&
          matchingTaskQueueType(candidate.task_kind) === taskQueueType && candidate.subqueue_index === row.subqueue_index &&
          candidate.task_pass !== null && candidate.task_pass >= row.task_pass) {
          hasTaskAtOrAboveCurrentPass = true;
          break;
        }
      }
      if (hasTaskAtOrAboveCurrentPass) break;
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);

    let nextAckPass = row.task_pass;
    if (!hasTaskAtOrAboveCurrentPass && row.priority_key !== null) {
      const allocatedPasses = await this.readAllPages(`SELECT next_pass FROM ts_matching_task_fairness_state
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ?`,
      [...key, row.priority_key], 500);
      for (const fairnessState of allocatedPasses) {
        const pass = cassandraInt64(fairnessState.next_pass, 'last allocated task pass');
        if (pass > nextAckPass) nextAckPass = pass;
      }
    }
    if (nextAckPass <= existingAck) return;
    await this.connection.execute(`UPDATE ts_matching_task_subqueues SET ack_pass = ?
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?
      IF ack_pass = ? AND pending_pass_writes = null`,
    [nextAckPass, ...key, row.subqueue_index, existingAck], this.connection.conditionalOptions());
  }

  private async getOutboxRow(namespaceId: string, taskQueue: string): Promise<CassandraMatchingOutboxRow | undefined> {
    const result = await this.connection.execute(`SELECT revision, sent_revision, user_data_version, data_base64,
        user_data_updated_at, prepared, attempts, available_at, lease_until FROM ts_matching_task_queue_user_data_outbox
      WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]);
    const row = result.rows[0];
    if (!row) return undefined;
    const availableAt = safeNumber(row.available_at, 'outbox availability');
    return {
      revision: cassandraInt64(row.revision, 'outbox revision'),
      sentRevision: cassandraInt64(row.sent_revision, 'outbox sent revision'),
      userDataVersion: cassandraInt64(row.user_data_version, 'outbox user data version'),
      dataBase64: String(row.data_base64 ?? ''),
      userDataUpdatedAt: row.user_data_updated_at === null || row.user_data_updated_at === undefined
        ? availableAt : safeNumber(row.user_data_updated_at, 'outbox user data update time'),
      prepared: row.prepared === null || row.prepared === undefined ? true : row.prepared === true,
      attempts: safeNumber(row.attempts, 'outbox attempts'),
      availableAt,
      leaseUntil: row.lease_until === null || row.lease_until === undefined ? 0 : safeNumber(row.lease_until, 'outbox lease'),
    };
  }

  private async setTaskQueueUserDataOutboxPrepared(
    namespaceId: string,
    taskQueue: string,
    revision: bigint,
  ): Promise<boolean> {
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const current = await this.getOutboxRow(namespaceId, taskQueue);
      if (!current || current.revision !== revision) return false;
      if (current.prepared) return true;
      const result = await this.connection.execute(`UPDATE ts_matching_task_queue_user_data_outbox SET prepared = true
        WHERE namespace_id = ? AND task_queue = ? IF revision = ? AND sent_revision = ? AND prepared = false`,
      [namespaceId, taskQueue, current.revision, current.sentRevision], this.connection.conditionalOptions());
      if (result.wasApplied()) return true;
    }
    return false;
  }

  private async settleTaskQueueUserDataOutboxIntent(namespaceId: string, taskQueue: string): Promise<boolean> {
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const outbox = await this.getOutboxRow(namespaceId, taskQueue);
      if (!outbox || outbox.prepared || outbox.sentRevision >= outbox.revision) return true;
      const targetVersion = safeNumber(outbox.userDataVersion, 'outbox user data version');
      const current = await this.getTaskQueueUserData(namespaceId, taskQueue);
      const currentVersion = current?.version ?? 0;
      if (currentVersion === targetVersion && current?.dataBase64 === outbox.dataBase64 &&
        current.updatedAt === outbox.userDataUpdatedAt) {
        if (await this.setTaskQueueUserDataOutboxPrepared(namespaceId, taskQueue, outbox.revision)) return true;
        continue;
      }
      if (currentVersion + 1 === targetVersion || !current && targetVersion === 1) {
        const update = userDataCasStatement(namespaceId, taskQueue, current?.version, targetVersion,
          outbox.dataBase64, outbox.userDataUpdatedAt);
        const applied = await this.connection.execute(update.query, update.parameters, this.connection.conditionalOptions());
        if (applied.wasApplied()) continue;
        continue;
      }

      const cancelled = await this.connection.execute(`UPDATE ts_matching_task_queue_user_data_outbox
        SET sent_revision = ?, prepared = true, lease_until = 0, last_error = ?
        WHERE namespace_id = ? AND task_queue = ?
        IF revision = ? AND sent_revision = ? AND prepared = false`,
      [outbox.revision, 'Superseded before task queue user data was applied', namespaceId, taskQueue,
        outbox.revision, outbox.sentRevision], this.connection.conditionalOptions());
      if (!cancelled.wasApplied()) continue;
      await this.deleteOutboxWork(namespaceId, taskQueue, Math.max(outbox.availableAt, outbox.leaseUntil), outbox.revision);
      if (outbox.availableAt !== Math.max(outbox.availableAt, outbox.leaseUntil)) {
        await this.deleteOutboxWork(namespaceId, taskQueue, outbox.availableAt, outbox.revision);
      }
      return true;
    }
    return false;
  }

  private async writeOutboxWork(namespaceId: string, taskQueue: string, availableAt: number, revision: bigint): Promise<void> {
    const bucket = bucketFor(`${namespaceId}\0${taskQueue}`);
    await this.connection.execute(`INSERT INTO ts_matching_task_user_data_outbox_work(
        bucket, available_at, namespace_id, task_queue, revision
      ) VALUES (?, ?, ?, ?, ?)`, [bucket, BigInt(availableAt), namespaceId, taskQueue, revision]);
  }

  private async deleteOutboxWork(namespaceId: string, taskQueue: string, availableAt: number, revision: bigint): Promise<void> {
    const bucket = bucketFor(`${namespaceId}\0${taskQueue}`);
    await this.connection.execute(`DELETE FROM ts_matching_task_user_data_outbox_work
      WHERE bucket = ? AND available_at = ? AND namespace_id = ? AND task_queue = ? AND revision = ?`,
    [bucket, BigInt(availableAt), namespaceId, taskQueue, revision]);
  }

  private async clearNamespaceUserData(namespaceId: string): Promise<void> {
    for (let bucket = 0; bucket < matchingBucketCount; bucket += 1) {
      const work = await this.readAllPages(`SELECT available_at, namespace_id, task_queue, revision
        FROM ts_matching_task_user_data_outbox_work WHERE bucket = ?`, [bucket], 500);
      for (const row of work) {
        if (String(row.namespace_id) !== namespaceId) continue;
        await this.connection.execute(`DELETE FROM ts_matching_task_user_data_outbox_work
          WHERE bucket = ? AND available_at = ? AND namespace_id = ? AND task_queue = ? AND revision = ?`, [
          bucket, row.available_at, namespaceId, row.task_queue,
          cassandraInt64(row.revision, 'task queue user data outbox revision'),
        ]);
      }
    }
    await this.connection.execute('DELETE FROM ts_matching_task_queue_user_data WHERE namespace_id = ?', [namespaceId]);
    await this.connection.execute('DELETE FROM ts_matching_task_queue_user_data_outbox WHERE namespace_id = ?', [namespaceId]);
    await this.connection.execute('DELETE FROM ts_matching_worker_versioning_projection WHERE namespace_id = ?', [namespaceId]);
  }

  private async writeNamespaceTaskQueueIndex(namespaceId: string, taskQueue: string): Promise<void> {
    const cacheKey = JSON.stringify([namespaceId, taskQueue]);
    if (this.namespaceTaskQueueIndexCache.has(cacheKey)) return;
    await this.connection.execute(`INSERT INTO ts_matching_namespace_task_queues(namespace_id, task_queue)
      VALUES (?, ?)`, [namespaceId, taskQueue]);
    this.rememberTaskQueueIndexKey(this.namespaceTaskQueueIndexCache, cacheKey);
  }

  private async writeTaskQueueMetadataKey(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    keyKind: TaskQueueMetadataKeyKind,
    keyFirst: bigint | number,
    keySecond: bigint | number = 0,
    ttlSeconds?: number,
  ): Promise<void> {
    await this.writeNamespaceTaskQueueIndex(namespaceId, taskQueue);
    const cacheKey = JSON.stringify([namespaceId, taskQueue, taskQueueType, keyKind,
      BigInt(keyFirst).toString(), BigInt(keySecond).toString()]);
    if (this.taskQueueMetadataKeyCache.has(cacheKey)) return;
    const ttlClause = ttlSeconds === undefined ? '' : ' USING TTL ?';
    await this.connection.execute(`INSERT INTO ts_matching_task_queue_metadata_keys(
        namespace_id, task_queue, task_queue_type, key_kind, key_first, key_second
      ) VALUES (?, ?, ?, ?, ?, ?)${ttlClause}`,
    [namespaceId, taskQueue, taskQueueType, keyKind, BigInt(keyFirst), BigInt(keySecond),
      ...(ttlSeconds === undefined ? [] : [ttlSeconds])]);
    this.rememberTaskQueueIndexKey(this.taskQueueMetadataKeyCache, cacheKey);
  }

  private async deleteNamespaceTaskQueueMetadata(namespaceId: string, taskQueue: string): Promise<void> {
    for (const taskQueueType of matchingTaskQueueTypes) {
      const queueKey = [namespaceId, taskQueue, taskQueueType];
      const [keys] = await Promise.all([
        this.readAllPages(`SELECT key_kind, key_first, key_second FROM ts_matching_task_queue_metadata_keys
          WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey, 500),
        Promise.all([
          this.connection.execute(`DELETE FROM ts_matching_partition_owners
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey),
          this.connection.execute(`DELETE FROM ts_matching_task_pollers
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey),
          this.connection.execute(`DELETE FROM ts_matching_task_queue_state
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey),
          this.connection.execute(`DELETE FROM ts_matching_task_priority_subqueues
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey),
          this.connection.execute(`DELETE FROM ts_matching_task_subqueues
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey),
          this.connection.execute(`DELETE FROM ts_matching_task_queue_metric_buckets
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey),
        ]),
      ]);

      await forEachConcurrent(keys, 16, async row => {
        const keyKind = String(row.key_kind);
        const keyFirst = cassandraInt64(row.key_first, 'task queue metadata key');
        const keySecond = cassandraInt64(row.key_second, 'task queue metadata key');
        switch (keyKind) {
          case 'lock':
            await this.connection.execute(`DELETE FROM ts_matching_task_queue_locks
              WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?`,
            [...queueKey, Number(keyFirst)]);
            break;
          case 'fairness':
            await this.connection.execute(`DELETE FROM ts_matching_task_fairness_state
              WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ?`,
            [...queueKey, Number(keyFirst)]);
            break;
          case 'fairness-v2':
            await this.connection.execute(`DELETE FROM ts_matching_task_fairness_state_v2
              WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
                AND partition_id = ? AND priority_key = ?`, [...queueKey, Number(keyFirst), Number(keySecond)]);
            break;
          case 'rate-limit':
            await this.connection.execute(`DELETE FROM ts_matching_task_rate_limit_buckets
              WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket_scope = ?`,
            [...queueKey, Number(keyFirst)]);
            break;
          case 'metric-event':
            await this.connection.execute(`DELETE FROM ts_matching_task_queue_metric_events
              WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
                AND bucket_start = ? AND priority_key = ?`, [...queueKey, keyFirst, Number(keySecond)]);
            break;
          default:
            throw new Error(`Cassandra Matching task queue metadata key ${keyKind} is invalid`);
        }
      });
      await this.connection.execute(`DELETE FROM ts_matching_task_queue_metadata_keys
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`, queueKey);
    }
    await Promise.all([
      this.connection.execute(`DELETE FROM ts_matching_task_queue_change_versions
        WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]),
      this.connection.execute(`DELETE FROM ts_matching_namespace_task_queues
        WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]),
    ]);
    this.namespaceTaskQueueIndexCache.delete(JSON.stringify([namespaceId, taskQueue]));
    const metadataKeyPrefix = `${JSON.stringify([namespaceId, taskQueue]).slice(0, -1)},`;
    for (const cacheKey of this.taskQueueMetadataKeyCache) {
      if (cacheKey.startsWith(metadataKeyPrefix)) this.taskQueueMetadataKeyCache.delete(cacheKey);
    }
  }

  private rememberTaskQueueIndexKey(cache: Set<string>, key: string): void {
    cache.add(key);
    if (cache.size > taskQueueIndexCacheLimit) {
      const oldest = cache.values().next().value;
      if (oldest) cache.delete(oldest);
    }
  }

  private async forEachCassandraPage(
    query: string,
    operation: (row: Record<string, unknown>) => Promise<void>,
  ): Promise<void> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(query, [], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      const rows = page.rows as unknown as Array<Record<string, unknown>>;
      await forEachConcurrent(rows, 32, operation);
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
  }

  private async ownsTaskPartition(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
  ): Promise<boolean> {
    const key = [namespaceId, taskQueue, taskQueueType, partitionId];
    const owner = await this.connection.execute(`SELECT owner_id FROM ts_matching_partition_owners
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?`, key);
    if (owner.rows[0]?.owner_id !== this.hostId) return false;
    const host = await this.connection.execute(`SELECT lease_until, instance_id FROM ts_matching_service_hosts
      WHERE membership_partition = ? AND host_id = ?`, [membershipPartition, this.hostId]);
    return Boolean(host.rows[0]?.lease_until && timestampMs(host.rows[0].lease_until, 'host lease') > Date.now() &&
      host.rows[0]?.instance_id === this.hostInstanceId);
  }

  private async acquireQueueLock(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    ownerToken: string,
  ): Promise<boolean> {
    if (await this.isNamespaceDeleted(namespaceId)) return false;
    await this.writeTaskQueueMetadataKey(namespaceId, taskQueue, taskQueueType, 'lock', partitionId);
    const key = [namespaceId, taskQueue, taskQueueType, partitionId];
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const result = await this.connection.execute(`SELECT owner_token, lease_until FROM ts_matching_task_queue_locks
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?`, key);
      const row = result.rows[0];
      const now = Date.now();
      if (!row) {
        const inserted = await this.connection.execute(`INSERT INTO ts_matching_task_queue_locks(
            namespace_id, task_queue, task_queue_type, partition_id, owner_token, lease_until
          ) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [...key, ownerToken, BigInt(now + this.queueLockLeaseMs)],
        this.connection.conditionalOptions());
        if (inserted.wasApplied()) return true;
        continue;
      }
      const leaseUntil = cassandraInt64(row.lease_until, 'task queue lock expiration');
      if (row.owner_token === ownerToken) return true;
      if (leaseUntil > BigInt(now)) return false;
      const updated = await this.connection.execute(`UPDATE ts_matching_task_queue_locks
        SET owner_token = ?, lease_until = ? WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
          AND partition_id = ? IF owner_token = ? AND lease_until = ?`,
      [ownerToken, BigInt(now + this.queueLockLeaseMs), ...key, String(row.owner_token), leaseUntil],
      this.connection.conditionalOptions());
      if (updated.wasApplied()) return true;
    }
    return false;
  }

  private async renewQueueLock(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    ownerToken: string,
  ): Promise<boolean> {
    const key = [namespaceId, taskQueue, taskQueueType, partitionId];
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const result = await this.connection.execute(`SELECT owner_token, lease_until FROM ts_matching_task_queue_locks
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?`, key);
      const row = result.rows[0];
      if (!row || row.owner_token !== ownerToken) return false;
      const leaseUntil = cassandraInt64(row.lease_until, 'task queue lock expiration');
      const renewed = await this.connection.execute(`UPDATE ts_matching_task_queue_locks
        SET lease_until = ? WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
          AND partition_id = ? IF owner_token = ? AND lease_until = ?`,
      [BigInt(Date.now() + this.queueLockLeaseMs), ...key, ownerToken, leaseUntil], this.connection.conditionalOptions());
      if (renewed.wasApplied()) return true;
    }
    return false;
  }

  private async releaseQueueLock(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    ownerToken: string,
  ): Promise<void> {
    await this.connection.execute(`DELETE FROM ts_matching_task_queue_locks
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? IF owner_token = ?`,
    [namespaceId, taskQueue, taskQueueType, partitionId, ownerToken], this.connection.conditionalOptions());
  }

  private async countActiveQueueTaskRows(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    minimumCount: number,
    now: number,
  ): Promise<number> {
    if (minimumCount <= 0) return 0;
    const ids = new Set<string>();
    let activeCount = 0;
    for (let partitionId = 0; partitionId < matchingTaskQueuePartitionCount; partitionId += 1) {
      if (activeCount >= minimumCount) break;
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT task_id FROM ts_matching_tasks_by_queue
          WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?`,
        [namespaceId, taskQueue, taskQueueType, partitionId], {
          fetchSize: 500,
          ...(pageState ? { pageState } : {}),
        });
        await forEachConcurrent(page.rows as unknown as Array<Record<string, unknown>>, 32, async indexed => {
          const taskId = indexed.task_id;
          if (activeCount >= minimumCount || typeof taskId !== 'string' || ids.has(taskId)) return;
          ids.add(taskId);
          const row = await this.getTaskById(taskId);
          if (activeCount < minimumCount && row && !row.deleted && row.poll_namespace_id === namespaceId &&
            row.task_queue === taskQueue && row.task_kind && matchingTaskQueueType(row.task_kind) === taskQueueType &&
            (row.state === 'started' || (row.state === 'leased' &&
              (row.lease_until === null || row.lease_until > BigInt(now))))) {
            activeCount += 1;
          }
        });
        pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState && activeCount < minimumCount);
    }
    return activeCount;
  }

  private async consumeRateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    scope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
    consume: boolean,
  ): Promise<boolean> {
    if (requestsPerSecond <= 0) return false;
    await this.writeTaskQueueMetadataKey(namespaceId, taskQueue, taskQueueType, 'rate-limit', scope);
    if (await this.isNamespaceDeleted(namespaceId)) {
      await this.deleteNamespaceTaskQueueMetadata(namespaceId, taskQueue);
      return false;
    }
    const key = [namespaceId, taskQueue, taskQueueType, scope, fairnessKey];
    const capacity = Math.max(1, requestsPerSecond);
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const result = await this.connection.execute(`SELECT tokens, updated_at FROM ts_matching_task_rate_limit_buckets
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket_scope = ? AND fairness_key = ?`, key);
      const row = result.rows[0];
      if (!row) {
        const initialTokens = capacity - (consume ? 1 : 0);
        const inserted = await this.connection.execute(`INSERT INTO ts_matching_task_rate_limit_buckets(
            namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key, tokens, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [...key, initialTokens, BigInt(now)], this.connection.conditionalOptions());
        if (inserted.wasApplied()) return true;
        continue;
      }
      const oldTokens = Number(row.tokens);
      const oldUpdatedAt = cassandraInt64(row.updated_at, 'rate limit update time');
      const tokens = Math.min(capacity, oldTokens + Math.max(0, now - Number(oldUpdatedAt)) / 1_000 * requestsPerSecond);
      if (tokens < 1) {
        if (await this.isNamespaceDeleted(namespaceId)) {
          await this.deleteNamespaceTaskQueueMetadata(namespaceId, taskQueue);
        }
        return false;
      }
      if (!consume) return true;
      const updated = await this.connection.execute(`UPDATE ts_matching_task_rate_limit_buckets
        SET tokens = ?, updated_at = ? WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
          AND bucket_scope = ? AND fairness_key = ? IF tokens = ? AND updated_at = ?`,
      [tokens - 1, BigInt(now), ...key, oldTokens, oldUpdatedAt], this.connection.conditionalOptions());
      if (updated.wasApplied()) return true;
    }
    return false;
  }

  private async refundRateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    scope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
  ): Promise<void> {
    if (!Number.isFinite(requestsPerSecond) || requestsPerSecond <= 0) return;
    const key = [namespaceId, taskQueue, taskQueueType, scope, fairnessKey];
    const capacity = Math.max(1, requestsPerSecond);
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const result = await this.connection.execute(`SELECT tokens, updated_at FROM ts_matching_task_rate_limit_buckets
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket_scope = ? AND fairness_key = ?`, key);
      const row = result.rows[0];
      if (!row) throw new Error('Cassandra Matching task rate limit bucket is missing during token refund');
      const oldTokens = Number(row.tokens);
      const oldUpdatedAt = cassandraInt64(row.updated_at, 'rate limit update time');
      const refundAt = Math.max(now, safeNumber(oldUpdatedAt, 'rate limit update time'));
      const replenished = Math.min(capacity,
        oldTokens + Math.max(0, refundAt - Number(oldUpdatedAt)) / 1_000 * requestsPerSecond);
      const updated = await this.connection.execute(`UPDATE ts_matching_task_rate_limit_buckets
        SET tokens = ?, updated_at = ? WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
          AND bucket_scope = ? AND fairness_key = ? IF tokens = ? AND updated_at = ?`,
      [Math.min(capacity, replenished + 1), BigInt(refundAt), ...key, oldTokens, oldUpdatedAt],
      this.connection.conditionalOptions());
      if (updated.wasApplied()) return;
    }
    throw new Error('Cassandra Matching task rate limit bucket changed during 12 token refunds');
  }

  private async initialize(): Promise<void> {
    const config = await this.connection.execute(`SELECT history_shard_count, history_shard_hash_algorithm
      FROM ts_matching_cluster_config WHERE config_id = ?`, [configId]);
    if (!config.rows.length) {
      const inserted = await this.connection.execute(`INSERT INTO ts_matching_cluster_config(
          config_id, history_shard_count, history_shard_hash_algorithm
        ) VALUES (?, ?, ?) IF NOT EXISTS`, [configId, this.historyShardCount, HISTORY_SHARD_HASH_ALGORITHM],
      this.connection.conditionalOptions());
      if (!inserted.wasApplied()) return this.initialize();
    } else if (Number(config.rows[0]?.history_shard_count) !== this.historyShardCount ||
      String(config.rows[0]?.history_shard_hash_algorithm ?? '') !== HISTORY_SHARD_HASH_ALGORITHM) {
      throw new Error(`Cassandra Matching shard configuration mismatch: database uses ${String(config.rows[0]?.history_shard_count)} History shards with ${String(config.rows[0]?.history_shard_hash_algorithm)}, process requested ${this.historyShardCount} with ${HISTORY_SHARD_HASH_ALGORITHM}`);
    }

    const state = await this.connection.execute(`SELECT bootstrap_complete, partition_count
      FROM ts_matching_task_store_state WHERE state_id = ?`, [stateId]);
    if (!state.rows.length) {
      const inserted = await this.connection.execute(`INSERT INTO ts_matching_task_store_state(
          state_id, bootstrap_complete, partition_count
        ) VALUES (?, false, ?) IF NOT EXISTS`, [stateId, matchingTaskQueuePartitionCount], this.connection.conditionalOptions());
      if (!inserted.wasApplied()) return this.initialize();
    } else if (Number(state.rows[0]?.partition_count) !== matchingTaskQueuePartitionCount) {
      throw new Error(`Cassandra Matching task queue partition configuration mismatch: database uses ${String(state.rows[0]?.partition_count)} partitions, process requested ${matchingTaskQueuePartitionCount}`);
    }

    const workflowIndexMigration = await this.connection.execute(`SELECT migration_id
      FROM ts_matching_schema_migrations WHERE migration_id = ?`, ['matching-workflow-task-index-v1']);
    if (!workflowIndexMigration.rows.length) {
      await this.backfillWorkflowTaskIndex();
      await this.connection.execute(`INSERT INTO ts_matching_schema_migrations(migration_id, completed_at)
        VALUES (?, ?)`, ['matching-workflow-task-index-v1', new Date()]);
    }

    const backlogIndexMigration = await this.connection.execute(`SELECT migration_id
      FROM ts_matching_schema_migrations WHERE migration_id = ?`, ['matching-queue-backlog-index-v1']);
    if (!backlogIndexMigration.rows.length) {
      if (workflowIndexMigration.rows.length) await this.backfillTaskQueueBacklogIndex();
      await this.connection.execute(`INSERT INTO ts_matching_schema_migrations(migration_id, completed_at)
        VALUES (?, ?)`, ['matching-queue-backlog-index-v1', new Date()]);
    }

    const expiryIndexMigration = await this.connection.execute(`SELECT migration_id
      FROM ts_matching_schema_migrations WHERE migration_id = ?`, ['matching-queue-expiry-index-v1']);
    if (!expiryIndexMigration.rows.length) {
      if (workflowIndexMigration.rows.length) await this.backfillTaskQueueExpiryIndex();
      await this.connection.execute(`INSERT INTO ts_matching_schema_migrations(migration_id, completed_at)
        VALUES (?, ?)`, ['matching-queue-expiry-index-v1', new Date()]);
    }

    const queuedKindIndexMigration = await this.connection.execute(`SELECT migration_id
      FROM ts_matching_schema_migrations WHERE migration_id = ?`, ['matching-queue-kind-queued-index-v1']);
    if (!queuedKindIndexMigration.rows.length) {
      if (workflowIndexMigration.rows.length) await this.backfillQueuedTaskKindIndex();
      await this.connection.execute(`INSERT INTO ts_matching_schema_migrations(migration_id, completed_at)
        VALUES (?, ?)`, ['matching-queue-kind-queued-index-v1', new Date()]);
    }

    const fifoIndexMigration = await this.connection.execute(`SELECT migration_id
      FROM ts_matching_schema_migrations WHERE migration_id = ?`, ['matching-queue-fifo-index-v1']);
    if (!fifoIndexMigration.rows.length) {
      if (workflowIndexMigration.rows.length) await this.backfillTaskQueueFifoIndex();
      await this.connection.execute(`INSERT INTO ts_matching_schema_migrations(migration_id, completed_at)
        VALUES (?, ?)`, ['matching-queue-fifo-index-v1', new Date()]);
    }

    const namespaceTaskQueueMetadataMigration = await this.connection.execute(`SELECT migration_id
      FROM ts_matching_schema_migrations WHERE migration_id = ?`, ['matching-namespace-task-queue-metadata-index-v1']);
    if (!namespaceTaskQueueMetadataMigration.rows.length) {
      await this.backfillNamespaceTaskQueueMetadataIndex();
      await this.connection.execute(`INSERT INTO ts_matching_schema_migrations(migration_id, completed_at)
        VALUES (?, ?)`, ['matching-namespace-task-queue-metadata-index-v1', new Date()]);
    }
  }

  private async backfillNamespaceTaskQueueMetadataIndex(): Promise<void> {
    const recordQueue = async (row: Record<string, unknown>): Promise<void> => {
      if (typeof row.namespace_id !== 'string' || typeof row.task_queue !== 'string') return;
      await this.writeNamespaceTaskQueueIndex(row.namespace_id, row.task_queue);
    };
    for (const query of [
      'SELECT DISTINCT namespace_id, task_queue, task_queue_type FROM ts_matching_partition_owners',
      'SELECT DISTINCT namespace_id, task_queue, task_queue_type FROM ts_matching_task_pollers',
      'SELECT DISTINCT namespace_id, task_queue, task_queue_type FROM ts_matching_task_queue_state',
      'SELECT DISTINCT namespace_id, task_queue, task_queue_type FROM ts_matching_task_priority_subqueues',
      'SELECT DISTINCT namespace_id, task_queue, task_queue_type FROM ts_matching_task_subqueues',
      'SELECT DISTINCT namespace_id, task_queue, task_queue_type FROM ts_matching_task_queue_metric_buckets',
      'SELECT namespace_id, task_queue FROM ts_matching_task_queue_change_versions',
      'SELECT namespace_id, task_queue FROM ts_matching_task_queue_user_data',
      'SELECT namespace_id, task_queue FROM ts_matching_worker_versioning_projection',
    ]) {
      await this.forEachCassandraPage(query, recordQueue);
    }

    const recordMetadataKey = (keyKind: TaskQueueMetadataKeyKind, keyFirstColumn: string, keySecondColumn?: string) =>
      async (row: Record<string, unknown>): Promise<void> => {
        if (typeof row.namespace_id !== 'string' || typeof row.task_queue !== 'string') return;
        const taskQueueType = safeNumber(row.task_queue_type, 'task queue metadata type');
        const keyFirst = cassandraInt64(row[keyFirstColumn], 'task queue metadata key');
        const keySecond = keySecondColumn
          ? cassandraInt64(row[keySecondColumn], 'task queue metadata key')
          : 0n;
        await this.writeTaskQueueMetadataKey(row.namespace_id, row.task_queue, taskQueueType,
          keyKind, keyFirst, keySecond);
      };
    for (const [query, operation] of [
      ['SELECT DISTINCT namespace_id, task_queue, task_queue_type, partition_id FROM ts_matching_task_queue_locks',
        recordMetadataKey('lock', 'partition_id')],
      ['SELECT DISTINCT namespace_id, task_queue, task_queue_type, priority_key FROM ts_matching_task_fairness_state',
        recordMetadataKey('fairness', 'priority_key')],
      ['SELECT DISTINCT namespace_id, task_queue, task_queue_type, partition_id, priority_key FROM ts_matching_task_fairness_state_v2',
        recordMetadataKey('fairness-v2', 'partition_id', 'priority_key')],
      ['SELECT DISTINCT namespace_id, task_queue, task_queue_type, bucket_scope FROM ts_matching_task_rate_limit_buckets',
        recordMetadataKey('rate-limit', 'bucket_scope')],
      ['SELECT DISTINCT namespace_id, task_queue, task_queue_type, bucket_start, priority_key FROM ts_matching_task_queue_metric_events',
        recordMetadataKey('metric-event', 'bucket_start', 'priority_key')],
    ] as const) {
      await this.forEachCassandraPage(query, operation);
    }
  }

  private async backfillWorkflowTaskIndex(): Promise<void> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute('SELECT * FROM ts_matching_tasks_by_id', [], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      const rows = page.rows.map(row => matchingTaskRow(row as unknown as Record<string, unknown>));
      await forEachConcurrent(rows, 32, async row => {
        if (!row.deleted && (row.state === 'queued' || row.state === 'leased' || row.state === 'started')) {
          await this.writeTaskIndexes(row);
          if (row.state === 'queued') {
            await this.removeStaleTaskQueueBacklogIndex(row);
            await this.removeStaleQueuedTaskKindIndex(row);
          }
        }
      });
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
  }

  private async backfillTaskQueueBacklogIndex(): Promise<void> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute('SELECT * FROM ts_matching_tasks_by_id', [], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      const rows = page.rows.map(row => matchingTaskRow(row as unknown as Record<string, unknown>));
      await forEachConcurrent(rows, 32, async row => {
        if (row.deleted || row.state !== 'queued' || !row.poll_namespace_id || !row.task_queue || !row.task_kind ||
          row.partition_id === null || row.priority_key === null || row.available_at === null || row.created_at === null) return;
        const taskQueueType = matchingTaskQueueType(row.task_kind);
        await this.connection.execute(`INSERT INTO ts_matching_tasks_by_queue_backlog(
            namespace_id, task_queue, task_queue_type, partition_id, priority_key, available_at, task_id, revision, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue, taskQueueType,
          row.partition_id, row.priority_key, row.available_at, row.task_id, row.revision, row.created_at]);
        await this.removeStaleTaskQueueBacklogIndex(row);
      });
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
  }

  private async backfillTaskQueueFifoIndex(): Promise<void> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute('SELECT * FROM ts_matching_tasks_by_id', [], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      const rows = page.rows.map(row => matchingTaskRow(row as unknown as Record<string, unknown>));
      await forEachConcurrent(rows, 32, async row => {
        if (!row.deleted && (row.state === 'queued' || row.state === 'leased' || row.state === 'started')) {
          await this.writeTaskFifoIndex(row);
        }
      });
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
  }

  private async backfillTaskQueueExpiryIndex(): Promise<void> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute('SELECT * FROM ts_matching_tasks_by_id', [], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      const rows = page.rows.map(row => matchingTaskRow(row as unknown as Record<string, unknown>));
      await forEachConcurrent(rows, 32, async row => {
        if (row.deleted || row.state !== 'leased' || row.lease_until === null || !row.poll_namespace_id ||
          !row.task_queue || !row.task_kind || row.partition_id === null || row.priority_key === null ||
          row.created_at === null) return;
        await this.connection.execute(`INSERT INTO ts_matching_tasks_by_queue_expiry(
            namespace_id, task_queue, task_queue_type, partition_id, priority_key, lease_until,
            task_id, revision, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue,
          matchingTaskQueueType(row.task_kind), row.partition_id, row.priority_key, row.lease_until,
          row.task_id, row.revision, row.created_at]);
      });
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
  }

  private async backfillQueuedTaskKindIndex(): Promise<void> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute('SELECT * FROM ts_matching_tasks_by_id', [], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      const rows = page.rows.map(row => matchingTaskRow(row as unknown as Record<string, unknown>));
      await forEachConcurrent(rows, 32, async row => {
        if (row.deleted || row.state !== 'queued') return;
        await this.writeQueuedTaskKindIndex(row);
        await this.removeStaleQueuedTaskKindIndex(row);
      });
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
  }

  private async writeQueuedTaskKindIndex(row: CassandraMatchingTaskRow): Promise<void> {
    if (row.deleted || row.state !== 'queued' || !row.poll_namespace_id || !row.task_queue || !row.task_kind ||
      row.partition_id === null) return;
    await this.connection.execute(`INSERT INTO ts_matching_tasks_by_queue_kind_queued(
        namespace_id, task_queue, task_kind, partition_id, task_id
      ) VALUES (?, ?, ?, ?, ?)`, [row.poll_namespace_id, row.task_queue, row.task_kind, row.partition_id, row.task_id]);
  }

  private async removeStaleQueuedTaskKindIndex(row: CassandraMatchingTaskRow): Promise<void> {
    if (row.state !== 'queued' || !row.poll_namespace_id || !row.task_queue || !row.task_kind ||
      row.partition_id === null) return;
    const current = await this.getTaskById(row.task_id);
    if (current && !current.deleted && current.state === 'queued' &&
      current.poll_namespace_id === row.poll_namespace_id && current.task_queue === row.task_queue &&
      current.task_kind === row.task_kind && current.partition_id === row.partition_id) return;
    await this.connection.execute(`DELETE FROM ts_matching_tasks_by_queue_kind_queued
      WHERE namespace_id = ? AND task_queue = ? AND task_kind = ? AND partition_id = ? AND task_id = ?`, [
      row.poll_namespace_id, row.task_queue, row.task_kind, row.partition_id, row.task_id,
    ]);
  }

  private async removeStaleTaskQueueBacklogIndex(row: CassandraMatchingTaskRow): Promise<void> {
    if (row.state !== 'queued' || !row.poll_namespace_id || !row.task_queue || !row.task_kind ||
      row.partition_id === null || row.priority_key === null || row.available_at === null || row.created_at === null) return;
    const current = await this.getTaskById(row.task_id);
    if (current && !current.deleted && current.state === 'queued' && current.revision === row.revision &&
      current.poll_namespace_id === row.poll_namespace_id && current.task_queue === row.task_queue &&
      current.task_kind === row.task_kind && current.partition_id === row.partition_id &&
      current.priority_key === row.priority_key && current.available_at === row.available_at &&
      current.created_at === row.created_at) return;
    await this.connection.execute(`DELETE FROM ts_matching_tasks_by_queue_backlog
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
        AND priority_key = ? AND available_at = ? AND task_id = ? AND revision = ?`, [
      row.poll_namespace_id, row.task_queue, matchingTaskQueueType(row.task_kind), row.partition_id,
      row.priority_key, row.available_at, row.task_id, row.revision,
    ]);
  }

  private async listLiveHosts(now: number): Promise<CassandraMatchingHostRecord[]> {
    const result = await this.connection.execute(`SELECT host_id, host_name, service_address, lease_until, instance_id
      FROM ts_matching_service_hosts WHERE membership_partition = ?`, [membershipPartition]);
    return result.rows.map(row => hostRecord(row as unknown as Record<string, unknown>))
      .filter((host): host is CassandraMatchingHostRecord => Boolean(host && host.leaseUntil > now));
  }

  private async ensurePartitionOwner(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    selectedHostId: string,
    now: number,
  ): Promise<string> {
    for (let attempt = 0; attempt < 12; attempt += 1) {
      const key = [namespaceId, taskQueue, taskQueueType, partitionId];
      const current = await this.connection.execute(`SELECT owner_id FROM ts_matching_partition_owners
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?`, key);
      const existingOwner = current.rows[0]?.owner_id;
      if (existingOwner === undefined) {
        const inserted = await this.connection.execute(`INSERT INTO ts_matching_partition_owners(
            namespace_id, task_queue, task_queue_type, partition_id, owner_id, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [...key, selectedHostId, new Date(now)],
        this.connection.conditionalOptions());
        if (inserted.wasApplied()) return selectedHostId;
        continue;
      }
      if (existingOwner === selectedHostId) return String(existingOwner);
      const updated = await this.connection.execute(`UPDATE ts_matching_partition_owners SET owner_id = ?, updated_at = ?
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? IF owner_id = ?`,
      [selectedHostId, new Date(now), ...key, String(existingOwner)], this.connection.conditionalOptions());
      if (updated.wasApplied()) return selectedHostId;
    }
    throw new Error(`Cassandra Matching partition ${partitionId} owner changed during 12 assignment attempts`);
  }

  private async refreshHostLease(): Promise<void> {
    this.assertOpen();
    const now = Date.now();
    const leaseUntil = now + this.leaseMs;
    const ttlSeconds = leaseTtlSeconds(this.leaseMs);
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const inserted = await this.connection.execute(`INSERT INTO ts_matching_service_hosts(
          membership_partition, host_id, host_name, service_address, lease_until, updated_at, instance_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS USING TTL ?`, [
        membershipPartition,
        this.hostId,
        this.hostName,
        this.serviceAddress,
        new Date(leaseUntil),
        new Date(now),
        this.hostInstanceId,
        ttlSeconds,
      ], this.connection.conditionalOptions());
      if (inserted.wasApplied()) return;

      const current = await this.connection.execute(`SELECT lease_until, instance_id FROM ts_matching_service_hosts
        WHERE membership_partition = ? AND host_id = ?`, [membershipPartition, this.hostId]);
      const row = current.rows[0];
      if (!row) continue;
      const currentLeaseUntil = timestampMs(row.lease_until, 'host lease');
      const currentInstanceId = typeof row.instance_id === 'string' ? row.instance_id : '';
      if (currentLeaseUntil > now && currentInstanceId !== this.hostInstanceId) {
        throw new Error(`Matching host ID ${this.hostId} is already active in another process; configure a unique TEMPORAL_MATCHING_HOST_ID`);
      }
      const updated = await this.connection.execute(`UPDATE ts_matching_service_hosts USING TTL ? SET
          host_name = ?, service_address = ?, lease_until = ?, updated_at = ?, instance_id = ?
        WHERE membership_partition = ? AND host_id = ? IF lease_until = ?`, [
        ttlSeconds,
        this.hostName,
        this.serviceAddress,
        new Date(leaseUntil),
        new Date(now),
        this.hostInstanceId,
        membershipPartition,
        this.hostId,
        new Date(currentLeaseUntil),
      ], this.connection.conditionalOptions());
      if (updated.wasApplied()) return;
    }
    throw new Error(`Cassandra Matching host lease changed repeatedly while registering ${this.hostId}`);
  }

  private async releaseHostLease(): Promise<void> {
    await this.connection.execute(`DELETE FROM ts_matching_service_hosts
      WHERE membership_partition = ? AND host_id = ? IF instance_id = ?`,
    [membershipPartition, this.hostId, this.hostInstanceId], this.connection.conditionalOptions());
  }

  private async hasCurrentHostSession(): Promise<boolean> {
    const host = await this.connection.execute(`SELECT lease_until, instance_id FROM ts_matching_service_hosts
      WHERE membership_partition = ? AND host_id = ?`, [membershipPartition, this.hostId]);
    return Boolean(host.rows[0]?.lease_until && timestampMs(host.rows[0].lease_until, 'host lease') > Date.now() &&
      host.rows[0]?.instance_id === this.hostInstanceId);
  }

  private startHostLeaseRefresh(): void {
    if (this.leaseRefreshTimer || this.closed) return;
    this.leaseRefreshTimer = setInterval(() => {
      if (this.leaseRefresh || this.closed) return;
      const refresh = this.refreshHostLease();
      this.leaseRefresh = refresh;
      void refresh
        .catch(error => console.error('Unable to refresh Cassandra Matching host lease', error))
        .finally(() => {
          if (this.leaseRefresh === refresh) this.leaseRefresh = undefined;
        });
    }, leaseRefreshIntervalMs(this.leaseMs));
    this.leaseRefreshTimer.unref();
  }

  private assertOpen(): void {
    if (this.closed) throw new Error('Cassandra Matching coordination store is closed');
  }
}
