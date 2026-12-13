import { status, type UntypedServiceImplementation } from '@grpc/grpc-js';
import type { google, temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../temporal-proto.js';
import { supportedTemporalClients, temporalServerVersion } from '../temporal-client-compatibility.js';
import { HistoryShardOwnershipLostError, type WorkflowKey, type WorkflowRecord } from '../domain.js';
import type {
  HistoryTaskQuery,
  HistoryTaskKind,
  HistoryTaskRangeKey,
  HistoryTaskRecord,
  ClusterServiceRole,
  NativeAsyncEventStore,
  WorkflowHistoryBatch,
  WorkflowVersionHistories,
  WorkflowVersionHistory,
} from '../persistence/store.js';
import { type ApiRequest, RpcError, type RpcOperation, unary } from '../transport/grpc.js';
import { decodeOffsetPageToken, encodeOffsetPageToken } from '../transport/page-offset-token.js';
import { boundedPageSize } from '../transport/page-size.js';
import type { Int64Like, ProtoMessage } from '../transport/proto-types.js';
import { HistoryShardRequestRouter } from '../transport/history-shard-router.js';
import { adminServiceDefinition } from '../transport/proto-service.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  EventType,
  ExecutionStatus,
  historyEventId,
  historyVersionHistoryItems,
  timestamp,
} from './events.js';
import { systemSearchAttributes } from '../search-attributes.js';
import type { TemporalOperatorService } from '../operator/operator-service.js';
import type { TemporalWorkflowService } from './workflow-service.js';
import type { TemporalMatchingClient } from '../matching/matching-client.js';
import { matchingTaskPollerHistoryMs } from '../matching/matching-task-store.js';
import { taskQueueTypeUserData } from '../matching/worker-deployment-user-data.js';
import {
  addNamespaceSearchAttributes,
  getCustomSearchAttributes,
  removeNamespaceSearchAttributes,
} from '../search-attribute-service.js';
import { workflowHistoryShardId } from './history-shards.js';
import { clusterServiceMemberIdentity } from '../transport/cluster-membership.js';
import type { TemporalServerVersionInfo } from './server-version-checker.js';
import { validateNonNegativeProtobufDuration, validateProtobufTimestamp } from './workflow-service-helpers.js';

const defaultRawHistoryPageSize = 1_000;
const maximumRawHistoryPageSize = 10_000;
const defaultHistoryTaskPageSize = 100;
const maximumHistoryTaskPageSize = 1_000;
const defaultTaskQueueTaskPageSize = 100;
const maximumTaskQueueTaskPageSize = 1_000;
const mutableStateActivityLookupConcurrency = 16;

interface HistoryTaskCategory {
  taskKinds: HistoryTaskKind[];
  useFireTime: boolean;
}

const historyTaskCategories: Readonly<Record<number, HistoryTaskCategory>> = {
  1: {
    taskKinds: ['workflow', 'workflow-query', 'activity', 'child-start', 'child-close', 'parent-close', 'external-signal', 'external-cancel'],
    useFireTime: false,
  },
  2: { taskKinds: ['timer', 'timeout'], useFireTime: true },
  3: { taskKinds: ['replication'], useFireTime: false },
  4: { taskKinds: ['visibility'], useFireTime: false },
  5: { taskKinds: ['archival'], useFireTime: true },
  6: { taskKinds: [], useFireTime: true },
  7: {
    taskKinds: ['nexus', 'nexus-cancel', 'nexus-handler-callback', 'nexus-external', 'nexus-external-cancel', 'nexus-http-callback', 'worker-command'],
    useFireTime: false,
  },
};

interface HistoryTaskPageCursor {
  version: 1;
  request: string;
  taskId: string;
  fireTime?: number;
}

interface TaskQueueTaskPageCursor {
  version: 1;
  request: string;
  taskPass: string;
  taskId: string;
}

export interface TemporalAdminClusterInfo {
  clusterId: string;
  clusterName: string;
  clusterAddress: string;
  historyShardCount: number;
  persistenceStore: string;
  visibilityStore: string;
  initialFailoverVersion: number;
  failoverVersionIncrement: number;
  httpAddress: string;
  historyAddress: string;
  currentMemberHostId?: string;
  currentMemberIdentity?: string;
  versionInfo?: TemporalServerVersionInfo;
}

const clusterMemberRoleValues: Readonly<Record<ClusterServiceRole, number>> = Object.freeze({
  frontend: 1,
  history: 2,
  matching: 3,
  worker: 4,
});

const clusterMemberRoles: readonly ClusterServiceRole[] = ['frontend', 'history', 'matching', 'worker'];

interface RawHistoryCursor {
  namespaceId: string;
  workflowId: string;
  runId: string;
  startEventId: number;
  startEventVersion: number;
  endEventId: number;
  endEventVersion: number;
  lastEventId: number;
  versionHistories?: {
    currentVersionHistoryIndex: number;
    histories: Array<{
      branchToken: string;
      items: Array<{ eventId: string; version: string }>;
    }>;
  };
}

// The admin service's messages are defined at run time in proto-service.ts, so the generated types lack them.
// Each interface names the fields its handler reads, as protobufjs decodes them.

type WorkflowExecution = Temporal.api.common.v1.IWorkflowExecution;
type TaskQueueType = Temporal.api.enums.v1.TaskQueueType;

/** temporal.server.api.adminservice.v1.DescribeHistoryHostRequest */
interface DescribeHistoryHostRequest {
  hostAddress?: string | null;
  shardId?: number | null;
  namespace?: string | null;
  workflowExecution?: WorkflowExecution | null;
}

/** temporal.server.api.adminservice.v1.ListExecutionsRequest */
interface ListExecutionsRequest {
  namespace?: string | null;
  query?: string | null;
  pageSize?: number | null;
  nextPageToken?: Uint8Array | null;
}

/** temporal.server.api.adminservice.v1.StartAdminBatchOperationRequest */
interface StartAdminBatchOperationRequest {
  namespace?: string | null;
  visibilityQuery?: string | null;
  jobId?: string | null;
  reason?: string | null;
  executions?: WorkflowExecution[] | null;
  identity?: string | null;
  allNamespaces?: boolean | null;
  /** temporal.server.api.adminservice.v1.BatchOperationRefreshTasks, a message without fields. */
  refreshTasksOperation?: Record<string, never> | null;
  delegationOperation?: Temporal.api.enums.v1.BatchOperationType | null;
}

/** temporal.server.api.adminservice.v1.DeleteWorkflowExecutionRequest */
interface DeleteWorkflowExecutionRequest {
  namespace?: string | null;
  execution?: WorkflowExecution | null;
}

/** temporal.server.api.adminservice.v1.GetTaskQueueTasksRequest */
interface GetTaskQueueTasksRequest {
  namespace?: string | null;
  taskQueue?: string | null;
  taskQueueType?: TaskQueueType | null;
  minTaskId?: Int64Like | null;
  maxTaskId?: Int64Like | null;
  batchSize?: number | null;
  nextPageToken?: Uint8Array | null;
  subqueue?: number | null;
  minPass?: Int64Like | null;
}

/** temporal.server.api.adminservice.v1.GetTaskQueueUserDataRequest */
interface GetTaskQueueUserDataRequest {
  namespace?: string | null;
  taskQueue?: string | null;
  taskQueueType?: TaskQueueType | null;
  partitionId?: number | null;
}

/** temporal.server.api.taskqueue.v1.TaskQueuePartition; its `workerCommands` member is only tested for presence. */
interface TaskQueuePartition {
  taskQueue?: string | null;
  taskQueueType?: TaskQueueType | null;
  normalPartitionId?: number | null;
  stickyName?: string | null;
}

/** temporal.server.api.adminservice.v1.DescribeTaskQueuePartitionRequest */
interface DescribeTaskQueuePartitionRequest {
  namespace?: string | null;
  taskQueuePartition?: TaskQueuePartition | null;
  buildIds?: ProtoMessage<Temporal.api.taskqueue.v1.ITaskQueueVersionSelection> | null;
}

/** temporal.server.api.adminservice.v1.CloseNamespaceRestoreRequest */
interface CloseNamespaceRestoreRequest {
  namespaceId?: string | null;
  restoreId?: string | null;
  state?: Temporal.api.enums.v1.NamespaceRestoreState | null;
}

/** temporal.server.api.history.v1.TaskKey */
interface HistoryTaskKey {
  taskId?: Int64Like | null;
  fireTime?: google.protobuf.ITimestamp | null;
}

/** temporal.server.api.adminservice.v1.ListHistoryTasksRequest */
interface ListHistoryTasksRequest {
  shardId?: number | null;
  category?: number | null;
  /** temporal.server.api.history.v1.TaskRange */
  taskRange?: {
    inclusiveMinTaskKey?: HistoryTaskKey | null;
    exclusiveMaxTaskKey?: HistoryTaskKey | null;
  } | null;
  batchSize?: number | null;
  nextPageToken?: Uint8Array | null;
}

/** temporal.server.api.adminservice.v1.RemoveTaskRequest */
interface RemoveTaskRequest {
  shardId?: number | null;
  category?: number | null;
  taskId?: Int64Like | null;
  visibilityTime?: google.protobuf.ITimestamp | null;
}

/** temporal.server.api.adminservice.v1.DescribeClusterRequest */
interface DescribeClusterRequest {
  clusterName?: string | null;
}

/** temporal.server.api.adminservice.v1.ListClusterMembersRequest */
interface ListClusterMembersRequest {
  lastHeartbeatWithin?: google.protobuf.IDuration | null;
  rpcAddress?: string | null;
  hostId?: string | null;
  /** temporal.server.api.enums.v1.ClusterMemberRole */
  role?: number | null;
  sessionStartedAfterTime?: google.protobuf.ITimestamp | null;
  pageSize?: number | null;
  nextPageToken?: Uint8Array | null;
}

/** temporal.server.api.adminservice.v1.ListClustersRequest */
interface ListClustersRequest {
  pageSize?: number | null;
  nextPageToken?: Uint8Array | null;
}

/** temporal.server.api.adminservice.v1.GetShardRequest */
interface GetShardRequest {
  shardId?: number | null;
}

/** temporal.server.api.adminservice.v1.GetNamespaceRequest */
interface GetNamespaceRequest {
  namespace?: string | null;
  id?: string | null;
}

/** temporal.server.api.adminservice.v1.GetSearchAttributesRequest */
interface GetSearchAttributesRequest {
  namespace?: string | null;
}

/** temporal.server.api.adminservice.v1.AddSearchAttributesRequest */
interface AddSearchAttributesRequest {
  searchAttributes?: Record<string, Temporal.api.enums.v1.IndexedValueType> | null;
  namespace?: string | null;
}

/** temporal.server.api.adminservice.v1.RemoveSearchAttributesRequest */
interface RemoveSearchAttributesRequest {
  searchAttributes?: string[] | null;
  namespace?: string | null;
}

/** temporal.server.api.adminservice.v1.DescribeMutableStateRequest */
interface DescribeMutableStateRequest {
  namespace?: string | null;
  execution?: WorkflowExecution | null;
}

/** temporal.server.api.adminservice.v1.GetWorkflowExecutionRawHistoryRequest, and its V2 with the same fields. */
interface GetWorkflowExecutionRawHistoryRequest {
  namespaceId?: string | null;
  execution?: WorkflowExecution | null;
  startEventId?: Int64Like | null;
  startEventVersion?: Int64Like | null;
  endEventId?: Int64Like | null;
  endEventVersion?: Int64Like | null;
  maximumPageSize?: number | null;
  nextPageToken?: Uint8Array | null;
}

function requiredString(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  }
  return value;
}

function optionalSafeInteger(value: unknown, field: string): number {
  const integer = Number(value ?? 0);
  if (!Number.isSafeInteger(integer) || integer < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a non-negative safe integer`);
  }
  return integer;
}

function nonNegativeSafeInteger(value: unknown, field: string, defaultValue = 0): number {
  const integer = Number(value ?? defaultValue);
  if (!Number.isSafeInteger(integer) || integer < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a non-negative safe integer`);
  }
  return integer;
}

function nonNegativeInt64(value: unknown, field: string, defaultValue = '0'): string {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be an exact int64 value`);
  }
  const raw = value === undefined || value === null ? defaultValue
    : typeof value === 'bigint' ? value.toString()
      : typeof value === 'object' && value !== null ? String(value)
        : String(value);
  if (!/^(0|[1-9][0-9]*)$/.test(raw)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a non-negative int64`);
  }
  const integer = BigInt(raw);
  if (integer > 9_223_372_036_854_775_807n) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} exceeds the int64 range`);
  }
  return raw;
}

function taskKeyTimestamp(value: google.protobuf.ITimestamp | null | undefined, field: string): number | undefined {
  if (value === undefined || value === null) return undefined;
  const timestampValue = validateProtobufTimestamp(value, field);
  if (!timestampValue) return undefined;
  const milliseconds = timestampValue.seconds * 1_000 + timestampValue.nanos / 1_000_000;
  if (!Number.isSafeInteger(Math.trunc(milliseconds)) || milliseconds < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} is outside the supported range`);
  }
  return milliseconds;
}

function historyTaskRangeKey(taskKey: HistoryTaskKey | null | undefined, field: string): HistoryTaskRangeKey | undefined {
  if (taskKey === undefined || taskKey === null) return undefined;
  if (typeof taskKey !== 'object') throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a task key`);
  const fireTime = taskKey.fireTime === undefined || taskKey.fireTime === null
    ? undefined
    : taskKeyTimestamp(taskKey.fireTime, `${field}.fireTime`);
  return {
    taskId: nonNegativeInt64(taskKey.taskId, `${field}.taskId`),
    ...(fireTime === undefined ? {} : { fireTime }),
  };
}

/**
 * Reads an optional `bytes` request field. The gRPC transport decodes requests into protobufjs
 * reflection messages, which leave an unset `bytes` field at its prototype default: an empty
 * array, not a Uint8Array. Like an empty buffer, that means the field is not set.
 */
function optionalBytes(value: unknown, field: string): Uint8Array | undefined {
  if (value === undefined || value === null) return undefined;
  if (Array.isArray(value) && value.length === 0) return undefined;
  if (!(value instanceof Uint8Array)) throw new RpcError(status.INVALID_ARGUMENT, `${field} must be bytes`);
  return value.byteLength === 0 ? undefined : value;
}

function historyTaskCursorFromToken(
  token: unknown,
  requestIdentity: string,
  useFireTime: boolean,
): HistoryTaskRangeKey | undefined {
  const value = optionalBytes(token, 'nextPageToken');
  if (!value) return undefined;
  let cursor: HistoryTaskPageCursor;
  try {
    cursor = JSON.parse(Buffer.from(value).toString('utf8')) as HistoryTaskPageCursor;
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  if (!cursor || cursor.version !== 1 || cursor.request !== requestIdentity) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this task request');
  }
  const taskId = nonNegativeInt64(cursor.taskId, 'nextPageToken.taskId');
  if (taskId === '0') throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  if (!useFireTime) return { taskId };
  const fireTime = Number(cursor.fireTime);
  if (!Number.isFinite(fireTime) || !Number.isSafeInteger(Math.trunc(fireTime))) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  return { taskId, fireTime };
}

function taskQueueTaskCursorFromToken(
  token: unknown,
  requestIdentity: string,
): Pick<TaskQueueTaskPageCursor, 'taskPass' | 'taskId'> | undefined {
  const value = optionalBytes(token, 'nextPageToken');
  if (!value) return undefined;
  let cursor: TaskQueueTaskPageCursor;
  try {
    cursor = JSON.parse(Buffer.from(value).toString('utf8')) as TaskQueueTaskPageCursor;
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  if (!cursor || cursor.version !== 1 || cursor.request !== requestIdentity) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this task queue request');
  }
  const taskPass = nonNegativeInt64(cursor.taskPass, 'nextPageToken.taskPass');
  const taskId = nonNegativeInt64(cursor.taskId, 'nextPageToken.taskId');
  if (taskPass === '0' || taskId === '0') throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  return { taskPass, taskId };
}

function historyTaskType(task: HistoryTaskRecord): number {
  if (task.temporalTaskType !== undefined) return task.temporalTaskType;
  switch (task.kind) {
    case 'workflow':
    case 'workflow-query': return 3;
    case 'activity': return 4;
    case 'child-close':
    case 'parent-close': return 5;
    case 'external-cancel': return 6;
    case 'child-start': return 7;
    case 'external-signal': return 8;
    case 'timer': return 14;
    case 'timeout':
      switch (task.timeoutType) {
        case 'workflow-task':
        case 'workflow-sticky-schedule-to-start': return 12;
        case 'workflow-run': return 15;
        case 'workflow-execution': return 29;
        case 'nexus-schedule-to-close':
        case 'nexus-schedule-to-start':
        case 'nexus-start-to-close': return 28;
        case 'activity-schedule-to-close':
        case 'activity-schedule-to-start':
        case 'activity-start-to-close':
        case 'activity-heartbeat': return 13;
        default: throw new RpcError(status.INTERNAL, 'History timeout task has no Temporal task type');
      }
    case 'nexus':
    case 'nexus-cancel':
    case 'nexus-handler-callback':
    case 'nexus-external':
    case 'nexus-external-cancel':
    case 'nexus-http-callback': return 27;
    case 'worker-command': return 35;
    case 'replication':
    case 'visibility':
    case 'archival':
      throw new RpcError(status.INTERNAL, `History ${task.kind} task has no Temporal task type`);
  }
}

function cursorFromToken(value: unknown, expected: Omit<RawHistoryCursor, 'lastEventId' | 'versionHistories'>): RawHistoryCursor | undefined {
  if (!(value instanceof Uint8Array) || value.byteLength === 0) return undefined;
  let cursor: RawHistoryCursor;
  try {
    cursor = JSON.parse(Buffer.from(value).toString('utf8')) as RawHistoryCursor;
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  if (!cursor || typeof cursor !== 'object' || cursor.namespaceId !== expected.namespaceId || cursor.workflowId !== expected.workflowId ||
    cursor.runId !== expected.runId || cursor.startEventId !== expected.startEventId ||
    cursor.startEventVersion !== expected.startEventVersion || cursor.endEventId !== expected.endEventId ||
    cursor.endEventVersion !== expected.endEventVersion || !Number.isSafeInteger(cursor.lastEventId) ||
    cursor.lastEventId < 1) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this history request');
  }
  return cursor;
}

function serializeVersionHistories(versionHistories: WorkflowVersionHistories): NonNullable<RawHistoryCursor['versionHistories']> {
  return {
    currentVersionHistoryIndex: versionHistories.currentVersionHistoryIndex,
    histories: versionHistories.histories.map(history => ({
      branchToken: Buffer.from(history.branchToken).toString('base64'),
      items: history.items.map(item => ({ eventId: item.eventId.toString(), version: item.version.toString() })),
    })),
  };
}

function deserializeVersionHistories(value: RawHistoryCursor['versionHistories']): WorkflowVersionHistories | undefined {
  if (value === undefined) return undefined;
  if (!value || !Array.isArray(value.histories) || !Number.isSafeInteger(value.currentVersionHistoryIndex) ||
    value.currentVersionHistoryIndex < 0 || value.currentVersionHistoryIndex >= value.histories.length) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken contains invalid version histories');
  }
  const histories: WorkflowVersionHistory[] = value.histories.map(history => {
    if (!history || typeof history.branchToken !== 'string' || !Array.isArray(history.items)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken contains invalid version histories');
    }
    const branchToken = Buffer.from(history.branchToken, 'base64');
    if (!branchToken.length || branchToken.toString('base64') !== history.branchToken || history.items.length === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken contains invalid version histories');
    }
    const items = history.items.map((item, itemIndex) => {
      if (!item || typeof item.eventId !== 'string' || typeof item.version !== 'string' ||
        !/^\d+$/.test(item.eventId) || !/^\d+$/.test(item.version)) {
        throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken contains invalid version histories');
      }
      const eventId = BigInt(item.eventId);
      const version = BigInt(item.version);
      const previous = history.items[itemIndex - 1];
      if (eventId < 1n || version < 0n || (previous && eventId <= BigInt(previous.eventId)) ||
        (previous && version < BigInt(previous.version))) {
        throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken contains invalid version histories');
      }
      return { eventId, version };
    });
    return { branchToken: Uint8Array.from(branchToken), items };
  });
  return { currentVersionHistoryIndex: value.currentVersionHistoryIndex, histories };
}

function linearVersionHistories(key: WorkflowKey, events: readonly Uint8Array[]): WorkflowVersionHistories | undefined {
  if (events.length === 0) return undefined;
  const branchToken = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(key.runId)
    ? Buffer.from(key.runId.replaceAll('-', ''), 'hex')
    : Buffer.from(key.runId, 'utf8');
  return {
    currentVersionHistoryIndex: 0,
    histories: [{ branchToken, items: historyVersionHistoryItems(events) }],
  };
}

function historyContainsVersionedEvent(
  history: WorkflowVersionHistory,
  eventId: number,
  version: number,
): boolean {
  if (eventId === 0) return BigInt(version) === history.items[0]?.version;
  const item = history.items.find(candidate => BigInt(eventId) <= candidate.eventId);
  return item?.version === BigInt(version);
}

function commonHistoryBoundary(
  left: WorkflowVersionHistory,
  right: WorkflowVersionHistory,
): { eventId: number; version: number } | undefined {
  let boundary: { eventId: bigint; version: bigint } | undefined;
  const sharedItems = Math.min(left.items.length, right.items.length);
  for (let index = 0; index < sharedItems; index += 1) {
    const leftItem = left.items[index]!;
    const rightItem = right.items[index]!;
    if (leftItem.version !== rightItem.version) break;
    boundary = { eventId: leftItem.eventId < rightItem.eventId ? leftItem.eventId : rightItem.eventId,
      version: leftItem.version };
    if (leftItem.eventId !== rightItem.eventId) break;
  }
  if (!boundary || boundary.eventId > BigInt(Number.MAX_SAFE_INTEGER) ||
    boundary.version > BigInt(Number.MAX_SAFE_INTEGER)) return undefined;
  return { eventId: Number(boundary.eventId), version: Number(boundary.version) };
}

function resolveRawHistoryRange(
  versionHistories: WorkflowVersionHistories,
  requested: { startEventId: number; startEventVersion: number; endEventId: number; endEventVersion: number },
): { history: WorkflowVersionHistory; startEventId: number; startEventVersion: number; endEventId: number; endEventVersion: number } {
  const current = versionHistories.histories[versionHistories.currentVersionHistoryIndex];
  if (!current?.items.length) throw new RpcError(status.NOT_FOUND, 'Workflow History has no version history');

  const startUnset = requested.startEventId === 0 || requested.startEventVersion === 0;
  const endUnset = requested.endEventId === 0 || requested.endEventVersion === 0;
  const startFirst = current.items[0]!;
  const startLast = current.items.at(-1)!;
  const startEventId = startUnset ? 0 : requested.startEventId;
  const startEventVersion = startUnset ? Number(startFirst.version) : requested.startEventVersion;
  const endEventId = endUnset ? Number(startLast.eventId + 1n) : requested.endEventId;
  const endEventVersion = endUnset ? Number(startLast.version) : requested.endEventVersion;
  if ([startEventId, startEventVersion, endEventId, endEventVersion].some(value => value < 0)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Raw history event range values must be non-negative');
  }
  if (![startEventId, startEventVersion, endEventId, endEventVersion].every(Number.isSafeInteger)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Raw history event range is outside the supported range');
  }

  let history = current;
  if (!endUnset && !(startLast.eventId + 1n === BigInt(endEventId) && startLast.version === BigInt(endEventVersion))) {
    const candidate = versionHistories.histories.find(item =>
      historyContainsVersionedEvent(item, endEventId, endEventVersion) ||
      historyContainsVersionedEvent(item, endEventId - 1, endEventVersion));
    if (!candidate) throw new RpcError(status.INVALID_ARGUMENT, 'Raw history end boundary is not in a version history');
    history = candidate;
  }

  let effectiveStartEventId = startEventId;
  let effectiveStartEventVersion = startEventVersion;
  if (!historyContainsVersionedEvent(history, startEventId, startEventVersion)) {
    const startHistory = versionHistories.histories.find(item =>
      historyContainsVersionedEvent(item, startEventId, startEventVersion));
    const common = startHistory && commonHistoryBoundary(history, startHistory);
    if (!common) throw new RpcError(status.INVALID_ARGUMENT, 'Raw history start boundary is not on a shared version history');
    effectiveStartEventId = common.eventId;
    effectiveStartEventVersion = common.version;
  }
  if (effectiveStartEventVersion > endEventVersion ||
    (effectiveStartEventVersion === endEventVersion && effectiveStartEventId >= endEventId)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Raw history event range must have an end boundary after its start boundary');
  }
  return {
    history,
    startEventId: effectiveStartEventId,
    startEventVersion: effectiveStartEventVersion,
    endEventId,
    endEventVersion,
  };
}

function eventIsInRange(
  event: ReturnType<typeof decodeHistoryEvent>,
  startEventId: number,
  startEventVersion: number,
  endEventId: number,
  endEventVersion: number,
  afterEventId: number | undefined,
): boolean {
  const id = Number(event.eventId);
  const version = Number(event.version ?? 0);
  if (afterEventId !== undefined && id <= afterEventId) return false;
  if (startEventId > 0 || startEventVersion > 0) {
    if (version < startEventVersion || (version === startEventVersion && id <= startEventId)) return false;
  }
  if (endEventId > 0 || endEventVersion > 0) {
    if (version > endEventVersion || (version === endEventVersion && id >= endEventId)) return false;
  }
  return true;
}

function eventIsAtOrAfterRangeEnd(
  event: ReturnType<typeof decodeHistoryEvent>,
  endEventId: number,
  endEventVersion: number,
): boolean {
  if (endEventId === 0 && endEventVersion === 0) return false;
  const id = Number(event.eventId);
  const version = Number(event.version ?? 0);
  return version > endEventVersion || (version === endEventVersion && id >= endEventId);
}

function eventTimeMilliseconds(event: ReturnType<typeof decodeHistoryEvent>): number {
  return Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
}

type MutableStateHistoryEvent = {
  event: ReturnType<typeof decodeHistoryEvent>;
  eventId: number;
};

function mutableStateEventAttributes(
  event: ReturnType<typeof decodeHistoryEvent>,
  attributeName: string,
): Record<string, any> | undefined {
  return (event as unknown as Record<string, Record<string, any> | undefined>)[attributeName];
}

function isClearedSearchAttributePayload(value: unknown): boolean {
  if (!value || typeof value !== 'object') return false;
  const data = (value as { data?: unknown }).data;
  if (!(data instanceof Uint8Array) || data.byteLength === 0) return false;
  try {
    const decoded = JSON.parse(Buffer.from(data).toString('utf8')) as unknown;
    return decoded === null || (Array.isArray(decoded) && decoded.length === 0);
  } catch {
    return false;
  }
}

function workflowExecutionStatus(record: WorkflowRecord): number {
  switch (record.status) {
    case 'running': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING;
    case 'completed': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED;
    case 'failed': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED;
    case 'canceled': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED;
    case 'terminated': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED;
    case 'continued-as-new': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW;
    case 'timed-out': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT;
    case 'paused': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_PAUSED;
  }
}

export class TemporalAdminService {
  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly clusterInfo: TemporalAdminClusterInfo,
    private readonly operatorService: Pick<TemporalOperatorService,
      'addOrUpdateRemoteCluster' | 'removeRemoteCluster' | 'getRemoteClusterNamespace'>,
    private readonly workflowService: Pick<TemporalWorkflowService,
      'forceDeleteWorkflowExecution' | 'listAdminExecutions' | 'countAdminExecutions' |
      'namespaceCapabilitiesForNamespace' | 'refreshWorkflowTasks' | 'startAdminBatchOperation' |
      'describeTaskQueuePartitionVersionInfo' | 'describeStickyTaskQueuePartitionInfo' |
      'describeWorkerCommandsTaskQueuePartitionInfo'>,
    private readonly matchingClient?: Pick<TemporalMatchingClient,
      'getTaskQueueTasks' | 'getTaskQueueUserDataVersioned' | 'getTaskQueuePartitionOwners' |
      'getTaskQueuePartitionDiagnostics'>,
    private readonly historyShardRouter?: HistoryShardRequestRouter,
  ) {}

  handlers(): UntypedServiceImplementation {
    const operations: Record<string, RpcOperation> = {
      describeHistoryHost: request => this.describeHistoryHost(request),
      deepHealthCheck: () => this.deepHealthCheck(),
      getTaskQueueTasks: request => this.getTaskQueueTasks(request),
      describeTaskQueuePartition: request => this.describeTaskQueuePartition(request),
      getTaskQueueUserData: request => this.getTaskQueueUserData(request),
      listHistoryTasks: request => this.listHistoryTasks(request),
      removeTask: request => this.removeTask(request),
      describeCluster: request => this.describeCluster(request),
      describeMutableState: request => this.describeMutableState(request),
      getShard: request => this.getShard(request),
      getNamespace: request => this.getNamespace(request),
      getSearchAttributes: request => this.getSearchAttributes(request),
      addSearchAttributes: request => this.addSearchAttributes(request),
      removeSearchAttributes: request => this.removeSearchAttributes(request),
      listClusters: request => this.listClusters(request),
      listClusterMembers: request => this.listClusterMembers(request),
      addOrUpdateRemoteCluster: request => this.operatorService.addOrUpdateRemoteCluster(request),
      removeRemoteCluster: request => this.operatorService.removeRemoteCluster(request),
      getRemoteClusterNamespace: (request, _isCancelled, context) =>
        this.operatorService.getRemoteClusterNamespace(request, context),
      deleteWorkflowExecution: request => this.deleteWorkflowExecution(request),
      listExecutions: request => this.listExecutions(request),
      countExecutions: request => this.workflowService.countAdminExecutions(request),
      startAdminBatchOperation: request => this.startAdminBatchOperation(request),
      closeNamespaceRestore: request => this.closeNamespaceRestore(request),
      getWorkflowExecutionRawHistory: request => this.getWorkflowExecutionRawHistory(request, false),
      getWorkflowExecutionRawHistoryV2: request => this.getWorkflowExecutionRawHistory(request, true),
      refreshWorkflowTasks: request => this.workflowService.refreshWorkflowTasks(request),
    };
    const handlers: UntypedServiceImplementation = {};
    for (const name of Object.keys(adminServiceDefinition)) {
      const operation = operations[name];
      if (!operation) throw new Error(`AdminService RPC ${name} has no implementation`);
      handlers[name] = unary(this.historyShardRouter?.route(adminServiceDefinition, name, operation) ?? operation);
    }
    return handlers;
  }

  private async describeHistoryHost(request: ApiRequest<DescribeHistoryHostRequest>): Promise<unknown> {
    const hostAddress = typeof request.hostAddress === 'string' ? request.hostAddress.trim() : '';
    const namespaceName = typeof request.namespace === 'string' ? request.namespace.trim() : '';
    const requestedShardId = optionalSafeInteger(request.shardId, 'shardId');
    const execution = request.workflowExecution;
    const selectorCount = Number(requestedShardId !== 0) + Number(Boolean(namespaceName && execution)) +
      Number(Boolean(hostAddress));
    if (selectorCount !== 1) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'must provide one and only one: shard id or namespace & workflow id or host address');
    }
    if (requestedShardId > this.clusterInfo.historyShardCount) {
      throw new RpcError(status.NOT_FOUND, `History shard ${requestedShardId} was not found`);
    }

    let shardId = requestedShardId;
    if (execution) {
      if (!namespaceName) throw new RpcError(status.INVALID_ARGUMENT, 'namespace is required with workflowExecution');
      const workflowId = requiredString(execution.workflowId, 'workflowExecution.workflowId');
      const namespace = await this.store.getNamespaceByName(namespaceName) ??
        await this.store.getNamespaceById(namespaceName);
      if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName} was not found`);
      const executionShardId = workflowHistoryShardId(namespace.id, workflowId, this.clusterInfo.historyShardCount);
      if (shardId > 0 && shardId !== executionShardId) {
        throw new RpcError(status.INVALID_ARGUMENT, 'shardId does not match workflowExecution');
      }
      shardId = executionShardId;
    }
    if (hostAddress && hostAddress !== this.clusterInfo.historyAddress) {
      throw new RpcError(status.NOT_FOUND, `History host ${hostAddress} was not found`);
    }
    if (shardId > 0 && !await this.store.ownsHistoryShard(shardId)) {
      throw new HistoryShardOwnershipLostError(shardId);
    }

    const shardIds = shardId > 0
      ? [shardId]
      : await this.store.listOwnedHistoryShardIds();
    return {
      shardsNumber: shardIds.length,
      shardIds,
      address: this.clusterInfo.historyAddress,
    };
  }

  private async deepHealthCheck(): Promise<unknown> {
    const healthState = {
      serving: 1,
      notServing: 2,
      internalError: 4,
    } as const;
    let state: number = healthState.serving;
    let message = 'History host owns its assigned History shards';
    try {
      if (!await this.store.hasOwnedHistoryShards()) {
        state = healthState.notServing;
        message = 'History host does not own an active History shard';
      }
    } catch (error) {
      state = healthState.internalError;
      message = error instanceof Error ? error.message : 'History shard ownership could not be checked';
    }
    const host = {
      address: this.clusterInfo.historyAddress,
      state,
      checks: [{
        checkType: 'host_availability',
        state,
        message,
        enforced: true,
      }],
      unenforcedState: state,
    };
    return {
      state,
      services: [{
        service: 'history',
        state,
        hosts: [host],
        message,
        unenforcedState: state,
      }],
      unenforcedState: state,
    };
  }

  private listExecutions(request: ApiRequest<ListExecutionsRequest>): Promise<unknown> {
    const nextPageToken = optionalBytes(request.nextPageToken, 'nextPageToken');
    return this.workflowService.listAdminExecutions({
      namespace: request.namespace,
      query: request.query,
      pageSize: request.pageSize,
      ...(nextPageToken ? { nextPageToken } : {}),
    });
  }

  /**
   * `refresh_tasks_operation` and `delegation_operation` are a oneof. The decoded request reads an
   * unset `delegation_operation` as its enum default 0, so only the member that is actually present
   * (an own property of the decoded message) is passed on.
   */
  private startAdminBatchOperation(request: ApiRequest<StartAdminBatchOperationRequest>): Promise<unknown> {
    const present = (field: 'refreshTasksOperation' | 'delegationOperation'): boolean =>
      Object.prototype.hasOwnProperty.call(request, field) && request[field] !== undefined && request[field] !== null;
    return this.workflowService.startAdminBatchOperation({
      namespace: request.namespace,
      visibilityQuery: request.visibilityQuery,
      jobId: request.jobId,
      reason: request.reason,
      executions: request.executions,
      identity: request.identity,
      allNamespaces: request.allNamespaces,
      ...(present('refreshTasksOperation') ? { refreshTasksOperation: request.refreshTasksOperation } : {}),
      ...(present('delegationOperation') ? { delegationOperation: request.delegationOperation } : {}),
    });
  }

  /**
   * Like Temporal's ForceDeleteWorkflowExecution, a run whose mutable state can no longer be loaded
   * is not an error: the deletion goes ahead and the response carries a warning.
   */
  private async deleteWorkflowExecution(request: ApiRequest<DeleteWorkflowExecutionRequest>): Promise<unknown> {
    const execution = request.execution;
    const runId = typeof execution?.runId === 'string' ? execution.runId : '';
    try {
      return await this.workflowService.forceDeleteWorkflowExecution(request);
    } catch (error) {
      // Without a run ID the current run must be resolved first, and its absence is NOT_FOUND.
      if (!runId || !(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
      // An unknown namespace is NOT_FOUND as well, and stays an error.
      const namespaceName = typeof request.namespace === 'string' ? request.namespace : '';
      if (!namespaceName || !await this.store.getNamespaceByName(namespaceName)) throw error;
      return { warnings: [`Unable to load mutable state. Skipping workflow history deletion. Error: ${error.message}`] };
    }
  }

  private async getTaskQueueTasks(request: ApiRequest<GetTaskQueueTasksRequest>): Promise<unknown> {
    const namespaceName = requiredString(request.namespace, 'namespace');
    const taskQueue = requiredString(request.taskQueue, 'taskQueue');
    const taskQueueType = optionalSafeInteger(request.taskQueueType, 'taskQueueType');
    const queueTypes = temporal.api.enums.v1.TaskQueueType;
    if (taskQueueType !== queueTypes.TASK_QUEUE_TYPE_WORKFLOW &&
      taskQueueType !== queueTypes.TASK_QUEUE_TYPE_ACTIVITY &&
      taskQueueType !== queueTypes.TASK_QUEUE_TYPE_NEXUS) {
      throw new RpcError(status.INVALID_ARGUMENT, `taskQueueType ${taskQueueType} is invalid`);
    }

    const namespace = await this.store.getNamespaceByName(namespaceName)
      ?? await this.store.getNamespaceById(namespaceName);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName} was not found`);

    const minPass = nonNegativeInt64(request.minPass, 'minPass');
    const minTaskId = nonNegativeInt64(request.minTaskId, 'minTaskId');
    const maxTaskId = nonNegativeInt64(request.maxTaskId, 'maxTaskId');
    const subqueue = optionalSafeInteger(request.subqueue, 'subqueue');
    if (subqueue > 2_147_483_647) {
      throw new RpcError(status.INVALID_ARGUMENT, 'subqueue must be a non-negative int32');
    }
    const requestedBatchSize = Number(request.batchSize ?? 0);
    if (!Number.isSafeInteger(requestedBatchSize) || requestedBatchSize < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'batchSize must be a non-negative integer');
    }
    if (requestedBatchSize > maximumTaskQueueTaskPageSize) {
      throw new RpcError(status.INVALID_ARGUMENT, `batchSize must not exceed ${maximumTaskQueueTaskPageSize}`);
    }
    const batchSize = requestedBatchSize || defaultTaskQueueTaskPageSize;
    const requestIdentity = JSON.stringify({
      namespaceId: namespace.id,
      taskQueue,
      taskQueueType,
      minPass,
      minTaskId,
      maxTaskId,
      subqueue,
      batchSize,
    });
    const after = taskQueueTaskCursorFromToken(request.nextPageToken, requestIdentity);
    if (!this.matchingClient) {
      throw new RpcError(status.UNAVAILABLE, 'Matching task queue introspection is unavailable');
    }
    const records = await this.matchingClient.getTaskQueueTasks({
      namespaceId: namespace.id,
      taskQueue,
      taskQueueType,
      subqueue,
      inclusiveMinPass: minPass,
      ...(minTaskId === '0' ? {} : { inclusiveMinTaskId: minTaskId }),
      ...(maxTaskId === '0' ? {} : { exclusiveMaxTaskId: maxTaskId }),
      ...(after ? { afterTaskPass: after.taskPass, afterTaskId: after.taskId } : {}),
      limit: batchSize + 1,
    });
    const hasMore = records.length > batchSize;
    const tasks = records.slice(0, batchSize);
    const lastTask = tasks.at(-1);
    const nextPageToken = hasMore && lastTask
      ? Buffer.from(JSON.stringify({
        version: 1,
        request: requestIdentity,
        taskPass: lastTask.taskPass,
        taskId: lastTask.taskId,
      } satisfies TaskQueueTaskPageCursor))
      : new Uint8Array();

    return {
      tasks: tasks.map(task => ({
        data: {
          namespaceId: task.namespaceId,
          workflowId: task.workflowId,
          runId: task.runId,
          scheduledEventId: String(task.scheduledEventId),
          createTime: timestamp(task.createdAt),
          priority: {
            priorityKey: task.priorityKey,
            fairnessKey: task.fairnessKey,
            fairnessWeight: task.fairnessWeight,
          },
        },
        taskId: task.taskId,
        taskPass: task.taskPass,
      })),
      nextPageToken,
    };
  }

  private async getTaskQueueUserData(request: ApiRequest<GetTaskQueueUserDataRequest>): Promise<unknown> {
    const namespaceName = requiredString(request.namespace, 'namespace');
    const taskQueue = requiredString(request.taskQueue, 'taskQueue');
    const taskQueueType = nonNegativeSafeInteger(request.taskQueueType, 'taskQueueType');
    const queueTypes = temporal.api.enums.v1.TaskQueueType;
    if (taskQueueType !== queueTypes.TASK_QUEUE_TYPE_WORKFLOW &&
      taskQueueType !== queueTypes.TASK_QUEUE_TYPE_ACTIVITY &&
      taskQueueType !== queueTypes.TASK_QUEUE_TYPE_NEXUS) {
      throw new RpcError(status.INVALID_ARGUMENT, `taskQueueType ${taskQueueType} is invalid`);
    }
    const partitionId = optionalSafeInteger(request.partitionId, 'partitionId');
    if (partitionId > 2_147_483_647) {
      throw new RpcError(status.INVALID_ARGUMENT, 'partitionId must be a non-negative int32');
    }

    const namespace = await this.store.getNamespaceByName(namespaceName)
      ?? await this.store.getNamespaceById(namespaceName);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName} was not found`);
    if (!this.matchingClient) {
      throw new RpcError(status.UNAVAILABLE, 'Matching task queue user data is unavailable');
    }
    const owners = await this.matchingClient.getTaskQueuePartitionOwners(namespace.id, taskQueue, taskQueueType);
    if (owners.length === 0) {
      throw new RpcError(status.UNAVAILABLE, 'Matching task queue partitions are unavailable');
    }
    if (partitionId >= owners.length) {
      throw new RpcError(status.INVALID_ARGUMENT, `partitionId ${partitionId} is outside the task queue partition range`);
    }
    const versioned = await this.matchingClient.getTaskQueueUserDataVersioned(
      namespace.id, taskQueue, taskQueueType, partitionId,
    );
    if (!versioned) return { version: '0' };
    const userData = taskQueueTypeUserData(versioned.data, taskQueueType);
    return {
      ...(userData ? { userData } : {}),
      version: String(versioned.version),
    };
  }

  private async describeTaskQueuePartition(request: ApiRequest<DescribeTaskQueuePartitionRequest>): Promise<unknown> {
    const namespaceName = requiredString(request.namespace, 'namespace');
    const partition = request.taskQueuePartition;
    const taskQueue = requiredString(partition?.taskQueue, 'taskQueuePartition.taskQueue');
    const taskQueueType = nonNegativeSafeInteger(partition?.taskQueueType, 'taskQueuePartition.taskQueueType');
    const queueTypes = temporal.api.enums.v1.TaskQueueType;
    if (taskQueueType !== queueTypes.TASK_QUEUE_TYPE_WORKFLOW &&
      taskQueueType !== queueTypes.TASK_QUEUE_TYPE_ACTIVITY &&
      taskQueueType !== queueTypes.TASK_QUEUE_TYPE_NEXUS) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueuePartition.taskQueueType is invalid');
    }
    const partitionIdFields = ['normalPartitionId', 'stickyName', 'workerCommands'];
    const selectedPartitionId = partitionIdFields.filter(field =>
      Object.prototype.hasOwnProperty.call(partition ?? {}, field));
    if (selectedPartitionId.length > 1) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueuePartition.partitionId must select only one partition kind');
    }
    const stickyNameSelected = Object.prototype.hasOwnProperty.call(partition ?? {}, 'stickyName');
    const workerCommandsSelected = Object.prototype.hasOwnProperty.call(partition ?? {}, 'workerCommands');
    if (workerCommandsSelected && taskQueueType !== queueTypes.TASK_QUEUE_TYPE_NEXUS) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Worker-command task queue partitions require NEXUS task queue type');
    }
    const stickyName = stickyNameSelected
      ? requiredString(partition?.stickyName, 'taskQueuePartition.stickyName')
      : undefined;
    if (stickyNameSelected && taskQueueType !== queueTypes.TASK_QUEUE_TYPE_WORKFLOW) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Sticky task queue partitions require WORKFLOW task queue type');
    }
    const namespace = await this.store.getNamespaceByName(namespaceName)
      ?? await this.store.getNamespaceById(namespaceName);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName} was not found`);
    if (stickyName !== undefined) {
      const now = Date.now();
      const pollers = await this.store.listTaskQueuePollers(
        namespace.id, stickyName, taskQueueType, now - matchingTaskPollerHistoryMs,
      );
      const versionsInfoInternal = await this.workflowService.describeStickyTaskQueuePartitionInfo(
        namespace.id, stickyName, pollers,
      );
      return { versionsInfoInternal, scaleInfo: { read: 1, write: 1 } };
    }
    if (workerCommandsSelected) {
      if (!this.matchingClient) {
        throw new RpcError(status.UNAVAILABLE, 'Matching worker-command diagnostics are unavailable');
      }
      const stats = await this.matchingClient.getTaskQueuePartitionDiagnostics(
        namespace.id, taskQueue, taskQueueType, 0, true,
      );
      const versionsInfoInternal = this.workflowService.describeWorkerCommandsTaskQueuePartitionInfo(
        stats.pollers,
        stats,
      );
      return { versionsInfoInternal, scaleInfo: { read: 1, write: 1 } };
    }
    const partitionId = optionalSafeInteger(partition?.normalPartitionId, 'taskQueuePartition.normalPartitionId');
    if (partitionId > 2_147_483_647) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueuePartition.normalPartitionId must be a non-negative int32');
    }
    // An unset message field decodes as null.
    const selection = request.buildIds ?? undefined;
    const includeUnversioned = selection === undefined || selection.unversioned === true;
    if (!this.matchingClient) {
      throw new RpcError(status.UNAVAILABLE, 'Matching task queue partition diagnostics are unavailable');
    }
    const owners = await this.matchingClient.getTaskQueuePartitionOwners(namespace.id, taskQueue, taskQueueType);
    if (partitionId >= owners.length) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `partitionId ${partitionId} is outside the task queue partition range`);
    }
    const stats = await this.matchingClient.getTaskQueuePartitionDiagnostics(
      namespace.id, taskQueue, taskQueueType, partitionId,
    );
    const now = Date.now();
    const queuePollers = await this.store.listTaskQueuePollers(
      namespace.id, taskQueue, taskQueueType, now - matchingTaskPollerHistoryMs,
    );
    const partitionPollerKeys = new Set(stats.pollers.map(poller => JSON.stringify([
      poller.identity, poller.workerInstanceKey,
    ])));
    const partitionPollers = queuePollers.filter(poller => partitionPollerKeys.has(JSON.stringify([
      poller.identity, poller.workerInstanceKey,
    ])));
    const versionsInfoInternal = await this.workflowService.describeTaskQueuePartitionVersionInfo(
      namespace.id,
      namespace.name,
      taskQueue,
      taskQueueType,
      partitionId,
      selection ?? { unversioned: true },
      partitionPollers,
    );
    if (includeUnversioned) {
      const seconds = Math.floor(stats.approximateBacklogAgeMs / 1_000);
      const unversioned = versionsInfoInternal[''] as Record<string, any> | undefined;
      const physicalTaskQueueInfo = unversioned?.physicalTaskQueueInfo as Record<string, any> | undefined ?? {};
      const taskQueueStats = physicalTaskQueueInfo.taskQueueStats as Record<string, unknown> | undefined;
      versionsInfoInternal[''] = {
        physicalTaskQueueInfo: {
          ...physicalTaskQueueInfo,
          taskQueueStats: {
            ...taskQueueStats,
            approximateBacklogCount: stats.approximateBacklogCount,
            approximateBacklogAge: {
              seconds,
              nanos: (stats.approximateBacklogAgeMs - seconds * 1_000) * 1_000_000,
            },
          },
        },
      };
    }
    return {
      versionsInfoInternal,
      scaleInfo: { read: owners.length, write: owners.length },
    };
  }

  private async closeNamespaceRestore(request: ApiRequest<CloseNamespaceRestoreRequest>): Promise<unknown> {
    const namespaceId = requiredString(request.namespaceId, 'namespaceId');
    const restoreId = requiredString(request.restoreId, 'restoreId');
    const requestedState = nonNegativeSafeInteger(request.state, 'state');
    const restoreStates = temporal.api.enums.v1.NamespaceRestoreState;
    const runningState = restoreStates.NAMESPACE_RESTORE_STATE_RUNNING;
    const completedState = restoreStates.NAMESPACE_RESTORE_STATE_COMPLETED;
    const failedState = restoreStates.NAMESPACE_RESTORE_STATE_FAILED;
    if (requestedState !== completedState && requestedState !== failedState) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'A restore can only be closed as NAMESPACE_RESTORE_STATE_COMPLETED or NAMESPACE_RESTORE_STATE_FAILED.');
    }

    const namespace = await this.store.getNamespaceById(namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const restore = await this.store.getNamespaceRestore(namespaceId);
      if (!restore || restore.runId !== restoreId) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Restore ${restoreId} is not the current restore of namespace ${namespace.name}.`);
      }
      if (restore.state === requestedState) return {};
      if (restore.state !== runningState) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Restore ${restoreId} of namespace ${namespace.name} is already in state ${restore.state}.`);
      }
      if (namespace.isGlobalNamespace && namespace.replicationConfig.activeClusterName !== this.clusterInfo.clusterName) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Namespace ${namespace.name} is active on cluster ${namespace.replicationConfig.activeClusterName}`);
      }

      const closedRestore = { ...restore, state: requestedState, closeTime: Date.now() };
      delete closedRestore.executionCursor;
      delete closedRestore.chasmArchetypeIds;
      delete closedRestore.chasmArchetypeIndex;
      delete closedRestore.chasmExecutionOffset;
      delete closedRestore.chasmExecutionCursor;
      if (await this.store.updateNamespaceRestore(namespaceId, restoreId, closedRestore)) return {};
    }

    throw new RpcError(status.ABORTED, `Restore ${restoreId} changed while it was being closed`);
  }

  private async listHistoryTasks(request: ApiRequest<ListHistoryTasksRequest>): Promise<unknown> {
    const shardId = optionalSafeInteger(request.shardId, 'shardId');
    if (shardId === 0) throw new RpcError(status.INVALID_ARGUMENT, 'shardId must be positive');
    if (shardId > this.clusterInfo.historyShardCount) {
      throw new RpcError(status.NOT_FOUND, `History shard ${shardId} was not found`);
    }
    if (!await this.store.ownsHistoryShard(shardId)) {
      throw new HistoryShardOwnershipLostError(shardId);
    }

    const category = nonNegativeSafeInteger(request.category, 'category');
    const taskCategory = historyTaskCategories[category];
    if (!taskCategory || category === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, `History task category ${category} is invalid`);
    }
    if (request.taskRange === undefined || request.taskRange === null) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Task range is not set');
    }
    if (typeof request.taskRange !== 'object' || Array.isArray(request.taskRange)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskRange must be an object');
    }
    const taskRange = request.taskRange;
    const inclusiveMin = historyTaskRangeKey(taskRange.inclusiveMinTaskKey, 'taskRange.inclusiveMinTaskKey');
    const exclusiveMax = historyTaskRangeKey(taskRange.exclusiveMaxTaskKey, 'taskRange.exclusiveMaxTaskKey');
    const requestIdentity = JSON.stringify({
      shardId,
      category,
      inclusiveMin: inclusiveMin ?? null,
      exclusiveMax: exclusiveMax ?? null,
    });
    const after = historyTaskCursorFromToken(request.nextPageToken, requestIdentity, taskCategory.useFireTime);

    const requestedBatchSize = Number(request.batchSize ?? 0);
    if (!Number.isSafeInteger(requestedBatchSize) || requestedBatchSize < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'batchSize must be a non-negative integer');
    }
    if (requestedBatchSize > maximumHistoryTaskPageSize) {
      throw new RpcError(status.INVALID_ARGUMENT, `batchSize must not exceed ${maximumHistoryTaskPageSize}`);
    }
    const batchSize = requestedBatchSize || defaultHistoryTaskPageSize;
    const query: HistoryTaskQuery = {
      shardId,
      taskKinds: taskCategory.taskKinds,
      useFireTime: taskCategory.useFireTime,
      ...(inclusiveMin ? { inclusiveMin } : {}),
      ...(exclusiveMax ? { exclusiveMax } : {}),
      ...(after ? { after } : {}),
      limit: batchSize + 1,
    };
    const records = await this.store.listHistoryTasks(query);
    const hasMore = records.length > batchSize;
    const tasks = records.slice(0, batchSize);
    const lastTask = tasks.at(-1);
    const nextPageToken = hasMore && lastTask
      ? Buffer.from(JSON.stringify({
        version: 1,
        request: requestIdentity,
        taskId: lastTask.taskId,
        ...(taskCategory.useFireTime ? { fireTime: lastTask.fireTime } : {}),
      } satisfies HistoryTaskPageCursor))
      : new Uint8Array();

    return {
      tasks: tasks.map(task => ({
        namespaceId: task.namespaceId,
        workflowId: task.workflowId,
        runId: task.runId,
        taskId: task.taskId,
        taskType: historyTaskType(task),
        ...(taskCategory.useFireTime ? { fireTime: timestamp(task.fireTime) } : {}),
        version: task.version,
      })),
      nextPageToken,
    };
  }

  private async removeTask(request: ApiRequest<RemoveTaskRequest>): Promise<unknown> {
    const shardId = optionalSafeInteger(request.shardId, 'shardId');
    if (shardId === 0) throw new RpcError(status.INVALID_ARGUMENT, 'shardId must be positive');
    if (shardId > this.clusterInfo.historyShardCount) {
      throw new RpcError(status.NOT_FOUND, `History shard ${shardId} was not found`);
    }
    const category = nonNegativeSafeInteger(request.category, 'category');
    const taskCategory = historyTaskCategories[category];
    if (!taskCategory || category === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, `History task category ${category} is invalid`);
    }
    if (!await this.store.ownsHistoryShard(shardId)) {
      throw new HistoryShardOwnershipLostError(shardId);
    }
    const taskId = nonNegativeInt64(request.taskId, 'taskId');
    const fireTime = taskKeyTimestamp(request.visibilityTime, 'visibilityTime');
    await this.store.removeHistoryTask({
      shardId,
      taskKinds: taskCategory.taskKinds,
      taskId,
      ...(taskCategory.useFireTime ? { fireTime: fireTime ?? 0 } : {}),
    });
    return {};
  }

  private async describeCluster(request: ApiRequest<DescribeClusterRequest>): Promise<unknown> {
    const requestedClusterName = String(request.clusterName ?? '');
    if (requestedClusterName && requestedClusterName !== this.clusterInfo.clusterName) {
      throw new RpcError(status.NOT_FOUND, `Cluster ${requestedClusterName} was not found`);
    }
    const members = await this.store.listActiveClusterServiceMembers(Date.now());
    const reachableMembers: string[] = [];
    const seenReachableMembers = new Set<string>();
    const ringIdentities: Record<ClusterServiceRole, string[]> = {
      frontend: [],
      history: [],
      matching: [],
      worker: [],
    };
    let currentMember: typeof members[number] | undefined;
    for (const member of members) {
      const identity = clusterServiceMemberIdentity(member);
      if (!seenReachableMembers.has(identity)) {
        seenReachableMembers.add(identity);
        reachableMembers.push(identity);
      }
      ringIdentities[member.role].push(identity);
      if (!currentMember && member.hostId === this.clusterInfo.currentMemberHostId) currentMember = member;
    }
    const currentMemberIdentity = currentMember
      ? clusterServiceMemberIdentity(currentMember)
      : this.clusterInfo.currentMemberIdentity;
    if (currentMemberIdentity && !seenReachableMembers.has(currentMemberIdentity)) {
      seenReachableMembers.add(currentMemberIdentity);
      reachableMembers.push(currentMemberIdentity);
    }
    const rings = clusterMemberRoles.map(role => {
      const identities = ringIdentities[role];
      if (role === 'history' && currentMemberIdentity && !identities.includes(currentMemberIdentity)) {
        identities.push(currentMemberIdentity);
      }
      return {
        role,
        memberCount: identities.length,
        members: identities.map(identity => ({ identity })),
      };
    });
    return {
      supportedClients: { ...supportedTemporalClients },
      serverVersion: temporalServerVersion,
      ...(this.clusterInfo.versionInfo ? { versionInfo: this.clusterInfo.versionInfo } : {}),
      membershipInfo: {
        ...(currentMemberIdentity ? { currentHost: { identity: currentMemberIdentity } } : {}),
        reachableMembers,
        rings,
      },
      clusterId: this.clusterInfo.clusterId,
      clusterName: this.clusterInfo.clusterName,
      historyShardCount: this.clusterInfo.historyShardCount,
      persistenceStore: this.clusterInfo.persistenceStore,
      visibilityStore: this.clusterInfo.visibilityStore,
      initialFailoverVersion: this.clusterInfo.initialFailoverVersion,
      failoverVersionIncrement: this.clusterInfo.failoverVersionIncrement,
      isGlobalNamespaceEnabled: true,
      tags: {},
      httpAddress: this.clusterInfo.httpAddress,
    };
  }

  private async listClusterMembers(request: ApiRequest<ListClusterMembersRequest>): Promise<unknown> {
    const members = await this.store.listActiveClusterServiceMembers(Date.now());
    const roleValue = Number(request.role ?? 0);
    if (!Number.isSafeInteger(roleValue) || roleValue < 0 || roleValue > 4) {
      throw new RpcError(status.INVALID_ARGUMENT, 'role is not a valid cluster member role');
    }
    const hostId = typeof request.hostId === 'string' ? request.hostId.trim() : '';
    if (hostId && !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(hostId)) {
      throw new RpcError(status.INVALID_ARGUMENT, `host ID ${JSON.stringify(hostId)} is not a valid UUID`);
    }
    const rpcAddress = typeof request.rpcAddress === 'string' ? request.rpcAddress.trim() : '';
    const lastHeartbeatWithinDuration = validateNonNegativeProtobufDuration(request.lastHeartbeatWithin, 'lastHeartbeatWithin');
    const lastHeartbeatWithin = durationMilliseconds(lastHeartbeatWithinDuration);
    const sessionStartedAfter = taskKeyTimestamp(request.sessionStartedAfterTime, 'sessionStartedAfterTime');
    const now = Date.now();
    const pageSize = boundedPageSize(request.pageSize);
    const nextPageToken = request.nextPageToken as Uint8Array | undefined;
    const requestIdentity = JSON.stringify([
      'ListClusterMembers', hostId.toLowerCase(), rpcAddress, roleValue,
      lastHeartbeatWithin, sessionStartedAfter ?? null,
    ]);
    const offset = decodeOffsetPageToken(nextPageToken, requestIdentity);
    const page: typeof members = [];
    let matchingCount = 0;
    for (const member of members) {
      if ((hostId && member.hostId.toLowerCase() !== hostId.toLowerCase()) ||
        (rpcAddress && member.rpcAddress !== rpcAddress) ||
        (roleValue && clusterMemberRoleValues[member.role] !== roleValue) ||
        (lastHeartbeatWithin > 0 && member.lastHeartbeatAt < now - lastHeartbeatWithin) ||
        (sessionStartedAfter !== undefined && member.sessionStartedAt <= sessionStartedAfter)) continue;
      if (matchingCount >= offset && page.length < pageSize) page.push(member);
      matchingCount++;
    }
    if (offset > matchingCount) throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    const nextOffset = offset + page.length;
    return {
      activeMembers: page.map(member => ({
        role: clusterMemberRoleValues[member.role],
        hostId: member.hostId,
        rpcAddress: member.rpcAddress,
        rpcPort: member.rpcPort,
        sessionStartTime: timestamp(member.sessionStartedAt),
        lastHeartbitTime: timestamp(member.lastHeartbeatAt),
        recordExpiryTime: timestamp(member.leaseUntil),
      })),
      nextPageToken: nextOffset < matchingCount ? encodeOffsetPageToken(nextOffset, requestIdentity) : new Uint8Array(),
    };
  }

  private async listClusters(request: ApiRequest<ListClustersRequest>): Promise<unknown> {
    const pageSize = boundedPageSize(request.pageSize);
    const nextPageToken = request.nextPageToken as Uint8Array | undefined;
    const requestIdentity = JSON.stringify(['AdminListClusters']);
    const offset = decodeOffsetPageToken(nextPageToken, requestIdentity);
    const localCluster = {
      clusterName: this.clusterInfo.clusterName,
      clusterId: this.clusterInfo.clusterId,
      historyShardCount: this.clusterInfo.historyShardCount,
      clusterAddress: this.clusterInfo.clusterAddress,
      httpAddress: this.clusterInfo.httpAddress,
      ...(this.clusterInfo.versionInfo ? { versionInfo: this.clusterInfo.versionInfo } : {}),
      initialFailoverVersion: this.clusterInfo.initialFailoverVersion,
      failoverVersionIncrement: this.clusterInfo.failoverVersionIncrement,
      isGlobalNamespaceEnabled: true,
      isConnectionEnabled: true,
      isReplicationEnabled: true,
    };
    const remoteCount = await this.store.countRemoteClusters();
    const total = remoteCount + 1;
    if (offset > total) throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    const clusters: Array<Record<string, unknown>> = [];
    if (offset === 0) clusters.push(localCluster);
    const remoteOffset = Math.max(0, offset - 1);
    const remainingPageSize = pageSize - clusters.length;
    if (remainingPageSize > 0 && remoteOffset < remoteCount) {
      clusters.push(...(await this.store.listRemoteClusters(remainingPageSize, remoteOffset)).map(cluster => ({
        clusterName: cluster.clusterName,
        clusterId: cluster.clusterId,
        historyShardCount: cluster.historyShardCount,
        clusterAddress: cluster.frontendAddress,
        httpAddress: cluster.frontendHttpAddress,
        initialFailoverVersion: cluster.initialFailoverVersion,
        failoverVersionIncrement: cluster.failoverVersionIncrement,
        isGlobalNamespaceEnabled: true,
        isConnectionEnabled: cluster.connectionEnabled,
        isReplicationEnabled: cluster.replicationEnabled,
      })));
    }
    const nextOffset = offset + clusters.length;
    return {
      clusters,
      nextPageToken: nextOffset < total ? encodeOffsetPageToken(nextOffset, requestIdentity) : new Uint8Array(),
    };
  }

  private async getShard(request: ApiRequest<GetShardRequest>): Promise<unknown> {
    const shardId = Number(request.shardId ?? 0);
    if (!Number.isSafeInteger(shardId) || shardId < 1) {
      throw new RpcError(status.INVALID_ARGUMENT, 'shardId must be a positive safe integer');
    }
    if (shardId > this.clusterInfo.historyShardCount) {
      throw new RpcError(status.NOT_FOUND, `History shard ${shardId} was not found`);
    }
    const shardInfo = await this.store.getHistoryShardInfo(shardId);
    if (!shardInfo) throw new RpcError(status.NOT_FOUND, `History shard ${shardId} was not found`);
    return {
      shardInfo: {
        shardId: shardInfo.shardId,
        rangeId: shardInfo.rangeId,
        owner: shardInfo.ownerId,
      },
    };
  }

  private async getNamespace(request: ApiRequest<GetNamespaceRequest>): Promise<unknown> {
    const namespaceName = typeof request.namespace === 'string' ? request.namespace.trim() : '';
    const namespaceId = typeof request.id === 'string' ? request.id.trim() : '';
    if (Boolean(namespaceName) === Boolean(namespaceId)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Exactly one of namespace or id is required');
    }
    const namespace = namespaceName
      ? await this.store.getNamespaceByName(namespaceName)
      : await this.store.getNamespaceById(namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName || namespaceId} was not found`);
    const restore = await this.store.getNamespaceRestore(namespace.id);
    return {
      info: {
        id: namespace.id,
        name: namespace.name,
        description: namespace.description,
        ownerEmail: namespace.ownerEmail,
        state: namespace.state,
        data: namespace.data,
        capabilities: this.workflowService.namespaceCapabilitiesForNamespace(namespace.name),
        supportsSchedules: true,
      },
      config: {
        workflowExecutionRetentionTtl: { seconds: namespace.retentionSeconds, nanos: 0 },
        customSearchAttributeAliases: namespace.customSearchAttributeAliases ?? {},
      },
      replicationConfig: namespace.replicationConfig,
      configVersion: namespace.configVersion,
      failoverVersion: namespace.failoverVersion,
      failoverHistory: namespace.failoverHistory.map(entry => ({
        failoverTime: timestamp(entry.failoverTime),
        failoverVersion: entry.failoverVersion,
      })),
      isGlobalNamespace: namespace.isGlobalNamespace,
      ...(restore ? {
        restoreInfo: {
          restoreId: restore.runId,
          hostCluster: restore.hostCluster,
          state: restore.state,
          startTime: timestamp(restore.startTime),
          ...(restore.closeTime === null ? {} : { closeTime: timestamp(restore.closeTime) }),
        },
      } : {}),
      repairScope: { refusalReason: 'Namespace repair is unavailable on this cluster' },
    };
  }

  private async getSearchAttributes(request: ApiRequest<GetSearchAttributesRequest>): Promise<unknown> {
    const namespaceName = requiredString(request.namespace, 'namespace');
    return {
      customAttributes: await getCustomSearchAttributes(this.store, namespaceName),
      systemAttributes: systemSearchAttributes,
      mapping: {},
    };
  }

  private async addSearchAttributes(request: ApiRequest<AddSearchAttributesRequest>): Promise<unknown> {
    await addNamespaceSearchAttributes(this.store, request.namespace, request.searchAttributes);
    return {};
  }

  private async removeSearchAttributes(request: ApiRequest<RemoveSearchAttributesRequest>): Promise<unknown> {
    await removeNamespaceSearchAttributes(this.store, request.namespace, request.searchAttributes);
    return {};
  }

  private async describeMutableState(request: ApiRequest<DescribeMutableStateRequest>): Promise<unknown> {
    const namespaceName = requiredString(request.namespace, 'namespace');
    const execution = request.execution;
    if (!execution) throw new RpcError(status.INVALID_ARGUMENT, 'execution is required');
    const workflowId = requiredString(execution.workflowId, 'execution.workflowId');
    const namespace = await this.store.getNamespaceByName(namespaceName) ??
      await this.store.getNamespaceById(namespaceName);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName} was not found`);

    const runId = typeof execution.runId === 'string' ? execution.runId : '';
    let workflow = runId
      ? await this.store.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.store.getCurrentWorkflow(namespace.id, workflowId);
    let archived: Awaited<ReturnType<NativeAsyncEventStore['getArchivedWorkflow']>> | undefined;
    if (!workflow) {
      archived = runId
        ? await this.store.getArchivedWorkflow({ namespaceId: namespace.id, workflowId, runId }, false)
        : (await this.store.listArchivedWorkflows(namespace.id, { workflowId }, 1, 0))[0];
      workflow = archived?.workflow;
    }
    if (!workflow) {
      throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId}/${runId} was not found`);
    }
    const key = { namespaceId: namespace.id, workflowId, runId: workflow.runId };
    const state = await this.projectMutableState(workflow, this.iterateHistoryPages(key, Boolean(archived)));
    return {
      ...(workflow.historyShardId === undefined ? {} : { shardId: String(workflow.historyShardId) }),
      historyAddr: this.clusterInfo.historyAddress,
      databaseMutableState: state,
    };
  }

  private async *iterateHistoryPages(
    key: { namespaceId: string; workflowId: string; runId: string },
    archivedOnly: boolean,
  ): AsyncGenerator<Uint8Array> {
    const pageSize = 1_000;
    let afterEventId = 0;
    let archived = archivedOnly;
    for (;;) {
      const page = await this.store.listHistoryPage(key, afterEventId, pageSize, archived);
      if (page.length === 0 && !archived && await this.store.getArchivedWorkflow(key, false)) {
        archived = true;
        continue;
      }
      if (page.length === 0) return;
      afterEventId = historyEventId(page[page.length - 1]!);
      for (const event of page) yield event;
      if (page.length < pageSize) return;
    }
  }

  private async projectMutableState(
    workflow: WorkflowRecord,
    history: AsyncIterable<Uint8Array>,
  ): Promise<Record<string, unknown>> {
    const key = { namespaceId: workflow.namespaceId, workflowId: workflow.workflowId, runId: workflow.runId };
    let startedEvent: MutableStateHistoryEvent | undefined;
    let started: Record<string, any> | undefined;
    let latestEvent: ReturnType<typeof decodeHistoryEvent> | undefined;
    const activityInfos = new Map<number, Record<string, unknown>>();
    const timerInfos = new Map<string, Record<string, unknown>>();
    const childExecutionInfos = new Map<number, Record<string, unknown>>();
    const requestCancelInfos = new Map<number, Record<string, unknown>>();
    const signalInfos = new Map<number, Record<string, unknown>>();
    const signalRequestedIds = new Set<string>();
    let cancelRequested = false;
    let cancelRequestId = '';
    let latestWorkflowTaskScheduled: MutableStateHistoryEvent | undefined;
    let latestWorkflowTaskStarted: MutableStateHistoryEvent | undefined;
    let latestWorkflowTaskCompleted: MutableStateHistoryEvent | undefined;
    let workflowSignalCount = 0;
    let workflowUpdateAcceptedCount = 0;
    const indexedSearchAttributes: Record<string, unknown> = {};
    const applySearchAttributeFields = (fields: Record<string, unknown> | undefined): void => {
      for (const [name, value] of Object.entries(fields ?? {})) {
        if (isClearedSearchAttributePayload(value)) delete indexedSearchAttributes[name];
        else indexedSearchAttributes[name] = value;
      }
    };
    const memo: Record<string, unknown> = {};

    for await (const data of history) {
      const event = decodeHistoryEvent(data);
      const eventId = Number(event.eventId);
      const eventType = Number(event.eventType);
      const attributes = (attributeName: string): Record<string, any> | undefined =>
        mutableStateEventAttributes(event, attributeName);
      latestEvent = event;
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) latestWorkflowTaskScheduled = { event, eventId };
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) latestWorkflowTaskStarted = { event, eventId };
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) latestWorkflowTaskCompleted = { event, eventId };
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
        startedEvent = { event, eventId };
        started = attributes('workflowExecutionStartedEventAttributes');
        applySearchAttributeFields(started?.searchAttributes?.indexedFields);
        Object.assign(memo, started?.memo?.fields ?? {});
      }
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) workflowSignalCount++;
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) workflowUpdateAcceptedCount++;

      if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        const attrs = attributes('activityTaskScheduledEventAttributes') ?? {};
        activityInfos.set(eventId, {
          activityId: attrs.activityId ?? '',
          activityType: attrs.activityType,
          scheduleToStartTimeout: attrs.scheduleToStartTimeout,
          scheduleToCloseTimeout: attrs.scheduleToCloseTimeout,
          startToCloseTimeout: attrs.startToCloseTimeout,
          heartbeatTimeout: attrs.heartbeatTimeout,
          scheduledEventId: eventId,
          taskQueue: attrs.taskQueue?.name ?? workflow.taskQueue,
          attempt: 1,
        });
      } else if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
        const attrs = attributes('activityTaskStartedEventAttributes') ?? {};
        const scheduledEventId = Number(attrs.scheduledEventId ?? 0);
        const activity = activityInfos.get(scheduledEventId);
        if (activity) {
          activity.startedEventId = eventId;
          activity.startedTime = event.eventTime;
          activity.requestId = attrs.requestId ?? '';
          activity.startedIdentity = attrs.identity ?? '';
          activity.attempt = Number(attrs.attempt ?? activity.attempt ?? 1);
        }
      } else if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED) {
        const attrs = attributes('activityTaskCancelRequestedEventAttributes') ?? {};
        const activity = activityInfos.get(Number(attrs.scheduledEventId ?? 0));
        if (activity) activity.cancelRequested = true;
      } else if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) {
        const attributeName = eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
          ? 'activityTaskCompletedEventAttributes' : 'activityTaskCanceledEventAttributes';
        const attrs = attributes(attributeName) ?? {};
        activityInfos.delete(Number(attrs.scheduledEventId ?? 0));
      }

      if (eventType === EventType.EVENT_TYPE_TIMER_STARTED) {
        const attrs = attributes('timerStartedEventAttributes') ?? {};
        const timerId = String(attrs.timerId ?? '');
        const expiryTime = timestamp(eventTimeMilliseconds(event) + durationMilliseconds(attrs.startToFireTimeout));
        timerInfos.set(timerId, { startedEventId: eventId, timerId, expiryTime });
      } else if (eventType === EventType.EVENT_TYPE_TIMER_FIRED || eventType === EventType.EVENT_TYPE_TIMER_CANCELED) {
        const attrs = attributes(eventType === EventType.EVENT_TYPE_TIMER_FIRED
          ? 'timerFiredEventAttributes' : 'timerCanceledEventAttributes') ?? {};
        const startedEventId = Number(attrs.startedEventId ?? 0);
        for (const [timerId, timer] of timerInfos) {
          if (Number(timer.startedEventId) === startedEventId) timerInfos.delete(timerId);
        }
      }

      if (eventType === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED) {
        const attrs = attributes('startChildWorkflowExecutionInitiatedEventAttributes') ?? {};
        childExecutionInfos.set(eventId, {
          initiatedEventId: eventId,
          startedWorkflowId: attrs.workflowId ?? '',
          namespace: attrs.namespace ?? '',
          namespaceId: attrs.namespaceId ?? workflow.namespaceId,
          workflowTypeName: attrs.workflowType?.name ?? '',
          parentClosePolicy: attrs.parentClosePolicy ?? 0,
        });
      } else if (eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) {
        const attrs = attributes('childWorkflowExecutionStartedEventAttributes') ?? {};
        const initiatedEventId = Number(attrs.initiatedEventId ?? 0);
        const child = childExecutionInfos.get(initiatedEventId);
        if (child) {
          child.startedEventId = eventId;
          child.startedWorkflowId = attrs.workflowExecution?.workflowId ?? child.startedWorkflowId;
          child.startedRunId = attrs.workflowExecution?.runId ?? '';
        }
      } else if (eventType === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED) {
        const attrs = attributes('startChildWorkflowExecutionFailedEventAttributes') ?? {};
        childExecutionInfos.delete(Number(attrs.initiatedEventId ?? 0));
      } else if (eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED ||
        eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED ||
        eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED ||
        eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED ||
        eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT) {
        const attrs = attributes(eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED
          ? 'childWorkflowExecutionCompletedEventAttributes'
          : eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED
            ? 'childWorkflowExecutionFailedEventAttributes'
            : eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED
              ? 'childWorkflowExecutionCanceledEventAttributes'
              : eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED
                ? 'childWorkflowExecutionTerminatedEventAttributes' : 'childWorkflowExecutionTimedOutEventAttributes') ?? {};
        childExecutionInfos.delete(Number(attrs.initiatedEventId ?? 0));
      }

      if (eventType === EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED) {
        requestCancelInfos.set(eventId, { initiatedEventId: eventId });
      } else if (eventType === EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED ||
        eventType === EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED) {
        const attrs = attributes(eventType === EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED
          ? 'requestCancelExternalWorkflowExecutionFailedEventAttributes'
          : 'externalWorkflowExecutionCancelRequestedEventAttributes') ?? {};
        requestCancelInfos.delete(Number(attrs.initiatedEventId ?? 0));
      }

      if (eventType === EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED) {
        signalInfos.set(eventId, { initiatedEventId: eventId });
      } else if (eventType === EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED ||
        eventType === EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED) {
        const attrs = attributes(eventType === EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED
          ? 'signalExternalWorkflowExecutionFailedEventAttributes' : 'externalWorkflowExecutionSignaledEventAttributes') ?? {};
        signalInfos.delete(Number(attrs.initiatedEventId ?? 0));
      }

      if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) {
        const attrs = attributes('workflowExecutionCancelRequestedEventAttributes') ?? {};
        cancelRequested = true;
        cancelRequestId = String(attrs.requestId ?? '');
      }
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) {
        const requestId = String(attributes('workflowExecutionSignaledEventAttributes')?.requestId ?? '');
        if (requestId) signalRequestedIds.add(requestId);
      }
      if (eventType === EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES) {
        const attrs = attributes('upsertWorkflowSearchAttributesEventAttributes');
        applySearchAttributeFields(attrs?.searchAttributes?.indexedFields);
      }
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED) {
        const upsertedFields = attributes('workflowPropertiesModifiedEventAttributes')?.upsertedMemo?.fields;
        for (const [name, value] of Object.entries((upsertedFields ?? {}) as Record<string, unknown>)) {
          const encoded = value
            ? temporal.api.common.v1.Payload.encode(value as Record<string, unknown>).finish()
            : new Uint8Array();
          if (encoded.length === 0) delete memo[name];
          else memo[name] = value;
        }
      }
    }

    const activityEntries = [...activityInfos.entries()];
    const pendingActivities: Array<readonly [number, Record<string, unknown>] | undefined> = [];
    for (let offset = 0; offset < activityEntries.length; offset += mutableStateActivityLookupConcurrency) {
      const batch = activityEntries.slice(offset, offset + mutableStateActivityLookupConcurrency);
      pendingActivities.push(...await Promise.all(batch.map(async ([scheduledEventId, activity]) => {
        const taskState = await this.store.getTaskState(key, scheduledEventId, 'activity');
        if (!taskState || taskState.state === 'completed') return undefined;
        return [scheduledEventId, { ...activity, attempt: taskState.attempt }] as const;
      })));
    }
    const activeActivityInfos: Record<string, Record<string, unknown>> = {};
    for (const entry of pendingActivities) {
      if (!entry) continue;
      const [scheduledEventId, activity] = entry;
      activeActivityInfos[String(scheduledEventId)] = activity;
    }
    const latestWorkflowTaskStartedAttrs = latestWorkflowTaskStarted
      ? mutableStateEventAttributes(latestWorkflowTaskStarted.event, 'workflowTaskStartedEventAttributes') : undefined;
    const latestWorkflowTaskCompletedAttrs = latestWorkflowTaskCompleted
      ? mutableStateEventAttributes(latestWorkflowTaskCompleted.event, 'workflowTaskCompletedEventAttributes') : undefined;
    const pendingWorkflowTaskScheduled = latestWorkflowTaskScheduled &&
      (!latestWorkflowTaskCompleted || latestWorkflowTaskScheduled.eventId > latestWorkflowTaskCompleted.eventId)
      ? latestWorkflowTaskScheduled : undefined;
    const pendingWorkflowTaskScheduledAttrs = pendingWorkflowTaskScheduled
      ? mutableStateEventAttributes(pendingWorkflowTaskScheduled.event, 'workflowTaskScheduledEventAttributes') : undefined;
    const pendingWorkflowTaskStarted = pendingWorkflowTaskScheduled && latestWorkflowTaskStarted &&
      latestWorkflowTaskStarted.eventId > pendingWorkflowTaskScheduled.eventId &&
      Number(latestWorkflowTaskStartedAttrs?.scheduledEventId ?? 0) === pendingWorkflowTaskScheduled.eventId
      ? latestWorkflowTaskStarted : undefined;
    const pendingWorkflowTaskStartedAttrs = pendingWorkflowTaskStarted
      ? mutableStateEventAttributes(pendingWorkflowTaskStarted.event, 'workflowTaskStartedEventAttributes') : undefined;
    const startedAt = startedEvent?.event.eventTime ?? timestamp(workflow.startTime);
    const retryPolicy = started?.retryPolicy ?? {};
    const startWorkflowExecutionTimeoutMs = durationMilliseconds(started?.workflowExecutionTimeout);
    const workflowExecutionExpirationTime = startWorkflowExecutionTimeoutMs > 0
      ? timestamp(workflow.startTime + startWorkflowExecutionTimeoutMs) : undefined;
    const executionInfo: Record<string, unknown> = {
      namespaceId: workflow.namespaceId,
      workflowId: workflow.workflowId,
      taskQueue: started?.taskQueue?.name ?? workflow.taskQueue,
      workflowTypeName: started?.workflowType?.name ?? workflow.workflowType,
      workflowExecutionTimeout: started?.workflowExecutionTimeout,
      workflowRunTimeout: started?.workflowRunTimeout,
      defaultWorkflowTaskTimeout: started?.workflowTaskTimeout,
      lastFirstEventId: 1,
      lastCompletedWorkflowTaskStartedEventId: latestWorkflowTaskCompletedAttrs?.startedEventId,
      startTime: startedAt,
      lastUpdateTime: latestEvent?.eventTime ?? startedAt,
      workflowTaskScheduledEventId: pendingWorkflowTaskScheduled?.eventId,
      workflowTaskStartedEventId: pendingWorkflowTaskStarted?.eventId,
      workflowTaskTimeout: pendingWorkflowTaskScheduledAttrs?.startToCloseTimeout ?? started?.workflowTaskTimeout,
      workflowTaskAttempt: pendingWorkflowTaskStartedAttrs?.attempt ?? pendingWorkflowTaskScheduledAttrs?.attempt ?? 0,
      workflowTaskStartedTime: pendingWorkflowTaskStarted?.event.eventTime,
      workflowTaskScheduledTime: pendingWorkflowTaskScheduled?.event.eventTime,
      cancelRequested,
      workflowTaskRequestId: pendingWorkflowTaskStartedAttrs?.requestId ?? '',
      cancelRequestId,
      stickyTaskQueue: workflow.stickyTaskQueue,
      stickyScheduleToStartTimeout: started?.stickyScheduleToStartTimeout,
      attempt: Number(started?.attempt ?? 1),
      retryInitialInterval: retryPolicy.initialInterval,
      retryMaximumInterval: retryPolicy.maximumInterval,
      retryMaximumAttempts: retryPolicy.maximumAttempts,
      retryBackoffCoefficient: retryPolicy.backoffCoefficient,
      workflowExecutionExpirationTime,
      retryNonRetryableErrorTypes: retryPolicy.nonRetryableErrorTypes ?? [],
      hasRetryPolicy: Boolean(started?.retryPolicy),
      cronSchedule: started?.cronSchedule ?? '',
      signalCount: workflowSignalCount,
      activityCount: Object.keys(activeActivityInfos).length,
      childExecutionCount: childExecutionInfos.size,
      userTimerCount: timerInfos.size,
      requestCancelExternalCount: requestCancelInfos.size,
      signalExternalCount: signalInfos.size,
      updateCount: workflowUpdateAcceptedCount,
      searchAttributes: indexedSearchAttributes,
      memo,
    };
    if (!latestWorkflowTaskCompletedAttrs?.startedEventId) delete executionInfo.lastCompletedWorkflowTaskStartedEventId;
    if (!started?.retryPolicy) {
      delete executionInfo.retryInitialInterval;
      delete executionInfo.retryMaximumInterval;
      delete executionInfo.retryMaximumAttempts;
      delete executionInfo.retryBackoffCoefficient;
      delete executionInfo.retryNonRetryableErrorTypes;
    }
    if (!workflowExecutionExpirationTime) delete executionInfo.workflowExecutionExpirationTime;

    return {
      activityInfos: activeActivityInfos,
      timerInfos: Object.fromEntries(timerInfos),
      childExecutionInfos: Object.fromEntries([...childExecutionInfos].map(([id, info]) => [String(id), info])),
      requestCancelInfos: Object.fromEntries([...requestCancelInfos].map(([id, info]) => [String(id), info])),
      signalInfos: Object.fromEntries([...signalInfos].map(([id, info]) => [String(id), info])),
      signalRequestedIds: [...signalRequestedIds],
      executionInfo,
      executionState: {
        createRequestId: workflow.startRequestId || started?.requestId || '',
        runId: workflow.runId,
        state: workflow.status === 'running' || workflow.status === 'paused' ? 2 : 3,
        status: workflowExecutionStatus(workflow),
        startTime: startedAt,
        firstExecutionRunId: started?.firstExecutionRunId ?? workflow.runId,
      },
      nextEventId: workflow.nextEventId,
    };
  }

  private async getWorkflowExecutionRawHistory(
    request: ApiRequest<GetWorkflowExecutionRawHistoryRequest>,
    versioned: boolean,
  ): Promise<unknown> {
    const namespaceId = requiredString(request.namespaceId, 'namespaceId');
    const execution = request.execution;
    if (!execution) throw new RpcError(status.INVALID_ARGUMENT, 'execution is required');
    const workflowId = requiredString(execution.workflowId, 'execution.workflowId');
    let runId = typeof execution.runId === 'string' ? execution.runId : '';
    if (versioned && !runId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'execution.runId is required for GetWorkflowExecutionRawHistoryV2');
    }
    if (!runId) {
      const current = await this.store.getCurrentWorkflow(namespaceId, workflowId);
      if (!current) throw new RpcError(status.NOT_FOUND, `Workflow ${workflowId} was not found`);
      runId = current.runId;
    }

    const startEventId = optionalSafeInteger(request.startEventId, 'startEventId');
    const startEventVersion = optionalSafeInteger(request.startEventVersion, 'startEventVersion');
    const endEventId = optionalSafeInteger(request.endEventId, 'endEventId');
    const endEventVersion = optionalSafeInteger(request.endEventVersion, 'endEventVersion');
    if (!versioned && (endEventId > 0 || endEventVersion > 0) &&
      (startEventVersion > endEventVersion ||
        (startEventVersion === endEventVersion && startEventId >= endEventId))) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Raw history event range must have an end boundary after its start boundary');
    }

    const requestedPageSize = Number(request.maximumPageSize ?? 0);
    if (versioned && (!Number.isSafeInteger(requestedPageSize) || requestedPageSize <= 0)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'maximumPageSize must be a positive safe integer');
    }
    const pageSize = Math.min(
      Math.max(Number.isSafeInteger(requestedPageSize) && requestedPageSize > 0
        ? requestedPageSize : defaultRawHistoryPageSize, 1),
      maximumRawHistoryPageSize,
    );
    const cursorRequest = {
      namespaceId,
      workflowId,
      runId,
      startEventId,
      startEventVersion,
      endEventId,
      endEventVersion,
    };
    const cursor = cursorFromToken(request.nextPageToken, cursorRequest);
    const afterEventId = cursor?.lastEventId;
    const key = { namespaceId, workflowId, runId };
    const executionRecord = await this.store.getWorkflow(key);
    const archived = executionRecord ? undefined : await this.store.getArchivedWorkflow(key, false);
    if (!executionRecord && !archived) {
      throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId}/${runId} was not found`);
    }
    let archivedHistory = !executionRecord;
    if (versioned) {
      let versionHistories = deserializeVersionHistories(cursor?.versionHistories) ??
        await this.store.getWorkflowVersionHistories(key);
      if (!versionHistories) {
        const historyEvents = executionRecord
          ? await this.store.listHistory(key)
          : (await this.store.getArchivedWorkflow(key, true))?.history ?? [];
        versionHistories = linearVersionHistories(key, historyEvents);
      }
      if (!versionHistories) throw new RpcError(status.NOT_FOUND, 'Workflow History has no version history');
      const range = resolveRawHistoryRange(versionHistories, {
        startEventId, startEventVersion, endEventId, endEventVersion,
      });
      let scanAfterEventId = Math.max(range.startEventId, afterEventId ?? 0);
      let scanComplete = false;
      let reachedRangeEnd = false;
      let hasMore = false;
      const scanPageSize = Math.min(pageSize + 1, 1_000);
      const pageBatches: WorkflowHistoryBatch[] = [];
      while (pageBatches.length <= pageSize && !scanComplete && !reachedRangeEnd) {
        let dataPage = await this.store.listWorkflowHistoryBatchesPage(
          key, scanAfterEventId, scanPageSize, archivedHistory, range.history.branchToken,
        );
        if (dataPage.length === 0 && !archivedHistory) {
          archivedHistory = Boolean(await this.store.getArchivedWorkflow(key, false));
          if (archivedHistory) {
            dataPage = await this.store.listWorkflowHistoryBatchesPage(
              key, scanAfterEventId, scanPageSize, true, range.history.branchToken,
            );
          }
        }
        if (dataPage.length === 0) break;
        for (const batch of dataPage) {
          scanAfterEventId = batch.lastEventId;
          const rangedEvents: Uint8Array[] = [];
          for (const data of batch.events) {
            const event = decodeHistoryEvent(data);
            if (eventIsAtOrAfterRangeEnd(event, range.endEventId, range.endEventVersion)) {
              reachedRangeEnd = true;
              break;
            }
            if (eventIsInRange(event, range.startEventId, range.startEventVersion,
              range.endEventId, range.endEventVersion, afterEventId)) {
              rangedEvents.push(data);
            }
          }
          if (rangedEvents.length > 0) pageBatches.push({ ...batch, events: rangedEvents });
          if (pageBatches.length > pageSize) {
            hasMore = true;
            break;
          }
          if (reachedRangeEnd) break;
        }
        if (pageBatches.length > pageSize) break;
        scanComplete = dataPage.length < scanPageSize;
      }
      const resultBatches = pageBatches.slice(0, pageSize);
      const lastEventId = resultBatches.length
        ? historyEventId(resultBatches.at(-1)!.events.at(-1)!) : undefined;
      const nextPageToken = hasMore && lastEventId !== undefined
        ? Buffer.from(JSON.stringify({
            ...cursorRequest,
            lastEventId,
            versionHistories: serializeVersionHistories(versionHistories),
          }))
        : new Uint8Array();
      return {
        nextPageToken,
        historyBatches: resultBatches.map(batch => ({
          encodingType: temporal.api.enums.v1.EncodingType.ENCODING_TYPE_PROTO3,
          data: temporal.api.history.v1.History.encode({
            events: batch.events.map(decodeHistoryEvent),
          }).finish(),
        })),
        versionHistory: {
          branchToken: range.history.branchToken,
          items: range.history.items.map(item => ({ eventId: item.eventId.toString(), version: item.version.toString() })),
        },
        historyNodeIds: resultBatches.flatMap(batch => batch.historyNodeId ? [batch.historyNodeId] : []),
      };
    }

    const scanPageSize = Math.min(pageSize + 1, 1_000);
    let scanAfterEventId = Math.max(startEventId, afterEventId ?? 0);
    let scanComplete = false;
    let hasMore = false;
    const page: Array<{ data: Uint8Array; event: ReturnType<typeof decodeHistoryEvent> }> = [];
    while (page.length <= pageSize && !scanComplete) {
      let dataPage = await this.store.listHistoryPage(key, scanAfterEventId, scanPageSize, archivedHistory);
      if (dataPage.length === 0 && !archivedHistory) {
        archivedHistory = Boolean(await this.store.getArchivedWorkflow(key, false));
        if (archivedHistory) {
          dataPage = await this.store.listHistoryPage(key, scanAfterEventId, scanPageSize, true);
        }
      }
      if (dataPage.length === 0) break;
      let reachedRangeEnd = false;
      for (const data of dataPage) {
        scanAfterEventId = historyEventId(data);
        const event = decodeHistoryEvent(data);
        if (eventIsAtOrAfterRangeEnd(event, endEventId, endEventVersion)) {
          reachedRangeEnd = true;
          break;
        }
        if (!eventIsInRange(event, startEventId, startEventVersion, endEventId, endEventVersion, afterEventId)) continue;
        page.push({ data, event });
        if (page.length > pageSize) {
          hasMore = true;
          break;
        }
      }
      if (reachedRangeEnd) break;
      if (page.length > pageSize) break;
      scanComplete = dataPage.length < scanPageSize;
    }
    const resultPage = page.slice(0, pageSize);
    const lastEventId = resultPage.length ? historyEventId(resultPage[resultPage.length - 1]!.data) : undefined;
    const nextPageToken = hasMore && lastEventId !== undefined
      ? Buffer.from(JSON.stringify({ ...cursorRequest, lastEventId }))
      : new Uint8Array();
    const historyBatches = resultPage.length ? [{
      encodingType: temporal.api.enums.v1.EncodingType.ENCODING_TYPE_PROTO3,
      data: temporal.api.history.v1.History.encode({ events: resultPage.map(({ event }) => event) }).finish(),
    }] : [];

    return { nextPageToken, historyBatches };
  }
}
