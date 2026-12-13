import type { NewTask, TaskKind, TimeoutKind } from '../domain.js';
import { temporal } from '../temporal-proto.js';
import { cassandraInt64 } from './cassandra-int64.js';
import type { CassandraHistoryTaskInput } from './cassandra-history-tasks.js';

interface CassandraProtoMessageType {
  encode(value: unknown): { finish(): Uint8Array };
  decode(value: Uint8Array): unknown;
}

interface CassandraProtoRoot {
  addJSON(value: Record<string, unknown>): unknown;
  lookupType(name: string): CassandraProtoMessageType;
  resolveAll(): unknown;
}

const persistenceProtoRoot = temporal as unknown as CassandraProtoRoot;
persistenceProtoRoot.addJSON({
  server: {
    nested: {
      api: {
        nested: {
          persistence: {
            nested: {
              v1: {
                nested: {
                  TransferTaskInfo: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 3, protoName: 'run_id' },
                      taskType: { type: 'int32', id: 4, protoName: 'task_type' },
                      targetNamespaceId: { type: 'string', id: 5, protoName: 'target_namespace_id' },
                      targetWorkflowId: { type: 'string', id: 6, protoName: 'target_workflow_id' },
                      targetRunId: { type: 'string', id: 7, protoName: 'target_run_id' },
                      taskQueue: { type: 'string', id: 8, protoName: 'task_queue' },
                      scheduledEventId: { type: 'int64', id: 10, protoName: 'scheduled_event_id' },
                      version: { type: 'int64', id: 11 },
                      taskId: { type: 'int64', id: 12, protoName: 'task_id' },
                      visibilityTime: { type: 'google.protobuf.Timestamp', id: 13, protoName: 'visibility_time' },
                    },
                  },
                  TimerTaskInfo: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 3, protoName: 'run_id' },
                      taskType: { type: 'int32', id: 4, protoName: 'task_type' },
                      timeoutType: { type: 'int32', id: 5, protoName: 'timeout_type' },
                      version: { type: 'int64', id: 7 },
                      scheduleAttempt: { type: 'int32', id: 8, protoName: 'schedule_attempt' },
                      eventId: { type: 'int64', id: 9, protoName: 'event_id' },
                      taskId: { type: 'int64', id: 10, protoName: 'task_id' },
                      visibilityTime: { type: 'google.protobuf.Timestamp', id: 11, protoName: 'visibility_time' },
                    },
                  },
                  ReplicationTaskInfo: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 3, protoName: 'run_id' },
                      taskType: { type: 'int32', id: 4, protoName: 'task_type' },
                      version: { type: 'int64', id: 5 },
                      taskId: { type: 'int64', id: 15, protoName: 'task_id' },
                      visibilityTime: { type: 'google.protobuf.Timestamp', id: 16, protoName: 'visibility_time' },
                    },
                  },
                  VisibilityTaskInfo: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 3, protoName: 'run_id' },
                      taskType: { type: 'int32', id: 4, protoName: 'task_type' },
                      version: { type: 'int64', id: 5 },
                      taskId: { type: 'int64', id: 6, protoName: 'task_id' },
                      visibilityTime: { type: 'google.protobuf.Timestamp', id: 7, protoName: 'visibility_time' },
                    },
                  },
                  ArchivalTaskInfo: {
                    fields: {
                      taskId: { type: 'int64', id: 1, protoName: 'task_id' },
                      namespaceId: { type: 'string', id: 2, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 3, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 4, protoName: 'run_id' },
                      taskType: { type: 'int32', id: 5, protoName: 'task_type' },
                      version: { type: 'int64', id: 6 },
                      visibilityTime: { type: 'google.protobuf.Timestamp', id: 7, protoName: 'visibility_time' },
                    },
                  },
                  OutboundTaskInfo: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 3, protoName: 'run_id' },
                      taskType: { type: 'int32', id: 4, protoName: 'task_type' },
                      taskId: { type: 'int64', id: 5, protoName: 'task_id' },
                      visibilityTime: { type: 'google.protobuf.Timestamp', id: 6, protoName: 'visibility_time' },
                    },
                  },
                },
              },
            },
          },
        },
      },
    },
  },
});
persistenceProtoRoot.resolveAll();

const TransferTaskInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.TransferTaskInfo');
const TimerTaskInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.TimerTaskInfo');
const ReplicationTaskInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.ReplicationTaskInfo');
const VisibilityTaskInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.VisibilityTaskInfo');
const ArchivalTaskInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.ArchivalTaskInfo');
const OutboundTaskInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.OutboundTaskInfo');
const proto3Encoding = 'proto3';

type CassandraHistoryTaskEncoding =
  | { kind: 'transfer'; taskType: number; requiresTaskQueue: boolean }
  | { kind: 'timer' }
  | { kind: 'outbound'; taskType: number };

const cassandraHistoryTaskEncodings = {
  workflow: { kind: 'transfer', taskType: 3, requiresTaskQueue: true },
  activity: { kind: 'transfer', taskType: 4, requiresTaskQueue: true },
  'workflow-query': { kind: 'transfer', taskType: 3, requiresTaskQueue: true },
  timer: { kind: 'timer' },
  timeout: { kind: 'timer' },
  'child-start': { kind: 'transfer', taskType: 7, requiresTaskQueue: false },
  'child-close': { kind: 'transfer', taskType: 5, requiresTaskQueue: false },
  'parent-close': { kind: 'transfer', taskType: 5, requiresTaskQueue: false },
  'external-signal': { kind: 'transfer', taskType: 8, requiresTaskQueue: false },
  'external-cancel': { kind: 'transfer', taskType: 6, requiresTaskQueue: false },
  nexus: { kind: 'transfer', taskType: 27, requiresTaskQueue: true },
  'nexus-cancel': { kind: 'transfer', taskType: 27, requiresTaskQueue: true },
  'nexus-handler-callback': { kind: 'transfer', taskType: 27, requiresTaskQueue: true },
  'nexus-external': { kind: 'outbound', taskType: 27 },
  'nexus-external-cancel': { kind: 'outbound', taskType: 27 },
  'nexus-http-callback': { kind: 'outbound', taskType: 27 },
  'worker-command': { kind: 'outbound', taskType: 35 },
} satisfies Record<TaskKind, CassandraHistoryTaskEncoding>;

export function isCassandraHistoryTaskKind(value: unknown): value is TaskKind {
  return typeof value === 'string' && Object.hasOwn(cassandraHistoryTaskEncodings, value);
}

const timerTaskTypes = {
  workflowTaskTimeout: 12,
  activityTimeout: 13,
  userTimer: 14,
  workflowRunTimeout: 15,
  workflowBackoffTimer: 18,
  workflowExecutionTimeout: 29,
  stateMachineTimer: 28,
} as const;

const timeoutTypeValues = temporal.api.enums.v1.TimeoutType;

const cassandraHistoryTimeoutEncodings = {
  'workflow-execution': {
    taskType: timerTaskTypes.workflowExecutionTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED,
  },
  'workflow-run': {
    taskType: timerTaskTypes.workflowRunTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED,
  },
  'workflow-task': {
    taskType: timerTaskTypes.workflowTaskTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_START_TO_CLOSE,
  },
  'workflow-sticky-schedule-to-start': {
    taskType: timerTaskTypes.workflowTaskTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_START,
  },
  'workflow-start-delay': {
    taskType: timerTaskTypes.workflowBackoffTimer,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED,
  },
  'session-worker-loss': {
    taskType: timerTaskTypes.userTimer,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED,
  },
  'activity-schedule-to-close': {
    taskType: timerTaskTypes.activityTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
  },
  'activity-schedule-to-start': {
    taskType: timerTaskTypes.activityTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_START,
  },
  'activity-start-to-close': {
    taskType: timerTaskTypes.activityTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_START_TO_CLOSE,
  },
  'activity-heartbeat': {
    taskType: timerTaskTypes.activityTimeout,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_HEARTBEAT,
  },
  'nexus-schedule-to-close': {
    taskType: timerTaskTypes.stateMachineTimer,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
  },
  'nexus-schedule-to-start': {
    taskType: timerTaskTypes.stateMachineTimer,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_START,
  },
  'nexus-start-to-close': {
    taskType: timerTaskTypes.stateMachineTimer,
    timeoutType: timeoutTypeValues.TIMEOUT_TYPE_START_TO_CLOSE,
  },
} satisfies Record<TimeoutKind, { taskType: number; timeoutType: number }>;

export function isCassandraHistoryTimeoutKind(value: unknown): value is TimeoutKind {
  return typeof value === 'string' && Object.hasOwn(cassandraHistoryTimeoutEncodings, value);
}

function timestamp(milliseconds: number): { seconds: string; nanos: number } {
  if (!Number.isSafeInteger(milliseconds) || !Number.isFinite(new Date(milliseconds).getTime())) {
    throw new RangeError('Cassandra History task visibility time must be a valid millisecond timestamp');
  }
  const seconds = Math.floor(milliseconds / 1000);
  return { seconds: String(seconds), nanos: (milliseconds - seconds * 1000) * 1_000_000 };
}

function record(value: unknown, field: string): Record<string, unknown> {
  if (!value || typeof value !== 'object') throw new TypeError(`Cassandra ${field} protobuf is invalid`);
  return value as Record<string, unknown>;
}

function timestampMilliseconds(value: unknown): number {
  const timestampValue = record(value, 'transfer task visibility time');
  const seconds = cassandraInt64(timestampValue.seconds ?? 0, 'transfer task visibility seconds');
  const nanos = timestampValue.nanos ?? 0;
  if (!Number.isSafeInteger(nanos) || Number(nanos) < 0 || Number(nanos) >= 1_000_000_000 || Number(nanos) % 1_000_000 !== 0) {
    throw new TypeError('Cassandra transfer task visibility nanos must represent whole milliseconds');
  }
  const milliseconds = seconds * 1000n + BigInt(Number(nanos) / 1_000_000);
  const result = Number(milliseconds);
  if (!Number.isSafeInteger(result) || !Number.isFinite(new Date(result).getTime())) {
    throw new RangeError('Cassandra transfer task visibility time exceeds safe millisecond range');
  }
  return result;
}

function historyTaskLookup(task: NewTask, attempt = task.attempt ?? 0, version?: number): CassandraHistoryTaskLookup {
  return {
    namespaceId: task.namespaceId,
    workflowId: task.workflowId,
    runId: task.runId,
    taskKind: task.kind,
    scheduledEventId: task.scheduledEventId,
    attempt,
    ...(version === undefined ? {} : { version }),
    ...(task.taskQueue !== undefined ? { taskQueue: task.taskQueue } : {}),
    ...(task.taskQueueNamespaceId ? { taskQueueNamespaceId: task.taskQueueNamespaceId } : {}),
    ...(task.triggerEventId !== undefined ? { triggerEventId: task.triggerEventId } : {}),
    ...(task.triggerAttempt !== undefined ? { triggerAttempt: task.triggerAttempt } : {}),
    ...(task.queryId !== undefined ? { queryId: task.queryId } : {}),
    ...(task.callbackDeliveryId !== undefined ? { callbackDeliveryId: task.callbackDeliveryId } : {}),
    ...(task.callbackDeliveryAttempt !== undefined
      ? { callbackDeliveryAttempt: task.callbackDeliveryAttempt } : {}),
    ...(task.workerCommandTaskToken !== undefined ? { workerCommandTaskToken: task.workerCommandTaskToken } : {}),
    ...(task.resetAttempt !== undefined ? { resetAttempt: task.resetAttempt } : {}),
    ...(task.kind === 'timeout' && task.timeoutType ? { timeoutType: task.timeoutType } : {}),
  };
}

function timerTaskType(timeoutType: TimeoutKind | undefined): { taskType: number; timeoutType: number } {
  if (timeoutType === undefined) {
    return { taskType: timerTaskTypes.userTimer, timeoutType: timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED };
  }
  if (!isCassandraHistoryTimeoutKind(timeoutType)) {
    throw new TypeError(`Cassandra History task codec does not support timeout type ${String(timeoutType)}`);
  }
  return cassandraHistoryTimeoutEncodings[timeoutType];
}

/** Encodes start-time tasks using Temporal's Cassandra transfer and timer task protobufs. */
export function encodeCassandraWorkflowStartTask(
  task: NewTask,
  taskId: bigint,
  version: bigint,
  defaultVisibilityTimeMs: number,
): CassandraHistoryTaskInput {
  const encodedTaskId = cassandraInt64(taskId, 'History task ID');
  const encodedVersion = cassandraInt64(version, 'History task version');
  const lookupVersion = Number(encodedVersion);
  if (!Number.isSafeInteger(lookupVersion) || lookupVersion < 0) {
    throw new RangeError('Cassandra History task version exceeds the safe integer range');
  }
  if (encodedTaskId < 1n) throw new RangeError('Cassandra History task ID must be positive');
  if (!task.namespaceId || !task.workflowId || !task.runId) {
    throw new TypeError('Cassandra History task requires a namespace, workflow, and run ID');
  }
  if (!Number.isSafeInteger(task.scheduledEventId) || task.scheduledEventId < 0) {
    throw new RangeError('Cassandra History task scheduled event ID must be non-negative');
  }
  const visibilityTimeMs = task.availableAt ?? defaultVisibilityTimeMs;
  const visibilityTime = timestamp(visibilityTimeMs);

  const encoding = cassandraHistoryTaskEncodings[task.kind];
  if (encoding.kind === 'transfer') {
    if (task.scheduledEventId < (task.kind === 'workflow-query' ? 0 : 1)) {
      throw new RangeError('Cassandra transfer task scheduled event ID must be positive');
    }
    if (encoding.requiresTaskQueue && !task.taskQueue) {
      throw new TypeError(`Cassandra ${task.kind} task requires a task queue`);
    }
    const payload = TransferTaskInfoProto.encode({
      namespaceId: task.namespaceId,
      workflowId: task.workflowId,
      runId: task.runId,
      taskType: encoding.taskType,
      ...(task.taskQueueNamespaceId ? { targetNamespaceId: task.taskQueueNamespaceId } : {}),
      ...(task.taskQueue ? { taskQueue: task.taskQueue } : {}),
      scheduledEventId: String(task.scheduledEventId),
      version: String(encodedVersion),
      taskId: String(encodedTaskId),
      visibilityTime,
    }).finish();
    // Transfer rows are scanned by task ID in Cassandra, so their storage key uses
    // the stable default timestamp. The protobuf keeps the actual dispatch time.
    return {
      kind: 'transfer', taskId: encodedTaskId, payload, encoding: proto3Encoding,
      lookup: historyTaskLookup(task, undefined, lookupVersion),
    };
  }

  if (encoding.kind === 'timer') {
    const taskInfo = task.kind === 'timer'
      ? { taskType: timerTaskTypes.userTimer, timeoutType: timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED }
      : timerTaskType(task.timeoutType);
    const eventId = task.triggerEventId ?? task.scheduledEventId;
    const scheduleAttempt = task.triggerAttempt ?? task.attempt ?? 0;
    if (!Number.isSafeInteger(eventId) || eventId < 1 || !Number.isSafeInteger(scheduleAttempt) || scheduleAttempt < 0) {
      throw new RangeError('Cassandra timer task event ID or attempt is invalid');
    }
    const payload = TimerTaskInfoProto.encode({
      namespaceId: task.namespaceId,
      workflowId: task.workflowId,
      runId: task.runId,
      taskType: taskInfo.taskType,
      timeoutType: taskInfo.timeoutType,
      version: String(encodedVersion),
      scheduleAttempt,
      eventId: String(eventId),
      taskId: String(encodedTaskId),
      visibilityTime,
    }).finish();
    return {
      kind: 'timer', taskId: encodedTaskId, payload, encoding: proto3Encoding, visibilityTimeMs,
      lookup: historyTaskLookup(task, scheduleAttempt, lookupVersion),
    };
  }

  if (encoding.kind === 'outbound') {
    const payload = OutboundTaskInfoProto.encode({
      namespaceId: task.namespaceId,
      workflowId: task.workflowId,
      runId: task.runId,
      taskType: encoding.taskType,
      taskId: String(encodedTaskId),
      visibilityTime,
    }).finish();
    return {
      kind: 'history', taskId: encodedTaskId, historyTaskType: 7, payload, encoding: proto3Encoding,
      lookup: historyTaskLookup(task, undefined, lookupVersion),
    };
  }

  const unsupportedEncoding: never = encoding;
  throw new TypeError(`Cassandra History task codec has an invalid encoding for ${String(unsupportedEncoding)}`);
}

export interface CassandraDecodedTransferTask {
  kind: 'workflow' | 'activity' | 'nexus';
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskQueue: string;
  taskQueueNamespaceId?: string;
  scheduledEventId: number;
  taskId: bigint;
  version: bigint;
  availableAt: number;
}

/** Decodes the supported Temporal transfer task payloads stored in Cassandra. */
export function decodeCassandraWorkflowTransferTask(payload: Uint8Array): CassandraDecodedTransferTask | undefined {
  let decoded: Record<string, unknown>;
  try {
    decoded = record(TransferTaskInfoProto.decode(payload), 'transfer task');
  } catch (error) {
    throw new TypeError('Cassandra transfer task protobuf is invalid', { cause: error });
  }
  const taskType = Number(decoded.taskType);
  const kind = taskType === cassandraHistoryTaskEncodings.workflow.taskType || taskType === 10 || taskType === 24
    ? 'workflow'
    : taskType === cassandraHistoryTaskEncodings.activity.taskType ? 'activity'
      : taskType === cassandraHistoryTaskEncodings.nexus.taskType ? 'nexus' : undefined;
  if (!kind) {
    if (nonMatchingTransferTaskTypes.has(taskType)) return undefined;
    throw new TypeError(`Cassandra transfer task type ${String(decoded.taskType)} is unsupported`);
  }
  const namespaceId = decoded.namespaceId;
  const workflowId = decoded.workflowId;
  const runId = decoded.runId;
  const taskQueue = decoded.taskQueue;
  if (typeof namespaceId !== 'string' || !namespaceId || typeof workflowId !== 'string' || !workflowId ||
    typeof runId !== 'string' || !runId || typeof taskQueue !== 'string' || !taskQueue) {
    throw new TypeError('Cassandra transfer task identity or task queue is missing');
  }
  const taskId = cassandraInt64(decoded.taskId, 'transfer task ID');
  const version = cassandraInt64(decoded.version, 'transfer task version');
  const scheduledEventId = cassandraInt64(decoded.scheduledEventId, 'transfer task scheduled event ID');
  if (taskId < 1n || version < 0n || scheduledEventId < 0n || scheduledEventId > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new RangeError('Cassandra transfer task ID, version, or scheduled event ID is invalid');
  }
  return {
    kind,
    namespaceId,
    workflowId,
    runId,
    taskQueue,
    ...(typeof decoded.targetNamespaceId === 'string' && decoded.targetNamespaceId
      ? { taskQueueNamespaceId: decoded.targetNamespaceId } : {}),
    scheduledEventId: Number(scheduledEventId),
    taskId,
    version,
    availableAt: timestampMilliseconds(decoded.visibilityTime),
  };
}

const transferHistoryTaskKinds: Partial<Record<number, TaskKind>> = {
  3: 'workflow',
  4: 'activity',
  5: 'child-close',
  6: 'external-cancel',
  7: 'child-start',
  8: 'external-signal',
  10: 'workflow',
  24: 'workflow',
  27: 'nexus',
  35: 'worker-command',
};

const nonMatchingTransferTaskTypes = new Set([5, 6, 7, 8]);

export interface CassandraDecodedHistoryTransferTask {
  kind: TaskKind;
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskQueue?: string;
  taskQueueNamespaceId?: string;
  scheduledEventId: number;
  taskId: bigint;
  version: bigint;
  temporalTaskType: number;
  availableAt: number;
}

/** Decodes Cassandra transfer rows used by History task inspection. */
export function decodeCassandraHistoryTransferTask(
  payload: Uint8Array,
): CassandraDecodedHistoryTransferTask | undefined {
  let decoded: Record<string, unknown>;
  try {
    decoded = record(TransferTaskInfoProto.decode(payload), 'transfer task');
  } catch (error) {
    throw new TypeError('Cassandra transfer task protobuf is invalid', { cause: error });
  }
  const kind = transferHistoryTaskKinds[Number(decoded.taskType)];
  if (!kind) return undefined;
  const namespaceId = decoded.namespaceId;
  const workflowId = decoded.workflowId;
  const runId = decoded.runId;
  const taskQueue = decoded.taskQueue;
  const temporalTaskType = Number(decoded.taskType);
  if (typeof namespaceId !== 'string' || !namespaceId || typeof workflowId !== 'string' || !workflowId ||
    typeof runId !== 'string' || !runId) {
    throw new TypeError('Cassandra transfer task identity is missing');
  }
  if (taskQueue !== undefined && typeof taskQueue !== 'string') {
    throw new TypeError('Cassandra transfer task queue is invalid');
  }
  if ((temporalTaskType === cassandraHistoryTaskEncodings.workflow.taskType ||
    temporalTaskType === cassandraHistoryTaskEncodings.activity.taskType) && !taskQueue) {
    throw new TypeError(`Cassandra transfer task type ${temporalTaskType} requires a task queue`);
  }
  const taskId = cassandraInt64(decoded.taskId, 'transfer task ID');
  const version = cassandraInt64(decoded.version, 'transfer task version');
  const scheduledEventId = cassandraInt64(decoded.scheduledEventId, 'transfer task scheduled event ID');
  if (taskId < 1n || version < 0n || scheduledEventId < 0n || scheduledEventId > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new RangeError('Cassandra transfer task ID, version, or scheduled event ID is invalid');
  }
  return {
    kind,
    namespaceId,
    workflowId,
    runId,
    ...(typeof taskQueue === 'string' && taskQueue ? { taskQueue } : {}),
    ...(typeof decoded.targetNamespaceId === 'string' && decoded.targetNamespaceId
      ? { taskQueueNamespaceId: decoded.targetNamespaceId } : {}),
    scheduledEventId: Number(scheduledEventId),
    taskId,
    version,
    temporalTaskType,
    availableAt: timestampMilliseconds(decoded.visibilityTime),
  };
}

export interface CassandraDecodedHistoryTimerTask {
  kind: 'timer' | 'timeout';
  timeoutType?: TimeoutKind;
  namespaceId: string;
  workflowId: string;
  runId: string;
  eventId: number;
  scheduleAttempt: number;
  taskId: bigint;
  version: bigint;
  temporalTaskType: number;
  availableAt: number;
}

/** Decodes Cassandra timer rows used by History task inspection. */
export function decodeCassandraHistoryTimerTask(
  payload: Uint8Array,
  lookup?: Pick<CassandraHistoryTaskLookup, 'timeoutType'>,
): CassandraDecodedHistoryTimerTask | undefined {
  let decoded: Record<string, unknown>;
  try {
    decoded = record(TimerTaskInfoProto.decode(payload), 'timer task');
  } catch (error) {
    throw new TypeError('Cassandra timer task protobuf is invalid', { cause: error });
  }
  const taskType = Number(decoded.taskType);
  const timeoutType = Number(decoded.timeoutType);
  let kind: 'timer' | 'timeout';
  let decodedTimeoutType: TimeoutKind | undefined;
  switch (taskType) {
    case timerTaskTypes.userTimer:
      if (timeoutType !== timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED) {
        throw new TypeError('Cassandra user timer has an unexpected timeout type');
      }
      kind = 'timer';
      break;
    case timerTaskTypes.workflowTaskTimeout:
      kind = 'timeout';
      if (timeoutType === timeoutTypeValues.TIMEOUT_TYPE_START_TO_CLOSE) {
        decodedTimeoutType = 'workflow-task';
      } else if (timeoutType === timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_START) {
        decodedTimeoutType = 'workflow-sticky-schedule-to-start';
      } else {
        throw new TypeError('Cassandra workflow task timeout has an unsupported timeout type');
      }
      break;
    case timerTaskTypes.activityTimeout:
      kind = 'timeout';
      switch (timeoutType) {
        case timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE:
          decodedTimeoutType = 'activity-schedule-to-close';
          break;
        case timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_START:
          decodedTimeoutType = 'activity-schedule-to-start';
          break;
        case timeoutTypeValues.TIMEOUT_TYPE_START_TO_CLOSE:
          decodedTimeoutType = 'activity-start-to-close';
          break;
        case timeoutTypeValues.TIMEOUT_TYPE_HEARTBEAT:
          decodedTimeoutType = 'activity-heartbeat';
          break;
        default:
          throw new TypeError('Cassandra activity timeout has an unsupported timeout type');
      }
      break;
    case timerTaskTypes.workflowRunTimeout:
      if (timeoutType !== timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED) {
        throw new TypeError('Cassandra workflow run timeout has an unexpected timeout type');
      }
      kind = 'timeout';
      decodedTimeoutType = 'workflow-run';
      break;
    case timerTaskTypes.workflowExecutionTimeout:
      if (timeoutType !== timeoutTypeValues.TIMEOUT_TYPE_UNSPECIFIED) {
        throw new TypeError('Cassandra workflow execution timeout has an unexpected timeout type');
      }
      kind = 'timeout';
      decodedTimeoutType = 'workflow-execution';
      break;
    case 16:
    case 36:
      kind = 'timer';
      break;
    case 17:
      kind = 'timeout';
      break;
    case timerTaskTypes.workflowBackoffTimer:
      kind = 'timeout';
      decodedTimeoutType = 'workflow-start-delay';
      break;
    case timerTaskTypes.stateMachineTimer:
      kind = 'timeout';
      if (timeoutType === timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE) {
        decodedTimeoutType = 'nexus-schedule-to-close';
      } else if (timeoutType === timeoutTypeValues.TIMEOUT_TYPE_SCHEDULE_TO_START) {
        decodedTimeoutType = 'nexus-schedule-to-start';
      } else if (timeoutType === timeoutTypeValues.TIMEOUT_TYPE_START_TO_CLOSE) {
        decodedTimeoutType = 'nexus-start-to-close';
      } else {
        throw new TypeError('Cassandra state machine timer has an unsupported timeout type');
      }
      break;
    default:
      return undefined;
  }
  const namespaceId = decoded.namespaceId;
  const workflowId = decoded.workflowId;
  const runId = decoded.runId;
  if (typeof namespaceId !== 'string' || !namespaceId || typeof workflowId !== 'string' || !workflowId ||
    typeof runId !== 'string' || !runId) {
    throw new TypeError('Cassandra timer task identity is missing');
  }
  const taskId = cassandraInt64(decoded.taskId, 'timer task ID');
  const version = cassandraInt64(decoded.version, 'timer task version');
  const eventId = cassandraInt64(decoded.eventId, 'timer task event ID');
  const scheduleAttempt = Number(decoded.scheduleAttempt);
  if (taskId < 1n || version < 0n || eventId < 0n || eventId > BigInt(Number.MAX_SAFE_INTEGER) ||
    !Number.isSafeInteger(scheduleAttempt) || scheduleAttempt < 0) {
    throw new RangeError('Cassandra timer task ID, version, event ID, or attempt is invalid');
  }
  const isSessionWorkerLoss = lookup?.timeoutType === 'session-worker-loss';
  if (isSessionWorkerLoss && (kind !== 'timer' || taskType !== timerTaskTypes.userTimer)) {
    throw new TypeError('Cassandra session worker loss timeout lookup does not match its timer payload');
  }
  return {
    kind: isSessionWorkerLoss ? 'timeout' : kind,
    ...(isSessionWorkerLoss ? { timeoutType: 'session-worker-loss' as const } :
      decodedTimeoutType ? { timeoutType: decodedTimeoutType } : {}),
    namespaceId,
    workflowId,
    runId,
    eventId: Number(eventId),
    scheduleAttempt,
    taskId,
    version,
    temporalTaskType: taskType,
    availableAt: timestampMilliseconds(decoded.visibilityTime),
  };
}

export interface CassandraHistoryTaskLookup {
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskKind?: TaskKind;
  scheduledEventId?: number;
  attempt?: number;
  version?: number;
  taskQueue?: string;
  taskQueueNamespaceId?: string;
  triggerEventId?: number;
  triggerAttempt?: number;
  queryId?: string;
  callbackDeliveryId?: string;
  callbackDeliveryAttempt?: number;
  workerCommandTaskToken?: string;
  resetAttempt?: boolean;
  timeoutType?: TimeoutKind;
}

export function decodeCassandraHistoryTaskLookup(
  kind: 'transfer' | 'timer' | 'replication' | 'visibility' | 'history',
  payload: Uint8Array,
  historyTaskType?: number,
): CassandraHistoryTaskLookup | undefined {
  if (kind === 'transfer') {
    const task = decodeCassandraHistoryTransferTask(payload);
    return task ? {
      namespaceId: task.namespaceId,
      workflowId: task.workflowId,
      runId: task.runId,
      taskKind: task.kind,
      scheduledEventId: task.scheduledEventId,
      attempt: 0,
    } : undefined;
  }
  if (kind === 'timer') {
    const task = decodeCassandraHistoryTimerTask(payload);
    return task ? {
      namespaceId: task.namespaceId,
      workflowId: task.workflowId,
      runId: task.runId,
      taskKind: task.kind,
      scheduledEventId: task.eventId,
      attempt: task.scheduleAttempt,
    } : undefined;
  }
  if (kind === 'replication') {
    const task = decodeCassandraHistoryReplicationTask(payload);
    return { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
  }
  if (kind === 'visibility') {
    const task = decodeCassandraHistoryVisibilityTask(payload);
    return { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
  }
  if (historyTaskType === 5) {
    const task = decodeCassandraHistoryArchivalTask(payload);
    return { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
  }
  if (historyTaskType === 7) {
    const task = decodeCassandraHistoryOutboundTask(payload);
    return task ? { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId } : undefined;
  }
  return undefined;
}

interface CassandraDecodedHistoryTaskPayload {
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskId: bigint;
  version: bigint;
  temporalTaskType: number;
  availableAt: number;
}

function decodeCassandraHistoryTaskPayload(
  payload: Uint8Array,
  messageType: CassandraProtoMessageType,
  label: string,
  defaultVersion = 0,
): CassandraDecodedHistoryTaskPayload {
  let decoded: Record<string, unknown>;
  try {
    decoded = record(messageType.decode(payload), label);
  } catch (error) {
    throw new TypeError(`Cassandra ${label} protobuf is invalid`, { cause: error });
  }
  const namespaceId = decoded.namespaceId;
  const workflowId = decoded.workflowId;
  const runId = decoded.runId;
  if (typeof namespaceId !== 'string' || !namespaceId || typeof workflowId !== 'string' || !workflowId ||
    typeof runId !== 'string' || !runId) {
    throw new TypeError(`Cassandra ${label} identity is missing`);
  }
  const temporalTaskType = Number(decoded.taskType);
  if (!Number.isSafeInteger(temporalTaskType) || temporalTaskType < 1 || temporalTaskType > 2_147_483_647) {
    throw new RangeError(`Cassandra ${label} task type is invalid`);
  }
  const taskId = cassandraInt64(decoded.taskId, `${label} task ID`);
  const version = cassandraInt64(decoded.version ?? defaultVersion, `${label} version`);
  if (taskId < 1n || version < 0n) throw new RangeError(`Cassandra ${label} task ID or version is invalid`);
  return {
    namespaceId,
    workflowId,
    runId,
    taskId,
    version,
    temporalTaskType,
    availableAt: timestampMilliseconds(decoded.visibilityTime),
  };
}

export interface CassandraDecodedHistoryReplicationTask extends CassandraDecodedHistoryTaskPayload {
  kind: 'replication';
}

/** Decodes Cassandra replication rows for History task inspection. */
export function decodeCassandraHistoryReplicationTask(payload: Uint8Array): CassandraDecodedHistoryReplicationTask {
  return {
    kind: 'replication',
    ...decodeCassandraHistoryTaskPayload(payload, ReplicationTaskInfoProto, 'replication task'),
  };
}

export interface CassandraDecodedHistoryVisibilityTask extends CassandraDecodedHistoryTaskPayload {
  kind: 'visibility';
}

/** Decodes Cassandra visibility rows for History task inspection. */
export function decodeCassandraHistoryVisibilityTask(payload: Uint8Array): CassandraDecodedHistoryVisibilityTask {
  return {
    kind: 'visibility',
    ...decodeCassandraHistoryTaskPayload(payload, VisibilityTaskInfoProto, 'visibility task'),
  };
}

export interface CassandraDecodedHistoryArchivalTask extends CassandraDecodedHistoryTaskPayload {
  kind: 'archival';
}

/** Decodes Cassandra archival rows for History task inspection. */
export function decodeCassandraHistoryArchivalTask(payload: Uint8Array): CassandraDecodedHistoryArchivalTask {
  return {
    kind: 'archival',
    ...decodeCassandraHistoryTaskPayload(payload, ArchivalTaskInfoProto, 'archival task'),
  };
}

export interface CassandraDecodedHistoryOutboundTask extends CassandraDecodedHistoryTaskPayload {
  kind: 'nexus' | 'worker-command';
}

/** Decodes Cassandra outbound rows for History task inspection. */
export function decodeCassandraHistoryOutboundTask(payload: Uint8Array): CassandraDecodedHistoryOutboundTask | undefined {
  const decoded = decodeCassandraHistoryTaskPayload(payload, OutboundTaskInfoProto, 'outbound task');
  if (decoded.temporalTaskType !== 27 && decoded.temporalTaskType !== 35) return undefined;
  return { ...decoded, kind: decoded.temporalTaskType === 35 ? 'worker-command' : 'nexus' };
}
