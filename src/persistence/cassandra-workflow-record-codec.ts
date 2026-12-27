import type {
  ActivityExecutionPrincipalRecord,
  ActivityExecutionStateRecord,
  WorkflowRecord,
  WorkflowStatus,
  WorkflowVersioningTransitionUpdate,
} from '../domain.js';
import { EventType, historyEventId, historyEventType } from '../history/events.js';
import { workflowHistoryShardId, DEFAULT_HISTORY_SHARD_COUNT } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { cassandraInt64 } from './cassandra-int64.js';
import { decodeCassandraHistoryBranchToken } from './cassandra-history.js';
import { emptyCassandraWorkflowMutableStateMaps } from './cassandra-workflows.js';
import type {
  CassandraDataBlob,
  CassandraWorkflowExecutionRecord,
  CassandraWorkflowMutableStateMaps,
  CassandraWorkflowMutableStateSnapshot,
} from './cassandra-workflows.js';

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
// Private execution-info field for the uncommitted Workflow Task history suffix.
const transientWorkflowTaskHistoryField = 50_001;
persistenceProtoRoot.resolveAll();

const WorkflowExecutionInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.WorkflowExecutionInfo');
const WorkflowExecutionStateProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.WorkflowExecutionState');
const VersionHistoriesProto = persistenceProtoRoot.lookupType('server.api.history.v1.VersionHistories');
const workflowStatusEnum = temporal.api.enums.v1.WorkflowExecutionStatus as unknown as Record<string, number>;
const protoStatusByDomainStatus: Record<WorkflowStatus, string> = {
  running: 'WORKFLOW_EXECUTION_STATUS_RUNNING',
  completed: 'WORKFLOW_EXECUTION_STATUS_COMPLETED',
  failed: 'WORKFLOW_EXECUTION_STATUS_FAILED',
  canceled: 'WORKFLOW_EXECUTION_STATUS_CANCELED',
  terminated: 'WORKFLOW_EXECUTION_STATUS_TERMINATED',
  'continued-as-new': 'WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW',
  'timed-out': 'WORKFLOW_EXECUTION_STATUS_TIMED_OUT',
  paused: 'WORKFLOW_EXECUTION_STATUS_PAUSED',
};
const domainStatusByProtoStatus = new Map<number, WorkflowStatus>(
  Object.entries(protoStatusByDomainStatus).map(([domainStatus, protoName]) => [
    workflowStatusEnum[protoName]!, domainStatus as WorkflowStatus,
  ]),
);

export interface CassandraWorkflowRecordCodecOptions {
  workflowLastWriteVersion: bigint;
  databaseRecordVersion?: bigint;
  historyShardCount?: number;
  requestId?: string;
}

export interface CassandraWorkflowVersionHistoryItem {
  eventId: bigint;
  version: bigint;
}

export interface CassandraWorkflowVersionHistory {
  branchToken: Uint8Array;
  items: CassandraWorkflowVersionHistoryItem[];
}

export interface CassandraDecodedWorkflowRecord extends WorkflowRecord {
  transientWorkflowTaskHistory?: Uint8Array[];
  currentHistoryBranchToken?: Uint8Array;
  historyVersionHistories?: {
    currentVersionHistoryIndex: number;
    histories: CassandraWorkflowVersionHistory[];
  };
}

function timestamp(milliseconds: number): { seconds: string; nanos: number } {
  if (!Number.isSafeInteger(milliseconds)) throw new RangeError('Workflow timestamp must be safe integer milliseconds');
  const seconds = Math.floor(milliseconds / 1000);
  return { seconds: String(seconds), nanos: (milliseconds - seconds * 1000) * 1_000_000 };
}

function duration(milliseconds: number): { seconds: string; nanos: number } {
  if (!Number.isSafeInteger(milliseconds) || milliseconds < 0) {
    throw new RangeError('Workflow duration must be a non-negative safe integer in milliseconds');
  }
  const seconds = Math.floor(milliseconds / 1000);
  return { seconds: String(seconds), nanos: (milliseconds - seconds * 1000) * 1_000_000 };
}

function milliseconds(value: unknown, field: string): number | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const timestampValue = value as { seconds?: unknown; nanos?: unknown };
  const seconds = timestampValue.seconds === undefined ? 0n : cassandraInt64(timestampValue.seconds, `${field} seconds`);
  const nanos = timestampValue.nanos === undefined ? 0 : Number(timestampValue.nanos);
  if (!Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
    throw new TypeError(`Cassandra workflow ${field} nanos are invalid`);
  }
  const result = Number(seconds) * 1000 + Math.floor(nanos / 1_000_000);
  if (!Number.isSafeInteger(result)) throw new RangeError(`Cassandra workflow ${field} exceeds safe integer milliseconds`);
  return result;
}

function decodedMessage(data: Uint8Array, type: CassandraProtoMessageType, field: string): Record<string, unknown> {
  let decoded: unknown;
  try {
    decoded = type.decode(data);
  } catch (error) {
    throw new TypeError(`Cassandra workflow ${field} protobuf is invalid`, { cause: error });
  }
  if (!decoded || typeof decoded !== 'object') throw new TypeError(`Cassandra workflow ${field} protobuf is invalid`);
  return decoded as Record<string, unknown>;
}

function encodeVarint(value: number): Uint8Array {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError('Protobuf varint must be a non-negative safe integer');
  let remaining = BigInt(value);
  const bytes: number[] = [];
  while (remaining >= 0x80n) {
    bytes.push(Number((remaining & 0x7fn) | 0x80n));
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Uint8Array.from(bytes);
}

function appendLengthDelimitedField(data: Uint8Array, fieldId: number, value: Uint8Array): Uint8Array {
  const tag = encodeVarint((fieldId << 3) | 2);
  const length = encodeVarint(value.byteLength);
  const encoded = new Uint8Array(data.byteLength + tag.byteLength + length.byteLength + value.byteLength);
  let offset = 0;
  encoded.set(data, offset);
  offset += data.byteLength;
  encoded.set(tag, offset);
  offset += tag.byteLength;
  encoded.set(length, offset);
  offset += length.byteLength;
  encoded.set(value, offset);
  return encoded;
}

function readProtobufVarint(data: Uint8Array, offset: number): { value: bigint; nextOffset: number } {
  let value = 0n;
  for (let index = 0; index < 10; index++) {
    if (offset >= data.byteLength) throw new TypeError('Cassandra workflow protobuf is truncated');
    const byte = data[offset++]!;
    value |= BigInt(byte & 0x7f) << BigInt(index * 7);
    if ((byte & 0x80) === 0) return { value, nextOffset: offset };
  }
  throw new TypeError('Cassandra workflow protobuf varint is too long');
}

function skipProtobufField(data: Uint8Array, offset: number, fieldId: number, wireType: number): number {
  switch (wireType) {
    case 0:
      return readProtobufVarint(data, offset).nextOffset;
    case 1:
      if (offset + 8 > data.byteLength) throw new TypeError('Cassandra workflow protobuf fixed64 field is truncated');
      return offset + 8;
    case 2: {
      const length = readProtobufVarint(data, offset);
      if (length.value > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new RangeError('Cassandra workflow protobuf field length is too large');
      }
      const end = length.nextOffset + Number(length.value);
      if (end > data.byteLength) throw new TypeError('Cassandra workflow protobuf field is truncated');
      return end;
    }
    case 3: {
      while (offset < data.byteLength) {
        const tag = readProtobufVarint(data, offset);
        offset = tag.nextOffset;
        const nestedFieldId = Number(tag.value >> 3n);
        const nestedWireType = Number(tag.value & 7n);
        if (nestedFieldId < 1) throw new TypeError('Cassandra workflow protobuf group has an invalid field ID');
        if (nestedWireType === 4) {
          if (nestedFieldId !== fieldId) throw new TypeError('Cassandra workflow protobuf group terminator does not match');
          return offset;
        }
        offset = skipProtobufField(data, offset, nestedFieldId, nestedWireType);
      }
      throw new TypeError('Cassandra workflow protobuf group is unterminated');
    }
    case 4:
      throw new TypeError('Cassandra workflow protobuf has an unmatched group terminator');
    case 5:
      if (offset + 4 > data.byteLength) throw new TypeError('Cassandra workflow protobuf fixed32 field is truncated');
      return offset + 4;
    default:
      throw new TypeError(`Cassandra workflow protobuf wire type ${wireType} is invalid`);
  }
}

function replaceLengthDelimitedField(data: Uint8Array, fieldId: number, value: Uint8Array): Uint8Array {
  const preserved: Uint8Array[] = [];
  let offset = 0;
  while (offset < data.byteLength) {
    const fieldStart = offset;
    const tag = readProtobufVarint(data, offset);
    offset = tag.nextOffset;
    const currentFieldId = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (currentFieldId < 1 || currentFieldId > 536_870_911) {
      throw new TypeError('Cassandra workflow protobuf field ID is invalid');
    }
    if (currentFieldId === fieldId && wireType !== 2) {
      throw new TypeError(`Cassandra workflow protobuf field ${fieldId} must be length-delimited`);
    }
    offset = skipProtobufField(data, offset, currentFieldId, wireType);
    if (currentFieldId !== fieldId) preserved.push(data.subarray(fieldStart, offset));
  }
  const preservedLength = preserved.reduce((total, chunk) => total + chunk.byteLength, 0);
  const preservedData = new Uint8Array(preservedLength);
  offset = 0;
  for (const chunk of preserved) {
    preservedData.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return appendLengthDelimitedField(preservedData, fieldId, value);
}

function encodeInt64Varint(value: bigint): Uint8Array {
  let remaining = BigInt.asUintN(64, value);
  const bytes: number[] = [];
  while (remaining >= 0x80n) {
    bytes.push(Number((remaining & 0x7fn) | 0x80n));
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Uint8Array.from(bytes);
}

function replaceVarintField(data: Uint8Array, fieldId: number, value: bigint): Uint8Array {
  const preserved: Uint8Array[] = [];
  let offset = 0;
  while (offset < data.byteLength) {
    const fieldStart = offset;
    const tag = readProtobufVarint(data, offset);
    offset = tag.nextOffset;
    const currentFieldId = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (currentFieldId < 1 || currentFieldId > 536_870_911) {
      throw new TypeError('Cassandra workflow protobuf field ID is invalid');
    }
    if (currentFieldId === fieldId && wireType !== 0) {
      throw new TypeError(`Cassandra workflow protobuf field ${fieldId} must be a varint`);
    }
    offset = skipProtobufField(data, offset, currentFieldId, wireType);
    if (currentFieldId !== fieldId) preserved.push(data.subarray(fieldStart, offset));
  }
  const preservedLength = preserved.reduce((total, chunk) => total + chunk.byteLength, 0);
  const tag = encodeVarint(fieldId << 3);
  const encodedValue = encodeInt64Varint(value);
  const result = new Uint8Array(preservedLength + tag.byteLength + encodedValue.byteLength);
  offset = 0;
  for (const chunk of preserved) {
    result.set(chunk, offset);
    offset += chunk.byteLength;
  }
  result.set(tag, offset);
  result.set(encodedValue, offset + tag.byteLength);
  return result;
}

function removeProtobufField(data: Uint8Array, fieldId: number): Uint8Array {
  const preserved: Uint8Array[] = [];
  let offset = 0;
  while (offset < data.byteLength) {
    const fieldStart = offset;
    const tag = readProtobufVarint(data, offset);
    offset = tag.nextOffset;
    const currentFieldId = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (currentFieldId < 1 || currentFieldId > 536_870_911) {
      throw new TypeError('Cassandra workflow protobuf field ID is invalid');
    }
    offset = skipProtobufField(data, offset, currentFieldId, wireType);
    if (currentFieldId !== fieldId) preserved.push(data.subarray(fieldStart, offset));
  }
  const result = new Uint8Array(preserved.reduce((total, chunk) => total + chunk.byteLength, 0));
  offset = 0;
  for (const chunk of preserved) {
    result.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return result;
}

function lengthDelimitedField(data: Uint8Array, fieldId: number): Uint8Array | undefined {
  let offset = 0;
  let value: Uint8Array | undefined;
  while (offset < data.byteLength) {
    const tag = readProtobufVarint(data, offset);
    offset = tag.nextOffset;
    const currentFieldId = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (currentFieldId < 1 || currentFieldId > 536_870_911) {
      throw new TypeError('Cassandra workflow protobuf field ID is invalid');
    }
    if (currentFieldId === fieldId && wireType !== 2) {
      throw new TypeError(`Cassandra workflow protobuf field ${fieldId} must be length-delimited`);
    }
    if (wireType === 2) {
      const length = readProtobufVarint(data, offset);
      if (length.value > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new RangeError('Cassandra workflow protobuf field length is too large');
      }
      const start = length.nextOffset;
      const end = start + Number(length.value);
      if (end > data.byteLength) throw new TypeError('Cassandra workflow protobuf field is truncated');
      if (currentFieldId === fieldId) value = data.slice(start, end);
      offset = end;
    } else {
      offset = skipProtobufField(data, offset, currentFieldId, wireType);
    }
  }
  return value;
}

function timestampMessage(millisecondsValue: number): Uint8Array {
  if (!Number.isSafeInteger(millisecondsValue) || !Number.isFinite(new Date(millisecondsValue).getTime())) {
    throw new RangeError('Workflow timestamp must be a valid safe integer millisecond value');
  }
  const seconds = Math.floor(millisecondsValue / 1000);
  const nanos = (millisecondsValue - seconds * 1000) * 1_000_000;
  const encodedSeconds = encodeInt64Varint(BigInt(seconds));
  const encodedNanos = encodeInt64Varint(BigInt(nanos));
  const secondsTag = encodeVarint(8);
  const nanosTag = encodeVarint(16);
  const result = new Uint8Array(secondsTag.byteLength + encodedSeconds.byteLength + nanosTag.byteLength + encodedNanos.byteLength);
  let offset = 0;
  result.set(secondsTag, offset);
  offset += secondsTag.byteLength;
  result.set(encodedSeconds, offset);
  offset += encodedSeconds.byteLength;
  result.set(nanosTag, offset);
  offset += nanosTag.byteLength;
  result.set(encodedNanos, offset);
  return result;
}

function durationMessage(millisecondsValue: number): Uint8Array {
  if (!Number.isSafeInteger(millisecondsValue) || millisecondsValue < 0) {
    throw new RangeError('Workflow duration must be a non-negative safe integer in milliseconds');
  }
  const { seconds, nanos } = duration(millisecondsValue);
  const encodedSeconds = encodeInt64Varint(BigInt(seconds));
  const encodedNanos = encodeInt64Varint(BigInt(nanos));
  const secondsTag = encodeVarint(8);
  const nanosTag = encodeVarint(16);
  const result = new Uint8Array(secondsTag.byteLength + encodedSeconds.byteLength + nanosTag.byteLength + encodedNanos.byteLength);
  let offset = 0;
  result.set(secondsTag, offset);
  offset += secondsTag.byteLength;
  result.set(encodedSeconds, offset);
  offset += encodedSeconds.byteLength;
  result.set(nanosTag, offset);
  offset += nanosTag.byteLength;
  result.set(encodedNanos, offset);
  return result;
}

function replaceTimestampField(data: Uint8Array, fieldId: number, millisecondsValue: number | undefined): Uint8Array {
  return millisecondsValue === undefined
    ? removeProtobufField(data, fieldId)
    : replaceLengthDelimitedField(data, fieldId, timestampMessage(millisecondsValue));
}

function replaceStringField(data: Uint8Array, fieldId: number, value: string | undefined): Uint8Array {
  return value === undefined
    ? removeProtobufField(data, fieldId)
    : replaceLengthDelimitedField(data, fieldId, Buffer.from(value, 'utf8'));
}

function varintField(data: Uint8Array, fieldId: number): bigint | undefined {
  let offset = 0;
  let value: bigint | undefined;
  while (offset < data.byteLength) {
    const tag = readProtobufVarint(data, offset);
    offset = tag.nextOffset;
    const currentFieldId = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (currentFieldId < 1 || currentFieldId > 536_870_911) {
      throw new TypeError('Cassandra workflow protobuf field ID is invalid');
    }
    if (currentFieldId === fieldId && wireType !== 0) {
      throw new TypeError(`Cassandra workflow protobuf field ${fieldId} must be a varint`);
    }
    if (wireType === 0) {
      const parsed = readProtobufVarint(data, offset);
      offset = parsed.nextOffset;
      if (currentFieldId === fieldId) value = BigInt.asIntN(64, parsed.value);
    } else {
      offset = skipProtobufField(data, offset, currentFieldId, wireType);
    }
  }
  return value;
}

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function stringField(data: Uint8Array, fieldId: number): string | undefined {
  const value = lengthDelimitedField(data, fieldId);
  if (value === undefined) return undefined;
  try {
    return utf8Decoder.decode(value);
  } catch (error) {
    throw new TypeError(`Cassandra ActivityInfo field ${fieldId} is not valid UTF-8`, { cause: error });
  }
}

function timestampFieldMilliseconds(data: Uint8Array, fieldId: number): number | undefined {
  const value = lengthDelimitedField(data, fieldId);
  if (value === undefined) return undefined;
  const seconds = varintField(value, 1) ?? 0n;
  const nanos = Number(varintField(value, 2) ?? 0n);
  if (!Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
    throw new TypeError(`Cassandra ActivityInfo timestamp field ${fieldId} has invalid nanos`);
  }
  const millisecondsValue = Number(seconds) * 1000 + Math.floor(nanos / 1_000_000);
  if (!Number.isSafeInteger(millisecondsValue)) {
    throw new RangeError(`Cassandra ActivityInfo timestamp field ${fieldId} exceeds safe integer milliseconds`);
  }
  return millisecondsValue;
}

const rawNestedProtoMessages = new WeakMap<object, { typeName: string; data: Uint8Array }>();

function nestedProtoMessage(
  data: Uint8Array,
  fieldId: number,
  typeName: string,
  label: string,
): Record<string, unknown> | undefined {
  const encoded = lengthDelimitedField(data, fieldId);
  if (encoded === undefined) return undefined;
  const decoded = decodedMessage(encoded, persistenceProtoRoot.lookupType(typeName), label);
  rawNestedProtoMessages.set(decoded, { typeName, data: encoded });
  return decoded;
}

function encodeNestedProtoMessage(
  value: Record<string, unknown>,
  typeName: string,
  label: string,
): Uint8Array {
  const original = rawNestedProtoMessages.get(value);
  if (original?.typeName === typeName) return Uint8Array.from(original.data);
  try {
    return persistenceProtoRoot.lookupType(typeName).encode(value).finish();
  } catch (error) {
    throw new TypeError(`Cassandra ActivityInfo ${label} is invalid`, { cause: error });
  }
}

export function getCassandraActivityExecutionState(
  maps: CassandraWorkflowMutableStateMaps,
  key: Pick<WorkflowRecord, 'namespaceId' | 'workflowId' | 'runId'>,
  scheduledEventId: number,
): ActivityExecutionStateRecord | undefined {
  if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) return undefined;
  const encoded = maps.activities.values.get(BigInt(scheduledEventId));
  if (!encoded) return undefined;
  const storedScheduledEventId = varintField(encoded, 30);
  if (storedScheduledEventId !== undefined && storedScheduledEventId !== BigInt(scheduledEventId)) {
    throw new TypeError('Cassandra ActivityInfo scheduled event ID does not match its map key');
  }
  const startedAt = timestampFieldMilliseconds(encoded, 7);
  const scheduledAt = timestampFieldMilliseconds(encoded, 3);
  const requestId = stringField(encoded, 9);
  const startedEventId = varintField(encoded, 5) ?? 0n;
  const attempt = Number(varintField(encoded, 17) ?? 0n);
  if (!Number.isSafeInteger(attempt) || attempt < 0 || attempt > 2_147_483_647) {
    throw new RangeError('Cassandra ActivityInfo attempt is outside the safe int32 range');
  }
  const startedIdentity = stringField(encoded, 19);
  const lastAttemptCompleteTime = timestampFieldMilliseconds(encoded, 40);
  const workerControlTaskQueue = stringField(encoded, 51);
  const lastWorkerIdentity = stringField(encoded, 28);
  const lastFailure = nestedProtoMessage(
    encoded, 27, 'temporal.api.failure.v1.Failure', 'retry last failure',
  );
  const workerVersion = nestedProtoMessage(
    encoded, 37, 'temporal.api.common.v1.WorkerVersionStamp', 'last worker version stamp',
  );
  const eagerExecutionAccepted = varintField(encoded, 52) === 1n;
  const startedByPrincipal = nestedProtoMessage(
    encoded, 53, 'temporal.api.common.v1.ResolvedPrincipal', 'activity started-by principal',
  );
  const closedByPrincipal = nestedProtoMessage(
    encoded, 54, 'temporal.api.common.v1.ResolvedPrincipal', 'activity closed-by principal',
  );
  const lastWorkerPrincipal = nestedProtoMessage(
    encoded, 55, 'temporal.api.common.v1.ResolvedPrincipal', 'activity last-worker principal',
  );
  const principal = (value: Record<string, unknown> | undefined): ActivityExecutionPrincipalRecord | undefined => {
    if (!value || typeof value.type !== 'string' || typeof value.nameAtWriteTime !== 'string') return undefined;
    return value as unknown as ActivityExecutionPrincipalRecord;
  };
  const startedByPrincipalRecord = principal(startedByPrincipal);
  const closedByPrincipalRecord = principal(closedByPrincipal);
  const lastWorkerPrincipalRecord = principal(lastWorkerPrincipal);
  const started = startedAt !== undefined || Boolean(requestId) || startedEventId > 0n;
  return {
    ...key,
    scheduledEventId,
    attempt,
    state: started ? 'started' : 'scheduled',
    ...(startedAt === undefined ? {} : { startedAt }),
    ...(startedIdentity ? { identity: startedIdentity } : {}),
    ...(requestId ? { requestId } : {}),
    ...(scheduledAt === undefined ? {} : {
      currentAttemptScheduledTime: scheduledAt,
      ...(!started ? { nextAttemptScheduleTime: scheduledAt } : {}),
    }),
    ...(lastFailure ? { lastFailure } : {}),
    ...(lastWorkerIdentity ? { lastWorkerIdentity } : {}),
    ...(lastAttemptCompleteTime === undefined ? {} : { lastAttemptCompleteTime }),
    ...(workerControlTaskQueue ? { workerControlTaskQueue } : {}),
    ...(workerVersion ? { workerVersion } : {}),
    ...(eagerExecutionAccepted ? { eagerExecutionAccepted: true } : {}),
    ...(startedByPrincipalRecord ? { startedByPrincipal: startedByPrincipalRecord } : {}),
    ...(closedByPrincipalRecord ? { closedByPrincipal: closedByPrincipalRecord } : {}),
    ...(lastWorkerPrincipalRecord ? { lastWorkerPrincipal: lastWorkerPrincipalRecord } : {}),
  };
}

export function setCassandraActivityExecutionState(
  maps: CassandraWorkflowMutableStateMaps,
  state: ActivityExecutionStateRecord,
): CassandraWorkflowMutableStateMaps {
  if (!Number.isSafeInteger(state.scheduledEventId) || state.scheduledEventId < 1 ||
    !Number.isSafeInteger(state.attempt) || state.attempt < 0 || state.attempt > 2_147_483_647) {
    throw new RangeError('Cassandra ActivityInfo scheduled event ID and attempt must be safe non-negative integers');
  }
  let encoded: Uint8Array<ArrayBufferLike> = Uint8Array.from(
    maps.activities.values.get(BigInt(state.scheduledEventId)) ?? new Uint8Array(),
  );
  encoded = replaceVarintField(encoded, 30, BigInt(state.scheduledEventId));
  encoded = replaceVarintField(encoded, 17, BigInt(state.attempt));
  encoded = replaceTimestampField(
    encoded, 3, state.currentAttemptScheduledTime ?? state.nextAttemptScheduleTime,
  );
  encoded = replaceTimestampField(encoded, 40, state.lastAttemptCompleteTime);
  encoded = replaceStringField(encoded, 28, state.lastWorkerIdentity);
  encoded = state.lastFailure === undefined
    ? removeProtobufField(encoded, 27)
    : replaceLengthDelimitedField(encoded, 27,
      encodeNestedProtoMessage(state.lastFailure, 'temporal.api.failure.v1.Failure', 'retry last failure'));
  if (state.eagerExecutionAccepted === true) encoded = replaceVarintField(encoded, 52, 1n);
  else if (state.eagerExecutionAccepted === false) encoded = removeProtobufField(encoded, 52);
  if (state.startedByPrincipal !== undefined) {
    encoded = replaceLengthDelimitedField(encoded, 53, encodeNestedProtoMessage(
      state.startedByPrincipal as unknown as Record<string, unknown>,
      'temporal.api.common.v1.ResolvedPrincipal', 'activity started-by principal',
    ));
  }
  if (state.closedByPrincipal !== undefined) {
    encoded = replaceLengthDelimitedField(encoded, 54, encodeNestedProtoMessage(
      state.closedByPrincipal as unknown as Record<string, unknown>,
      'temporal.api.common.v1.ResolvedPrincipal', 'activity closed-by principal',
    ));
  }
  if (state.lastWorkerPrincipal === null) encoded = removeProtobufField(encoded, 55);
  else if (state.lastWorkerPrincipal !== undefined) {
    encoded = replaceLengthDelimitedField(encoded, 55, encodeNestedProtoMessage(
      state.lastWorkerPrincipal as unknown as Record<string, unknown>,
      'temporal.api.common.v1.ResolvedPrincipal', 'activity last-worker principal',
    ));
  }
  if (state.workerVersion !== undefined) {
    encoded = replaceLengthDelimitedField(encoded, 37, encodeNestedProtoMessage(
      state.workerVersion, 'temporal.api.common.v1.WorkerVersionStamp', 'last worker version stamp',
    ));
  } else if (state.state === 'started') {
    encoded = removeProtobufField(encoded, 37);
  }
  if (state.state === 'started') {
    if (state.startedAt === undefined || !state.requestId) {
      throw new TypeError('A started Cassandra ActivityInfo requires startedAt and requestId');
    }
    encoded = replaceVarintField(encoded, 5, 0n);
    encoded = replaceLengthDelimitedField(encoded, 7, timestampMessage(state.startedAt));
    encoded = replaceLengthDelimitedField(encoded, 9, Buffer.from(state.requestId, 'utf8'));
    encoded = state.identity === undefined
      ? removeProtobufField(encoded, 19)
      : replaceLengthDelimitedField(encoded, 19, Buffer.from(state.identity, 'utf8'));
    encoded = replaceStringField(encoded, 51, state.workerControlTaskQueue);
  } else {
    encoded = removeProtobufField(encoded, 5);
    encoded = removeProtobufField(encoded, 7);
    encoded = removeProtobufField(encoded, 9);
    encoded = removeProtobufField(encoded, 19);
    encoded = removeProtobufField(encoded, 51);
  }
  const values = new Map(maps.activities.values);
  values.set(BigInt(state.scheduledEventId), encoded);
  return { ...maps, activities: { ...maps.activities, values } };
}

/** Adds the newly created active History branch to the official execution-info protobuf. */
export function attachCassandraWorkflowHistoryBranch(
  snapshot: CassandraWorkflowMutableStateSnapshot,
  branchToken: Uint8Array,
  items: readonly CassandraWorkflowVersionHistoryItem[],
): CassandraWorkflowMutableStateSnapshot {
  if (snapshot.executionInfo.encoding !== 'proto3') {
    throw new TypeError('Cassandra workflow execution info must use proto3 encoding');
  }
  if (!(branchToken instanceof Uint8Array) || branchToken.byteLength === 0) {
    throw new TypeError('Cassandra workflow History branch token must contain protobuf bytes');
  }
  if (decodeCassandraHistoryBranchToken(branchToken).treeId !== recordRunId(snapshot)) {
    throw new TypeError('Cassandra workflow History branch tree ID must match its run ID');
  }
  if (items.length === 0) throw new TypeError('Cassandra workflow History version history must contain an item');
  const historyItems = items.map(item => {
    const eventId = cassandraInt64(item.eventId, 'History event ID');
    const version = cassandraInt64(item.version, 'History event version');
    if (eventId < 1n) throw new RangeError('Cassandra workflow History version item is invalid');
    return { eventId, version };
  });

  const info = decodedMessage(snapshot.executionInfo.data, WorkflowExecutionInfoProto, 'execution info');
  if (info.versionHistories) {
    throw new Error('New Cassandra workflow execution already has History version histories');
  }
  return setCassandraWorkflowVersionHistories(snapshot, {
    currentVersionHistoryIndex: 0,
    histories: [{ branchToken: Uint8Array.from(branchToken), items: historyItems }],
  });
}

function recordRunId(snapshot: CassandraWorkflowMutableStateSnapshot): string {
  return snapshot.runId.toLowerCase();
}

function decodeWorkflowVersionHistories(value: unknown): {
  currentVersionHistoryIndex: number;
  histories: CassandraWorkflowVersionHistory[];
} | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'object') throw new TypeError('Cassandra workflow version histories are invalid');
  const historiesValue = (value as Record<string, unknown>).histories ?? [];
  if (!Array.isArray(historiesValue)) throw new TypeError('Cassandra workflow version histories must be a list');
  const histories = historiesValue.map((history, historyIndex): CassandraWorkflowVersionHistory => {
    if (!history || typeof history !== 'object') {
      throw new TypeError(`Cassandra workflow version history ${historyIndex} is invalid`);
    }
    const item = history as Record<string, unknown>;
    if (!(item.branchToken instanceof Uint8Array) || item.branchToken.byteLength === 0) {
      throw new TypeError(`Cassandra workflow version history ${historyIndex} has no branch token`);
    }
    const itemsValue = item.items ?? [];
    if (!Array.isArray(itemsValue)) {
      throw new TypeError(`Cassandra workflow version history ${historyIndex} items must be a list`);
    }
    let previousEventId = 0n;
    let previousVersion: bigint | undefined;
    const items = itemsValue.map((versionItem, itemIndex): CassandraWorkflowVersionHistoryItem => {
      if (!versionItem || typeof versionItem !== 'object') {
        throw new TypeError(`Cassandra workflow version history item ${historyIndex}:${itemIndex} is invalid`);
      }
      const itemRecord = versionItem as Record<string, unknown>;
      const eventId = cassandraInt64(itemRecord.eventId, 'version history event ID');
      const version = cassandraInt64(itemRecord.version, 'version history version');
      if (eventId < 1n || eventId <= previousEventId ||
        (previousVersion !== undefined && version < previousVersion)) {
        throw new RangeError(`Cassandra workflow version history item ${historyIndex}:${itemIndex} is out of order`);
      }
      previousEventId = eventId;
      previousVersion = version;
      return { eventId, version };
    });
    if (items.length === 0) throw new TypeError(`Cassandra workflow version history ${historyIndex} has no items`);
    return { branchToken: Uint8Array.from(item.branchToken), items };
  });
  const currentVersionHistoryIndex = Number((value as Record<string, unknown>).currentVersionHistoryIndex ?? 0);
  if (!Number.isSafeInteger(currentVersionHistoryIndex) || currentVersionHistoryIndex < 0 ||
    currentVersionHistoryIndex >= histories.length) {
    throw new RangeError('Cassandra workflow current version history index is invalid');
  }
  return { currentVersionHistoryIndex, histories };
}

function decodeWorkflowVersioningInfo(executionInfo: Uint8Array): {
  revisionNumber: number;
  transitionActive: boolean;
  transitionTarget?: WorkflowRecord['versioningTransitionTarget'];
} {
  const info = lengthDelimitedField(executionInfo, 98);
  if (info === undefined) return { revisionNumber: 0, transitionActive: false };
  const revisionNumber = Number(varintField(info, 8) ?? 0n);
  if (!Number.isSafeInteger(revisionNumber) || revisionNumber < 0) {
    throw new RangeError('Cassandra workflow versioning revision number exceeds the safe integer range');
  }
  const versionTransition = lengthDelimitedField(info, 6);
  if (versionTransition !== undefined) {
    const deploymentVersion = lengthDelimitedField(versionTransition, 2);
    if (deploymentVersion === undefined) return { revisionNumber, transitionActive: true, transitionTarget: null };
    const buildId = stringField(deploymentVersion, 1) ?? '';
    const deploymentName = stringField(deploymentVersion, 2) ?? '';
    if (!buildId || !deploymentName) {
      throw new TypeError('Cassandra workflow version transition target is incomplete');
    }
    return { revisionNumber, transitionActive: true, transitionTarget: { buildId, deploymentName } };
  }
  const legacyTransition = lengthDelimitedField(info, 4);
  if (legacyTransition === undefined) return { revisionNumber, transitionActive: false };
  const deployment = lengthDelimitedField(legacyTransition, 1);
  if (deployment === undefined) return { revisionNumber, transitionActive: true, transitionTarget: null };
  const deploymentName = stringField(deployment, 1) ?? '';
  const buildId = stringField(deployment, 2) ?? '';
  if (!deploymentName || !buildId) {
    throw new TypeError('Cassandra workflow legacy deployment transition target is incomplete');
  }
  return { revisionNumber, transitionActive: true, transitionTarget: { deploymentName, buildId } };
}

export function readCassandraWorkflowVersionHistories(
  snapshot: CassandraWorkflowMutableStateSnapshot,
): CassandraDecodedWorkflowRecord['historyVersionHistories'] {
  if (snapshot.executionInfo.encoding !== 'proto3') {
    throw new TypeError('Cassandra workflow execution info must use proto3 encoding');
  }
  const info = decodedMessage(snapshot.executionInfo.data, WorkflowExecutionInfoProto, 'execution info');
  const histories = decodeWorkflowVersionHistories(info.versionHistories);
  if (histories?.histories.some(history =>
    decodeCassandraHistoryBranchToken(history.branchToken).treeId !== recordRunId(snapshot))) {
    throw new TypeError('Cassandra workflow History branch tree ID does not match its run ID');
  }
  return histories;
}

export function setCassandraWorkflowVersionHistories(
  snapshot: CassandraWorkflowMutableStateSnapshot,
  histories: NonNullable<CassandraDecodedWorkflowRecord['historyVersionHistories']>,
): CassandraWorkflowMutableStateSnapshot {
  if (snapshot.executionInfo.encoding !== 'proto3') {
    throw new TypeError('Cassandra workflow execution info must use proto3 encoding');
  }
  const encodedHistories = VersionHistoriesProto.encode({
    currentVersionHistoryIndex: histories.currentVersionHistoryIndex,
    histories: histories.histories.map(history => ({
      branchToken: Uint8Array.from(history.branchToken),
      items: history.items.map(item => ({
        eventId: cassandraInt64(item.eventId, 'version history event ID').toString(),
        version: cassandraInt64(item.version, 'version history version').toString(),
      })),
    })),
  }).finish();
  const normalized = decodeWorkflowVersionHistories(VersionHistoriesProto.decode(encodedHistories));
  if (!normalized) throw new TypeError('Cassandra workflow version histories are missing');
  if (normalized.histories.some(history =>
    decodeCassandraHistoryBranchToken(history.branchToken).treeId !== recordRunId(snapshot))) {
    throw new TypeError('Cassandra workflow History branch tree ID does not match its run ID');
  }
  return {
    ...snapshot,
    executionInfo: {
      ...snapshot.executionInfo,
      data: replaceLengthDelimitedField(snapshot.executionInfo.data, 54, encodedHistories),
    },
  };
}

function workflowExecutionState(status: WorkflowStatus): number {
  return status === 'running' || status === 'paused' ? 2 : 3;
}

export interface CassandraWorkflowRecordMutation {
  status: WorkflowStatus;
  nextEventId: bigint;
  databaseRecordVersion: bigint;
  workflowLastWriteVersion: bigint;
  historySizeBytes: bigint;
  stateTransitionCount: bigint;
  closeTime?: number | null;
  stickyTaskQueue?: string;
  stickyScheduleToStartTimeoutMs?: number;
  workflowTaskAttempt?: number;
  workflowTaskAttemptsSinceLastSuccess?: number;
  workflowTaskHeartbeatStartedAt?: number | null;
  transientWorkflowTaskHistory?: { attempt: number; events: Uint8Array[] } | null;
  versioningRevisionNumber?: number;
  versioningTransition?: WorkflowVersioningTransitionUpdate;
}

function workerDeploymentVersionMessage(target: { deploymentName: string; buildId: string }): Uint8Array {
  if (!target.deploymentName.trim() || !target.buildId.trim()) {
    throw new TypeError('Workflow versioning transition target requires a deployment name and build ID');
  }
  let encoded: Uint8Array<ArrayBufferLike> = new Uint8Array();
  encoded = replaceStringField(encoded, 1, target.buildId);
  return replaceStringField(encoded, 2, target.deploymentName);
}

function updateWorkflowVersioningInfo(
  executionInfo: Uint8Array,
  mutation: Pick<CassandraWorkflowRecordMutation, 'versioningRevisionNumber' | 'versioningTransition'>,
): Uint8Array {
  if (mutation.versioningRevisionNumber === undefined && mutation.versioningTransition === undefined) return executionInfo;
  let versioningInfo: Uint8Array<ArrayBufferLike> = Uint8Array.from(
    lengthDelimitedField(executionInfo, 98) ?? new Uint8Array(),
  );
  if (mutation.versioningRevisionNumber !== undefined) {
    if (!Number.isSafeInteger(mutation.versioningRevisionNumber) || mutation.versioningRevisionNumber < 0) {
      throw new RangeError('Workflow versioning revision number must be a non-negative safe integer');
    }
    versioningInfo = replaceVarintField(versioningInfo, 8, BigInt(mutation.versioningRevisionNumber));
  }
  if (mutation.versioningTransition !== undefined) {
    const transition = mutation.versioningTransition;
    if (typeof transition.active !== 'boolean') throw new TypeError('Workflow versioning transition must specify active');
    versioningInfo = removeProtobufField(versioningInfo, 4);
    if (!transition.active) {
      versioningInfo = removeProtobufField(versioningInfo, 6);
    } else {
      let versionTransition: Uint8Array<ArrayBufferLike> = new Uint8Array();
      if (transition.target != null) {
        versionTransition = replaceLengthDelimitedField(
          versionTransition, 2, workerDeploymentVersionMessage(transition.target),
        );
      }
      versioningInfo = replaceLengthDelimitedField(versioningInfo, 6, versionTransition);
    }
  }
  return replaceLengthDelimitedField(executionInfo, 98, versioningInfo);
}

/** Updates the mutable execution fields while preserving protobuf fields this codec does not model. */
export function updateCassandraWorkflowRecordSnapshot(
  snapshot: CassandraWorkflowMutableStateSnapshot,
  mutation: CassandraWorkflowRecordMutation,
): CassandraWorkflowMutableStateSnapshot {
  if (snapshot.executionInfo.encoding !== 'proto3' || snapshot.executionState.encoding !== 'proto3') {
    throw new TypeError('Cassandra workflow execution blobs must use proto3 encoding');
  }
  const nextEventId = cassandraInt64(mutation.nextEventId, 'next event ID');
  const databaseRecordVersion = cassandraInt64(mutation.databaseRecordVersion, 'db_record_version');
  const workflowLastWriteVersion = cassandraInt64(mutation.workflowLastWriteVersion, 'workflow_last_write_version');
  const historySizeBytes = cassandraInt64(mutation.historySizeBytes, 'history size');
  const stateTransitionCount = cassandraInt64(mutation.stateTransitionCount, 'state transition count');
  if (nextEventId < 1n || databaseRecordVersion < 1n || workflowLastWriteVersion < 0n ||
    historySizeBytes < 0n || stateTransitionCount < 0n) {
    throw new RangeError('Cassandra workflow mutable-state counters are invalid');
  }
  const status = workflowStatusEnum[protoStatusByDomainStatus[mutation.status]];
  if (typeof status !== 'number' || !Number.isSafeInteger(status)) {
    throw new TypeError(`Temporal workflow status ${mutation.status} has no protobuf value`);
  }

  let executionInfo: Uint8Array = Uint8Array.from(snapshot.executionInfo.data);
  const previousStats = lengthDelimitedField(executionInfo, 56) ?? new Uint8Array();
  const nextStats = replaceVarintField(previousStats, 1, historySizeBytes);
  executionInfo = replaceLengthDelimitedField(executionInfo, 56, nextStats);
  executionInfo = replaceVarintField(executionInfo, 59, stateTransitionCount);
  if (mutation.stickyTaskQueue !== undefined) {
    executionInfo = replaceStringField(executionInfo, 33, mutation.stickyTaskQueue);
  }
  if (mutation.stickyScheduleToStartTimeoutMs !== undefined) {
    executionInfo = mutation.stickyScheduleToStartTimeoutMs === 0
      ? removeProtobufField(executionInfo, 34)
      : replaceLengthDelimitedField(executionInfo, 34, durationMessage(mutation.stickyScheduleToStartTimeoutMs));
  }
  if (mutation.workflowTaskAttemptsSinceLastSuccess !== undefined) {
    const attempts = mutation.workflowTaskAttemptsSinceLastSuccess;
    if (!Number.isSafeInteger(attempts) || attempts < 0 || attempts > 2_147_483_647) {
      throw new RangeError('Workflow task attempts since last success must be a non-negative int32');
    }
    executionInfo = replaceVarintField(executionInfo, 111, BigInt(attempts));
  }
  if (mutation.workflowTaskAttempt !== undefined) {
    const attempt = mutation.workflowTaskAttempt;
    if (!Number.isSafeInteger(attempt) || attempt < 1 || attempt > 2_147_483_647) {
      throw new RangeError('Workflow task attempt must be a positive int32');
    }
    executionInfo = replaceVarintField(executionInfo, 26, BigInt(attempt));
  }
  if (mutation.workflowTaskHeartbeatStartedAt !== undefined) {
    executionInfo = replaceTimestampField(executionInfo, 200, mutation.workflowTaskHeartbeatStartedAt ?? undefined);
  }
  // Keep the uncommitted suffix with the execution so it survives a History process restart.
  if (mutation.transientWorkflowTaskHistory !== undefined) {
    executionInfo = removeProtobufField(executionInfo, transientWorkflowTaskHistoryField);
    if (mutation.transientWorkflowTaskHistory) {
      const { attempt, events } = mutation.transientWorkflowTaskHistory;
      const data = Buffer.from(JSON.stringify({ attempt, events: events.map(event => Buffer.from(event).toString('base64')) }));
      executionInfo = appendLengthDelimitedField(executionInfo, transientWorkflowTaskHistoryField, data);
    }
  }
  executionInfo = updateWorkflowVersioningInfo(executionInfo, mutation);
  if (mutation.closeTime === null) {
    executionInfo = removeProtobufField(executionInfo, 66);
  } else if (mutation.closeTime !== undefined) {
    executionInfo = replaceLengthDelimitedField(executionInfo, 66, timestampMessage(mutation.closeTime));
  }

  let executionState: Uint8Array = Uint8Array.from(snapshot.executionState.data);
  executionState = replaceVarintField(executionState, 3, BigInt(workflowExecutionState(mutation.status)));
  executionState = replaceVarintField(executionState, 4, BigInt(status));

  const { checksum: _checksum, ...snapshotWithoutChecksum } = snapshot;
  return {
    ...snapshotWithoutChecksum,
    executionInfo: { ...snapshot.executionInfo, data: executionInfo },
    executionState: { ...snapshot.executionState, data: executionState },
    nextEventId,
    databaseRecordVersion,
    workflowLastWriteVersion,
    workflowState: workflowExecutionState(mutation.status),
  };
}

export function encodeCassandraWorkflowRecord(
  record: CassandraDecodedWorkflowRecord,
  options: CassandraWorkflowRecordCodecOptions,
): CassandraWorkflowMutableStateSnapshot {
  const shardId = record.historyShardId ?? workflowHistoryShardId(
    record.namespaceId,
    record.workflowId,
    options.historyShardCount ?? DEFAULT_HISTORY_SHARD_COUNT,
  );
  const status = workflowStatusEnum[protoStatusByDomainStatus[record.status]];
  if (!Number.isSafeInteger(status)) throw new TypeError(`Temporal workflow status ${record.status} has no protobuf value`);
  const stateTransitionCount = cassandraInt64(record.stateTransitionCount ?? 1, 'state transition count');
  const workflowTaskAttemptsSinceLastSuccess = record.workflowTaskAttemptsSinceLastSuccess ?? 0;
  if (!Number.isSafeInteger(workflowTaskAttemptsSinceLastSuccess) || workflowTaskAttemptsSinceLastSuccess < 0) {
    throw new RangeError('Workflow task attempts since last success must be a non-negative safe integer');
  }
  if (record.workflowTaskAttempt !== undefined && (!Number.isSafeInteger(record.workflowTaskAttempt) ||
    record.workflowTaskAttempt < 1 || record.workflowTaskAttempt > 2_147_483_647)) {
    throw new RangeError('Workflow task attempt must be a positive int32');
  }

  const info = WorkflowExecutionInfoProto.encode({
    namespaceId: record.namespaceId,
    workflowId: record.workflowId,
    taskQueue: record.taskQueue,
    workflowTypeName: record.workflowType,
    startTime: timestamp(record.startTime),
    stickyTaskQueue: record.stickyTaskQueue,
    stickyScheduleToStartTimeout: duration(record.stickyScheduleToStartTimeoutMs),
    executionStats: { historySize: cassandraInt64(record.historySizeBytes ?? 0, 'history size').toString() },
    stateTransitionCount: stateTransitionCount.toString(),
    ...(record.executionTime === undefined ? {} : { executionTime: timestamp(record.executionTime) }),
    ...(record.closeTime === null ? {} : { closeTime: timestamp(record.closeTime) }),
    workflowTaskAttemptsSinceLastSuccess,
    ...(record.workflowTaskAttempt === undefined ? {} : { workflowTaskAttempt: record.workflowTaskAttempt }),
    ...(record.workflowTaskHeartbeatStartedAt === undefined ? {} : {
      workflowTaskHeartbeatStartedAt: timestamp(record.workflowTaskHeartbeatStartedAt),
    }),
  }).finish();
  const state = WorkflowExecutionStateProto.encode({
    createRequestId: options.requestId ?? '',
    runId: record.runId,
    state: workflowExecutionState(record.status),
    status,
    startTime: timestamp(record.startTime),
    firstExecutionRunId: record.runId,
  }).finish();

  let snapshot: CassandraWorkflowMutableStateSnapshot = {
    shardId,
    namespaceId: record.namespaceId,
    workflowId: record.workflowId,
    runId: record.runId,
    executionInfo: { data: updateWorkflowVersioningInfo(info, {
      ...(record.versioningRevisionNumber === undefined
        ? {} : { versioningRevisionNumber: record.versioningRevisionNumber }),
      ...(record.versioningTransitionActive === undefined ? {} : {
        versioningTransition: {
          active: record.versioningTransitionActive,
          ...(record.versioningTransitionTarget === undefined ? {} : { target: record.versioningTransitionTarget }),
        },
      }),
    }), encoding: 'proto3' },
    executionState: { data: state, encoding: 'proto3' },
    nextEventId: cassandraInt64(record.nextEventId, 'next event ID'),
    databaseRecordVersion: cassandraInt64(options.databaseRecordVersion ?? stateTransitionCount, 'database record version'),
    workflowLastWriteVersion: cassandraInt64(options.workflowLastWriteVersion, 'workflow last write version'),
    workflowState: workflowExecutionState(record.status),
    maps: emptyCassandraWorkflowMutableStateMaps(),
  };

  if (record.historyVersionHistories) {
    snapshot = setCassandraWorkflowVersionHistories(snapshot, record.historyVersionHistories);
  }
  if (record.currentHistoryBranchToken !== undefined) {
    const histories = readCassandraWorkflowVersionHistories(snapshot);
    const currentHistory = histories?.histories[histories.currentVersionHistoryIndex];
    if (!currentHistory || !Buffer.from(currentHistory.branchToken).equals(Buffer.from(record.currentHistoryBranchToken))) {
      throw new TypeError('Cassandra workflow current History branch token must match its version histories');
    }
  }
  return snapshot;
}

export function decodeCassandraWorkflowRecord(record: CassandraWorkflowExecutionRecord): CassandraDecodedWorkflowRecord {
  if (record.executionInfo.encoding !== 'proto3' || record.executionState.encoding !== 'proto3') {
    throw new TypeError('Cassandra workflow execution blobs must use proto3 encoding');
  }
  const info = decodedMessage(record.executionInfo.data, WorkflowExecutionInfoProto, 'execution info');
  const state = decodedMessage(record.executionState.data, WorkflowExecutionStateProto, 'execution state');
  if (String(info.namespaceId ?? '') !== record.namespaceId || String(info.workflowId ?? '') !== record.workflowId ||
    String(state.runId ?? '') !== record.runId) {
    throw new TypeError('Cassandra workflow protobuf identity does not match its execution key');
  }

  const statusValue = Number(state.status ?? 0);
  const status = domainStatusByProtoStatus.get(statusValue);
  if (!status) throw new TypeError(`Cassandra workflow status ${statusValue} is unsupported`);
  const executionStats = info.executionStats && typeof info.executionStats === 'object'
    ? info.executionStats as Record<string, unknown>
    : {};
  const stickyTimeout = info.stickyScheduleToStartTimeout && typeof info.stickyScheduleToStartTimeout === 'object'
    ? info.stickyScheduleToStartTimeout as Record<string, unknown>
    : {};
  const stickyTimeoutSeconds = cassandraInt64(stickyTimeout.seconds ?? 0, 'sticky timeout seconds');
  const stickyTimeoutNanos = Number(stickyTimeout.nanos ?? 0);
  if (stickyTimeoutSeconds < 0n || !Number.isInteger(stickyTimeoutNanos) ||
    stickyTimeoutNanos < 0 || stickyTimeoutNanos >= 1_000_000_000) {
    throw new TypeError('Cassandra workflow sticky schedule-to-start timeout is invalid');
  }
  const stickyTimeoutMs = Number(stickyTimeoutSeconds) * 1000 + Math.floor(stickyTimeoutNanos / 1_000_000);
  const startTime = milliseconds(state.startTime ?? info.startTime, 'start time');
  if (startTime === undefined) throw new TypeError('Cassandra workflow start time is missing');
  const executionTime = milliseconds(info.executionTime, 'execution time');
  const closeTime = milliseconds(info.closeTime, 'close time');
  const historySizeBytes = Number(cassandraInt64(executionStats.historySize ?? 0, 'history size'));
  const historyVersionHistories = decodeWorkflowVersionHistories(info.versionHistories);
  if (historyVersionHistories?.histories.some(history =>
    decodeCassandraHistoryBranchToken(history.branchToken).treeId !== record.runId.toLowerCase())) {
    throw new TypeError('Cassandra workflow History branch tree ID does not match its run ID');
  }
  const currentHistory = historyVersionHistories?.histories[historyVersionHistories.currentVersionHistoryIndex];
  const startVersion = currentHistory?.items[0]?.version;
  const startFailoverVersion = startVersion === undefined ? undefined : Number(startVersion);
  if (startFailoverVersion !== undefined && (!Number.isSafeInteger(startFailoverVersion) || startFailoverVersion < 0)) {
    throw new RangeError('Cassandra workflow start failover version exceeds the safe integer range');
  }
  const stateTransitionCount = Number(cassandraInt64(info.stateTransitionCount ?? 0, 'state transition count'));
  const storedNextEventId = Number(record.nextEventId);
  const transientData = lengthDelimitedField(record.executionInfo.data, transientWorkflowTaskHistoryField);
  let transientWorkflowTaskHistory: Uint8Array[] | undefined;
  let transientWorkflowTask: WorkflowRecord['transientWorkflowTask'];
  if (transientData) {
    const value = JSON.parse(Buffer.from(transientData).toString('utf8')) as { attempt: number; events: string[] };
    if (!Number.isSafeInteger(value.attempt) || value.attempt < 2 || !Array.isArray(value.events) || value.events.length !== 2 ||
      !value.events.every(event => typeof event === 'string')) {
      throw new TypeError('Cassandra workflow transient task history is invalid');
    }
    const events = value.events.map(event => new Uint8Array(Buffer.from(event, 'base64')));
    if (historyEventId(events[0]!) !== storedNextEventId || historyEventId(events[1]!) !== storedNextEventId + 1 ||
      historyEventType(events[0]!) !== EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED ||
      historyEventType(events[1]!) !== EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      throw new TypeError('Cassandra workflow transient task history has invalid events');
    }
    transientWorkflowTaskHistory = events;
    transientWorkflowTask = { scheduledEventId: storedNextEventId, startedEventId: storedNextEventId + 1, attempt: value.attempt };
  }
  const nextEventId = storedNextEventId + (transientWorkflowTask ? 2 : 0);
  const workflowTaskAttemptsSinceLastSuccess = Number(info.workflowTaskAttemptsSinceLastSuccess ?? 0);
  const workflowTaskAttempt = Number(info.workflowTaskAttempt ?? 0);
  const workflowTaskHeartbeatStartedAt = milliseconds(
    info.workflowTaskHeartbeatStartedAt, 'workflow task heartbeat started at',
  );
  const versioningInfo = decodeWorkflowVersioningInfo(record.executionInfo.data);
  if (!Number.isSafeInteger(historySizeBytes) || historySizeBytes < 0 ||
    !Number.isSafeInteger(stateTransitionCount) || stateTransitionCount < 0 ||
    !Number.isSafeInteger(stickyTimeoutMs) || !Number.isSafeInteger(nextEventId) || nextEventId < 1 ||
    !Number.isSafeInteger(workflowTaskAttemptsSinceLastSuccess) || workflowTaskAttemptsSinceLastSuccess < 0 ||
    !Number.isSafeInteger(workflowTaskAttempt) || workflowTaskAttempt < 0) {
    throw new RangeError('Cassandra workflow counters exceed safe integer range');
  }

  return {
    namespaceId: record.namespaceId,
    workflowId: record.workflowId,
    runId: record.runId,
    historyShardId: record.shardId,
    workflowType: String(info.workflowTypeName ?? ''),
    taskQueue: String(info.taskQueue ?? ''),
    stickyTaskQueue: String(info.stickyTaskQueue ?? ''),
    stickyScheduleToStartTimeoutMs: stickyTimeoutMs,
    status,
    nextEventId,
    startTime,
    ...(startFailoverVersion === undefined ? {} : { startFailoverVersion }),
    ...(executionTime === undefined ? {} : { executionTime }),
    closeTime: closeTime ?? null,
    historySizeBytes,
    stateTransitionCount,
    workflowTaskAttemptsSinceLastSuccess,
    ...(workflowTaskAttempt === 0 ? {} : { workflowTaskAttempt }),
    ...(transientWorkflowTask ? { transientWorkflowTask, transientWorkflowTaskHistory: transientWorkflowTaskHistory! } : {}),
    ...(workflowTaskHeartbeatStartedAt === undefined ? {} : { workflowTaskHeartbeatStartedAt }),
    versioningRevisionNumber: versioningInfo.revisionNumber,
    versioningTransitionActive: versioningInfo.transitionActive,
    ...(versioningInfo.transitionTarget === undefined ? {} : {
      versioningTransitionTarget: versioningInfo.transitionTarget,
    }),
    ...(historyVersionHistories ? {
      currentHistoryBranchToken:
        historyVersionHistories.histories[historyVersionHistories.currentVersionHistoryIndex]!.branchToken,
      historyVersionHistories,
    } : {}),
  };
}

export function readCassandraWorkflowCreateRequestId(executionState: CassandraDataBlob): string {
  if (executionState.encoding !== 'proto3') {
    throw new TypeError('Cassandra workflow execution state must use proto3 encoding');
  }
  const state = decodedMessage(executionState.data, WorkflowExecutionStateProto, 'execution state');
  const requestId = state.createRequestId ?? '';
  if (typeof requestId !== 'string') throw new TypeError('Cassandra workflow create request ID is invalid');
  return requestId;
}
