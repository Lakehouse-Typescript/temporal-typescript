import { createHash, randomUUID } from 'node:crypto';
import { isTransientStoreError } from '../persistence/transient-store-errors.js';
import { status, type UntypedServiceImplementation } from '@grpc/grpc-js';
import { temporal } from '../temporal-proto.js';
import { compareStringsOrdinal } from '../string-order.js';
import {
  SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT_MS,
  type ActivityExecutionPrincipalRecord,
  type LeasedTask,
  type MatchingTaskKind,
  type MatchingTaskSnapshot,
  type SpeculativeWorkflowTask,
  type WorkerVersioningProjectionPayload,
} from '../domain.js';
import type { TemporalHistoryClient } from '../history/history-client.js';
import {
  matchingMaxPendingDispatchBytes,
  matchingMaxPendingDispatches,
  RpcError,
  unary,
  type RpcCallContext,
} from '../transport/grpc.js';
import { principalFromMetadata } from '../transport/authorization.js';
import { monotonicNow } from '../timers.js';
import {
  toMatchingActivityTaskQueueResponse,
  toMatchingNexusTaskQueueResponse,
  toMatchingWorkflowTaskQueueResponse,
} from './matching-protocol.js';
import {
  matchingFairCandidates,
  matchingFairnessCandidatePageSize,
  matchingTaskKindsForQueueType,
  matchingTaskPollerHistoryMs,
  type AsyncMatchingTaskStore,
  type MatchingTaskCandidatePage,
  type MatchingTaskCandidateCursor,
  type MatchingFairnessProbeState,
  type MatchingTaskCandidatePageQuery,
  type MatchingTaskQueueQuery,
} from './matching-task-store.js';
import type { TemporalMatchingClient } from './matching-client.js';
import { evaluateFifoCandidatePage, evaluateFifoMatchingCandidates, fifoInitialCandidatePageSize } from './matching-candidate-evaluation.js';
import { workerCommandTaskToken } from './worker-command-token.js';
import { nexusDispatchTaskToken } from './nexus-dispatch-token.js';
import {
  PollerScalingController,
  type PollerScalingDecision,
  type PollerScalingTaskType,
} from './poller-scaling.js';
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import {
  matchingTaskQueueNearestActiveAncestor,
  matchingTaskQueueParentPartitionIndex,
  matchingTaskQueuePartitionDescendants,
  matchingTaskPartitionIndex,
  matchingTaskQueuePartitionCount,
} from './task-queue-partitions.js';
import {
  applyWorkerDeploymentTaskQueueProjection,
  concatProtoBytes,
  encodeProtoBytesField,
  encodeProtoStringField,
  encodeProtoVarintField,
  parseProtoWireFields as parseUserDataProtoWireFields,
  type ProtoWireErrorFactory,
  type ProtoWireField,
} from './worker-deployment-user-data.js';
import {
  normalizeNexusDispatchRequest,
  type AddSpeculativeWorkflowTaskRequest,
  type ApplyTaskQueueUserDataReplicationEventRequest,
  type CancelOutstandingPollRequest,
  type CancelOutstandingWorkerPollsRequest,
  type DispatchNexusTaskRequest,
  type DispatchNexusTaskResponse,
  type DispatchWorkerCommandRequest,
  type DispatchWorkerCommandResponse,
  type DeleteNamespaceUserDataRequest,
  type EmptyMessage,
  type GetTaskQueuePartitionDiagnosticsRequest,
  type GetTaskQueuePartitionOwnersRequest,
  type GetTaskQueueTasksRequest,
  type GetTaskQueueUserDataRequest,
  type GetTaskQueueUserDataResponse,
  type MatchingPollActivityTaskQueueRequest,
  type MatchingPollNexusTaskQueueRequest,
  type MatchingPollRequest,
  type MatchingPollResponse,
  type MatchingPollWorkflowTaskQueueRequest,
  type NexusDispatchRequest,
  type NexusRequest,
  type RespondNexusTaskDispatchRequest,
  type RespondWorkerCommandRequest,
  type SyncTaskQueueTaskRequest,
  type SyncTaskQueueVersioningProjectionRequest,
  type SyncWorkerDeploymentTaskQueueDataRequest,
  type TaskPollRequest,
} from './matching-rpc-types.js';

type OnRpcCancelled = NonNullable<RpcCallContext['onCancelled']>;

function hasDecodedRequestField(request: object, field: string, value: unknown): boolean {
  return Object.hasOwn(request, field) && value !== undefined && value !== null;
}

const taskKinds = {
  workflow: ['workflow', 'workflow-query'],
  activity: ['activity'],
  nexus: ['nexus', 'nexus-cancel', 'nexus-handler-callback'],
} as const satisfies Record<string, readonly MatchingTaskKind[]>;

function versioningBehaviorName(value: number | undefined): string {
  if (value === undefined) return '_unknown_';
  const behaviors = temporal.api.enums.v1.VersioningBehavior as unknown as Record<string, string | number>;
  return Object.entries(behaviors).find(([name, candidate]) =>
    !/^\d+$/.test(name) && candidate === value)?.[0] ?? '_unknown_';
}

const pollRecheckIntervalMs = Number(process.env.TEMPORAL_MATCHING_POLL_RECHECK_MS ?? 1_000);
const pollForwardingGraceMs = 100;
const pollerLeaseMs = Number(process.env.TEMPORAL_MATCHING_HOST_LEASE_MS ?? 15_000);
const maximumProtobufTimestampMilliseconds = 253_402_300_799_999;
const shutdownWorkersCacheMaxSize = 10_000;
const shutdownWorkersCacheTtlMs = 30_000;
const cancelledPollersCacheMaxSize = 10_000;
const cancelledPollersCacheTtlMs = 30_000;
const workerCommandTaskRateWindowMs = 30_000;
const workerCommandDiagnosticsMaxQueues = 10_000;
const workerCommandDiagnosticsMaxPollersPerQueue = 1_000;
const workerCommandDiagnosticsMaxPollers = 100_000;
// A task that was started in History for a poll whose caller went away is kept for redelivery to the
// next poll of the same worker on the same queue instead of being lost until its start-to-close timeout.
const undeliveredPollResponseTtlMs = 15_000;
const undeliveredPollResponseMaxPerQueue = 64;
const undeliveredPollResponseMaxQueues = 10_000;
const matchingCandidatePageSize = 512;
const matchingCandidateOrderedScanThresholdMs = 2;
const matchingCandidateScanPageBudget = 8;
const matchingCandidateScanYieldMs = 10;
// A scan that found work behind a run of ineligible tasks keeps serving from there for this long before it
// starts over from the head, so tasks inside the run that became eligible are found again.
const matchingCandidateScanRestartMs = 10_000;
const matchingCandidateCursorTtlMs = 5 * 60_000;
const matchingCandidateCursorMaxSize = 10_000;
const matchingCandidateCursorCleanupIntervalMs = 60_000;
// FAILED_PRECONDITION from History can be transient (for example during shard movement), so a task is
// only dropped after this many consecutive precondition failures for the same task revision.
const permanentStartFailureLimit = 3;
const permanentStartFailureCacheMaxSize = 10_000;
const maxSpeculativeWorkflowTasks = 100_000;
const speculativeWorkflowTaskRetryMs = 250;
const speculativeWorkflowTaskCleanupIntervalMs = 1_000;
if (!Number.isSafeInteger(pollRecheckIntervalMs) || pollRecheckIntervalMs < 100 || pollRecheckIntervalMs > 30_000) {
  throw new Error('TEMPORAL_MATCHING_POLL_RECHECK_MS must be an integer between 100 and 30000');
}

function grpcStatusCode(error: unknown): number | undefined {
  const code = (error as { code?: unknown } | null)?.code;
  // Only gRPC status codes (0..16); database drivers such as Cassandra also use numeric error codes.
  return typeof code === 'number' && Number.isSafeInteger(code) && code >= 0 && code <= 16 ? code : undefined;
}

/** Maps a Matching task store failure to a gRPC status instead of reporting every failure as INVALID_ARGUMENT. */
export function matchingStoreErrorToRpcError(error: unknown, invalidMessage: string): Error {
  if (error instanceof RpcError) return error;
  const code = grpcStatusCode(error);
  if (code !== undefined) return new RpcError(code, error instanceof Error ? error.message : invalidMessage);
  if (error instanceof TypeError || error instanceof RangeError || error instanceof SyntaxError ||
    (error instanceof Error && /^Matching task snapshot\b/.test(error.message))) {
    return new RpcError(status.INVALID_ARGUMENT, error.message || invalidMessage);
  }
  if (isTransientStoreError(error)) {
    return new RpcError(status.UNAVAILABLE, error instanceof Error ? error.message : 'Matching task store is unavailable');
  }
  return error instanceof Error ? error : new Error(String(error));
}

function nonNegativeInt64(value: unknown, field: string): string {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be an exact int64 value`);
  }
  const raw = value === undefined || value === null ? '0'
    : typeof value === 'bigint' ? value.toString()
      : String(value);
  if (!/^(0|[1-9][0-9]*)$/.test(raw) || BigInt(raw) > 9_223_372_036_854_775_807n) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a non-negative int64`);
  }
  return raw;
}

const invalidUserDataError: ProtoWireErrorFactory = message => new RpcError(status.INVALID_ARGUMENT, message);

function parseProtoWireFields(bytes: Uint8Array): ProtoWireField[] {
  return parseUserDataProtoWireFields(bytes, invalidUserDataError);
}

const encodeLengthDelimitedField = encodeProtoBytesField;
const concatBytes = concatProtoBytes;
const encodeVarintField = encodeProtoVarintField;
const encodeStringField = encodeProtoStringField;

function encodeVersionedTaskQueueUserData(data: Uint8Array, version: number): Uint8Array {
  return concatBytes(encodeLengthDelimitedField(1, data), encodeVarintField(2, BigInt(version)));
}

function encodeHybridLogicalClock(wallClock: bigint, version = 0n): Uint8Array {
  return concatBytes(
    encodeVarintField(1, wallClock),
    ...(version === 0n ? [] : [encodeVarintField(2, version)]),
  );
}

function timestampToHybridClock(value: unknown, fallbackWallClock: bigint, fallbackVersion: number): Uint8Array {
  if (value == null) {
    return encodeHybridLogicalClock(fallbackWallClock, BigInt(Math.max(0, fallbackVersion)));
  }
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Versioning rule timestamp is invalid');
  }
  const timestamp = value as Record<string, unknown>;
  try {
    const secondsText = String(timestamp.seconds ?? 0);
    const nanosText = String(timestamp.nanos ?? 0);
    if (!/^-?\d+$/.test(secondsText) || !/^\d+$/.test(nanosText)) throw new Error('invalid timestamp');
    const seconds = BigInt(secondsText);
    const nanos = BigInt(nanosText);
    if (seconds < 0n || seconds > 253_402_300_799n || nanos >= 1_000_000_000n) {
      throw new Error('invalid timestamp');
    }
    return encodeHybridLogicalClock(seconds * 1_000_000_000n + nanos, BigInt(Math.max(0, fallbackVersion)));
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Versioning rule timestamp is invalid');
  }
}

function encodeTimestampedVersioningRule(
  entry: Record<string, unknown>,
  label: string,
  messageType: {
    encode(value: Record<string, unknown>): { finish(): Uint8Array };
    verify?(value: unknown): string | null;
  },
  updatedAt: number,
  conflictVersion: number,
): Uint8Array {
  const rule = entry.rule;
  if (!rule || typeof rule !== 'object' || Array.isArray(rule)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${label}.rule is required`);
  }
  const verificationError = messageType.verify?.(rule);
  if (verificationError) {
    throw new RpcError(status.INVALID_ARGUMENT, `${label}.rule is invalid: ${verificationError}`);
  }
  const timestampFallback = BigInt(Math.max(0, updatedAt)) * 1_000_000n;
  const fields = [
    encodeLengthDelimitedField(1, messageType.encode(rule as Record<string, unknown>).finish()),
    encodeLengthDelimitedField(2, timestampToHybridClock(entry.createTime, timestampFallback, conflictVersion)),
  ];
  if (entry.deleteTime !== undefined && entry.deleteTime !== null) {
    fields.push(encodeLengthDelimitedField(3,
      timestampToHybridClock(entry.deleteTime, timestampFallback, conflictVersion)));
  }
  return concatBytes(...fields);
}

function encodeHistoryWorkerVersioningProjection(
  namespaceId: string,
  taskQueue: string,
  payload: WorkerVersioningProjectionPayload,
): Uint8Array {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload) ||
    !Array.isArray(payload.workerBuildIdCompatibility) ||
    !Array.isArray(payload.assignmentRules) || !Array.isArray(payload.compatibleRedirectRules)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Worker versioning projection payload is invalid');
  }
  for (const [field, value] of [
    ['workerBuildIdCompatibilityUpdatedAt', payload.workerBuildIdCompatibilityUpdatedAt],
    ['updatedAt', payload.updatedAt],
  ] as const) {
    if (!Number.isSafeInteger(value) || value < 0 || value > maximumProtobufTimestampMilliseconds) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `Worker versioning projection ${field} is outside the supported timestamp range`);
    }
  }
  if (!Number.isSafeInteger(payload.conflictVersion) || payload.conflictVersion < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Worker versioning projection conflictVersion is invalid');
  }
  const fields: Uint8Array[] = [];
  const compatibilityWallClock = BigInt(Math.max(0, payload.workerBuildIdCompatibilityUpdatedAt)) * 1_000_000n;
  const internalSets = payload.workerBuildIdCompatibility.slice().reverse();
  internalSets.forEach((publicSet, setIndex) => {
    if (!Array.isArray(publicSet) || publicSet.some(buildId => typeof buildId !== 'string' || buildId.length === 0)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Worker Build ID compatibility set is invalid');
    }
    const buildIds = publicSet.slice().reverse();
    if (buildIds.length === 0) return;
    const setIdentity = createHash('sha256')
      .update(namespaceId).update('\0').update(taskQueue).update('\0')
      .update([...buildIds].sort().join('\0')).digest('hex');
    const setFields: Uint8Array[] = [encodeStringField(1, setIdentity)];
    buildIds.forEach((buildId, buildIndex) => {
      const buildIdFields = [
        encodeStringField(1, buildId),
        encodeVarintField(2, 1n),
        encodeLengthDelimitedField(3, encodeHybridLogicalClock(compatibilityWallClock)),
        encodeLengthDelimitedField(4, encodeHybridLogicalClock(compatibilityWallClock + BigInt(buildIndex))),
      ];
      setFields.push(encodeLengthDelimitedField(2, concatBytes(...buildIdFields)));
    });
    setFields.push(encodeLengthDelimitedField(4,
      encodeHybridLogicalClock(compatibilityWallClock + BigInt(setIndex))));
    fields.push(encodeLengthDelimitedField(1, concatBytes(...setFields)));
  });

  const assignmentRuleType = temporal.api.taskqueue.v1.BuildIdAssignmentRule as unknown as {
    encode(value: Record<string, unknown>): { finish(): Uint8Array };
    verify(value: unknown): string | null;
  };
  for (const [index, entry] of payload.assignmentRules.entries()) {
    fields.push(encodeLengthDelimitedField(2, encodeTimestampedVersioningRule(entry,
      `assignmentRules[${index}]`, assignmentRuleType, payload.updatedAt, payload.conflictVersion)));
  }
  const redirectRuleType = temporal.api.taskqueue.v1.CompatibleBuildIdRedirectRule as unknown as {
    encode(value: Record<string, unknown>): { finish(): Uint8Array };
    verify(value: unknown): string | null;
  };
  for (const [index, entry] of payload.compatibleRedirectRules.entries()) {
    fields.push(encodeLengthDelimitedField(3, encodeTimestampedVersioningRule(entry,
      `compatibleRedirectRules[${index}]`, redirectRuleType, payload.updatedAt, payload.conflictVersion)));
  }
  return concatBytes(...fields);
}

function replaceTaskQueueUserDataVersioningData(currentData: Uint8Array | undefined, versioningData: Uint8Array): Uint8Array {
  const currentFields = currentData ? parseProtoWireFields(currentData) : [];
  return concatBytes(
    ...currentFields.filter(field => field.number !== 2).map(field => field.raw),
    ...(versioningData.length === 0 ? [] : [encodeLengthDelimitedField(2, versioningData)]),
  );
}

function taskQueueUserDataClock(data: Uint8Array | undefined): [bigint, bigint, bigint] | undefined {
  if (!data) return undefined;
  const clock = parseProtoWireFields(data).find(field => field.number === 1 && field.wireType === 2)?.payload;
  if (!clock) return undefined;
  const fields = parseProtoWireFields(clock);
  return [
    fields.find(field => field.number === 1 && field.wireType === 0)?.varint ?? 0n,
    fields.find(field => field.number === 2 && field.wireType === 0)?.varint ?? 0n,
    fields.find(field => field.number === 3 && field.wireType === 0)?.varint ?? 0n,
  ];
}

function compareTaskQueueUserDataClocks(
  left: [bigint, bigint, bigint],
  right: [bigint, bigint, bigint],
): number {
  for (let index = 0; index < left.length; index += 1) {
    if (left[index]! < right[index]!) return -1;
    if (left[index]! > right[index]!) return 1;
  }
  return 0;
}

interface ReplicatedHybridLogicalClock {
  values: [bigint, bigint, bigint];
  raw: Uint8Array;
}

function hybridLogicalClockFromFields(fields: ProtoWireField[], fieldNumber: number): ReplicatedHybridLogicalClock | undefined {
  const raw = fields.find(field => field.number === fieldNumber && field.wireType === 2)?.payload;
  if (!raw) return undefined;
  const clockFields = parseProtoWireFields(raw);
  return {
    values: [
      clockFields.find(field => field.number === 1 && field.wireType === 0)?.varint ?? 0n,
      clockFields.find(field => field.number === 2 && field.wireType === 0)?.varint ?? 0n,
      clockFields.find(field => field.number === 3 && field.wireType === 0)?.varint ?? 0n,
    ],
    raw,
  };
}

function compareOptionalHybridLogicalClocks(
  left: ReplicatedHybridLogicalClock | undefined,
  right: ReplicatedHybridLogicalClock | undefined,
): number {
  if (!left) return right ? -1 : 0;
  if (!right) return 1;
  return compareTaskQueueUserDataClocks(left.values, right.values);
}

function payloadFields(fields: ProtoWireField[], number: number): Uint8Array[] {
  return fields.filter(field => field.number === number && field.wireType === 2)
    .flatMap(field => field.payload ? [field.payload] : []);
}

function textField(fields: ProtoWireField[], number: number): string | undefined {
  const field = fields.find(candidate => candidate.number === number && candidate.wireType === 2);
  return field?.payload ? Buffer.from(field.payload).toString('utf8') : undefined;
}

function varintField(fields: ProtoWireField[], number: number): bigint | undefined {
  return fields.find(candidate => candidate.number === number && candidate.wireType === 0)?.varint;
}

interface MergedBuildId {
  id: string;
  state: bigint;
  stateUpdateTimestamp: ReplicatedHybridLogicalClock | undefined;
  setIds: string[];
  becameDefaultTimestamp: ReplicatedHybridLogicalClock | undefined;
  setBecameDefaultTimestamp: ReplicatedHybridLogicalClock | undefined;
}

interface MergedCompatibleVersionSet {
  setIds: string[];
  buildIds: MergedBuildId[];
  becameDefaultTimestamp: ReplicatedHybridLogicalClock | undefined;
}

function maximumClock(
  left: ReplicatedHybridLogicalClock | undefined,
  right: ReplicatedHybridLogicalClock | undefined,
): ReplicatedHybridLogicalClock | undefined {
  return compareOptionalHybridLogicalClocks(left, right) >= 0 ? left : right;
}

function mergeCompatibleVersionSets(
  currentVersioningData: Uint8Array | undefined,
  incomingVersioningData: Uint8Array | undefined,
): Uint8Array[] {
  const currentFields = currentVersioningData ? parseProtoWireFields(currentVersioningData) : [];
  const incomingFields = incomingVersioningData ? parseProtoWireFields(incomingVersioningData) : [];
  const buildIds = new Map<string, MergedBuildId>();

  for (const versioningFields of [currentFields, incomingFields]) {
    for (const setPayload of payloadFields(versioningFields, 1)) {
      const setFields = parseProtoWireFields(setPayload);
      const setIds = payloadFields(setFields, 1).map(value => Buffer.from(value).toString('utf8'));
      const setBecameDefaultTimestamp = hybridLogicalClockFromFields(setFields, 4);
      for (const buildIdPayload of payloadFields(setFields, 2)) {
        const buildIdFields = parseProtoWireFields(buildIdPayload);
        const id = textField(buildIdFields, 1);
        if (!id) continue;
        const state = varintField(buildIdFields, 2) ?? 0n;
        const stateUpdateTimestamp = hybridLogicalClockFromFields(buildIdFields, 3);
        const becameDefaultTimestamp = hybridLogicalClockFromFields(buildIdFields, 4);
        const prior = buildIds.get(id);
        if (!prior) {
          buildIds.set(id, {
            id,
            state,
            stateUpdateTimestamp,
            setIds: [...new Set(setIds)].sort(),
            becameDefaultTimestamp,
            setBecameDefaultTimestamp,
          });
          continue;
        }

        const stateTimestampComparison = compareOptionalHybridLogicalClocks(
          prior.stateUpdateTimestamp, stateUpdateTimestamp,
        );
        buildIds.set(id, {
          id,
          state: stateTimestampComparison > 0 ? prior.state : state,
          stateUpdateTimestamp: maximumClock(prior.stateUpdateTimestamp, stateUpdateTimestamp),
          setIds: [...new Set([...prior.setIds, ...setIds])].sort(),
          becameDefaultTimestamp: maximumClock(prior.becameDefaultTimestamp, becameDefaultTimestamp),
          setBecameDefaultTimestamp: maximumClock(prior.setBecameDefaultTimestamp, setBecameDefaultTimestamp),
        });
      }
    }
  }

  let mergedSets: MergedCompatibleVersionSet[] = [];
  const sortedBuildIds = [...buildIds.values()]
    .sort((left, right) => compareStringsOrdinal(left.id, right.id));
  for (const buildId of sortedBuildIds) {
    // The build ID may link sets that were separate until now; all of them become one.
    const linkedSets = mergedSets.filter(set => buildId.setIds.some(id => set.setIds.includes(id)));
    mergedSets = [...mergedSets.filter(set => !linkedSets.includes(set)), {
      setIds: [...new Set([...linkedSets.flatMap(set => set.setIds), ...buildId.setIds])].sort(),
      buildIds: [...linkedSets.flatMap(set => set.buildIds), buildId],
      becameDefaultTimestamp: linkedSets.reduce(
        (latest, set) => maximumClock(set.becameDefaultTimestamp, latest), buildId.setBecameDefaultTimestamp),
    }];
  }

  mergedSets.sort((left, right) => {
    const comparison = compareOptionalHybridLogicalClocks(left.becameDefaultTimestamp, right.becameDefaultTimestamp);
    return comparison || compareStringsOrdinal(left.setIds.join('\u0000'), right.setIds.join('\u0000'));
  });
  for (const set of mergedSets) {
    set.buildIds.sort((left, right) => {
      const comparison = compareOptionalHybridLogicalClocks(left.becameDefaultTimestamp, right.becameDefaultTimestamp);
      return comparison || compareStringsOrdinal(left.id, right.id);
    });
  }

  return mergedSets.map(set => {
    const fields: Uint8Array[] = set.setIds.map(id => encodeStringField(1, id));
    for (const buildId of set.buildIds) {
      const buildIdFields = [
        encodeStringField(1, buildId.id),
        ...(buildId.state === 0n ? [] : [encodeVarintField(2, buildId.state)]),
        ...(buildId.stateUpdateTimestamp ? [encodeLengthDelimitedField(3, buildId.stateUpdateTimestamp.raw)] : []),
        ...(buildId.becameDefaultTimestamp ? [encodeLengthDelimitedField(4, buildId.becameDefaultTimestamp.raw)] : []),
      ];
      fields.push(encodeLengthDelimitedField(2, concatBytes(...buildIdFields)));
    }
    if (set.becameDefaultTimestamp) {
      fields.push(encodeLengthDelimitedField(4, set.becameDefaultTimestamp.raw));
    }
    return concatBytes(...fields);
  });
}

function protobufMapEntries(
  fields: ProtoWireField[],
  number: number,
  keyType: 'string' | 'int32',
): Array<{ key: string | number; value: Uint8Array }> {
  const entries: Array<{ key: string | number; value: Uint8Array }> = [];
  for (const payload of payloadFields(fields, number)) {
    const entryFields = parseProtoWireFields(payload);
    const keyField = entryFields.find(field => field.number === 1);
    const value = entryFields.find(field => field.number === 2 && field.wireType === 2)?.payload ?? new Uint8Array();
    if (keyType === 'string' && keyField?.wireType === 2) {
      entries.push({ key: Buffer.from(keyField.payload ?? []).toString('utf8'), value });
    } else if (keyType === 'int32' && keyField?.wireType === 0) {
      entries.push({ key: Number(keyField.varint ?? 0n), value });
    }
  }
  return entries;
}

function encodeStringMapEntry(key: string, value: Uint8Array): Uint8Array {
  return concatBytes(encodeStringField(1, key), encodeLengthDelimitedField(2, value));
}

function encodeInt32MapEntry(key: number, value: Uint8Array): Uint8Array {
  return concatBytes(encodeVarintField(1, BigInt(key)), encodeLengthDelimitedField(2, value));
}

function revisionNumberField(bytes: Uint8Array): bigint {
  return varintField(parseProtoWireFields(bytes), 1) ?? 0n;
}

function routingConfigRevisionNumber(bytes: Uint8Array): bigint {
  try {
    const config = temporal.api.deployment.v1.RoutingConfig.decode(bytes) as unknown as { revisionNumber?: unknown };
    return BigInt(String(config.revisionNumber ?? 0));
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Malformed Worker Deployment routing config in task queue user data');
  }
}

function mergeRevisionedMapValue(
  base: Uint8Array | undefined,
  other: Uint8Array | undefined,
  revision: (value: Uint8Array) => bigint,
): Uint8Array | undefined {
  if (!base) return other;
  if (!other) return base;
  return revision(other) > revision(base) ? other : base;
}

function mergeWorkerDeploymentData(base: Uint8Array, other: Uint8Array): Uint8Array {
  const baseFields = parseProtoWireFields(base);
  const otherFields = parseProtoWireFields(other);
  const baseRouting = baseFields.find(field => field.number === 1 && field.wireType === 2)?.payload;
  const otherRouting = otherFields.find(field => field.number === 1 && field.wireType === 2)?.payload;
  const routing = mergeRevisionedMapValue(baseRouting, otherRouting, routingConfigRevisionNumber);
  const versions = new Map(protobufMapEntries(baseFields, 2, 'string').map(entry => [String(entry.key), entry.value]));
  for (const entry of protobufMapEntries(otherFields, 2, 'string')) {
    const buildId = String(entry.key);
    const merged = mergeRevisionedMapValue(versions.get(buildId), entry.value, revisionNumberField);
    if (merged) versions.set(buildId, merged);
  }
  return concatBytes(
    ...baseFields.filter(field => field.number !== 1 && field.number !== 2).map(field => field.raw),
    ...(routing ? [encodeLengthDelimitedField(1, routing)] : []),
    ...[...versions.entries()].sort(([left], [right]) => compareStringsOrdinal(left, right))
      .map(([buildId, value]) => encodeLengthDelimitedField(2, encodeStringMapEntry(buildId, value))),
  );
}

function mergeDeploymentData(base: Uint8Array, other: Uint8Array): Uint8Array {
  const baseFields = parseProtoWireFields(base);
  const otherFields = parseProtoWireFields(other);
  const deployments = new Map(protobufMapEntries(baseFields, 4, 'string')
    .map(entry => [String(entry.key), entry.value]));
  for (const entry of protobufMapEntries(otherFields, 4, 'string')) {
    const deploymentName = String(entry.key);
    const existing = deployments.get(deploymentName);
    deployments.set(deploymentName, existing
      ? mergeWorkerDeploymentData(existing, entry.value)
      : entry.value);
  }
  return concatBytes(
    ...baseFields.filter(field => field.number !== 4).map(field => field.raw),
    ...[...deployments.entries()].sort(([left], [right]) => compareStringsOrdinal(left, right))
      .map(([deploymentName, value]) => encodeLengthDelimitedField(4,
        encodeStringMapEntry(deploymentName, value))),
  );
}

function mergeTaskQueueTypeUserData(base: Uint8Array, other: Uint8Array): Uint8Array {
  const baseFields = parseProtoWireFields(base);
  const otherFields = parseProtoWireFields(other);
  const baseDeploymentData = baseFields.find(field => field.number === 1 && field.wireType === 2)?.payload;
  const otherDeploymentData = otherFields.find(field => field.number === 1 && field.wireType === 2)?.payload;
  if (!otherDeploymentData) return base;
  const deploymentData = baseDeploymentData
    ? mergeDeploymentData(baseDeploymentData, otherDeploymentData)
    : otherDeploymentData;
  return concatBytes(
    ...baseFields.filter(field => field.number !== 1).map(field => field.raw),
    encodeLengthDelimitedField(1, deploymentData),
  );
}

function mergePerTypeDeploymentData(
  baseFields: ProtoWireField[],
  otherFields: ProtoWireField[],
): Uint8Array[] {
  const perType = new Map(protobufMapEntries(baseFields, 3, 'int32')
    .map(entry => [Number(entry.key), entry.value]));
  for (const entry of protobufMapEntries(otherFields, 3, 'int32')) {
    const taskQueueType = Number(entry.key);
    const existing = perType.get(taskQueueType);
    perType.set(taskQueueType, existing
      ? mergeTaskQueueTypeUserData(existing, entry.value)
      : entry.value);
  }
  return [...perType.entries()].sort(([left], [right]) => left - right)
    .map(([taskQueueType, value]) => encodeLengthDelimitedField(3, encodeInt32MapEntry(taskQueueType, value)));
}

function perTypeContainsUnmergedData(fields: ProtoWireField[]): boolean {
  for (const entry of protobufMapEntries(fields, 3, 'int32')) {
    const typeFields = parseProtoWireFields(entry.value);
    if (typeFields.some(field => field.number !== 1)) return true;
    const deploymentData = typeFields.find(field => field.number === 1 && field.wireType === 2)?.payload;
    if (!deploymentData) continue;
    const deploymentFields = parseProtoWireFields(deploymentData);
    if (deploymentFields.some(field => field.number !== 4)) return true;
    for (const deployment of protobufMapEntries(deploymentFields, 4, 'string')) {
      const workerDeploymentFields = parseProtoWireFields(deployment.value);
      if (workerDeploymentFields.some(field => field.number !== 1 && field.number !== 2)) return true;
    }
  }
  return false;
}

function mergeReplicatedTaskQueueUserData(
  currentData: Uint8Array | undefined,
  incomingData: Uint8Array,
): { data: Uint8Array; droppedIncomingPerTypeData: boolean } {
  const currentFields = currentData ? parseProtoWireFields(currentData) : [];
  const incomingFields = parseProtoWireFields(incomingData);
  const currentClock = taskQueueUserDataClock(currentData);
  const incomingClock = taskQueueUserDataClock(incomingData);
  const currentWins = currentClock !== undefined &&
    (incomingClock === undefined || compareTaskQueueUserDataClocks(currentClock, incomingClock) > 0);
  const incomingHasPerTypeData = incomingFields.some(field => field.number === 3 && field.wireType === 2 &&
    (field.payload?.length ?? 0) > 0);
  const currentVersioningData = currentFields.find(field => field.number === 2 && field.wireType === 2)?.payload;
  const incomingVersioningData = incomingFields.find(field => field.number === 2 && field.wireType === 2)?.payload;
  const currentVersioningFields = currentVersioningData ? parseProtoWireFields(currentVersioningData) : [];
  const incomingVersioningFields = incomingVersioningData ? parseProtoWireFields(incomingVersioningData) : [];
  const winningVersioningFields = currentWins ? currentVersioningFields : incomingVersioningFields;
  const versionSets = mergeCompatibleVersionSets(currentVersioningData, incomingVersioningData);
  const mergedVersioningFields = [
    ...versionSets.map(versionSet => encodeLengthDelimitedField(1, versionSet)),
    ...winningVersioningFields.filter(field => field.number === 2 || field.number === 3).map(field => field.raw),
    ...winningVersioningFields.filter(field => field.number !== 1 && field.number !== 2 && field.number !== 3)
      .map(field => field.raw),
  ];
  const selectedPerTypeFields = currentWins ? currentFields : incomingFields;
  const otherPerTypeFields = currentWins ? incomingFields : currentFields;
  const preservedBaseFields = selectedPerTypeFields.filter(field => field.number !== 2 && field.number !== 3);
  const mergedFields = [
    ...preservedBaseFields.map(field => field.raw),
    ...(currentVersioningData || incomingVersioningData
      ? [encodeLengthDelimitedField(2, concatBytes(...mergedVersioningFields))]
      : []),
    ...mergePerTypeDeploymentData(selectedPerTypeFields, otherPerTypeFields),
  ];
  return {
    data: concatBytes(...mergedFields),
    droppedIncomingPerTypeData: currentWins && incomingHasPerTypeData &&
      perTypeContainsUnmergedData(incomingFields),
  };
}

interface ActiveWorkerPoll {
  generation: number;
}

interface PendingWorkerCommandDispatch {
  namespaceId: string;
  taskQueue: string;
  dispatchId: string;
  createdAt: number;
  retainedBytes: number;
  request: NexusRequest;
  resolve: (response: DispatchWorkerCommandResponse) => void;
  timeout: ReturnType<typeof setTimeout>;
}

interface WorkerCommandPollerHistoryRecord {
  identity: string;
  workerInstanceKey: string;
  lastPollTime: number;
  ratePerSecond: number;
}

interface WorkerCommandQueueDiagnosticsState {
  pollers: Map<string, WorkerCommandPollerHistoryRecord>;
  pollerRecency: Map<string, WorkerCommandPollerHistoryRecord>;
  taskAddBuckets: Map<number, number>;
  taskDispatchBuckets: Map<number, number>;
  lastActivityAt: number;
}

interface PendingNexusTaskDispatch {
  namespaceId: string;
  taskQueue: string;
  dispatchId: string;
  retainedBytes: number;
  /** The dispatched request with its header maps already normalized (see `normalizedNexusDispatchRequest`). */
  request: NexusRequest;
  requestDeadline: number;
  operationDeadline?: number;
  resolve: (response: DispatchNexusTaskResponse) => void;
  timeout: ReturnType<typeof setTimeout>;
}

interface UndeliveredPollResponse {
  response: MatchingPollResponse;
  expiresAt: number;
}

interface MatchingCandidateScanState {
  revision: number;
  cursor: MatchingTaskCandidateCursor | undefined;
  /** When a scan that found eligible work behind the head starts over. */
  restartAt?: number;
  lastUsedAt: number;
  preferOrderedScan: boolean;
  orderedScanRejected: boolean;
  orderedScanBaselineMs?: number;
  orderedScanPlanRevision: number;
  fairnessProbes?: MatchingFairnessProbeState;
}

/**
 * How far a poll got with a scan since it last waited: it read the queue from the head, it resumed behind
 * the head at a cursor an earlier poll left, or it reached the end.
 */
type MatchingCandidateScanProgress = 'from-head' | 'resumed' | 'finished';

type PollKind = 'workflow' | 'activity' | 'nexus';

function isNonEmptyStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item: unknown) => typeof item === 'string' && item.length > 0);
}

/** The task token of a poll response; Nexus poll responses nest the task under `response`. */
function pollResponseTaskToken(pollKind: PollKind, response: MatchingPollResponse | undefined): unknown {
  if (!response) return undefined;
  if (pollKind === 'nexus') return 'response' in response ? response.response?.taskToken : undefined;
  return 'taskToken' in response ? response.taskToken : undefined;
}

function pollResponseHasTask(pollKind: PollKind, response: MatchingPollResponse | undefined): boolean {
  const token: unknown = pollResponseTaskToken(pollKind, response);
  if (typeof token === 'string') return token.length > 0;
  return token instanceof Uint8Array && token.byteLength > 0;
}

export class TemporalMatchingRpcService {
  private readonly pollShutdownGenerations = new Map<string, number>();
  // Number of in-flight polls per poller cancellation key; generations are discarded with the last poll.
  private readonly activePollCancellationKeys = new Map<string, number>();
  private readonly undeliveredPollResponses = new Map<string, UndeliveredPollResponse[]>();
  private readonly matchingCandidateScanStates = new Map<string, MatchingCandidateScanState>();
  private nextMatchingCandidateCursorCleanupAt = 0;
  private readonly permanentStartFailures = new Map<string, number>();
  private readonly shutdownWorkerExpirations = new Map<string, number>();
  private readonly cancelledPollerExpirations = new Map<string, number>();
  private readonly activeWorkerPolls = new Map<string, Set<ActiveWorkerPoll>>();
  private readonly pollWakeWaiters = new Map<string, Set<() => void>>();
  private readonly pendingWorkerCommandDispatches = new Map<string, PendingWorkerCommandDispatch>();
  private readonly queuedWorkerCommandDispatches = new Map<string, PendingWorkerCommandDispatch[]>();
  private pendingDirectDispatchBytes = 0;
  private pendingDirectDispatchCount = 0;
  private readonly workerCommandQueueDiagnosticsStates = new Map<string, WorkerCommandQueueDiagnosticsState>();
  private readonly workerCommandPollerRecency = new Map<WorkerCommandPollerHistoryRecord, {
    queueKey: string;
    pollerKey: string;
  }>();
  private nextWorkerCommandDiagnosticsCleanupAt = 0;
  private readonly pendingNexusTaskDispatches = new Map<string, PendingNexusTaskDispatch>();
  private readonly queuedNexusTaskDispatches = new Map<string, PendingNexusTaskDispatch[]>();
  private readonly speculativeWorkflowTasks = new Map<string, SpeculativeWorkflowTask>();
  private readonly speculativeWorkflowTasksByQueue = new Map<string, Set<string>>();
  private readonly speculativeWorkflowTaskOrder = new Map<string, bigint>();
  private readonly speculativeWorkflowTaskPollsInFlight = new Set<string>();
  private readonly speculativeWorkflowTaskRetries = new Map<string, NodeJS.Timeout>();
  private speculativeWorkflowTaskOrderSequence = 0n;
  private nextSpeculativeWorkflowTaskCleanupAt: number | undefined;
  private nextSpeculativeWorkflowTaskOverflowWarningAt: number | undefined;
  private readonly pollerScalingController: PollerScalingController;

  constructor(
    private readonly taskStore: AsyncMatchingTaskStore,
    private readonly history: TemporalHistoryClient,
    private readonly pollTimeoutMs = 50_000,
    private readonly pollForwarder?: Pick<TemporalMatchingClient, 'forwardPollToParent'>,
    private readonly prometheusMetrics?: PrometheusRpcMetrics,
  ) {
    this.pollerScalingController = new PollerScalingController(undefined, metric =>
      this.prometheusMetrics?.recordPollerScaleDecision(metric));
  }

  handlers(): UntypedServiceImplementation {
    return {
      pollWorkflowTaskQueue: unary((request, cancelled, context) =>
        this.pollWorkflowTaskQueue(request, cancelled, context?.onCancelled)),
      pollActivityTaskQueue: unary((request, cancelled, context) =>
        this.pollActivityTaskQueue(request, cancelled, context?.onCancelled,
          principalFromMetadata(context?.metadata))),
      pollNexusTaskQueue: unary((request, cancelled, context) =>
        this.pollNexusTaskQueue(request, cancelled, context?.onCancelled)),
      dispatchWorkerCommand: unary((request, cancelled, context) =>
        this.dispatchWorkerCommand(request, cancelled, context?.onCancelled)),
      respondWorkerCommand: unary(request => this.respondWorkerCommand(request)),
      dispatchNexusTask: unary((request, cancelled, context) =>
        this.dispatchNexusTask(request, cancelled, context?.onCancelled)),
      respondNexusTaskDispatch: unary(request => this.respondNexusTaskDispatch(request)),
      cancelOutstandingPoll: unary(request => this.cancelOutstandingPoll(request)),
      cancelOutstandingWorkerPolls: unary(request => this.cancelOutstandingWorkerPolls(request)),
      syncTaskQueueTask: unary(request => this.syncTaskQueueTask(request)),
      addSpeculativeWorkflowTask: unary(request => this.addSpeculativeWorkflowTask(request)),
      getTaskQueueTasks: unary(request => this.getTaskQueueTasks(request)),
      getTaskQueuePartitionOwners: unary(request => this.getTaskQueuePartitionOwners(request)),
      getTaskQueuePartitionDiagnostics: unary(request => this.getTaskQueuePartitionDiagnostics(request)),
      getTaskQueueUserData: unary((request, cancelled, context) =>
        this.getTaskQueueUserData(request, cancelled, context?.onCancelled)),
      applyTaskQueueUserDataReplicationEvent: unary(request => this.applyTaskQueueUserDataReplicationEvent(request)),
      deleteNamespaceUserData: unary(request => this.deleteNamespaceUserData(request)),
      syncTaskQueueVersioningProjection: unary(request => this.syncTaskQueueVersioningProjection(request)),
      syncWorkerDeploymentTaskQueueData: unary(request => this.syncWorkerDeploymentTaskQueueData(request)),
    } as UntypedServiceImplementation;
  }

  private pollWorkflowTaskQueue(
    request: MatchingPollWorkflowTaskQueueRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<MatchingPollResponse> {
    return this.poll(request, 'workflow', cancelled, onCancelled);
  }

  private pollActivityTaskQueue(
    request: MatchingPollActivityTaskQueueRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
    authenticatedPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<MatchingPollResponse> {
    const principal = this.activityExecutionPrincipal(request.resolvedPrincipal) ?? authenticatedPrincipal;
    return this.poll(principal ? { ...request, resolvedPrincipal: principal } : request,
      'activity', cancelled, onCancelled);
  }

  private activityExecutionPrincipal(value: unknown): ActivityExecutionPrincipalRecord | undefined {
    if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
    const candidate = value as Record<string, unknown>;
    if (typeof candidate.type !== 'string' || candidate.type.length === 0 ||
      typeof candidate.nameAtWriteTime !== 'string' || candidate.nameAtWriteTime.length === 0) return undefined;
    return { type: candidate.type, nameAtWriteTime: candidate.nameAtWriteTime };
  }

  private pollNexusTaskQueue(
    request: MatchingPollNexusTaskQueueRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<MatchingPollResponse> {
    return this.poll(request, 'nexus', cancelled, onCancelled);
  }

  private async getTaskQueueUserData(
    request: GetTaskQueueUserDataRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<GetTaskQueueUserDataResponse> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    if (await this.taskStore.isNamespaceDeleted(namespaceId)) return {};
    const lastKnownVersion = BigInt(nonNegativeInt64(request.lastKnownUserDataVersion, 'lastKnownUserDataVersion'));
    const waitNewData = Boolean(request.waitNewData);
    const deadline = monotonicNow() + (waitNewData ? this.pollTimeoutMs : 0);
    const controller = waitNewData ? new AbortController() : undefined;
    let removeCancellationListener = (): void => undefined;
    try {
      if (controller) removeCancellationListener = onCancelled?.(() => controller.abort()) ?? (() => undefined);
      if (cancelled() || controller?.signal.aborted) return {};
      let changeVersion = await this.taskStore.getTaskQueueChangeVersion(namespaceId, taskQueue);
      while (!cancelled() && !controller?.signal.aborted) {
        const userData = await this.taskStore.getTaskQueueUserData(namespaceId, taskQueue);
        if (userData && BigInt(userData.version) > lastKnownVersion) {
          return { userData: encodeVersionedTaskQueueUserData(Buffer.from(userData.dataBase64, 'base64'), userData.version) };
        }
        if (!waitNewData || monotonicNow() >= deadline) return {};
        await this.taskStore.waitForTaskQueueChange(namespaceId, taskQueue, changeVersion,
          Math.min(1_000, deadline - monotonicNow()), controller?.signal);
        if (cancelled() || controller?.signal.aborted) return {};
        if (await this.taskStore.isNamespaceDeleted(namespaceId)) return {};
        changeVersion = await this.taskStore.getTaskQueueChangeVersion(namespaceId, taskQueue);
      }
      return {};
    } finally {
      removeCancellationListener();
      controller?.abort();
    }
  }

  private async applyTaskQueueUserDataReplicationEvent(
    request: ApplyTaskQueueUserDataReplicationEventRequest,
  ): Promise<EmptyMessage> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    if (await this.taskStore.isNamespaceDeleted(namespaceId)) return {};
    const incoming = request.userData;
    if (!(incoming instanceof Uint8Array)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'userData is required');
    }
    parseProtoWireFields(incoming);

    for (let attempt = 0; attempt < 20; attempt += 1) {
      const current = await this.taskStore.getTaskQueueUserData(namespaceId, taskQueue);
      const currentData = current ? Buffer.from(current.dataBase64, 'base64') : undefined;
      const merged = mergeReplicatedTaskQueueUserData(currentData, incoming);
      if (currentData && Buffer.compare(currentData, Buffer.from(merged.data)) === 0) return {};
      const updated = await this.taskStore.updateTaskQueueUserData(namespaceId, taskQueue,
        current?.version ?? 0, Buffer.from(merged.data).toString('base64'), Date.now(), false);
      if (!updated) continue;
      if (merged.droppedIncomingPerTypeData) {
        this.prometheusMetrics?.recordTaskQueueUserDataReplicationIncomingPerTypeDataDropped(namespaceId);
      }
      return {};
    }
    throw new RpcError(status.ABORTED, 'Task queue user data changed during replication; retry the request');
  }

  private async deleteNamespaceUserData(request: DeleteNamespaceUserDataRequest): Promise<EmptyMessage> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    await this.taskStore.deleteNamespaceUserData(namespaceId);
    return {};
  }

  private async syncTaskQueueVersioningProjection(request: SyncTaskQueueVersioningProjectionRequest): Promise<EmptyMessage> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    if (await this.taskStore.isNamespaceDeleted(namespaceId)) return {};
    const sourceRevision = Number(request.sourceRevision?.toString() ?? request.sourceRevision);
    if (!Number.isSafeInteger(sourceRevision) || sourceRevision < 1) {
      throw new RpcError(status.INVALID_ARGUMENT, 'sourceRevision must be a positive safe integer');
    }
    const payloadJson = this.required(request.payloadJson, 'payloadJson');
    let payload: WorkerVersioningProjectionPayload;
    try {
      payload = JSON.parse(payloadJson) as WorkerVersioningProjectionPayload;
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, 'payloadJson must contain a worker versioning projection');
    }
    const versioningData = encodeHistoryWorkerVersioningProjection(namespaceId, taskQueue, payload);

    for (let attempt = 0; attempt < 20; attempt += 1) {
      const current = await this.taskStore.getTaskQueueUserData(namespaceId, taskQueue);
      const currentData = current ? Buffer.from(current.dataBase64, 'base64') : undefined;
      const mergedData = replaceTaskQueueUserDataVersioningData(currentData, versioningData);
      const result = await this.taskStore.applyWorkerVersioningProjection(
        namespaceId,
        taskQueue,
        sourceRevision,
        current?.version ?? 0,
        Buffer.from(mergedData).toString('base64'),
        Date.now(),
      );
      if (result === 'applied' || result === 'stale') return {};
    }
    throw new RpcError(status.ABORTED, 'Task queue user data changed during versioning projection; retry the request');
  }

  private async syncWorkerDeploymentTaskQueueData(request: SyncWorkerDeploymentTaskQueueDataRequest): Promise<EmptyMessage> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    if (await this.taskStore.isNamespaceDeleted(namespaceId)) return {};
    const taskQueueType = Number(request.taskQueueType);
    const deploymentName = this.required(request.deploymentName, 'deploymentName');
    if (!Number.isSafeInteger(taskQueueType) || taskQueueType < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType must be a non-negative integer');
    }
    const routingConfigBase64 = String(request.routingConfigBase64 ?? '');
    const routingConfig = routingConfigBase64 ? Buffer.from(routingConfigBase64, 'base64') : undefined;
    const upsertBuildIds: unknown = request.upsertBuildIds ?? [];
    const forgetBuildIds: unknown = request.forgetBuildIds ?? [];
    if (!isNonEmptyStringArray(upsertBuildIds) || !isNonEmptyStringArray(forgetBuildIds)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Worker Deployment build ID updates must contain non-empty strings');
    }

    for (let attempt = 0; attempt < 20; attempt += 1) {
      const current = await this.taskStore.getTaskQueueUserData(namespaceId, taskQueue);
      const currentData = current ? Buffer.from(current.dataBase64, 'base64') : undefined;
      let updatedData: Uint8Array;
      try {
        updatedData = applyWorkerDeploymentTaskQueueProjection(currentData, {
          taskQueueType,
          deploymentName,
          ...(routingConfig ? { routingConfig } : {}),
          upsertBuildIds,
          forgetBuildIds,
          removeDeployment: Boolean(request.removeDeployment),
        });
      } catch (error) {
        throw new RpcError(status.INVALID_ARGUMENT,
          error instanceof Error ? error.message : 'Worker Deployment task queue data is invalid');
      }
      if ((currentData && Buffer.compare(currentData, Buffer.from(updatedData)) === 0) ||
        (!currentData && updatedData.length === 0)) return {};
      const updated = await this.taskStore.updateTaskQueueUserData(namespaceId, taskQueue,
        current?.version ?? 0, Buffer.from(updatedData).toString('base64'), Date.now());
      if (updated) return {};
    }
    throw new RpcError(status.ABORTED, 'Task queue user data changed during Worker Deployment projection; retry the request');
  }

  private addSpeculativeWorkflowTask(request: AddSpeculativeWorkflowTaskRequest): EmptyMessage {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    const execution = request.workflowExecution;
    const workflowId = this.required(execution?.workflowId, 'workflowExecution.workflowId');
    const runId = this.required(execution?.runId, 'workflowExecution.runId');
    const createdAt = hasDecodedRequestField(request, 'createdAt', request.createdAt)
      ? Number(request.createdAt) : Date.now();
    const attempt = hasDecodedRequestField(request, 'attempt', request.attempt)
      ? Number(request.attempt) : 1;
    if (!Number.isSafeInteger(createdAt) || createdAt < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'createdAt must be a non-negative safe integer');
    }
    if (!Number.isSafeInteger(attempt) || attempt < 1) {
      throw new RpcError(status.INVALID_ARGUMENT, 'attempt must be a positive safe integer');
    }
    const task: SpeculativeWorkflowTask = { namespaceId, taskQueue, workflowId, runId, createdAt, attempt };
    const key = this.speculativeWorkflowTaskKey(task);
    const previous = this.speculativeWorkflowTasks.get(key);
    if (previous && previous.taskQueue === taskQueue && previous.createdAt === createdAt && previous.attempt === attempt) {
      return {};
    }
    this.clearSpeculativeWorkflowTaskRetry(key);
    if (previous && previous.taskQueue !== taskQueue) {
      this.removeSpeculativeWorkflowTaskQueueIndex(key, previous);
    }
    this.speculativeWorkflowTasks.set(key, task);
    if (!previous) this.speculativeWorkflowTaskOrder.set(key, this.speculativeWorkflowTaskOrderSequence++);
    const queueKey = this.speculativeWorkflowTaskQueueKey(namespaceId, taskQueue);
    const queueTasks = this.speculativeWorkflowTasksByQueue.get(queueKey) ?? new Set<string>();
    queueTasks.add(key);
    this.speculativeWorkflowTasksByQueue.set(queueKey, queueTasks);
    let evicted = false;
    while (this.speculativeWorkflowTasks.size > maxSpeculativeWorkflowTasks) {
      const oldestKey = this.speculativeWorkflowTasks.keys().next().value as string | undefined;
      if (oldestKey === undefined) break;
      this.removeSpeculativeWorkflowTask(oldestKey);
      evicted = true;
    }
    const nowMonotonicMs = monotonicNow();
    if (evicted && (this.nextSpeculativeWorkflowTaskOverflowWarningAt === undefined ||
      nowMonotonicMs >= this.nextSpeculativeWorkflowTaskOverflowWarningAt)) {
      this.nextSpeculativeWorkflowTaskOverflowWarningAt = nowMonotonicMs + 60_000;
      console.warn('Matching speculative workflow task capacity reached; evicted tasks will be materialized by History');
    }
    this.wakePollWaiters(this.taskQueueWakeKey(namespaceId, taskQueue));
    this.expireSpeculativeWorkflowTasks();
    return {};
  }

  private async poll(
    request: MatchingPollRequest,
    pollKind: keyof typeof taskKinds,
    transportCancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<MatchingPollResponse> {
    const pollRequest: TaskPollRequest = request.pollRequest ?? request.request ?? {};
    const namespaceId = String(request.namespaceId ?? '');
    const taskQueue = String(pollRequest.taskQueue?.name ?? '');
    const pollerId = typeof request.pollerId === 'string' ? request.pollerId : '';
    const pollCancellationKey = namespaceId && taskQueue && pollerId
      ? this.pollKey(namespaceId, taskQueue, this.taskQueueType(pollKind), pollerId)
      : undefined;
    if (pollCancellationKey && this.consumeRecentlyCancelledPoll(pollCancellationKey)) return {};
    const workerInstanceKey = String(pollRequest.workerInstanceKey ?? '');
    const workerPollKey = namespaceId && taskQueue && workerInstanceKey
      ? this.workerInstancePollKey(namespaceId, taskQueue, this.taskQueueType(pollKind), workerInstanceKey)
      : undefined;
    const activePoll = workerPollKey
      ? { generation: this.pollShutdownGenerations.get(workerPollKey) ?? 0 }
      : undefined;
    if (workerPollKey && activePoll) {
      const activePolls = this.activeWorkerPolls.get(workerPollKey) ?? new Set<ActiveWorkerPoll>();
      activePolls.add(activePoll);
      this.activeWorkerPolls.set(workerPollKey, activePolls);
    }
    const pollCancellationKeys = pollCancellationKey
      ? [
        pollCancellationKey,
        this.pollKey(namespaceId, taskQueue, this.taskQueueType(pollKind), '*'),
      ]
      : [];
    for (const key of pollCancellationKeys) {
      this.activePollCancellationKeys.set(key, (this.activePollCancellationKeys.get(key) ?? 0) + 1);
    }
    try {
      return await this.pollInternal(request, pollKind, transportCancelled, onCancelled);
    } finally {
      for (const key of pollCancellationKeys) {
        const remaining = (this.activePollCancellationKeys.get(key) ?? 1) - 1;
        if (remaining > 0) {
          this.activePollCancellationKeys.set(key, remaining);
        } else {
          this.activePollCancellationKeys.delete(key);
          this.pollShutdownGenerations.delete(key);
        }
      }
      if (workerPollKey && activePoll) {
        const activePolls = this.activeWorkerPolls.get(workerPollKey);
        activePolls?.delete(activePoll);
        if (activePolls && activePolls.size === 0) {
          this.activeWorkerPolls.delete(workerPollKey);
          this.pollShutdownGenerations.delete(workerPollKey);
        }
      }
    }
  }

  private async pollInternal(
    request: MatchingPollRequest,
    pollKind: keyof typeof taskKinds,
    transportCancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<MatchingPollResponse> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const pollerId = this.required(request.pollerId, 'pollerId');
    const pollRequest: TaskPollRequest = { ...(request.pollRequest ?? request.request ?? {}) };
    const taskQueue = this.required(pollRequest.taskQueue?.name, 'taskQueue.name');
    if (this.isWorkerRecentlyShutdown(String(pollRequest.workerInstanceKey ?? ''))) return {};
    const sessionNormalQueue = pollKind === 'workflow' && pollRequest.sessionOptions?.singleSession
      ? String(pollRequest.taskQueue?.normalName ?? '')
      : '';
    const pollTaskQueues = [...new Set([taskQueue, ...(sessionNormalQueue ? [sessionNormalQueue] : [])])];
    const requestedIdentity = String(pollRequest.identity ?? '');
    pollRequest.identity = String(pollRequest.identity || randomUUID());
    const taskQueueType = this.taskQueueType(pollKind);
    const redeliveryKey = this.undeliveredPollResponseKey(namespaceId, taskQueue, taskQueueType,
      String(pollRequest.workerInstanceKey ?? '') || requestedIdentity);
    const partitionIdSet = request.partitionIdSet === true;
    const requestedPartitionId = partitionIdSet ? Number(request.partitionId) : undefined;
    if (partitionIdSet && (!Number.isSafeInteger(requestedPartitionId) || requestedPartitionId! < 0 ||
      requestedPartitionId! >= matchingTaskQueuePartitionCount)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'partitionId is outside the configured partition range');
    }
    const taskQueueKinds = temporal.api.enums.v1.TaskQueueKind;
    const requestQueueKind = Number(pollRequest.taskQueue?.kind ?? taskQueueKinds.TASK_QUEUE_KIND_NORMAL);
    const workerCommandsQueue = pollKind === 'nexus' &&
      requestQueueKind === taskQueueKinds.TASK_QUEUE_KIND_WORKER_COMMANDS;
    const usePartitionTree = Boolean(this.pollForwarder && partitionIdSet && !sessionNormalQueue &&
      requestQueueKind === taskQueueKinds.TASK_QUEUE_KIND_NORMAL);
    const pollerPartitionId = usePartitionTree ? requestedPartitionId : undefined;
    const metricPartition = requestQueueKind === taskQueueKinds.TASK_QUEUE_KIND_STICKY
      ? '__sticky__'
      : pollerPartitionId === undefined ? '__normal__' : String(pollerPartitionId);
    const partitionParentId = pollerPartitionId === undefined
      ? undefined
      : matchingTaskQueueParentPartitionIndex(pollerPartitionId);
    const pollerRegistration = usePartitionTree ? {
      namespaceId,
      taskQueue,
      taskQueueType,
      partitionId: pollerPartitionId!,
      pollerId,
      identity: String(pollRequest.identity),
      workerInstanceKey: String(pollRequest.workerInstanceKey ?? ''),
      leaseMs: pollerLeaseMs,
    } : undefined;
    const pollIdentity = `${pollerId}:${String(pollRequest.workerInstanceKey ?? '')}`;
    const candidateScanIdentity = JSON.stringify([
      String(pollRequest.workerInstanceKey ?? ''), requestedIdentity,
      pollRequest.workerVersionCapabilities ?? null,
      pollRequest.deploymentOptions ?? null,
      pollRequest.sessionOptions ?? null,
      Number(pollRequest.taskQueue?.kind ?? 0),
    ]);
    const pollStartedAt = Date.now();
    const pollStartedAtMonotonic = monotonicNow();
    this.pollerScalingController.record(
      namespaceId,
      taskQueue,
      taskQueueType,
      String(pollRequest.workerInstanceKey ?? ''),
      Number(pollRequest.pollerPoolInfo?.targetPollers ?? 0),
      pollStartedAt,
    );
    const pollCancelled = this.pollCancellation(
      namespaceId,
      taskQueue,
      taskQueueType,
      pollerId,
      String(pollRequest.workerInstanceKey ?? ''),
      transportCancelled,
    );
    const pollCancellationKey = this.pollKey(namespaceId, taskQueue, taskQueueType, pollerId);
    const wildcardCancellationKey = this.pollKey(namespaceId, taskQueue, taskQueueType, '*');
    const workerInstanceKey = String(pollRequest.workerInstanceKey ?? '');
    const workerCancellationKey = workerInstanceKey
      ? this.workerInstancePollKey(namespaceId, taskQueue, taskQueueType, workerInstanceKey)
      : undefined;
    const pollWakeKeys = [
      ...pollTaskQueues.map(queue => this.taskQueueWakeKey(namespaceId, queue)),
      pollCancellationKey,
      wildcardCancellationKey,
      ...(workerCancellationKey ? [workerCancellationKey] : []),
    ];
    const context = await this.history.prepareMatchingPoll({
      namespaceId,
      taskQueue,
      taskQueueType,
      pollerId,
      pollRequest,
    });
    if (workerCommandsQueue) {
      const requestedRate = Number(pollRequest.taskQueueMetadata?.maxTasksPerSecond?.value ?? 0);
      this.recordWorkerCommandPoller(
        namespaceId,
        taskQueue,
        String(pollRequest.identity),
        workerInstanceKey,
        pollStartedAt,
        Number.isFinite(requestedRate) ? Math.max(0, requestedRate) : 0,
      );
    }
    const deadline = monotonicNow() + this.pollTimeoutMs;
    const owner = String(pollRequest.identity);
    let pollerRegistered = false;
    let nextPollerRenewAt = pollStartedAtMonotonic + Math.floor(pollerLeaseMs / 3);
    if (pollerRegistration) {
      await this.taskStore.registerTaskQueuePoller(pollerRegistration);
      pollerRegistered = true;
    }
    const pollForwardAt = monotonicNow() + pollForwardingGraceMs;
    let matchingCandidateScanStartIndex = 0;
    let matchingCandidateScanPageCount = 0;
    let continuesCandidateScan = false;
    let scannedQueueVersions: ReadonlyMap<string, number> = new Map();
    const scanProgress = new Map<string, MatchingCandidateScanProgress>();
    const fifoByQueue = new Map<string, boolean>([[taskQueue, context.queueConfig?.fairnessEnabled !== true]]);
    const emptyResponse = (): MatchingPollResponse => this.emptyPollResponse(pollKind);
    const scalingDecision = (
      recordTargetPoller = true,
      taskDeliveredFromBacklog = false,
    ): Promise<PollerScalingDecision | undefined> => this.pollerScalingDecision(
      namespaceId, taskQueue, taskQueueType, pollRequest, pollStartedAtMonotonic,
      context.namespaceName, pollKind, metricPartition, recordTargetPoller, taskDeliveredFromBacklog,
    );
    // Delivers a task that has already been started in History. If the poll is cancelled before the
    // response can be returned, the started task is kept for redelivery instead of being dropped.
    const deliverStartedTask = async (
      response: MatchingPollResponse,
      decide: () => Promise<PollerScalingDecision | undefined>,
    ): Promise<MatchingPollResponse> => {
      if (!pollCancelled()) {
        const decision = await this.pollerScalingDecisionOrUndefined(decide);
        if (!pollCancelled()) return this.withPollerScalingDecision(response, pollKind, decision);
      }
      this.stashUndeliveredPollResponse(redeliveryKey, namespaceId, taskQueue, response);
      return emptyResponse();
    };

    try {
      while (!pollCancelled() && monotonicNow() < deadline) {
        if (pollerRegistration && pollerRegistered && monotonicNow() >= nextPollerRenewAt) {
          await this.taskStore.registerTaskQueuePoller(pollerRegistration);
          nextPollerRenewAt = monotonicNow() + Math.floor(pollerLeaseMs / 3);
        }
        let matchingCandidateScanAdvanced = false;
        const queueVersions = new Map<string, number>();
        for (const candidateTaskQueue of pollTaskQueues) {
          queueVersions.set(candidateTaskQueue,
            await this.taskStore.getTaskQueueChangeVersion(namespaceId, candidateTaskQueue));
        }
        if (!continuesCandidateScan) {
          // Changes made while a scan is in progress wake the poll for another scan.
          scannedQueueVersions = queueVersions;
          scanProgress.clear();
          matchingCandidateScanPageCount = 0;
        }
        continuesCandidateScan = false;
        if (!workerCommandsQueue) {
          const redelivered = this.takeUndeliveredPollResponse(redeliveryKey);
          if (redelivered) return await deliverStartedTask(redelivered, () => scalingDecision(false, true));
        }
        if (pollKind === 'nexus' && !workerCommandsQueue) {
          const dispatch = this.takeNexusTaskDispatch(namespaceId, taskQueue);
          if (dispatch) {
            let dispatchRequest: NexusRequest;
            try {
              dispatchRequest = this.nexusTaskDispatchRequestForPoll(dispatch);
            } catch (error) {
              // A malformed dispatch must fail on its own instead of failing the poller that picked it up.
              this.finishNexusTaskDispatch(dispatch, {
                failureJson: JSON.stringify({ message: error instanceof Error ? error.message : 'Nexus dispatch is invalid' }),
              });
              continue;
            }
            const response: MatchingPollResponse = {
              response: {
                taskToken: nexusDispatchTaskToken({ namespaceId, taskQueue, dispatchId: dispatch.dispatchId }),
                request: dispatchRequest,
                pollerGroupId: String(pollRequest.pollerGroupId ?? ''),
                pollerGroupInfos: [],
              },
            };
            const decision = await this.pollerScalingDecisionOrUndefined(() => scalingDecision());
            if (pollCancelled()) {
              this.requeueNexusTaskDispatch(dispatch);
              return emptyResponse();
            }
            return this.withPollerScalingDecision(response, pollKind, decision);
          }
        }
        if (workerCommandsQueue) {
          const dispatch = this.takeWorkerCommandDispatch(namespaceId, taskQueue);
          if (dispatch) {
            const response: MatchingPollResponse = {
              response: {
                taskToken: workerCommandTaskToken({ namespaceId, taskQueue, dispatchId: dispatch.dispatchId }),
                request: dispatch.request,
                pollerGroupId: String(pollRequest.pollerGroupId ?? ''),
                pollerGroupInfos: [],
              },
            };
            const decision = await this.pollerScalingDecisionOrUndefined(() => scalingDecision());
            if (pollCancelled()) {
              this.requeueWorkerCommandDispatch(dispatch);
              return emptyResponse();
            }
            this.recordWorkerCommandTaskDispatch(namespaceId, taskQueue, Date.now());
            return this.withPollerScalingDecision(response, pollKind, decision);
          }
          if (!pollCancelled()) {
            await this.waitForPollWakeup(
              namespaceId,
              pollTaskQueues,
              queueVersions,
              pollWakeKeys,
              () => this.hasWorkerCommandDispatch(namespaceId, taskQueue),
              pollCancelled,
              Math.min(pollRecheckIntervalMs, Math.max(0, deadline - monotonicNow())),
              onCancelled,
            );
          }
          continue;
        }
        const ownedPartitionsByQueue = new Map<string, Set<number>>();
        await Promise.all(pollTaskQueues.map(async candidateTaskQueue => {
          // Queue versions were captured before this check, so an arrival racing it wakes the poll.
          if (this.taskStore.hasReadyTasks &&
            !await this.taskStore.hasReadyTasks(namespaceId, candidateTaskQueue, taskQueueType)) return;
          ownedPartitionsByQueue.set(candidateTaskQueue, new Set(await this.ownedTaskQueuePartitions(
            namespaceId, candidateTaskQueue, taskQueueType,
          )));
        }));
        const activePollerPartitions = pollerPartitionId === undefined || !ownedPartitionsByQueue.size
          ? undefined
          : new Set(await this.taskStore.getTaskQueuePollerPartitions(namespaceId, taskQueue, taskQueueType));
        const candidateScanRequests: Array<{
          taskQueue: string;
          kind: MatchingTaskKind;
          partitionId?: number;
          normalizedPartitionIds: number[];
        }> = [];
        for (const candidateTaskQueue of pollTaskQueues) {
          const ownedPartitions = ownedPartitionsByQueue.get(candidateTaskQueue) ?? new Set<number>();
          if (ownedPartitions.size === 0) continue;
          const preferredPartitionId = pollerPartitionId ?? matchingTaskPartitionIndex(
            `${namespaceId}:${taskQueueType}:${candidateTaskQueue}:${pollIdentity}`,
            matchingTaskQueuePartitionCount,
          );
          const candidatePartitionIds = pollerPartitionId !== undefined && candidateTaskQueue === taskQueue && activePollerPartitions
            ? [pollerPartitionId, ...matchingTaskQueuePartitionDescendants(pollerPartitionId)]
              .filter(candidatePartitionId => matchingTaskQueueNearestActiveAncestor(
                candidatePartitionId, activePollerPartitions,
              ) === pollerPartitionId)
            : undefined;
          const normalizedPartitionIds = (candidatePartitionIds === undefined
            ? [...ownedPartitions]
            : candidatePartitionIds.filter(candidatePartitionId => ownedPartitions.has(candidatePartitionId)))
            .sort((left, right) => left - right);
          if (normalizedPartitionIds.length === 0) continue;
          for (const kind of taskKinds[pollKind]) {
            if (pollCancelled()) break;
            for (const partitionId of pollerPartitionId === undefined ? [preferredPartitionId, undefined] : [undefined]) {
              if (partitionId !== undefined && !ownedPartitions.has(partitionId)) continue;
              candidateScanRequests.push({
                taskQueue: candidateTaskQueue,
                kind,
                ...(partitionId === undefined ? {} : { partitionId }),
                normalizedPartitionIds,
              });
            }
          }
        }
        if (candidateScanRequests.length > 0) {
          const startIndex = matchingCandidateScanStartIndex % candidateScanRequests.length;
          let scanRequestsVisited = 0;
          for (; scanRequestsVisited < candidateScanRequests.length &&
            matchingCandidateScanPageCount < matchingCandidateScanPageBudget; scanRequestsVisited += 1) {
            const scanRequest = candidateScanRequests[(startIndex + scanRequestsVisited) % candidateScanRequests.length]!;
            const { taskQueue: candidateTaskQueue, kind, partitionId, normalizedPartitionIds } = scanRequest;
              const fifo = fifoByQueue.get(candidateTaskQueue) ?? false;
              const scanKey = JSON.stringify([
                namespaceId, candidateTaskQueue, taskQueueType, kind, candidateScanIdentity,
                partitionId ?? null, normalizedPartitionIds, fifo,
              ]);
              if (scanProgress.get(scanKey) === 'finished') continue;
              const scanState = this.matchingCandidateScanState(scanKey, Date.now());
              const scanRevision = scanState.revision;
              // Read the head first: tasks may have arrived or become eligible in front of the cursor.
              const after = scanProgress.has(scanKey) ? scanState.cursor : undefined;
              const enableAdaptiveOrderedScan = partitionId === undefined &&
                normalizedPartitionIds.length === matchingTaskQueuePartitionCount &&
                normalizedPartitionIds.every((candidatePartitionId, index) => candidatePartitionId === index);
              const pageQuery = {
                namespaceId,
                taskQueue: candidateTaskQueue,
                kind,
                limit: fifo ? matchingCandidatePageSize : matchingFairnessCandidatePageSize,
                ...(fifo ? { orderByFifo: true, ...(kind === 'workflow' ? { includeCursors: true } : {}) } : {}),
                ...(partitionId === undefined ? {} : { partitionId }),
                ...(partitionId === undefined ? { partitionIds: normalizedPartitionIds } : {}),
              };
              let smallPageRead = false;
              const fetchCandidatePage = async (after?: MatchingTaskCandidateCursor) => {
                const query = { ...pageQuery, ...(after === undefined ? {} : { after }) };
                smallPageRead = false;
                if (this.taskStore.supportsSmallFifoCandidateReads && fifo && kind === 'workflow' && partitionId !== undefined) {
                  const page = await this.listMatchingCandidatePage({ ...query, limit: fifoInitialCandidatePageSize });
                  const cursors = page.cursors;
                  // Partial pages and stores without cursor metadata keep the full query.
                  if (!page.hasMore && cursors?.length === page.candidates.length &&
                    page.candidates.every((candidate, index) => candidate.namespaceId === namespaceId &&
                      candidate.partitionId === partitionId &&
                      cursors[index]?.taskId === candidate.id) &&
                    (!cursors.length || page.nextCursor?.taskId === cursors.at(-1)?.taskId)) {
                    smallPageRead = true;
                    return page;
                  }
                }
                const page = await (enableAdaptiveOrderedScan
                  ? this.listMatchingCandidatePageWithAdaptiveScan(scanKey, scanState, scanRevision, query)
                  : this.listMatchingCandidatePage(query));
                if (fifo) return page;
                const previousProbes = scanState.fairnessProbes;
                const collected = await matchingFairCandidates(query, page,
                  probe => this.listMatchingCandidatePage(probe), previousProbes);
                if (this.matchingCandidateScanStates.get(scanKey) === scanState && scanState.revision === scanRevision &&
                  scanState.fairnessProbes === previousProbes) {
                  if (collected.probes) scanState.fairnessProbes = collected.probes;
                  else delete scanState.fairnessProbes;
                }
                return collected.page;
              };
              let candidatePage = await fetchCandidatePage(after);
              matchingCandidateScanPageCount += 1;
              let candidates = candidatePage.candidates;
              if (!candidates.length) {
                matchingCandidateScanAdvanced = this.passMatchingCandidatePage(
                  scanKey, scanRevision, candidatePage.nextCursor, scanProgress, Date.now(),
                ) || matchingCandidateScanAdvanced;
                continue;
              }

              const evaluate = (batch: LeasedTask[]) => this.history.evaluateMatchingTaskCandidates({
                namespaceId, taskQueue: candidateTaskQueue, taskQueueType, kind, pollRequest, candidates: batch,
              });
              let evaluated: Awaited<ReturnType<typeof evaluate>>;
              if (fifo && kind === 'workflow' && candidates.every(candidate => candidate.namespaceId === namespaceId)) {
                const result: Awaited<ReturnType<typeof evaluateFifoCandidatePage>> = smallPageRead
                  ? await evaluateFifoCandidatePage(candidatePage,
                    (after, limit) => this.listMatchingCandidatePage({ ...pageQuery, after, limit }),
                    evaluate, matchingCandidatePageSize)
                  : await evaluateFifoMatchingCandidates(candidatePage, evaluate);
                if (smallPageRead) {
                  candidatePage = { ...candidatePage };
                  if (result.nextCursor) candidatePage.nextCursor = result.nextCursor;
                  else delete candidatePage.nextCursor;
                }
                candidates = result.candidates;
                evaluated = result;
              } else {
                evaluated = await evaluate(candidates);
              }
              const evaluatedFifo = evaluated.queueConfig?.fairnessEnabled !== true;
              if (fifo !== evaluatedFifo) {
                fifoByQueue.set(candidateTaskQueue, evaluatedFifo);
                matchingCandidateScanAdvanced = true;
                continue;
              }
              for (const candidate of candidates) {
                const reason = evaluated.decisions.get(candidate.id)?.dropReason;
                if (!reason) continue;
                const dropped = await this.taskStore.dropQueuedTask(candidate.id);
                if (dropped) {
                  this.prometheusMetrics?.recordMatchingTaskDropped({
                    namespaceId: dropped.namespaceId,
                    taskQueue: dropped.taskQueue,
                    reason,
                  });
                }
              }
              const leasePartitions = new Set<number | undefined>();
              if (partitionId === undefined) {
                for (const candidate of candidates) {
                  if (Number.isSafeInteger(candidate.partitionId)) leasePartitions.add(candidate.partitionId);
                }
              } else {
                leasePartitions.add(partitionId);
              }
              if (!leasePartitions.size) leasePartitions.add(undefined);
              let hasEligibleCandidate = false;
              for (const decision of evaluated.decisions.values()) {
                if (decision.eligible) {
                  hasEligibleCandidate = true;
                  break;
                }
              }
              let task: LeasedTask | undefined;
              for (const leasePartitionId of leasePartitions) {
                task = await this.taskStore.leaseTask({
                  namespaceId,
                  taskQueue: candidateTaskQueue,
                  ...(leasePartitionId === undefined ? {} : { partitionId: leasePartitionId }),
                  ...(pollerPartitionId === undefined ? {} : {
                    pollerPartitionId,
                    pollerId,
                  }),
                  candidateIds: candidates.filter(candidate => leasePartitionId === undefined ||
                    candidate.partitionId === leasePartitionId).map(candidate => candidate.id),
                  kind,
                  taskQueueType,
                  owner,
                  leaseMs: 60_000,
                  queueConfig: evaluated.queueConfig,
                  ...(hasEligibleCandidate ? {
                    onRateLimited: () => {
                      if (candidateTaskQueue === taskQueue) {
                        this.pollerScalingController.recordTaskQueueRateLimit(namespaceId, taskQueue, taskQueueType);
                      }
                    },
                  } : {}),
                  eligibleTasks: evaluated.decisions,
                });
                if (task) break;
              }
              if (hasEligibleCandidate) {
                if (after) scanState.restartAt ??= Date.now() + matchingCandidateScanRestartMs;
              } else if (!task) {
                const lastPage = !candidatePage.hasMore && candidates.length < pageQuery.limit;
                matchingCandidateScanAdvanced = this.passMatchingCandidatePage(
                  scanKey, scanRevision, lastPage ? undefined : candidatePage.nextCursor, scanProgress, Date.now(),
                ) || matchingCandidateScanAdvanced;
              }
              if (task) {
                if (pollCancelled()) {
                  await this.taskStore.releaseTask(task.id, task.taskToken);
                  break;
                }
                const response = await this.startTask(namespaceId, pollRequest, pollKind, task,
                  pollKind === 'activity' ? this.activityExecutionPrincipal(request.resolvedPrincipal) : undefined);
                // A stale task was dropped; keep polling for the next one instead of failing the poll.
                if (!response) continue;
                return await deliverStartedTask(response, () => scalingDecision(false, true));
              }
          }
          matchingCandidateScanStartIndex = (startIndex + scanRequestsVisited) % candidateScanRequests.length;
          if (scanRequestsVisited < candidateScanRequests.length) matchingCandidateScanAdvanced = true;
        }
        if (pollKind === 'workflow') {
          const speculativeTask = this.speculativeWorkflowTaskFor(namespaceId, pollTaskQueues);
          if (speculativeTask) {
            const key = this.speculativeWorkflowTaskKey(speculativeTask);
            this.speculativeWorkflowTaskPollsInFlight.add(key);
            try {
              const response = await this.history.pollSpeculativeWorkflowTask(
                namespaceId,
                speculativeTask.taskQueue,
                pollRequest,
                { workflowId: speculativeTask.workflowId, runId: speculativeTask.runId },
              );
              if (Buffer.from(response.taskToken ?? new Uint8Array()).byteLength > 0) {
                if (this.speculativeWorkflowTasks.get(key) === speculativeTask) this.removeSpeculativeWorkflowTask(key);
                return await deliverStartedTask(toMatchingWorkflowTaskQueueResponse(response), () => scalingDecision(true, false));
              }
            } catch (error) {
              const code = Number((error as { code?: unknown } | null)?.code);
              if (code !== status.UNAVAILABLE && code !== status.DEADLINE_EXCEEDED) throw error;
            } finally {
              this.speculativeWorkflowTaskPollsInFlight.delete(key);
              const pending = this.speculativeWorkflowTasks.get(key);
              if (pending === speculativeTask) {
                const retry = setTimeout(() => {
                  this.speculativeWorkflowTaskRetries.delete(key);
                  this.wakePollWaiters(this.taskQueueWakeKey(namespaceId, pending.taskQueue));
                }, speculativeWorkflowTaskRetryMs);
                this.speculativeWorkflowTaskRetries.set(key, retry.unref());
              } else if (pending) {
                // A new attempt arrived for this execution while History was answering the previous poll.
                this.wakePollWaiters(this.taskQueueWakeKey(namespaceId, pending.taskQueue));
              }
            }
          }
        }
        if (pollerRegistration && pollerRegistered && partitionParentId !== undefined &&
          monotonicNow() >= pollForwardAt) {
          await this.taskStore.unregisterTaskQueuePoller(pollerRegistration);
          pollerRegistered = false;
          const methodName = pollKind === 'workflow' ? 'pollWorkflowTaskQueue'
            : pollKind === 'activity' ? 'pollActivityTaskQueue' : 'pollNexusTaskQueue';
          const forwarded = await this.pollForwarder!.forwardPollToParent({
            methodName,
            namespaceId,
            taskQueue,
            taskQueueType,
            sourcePartitionId: pollerPartitionId!,
            parentPartitionId: partitionParentId,
            request,
            cancelled: pollCancelled,
            ...(onCancelled ? { onCancelled } : {}),
          });
          if (forwarded && pollCancelled() && pollResponseHasTask(pollKind, forwarded)) {
            this.stashUndeliveredPollResponse(redeliveryKey, namespaceId, taskQueue, forwarded);
            return emptyResponse();
          }
          if (forwarded) return forwarded;
          break;
        }
        const shouldYieldCandidateScan = matchingCandidateScanAdvanced &&
          matchingCandidateScanPageCount >= matchingCandidateScanPageBudget;
        continuesCandidateScan = matchingCandidateScanAdvanced;
        if (matchingCandidateScanAdvanced && !shouldYieldCandidateScan) continue;
        matchingCandidateScanPageCount = 0;
        if (!pollCancelled()) {
          await this.waitForPollWakeup(
            namespaceId,
            pollTaskQueues,
            shouldYieldCandidateScan ? queueVersions : scannedQueueVersions,
            pollWakeKeys,
            () => (pollKind === 'nexus' && !workerCommandsQueue && this.hasNexusTaskDispatch(namespaceId, taskQueue)) ||
              (pollKind === 'workflow' && Boolean(this.speculativeWorkflowTaskFor(namespaceId, pollTaskQueues))) ||
              this.hasUndeliveredPollResponse(redeliveryKey),
            pollCancelled,
            Math.min(
              shouldYieldCandidateScan ? matchingCandidateScanYieldMs : pollRecheckIntervalMs,
              Math.max(0, deadline - monotonicNow()),
              pollerRegistration && partitionParentId !== undefined
                ? Math.max(0, pollForwardAt - monotonicNow())
                : Number.MAX_SAFE_INTEGER,
            ),
            onCancelled,
          );
        }
      }

      if (!pollCancelled()) await scalingDecision(true, false);
      return emptyResponse();
    } finally {
      if (pollerRegistration && pollerRegistered) {
        try {
          await this.taskStore.unregisterTaskQueuePoller(pollerRegistration);
        } catch (error) {
          console.error('Unable to release Matching task poller lease', error);
        }
      }
    }
  }

  private async pollerScalingDecision(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    pollRequest: TaskPollRequest,
    pollStartedAtMonotonic: number,
    namespaceName: string,
    taskType: PollerScalingTaskType,
    partition: string,
    recordTargetPoller = true,
    taskDeliveredFromBacklog = false,
  ): Promise<PollerScalingDecision | undefined> {
    const targetPollers = Number(pollRequest.pollerPoolInfo?.targetPollers ?? 0);
    if (!Number.isSafeInteger(targetPollers) || targetPollers <= 0) return undefined;
    const workerInstanceKey = String(pollRequest.workerInstanceKey ?? '');
    const stats = await this.history.getPollerScalingStats({
      namespaceId,
      taskQueue,
      taskQueueType,
      workerInstanceKey,
      identity: String(pollRequest.identity ?? workerInstanceKey),
      targetPollers,
      recordTargetPoller,
    });
    return this.pollerScalingController.decide({
      namespaceId,
      taskQueue,
      taskQueueType,
      namespaceName,
      taskType,
      partition,
      enablePollerScalingDecisionMetrics: stats.enablePollerScalingDecisionMetrics,
      workerInstanceKey,
      targetPollers,
      queueTargetPollerTotal: stats.totalTargetPollers,
      queuePollerCount: stats.activePollerCount,
      pollWaitMs: Math.max(0, monotonicNow() - pollStartedAtMonotonic),
      taskDeliveredFromBacklog,
      backlogCount: stats.approximateBacklogCount,
      backlogAgeMs: stats.approximateBacklogAgeMs,
      tasksAddRate: stats.tasksAddRate,
      tasksDispatchRate: stats.tasksDispatchRate,
      taskAddToDispatchRatio: stats.taskAddToDispatchRatio,
    });
  }

  private matchingCandidateScanState(key: string, now: number): MatchingCandidateScanState {
    if (now >= this.nextMatchingCandidateCursorCleanupAt) {
      this.nextMatchingCandidateCursorCleanupAt = now + matchingCandidateCursorCleanupIntervalMs;
      const expiredBefore = now - matchingCandidateCursorTtlMs;
      for (const [stateKey, state] of this.matchingCandidateScanStates) {
        if (state.lastUsedAt <= expiredBefore) this.matchingCandidateScanStates.delete(stateKey);
      }
      const excess = this.matchingCandidateScanStates.size - matchingCandidateCursorMaxSize;
      if (excess > 0) {
        const oldest = [...this.matchingCandidateScanStates.entries()]
          .sort((left, right) => left[1].lastUsedAt - right[1].lastUsedAt)
          .slice(0, excess);
        for (const [stateKey] of oldest) this.matchingCandidateScanStates.delete(stateKey);
      }
    }
    let state = this.matchingCandidateScanStates.get(key);
    if (state) {
      state.lastUsedAt = now;
      this.matchingCandidateScanStates.delete(key);
      this.matchingCandidateScanStates.set(key, state);
      return state;
    }
    while (this.matchingCandidateScanStates.size >= matchingCandidateCursorMaxSize) {
      const oldestKey = this.matchingCandidateScanStates.keys().next().value;
      if (oldestKey === undefined) break;
      this.matchingCandidateScanStates.delete(oldestKey);
    }
    state = {
      revision: 0,
      cursor: undefined,
      lastUsedAt: now,
      preferOrderedScan: false,
      orderedScanRejected: false,
      orderedScanPlanRevision: 0,
    };
    this.matchingCandidateScanStates.set(key, state);
    return state;
  }

  private async listMatchingCandidatePage(query: MatchingTaskCandidatePageQuery): Promise<MatchingTaskCandidatePage> {
    if (this.taskStore.listCandidatePage) return this.taskStore.listCandidatePage(query);
    return {
      candidates: await this.taskStore.listCandidates(query.namespaceId, query.taskQueue, query.kind,
        query.limit, query.partitionId, query.partitionIds),
    };
  }

  private async listMatchingCandidatePageWithAdaptiveScan(
    key: string,
    scanState: MatchingCandidateScanState,
    expectedCursorRevision: number,
    query: MatchingTaskCandidatePageQuery,
  ): Promise<MatchingTaskCandidatePage> {
    const planRevision = scanState.orderedScanPlanRevision;
    const useOrderedScan = scanState.preferOrderedScan;
    const startedAt = monotonicNow();
    const candidatePage = await this.listMatchingCandidatePage({
      ...query,
      ...(useOrderedScan ? { preferOrderedScan: true } : {}),
    });
    const elapsedMs = monotonicNow() - startedAt;
    if (this.matchingCandidateScanStates.get(key) !== scanState ||
      scanState.revision !== expectedCursorRevision || scanState.orderedScanPlanRevision !== planRevision) {
      return candidatePage;
    }

    if (useOrderedScan) {
      if (candidatePage.candidates.length < (query.limit ?? matchingCandidatePageSize)) {
        scanState.preferOrderedScan = false;
        delete scanState.orderedScanBaselineMs;
        scanState.orderedScanPlanRevision += 1;
      } else if (scanState.orderedScanBaselineMs === undefined || elapsedMs >= scanState.orderedScanBaselineMs) {
        scanState.preferOrderedScan = false;
        scanState.orderedScanRejected = true;
        delete scanState.orderedScanBaselineMs;
        scanState.orderedScanPlanRevision += 1;
      }
    } else if (candidatePage.candidates.length === (query.limit ?? matchingCandidatePageSize) &&
      !scanState.orderedScanRejected && elapsedMs >= matchingCandidateOrderedScanThresholdMs) {
      scanState.preferOrderedScan = true;
      scanState.orderedScanBaselineMs = elapsedMs;
      scanState.orderedScanPlanRevision += 1;
    }
    return candidatePage;
  }

  private async ownedTaskQueuePartitions(namespaceId: string, taskQueue: string, taskQueueType: number): Promise<number[]> {
    if (this.taskStore.getOwnedTaskQueuePartitions) {
      return this.taskStore.getOwnedTaskQueuePartitions(namespaceId, taskQueue, taskQueueType);
    }
    return Array.from({ length: matchingTaskQueuePartitionCount }, (_, partitionId) => partitionId);
  }

  /**
   * Moves a scan past a page without an eligible task; no next cursor means the page was the last one.
   * Returns whether the poll has another page to read before it waits for new work.
   */
  private passMatchingCandidatePage(
    key: string,
    expectedRevision: number,
    nextCursor: MatchingTaskCandidateCursor | undefined,
    progress: Map<string, MatchingCandidateScanProgress>,
    now: number,
  ): boolean {
    const state = this.matchingCandidateScanStates.get(key);
    const previous = progress.get(key);
    if (!nextCursor) {
      // A resumed scan has not covered the tasks between the head and the cursor it started at.
      progress.set(key, previous === 'resumed' ? 'from-head' : 'finished');
      if (state?.cursor) this.advanceMatchingCandidateScan(key, expectedRevision, undefined, now);
      return previous === 'resumed';
    }
    if (!previous && state?.cursor && (state.restartAt === undefined || now < state.restartAt)) {
      progress.set(key, 'resumed');
      return true;
    }
    if (!previous) {
      progress.set(key, 'from-head');
      delete state?.restartAt;
    }
    this.advanceMatchingCandidateScan(key, expectedRevision, nextCursor, now);
    return true;
  }

  private advanceMatchingCandidateScan(
    key: string,
    expectedRevision: number,
    cursor: MatchingTaskCandidateCursor | undefined,
    now: number,
  ): boolean {
    const state = this.matchingCandidateScanStates.get(key);
    if (!state || state.revision !== expectedRevision) return false;
    state.cursor = cursor;
    delete state.fairnessProbes;
    state.revision += 1;
    if (cursor === undefined) {
      delete state.restartAt;
      state.preferOrderedScan = false;
      state.orderedScanRejected = false;
      delete state.orderedScanBaselineMs;
      state.orderedScanPlanRevision += 1;
    }
    state.lastUsedAt = now;
    this.matchingCandidateScanStates.delete(key);
    this.matchingCandidateScanStates.set(key, state);
    return true;
  }

  private speculativeWorkflowTaskFor(namespaceId: string, taskQueues: string[]): SpeculativeWorkflowTask | undefined {
    this.expireSpeculativeWorkflowTasks();
    const expiredBefore = Date.now() - SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT_MS;
    let selected: SpeculativeWorkflowTask | undefined;
    let selectedOrder: bigint | undefined;
    for (const taskQueue of taskQueues) {
      const queueKey = this.speculativeWorkflowTaskQueueKey(namespaceId, taskQueue);
      const queueTasks = this.speculativeWorkflowTasksByQueue.get(queueKey);
      if (!queueTasks) continue;
      for (const key of queueTasks) {
        const task = this.speculativeWorkflowTasks.get(key);
        if (!task) {
          queueTasks.delete(key);
          continue;
        }
        if (task.createdAt <= expiredBefore) {
          this.removeSpeculativeWorkflowTask(key);
          continue;
        }
        // Selection and wake-up must agree. An immediate wake here can starve the in-flight History RPC.
        if (this.speculativeWorkflowTaskPollsInFlight.has(key) || this.speculativeWorkflowTaskRetries.has(key)) continue;
        const order = this.speculativeWorkflowTaskOrder.get(key);
        if (order !== undefined && (selectedOrder === undefined || order < selectedOrder)) {
          selected = task;
          selectedOrder = order;
        }
      }
      if (queueTasks.size === 0) this.speculativeWorkflowTasksByQueue.delete(queueKey);
    }
    return selected;
  }

  private expireSpeculativeWorkflowTasks(): void {
    const nowMonotonicMs = monotonicNow();
    if (this.nextSpeculativeWorkflowTaskCleanupAt !== undefined &&
      nowMonotonicMs < this.nextSpeculativeWorkflowTaskCleanupAt) return;
    this.nextSpeculativeWorkflowTaskCleanupAt = nowMonotonicMs + speculativeWorkflowTaskCleanupIntervalMs;
    const expiredBefore = Date.now() - SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT_MS;
    for (const [key, task] of this.speculativeWorkflowTasks) {
      if (task.createdAt <= expiredBefore) this.removeSpeculativeWorkflowTask(key);
    }
  }

  private clearSpeculativeWorkflowTaskRetry(key: string): void {
    const retry = this.speculativeWorkflowTaskRetries.get(key);
    if (retry) {
      clearTimeout(retry);
      this.speculativeWorkflowTaskRetries.delete(key);
    }
  }

  private removeSpeculativeWorkflowTask(key: string): void {
    const task = this.speculativeWorkflowTasks.get(key);
    if (!task) return;
    this.speculativeWorkflowTasks.delete(key);
    this.speculativeWorkflowTaskOrder.delete(key);
    this.clearSpeculativeWorkflowTaskRetry(key);
    this.removeSpeculativeWorkflowTaskQueueIndex(key, task);
  }

  private removeSpeculativeWorkflowTaskQueueIndex(key: string, task: SpeculativeWorkflowTask): void {
    const queueKey = this.speculativeWorkflowTaskQueueKey(task.namespaceId, task.taskQueue);
    const queueTasks = this.speculativeWorkflowTasksByQueue.get(queueKey);
    queueTasks?.delete(key);
    if (queueTasks?.size === 0) this.speculativeWorkflowTasksByQueue.delete(queueKey);
  }

  private speculativeWorkflowTaskQueueKey(namespaceId: string, taskQueue: string): string {
    return JSON.stringify([namespaceId, taskQueue]);
  }

  private speculativeWorkflowTaskKey(task: Pick<SpeculativeWorkflowTask, 'namespaceId' | 'workflowId' | 'runId'>): string {
    return JSON.stringify([task.namespaceId, task.workflowId, task.runId]);
  }

  private emptyPollResponse(pollKind: PollKind): MatchingPollResponse {
    return pollKind === 'workflow'
      ? toMatchingWorkflowTaskQueueResponse({})
      : pollKind === 'activity'
        ? toMatchingActivityTaskQueueResponse({})
        : toMatchingNexusTaskQueueResponse({});
  }

  /** Poller scaling hints are advisory; failing to compute one must never lose a task that was already handed out. */
  private async pollerScalingDecisionOrUndefined(
    decide: () => Promise<PollerScalingDecision | undefined>,
  ): Promise<PollerScalingDecision | undefined> {
    try {
      return await decide();
    } catch (error) {
      console.warn('Unable to compute a Matching poller scaling decision', error);
      return undefined;
    }
  }

  private undeliveredPollResponseKey(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerKey: string,
  ): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType, workerKey]);
  }

  private stashUndeliveredPollResponse(
    key: string,
    namespaceId: string,
    taskQueue: string,
    response: MatchingPollResponse,
  ): void {
    const now = Date.now();
    this.expireUndeliveredPollResponses(now);
    const queued = this.undeliveredPollResponses.get(key) ?? [];
    queued.push({ response, expiresAt: now + undeliveredPollResponseTtlMs });
    while (queued.length > undeliveredPollResponseMaxPerQueue) {
      queued.shift();
      console.warn('Dropping an undelivered started Matching task because its redelivery buffer is full');
    }
    this.undeliveredPollResponses.delete(key);
    this.undeliveredPollResponses.set(key, queued);
    while (this.undeliveredPollResponses.size > undeliveredPollResponseMaxQueues) {
      const oldestKey = this.undeliveredPollResponses.keys().next().value;
      if (oldestKey === undefined) break;
      this.undeliveredPollResponses.delete(oldestKey);
      console.warn('Dropping undelivered started Matching tasks because the redelivery buffer is full');
    }
    this.wakePollWaiters(this.taskQueueWakeKey(namespaceId, taskQueue));
  }

  private takeUndeliveredPollResponse(key: string): MatchingPollResponse | undefined {
    const queued = this.undeliveredPollResponses.get(key);
    if (!queued) return undefined;
    const now = Date.now();
    let response: MatchingPollResponse | undefined;
    while (queued.length > 0 && !response) {
      const candidate = queued.shift()!;
      if (candidate.expiresAt > now) response = candidate.response;
      else console.warn('Dropping an undelivered started Matching task after its redelivery window expired');
    }
    if (queued.length === 0) this.undeliveredPollResponses.delete(key);
    return response;
  }

  private hasUndeliveredPollResponse(key: string): boolean {
    return (this.undeliveredPollResponses.get(key)?.length ?? 0) > 0;
  }

  private expireUndeliveredPollResponses(now: number): void {
    for (const [key, queued] of this.undeliveredPollResponses) {
      const live = queued.filter(entry => entry.expiresAt > now);
      if (live.length === queued.length) continue;
      console.warn(`Dropping ${queued.length - live.length} undelivered started Matching task(s) after the redelivery window expired`);
      if (live.length > 0) this.undeliveredPollResponses.set(key, live);
      else this.undeliveredPollResponses.delete(key);
    }
  }

  private withPollerScalingDecision(
    response: MatchingPollResponse,
    pollKind: keyof typeof taskKinds,
    decision: PollerScalingDecision | undefined,
  ): MatchingPollResponse {
    if (!decision) return response;
    if (pollKind !== 'nexus') return { ...response, pollerScalingDecision: decision };
    const nexusResponse = 'response' in response ? response.response : undefined;
    return {
      ...response,
      response: { ...(nexusResponse ?? {}), pollerScalingDecision: decision },
    };
  }

  private async startTask(
    namespaceId: string,
    pollRequest: TaskPollRequest,
    pollKind: keyof typeof taskKinds,
    task: LeasedTask,
    principal?: ActivityExecutionPrincipalRecord,
  ): Promise<MatchingPollResponse | undefined> {
    const startRequest = {
      namespaceId,
      workflowExecution: { workflowId: task.workflowId, runId: task.runId },
      scheduledEventId: task.scheduledEventId,
      requestId: randomUUID(),
      pollRequest,
      taskToken: Buffer.from(task.taskToken, 'base64url'),
      taskId: task.id,
      attempt: task.attempt,
      leaseUntil: task.leaseUntil,
      taskRevision: task.matchingTaskRevision,
      ...(pollKind === 'activity' && principal ? { resolvedPrincipal: principal } : {}),
    };
    try {
      if (pollKind === 'workflow') {
        const response = await this.history.recordWorkflowTaskStarted(startRequest);
        return toMatchingWorkflowTaskQueueResponse(response);
      }
      if (pollKind === 'activity') {
        const response = await this.history.recordActivityTaskStarted(startRequest);
        return toMatchingActivityTaskQueueResponse(response);
      }
      const response = await this.history.recordNexusTaskStarted({
        ...startRequest,
        namespaceId: task.namespaceId,
        taskKind: task.kind,
      });
      return toMatchingNexusTaskQueueResponse(response);
    } catch (error) {
      if (await this.handlePermanentTaskStartFailure(namespaceId, task, error)) return undefined;
      await this.taskStore.releaseTask(task.id, task.taskToken);
      throw error;
    }
  }

  /**
   * Returns true when History rejected the start permanently. Such a task must not go straight back to the
   * queue, where the next poll would lease it and fail again in a tight loop.
   */
  private async handlePermanentTaskStartFailure(
    namespaceId: string,
    task: LeasedTask,
    error: unknown,
  ): Promise<boolean> {
    const code = grpcStatusCode(error);
    const failureKey = JSON.stringify([task.id, task.matchingTaskRevision ?? 0]);
    if (code === status.NOT_FOUND) {
      // History no longer knows the task or its execution: the Matching copy is orphaned.
      this.permanentStartFailures.delete(failureKey);
      await this.taskStore.completeTask(task.id, task.taskToken);
      this.prometheusMetrics?.recordMatchingTaskDropped({
        namespaceId,
        taskQueue: task.taskQueue,
        reason: 'not_found',
      });
      return true;
    }
    if (code !== status.FAILED_PRECONDITION) return false;
    const failures = (this.permanentStartFailures.get(failureKey) ?? 0) + 1;
    this.permanentStartFailures.delete(failureKey);
    if (failures >= permanentStartFailureLimit) {
      console.warn(`Dropping Matching task ${task.id} after ${failures} rejected start attempts`, error);
      await this.taskStore.completeTask(task.id, task.taskToken);
      return true;
    }
    this.permanentStartFailures.set(failureKey, failures);
    while (this.permanentStartFailures.size > permanentStartFailureCacheMaxSize) {
      const oldestKey = this.permanentStartFailures.keys().next().value;
      if (oldestKey === undefined) break;
      this.permanentStartFailures.delete(oldestKey);
    }
    // Keep the lease: the task becomes eligible again only after the lease expires, giving History time to
    // publish the authoritative task state instead of re-queuing it immediately.
    return true;
  }

  private async dispatchWorkerCommand(
    request: DispatchWorkerCommandRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<DispatchWorkerCommandResponse> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue?.name, 'taskQueue.name');
    if (Number(request.taskQueue?.kind) !== temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_WORKER_COMMANDS) {
      throw new RpcError(status.INVALID_ARGUMENT, 'worker command dispatch requires a worker commands task queue');
    }
    const dispatchId = this.required(request.dispatchId, 'dispatchId');
    const timeoutMs = hasDecodedRequestField(request, 'timeoutMs', request.timeoutMs)
      ? Number(request.timeoutMs) : 5_000;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 100 || timeoutMs > 30_000) {
      throw new RpcError(status.INVALID_ARGUMENT, 'timeoutMs must be between 100 and 30000');
    }
    const commandRequest = request.request;
    if (!commandRequest || typeof commandRequest !== 'object') {
      throw new RpcError(status.INVALID_ARGUMENT, 'request is required');
    }
    if (this.pendingWorkerCommandDispatches.has(dispatchId)) {
      throw new RpcError(status.ALREADY_EXISTS, 'Worker command dispatch ID is already active');
    }
    const retainedBytes = temporal.api.nexus.v1.Request.encode(commandRequest).len;
    this.reservePendingDirectDispatch(retainedBytes);
    let pending!: PendingWorkerCommandDispatch;
    const response = new Promise<DispatchWorkerCommandResponse>(resolve => {
      const timeout = setTimeout(() => this.finishWorkerCommandDispatch(pending, { timedOut: true }), timeoutMs);
      timeout.unref();
      pending = {
        namespaceId,
        taskQueue,
        dispatchId,
        createdAt: Date.now(),
        retainedBytes,
        request: commandRequest,
        resolve,
        timeout,
      };
    });
    this.pendingWorkerCommandDispatches.set(dispatchId, pending);
    const queueKey = this.workerCommandQueueKey(namespaceId, taskQueue);
    const queued = this.queuedWorkerCommandDispatches.get(queueKey) ?? [];
    queued.push(pending);
    this.queuedWorkerCommandDispatches.set(queueKey, queued);
    this.recordWorkerCommandTaskAdd(namespaceId, taskQueue, pending.createdAt);
    this.wakePollWaiters(this.taskQueueWakeKey(namespaceId, taskQueue));
    const removeCancellationListener = onCancelled?.(() =>
      this.finishWorkerCommandDispatch(pending, { timedOut: true }));
    if (cancelled()) this.finishWorkerCommandDispatch(pending, { timedOut: true });
    try {
      return await response;
    } finally {
      removeCancellationListener?.();
    }
  }

  private respondWorkerCommand(request: RespondWorkerCommandRequest): EmptyMessage {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    const dispatchId = this.required(request.dispatchId, 'dispatchId');
    const pending = this.pendingWorkerCommandDispatches.get(dispatchId);
    if (!pending || pending.namespaceId !== namespaceId || pending.taskQueue !== taskQueue) {
      throw new RpcError(status.NOT_FOUND, 'Worker command dispatch is unknown or expired');
    }
    this.finishWorkerCommandDispatch(pending, {
      responsePayload: request.responsePayload instanceof Uint8Array
        ? request.responsePayload : new Uint8Array(),
      failureJson: String(request.failureJson ?? ''),
    });
    return {};
  }

  private async dispatchNexusTask(
    request: DispatchNexusTaskRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<DispatchNexusTaskResponse> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue?.name, 'taskQueue.name');
    if (Number(request.taskQueue?.kind) !== temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Nexus task dispatch requires a normal task queue');
    }
    const dispatchId = this.required(request.dispatchId, 'dispatchId');
    const timeoutMs = hasDecodedRequestField(request, 'timeoutMs', request.timeoutMs)
      ? Number(request.timeoutMs) : 10_000;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 300_000) {
      throw new RpcError(status.INVALID_ARGUMENT, 'timeoutMs must be between 1 and 300000');
    }
    const operationTimeoutMs = Number(request.operationTimeoutMs ?? 0);
    if (!Number.isSafeInteger(operationTimeoutMs) || operationTimeoutMs < 0 || operationTimeoutMs > 300_000) {
      throw new RpcError(status.INVALID_ARGUMENT, 'operationTimeoutMs must be between 0 and 300000');
    }
    if (!request.request || typeof request.request !== 'object' ||
      (!request.request.startOperation && !request.request.cancelOperation)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'request must contain a startOperation or cancelOperation');
    }
    // Reject malformed headers before queueing so a bad dispatch can never fail the poller that dequeues it.
    const dispatchRequest = this.normalizedNexusDispatchRequest(request.request);
    if (this.pendingNexusTaskDispatches.has(dispatchId)) {
      throw new RpcError(status.ALREADY_EXISTS, 'Nexus task dispatch ID is already active');
    }
    const retainedBytes = temporal.api.nexus.v1.Request.encode(dispatchRequest).len;
    this.reservePendingDirectDispatch(retainedBytes);

    const now = Date.now();
    const requestDeadline = now + timeoutMs;
    const operationDeadline = operationTimeoutMs > 0 ? now + operationTimeoutMs : undefined;
    let pending!: PendingNexusTaskDispatch;
    const response = new Promise<DispatchNexusTaskResponse>(resolve => {
      const timeout = setTimeout(() => this.finishNexusTaskDispatch(pending, { timedOut: true }), timeoutMs);
      timeout.unref();
      pending = {
        namespaceId,
        taskQueue,
        dispatchId,
        retainedBytes,
        request: dispatchRequest,
        requestDeadline,
        ...(operationDeadline === undefined ? {} : { operationDeadline }),
        resolve,
        timeout,
      };
    });
    this.pendingNexusTaskDispatches.set(dispatchId, pending);
    const queueKey = this.nexusTaskDispatchQueueKey(namespaceId, taskQueue);
    const queued = this.queuedNexusTaskDispatches.get(queueKey) ?? [];
    queued.push(pending);
    this.queuedNexusTaskDispatches.set(queueKey, queued);
    this.wakePollWaiters(this.taskQueueWakeKey(namespaceId, taskQueue));
    const removeCancellationListener = onCancelled?.(() =>
      this.finishNexusTaskDispatch(pending, { timedOut: true }));
    if (cancelled()) this.finishNexusTaskDispatch(pending, { timedOut: true });
    try {
      return await response;
    } finally {
      removeCancellationListener?.();
    }
  }

  private respondNexusTaskDispatch(request: RespondNexusTaskDispatchRequest): EmptyMessage {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    const dispatchId = this.required(request.dispatchId, 'dispatchId');
    const pending = this.pendingNexusTaskDispatches.get(dispatchId);
    if (!pending || pending.namespaceId !== namespaceId || pending.taskQueue !== taskQueue) {
      throw new RpcError(status.NOT_FOUND, 'Nexus task dispatch is unknown or expired');
    }
    const failureJson = String(request.failureJson ?? '');
    if (!request.response && !failureJson) {
      throw new RpcError(status.INVALID_ARGUMENT, 'response or failureJson is required');
    }
    this.finishNexusTaskDispatch(pending, {
      ...(request.response ? { response: request.response } : {}),
      failureJson,
    });
    return {};
  }

  private takeNexusTaskDispatch(namespaceId: string, taskQueue: string): PendingNexusTaskDispatch | undefined {
    const queueKey = this.nexusTaskDispatchQueueKey(namespaceId, taskQueue);
    const queued = this.queuedNexusTaskDispatches.get(queueKey);
    if (!queued?.length) return undefined;
    while (queued.length) {
      const dispatch = queued.shift();
      if (!dispatch || !this.pendingNexusTaskDispatches.has(dispatch.dispatchId)) continue;
      if (dispatch.requestDeadline <= Date.now()) {
        this.finishNexusTaskDispatch(dispatch, { timedOut: true });
        continue;
      }
      if (queued.length === 0) this.queuedNexusTaskDispatches.delete(queueKey);
      return dispatch;
    }
    this.queuedNexusTaskDispatches.delete(queueKey);
    return undefined;
  }

  /** Validates the dispatch's header maps and converts JSON-encoded ones (see `normalizeNexusDispatchRequest`). */
  private normalizedNexusDispatchRequest(request: NexusDispatchRequest): NexusRequest {
    try {
      return normalizeNexusDispatchRequest(request);
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, 'Nexus dispatch header is invalid');
    }
  }

  private nexusTaskDispatchRequestForPoll(dispatch: PendingNexusTaskDispatch): NexusRequest {
    const headers = { ...(dispatch.request.header ?? {}) };
    const now = Date.now();
    headers['Request-Timeout'] = `${Math.max(1, Math.ceil(dispatch.requestDeadline - now))}ms`;
    if (dispatch.operationDeadline === undefined) delete headers['Operation-Timeout'];
    else headers['Operation-Timeout'] = `${Math.max(0, Math.ceil(dispatch.operationDeadline - now))}ms`;
    return { ...dispatch.request, header: headers };
  }

  /** Puts a dequeued dispatch back at the front of its queue when the poller that took it went away. */
  private requeueNexusTaskDispatch(dispatch: PendingNexusTaskDispatch): void {
    if (!this.pendingNexusTaskDispatches.has(dispatch.dispatchId)) return;
    const queueKey = this.nexusTaskDispatchQueueKey(dispatch.namespaceId, dispatch.taskQueue);
    const queued = this.queuedNexusTaskDispatches.get(queueKey) ?? [];
    if (!queued.includes(dispatch)) queued.unshift(dispatch);
    this.queuedNexusTaskDispatches.set(queueKey, queued);
    this.wakePollWaiters(this.taskQueueWakeKey(dispatch.namespaceId, dispatch.taskQueue));
  }

  private hasNexusTaskDispatch(namespaceId: string, taskQueue: string): boolean {
    return (this.queuedNexusTaskDispatches.get(this.nexusTaskDispatchQueueKey(namespaceId, taskQueue))?.length ?? 0) > 0;
  }

  private finishNexusTaskDispatch(
    pending: PendingNexusTaskDispatch,
    response: DispatchNexusTaskResponse,
  ): void {
    if (!this.pendingNexusTaskDispatches.delete(pending.dispatchId)) return;
    this.releasePendingDirectDispatch(pending.retainedBytes);
    clearTimeout(pending.timeout);
    const queueKey = this.nexusTaskDispatchQueueKey(pending.namespaceId, pending.taskQueue);
    const queued = this.queuedNexusTaskDispatches.get(queueKey)?.filter(item => item !== pending) ?? [];
    if (queued.length) this.queuedNexusTaskDispatches.set(queueKey, queued);
    else this.queuedNexusTaskDispatches.delete(queueKey);
    pending.resolve(response);
  }

  private nexusTaskDispatchQueueKey(namespaceId: string, taskQueue: string): string {
    return JSON.stringify([namespaceId, taskQueue]);
  }

  private takeWorkerCommandDispatch(namespaceId: string, taskQueue: string): PendingWorkerCommandDispatch | undefined {
    const queueKey = this.workerCommandQueueKey(namespaceId, taskQueue);
    const queued = this.queuedWorkerCommandDispatches.get(queueKey);
    if (!queued?.length) return undefined;
    const dispatch = queued.shift();
    if (queued.length === 0) this.queuedWorkerCommandDispatches.delete(queueKey);
    return dispatch;
  }

  /** Puts a dequeued worker command back at the front of its queue when the poller that took it went away. */
  private requeueWorkerCommandDispatch(dispatch: PendingWorkerCommandDispatch): void {
    if (!this.pendingWorkerCommandDispatches.has(dispatch.dispatchId)) return;
    const queueKey = this.workerCommandQueueKey(dispatch.namespaceId, dispatch.taskQueue);
    const queued = this.queuedWorkerCommandDispatches.get(queueKey) ?? [];
    if (!queued.includes(dispatch)) queued.unshift(dispatch);
    this.queuedWorkerCommandDispatches.set(queueKey, queued);
    this.wakePollWaiters(this.taskQueueWakeKey(dispatch.namespaceId, dispatch.taskQueue));
  }

  private hasWorkerCommandDispatch(namespaceId: string, taskQueue: string): boolean {
    return (this.queuedWorkerCommandDispatches.get(this.workerCommandQueueKey(namespaceId, taskQueue))?.length ?? 0) > 0;
  }

  private finishWorkerCommandDispatch(
    pending: PendingWorkerCommandDispatch,
    response: DispatchWorkerCommandResponse,
  ): void {
    if (!this.pendingWorkerCommandDispatches.delete(pending.dispatchId)) return;
    this.releasePendingDirectDispatch(pending.retainedBytes);
    clearTimeout(pending.timeout);
    const queueKey = this.workerCommandQueueKey(pending.namespaceId, pending.taskQueue);
    const queued = this.queuedWorkerCommandDispatches.get(queueKey)?.filter(item => item !== pending) ?? [];
    if (queued.length) this.queuedWorkerCommandDispatches.set(queueKey, queued);
    else this.queuedWorkerCommandDispatches.delete(queueKey);
    pending.resolve(response);
  }

  private reservePendingDirectDispatch(retainedBytes: number): void {
    if (this.pendingDirectDispatchCount >= matchingMaxPendingDispatches ||
      retainedBytes > matchingMaxPendingDispatchBytes - this.pendingDirectDispatchBytes) {
      throw new RpcError(status.RESOURCE_EXHAUSTED, 'Matching pending dispatch capacity has been reached');
    }
    this.pendingDirectDispatchCount++;
    this.pendingDirectDispatchBytes += retainedBytes;
  }

  private releasePendingDirectDispatch(retainedBytes: number): void {
    this.pendingDirectDispatchCount = Math.max(0, this.pendingDirectDispatchCount - 1);
    this.pendingDirectDispatchBytes = Math.max(0, this.pendingDirectDispatchBytes - retainedBytes);
  }

  private workerCommandQueueKey(namespaceId: string, taskQueue: string): string {
    return JSON.stringify([namespaceId, taskQueue]);
  }

  private recordWorkerCommandPoller(
    namespaceId: string,
    taskQueue: string,
    identity: string,
    workerInstanceKey: string,
    lastPollTime: number,
    ratePerSecond: number,
  ): void {
    this.cleanupWorkerCommandQueueDiagnostics(lastPollTime);
    const state = this.workerCommandQueueDiagnosticsState(namespaceId, taskQueue, lastPollTime);
    const queueKey = this.workerCommandQueueKey(namespaceId, taskQueue);
    const pollerKey = JSON.stringify([identity, workerInstanceKey]);
    const previous = state.pollers.get(pollerKey);
    if (previous) {
      this.workerCommandPollerRecency.delete(previous);
      state.pollerRecency.delete(pollerKey);
    } else {
      while (state.pollerRecency.size >= workerCommandDiagnosticsMaxPollersPerQueue) {
        const oldestPollerKey = state.pollerRecency.keys().next().value;
        if (oldestPollerKey === undefined) break;
        this.removeWorkerCommandQueueDiagnosticPoller(state, oldestPollerKey);
      }
      while (this.workerCommandPollerRecency.size >= workerCommandDiagnosticsMaxPollers) {
        this.evictOldestWorkerCommandPoller();
      }
    }
    const poller: WorkerCommandPollerHistoryRecord = {
      identity,
      workerInstanceKey,
      lastPollTime,
      ratePerSecond,
    };
    state.pollers.set(pollerKey, poller);
    state.pollerRecency.set(pollerKey, poller);
    this.workerCommandPollerRecency.set(poller, { queueKey, pollerKey });
  }

  private recordWorkerCommandTaskAdd(namespaceId: string, taskQueue: string, createdAt: number): void {
    this.cleanupWorkerCommandQueueDiagnostics(createdAt);
    const buckets = this.workerCommandQueueDiagnosticsState(namespaceId, taskQueue, createdAt).taskAddBuckets;
    const bucket = Math.floor(createdAt / 1_000);
    buckets.set(bucket, (buckets.get(bucket) ?? 0) + 1);
  }

  private recordWorkerCommandTaskDispatch(namespaceId: string, taskQueue: string, dispatchedAt: number): void {
    this.cleanupWorkerCommandQueueDiagnostics(dispatchedAt);
    const buckets = this.workerCommandQueueDiagnosticsState(namespaceId, taskQueue, dispatchedAt).taskDispatchBuckets;
    const bucket = Math.floor(dispatchedAt / 1_000);
    buckets.set(bucket, (buckets.get(bucket) ?? 0) + 1);
  }

  private workerCommandQueueDiagnosticsState(
    namespaceId: string,
    taskQueue: string,
    now: number,
  ): WorkerCommandQueueDiagnosticsState {
    const queueKey = this.workerCommandQueueKey(namespaceId, taskQueue);
    let state = this.workerCommandQueueDiagnosticsStates.get(queueKey);
    if (!state) {
      while (this.workerCommandQueueDiagnosticsStates.size >= workerCommandDiagnosticsMaxQueues) {
        const oldestQueueKey = this.workerCommandQueueDiagnosticsStates.keys().next().value;
        if (oldestQueueKey === undefined) break;
        this.removeWorkerCommandQueueDiagnosticsState(oldestQueueKey);
      }
      state = {
        pollers: new Map(),
        pollerRecency: new Map(),
        taskAddBuckets: new Map(),
        taskDispatchBuckets: new Map(),
        lastActivityAt: now,
      };
    }
    state.lastActivityAt = now;
    this.workerCommandQueueDiagnosticsStates.delete(queueKey);
    this.workerCommandQueueDiagnosticsStates.set(queueKey, state);
    return state;
  }

  private cleanupWorkerCommandQueueDiagnostics(now: number): void {
    if (now < this.nextWorkerCommandDiagnosticsCleanupAt) return;
    this.nextWorkerCommandDiagnosticsCleanupAt = now + 60_000;
    const pollerHistoryStart = now - matchingTaskPollerHistoryMs;
    const taskRateWindowStartSecond = Math.floor((now - workerCommandTaskRateWindowMs) / 1_000);
    for (const [queueKey, state] of this.workerCommandQueueDiagnosticsStates) {
      for (const [pollerKey, poller] of state.pollers) {
        if (poller.lastPollTime < pollerHistoryStart) {
          this.removeWorkerCommandQueueDiagnosticPoller(state, pollerKey);
        }
      }
      for (const bucket of state.taskAddBuckets.keys()) {
        if (bucket < taskRateWindowStartSecond) state.taskAddBuckets.delete(bucket);
      }
      for (const bucket of state.taskDispatchBuckets.keys()) {
        if (bucket < taskRateWindowStartSecond) state.taskDispatchBuckets.delete(bucket);
      }
      if (state.lastActivityAt < pollerHistoryStart && state.pollers.size === 0 &&
        state.taskAddBuckets.size === 0 && state.taskDispatchBuckets.size === 0) {
        this.removeWorkerCommandQueueDiagnosticsState(queueKey);
      }
    }
  }

  private removeWorkerCommandQueueDiagnosticPoller(
    state: WorkerCommandQueueDiagnosticsState,
    pollerKey: string,
  ): void {
    const poller = state.pollers.get(pollerKey) ?? state.pollerRecency.get(pollerKey);
    state.pollers.delete(pollerKey);
    state.pollerRecency.delete(pollerKey);
    if (poller) this.workerCommandPollerRecency.delete(poller);
  }

  private evictOldestWorkerCommandPoller(): void {
    const oldest = this.workerCommandPollerRecency.entries().next();
    if (oldest.done) return;
    const [poller, location] = oldest.value;
    const state = this.workerCommandQueueDiagnosticsStates.get(location.queueKey);
    if (state) this.removeWorkerCommandQueueDiagnosticPoller(state, location.pollerKey);
    else this.workerCommandPollerRecency.delete(poller);
  }

  private removeWorkerCommandQueueDiagnosticsState(queueKey: string): void {
    const state = this.workerCommandQueueDiagnosticsStates.get(queueKey);
    if (!state) return;
    for (const pollerKey of state.pollers.keys()) {
      this.removeWorkerCommandQueueDiagnosticPoller(state, pollerKey);
    }
    this.workerCommandQueueDiagnosticsStates.delete(queueKey);
  }

  private workerCommandQueueDiagnostics(
    namespaceId: string,
    taskQueue: string,
    now: number,
  ): {
    approximateBacklogCount: number;
    approximateBacklogAgeMs: number;
    tasksAddRate: number;
    tasksDispatchRate: number;
    pollers: WorkerCommandPollerHistoryRecord[];
  } {
    this.cleanupWorkerCommandQueueDiagnostics(now);
    const queued = this.queuedWorkerCommandDispatches.get(this.workerCommandQueueKey(namespaceId, taskQueue)) ?? [];
    const state = this.workerCommandQueueDiagnosticsStates.get(this.workerCommandQueueKey(namespaceId, taskQueue));
    const rateWindowStart = now - workerCommandTaskRateWindowMs;
    const pollerHistoryStart = now - matchingTaskPollerHistoryMs;
    const oldestQueued = queued.reduce<number | undefined>((oldest, dispatch) =>
      oldest === undefined ? dispatch.createdAt : Math.min(oldest, dispatch.createdAt), undefined);
    const taskAddCount = [...(state?.taskAddBuckets ?? [])]
      .filter(([bucket]) => bucket * 1_000 >= rateWindowStart)
      .reduce((count, [, events]) => count + events, 0);
    const taskDispatchCount = [...(state?.taskDispatchBuckets ?? [])]
      .filter(([bucket]) => bucket * 1_000 >= rateWindowStart)
      .reduce((count, [, events]) => count + events, 0);
    return {
      approximateBacklogCount: queued.length,
      approximateBacklogAgeMs: oldestQueued === undefined ? 0 : Math.max(0, now - oldestQueued),
      tasksAddRate: taskAddCount * 1_000 / workerCommandTaskRateWindowMs,
      tasksDispatchRate: taskDispatchCount * 1_000 / workerCommandTaskRateWindowMs,
      pollers: [...(state?.pollers.values() ?? [])]
        .filter(poller => poller.lastPollTime >= pollerHistoryStart)
        .map(poller => ({ ...poller })),
    };
  }

  private cancelOutstandingPoll(request: CancelOutstandingPollRequest): EmptyMessage {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue?.name, 'taskQueue.name');
    const taskQueueType = Number(request.taskQueueType);
    const pollerId = this.required(request.pollerId, 'pollerId');
    const key = this.pollKey(namespaceId, taskQueue, taskQueueType, pollerId);
    if (!this.activePollCancellationKeys.has(key)) {
      if (request.rememberForPendingPoll === true) this.rememberRecentlyCancelledPoll(key);
      return {};
    }
    this.pollShutdownGenerations.set(key, (this.pollShutdownGenerations.get(key) ?? 0) + 1);
    this.wakePollWaiters(key);
    return {};
  }

  private rememberRecentlyCancelledPoll(key: string): void {
    const now = monotonicNow();
    for (const [candidate, expiresAt] of this.cancelledPollerExpirations) {
      if (expiresAt <= now) this.cancelledPollerExpirations.delete(candidate);
    }
    this.cancelledPollerExpirations.delete(key);
    this.cancelledPollerExpirations.set(key, now + cancelledPollersCacheTtlMs);
    while (this.cancelledPollerExpirations.size > cancelledPollersCacheMaxSize) {
      const oldestKey = this.cancelledPollerExpirations.keys().next().value;
      if (oldestKey === undefined) break;
      this.cancelledPollerExpirations.delete(oldestKey);
    }
  }

  private consumeRecentlyCancelledPoll(key: string): boolean {
    const expiresAt = this.cancelledPollerExpirations.get(key);
    if (expiresAt === undefined) return false;
    this.cancelledPollerExpirations.delete(key);
    return expiresAt > monotonicNow();
  }

  private markWorkerRecentlyShutdown(workerInstanceKey: string): void {
    const now = monotonicNow();
    for (const [key, expiresAt] of this.shutdownWorkerExpirations) {
      if (expiresAt <= now) this.shutdownWorkerExpirations.delete(key);
    }
    this.shutdownWorkerExpirations.delete(workerInstanceKey);
    this.shutdownWorkerExpirations.set(workerInstanceKey, now + shutdownWorkersCacheTtlMs);
    while (this.shutdownWorkerExpirations.size > shutdownWorkersCacheMaxSize) {
      const oldestKey = this.shutdownWorkerExpirations.keys().next().value;
      if (oldestKey === undefined) break;
      this.shutdownWorkerExpirations.delete(oldestKey);
    }
  }

  private isWorkerRecentlyShutdown(workerInstanceKey: string): boolean {
    if (!workerInstanceKey) return false;
    const expiresAt = this.shutdownWorkerExpirations.get(workerInstanceKey);
    if (expiresAt === undefined) return false;
    if (expiresAt > monotonicNow()) return true;
    this.shutdownWorkerExpirations.delete(workerInstanceKey);
    return false;
  }

  private cancelOutstandingWorkerPolls(request: CancelOutstandingWorkerPollsRequest): { cancelledCount: number } {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue?.name, 'taskQueue.name');
    const taskQueueType = Number(request.taskQueueType);
    const workerInstanceKey = this.required(request.workerInstanceKey, 'workerInstanceKey');
    this.markWorkerRecentlyShutdown(workerInstanceKey);
    const key = this.workerInstancePollKey(namespaceId, taskQueue, taskQueueType, workerInstanceKey);
    const generation = this.pollShutdownGenerations.get(key) ?? 0;
    const activePolls = this.activeWorkerPolls.get(key);
    const cancelledCount = [...(activePolls ?? [])]
      .filter(activePoll => activePoll.generation === generation).length;
    if (activePolls?.size) this.pollShutdownGenerations.set(key, generation + 1);
    else this.pollShutdownGenerations.delete(key);
    this.wakePollWaiters(key);
    this.pollerScalingController.forgetWorker(namespaceId, workerInstanceKey);
    return { cancelledCount };
  }

  async syncTaskQueueTask(request: SyncTaskQueueTaskRequest): Promise<EmptyMessage> {
    const payload = request.payload instanceof Uint8Array
      ? Buffer.from(request.payload)
      : Buffer.from(String(request.payload ?? ''), 'base64');
    if (payload.byteLength > 1024 * 1024) throw new RpcError(status.INVALID_ARGUMENT, 'Matching task payload is too large');
    let snapshot: MatchingTaskSnapshot;
    try {
      snapshot = JSON.parse(payload.toString('utf8')) as MatchingTaskSnapshot;
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, 'Matching task payload is not valid JSON');
    }
    try {
      const outcome = await this.taskStore.applySnapshot(snapshot);
      if (outcome.added) {
        this.prometheusMetrics?.recordMatchingTaskAdded({
          namespaceId: snapshot.pollNamespaceId,
          taskQueue: snapshot.taskQueue,
          taskAddResult: 'backlog',
          forwarded: false,
          versioningBehavior: versioningBehaviorName(snapshot.versioningBehavior),
        });
      }
    } catch (error) {
      throw matchingStoreErrorToRpcError(error, 'Matching task snapshot is invalid');
    }
    return {};
  }

  private async getTaskQueueTasks(request: GetTaskQueueTasksRequest): Promise<{ tasksJson: string }> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    if (this.taskQueueTypeKinds(taskQueueType).length === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType is invalid');
    }
    const subqueue = Number(request.subqueue ?? 0);
    if (!Number.isSafeInteger(subqueue) || subqueue < 0 || subqueue > 2_147_483_647) {
      throw new RpcError(status.INVALID_ARGUMENT, 'subqueue must be a non-negative int32');
    }
    const limit = hasDecodedRequestField(request, 'limit', request.limit) ? Number(request.limit) : 100;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1_001) {
      throw new RpcError(status.INVALID_ARGUMENT, 'limit must be between 1 and 1001');
    }
    const inclusiveMinPass = nonNegativeInt64(request.inclusiveMinPass, 'inclusiveMinPass');
    const inclusiveMinTaskId = nonNegativeInt64(request.inclusiveMinTaskId, 'inclusiveMinTaskId');
    const exclusiveMaxTaskId = nonNegativeInt64(request.exclusiveMaxTaskId, 'exclusiveMaxTaskId');
    const hasAfterPass = Object.hasOwn(request, 'afterTaskPass') &&
      request.afterTaskPass !== undefined && request.afterTaskPass !== null;
    const hasAfterTaskId = Object.hasOwn(request, 'afterTaskId') &&
      request.afterTaskId !== undefined && request.afterTaskId !== null;
    if (hasAfterPass !== hasAfterTaskId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'afterTaskPass and afterTaskId must be provided together');
    }
    const query: MatchingTaskQueueQuery = {
      namespaceId,
      taskQueue,
      taskQueueType,
      subqueue,
      inclusiveMinPass,
      ...(inclusiveMinTaskId === '0' ? {} : { inclusiveMinTaskId }),
      ...(exclusiveMaxTaskId === '0' ? {} : { exclusiveMaxTaskId }),
      ...(hasAfterPass ? {
        afterTaskPass: nonNegativeInt64(request.afterTaskPass, 'afterTaskPass'),
        afterTaskId: nonNegativeInt64(request.afterTaskId, 'afterTaskId'),
      } : {}),
      limit,
    };
    if (await this.taskStore.isNamespaceDeleted(namespaceId)) return { tasksJson: '[]' };
    const records = await this.taskStore.listTaskQueueTasks(query);
    return { tasksJson: JSON.stringify(records) };
  }

  private async getTaskQueuePartitionOwners(
    request: GetTaskQueuePartitionOwnersRequest,
  ): Promise<{ ownersJson: string; partitionCount: number }> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    if (!Number.isSafeInteger(taskQueueType) || matchingTaskKindsForQueueType(taskQueueType).length === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType is invalid');
    }
    const owners = await this.taskStore.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    return { ownersJson: JSON.stringify(owners), partitionCount: matchingTaskQueuePartitionCount };
  }

  private async getTaskQueuePartitionDiagnostics(
    request: GetTaskQueuePartitionDiagnosticsRequest,
  ): Promise<{
    approximateBacklogCount: number;
    approximateBacklogAgeMs: number;
    tasksAddRate: number;
    tasksDispatchRate: number;
    pollersJson: string;
  }> {
    const namespaceId = this.required(request.namespaceId, 'namespaceId');
    const taskQueue = this.required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    const partitionId = Number(request.partitionId);
    if (!Number.isSafeInteger(taskQueueType) || matchingTaskKindsForQueueType(taskQueueType).length === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType is invalid');
    }
    if (!Number.isSafeInteger(partitionId) || partitionId < 0 || partitionId >= matchingTaskQueuePartitionCount) {
      throw new RpcError(status.INVALID_ARGUMENT, 'partitionId is outside the configured partition range');
    }
    if (request.workerCommands === true) {
      if (taskQueueType !== temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS) {
        throw new RpcError(status.INVALID_ARGUMENT, 'worker-command diagnostics require a Nexus task queue');
      }
      const workerCommandsPartition = matchingTaskPartitionIndex(
        `${namespaceId}:worker-commands:${taskQueue}`,
        matchingTaskQueuePartitionCount,
      );
      if (partitionId !== workerCommandsPartition) {
        throw new RpcError(status.INVALID_ARGUMENT, 'partitionId does not match the worker-command queue owner');
      }
      const diagnostics = this.workerCommandQueueDiagnostics(namespaceId, taskQueue, Date.now());
      return {
        approximateBacklogCount: diagnostics.approximateBacklogCount,
        approximateBacklogAgeMs: diagnostics.approximateBacklogAgeMs,
        tasksAddRate: diagnostics.tasksAddRate,
        tasksDispatchRate: diagnostics.tasksDispatchRate,
        pollersJson: JSON.stringify(diagnostics.pollers),
      };
    }
    const [stats, pollers] = await Promise.all([
      this.taskStore.getTaskQueuePartitionBacklogStats(
      namespaceId, taskQueue, taskQueueType, partitionId, Date.now(),
      ),
      this.taskStore.listTaskQueuePartitionPollers(namespaceId, taskQueue, taskQueueType, partitionId, Date.now()),
    ]);
    return { ...stats, tasksAddRate: 0, tasksDispatchRate: 0, pollersJson: JSON.stringify(pollers) };
  }

  private taskQueueTypeKinds(taskQueueType: number): readonly MatchingTaskKind[] {
    const queueTypes = temporal.api.enums.v1.TaskQueueType;
    if (taskQueueType === queueTypes.TASK_QUEUE_TYPE_WORKFLOW) return taskKinds.workflow;
    if (taskQueueType === queueTypes.TASK_QUEUE_TYPE_ACTIVITY) return taskKinds.activity;
    if (taskQueueType === queueTypes.TASK_QUEUE_TYPE_NEXUS) return taskKinds.nexus;
    return [];
  }

  private async waitForPollWakeup(
    namespaceId: string,
    taskQueues: string[],
    queueVersions: ReadonlyMap<string, number>,
    wakeKeys: string[],
    shouldWake: () => boolean,
    cancelled: () => boolean,
    timeoutMs: number,
    onCancelled?: OnRpcCancelled,
  ): Promise<void> {
    const controller = new AbortController();
    let removeWakeWaiters = (): void => undefined;
    let wakeExplicitly!: () => void;
    const explicitWake = new Promise<void>(resolve => {
      wakeExplicitly = resolve;
      removeWakeWaiters = this.registerPollWaiters(wakeKeys, resolve);
      if (cancelled() || shouldWake()) resolve();
    });
    let removeCancellationListener = (): void => undefined;
    try {
      removeCancellationListener = onCancelled?.(wakeExplicitly) ?? (() => undefined);
      const queueChanges = taskQueues.map(taskQueue => this.taskStore.waitForTaskQueueChange(
        namespaceId,
        taskQueue,
        queueVersions.get(taskQueue) ?? 0,
        timeoutMs,
        controller.signal,
      ));
      await Promise.race([...queueChanges, explicitWake]);
    } finally {
      removeCancellationListener();
      controller.abort();
      removeWakeWaiters();
    }
  }

  private registerPollWaiters(keys: string[], wake: () => void): () => void {
    for (const key of keys) {
      const waiters = this.pollWakeWaiters.get(key) ?? new Set<() => void>();
      waiters.add(wake);
      this.pollWakeWaiters.set(key, waiters);
    }
    return () => {
      for (const key of keys) {
        const waiters = this.pollWakeWaiters.get(key);
        waiters?.delete(wake);
        if (waiters?.size === 0) this.pollWakeWaiters.delete(key);
      }
    };
  }

  private wakePollWaiters(key: string): void {
    for (const wake of this.pollWakeWaiters.get(key) ?? []) wake();
  }

  private taskQueueWakeKey(namespaceId: string, taskQueue: string): string {
    return JSON.stringify(['queue', namespaceId, taskQueue]);
  }

  private pollCancellation(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    pollerId: string,
    workerInstanceKey: string,
    transportCancelled: () => boolean,
  ): () => boolean {
    const key = this.pollKey(namespaceId, taskQueue, taskQueueType, pollerId);
    const wildcardKey = this.pollKey(namespaceId, taskQueue, taskQueueType, '*');
    const workerKey = workerInstanceKey
      ? this.workerInstancePollKey(namespaceId, taskQueue, taskQueueType, workerInstanceKey)
      : undefined;
    const generation = this.pollShutdownGenerations.get(key) ?? 0;
    const wildcardGeneration = this.pollShutdownGenerations.get(wildcardKey) ?? 0;
    const workerGeneration = workerKey ? this.pollShutdownGenerations.get(workerKey) ?? 0 : 0;
    return () => transportCancelled() ||
      (this.pollShutdownGenerations.get(key) ?? 0) !== generation ||
      (workerKey !== undefined && (this.pollShutdownGenerations.get(workerKey) ?? 0) !== workerGeneration) ||
      (this.pollShutdownGenerations.get(wildcardKey) ?? 0) !== wildcardGeneration;
  }

  private workerInstancePollKey(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
  ): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType, 'workerInstanceKey', workerInstanceKey]);
  }

  private taskQueueType(pollKind: keyof typeof taskKinds): number {
    return pollKind === 'workflow'
      ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW
      : pollKind === 'activity'
        ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY
        : temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
  }

  private pollKey(namespaceId: string, taskQueue: string, taskQueueType: number, pollerId: string): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType, pollerId]);
  }

  private required(value: unknown, field: string): string {
    if (typeof value !== 'string' || value.length === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
    }
    return value;
  }
}
