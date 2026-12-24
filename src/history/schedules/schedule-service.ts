import { randomBytes, randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import type { temporal as TemporalProto } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import type {
  NamespaceRecord,
  NewTask,
  ScheduleRecord,
  VisibilityOrder,
  VisibilityQueryExpression,
  WorkflowRecord,
  WorkflowStatus,
} from '../../domain.js';
import type { NativeAsyncEventStore } from '../../persistence/store.js';
import { scheduleIsPaused } from '../../persistence/schedule-query.js';
import {
  durationMilliseconds,
  eventAttributes,
  EventType,
  ExecutionStatus,
  historyEvent,
  timestamp,
} from '../events.js';
import { RpcError } from '../../transport/grpc.js';
import { boundedPageSize } from '../../transport/page-size.js';
import {
  matchingScheduleTimes as computeMatchingScheduleTimes,
  nextScheduleTime as computeNextScheduleTime,
  createScheduleComputeBudget,
  jitteredScheduleTime,
  normalizeScheduleSpec,
  skipExpiredIntervalPrefix,
  type ScheduleComputeBudget,
  ScheduleComputeLimitError,
} from '../schedule-engine.js';
import {
  decodeMessage,
  durationSeconds,
  encodeMessage,
  type ProtobufMessageCodec,
  historyEventType,
  isOpenWorkflow,
  required,
  requiredWorkflowType,
  timestampMilliseconds,
  validateTimestampMilliseconds,
  validatePolicyValue,
  validateProtobufDuration,
  validateProtobufTimestamp,
  visibilityOrderByIndex,
  workflowKey,
} from '../workflow-service-helpers.js';
import type { ScheduleChasmCoordinator } from '../../chasm/schedule.js';
import {
  workflowMemoMessageSize,
  workflowPayloadMessageSize,
  workflowPayloadSizeExceedsLimit,
} from '../workflows/workflow-service-support.js';

const scheduleListEntryReadConcurrency = 16;
const namespaceNameCacheMaxSize = 10_000;

async function mapInBatches<T, R>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T, index: number) => Promise<R>,
): Promise<R[]> {
  const results: R[] = [];
  for (let offset = 0; offset < values.length; offset += concurrency) {
    const batch = values.slice(offset, offset + concurrency);
    results.push(...await Promise.all(batch.map((value, index) => operation(value, offset + index))));
  }
  return results;
}
import {
  DEFAULT_MAX_SESSION_SKIP_COUNT,
  validateTimeSkippingConfig,
} from '../time-skipping/time-skipping-service.js';
import {
  remapSearchAttributePayloads,
  remapVisibilityFilterAliases,
  searchAttributeTypesWithAliases,
} from '../../search-attribute-aliases.js';
import {
  isVisibilityMembershipType,
  negateVisibilityQueryExpression,
  parseVisibilityOrderBy,
  parseVisibilityQueryExpression,
  tokenizeText,
  VisibilityQueryError,
} from '../../visibility-query.js';
import { parseDateTimeString } from '../../datetime.js';
import { compareStringsOrdinal } from '../../string-order.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../workflow-task-completion-pagination.js';
import type {
  CountSchedulesRequest,
  CreateScheduleRequest,
  DeleteScheduleRequest,
  DescribeScheduleRequest,
  FailureMessage,
  ListScheduleMatchingTimesRequest,
  ListSchedulesRequest,
  PatchScheduleRequest,
  PayloadMessage,
  PayloadsMessage,
  ScheduleActionResultMessage,
  ScheduledWorkflowCancelRequest,
  ScheduledWorkflowStartRequest,
  ScheduleInfoMessage,
  ScheduleMessage,
  SchedulePoliciesMessage,
  SchedulePatchMessage,
  ScheduleSpecMessage,
  SearchAttributesMessage,
  TimeSkippingConfigMessage,
  TimeSkippingInfoMessage,
  UpdateScheduleRequest,
  WorkflowExecutionMessage,
} from './schedule-types.js';

interface ScheduleVisibilityQuery {
  visibilityQuery?: VisibilityQueryExpression;
  orderBy?: VisibilityOrder[];
  customSearchAttributeTypes: Record<string, number>;
}

interface ScheduleOrderCandidate {
  record: ScheduleRecord;
  values: Array<string | number | boolean | undefined>;
}

function compareScheduleOrderCandidates(
  left: ScheduleOrderCandidate,
  right: ScheduleOrderCandidate,
  orderBy: VisibilityOrder[],
): number {
  for (let index = 0; index < orderBy.length; index += 1) {
    const order = orderBy[index]!;
    const leftValue = left.values[index];
    const rightValue = right.values[index];
    let comparison = leftValue === undefined || rightValue === undefined
      ? leftValue === rightValue ? 0 : leftValue === undefined ? 1 : -1
      : typeof leftValue === 'number' && typeof rightValue === 'number'
        ? leftValue - rightValue
        : typeof leftValue === 'boolean' && typeof rightValue === 'boolean'
          ? Number(leftValue) - Number(rightValue)
          : compareStringsOrdinal(String(leftValue), String(rightValue));
    if (order.direction === 'DESC') comparison = -comparison;
    if (comparison !== 0) return comparison;
  }
  return compareStringsOrdinal(left.record.scheduleId, right.record.scheduleId);
}

function retainScheduleOrderCandidate(
  heap: ScheduleOrderCandidate[],
  candidate: ScheduleOrderCandidate,
  limit: number,
  compare: (left: ScheduleOrderCandidate, right: ScheduleOrderCandidate) => number,
): void {
  const siftDown = (start: number): void => {
    let parent = start;
    for (;;) {
      const left = parent * 2 + 1;
      const right = left + 1;
      let worst = parent;
      if (left < heap.length && compare(heap[left]!, heap[worst]!) > 0) worst = left;
      if (right < heap.length && compare(heap[right]!, heap[worst]!) > 0) worst = right;
      if (worst === parent) return;
      [heap[parent], heap[worst]] = [heap[worst]!, heap[parent]!];
      parent = worst;
    }
  };

  if (heap.length < limit) {
    heap.push(candidate);
    let child = heap.length - 1;
    while (child > 0) {
      const parent = Math.floor((child - 1) / 2);
      if (compare(heap[parent]!, heap[child]!) >= 0) break;
      [heap[parent], heap[child]] = [heap[child]!, heap[parent]!];
      child = parent;
    }
  } else if (compare(candidate, heap[0]!) < 0) {
    heap[0] = candidate;
    siftDown(0);
  }
}

const ScheduleOverlapPolicy = temporal.api.enums.v1.ScheduleOverlapPolicy;
const scheduleOverlapPolicyValues: readonly number[] = [
  ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED,
  ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP,
  ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
  ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
  ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
  ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
  ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
];

type ManualScheduleStart = {
  kind: 'start';
  requestId: string;
  requestSuffix: string;
  scheduledTime: number;
  actualScheduledTime: number;
  overlapPolicy: number;
  source: 'trigger' | 'backfill' | 'scheduled';
  deferred?: boolean;
};

type ManualScheduleBackfill = {
  kind: 'backfill';
  requestId: string;
  backfillIndex: number;
  startTime: number;
  endTime: number;
  cursor: number;
  overlapPolicy: number;
};

type ManualScheduleAction = ManualScheduleStart | ManualScheduleBackfill;

type ManualScheduleActionState = {
  pending: ManualScheduleAction[];
  completedRequestIds: string[];
  /** The CreateSchedule request ID, by which a retried create finds the schedule it already created. */
  createRequestId?: string;
  lastCompletionResult?: string;
  continuedFailure?: string;
};

const maxScheduleManualActions = 1000;
const maxScheduleBackfillBuffer = maxScheduleManualActions / 2;
const scheduleBackfillActionsPerPass = 10;
const maxListScheduleMatchingTimesCount = 1000;

function decodeManualScheduleActions(data: string): ManualScheduleActionState {
  try {
    const parsed = JSON.parse(data) as Partial<ManualScheduleActionState>;
    return {
      pending: Array.isArray(parsed.pending) ? parsed.pending as ManualScheduleAction[] : [],
      completedRequestIds: Array.isArray(parsed.completedRequestIds)
        ? parsed.completedRequestIds.filter((value): value is string => typeof value === 'string').slice(-maxScheduleManualActions)
        : [],
      ...(typeof parsed.createRequestId === 'string' ? { createRequestId: parsed.createRequestId } : {}),
      ...(typeof parsed.lastCompletionResult === 'string' ? { lastCompletionResult: parsed.lastCompletionResult } : {}),
      ...(typeof parsed.continuedFailure === 'string' ? { continuedFailure: parsed.continuedFailure } : {}),
    };
  } catch {
    return { pending: [], completedRequestIds: [] };
  }
}

function encodeManualScheduleActions(state: ManualScheduleActionState): string {
  return JSON.stringify({
    pending: state.pending,
    completedRequestIds: state.completedRequestIds.slice(-maxScheduleManualActions),
    ...(state.createRequestId !== undefined ? { createRequestId: state.createRequestId } : {}),
    ...(state.lastCompletionResult !== undefined ? { lastCompletionResult: state.lastCompletionResult } : {}),
    ...(state.continuedFailure !== undefined ? { continuedFailure: state.continuedFailure } : {}),
  });
}

function encodeScheduleOutcomeMessage(codec: ProtobufMessageCodec, value: unknown): string {
  return Buffer.from(encodeMessage(codec, value)).toString('base64');
}

function decodeScheduleOutcomeMessage<T>(decode: { decode(value: Uint8Array): T }, value?: string): T | undefined {
  if (value === undefined) return undefined;
  try {
    return decode.decode(Buffer.from(value, 'base64'));
  } catch {
    return undefined;
  }
}

const defaultScheduleCatchupWindowMs = 365 * 24 * 60 * 60 * 1000;
const minimumScheduleCatchupWindowMs = 10_000;

function validateSchedulePolicies(policies: SchedulePoliciesMessage | null | undefined): void {
  validatePolicyValue(
    policies?.overlapPolicy,
    'schedule.policies.overlapPolicy',
    ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED,
    scheduleOverlapPolicyValues,
  );
}

function validateSchedulePatchOverlapPolicies(patch: SchedulePatchMessage | null | undefined, fieldPrefix: string): void {
  if (!patch) return;
  if (patch.triggerImmediately) {
    validatePolicyValue(
      patch.triggerImmediately.overlapPolicy,
      `${fieldPrefix}.triggerImmediately.overlapPolicy`,
      ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED,
      scheduleOverlapPolicyValues,
    );
  }
  for (const [index, backfill] of (patch.backfillRequest ?? []).entries()) {
    validatePolicyValue(
      backfill.overlapPolicy,
      `${fieldPrefix}.backfillRequest[${index}].overlapPolicy`,
      ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED,
      scheduleOverlapPolicyValues,
    );
  }
}

function normalizeSchedulePolicies(policies: SchedulePoliciesMessage | null | undefined): SchedulePoliciesMessage {
  const suppliedCatchupWindow = validateProtobufDuration(policies?.catchupWindow, 'schedule.policies.catchupWindow');
  const catchupWindowMs = suppliedCatchupWindow == null
    ? defaultScheduleCatchupWindowMs
    : durationMilliseconds(suppliedCatchupWindow);
  const catchupWindow = !Number.isFinite(catchupWindowMs) || catchupWindowMs < minimumScheduleCatchupWindowMs
    ? durationSeconds(minimumScheduleCatchupWindowMs)
    : suppliedCatchupWindow ?? durationSeconds(defaultScheduleCatchupWindowMs);

  return {
    ...(policies ?? {}),
    overlapPolicy: Number(policies?.overlapPolicy) || ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP,
    catchupWindow,
  };
}

/** A running-workflow entry of a decoded ScheduleInfo; protobufjs fills unset strings with ''. */
function scheduleExecutionKey(execution: WorkflowExecutionMessage): { workflowId: string; runId: string } {
  return { workflowId: execution.workflowId ?? '', runId: execution.runId ?? '' };
}

/**
 * `remapSearchAttributePayloads` only renames indexed fields, so a SearchAttributes message keeps its shape;
 * an absent value stays absent.
 */
function remapScheduleSearchAttributes(
  value: SearchAttributesMessage | null | undefined,
  aliases: NamespaceRecord['customSearchAttributeAliases'],
  fieldPath: string,
): SearchAttributesMessage | null {
  return (remapSearchAttributePayloads(value, aliases, 'to-alias', fieldPath) ?? null) as SearchAttributesMessage | null;
}

function scheduleTimestampSuffix(milliseconds: number): string {
  const wholeSecond = Math.floor(milliseconds / 1000) * 1000;
  return new Date(wholeSecond).toISOString().replace('.000Z', 'Z');
}

function encodeVarint(value: bigint): Uint8Array {
  let remaining = value;
  const bytes: number[] = [];
  while (remaining > 0x7fn) {
    bytes.push(Number((remaining & 0x7fn) | 0x80n));
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Uint8Array.from(bytes);
}

function concatenateBytes(parts: Uint8Array[]): Uint8Array {
  const result = new Uint8Array(parts.reduce((size, part) => size + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

function encodeLengthDelimitedField(fieldNumber: number, value: Uint8Array): Uint8Array {
  return concatenateBytes([
    encodeVarint(BigInt(fieldNumber * 8 + 2)),
    encodeVarint(BigInt(value.byteLength)),
    value,
  ]);
}

function protoPayloadsMessageSize(messageType: string, data: Uint8Array): number {
  return temporal.api.common.v1.Payloads.encode({
    payloads: [{
      metadata: {
        encoding: Buffer.from('binary/protobuf'),
        messageType: Buffer.from(messageType),
      },
      data,
    }],
  }).finish().byteLength;
}

function scheduleFullUpdatePayloadsSize(
  schedule: ScheduleMessage,
  conflictToken: Uint8Array | null | undefined,
  searchAttributes: SearchAttributesMessage | null | undefined,
): number {
  const scheduleBytes = temporal.api.schedule.v1.Schedule.encode(
    schedule as unknown as TemporalProto.api.schedule.v1.ISchedule,
  ).finish();
  const fields = [encodeLengthDelimitedField(1, scheduleBytes)];
  if (conflictToken && conflictToken.byteLength >= 8) {
    let unsigned = 0n;
    for (const byte of conflictToken.subarray(0, 8)) unsigned = (unsigned << 8n) | BigInt(byte);
    const signed = BigInt.asIntN(64, unsigned);
    if (signed !== 0n) fields.push(concatenateBytes([encodeVarint(16n), encodeVarint(BigInt.asUintN(64, signed))]));
  }
  if (searchAttributes != null) {
    fields.push(encodeLengthDelimitedField(3, temporal.api.common.v1.SearchAttributes.encode(
      searchAttributes as unknown as TemporalProto.api.common.v1.ISearchAttributes,
    ).finish()));
  }
  return protoPayloadsMessageSize(
    'temporal.server.api.schedule.v1.FullUpdateRequest',
    concatenateBytes(fields),
  );
}

function scheduleRequestTimestampMilliseconds(value: unknown, field: string): number {
  const timestampValue = validateProtobufTimestamp(value, field);
  if (!timestampValue) throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  // Schedule records hold whole milliseconds.
  return timestampValue.seconds * 1_000 + Math.floor(timestampValue.nanos / 1_000_000);
}

/** gRPC codes with which the same start is refused every time. */
const permanentStartErrorCodes: ReadonlySet<unknown> = new Set([
  status.INVALID_ARGUMENT, status.NOT_FOUND, status.ALREADY_EXISTS, status.PERMISSION_DENIED,
  status.FAILED_PRECONDITION, status.OUT_OF_RANGE, status.UNIMPLEMENTED, status.UNAUTHENTICATED,
]);

/** Whether a scheduled start can never succeed. Errors without a gRPC code, such as store errors, may pass. */
function isPermanentStartError(error: unknown): boolean {
  return error instanceof Error && 'code' in error && permanentStartErrorCodes.has(error.code);
}

interface ScheduleTimeSkippingState {
  currentTime: number;
  effectiveConfig: TimeSkippingConfigMessage;
  fastForwardTargetTime: number | undefined;
  fastForwardCompleted: boolean;
  sessionSkipCount: number;
  maxSessionSkipCount: number;
  enabled: boolean;
}

/** The History-store operations the schedule subsystem uses. */
export type ScheduleStore = Pick<NativeAsyncEventStore,
  | 'appendHistory'
  | 'claimDueSchedules'
  | 'countSchedules'
  | 'countSchedulesByPaused'
  | 'createSchedule'
  | 'deleteSchedule'
  | 'getCurrentWorkflow'
  | 'getNamespaceById'
  | 'getSchedule'
  | 'getWorkflow'
  | 'getWorkflowByStartRequest'
  | 'listCustomSearchAttributes'
  | 'listHistory'
  | 'listNamespaces'
  | 'listSchedulesAfter'
  | 'listSchedulesByPausedAfter'
  | 'updateSchedule'
>;

/**
 * Everything `ScheduleService` needs from the rest of the History service. Workflow-level operations
 * (start, cancel, terminate bookkeeping) stay owned by `TemporalWorkflowService`; the schedule
 * subsystem only reaches them through these callbacks.
 */
export interface ScheduleServiceDependencies {
  /** History store; the workflow service passes its observed store so append side effects still fire. */
  readonly store: ScheduleStore;
  /** Dynamic configuration read by schedule spec computation and time-skipping validation. */
  readonly config: Pick<WorkflowTaskCompletionPaginationConfigProvider,
    | 'scheduleSpecMaxIterations' | 'workflowExecutionLimitsForNamespace'
    | 'chasmSchedulerTimeSkippingEnabledForNamespace'
    | 'workflowTimeSkippingMaxSessionSkipCountForNamespace'>;
  /** This cluster's name: schedules are only driven for namespaces that are active here. */
  readonly clusterName: string;
  /** Resolves a request's namespace name (NOT_FOUND when it does not exist). */
  getNamespaceAsync(namespace: unknown): Promise<NamespaceRecord>;
  validateSearchAttributePayloads(namespaceId: string, value: unknown, fieldPath: string): Promise<void>;
  mapSearchAttributePayloads(
    namespaceId: string,
    value: unknown,
    direction: 'to-field' | 'to-alias',
    fieldPath: string,
  ): Promise<unknown>;
  /** Starts a scheduled workflow through the routed (shard-owner aware) StartWorkflowExecution path. */
  startWorkflowExecutionFromProcessor(request: ScheduledWorkflowStartRequest): Promise<unknown>;
  /** Requests cancellation of a running workflow (overlap policy CANCEL_OTHER). */
  requestCancelWorkflowExecution(request: ScheduledWorkflowCancelRequest): Promise<unknown>;
  /** Worker-command tasks to enqueue alongside a terminate (overlap policy TERMINATE_OTHER). */
  workflowCloseActivityWorkerCommandTasks(record: WorkflowRecord): Promise<NewTask[]>;
}

/**
 * The Schedule subsystem of the History service: the Schedule RPCs (create, describe, update, patch,
 * delete, list, count, ListScheduleMatchingTimes), the due-schedule processor that applies overlap,
 * catch-up, buffering, pause and time-skipping policies and starts scheduled workflows, manual
 * actions (trigger immediately and backfill), and recording the outcome of workflows a schedule started.
 *
 * Invariants:
 * - Schedule records are only written by conditional create/update keyed on the record's conflict
 *   token (`persistScheduleUpdate`), so concurrent processors and RPCs never silently overwrite
 *   each other; a processor that loses the race skips the schedule.
 * - When a CHASM schedule coordinator is installed it owns schedule records and drives due
 *   processing through `processDueScheduleFromChasm`; otherwise the History store is used directly.
 * - Schedules are only driven for namespaces whose active cluster is this cluster.
 * - The persisted encodings (Schedule/ScheduleInfo/Memo/SearchAttributes protos and the manual
 *   action JSON) are owned here and must stay wire-compatible.
 */
export class ScheduleService {
  private chasmCoordinator?: ScheduleChasmCoordinator;
  private readonly namespaceNames = new Map<string, string>();

  constructor(private readonly deps: ScheduleServiceDependencies) {}

  /** Installs the CHASM coordinator that becomes the source of truth for schedule records. */
  setChasmCoordinator(coordinator: ScheduleChasmCoordinator): void {
    this.chasmCoordinator = coordinator;
  }

  private rememberNamespaceName(namespaceId: string, namespaceName: string): void {
    this.namespaceNames.delete(namespaceId);
    this.namespaceNames.set(namespaceId, namespaceName);
    while (this.namespaceNames.size > namespaceNameCacheMaxSize) {
      const oldestNamespaceId = this.namespaceNames.keys().next().value as string | undefined;
      if (oldestNamespaceId === undefined) break;
      this.namespaceNames.delete(oldestNamespaceId);
    }
  }

  private async namespaceNameById(namespaceId: string): Promise<string> {
    const cached = this.namespaceNames.get(namespaceId);
    if (cached !== undefined) {
      this.rememberNamespaceName(namespaceId, cached);
      return cached;
    }
    const namespace = await this.deps.store.getNamespaceById(namespaceId);
    if (!namespace) return '';
    this.rememberNamespaceName(namespaceId, namespace.name);
    return namespace.name;
  }

  private validateSchedulePayloadSize(
    namespaceName: string,
    memo: unknown,
    input: unknown,
  ): void {
    const size = workflowMemoMessageSize(memo) + workflowPayloadMessageSize(input);
    this.validateBlobPayloadSize(namespaceName, size);
  }

  private validateBlobPayloadSize(namespaceName: string, size: number): void {
    const limits = this.deps.config.workflowExecutionLimitsForNamespace(namespaceName);
    if (workflowPayloadSizeExceedsLimit(size, limits.blobSizeLimitWarnBytes, limits.blobSizeLimitErrorBytes)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Blob data size exceeds limit.');
    }
  }

  async migrateSchedulesToChasm(): Promise<void> {
    await this.reconcileSchedulesToChasm();
  }

  async reconcileSchedulesToChasm(): Promise<number> {
    if (!this.chasmCoordinator) return 0;
    let reconciled = 0;
    for (const namespace of await this.deps.store.listNamespaces()) {
      if (namespace.replicationConfig.activeClusterName !== this.deps.clusterName) continue;
      let afterScheduleId: string | undefined;
      for (;;) {
        const records = await this.deps.store.listSchedulesAfter(namespace.id, 1000, afterScheduleId);
        for (const record of records) {
          await this.chasmCoordinator.sync(record);
          reconciled++;
        }
        if (records.length < 1000) break;
        afterScheduleId = records.at(-1)!.scheduleId;
      }

      afterScheduleId = undefined;
      for (;;) {
        const records = await this.chasmCoordinator.list({
          namespaceId: namespace.id,
          pageSize: 1000,
          ...(afterScheduleId === undefined ? {} : { afterScheduleId }),
        });
        for (const record of records) {
          await this.chasmCoordinator.sync(record);
          reconciled++;
        }
        if (records.length < 1000) break;
        afterScheduleId = records.at(-1)!.scheduleId;
      }
    }
    return reconciled;
  }

  private async persistScheduleUpdate(record: ScheduleRecord, expectedConflictToken: Uint8Array): Promise<boolean> {
    record = { ...record, paused: scheduleIsPaused(record.scheduleData) };
    if (this.chasmCoordinator) {
      return this.chasmCoordinator.update(record, expectedConflictToken);
    }
    const updated = await this.deps.store.updateSchedule(record, expectedConflictToken);
    return updated;
  }

  /**
   * Renames aliased search attributes to their field names; the SearchAttributes message keeps its shape.
   * An absent value stays absent (null, which protobufjs treats the same as undefined).
   */
  private async searchAttributesToFields(
    namespaceId: string,
    value: SearchAttributesMessage | null | undefined,
    fieldPath: string,
  ): Promise<SearchAttributesMessage | null> {
    const mapped = await this.deps.mapSearchAttributePayloads(namespaceId, value, 'to-field', fieldPath);
    return (mapped ?? null) as SearchAttributesMessage | null;
  }

  async processDueScheduleFromChasm(record: ScheduleRecord, now: number): Promise<number> {
    if (record.nextActionTime === null) return 0;
    return this.processDueSchedules(1, {
      namespaceId: record.namespaceId,
      scheduleId: record.scheduleId,
      conflictToken: record.conflictToken,
      scheduledTime: record.nextActionTime,
      now,
    });
  }

  private validateScheduleTimeSkippingConfig(
    value: unknown,
    fieldPath: string,
    namespaceName: string,
  ): TimeSkippingConfigMessage | undefined {
    if (value == null) return undefined;
    if (!this.deps.config
      .chasmSchedulerTimeSkippingEnabledForNamespace(namespaceName)) {
      throw new RpcError(status.PERMISSION_DENIED, 'schedule time skipping is not enabled for the namespace');
    }
    const config = validateTimeSkippingConfig(value, fieldPath);
    if (config?.enabled === true && config.fastForwardConfig == null) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'schedule time_skipping_config: fast_forward_config is required when enabled');
    }
    return config;
  }

  async processDueSchedules(
    limit = 100,
    target?: {
      namespaceId: string;
      scheduleId: string;
      conflictToken: Uint8Array;
      scheduledTime: number;
      now: number;
    },
  ): Promise<number> {
    const now = target?.now ?? Date.now();
    if (!target) await this.processScheduleExecutionOutcomes();
    let dueSchedules: ScheduleRecord[];
    if (target) {
      const namespace = await this.deps.store.getNamespaceById(target.namespaceId);
      if (namespace) this.rememberNamespaceName(namespace.id, namespace.name);
      const record = this.chasmCoordinator
        ? await this.chasmCoordinator.get(target.namespaceId, target.scheduleId)
        : await this.deps.store.getSchedule(target.namespaceId, target.scheduleId);
      if (namespace?.replicationConfig.activeClusterName !== this.deps.clusterName || !record ||
          record.nextActionTime !== target.scheduledTime || record.nextActionTime > now ||
          !Buffer.from(record.conflictToken).equals(Buffer.from(target.conflictToken))) return 0;
      dueSchedules = [record];
    } else if (this.chasmCoordinator) {
      dueSchedules = [];
    } else {
      dueSchedules = await this.deps.store.claimDueSchedules(now, Math.max(1, Math.min(limit, 1000)));
    }
    let processed = 0;
    for (const initial of dueSchedules) {
      let record = initial;
      let scheduleForComputeLimit: ScheduleMessage | undefined;
      let infoForComputeLimit: ScheduleInfoMessage | undefined;
      try {
        if (record.nextActionTime === null || record.nextActionTime > now) continue;
        // The outcome of a run that has closed can pause the schedule and is passed to the next run.
        const current = await this.recordScheduleOutcomes(record);
        if (!current) continue;
        record = current;
        const schedule = decodeMessage<ScheduleMessage>(temporal.api.schedule.v1.Schedule, record.scheduleData);
        schedule.policies = normalizeSchedulePolicies(schedule.policies);
        scheduleForComputeLimit = schedule;
        const info = decodeMessage<ScheduleInfoMessage>(temporal.api.schedule.v1.ScheduleInfo, record.infoData);
        const defaultMaxSessionSkipCount = info.timeSkippingInfo?.effectiveConfig
          ? this.deps.config.workflowTimeSkippingMaxSessionSkipCountForNamespace(
              await this.namespaceNameById(record.namespaceId),
            )
          : DEFAULT_MAX_SESSION_SKIP_COUNT;
        infoForComputeLimit = info;
        info.runningWorkflows = (info.runningWorkflows ?? []).map(scheduleExecutionKey);
        const pendingScheduleActions = decodeManualScheduleActions(record.manualActionsData).pending;
        const manualActionsPending = pendingScheduleActions.length > 0;
        const processingBufferedTime = record.bufferedTime !== null;
        const paused = Boolean(schedule.state?.paused);
        const limitedAndExhausted = Boolean(schedule.state?.limitedActions) && Number(schedule.state?.remainingActions ?? 0) <= 0;
        const automaticActionDue = record.nextScheduledActionTime !== null &&
          record.nextScheduledActionTime <= now && this.scheduleHasRemainingActions(schedule);
        if (manualActionsPending && (!processingBufferedTime || paused || limitedAndExhausted ||
          pendingScheduleActions.length >= maxScheduleManualActions) && (
          !automaticActionDue || info.runningWorkflows.length === 0 || paused ||
          pendingScheduleActions.length >= maxScheduleManualActions
        )) {
          if (await this.processManualScheduleActions(
            record, schedule, info, now, defaultMaxSessionSkipCount,
          )) processed++;
          continue;
        }
        let scheduledTime = processingBufferedTime
          ? record.bufferedScheduledTime ?? record.bufferedTime
          : record.nextScheduledTime;
        if (scheduledTime === null) continue;
        let scheduledActionTime = processingBufferedTime
          ? record.bufferedTime ?? scheduledTime
          : record.nextScheduledActionTime ?? scheduledTime;
        const active = !paused && info.runningWorkflows.length > 0;
        const policy = Number(schedule.policies?.overlapPolicy ?? ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP) ||
          ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP;
        const allowTimeSkipping = !(active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL);
        let timeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
        let scheduleTimeNow = timeSkipping?.currentTime ?? now;
        const clockScheduledTime = scheduledActionTime;
        if (timeSkipping) {
          info.timeSkippingInfo = this.scheduleTimeSkippingInfo(
            scheduleTimeNow,
            timeSkipping.effectiveConfig,
            timeSkipping.sessionSkipCount,
            timeSkipping.fastForwardTargetTime,
            timeSkipping.fastForwardCompleted,
            defaultMaxSessionSkipCount,
          );
          timeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
        }
        if (timeSkipping && clockScheduledTime > scheduleTimeNow) {
          const fastForwardTargetTime = timeSkipping.fastForwardTargetTime;
          if (!timeSkipping.enabled) {
            const disabledConfig = { ...timeSkipping.effectiveConfig, enabled: false };
            info.timeSkippingInfo = this.scheduleTimeSkippingInfo(
              scheduleTimeNow, disabledConfig, timeSkipping.sessionSkipCount,
              fastForwardTargetTime, timeSkipping.fastForwardCompleted,
              defaultMaxSessionSkipCount,
            );
            if (!processingBufferedTime) {
              const delayed: ScheduleRecord = {
                ...record,
                infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
                conflictToken: randomBytes(16),
                nextActionTime: Math.min(now + 1000, this.scheduleActionDeadline(
                  scheduledActionTime, now, scheduleTimeNow,
                  this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount),
                )),
                updatedAt: now,
              };
              if (await this.persistScheduleUpdate(delayed, record.conflictToken)) processed++;
              continue;
            }
          }
          if (timeSkipping.enabled && allowTimeSkipping && fastForwardTargetTime !== undefined && fastForwardTargetTime < clockScheduledTime) {
            const skippedTime = fastForwardTargetTime > scheduleTimeNow;
            scheduleTimeNow = Math.max(scheduleTimeNow, fastForwardTargetTime);
            const skipCount = timeSkipping.sessionSkipCount + Number(skippedTime);
            const disabledConfig = { ...timeSkipping.effectiveConfig, enabled: false };
            info.timeSkippingInfo = this.scheduleTimeSkippingInfo(
              scheduleTimeNow, disabledConfig, skipCount, fastForwardTargetTime, true,
              defaultMaxSessionSkipCount,
            );
            timeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
            if (!processingBufferedTime) {
              const delayed: ScheduleRecord = {
                ...record,
                infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
                conflictToken: randomBytes(16),
                nextActionTime: Math.min(now + 1000, this.scheduleActionDeadline(
                  scheduledActionTime, now, scheduleTimeNow,
                  this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount),
                )),
                updatedAt: now,
              };
              if (await this.persistScheduleUpdate(delayed, record.conflictToken)) processed++;
              continue;
            }
          }
          if (timeSkipping?.enabled && allowTimeSkipping) {
            scheduleTimeNow = clockScheduledTime;
            const skipCount = timeSkipping.sessionSkipCount + 1;
            const fastForwardCompleted = fastForwardTargetTime !== undefined && scheduleTimeNow >= fastForwardTargetTime;
            const effectiveConfig = fastForwardCompleted
              ? { ...timeSkipping.effectiveConfig, enabled: false }
              : timeSkipping.effectiveConfig;
            info.timeSkippingInfo = this.scheduleTimeSkippingInfo(
              scheduleTimeNow, effectiveConfig, skipCount, fastForwardTargetTime, fastForwardCompleted,
              defaultMaxSessionSkipCount,
            );
            timeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
          }
        }
        const catchupWindow = durationMilliseconds(schedule.policies.catchupWindow);
        const missedCatchupWindow = scheduleTimeNow - scheduledActionTime > catchupWindow;
        if (paused || limitedAndExhausted) {
          const nextScheduledTime = processingBufferedTime
            ? record.nextScheduledTime
            : this.scheduleHasRemainingActions(schedule)
              ? this.nextScheduleTime(schedule.spec, scheduleTimeNow) ?? null
              : null;
          const nextOccurrence = nextScheduledTime === null
            ? undefined
            : this.nextScheduleTime(schedule.spec, nextScheduledTime);
          const nextScheduledActionTime = nextScheduledTime === null
            ? null
            : jitteredScheduleTime(
                schedule.spec, nextScheduledTime, nextOccurrence, `${record.namespaceId}-${record.scheduleId}`,
              );
          const manualActionsRunnable = pendingScheduleActions.some(action =>
            action.kind === 'backfill' || action.source !== 'scheduled',
          );
          info.bufferSize = pendingScheduleActions.filter(action =>
            action.kind === 'start' && action.deferred,
          ).length + Number(record.bufferedTime !== null);
          const delayed: ScheduleRecord = {
            ...record,
            infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
            conflictToken: randomBytes(16),
            nextScheduledTime,
            nextScheduledActionTime,
            nextActionTime: manualActionsRunnable ? now + 1000 : null,
            updatedAt: now,
          };
          if (await this.persistScheduleUpdate(delayed, record.conflictToken)) processed++;
          continue;
        }
        if (!processingBufferedTime && missedCatchupWindow && schedule.spec) {
          const cutoff = scheduleTimeNow - catchupWindow;
          const seed = `${record.namespaceId}-${record.scheduleId}`;
          const prefix = skipExpiredIntervalPrefix(schedule.spec, scheduledTime, cutoff);
          let missed = prefix?.count ?? 0;
          let next = prefix ? prefix.next : scheduledTime;
          let actionTime = next === scheduledTime ? scheduledActionTime : undefined;
          // Calendars and overlapping intervals are advanced in bounded batches.
          // Keep the cursor at the first occurrence that can still be started.
          for (let examined = 0; next !== undefined && examined < 256; examined++) {
            const following = this.nextScheduleTime(schedule.spec, next);
            actionTime ??= jitteredScheduleTime(schedule.spec, next, following, seed);
            if (actionTime >= cutoff) break;
            missed++;
            next = following;
            actionTime = undefined;
          }
          if (next !== undefined && actionTime === undefined) {
            actionTime = jitteredScheduleTime(
              schedule.spec, next, this.nextScheduleTime(schedule.spec, next), seed,
            );
          }
          info.missedCatchupWindow = Number(info.missedCatchupWindow ?? 0) + missed;
          info.updateTime = timestamp(now);
          const advanced: ScheduleRecord = {
            ...record,
            infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
            conflictToken: randomBytes(16),
            nextScheduledTime: next ?? null,
            nextScheduledActionTime: actionTime ?? null,
            nextActionTime: actionTime === undefined
              ? null
              : this.scheduleActionDeadline(actionTime, now, scheduleTimeNow, timeSkipping),
            updatedAt: now,
          };
          if (await this.persistScheduleUpdate(advanced, record.conflictToken)) processed++;
          continue;
        }
        if (!processingBufferedTime && (policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER ||
            policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER)) {
          // As in Temporal, an occurrence replaces the ones that are due before it, so only the latest one starts.
          const seed = `${record.namespaceId}-${record.scheduleId}`;
          let reachedLatest = false;
          for (let examined = 0; !reachedLatest && examined < 256; examined++) {
            const following = this.nextScheduleTime(schedule.spec, scheduledTime);
            const followingActionTime = following === undefined ? undefined : jitteredScheduleTime(
              schedule.spec, following, this.nextScheduleTime(schedule.spec, following), seed,
            );
            if (following === undefined || followingActionTime === undefined || followingActionTime > scheduleTimeNow) {
              reachedLatest = true;
            } else {
              scheduledTime = following;
              scheduledActionTime = followingActionTime;
            }
          }
          // The cursor is stored with whatever this pass does, so that a long backlog is passed in batches.
          record = { ...record, nextScheduledTime: scheduledTime, nextScheduledActionTime: scheduledActionTime };
          if (!reachedLatest) {
            const advanced: ScheduleRecord = {
              ...record,
              infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
              conflictToken: randomBytes(16),
              nextActionTime: this.scheduleActionDeadline(scheduledActionTime, now, scheduleTimeNow, timeSkipping),
              updatedAt: now,
            };
            if (await this.persistScheduleUpdate(advanced, record.conflictToken)) processed++;
            continue;
          }
        }
        if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE && !missedCatchupWindow) {
          let bufferedTime = record.bufferedTime;
          let bufferedScheduledTime = record.bufferedScheduledTime;
          let nextScheduledTime = record.nextScheduledTime;
          if (bufferedTime === null) {
            bufferedTime = scheduledActionTime;
            bufferedScheduledTime = scheduledTime;
            const due = this.matchingScheduleTimes(schedule.spec, scheduledTime, scheduleTimeNow, 1000);
            info.bufferDropped = Number(info.bufferDropped ?? 0) + Math.max(0, due.length - 1);
            nextScheduledTime = this.nextScheduleTime(schedule.spec, scheduleTimeNow) ?? null;
          } else {
            const due = nextScheduledTime === null ? [] : this.matchingScheduleTimes(schedule.spec, nextScheduledTime, scheduleTimeNow, 1000);
            info.bufferDropped = Number(info.bufferDropped ?? 0) + due.length;
            nextScheduledTime = this.nextScheduleTime(schedule.spec, scheduleTimeNow) ?? null;
          }
          const nextScheduledActionTime = nextScheduledTime === null
            ? null
            : jitteredScheduleTime(
                schedule.spec,
                nextScheduledTime,
                this.nextScheduleTime(schedule.spec, nextScheduledTime),
                `${record.namespaceId}-${record.scheduleId}`,
              );
          const delayed: ScheduleRecord = {
            ...record,
            infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, { ...info, bufferSize: 1 }),
            conflictToken: randomBytes(16),
            nextScheduledTime,
            nextScheduledActionTime,
            nextActionTime: timeSkipping?.enabled && allowTimeSkipping ? now : now + 1000,
            bufferedTime,
            bufferedScheduledTime,
            updatedAt: now,
          };
          if (await this.persistScheduleUpdate(delayed, record.conflictToken)) processed++;
          continue;
        }
        if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL) {
          const actions = decodeManualScheduleActions(record.manualActionsData);
          const dueTimes: Array<{
            scheduledTime: number;
            actualScheduledTime?: number;
            advancesCursor: boolean;
          }> = processingBufferedTime
            ? [
                {
                  scheduledTime,
                  actualScheduledTime: record.bufferedTime ?? scheduledTime,
                  advancesCursor: false,
                },
                ...(record.nextScheduledTime === null ? [] : this.matchingScheduleTimes(
                  schedule.spec,
                  record.nextScheduledTime,
                  scheduleTimeNow,
                  Math.max(0, maxScheduleManualActions - 1),
                ).map(value => ({ scheduledTime: value, advancesCursor: true }))),
              ]
            : this.matchingScheduleTimes(schedule.spec, scheduledTime, scheduleTimeNow, maxScheduleManualActions)
                .map(value => ({ scheduledTime: value, advancesCursor: true }));
          let nextScheduledTime: number | null = processingBufferedTime
            ? record.nextScheduledTime
            : scheduledTime;
          let bufferedTimeConsumed = !processingBufferedTime;
          for (const due of dueTimes) {
            const dueScheduledTime = due.scheduledTime;
            const nextOccurrence = this.nextScheduleTime(schedule.spec, dueScheduledTime);
            const actualScheduledTime = due.actualScheduledTime ?? jitteredScheduleTime(
              schedule.spec, dueScheduledTime, nextOccurrence, `${record.namespaceId}-${record.scheduleId}`,
            );
            if (actualScheduledTime > scheduleTimeNow) {
              if (due.advancesCursor) nextScheduledTime = dueScheduledTime;
              break;
            }
            if (scheduleTimeNow - actualScheduledTime > catchupWindow) {
              info.missedCatchupWindow = Number(info.missedCatchupWindow ?? 0) + 1;
              if (!due.advancesCursor) bufferedTimeConsumed = true;
              if (due.advancesCursor) nextScheduledTime = nextOccurrence ?? null;
              continue;
            }
            if (actions.pending.length >= maxScheduleManualActions) {
              if (due.advancesCursor) nextScheduledTime = dueScheduledTime;
              break;
            }
            actions.pending.push({
              kind: 'start',
              requestId: `scheduled-${dueScheduledTime}`,
              requestSuffix: `scheduled-${dueScheduledTime}`,
              scheduledTime: dueScheduledTime,
              actualScheduledTime,
              overlapPolicy: policy,
              source: 'scheduled',
              deferred: true,
            });
            if (!due.advancesCursor) bufferedTimeConsumed = true;
            if (due.advancesCursor) nextScheduledTime = nextOccurrence ?? null;
          }
          const nextOccurrence = nextScheduledTime === null
            ? undefined
            : this.nextScheduleTime(schedule.spec, nextScheduledTime);
          const nextScheduledActionTime = nextScheduledTime === null || !this.scheduleHasRemainingActions(schedule)
            ? null
            : jitteredScheduleTime(
                schedule.spec, nextScheduledTime, nextOccurrence, `${record.namespaceId}-${record.scheduleId}`,
              );
          info.bufferSize = actions.pending.filter(action => action.kind === 'start' && action.deferred).length +
            Number(record.bufferedTime !== null && !bufferedTimeConsumed);
          info.updateTime = timestamp(now);
          info.futureActionTimes = [];
          const nextActionTime = actions.pending.length > 0
            ? now + 1000
            : !bufferedTimeConsumed && record.bufferedTime !== null
              ? this.scheduleActionDeadline(record.bufferedTime, now, scheduleTimeNow, timeSkipping)
            : nextScheduledActionTime === null
              ? null
              : this.scheduleActionDeadline(nextScheduledActionTime, now, scheduleTimeNow, timeSkipping);
          const delayed: ScheduleRecord = {
            ...record,
            infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
            manualActionsData: encodeManualScheduleActions(actions),
            conflictToken: randomBytes(16),
            nextScheduledTime,
            nextScheduledActionTime,
            nextActionTime,
            bufferedTime: bufferedTimeConsumed ? null : record.bufferedTime,
            bufferedScheduledTime: bufferedTimeConsumed ? null : record.bufferedScheduledTime,
            updatedAt: now,
          };
          if (await this.persistScheduleUpdate(delayed, record.conflictToken)) processed++;
          continue;
        }

        if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER) {
          const namespaceName = (await this.deps.store.getNamespaceById(record.namespaceId))?.name;
          for (const execution of info.runningWorkflows) await this.deps.requestCancelWorkflowExecution({
            namespace: namespaceName,
            workflowExecution: execution,
            identity: 'temporal-schedule',
            requestId: `schedule-cancel/${record.scheduleId}/${scheduledActionTime}/${execution.runId}`,
          });
          const delayed: ScheduleRecord = {
            ...record,
            infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
            conflictToken: randomBytes(16),
            nextActionTime: timeSkipping?.enabled && allowTimeSkipping ? now : now + 1000,
            updatedAt: now,
          };
          if (await this.persistScheduleUpdate(delayed, record.conflictToken)) processed++;
          continue;
        }
        if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER) {
          for (const execution of info.runningWorkflows) {
            const workflow = await this.deps.store.getWorkflow({
              namespaceId: record.namespaceId,
              ...scheduleExecutionKey(execution),
            });
            if (!workflow || !isOpenWorkflow(workflow.status)) continue;
            await this.deps.store.appendHistory(workflowKey(workflow), [historyEvent(
              workflow.nextEventId,
              EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
              'workflowExecutionTerminatedEventAttributes',
              { reason: `Terminated by schedule ${record.scheduleId} overlap policy`, identity: 'temporal-schedule', cause: 0 },
            )], await this.deps.workflowCloseActivityWorkerCommandTasks(workflow), 'terminated');
          }
          info.runningWorkflows = [];
        }
        const shouldSkip = paused || limitedAndExhausted || missedCatchupWindow ||
          (active && policy !== ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL &&
            policy !== ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER &&
            policy !== ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER);
        if (shouldSkip) {
          if (missedCatchupWindow) info.missedCatchupWindow = Number(info.missedCatchupWindow ?? 0) + 1;
          else if (active && !paused) info.overlapSkipped = Number(info.overlapSkipped ?? 0) + 1;
        } else {
          try {
            await this.startScheduledWorkflow(
              record, schedule, scheduledTime, `scheduled-${scheduledTime}`, info, scheduledActionTime, false, policy,
            );
            info.invalidScheduleError = '';
          } catch (error) {
            info.invalidScheduleError = error instanceof Error ? error.message : 'Scheduled workflow could not be started';
            if (!isPermanentStartError(error)) {
              const delayed: ScheduleRecord = {
                ...record,
                infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
                conflictToken: randomBytes(16),
                nextActionTime: now + 60_000,
                updatedAt: now,
              };
              if (await this.persistScheduleUpdate(delayed, record.conflictToken)) processed++;
              continue;
            }
          }
        }

        const nextScheduledTime = this.scheduleHasRemainingActions(schedule)
          ? processingBufferedTime ? record.nextScheduledTime ?? undefined : this.nextScheduleTime(schedule.spec, scheduledTime)
          : undefined;
        const nextOccurrence = nextScheduledTime === undefined
          ? undefined
          : this.nextScheduleTime(schedule.spec, nextScheduledTime);
        const nextScheduledActionTime = nextScheduledTime === undefined
          ? null
          : processingBufferedTime && record.nextScheduledActionTime !== null
            ? record.nextScheduledActionTime
            : jitteredScheduleTime(
                schedule.spec, nextScheduledTime, nextOccurrence, `${record.namespaceId}-${record.scheduleId}`,
              );
        const updated: ScheduleRecord = {
          ...record,
          scheduleData: encodeMessage(temporal.api.schedule.v1.Schedule, schedule),
          infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, {
            ...info,
            actionCount: record.actionCount,
            bufferSize: 0,
            updateTime: timestamp(now),
            futureActionTimes: [],
          }),
          conflictToken: randomBytes(16),
          nextScheduledTime: nextScheduledTime ?? null,
          nextScheduledActionTime,
          nextActionTime: manualActionsPending
            ? Math.min(now + 1000, nextScheduledActionTime === null ? now + 1000 : this.scheduleActionDeadline(
                nextScheduledActionTime, now, scheduleTimeNow, timeSkipping,
              ))
            : nextScheduledActionTime === null ? null : this.scheduleActionDeadline(
                nextScheduledActionTime, now, scheduleTimeNow, timeSkipping,
              ),
          bufferedTime: null,
          bufferedScheduledTime: null,
          updatedAt: now,
        };
        if (await this.persistScheduleUpdate(updated, record.conflictToken)) processed++;
      } catch (error) {
        if (error instanceof ScheduleComputeLimitError) {
          const parkedAt = Date.now();
          const info = infoForComputeLimit ?? decodeMessage<ScheduleInfoMessage>(
            temporal.api.schedule.v1.ScheduleInfo, record.infoData,
          );
          info.invalidScheduleError = error.message;
          info.futureActionTimes = [];
          info.actionCount = record.actionCount;
          info.updateTime = timestamp(parkedAt);
          const parked: ScheduleRecord = {
            ...record,
            ...(scheduleForComputeLimit ? {
              scheduleData: encodeMessage(temporal.api.schedule.v1.Schedule, scheduleForComputeLimit),
            } : {}),
            infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
            conflictToken: randomBytes(16),
            nextScheduledTime: null,
            nextScheduledActionTime: null,
            nextActionTime: null,
            updatedAt: parkedAt,
          };
          if (await this.persistScheduleUpdate(parked, record.conflictToken)) processed++;
          continue;
        }
        console.error(`Schedule processor error for ${record.namespaceId}/${record.scheduleId}`, error);
      }
    }
    return processed;
  }

  private async processManualScheduleActions(
    record: ScheduleRecord,
    schedule: ScheduleMessage,
    info: ScheduleInfoMessage,
    now: number,
    defaultMaxSessionSkipCount: number,
  ): Promise<boolean> {
    const state = decodeManualScheduleActions(record.manualActionsData);
    const requestIds = new Set(state.pending.flatMap(action =>
      action.kind === 'start' && action.source === 'scheduled' ? [] : [action.requestId],
    ));
    const regularBufferSize = Number(record.bufferedTime !== null);
    let active = (info.runningWorkflows ?? []).length > 0;
    let processedStarts = 0;
    const seed = `${record.namespaceId}-${record.scheduleId}`;
    const catchupWindow = durationMilliseconds(schedule.policies?.catchupWindow);
    const actionTimeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
    const actionScheduleTimeNow = actionTimeSkipping?.currentTime ?? now;

    for (let index = 0; index < state.pending.length && processedStarts < scheduleBackfillActionsPerPass;) {
      const action = state.pending[index]!;
      if (action.kind === 'backfill') {
        const backfillPolicy = action.overlapPolicy || Number(schedule.policies?.overlapPolicy) ||
          ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP;
        const bufferedStarts = regularBufferSize + state.pending.filter(pending =>
          pending.kind === 'start' && pending.deferred,
        ).length;
        if (active && backfillPolicy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL &&
            bufferedStarts >= maxScheduleBackfillBuffer) {
          break;
        }
        let scheduledTime = this.nextScheduleTime(schedule.spec, action.cursor);
        if (action.cursor < action.startTime && scheduledTime !== undefined && scheduledTime < action.startTime) {
          scheduledTime = this.nextScheduleTime(schedule.spec, scheduledTime);
        }
        if (scheduledTime === undefined || scheduledTime > action.endTime) {
          state.pending.splice(index, 1);
          continue;
        }
        const nextScheduledTime = this.nextScheduleTime(schedule.spec, scheduledTime);
        const actualScheduledTime = jitteredScheduleTime(schedule.spec, scheduledTime, nextScheduledTime, seed);
        if (actualScheduledTime > action.endTime) {
          state.pending.splice(index, 1);
          continue;
        }
        const hasMore = nextScheduledTime !== undefined && nextScheduledTime <= action.endTime &&
          jitteredScheduleTime(schedule.spec, nextScheduledTime, this.nextScheduleTime(schedule.spec, nextScheduledTime), seed) <= action.endTime;
        if (hasMore && state.pending.length >= maxScheduleManualActions) {
          break;
        }
        const start: ManualScheduleStart = {
          kind: 'start',
          requestId: action.requestId,
          requestSuffix: `backfill-${action.requestId}-${action.backfillIndex}-${scheduledTime}`,
          scheduledTime,
          actualScheduledTime,
          overlapPolicy: action.overlapPolicy,
          source: 'backfill',
        };
        if (hasMore) state.pending.splice(index, 1, start, { ...action, cursor: scheduledTime });
        else state.pending.splice(index, 1, start);
        continue;
      }

      const policy = action.overlapPolicy || Number(schedule.policies?.overlapPolicy) ||
        ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP;
      if (action.source === 'scheduled') {
        if (schedule.state?.paused || !this.scheduleHasRemainingActions(schedule)) {
          index++;
          continue;
        }
        if (actionScheduleTimeNow - action.actualScheduledTime > catchupWindow) {
          state.pending.splice(index, 1);
          info.missedCatchupWindow = Number(info.missedCatchupWindow ?? 0) + 1;
          processedStarts++;
          continue;
        }
      }
      if (action.deferred && active && (policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE ||
          policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL)) {
        index++;
        continue;
      }

      if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP) {
        state.pending.splice(index, 1);
        info.overlapSkipped = Number(info.overlapSkipped ?? 0) + 1;
        processedStarts++;
        continue;
      }

      if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE) {
        const alreadyBuffered = record.bufferedTime !== null || Number(info.bufferSize ?? 0) > 0 ||
          state.pending.some((pending, pendingIndex) =>
            pendingIndex !== index && pending.kind === 'start' && pending.deferred === true);
        if (alreadyBuffered) {
          state.pending.splice(index, 1);
          info.bufferDropped = Number(info.bufferDropped ?? 0) + 1;
        } else {
          state.pending[index] = { ...action, deferred: true };
          index++;
        }
        processedStarts++;
        continue;
      }

      if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL) {
        state.pending[index] = { ...action, deferred: true };
        index++;
        processedStarts++;
        continue;
      }

      if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER) {
        const namespaceName = (await this.deps.store.getNamespaceById(record.namespaceId))?.name;
        for (const execution of info.runningWorkflows ?? []) await this.deps.requestCancelWorkflowExecution({
          namespace: namespaceName,
          workflowExecution: execution,
          identity: 'temporal-schedule',
          requestId: `schedule-cancel/${record.scheduleId}/${action.requestSuffix}/${execution.runId}`,
        });
        state.pending[index] = { ...action, deferred: true };
        break;
      }

      if (active && policy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER) {
        for (const execution of info.runningWorkflows ?? []) {
          const workflow = await this.deps.store.getWorkflow({
            namespaceId: record.namespaceId,
            ...scheduleExecutionKey(execution),
          });
          if (!workflow || !isOpenWorkflow(workflow.status)) continue;
          await this.deps.store.appendHistory(workflowKey(workflow), [historyEvent(
            workflow.nextEventId,
            EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
            'workflowExecutionTerminatedEventAttributes',
            { reason: `Terminated by schedule ${record.scheduleId} overlap policy`, identity: 'temporal-schedule', cause: 0 },
          )], await this.deps.workflowCloseActivityWorkerCommandTasks(workflow), 'terminated');
        }
        info.runningWorkflows = [];
      }

      try {
        await this.startScheduledWorkflow(
          record, schedule, action.scheduledTime, action.requestSuffix, info, action.actualScheduledTime,
          action.source !== 'scheduled', policy,
        );
        info.invalidScheduleError = '';
        active = (info.runningWorkflows ?? []).length > 0;
        state.pending.splice(index, 1);
        processedStarts++;
      } catch (error) {
        info.invalidScheduleError = error instanceof Error ? error.message : 'Scheduled workflow could not be started';
        if (!isPermanentStartError(error)) break;
        active = (info.runningWorkflows ?? []).length > 0;
        state.pending.splice(index, 1);
        processedStarts++;
      }
    }

    for (const requestId of requestIds) {
      if (!state.pending.some(action => action.requestId === requestId) &&
          !state.completedRequestIds.includes(requestId)) {
        state.completedRequestIds.push(requestId);
      }
    }
    state.completedRequestIds = state.completedRequestIds.slice(-maxScheduleManualActions);
    info.bufferSize = state.pending.filter(action =>
      action.kind === 'start' && action.deferred,
    ).length + regularBufferSize;
    info.actionCount = record.actionCount;

    const timeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
    const scheduleTimeNow = timeSkipping?.currentTime ?? now;
    const automaticActionTime = schedule.state?.paused || record.nextScheduledActionTime === null ||
      !this.scheduleHasRemainingActions(schedule)
      ? null
      : this.scheduleActionDeadline(record.nextScheduledActionTime, now, scheduleTimeNow, timeSkipping);
    const hasRunnablePendingAction = state.pending.some(action => action.kind === 'backfill' ||
      action.source !== 'scheduled' || (!schedule.state?.paused && this.scheduleHasRemainingActions(schedule)));
    const pendingActionTime = hasRunnablePendingAction ? now + 1000 : null;
    const bufferedActionTime = record.bufferedTime !== null && !schedule.state?.paused &&
      this.scheduleHasRemainingActions(schedule) ? now + 1000 : null;
    const nextActionTime = pendingActionTime !== null
      ? Math.min(pendingActionTime, automaticActionTime ?? pendingActionTime)
      : bufferedActionTime ?? automaticActionTime;
    const updated: ScheduleRecord = {
      ...record,
      scheduleData: encodeMessage(temporal.api.schedule.v1.Schedule, schedule),
      infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
      manualActionsData: encodeManualScheduleActions(state),
      conflictToken: randomBytes(16),
      nextActionTime,
      updatedAt: now,
    };
    return this.persistScheduleUpdate(updated, record.conflictToken);
  }

  async processScheduleExecutionOutcomes(): Promise<void> {
    for (const namespace of await this.deps.store.listNamespaces()) {
      if (namespace.replicationConfig.activeClusterName !== this.deps.clusterName) continue;
      let afterScheduleId: string | undefined;
      for (;;) {
        const schedules = this.chasmCoordinator
          ? await this.chasmCoordinator.list({
            namespaceId: namespace.id,
            pageSize: 1000,
            ...(afterScheduleId === undefined ? {} : { afterScheduleId }),
          })
          : await this.deps.store.listSchedulesAfter(namespace.id, 1000, afterScheduleId);
        if (schedules.length === 0) break;
        for (const record of schedules) {
          await this.recordScheduleOutcomes(record);
        }
        afterScheduleId = schedules.at(-1)!.scheduleId;
        if (schedules.length < 1000) break;
      }
    }
  }

  /**
   * Records what became of the runs a schedule started: closed runs leave `runningWorkflows` with their result or
   * failure, retried and continued runs are followed, and `pauseOnFailure` is applied. The update is conditional on
   * the record, so each outcome is recorded once. Returns the current record, or undefined if it changed meanwhile.
   */
  private async recordScheduleOutcomes(record: ScheduleRecord): Promise<ScheduleRecord | undefined> {
    const statusValues: Record<WorkflowStatus, number> = {
      running: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING,
      completed: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED,
      failed: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED,
      canceled: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED,
      terminated: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
      'continued-as-new': ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
      'timed-out': ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
      paused: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_PAUSED,
    };
    const schedule = decodeMessage<ScheduleMessage>(temporal.api.schedule.v1.Schedule, record.scheduleData);
    const info = decodeMessage<ScheduleInfoMessage>(temporal.api.schedule.v1.ScheduleInfo, record.infoData);
    const actionState = decodeManualScheduleActions(record.manualActionsData);
    const executionResolutionCache = new Map<string, Promise<WorkflowRecord | undefined>>();
    const resolveExecution = (execution: { workflowId: string; runId: string }): Promise<WorkflowRecord | undefined> => {
      const cacheKey = `${execution.workflowId}\0${execution.runId}`;
      const cached = executionResolutionCache.get(cacheKey);
      if (cached) return cached;
      const resolution = (async () => {
        let workflow = await this.deps.store.getWorkflow({ namespaceId: record.namespaceId, ...execution });
        const seen = new Set<string>();
        while (workflow && !isOpenWorkflow(workflow.status) && !seen.has(workflow.runId)) {
          seen.add(workflow.runId);
          const history = await this.deps.store.listHistory(workflow);
          const terminal = history.at(-1);
          if (!terminal) break;
          const type = historyEventType(terminal);
          const attributes = type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
            ? eventAttributes(terminal, 'workflowExecutionCompletedEventAttributes')
            : type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED
              ? eventAttributes(terminal, 'workflowExecutionFailedEventAttributes')
              : type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT
                ? eventAttributes(terminal, 'workflowExecutionTimedOutEventAttributes')
                : type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
                  ? eventAttributes(terminal, 'workflowExecutionContinuedAsNewEventAttributes')
                  : undefined;
          const nextRunId = String(attributes?.newExecutionRunId ?? '');
          if (!nextRunId) break;
          const next = await this.deps.store.getWorkflow({
            namespaceId: record.namespaceId,
            workflowId: workflow.workflowId,
            runId: nextRunId,
          });
          if (!next) break;
          workflow = next;
        }
        return workflow;
      })();
      executionResolutionCache.set(cacheKey, resolution);
      return resolution;
    };
    const runningWorkflows: Array<{ workflowId: string; runId: string }> = [];
    const outcomeUpdates: Array<{ closeTime: number; result?: string; failure?: string }> = [];
    let failed = false;
    let changed = false;
    for (const execution of info.runningWorkflows ?? []) {
      const workflow = await resolveExecution(scheduleExecutionKey(execution));
      if (workflow && isOpenWorkflow(workflow.status)) {
        runningWorkflows.push({ workflowId: workflow.workflowId, runId: workflow.runId });
        continue;
      }
      if (workflow) {
        if (workflow.status === 'failed' || workflow.status === 'timed-out') failed = true;
        const history = await this.deps.store.listHistory(workflow);
        const terminal = history.at(-1);
        if (terminal) {
          const type = historyEventType(terminal);
          if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED) {
            const result = eventAttributes(terminal, 'workflowExecutionCompletedEventAttributes')?.result;
            if (result !== undefined && result !== null) {
              outcomeUpdates.push({
                closeTime: workflow.closeTime ?? 0,
                result: encodeScheduleOutcomeMessage(temporal.api.common.v1.Payloads, result),
              });
            }
          } else if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED) {
            const failure = eventAttributes(terminal, 'workflowExecutionFailedEventAttributes')?.failure;
            if (failure !== undefined && failure !== null) {
              outcomeUpdates.push({
                closeTime: workflow.closeTime ?? 0,
                failure: encodeScheduleOutcomeMessage(temporal.api.failure.v1.Failure, failure),
              });
            }
          }
          // A timed-out, canceled or terminated run records no outcome: those close events carry no result or
          // failure (WorkflowExecutionTimedOut has only a retry state).
        }
      }
      changed = true;
    }
    outcomeUpdates.sort((left, right) => left.closeTime - right.closeTime);
    for (const outcome of outcomeUpdates) {
      if (outcome.result !== undefined) {
        actionState.lastCompletionResult = outcome.result;
        delete actionState.continuedFailure;
      } else if (outcome.failure !== undefined) {
        actionState.continuedFailure = outcome.failure;
      }
    }
    const recentActions: ScheduleActionResultMessage[] = [];
    for (const action of info.recentActions ?? []) {
      const execution = action.startWorkflowResult;
      if (!execution?.workflowId || !execution?.runId) {
        recentActions.push(action);
        continue;
      }
      const actionStatus = Number(action.startWorkflowStatus ?? 0);
      if (actionStatus !== 0 && actionStatus !== ExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING) {
        recentActions.push(action);
        continue;
      }
      const workflow = await resolveExecution({ workflowId: execution.workflowId, runId: execution.runId });
      const updatedAction = workflow ? { ...action, startWorkflowStatus: statusValues[workflow.status] } : action;
      if (updatedAction.startWorkflowStatus !== action.startWorkflowStatus) changed = true;
      recentActions.push(updatedAction);
    }
    if (runningWorkflows.length !== (info.runningWorkflows ?? []).length || runningWorkflows.some((execution, index) => {
      const previous = info.runningWorkflows?.[index];
      return previous?.workflowId !== execution.workflowId || previous?.runId !== execution.runId;
    })) changed = true;
    if (failed && schedule.policies?.pauseOnFailure && !schedule.state?.paused) {
      schedule.state = { ...schedule.state, paused: true, notes: 'Paused after workflow failure' };
      changed = true;
    }
    if (!changed) return record;
    const now = Date.now();
    const updated: ScheduleRecord = {
      ...record,
      scheduleData: encodeMessage(temporal.api.schedule.v1.Schedule, schedule),
      infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, {
        ...info,
        runningWorkflows,
        recentActions,
        updateTime: timestamp(now),
      }),
      manualActionsData: encodeManualScheduleActions(actionState),
      conflictToken: randomBytes(16),
      updatedAt: now,
    };
    return await this.persistScheduleUpdate(updated, record.conflictToken) ? updated : undefined;
  }

  async createSchedule(request: CreateScheduleRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const scheduleId = required(request.scheduleId, 'scheduleId');
    const supplied = request.schedule;
    const initialPatch = request.initialPatch;
    validateSchedulePolicies(supplied?.policies);
    validateSchedulePatchOverlapPolicies(initialPatch, 'initialPatch');
    if (initialPatch?.timeSkippingConfig != null) {
      this.validateScheduleTimeSkippingConfig(
        initialPatch.timeSkippingConfig, 'initialPatch.timeSkippingConfig', namespace.name,
      );
    }
    if (!supplied?.action?.startWorkflow) throw new RpcError(status.INVALID_ARGUMENT, 'schedule.action.startWorkflow is required');
    const action = supplied.action.startWorkflow;
    request.searchAttributes = await this.searchAttributesToFields(
      namespace.id, request.searchAttributes, 'searchAttributes',
    );
    action.searchAttributes = await this.searchAttributesToFields(
      namespace.id, action.searchAttributes, 'schedule.action.startWorkflow.searchAttributes',
    );
    await this.deps.validateSearchAttributePayloads(namespace.id, request.searchAttributes, 'searchAttributes');
    await this.deps.validateSearchAttributePayloads(namespace.id, action.searchAttributes, 'schedule.action.startWorkflow.searchAttributes');
    required(action.workflowId, 'schedule.action.startWorkflow.workflowId');
    requiredWorkflowType(action.workflowType, 'schedule.action.startWorkflow.workflowType');
    required(action.taskQueue?.name, 'schedule.action.startWorkflow.taskQueue.name');
    this.validateSchedulePayloadSize(namespace.name, request.memo, action.input);
    const now = Date.now();
    const schedule = {
      ...supplied,
      spec: normalizeScheduleSpec(supplied.spec),
      policies: normalizeSchedulePolicies(supplied.policies),
      state: { notes: '', paused: false, limitedActions: false, remainingActions: 0, ...(supplied.state ?? {}) },
    };
    const scheduleData = encodeMessage(temporal.api.schedule.v1.Schedule, schedule);
    const nextScheduledTime = this.nextScheduleTime(schedule.spec, now - 1);
    const nextOccurrence = nextScheduledTime === undefined ? undefined : this.nextScheduleTime(schedule.spec, nextScheduledTime);
    const nextScheduledActionTime = nextScheduledTime === undefined
      ? null
      : jitteredScheduleTime(schedule.spec, nextScheduledTime, nextOccurrence, `${namespace.id}-${scheduleId}`);
    const info = {
      actionCount: 0,
      missedCatchupWindow: 0,
      overlapSkipped: 0,
      bufferDropped: 0,
      bufferSize: 0,
      runningWorkflows: [],
      recentActions: [],
      futureActionTimes: [],
      createTime: timestamp(now),
      updateTime: timestamp(now),
      invalidScheduleError: '',
      stateSizeBytes: scheduleData.length,
    };
    let record: ScheduleRecord = {
      namespaceId: namespace.id,
      scheduleId,
      scheduleData,
      infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, info),
      memoData: encodeMessage(temporal.api.common.v1.Memo, request.memo ?? {}),
      searchAttributesData: encodeMessage(temporal.api.common.v1.SearchAttributes, request.searchAttributes ?? {}),
      conflictToken: randomBytes(16),
      nextScheduledTime: nextScheduledTime ?? null,
      nextScheduledActionTime,
      nextActionTime: schedule.state.paused || nextScheduledActionTime === null ||
        (schedule.state.limitedActions && Number(schedule.state.remainingActions ?? 0) <= 0)
        ? null
        : nextScheduledActionTime,
      bufferedTime: null,
      bufferedScheduledTime: null,
      manualActionsData: encodeManualScheduleActions({
        pending: [], completedRequestIds: [], ...(request.requestId ? { createRequestId: request.requestId } : {}),
      }),
      actionCount: 0,
      createdAt: now,
      updatedAt: now,
    };
    if (initialPatch) {
      record = this.applySchedulePatch(namespace, record, initialPatch, String(request.requestId || randomUUID())) ?? record;
    }
    const createdSchedule = this.chasmCoordinator
      ? await this.chasmCoordinator.create(record)
      : await this.deps.store.createSchedule(record);
    const current = await this.scheduleRecordAsync(namespace.id, scheduleId);
    if (!createdSchedule && (!request.requestId ||
      decodeManualScheduleActions(current.manualActionsData).createRequestId !== request.requestId)) {
      throw new RpcError(status.ALREADY_EXISTS, `Schedule ${scheduleId} already exists`);
    }
    return { conflictToken: current.conflictToken };
  }

  async describeSchedule(request: DescribeScheduleRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const record = await this.scheduleRecordAsync(namespace.id, request.scheduleId);
    const schedule = decodeMessage<ScheduleMessage>(temporal.api.schedule.v1.Schedule, record.scheduleData);
    schedule.policies = normalizeSchedulePolicies(schedule.policies);
    if (schedule.action?.startWorkflow) {
      schedule.action.startWorkflow.searchAttributes = remapScheduleSearchAttributes(
        schedule.action.startWorkflow.searchAttributes,
        namespace.customSearchAttributeAliases,
        'schedule.action.startWorkflow.searchAttributes',
      );
    }
    const info = await this.scheduleInfoAsync(record, schedule, namespace.name);
    return {
      schedule,
      info,
      memo: decodeMessage(temporal.api.common.v1.Memo, record.memoData),
      searchAttributes: remapSearchAttributePayloads(
        decodeMessage(temporal.api.common.v1.SearchAttributes, record.searchAttributesData),
        namespace.customSearchAttributeAliases,
        'to-alias',
      ),
      conflictToken: record.conflictToken,
    };
  }

  async updateSchedule(request: UpdateScheduleRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const suppliedToken = request.conflictToken?.length ? request.conflictToken : undefined;
    for (let attempt = 0; attempt < 8; attempt++) {
      const record = await this.scheduleRecordAsync(namespace.id, request.scheduleId);
      if (suppliedToken && !Buffer.from(record.conflictToken).equals(Buffer.from(suppliedToken))) {
        throw new RpcError(status.FAILED_PRECONDITION, 'Schedule conflict token is stale');
      }
      const updated = await this.updateScheduleRecord(request, namespace, record, suppliedToken ?? record.conflictToken);
      if (updated) return updated;
      if (suppliedToken) {
        throw new RpcError(status.FAILED_PRECONDITION, 'Schedule changed while it was being updated');
      }
    }
    throw new RpcError(status.ABORTED, 'Schedule changed repeatedly while it was being updated');
  }

  private async updateScheduleRecord(
    request: UpdateScheduleRequest,
    namespace: NamespaceRecord,
    record: ScheduleRecord,
    expected: Uint8Array,
  ): Promise<{ conflictToken: Uint8Array } | undefined> {
    const supplied = request.schedule;
    if (!supplied?.action?.startWorkflow) throw new RpcError(status.INVALID_ARGUMENT, 'schedule.action.startWorkflow is required');
    const requestedSearchAttributes = request.searchAttributes;
    const requestedScheduleSearchAttributes = supplied.action.startWorkflow.searchAttributes;
    let searchAttributes = request.searchAttributes;
    validateSchedulePolicies(supplied.policies);
    const action = { ...supplied.action.startWorkflow };
    if (searchAttributes != null) {
      searchAttributes = await this.searchAttributesToFields(
        namespace.id, searchAttributes, 'searchAttributes',
      );
      action.searchAttributes = await this.searchAttributesToFields(
        namespace.id, action.searchAttributes, 'schedule.action.startWorkflow.searchAttributes',
      );
      await this.deps.validateSearchAttributePayloads(namespace.id, searchAttributes, 'searchAttributes');
    } else {
      action.searchAttributes = await this.searchAttributesToFields(
        namespace.id, action.searchAttributes, 'schedule.action.startWorkflow.searchAttributes',
      );
    }
    await this.deps.validateSearchAttributePayloads(namespace.id, action.searchAttributes, 'schedule.action.startWorkflow.searchAttributes');
    required(action.workflowId, 'schedule.action.startWorkflow.workflowId');
    requiredWorkflowType(action.workflowType, 'schedule.action.startWorkflow.workflowType');
    required(action.taskQueue?.name, 'schedule.action.startWorkflow.taskQueue.name');
    this.validateSchedulePayloadSize(namespace.name, request.memo, action.input);
    const now = Date.now();
    const schedule = {
      ...supplied,
      action: { ...supplied.action, startWorkflow: action },
      spec: normalizeScheduleSpec(supplied.spec),
      policies: normalizeSchedulePolicies(supplied.policies),
      state: { notes: '', paused: false, limitedActions: false, remainingActions: 0, ...(supplied.state ?? {}) },
    };
    if (!this.chasmCoordinator) {
      this.validateBlobPayloadSize(namespace.name, scheduleFullUpdatePayloadsSize(
        {
          ...schedule,
          action: {
            ...schedule.action,
            startWorkflow: {
              ...schedule.action?.startWorkflow,
              searchAttributes: requestedScheduleSearchAttributes,
            },
          },
        } as ScheduleMessage,
        request.conflictToken,
        requestedSearchAttributes,
      ));
    }
    const scheduleData = encodeMessage(temporal.api.schedule.v1.Schedule, schedule);
    const currentInfo = decodeMessage<ScheduleInfoMessage>(temporal.api.schedule.v1.ScheduleInfo, record.infoData);
    const defaultMaxSessionSkipCount = this.deps.config
      .workflowTimeSkippingMaxSessionSkipCountForNamespace(namespace.name);
    const timeSkipping = this.scheduleTimeSkippingState(currentInfo, now, defaultMaxSessionSkipCount);
    const scheduleTimeNow = timeSkipping?.currentTime ?? now;
    if (timeSkipping) {
      currentInfo.timeSkippingInfo = this.scheduleTimeSkippingInfo(
        scheduleTimeNow,
        timeSkipping.effectiveConfig,
        timeSkipping.sessionSkipCount,
        timeSkipping.fastForwardTargetTime,
        timeSkipping.fastForwardCompleted,
        defaultMaxSessionSkipCount,
      );
    }
    const nextScheduledTime = this.nextScheduleTime(schedule.spec, scheduleTimeNow - 1);
    const nextOccurrence = nextScheduledTime === undefined ? undefined : this.nextScheduleTime(schedule.spec, nextScheduledTime);
    const nextScheduledActionTime = nextScheduledTime === undefined
      ? null
      : jitteredScheduleTime(schedule.spec, nextScheduledTime, nextOccurrence, `${namespace.id}-${request.scheduleId}`);
    const infoData = encodeMessage(temporal.api.schedule.v1.ScheduleInfo, {
      ...currentInfo,
      invalidScheduleError: '',
      updateTime: timestamp(now),
      futureActionTimes: [],
      stateSizeBytes: scheduleData.length,
    });
    const pendingScheduleActions = decodeManualScheduleActions(record.manualActionsData).pending;
    const hasPendingManualActions = pendingScheduleActions.some(action =>
      action.kind === 'backfill' || action.source !== 'scheduled',
    );
    const hasPendingScheduleActions = pendingScheduleActions.length > 0;
    const schedulePaused = Boolean(schedule.state.paused);
    const limitedAndExhausted = Boolean(schedule.state.limitedActions) && Number(schedule.state.remainingActions ?? 0) <= 0;
    const updated: ScheduleRecord = {
      ...record,
      scheduleData,
      infoData,
      memoData: request.memo ? encodeMessage(temporal.api.common.v1.Memo, request.memo) : record.memoData,
      searchAttributesData: searchAttributes
        ? encodeMessage(temporal.api.common.v1.SearchAttributes, searchAttributes)
        : record.searchAttributesData,
      conflictToken: randomBytes(16),
      nextScheduledTime: nextScheduledTime ?? null,
      nextScheduledActionTime,
      nextActionTime: schedulePaused
        ? hasPendingManualActions ? now : null
        : hasPendingManualActions || hasPendingScheduleActions || record.bufferedTime !== null
          ? now
          : nextScheduledActionTime === null || limitedAndExhausted
            ? null
            : this.scheduleActionDeadline(nextScheduledActionTime, now, scheduleTimeNow, timeSkipping),
      bufferedTime: record.bufferedTime,
      bufferedScheduledTime: record.bufferedScheduledTime,
      updatedAt: now,
    };
    if (!await this.persistScheduleUpdate(updated, expected)) return undefined;
    return { conflictToken: updated.conflictToken };
  }

  async patchSchedule(request: PatchScheduleRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const patch = request.patch;
    if (!patch) throw new RpcError(status.INVALID_ARGUMENT, 'patch is required');
    validateSchedulePatchOverlapPolicies(patch, 'patch');
    this.validateBlobPayloadSize(namespace.name, protoPayloadsMessageSize(
      'temporal.api.schedule.v1.SchedulePatch',
      temporal.api.schedule.v1.SchedulePatch.encode(
        patch as unknown as TemporalProto.api.schedule.v1.ISchedulePatch,
      ).finish(),
    ));
    const record = await this.scheduleRecordAsync(namespace.id, request.scheduleId);
    const requestId = String(request.requestId || randomUUID());
    const updated = this.applySchedulePatch(namespace, record, patch, requestId);
    if (!updated) return {};
    if (!await this.persistScheduleUpdate(updated, record.conflictToken)) {
      if (patch.triggerImmediately || patch.backfillRequest?.length) {
        const latestRecord = await this.scheduleRecordAsync(namespace.id, request.scheduleId);
        const latestManualActions = decodeManualScheduleActions(latestRecord.manualActionsData);
        if (latestManualActions.completedRequestIds.includes(requestId) ||
          latestManualActions.pending.some(action => action.requestId === requestId)) return {};
      }
      throw new RpcError(status.ABORTED, 'Schedule changed while the patch was being applied');
    }
    return {};
  }

  /** The record with `patch` applied, or undefined if the patch changes nothing. */
  private applySchedulePatch(
    namespace: NamespaceRecord,
    record: ScheduleRecord,
    patch: SchedulePatchMessage,
    requestId: string,
  ): ScheduleRecord | undefined {
    const schedule = decodeMessage<ScheduleMessage>(temporal.api.schedule.v1.Schedule, record.scheduleData);
    const info = decodeMessage<ScheduleInfoMessage>(temporal.api.schedule.v1.ScheduleInfo, record.infoData);
    const manualActions = decodeManualScheduleActions(record.manualActionsData);
    let changed = false;
    if (patch.timeSkippingConfig != null) {
      const config = this.validateScheduleTimeSkippingConfig(
        patch.timeSkippingConfig, 'patch.timeSkippingConfig', namespace.name,
      );
      if (config) {
        const configTime = Date.now();
        const defaultMaxSessionSkipCount = this.deps.config
          .workflowTimeSkippingMaxSessionSkipCountForNamespace(namespace.name);
        const previousTimeSkipping = this.scheduleTimeSkippingState(info, configTime, defaultMaxSessionSkipCount);
        const currentTime = previousTimeSkipping?.currentTime ?? configTime;
        const fastForwardConfig = config.fastForwardConfig;
        const fastForwardDurationMs = durationMilliseconds(fastForwardConfig?.duration);
        const fastForwardTargetTime = fastForwardConfig && Number.isFinite(fastForwardDurationMs)
          ? currentTime + fastForwardDurationMs
          : undefined;
        if (fastForwardTargetTime !== undefined) {
          validateTimestampMilliseconds(fastForwardTargetTime,
            'patch.timeSkippingConfig fast-forward targetTime');
        }
        const fastForwardCompleted = fastForwardTargetTime !== undefined && fastForwardTargetTime <= currentTime;
        info.timeSkippingInfo = this.scheduleTimeSkippingInfo(
          currentTime, config, 0, fastForwardTargetTime, fastForwardCompleted,
          defaultMaxSessionSkipCount,
        );
        changed = true;
      }
    }
    const unpaused = Boolean(patch.unpause) && Boolean(schedule.state?.paused);
    if (patch.pause) {
      schedule.state = { ...schedule.state, paused: true, notes: String(patch.pause || 'Paused by client') };
      changed = true;
    }
    if (patch.unpause) {
      schedule.state = { ...schedule.state, paused: false, notes: String(patch.unpause || 'Unpaused by client') };
      changed = true;
    }
    const backfills = patch.backfillRequest ?? [];
    const hasManualActions = Boolean(patch.triggerImmediately) || backfills.length > 0;
    const requestAlreadyHandled = manualActions.completedRequestIds.includes(requestId) ||
      manualActions.pending.some(action => action.requestId === requestId);
    if (hasManualActions && !requestAlreadyHandled) {
      if (patch.triggerImmediately) {
        if (patch.triggerImmediately.scheduledTime == null) {
          const scheduledTime = Date.now();
          if (manualActions.pending.length < maxScheduleManualActions) {
            manualActions.pending.push({
              kind: 'start',
              requestId,
              requestSuffix: `trigger-${requestId}`,
              scheduledTime,
              actualScheduledTime: scheduledTime,
              overlapPolicy: Number(patch.triggerImmediately.overlapPolicy ?? 0),
              source: 'trigger',
            });
          } else {
            info.bufferDropped = Number(info.bufferDropped ?? 0) + 1;
          }
        } else {
          const scheduledTime = scheduleRequestTimestampMilliseconds(
            patch.triggerImmediately.scheduledTime, 'triggerImmediately.scheduledTime',
          );
          if (!Number.isFinite(scheduledTime)) throw new RpcError(status.INVALID_ARGUMENT, 'Trigger scheduledTime is invalid');
          if (manualActions.pending.length < maxScheduleManualActions) {
            manualActions.pending.push({
              kind: 'start',
              requestId,
              requestSuffix: `trigger-${requestId}`,
              scheduledTime,
              actualScheduledTime: scheduledTime,
              overlapPolicy: Number(patch.triggerImmediately.overlapPolicy ?? 0),
              source: 'trigger',
            });
          } else {
            info.bufferDropped = Number(info.bufferDropped ?? 0) + 1;
          }
        }
        changed = true;
      }
      for (const [index, backfill] of backfills.entries()) {
        if (!backfill.startTime || !backfill.endTime) throw new RpcError(status.INVALID_ARGUMENT, 'Backfill startTime and endTime are required');
        const start = scheduleRequestTimestampMilliseconds(backfill.startTime, 'backfill.startTime');
        const end = scheduleRequestTimestampMilliseconds(backfill.endTime, 'backfill.endTime');
        if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) {
          throw new RpcError(status.INVALID_ARGUMENT, 'Backfill startTime and endTime are invalid');
        }
        if (manualActions.pending.length < maxScheduleManualActions) {
          manualActions.pending.push({
            kind: 'backfill',
            requestId,
            backfillIndex: index,
            startTime: start,
            endTime: end,
            // New backfills include an occurrence exactly at startTime; older persisted cursors stay exclusive.
            cursor: start - 1,
            overlapPolicy: Number(backfill.overlapPolicy ?? 0),
          });
        } else {
          info.bufferDropped = Number(info.bufferDropped ?? 0) + 1;
        }
        changed = true;
      }
      if (!manualActions.pending.some(action => action.requestId === requestId)) {
        manualActions.completedRequestIds.push(requestId);
        manualActions.completedRequestIds = manualActions.completedRequestIds.slice(-maxScheduleManualActions);
      }
    }
    if (!changed) return undefined;
    const now = Date.now();
    const defaultMaxSessionSkipCount = this.deps.config
      .workflowTimeSkippingMaxSessionSkipCountForNamespace(namespace.name);
    const timeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
    if (timeSkipping) {
      info.timeSkippingInfo = this.scheduleTimeSkippingInfo(
        timeSkipping.currentTime,
        timeSkipping.effectiveConfig,
        timeSkipping.sessionSkipCount,
        timeSkipping.fastForwardTargetTime,
        timeSkipping.fastForwardCompleted,
        defaultMaxSessionSkipCount,
      );
    }
    const scheduleTimeNow = timeSkipping?.currentTime ?? now;
    let nextScheduledTime = record.nextScheduledTime;
    let nextScheduledActionTime = record.nextScheduledActionTime;
    if (unpaused) {
      nextScheduledTime = this.scheduleHasRemainingActions(schedule)
        ? this.nextScheduleTime(schedule.spec, scheduleTimeNow) ?? null
        : null;
      const nextOccurrence = nextScheduledTime === null
        ? undefined
        : this.nextScheduleTime(schedule.spec, nextScheduledTime);
      nextScheduledActionTime = nextScheduledTime === null
        ? null
        : jitteredScheduleTime(
            schedule.spec, nextScheduledTime, nextOccurrence, `${namespace.id}-${record.scheduleId}`,
          );
    }
    const hasPendingManualActions = manualActions.pending.some(action =>
      action.kind === 'backfill' || action.source !== 'scheduled',
    );
    const hasPendingScheduleActions = manualActions.pending.length > 0;
    const schedulePaused = Boolean(schedule.state?.paused);
    const limitedAndExhausted = Boolean(schedule.state?.limitedActions) && Number(schedule.state?.remainingActions ?? 0) <= 0;
    let nextActionTime = record.nextActionTime;
    if (schedulePaused) {
      nextActionTime = hasPendingManualActions ? now : null;
    } else if (hasPendingManualActions || hasPendingScheduleActions || record.bufferedTime !== null) {
      nextActionTime = now;
    } else if (patch.timeSkippingConfig != null || unpaused) {
      nextActionTime = nextScheduledActionTime === null || limitedAndExhausted
        ? null
        : this.scheduleActionDeadline(nextScheduledActionTime, now, scheduleTimeNow, timeSkipping);
    }
    const updatedInfo = {
      ...info,
      updateTime: timestamp(now),
      actionCount: record.actionCount,
      futureActionTimes: [],
    };
    return {
      ...record,
      scheduleData: encodeMessage(temporal.api.schedule.v1.Schedule, schedule),
      infoData: encodeMessage(temporal.api.schedule.v1.ScheduleInfo, updatedInfo),
      conflictToken: randomBytes(16),
      nextScheduledTime,
      nextScheduledActionTime,
      nextActionTime,
      manualActionsData: encodeManualScheduleActions(manualActions),
      bufferedTime: record.bufferedTime,
      bufferedScheduledTime: record.bufferedScheduledTime,
      updatedAt: now,
    };
  }

  async listScheduleMatchingTimes(request: ListScheduleMatchingTimesRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const scheduleId = required(request.scheduleId, 'scheduleId');
    this.validateBlobPayloadSize(namespace.name, protoPayloadsMessageSize(
      'temporal.api.workflowservice.v1.ListScheduleMatchingTimesRequest',
      temporal.api.workflowservice.v1.ListScheduleMatchingTimesRequest.encode(
        request as unknown as TemporalProto.api.workflowservice.v1.IListScheduleMatchingTimesRequest,
      ).finish(),
    ));
    const record = await this.scheduleRecordAsync(namespace.id, scheduleId);
    const schedule = decodeMessage<ScheduleMessage>(temporal.api.schedule.v1.Schedule, record.scheduleData);
    if (!request.startTime || !request.endTime) throw new RpcError(status.INVALID_ARGUMENT, 'startTime and endTime are required');
    const startTime = scheduleRequestTimestampMilliseconds(request.startTime, 'startTime');
    const endTime = scheduleRequestTimestampMilliseconds(request.endTime, 'endTime');
    if (!Number.isFinite(startTime) || !Number.isFinite(endTime) || endTime < startTime) {
      throw new RpcError(status.INVALID_ARGUMENT, 'startTime and endTime are invalid');
    }
    const seed = `${record.namespaceId}-${record.scheduleId}`;
    const times: number[] = [];
    let cursor = startTime;
    while (times.length < maxListScheduleMatchingTimesCount) {
      const scheduledTime = this.nextScheduleTime(schedule.spec, cursor);
      if (scheduledTime === undefined) break;
      const nextScheduledTime = this.nextScheduleTime(schedule.spec, scheduledTime);
      const actionTime = jitteredScheduleTime(schedule.spec, scheduledTime, nextScheduledTime, seed);
      if (actionTime > endTime) break;
      times.push(actionTime);
      cursor = actionTime;
    }
    return { startTime: times.map(value => timestamp(value)) };
  }

  async deleteSchedule(request: DeleteScheduleRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const scheduleId = required(request.scheduleId, 'scheduleId');
    if (this.chasmCoordinator) {
      if (!await this.chasmCoordinator.get(namespace.id, scheduleId)) {
        throw new RpcError(status.NOT_FOUND, `Schedule ${request.scheduleId} was not found`);
      }
      await this.chasmCoordinator.remove(namespace.id, scheduleId);
    } else {
      if (!await this.deps.store.deleteSchedule(namespace.id, scheduleId)) {
        throw new RpcError(status.NOT_FOUND, `Schedule ${request.scheduleId} was not found`);
      }
    }
    return {};
  }

  async listSchedules(request: ListSchedulesRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const pageSize = boundedPageSize(request.maximumPageSize, 100, 1_000, 'maximumPageSize');
    const queryText = String(request.query ?? '').trim();
    const token = this.parseSchedulePageToken(request.nextPageToken, queryText);
    const query = await this.parseScheduleQuery(queryText, namespace.id, token.queryTime);
    const candidates = this.scheduleQueryCandidates(query);
    let page: ScheduleRecord[];
    let nextPageToken: Uint8Array<ArrayBufferLike> = new Uint8Array();
    if (query.orderBy?.length) {
      const orderedPage = await this.scheduleQueryRecordsPage(
        namespace.id, query, candidates, token.offset, pageSize,
      );
      page = orderedPage.records;
      if (orderedPage.hasMore) {
        nextPageToken = this.encodeSchedulePageToken({ offset: token.offset + pageSize, queryTime: token.queryTime }, queryText);
      }
    } else {
      const matches: ScheduleRecord[] = [];
      let skipped = 0;
      let afterScheduleId = token.afterScheduleId;
      const batchSize = Math.max(100, pageSize + 1);
      if (candidates.scheduleId !== undefined) {
        if (token.offset === 0 && afterScheduleId === undefined) {
          const record = this.chasmCoordinator
            ? await this.chasmCoordinator.get(namespace.id, candidates.scheduleId)
            : await this.deps.store.getSchedule(namespace.id, candidates.scheduleId);
          if (record && this.scheduleVisibilityMatches(record, query)) matches.push(record);
        }
      } else {
        while (matches.length <= pageSize) {
          const records = await this.listScheduleQueryRecords(namespace.id, batchSize, afterScheduleId, candidates);
          if (records.length === 0) break;
          for (const record of records) {
            afterScheduleId = record.scheduleId;
            if (!this.scheduleVisibilityMatches(record, query)) continue;
            if (skipped < token.offset) {
              skipped++;
              continue;
            }
            matches.push(record);
            if (matches.length > pageSize) break;
          }
          if (records.length < batchSize || matches.length > pageSize) break;
        }
      }
      const hasMore = matches.length > pageSize;
      page = matches.slice(0, pageSize);
      if (hasMore && page.length > 0) {
        nextPageToken = this.encodeSchedulePageToken({
          afterScheduleId: page.at(-1)!.scheduleId,
          queryTime: token.queryTime,
        }, queryText);
      }
    }
    const schedules = await mapInBatches(page, scheduleListEntryReadConcurrency,
      record => this.scheduleListEntryAsync(record, namespace));
    return { schedules, nextPageToken };
  }

  async countSchedules(request: CountSchedulesRequest): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const queryText = String(request.query ?? '').trim();
    const query = await this.parseScheduleQuery(queryText, namespace.id, Date.now());
    const candidates = this.scheduleQueryCandidates(query);
    if (!query.visibilityQuery) {
      return {
        count: this.chasmCoordinator
          ? await this.chasmCoordinator.count({ namespaceId: namespace.id })
          : await this.deps.store.countSchedules(namespace.id),
      };
    }
    if (candidates.scheduleId !== undefined) {
      const record = this.chasmCoordinator
        ? await this.chasmCoordinator.get(namespace.id, candidates.scheduleId)
        : await this.deps.store.getSchedule(namespace.id, candidates.scheduleId);
      return { count: record && this.scheduleVisibilityMatches(record, query) ? 1 : 0 };
    }
    if (this.scheduleQueryIsSinglePausedPredicate(query)) {
      const paused = this.scheduleQueryCandidates(query).paused!;
      return {
        count: this.chasmCoordinator
          ? await this.chasmCoordinator.count({ namespaceId: namespace.id, paused })
          : await this.deps.store.countSchedulesByPaused(namespace.id, paused),
      };
    }
    let count = 0;
    let afterScheduleId: string | undefined;
    const batchSize = 500;
    while (true) {
      const records = await this.listScheduleQueryRecords(namespace.id, batchSize, afterScheduleId, candidates);
      if (records.length === 0) break;
      for (const record of records) {
        afterScheduleId = record.scheduleId;
        if (this.scheduleVisibilityMatches(record, query)) count++;
      }
      if (records.length < batchSize) break;
    }
    return { count };
  }

  private async scheduleRecordAsync(namespaceId: string, scheduleIdValue: unknown): Promise<ScheduleRecord> {
    const scheduleId = required(scheduleIdValue, 'scheduleId');
    const record = this.chasmCoordinator
      ? await this.chasmCoordinator.get(namespaceId, scheduleId)
      : await this.deps.store.getSchedule(namespaceId, scheduleId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Schedule ${scheduleId} was not found`);
    return record;
  }

  private scheduleHasRemainingActions(schedule: Pick<ScheduleMessage, 'state'>): boolean {
    return !schedule.state?.limitedActions || Number(schedule.state.remainingActions ?? 0) > 0;
  }

  private scheduleFutureTimes(
    spec: ScheduleSpecMessage,
    firstScheduledTime: number | null,
    firstActionTime: number | null,
    now: number,
    limit: number,
    seed: string,
  ): number[] {
    const times: number[] = [];
    if (firstScheduledTime === null || limit <= 0) return times;
    let scheduledTime: number | undefined = firstScheduledTime;
    let actionTime = firstActionTime ?? jitteredScheduleTime(
      spec, firstScheduledTime, this.nextScheduleTime(spec, firstScheduledTime), seed,
    );
    while (times.length < limit) {
      if (scheduledTime === undefined) break;
      if (actionTime >= now) times.push(actionTime);
      // The next occurrence of a schedule that has been paused for long lies far in the past.
      scheduledTime = this.nextScheduleTime(spec, actionTime < now ? Math.max(scheduledTime, now - 1) : scheduledTime);
      if (scheduledTime !== undefined) {
        actionTime = jitteredScheduleTime(spec, scheduledTime, this.nextScheduleTime(spec, scheduledTime), seed);
      }
    }
    return times;
  }

  private scheduleTimeSkippingState(
    info: Pick<ScheduleInfoMessage, 'timeSkippingInfo'>,
    now = Date.now(),
    defaultMaxSessionSkipCount = DEFAULT_MAX_SESSION_SKIP_COUNT,
  ): ScheduleTimeSkippingState | undefined {
    const stored = info.timeSkippingInfo;
    const effectiveConfig = stored?.effectiveConfig;
    if (!effectiveConfig) return undefined;
    const fastForwardInfo = stored?.fastForwardInfo;
    const fastForwardTargetTime = fastForwardInfo?.targetTime
      ? timestampMilliseconds(fastForwardInfo.targetTime)
      : undefined;
    const currentTime = Math.max(now, timestampMilliseconds(stored?.currentTime));
    const sessionSkipCount = Math.max(0, Math.trunc(Number(stored?.currentSessionSkipCount ?? 0) || 0));
    const configuredMaximum = Number(effectiveConfig.maxSessionSkipCount ?? 0);
    const maxSessionSkipCount = Number.isFinite(configuredMaximum) && configuredMaximum > 0
      ? Math.trunc(configuredMaximum)
      : defaultMaxSessionSkipCount;
    const fastForwardCompleted = fastForwardInfo?.hasCompleted === true ||
      (fastForwardTargetTime !== undefined && currentTime >= fastForwardTargetTime);
    return {
      currentTime,
      effectiveConfig,
      fastForwardTargetTime,
      fastForwardCompleted,
      sessionSkipCount,
      maxSessionSkipCount,
      enabled: effectiveConfig.enabled === true && !fastForwardCompleted && sessionSkipCount < maxSessionSkipCount,
    };
  }

  private scheduleTimeSkippingInfo(
    currentTime: number,
    config: TimeSkippingConfigMessage,
    sessionSkipCount: number,
    fastForwardTargetTime: number | undefined,
    fastForwardCompleted: boolean,
    defaultMaxSessionSkipCount = DEFAULT_MAX_SESSION_SKIP_COUNT,
  ): TimeSkippingInfoMessage {
    const configuredMaximum = Number(config.maxSessionSkipCount ?? 0);
    const maxSessionSkipCount = Number.isFinite(configuredMaximum) && configuredMaximum > 0
      ? Math.trunc(configuredMaximum)
      : defaultMaxSessionSkipCount;
    const effectiveConfig: TimeSkippingConfigMessage = {
      ...config,
      enabled: config.enabled === true && !fastForwardCompleted && sessionSkipCount < maxSessionSkipCount,
      disablePropagation: config.disablePropagation === true,
      // Keep 0 as the dynamic default marker in persisted state; responses resolve it below.
      maxSessionSkipCount: Number.isFinite(configuredMaximum) ? Math.max(0, Math.trunc(configuredMaximum)) : 0,
    };
    const fastForwardConfig = config.fastForwardConfig;
    const fastForwardInfo = fastForwardConfig && fastForwardTargetTime !== undefined
      ? {
          fastForwardDuration: fastForwardConfig.duration ?? null,
          fastForwardId: String(fastForwardConfig.id ?? ''),
          targetTime: timestamp(fastForwardTargetTime),
          hasCompleted: fastForwardCompleted,
        }
      : undefined;
    return {
      currentTime: timestamp(currentTime),
      effectiveConfig,
      currentSessionSkipCount: sessionSkipCount,
      ...(fastForwardInfo ? { fastForwardInfo } : {}),
    };
  }

  private scheduleActionDeadline(
    scheduledActionTime: number,
    wallClockNow: number,
    scheduleTimeNow: number,
    timeSkipping: ScheduleTimeSkippingState | undefined,
  ): number {
    if (!timeSkipping) return scheduledActionTime;
    if (timeSkipping.enabled) return wallClockNow;
    return wallClockNow + Math.max(0, scheduledActionTime - scheduleTimeNow);
  }

  private async scheduleInfoAsync(
    record: ScheduleRecord,
    schedule: ScheduleMessage,
    namespaceName: string,
    refreshRunningWorkflows = true,
  ): Promise<ScheduleInfoMessage> {
    const info = decodeMessage<ScheduleInfoMessage>(temporal.api.schedule.v1.ScheduleInfo, record.infoData);
    const running = refreshRunningWorkflows
      ? (await mapInBatches(info.runningWorkflows ?? [], scheduleListEntryReadConcurrency, async entry => {
        const execution = scheduleExecutionKey(entry);
        let workflow = await this.deps.store.getWorkflow({ namespaceId: record.namespaceId, ...execution });
        if (workflow?.status === 'continued-as-new') {
          const current = await this.deps.store.getCurrentWorkflow(record.namespaceId, execution.workflowId);
          if (current && isOpenWorkflow(current.status)) workflow = current;
        }
        return workflow && isOpenWorkflow(workflow.status)
          ? [{ workflowId: workflow.workflowId, runId: workflow.runId }]
          : [];
      })).flat()
      : info.runningWorkflows ?? [];
    const statusValues: Record<WorkflowStatus, number> = {
      running: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING,
      completed: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED,
      failed: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED,
      canceled: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED,
      terminated: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
      'continued-as-new': ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
      'timed-out': ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
      paused: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_PAUSED,
    };
    const recentActions = await mapInBatches(info.recentActions ?? [], scheduleListEntryReadConcurrency, async action => {
      const execution = action.startWorkflowResult;
      if (!execution?.workflowId || !execution?.runId) return action;
      const workflow = await this.deps.store.getWorkflow({ namespaceId: record.namespaceId, workflowId: execution.workflowId, runId: execution.runId });
      return workflow ? { ...action, startWorkflowStatus: statusValues[workflow.status] } : action;
    });
    const now = Date.now();
    const defaultMaxSessionSkipCount = this.deps.config
      .workflowTimeSkippingMaxSessionSkipCountForNamespace(namespaceName);
    const timeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
    const scheduleTimeNow = timeSkipping?.currentTime ?? now;
    let futureActionTimes: number[] = [];
    if (schedule.spec) {
      const remainingActions = Math.max(0, Math.trunc(Number(schedule.state?.remainingActions ?? 0)));
      const futureActionLimit = schedule.state?.limitedActions ? Math.min(10, remainingActions) : 10;
      try {
        futureActionTimes = this.scheduleFutureTimes(
          schedule.spec,
          record.nextScheduledTime,
          record.nextScheduledActionTime,
          scheduleTimeNow,
          futureActionLimit,
          `${record.namespaceId}-${record.scheduleId}`,
        );
      } catch (error) {
        if (!(error instanceof ScheduleComputeLimitError)) throw error;
        info.invalidScheduleError = error.message;
      }
    }
    const timeSkippingInfo = timeSkipping
      ? this.scheduleTimeSkippingInfo(
          scheduleTimeNow,
          timeSkipping.effectiveConfig,
          timeSkipping.sessionSkipCount,
          timeSkipping.fastForwardTargetTime,
          timeSkipping.fastForwardCompleted,
          defaultMaxSessionSkipCount,
        )
      : undefined;
    if (timeSkipping && timeSkippingInfo) {
      timeSkippingInfo.effectiveConfig = {
        ...(timeSkippingInfo.effectiveConfig ?? {}),
        maxSessionSkipCount: timeSkipping.maxSessionSkipCount,
      };
    }
    return {
      ...info,
      ...(timeSkippingInfo ? { timeSkippingInfo } : {}),
      actionCount: record.actionCount,
      runningWorkflows: running,
      recentActions,
      futureActionTimes: futureActionTimes.map(value => timestamp(value)),
      createTime: info.createTime ?? timestamp(record.createdAt),
      updateTime: info.updateTime ?? timestamp(record.updatedAt),
      stateSizeBytes: record.scheduleData.length + record.infoData.length + Buffer.byteLength(record.manualActionsData),
    };
  }

  private scheduleComputeBudget(): ScheduleComputeBudget {
    return createScheduleComputeBudget(
      this.deps.config.scheduleSpecMaxIterations(),
    );
  }

  nextScheduleTime(spec: ScheduleSpecMessage | null | undefined, after: number): number | undefined {
    return computeNextScheduleTime(spec, after, this.scheduleComputeBudget());
  }

  private matchingScheduleTimes(
    spec: ScheduleSpecMessage | null | undefined,
    start: number,
    end: number,
    limit = 10_000,
  ): number[] {
    if (start > end) return [];
    return computeMatchingScheduleTimes(spec, start, end, limit, this.scheduleComputeBudget());
  }

  private async scheduleListEntryAsync(
    record: ScheduleRecord,
    namespace: NamespaceRecord,
  ): Promise<Record<string, unknown>> {
    const schedule = decodeMessage<ScheduleMessage>(temporal.api.schedule.v1.Schedule, record.scheduleData);
    const info = await this.scheduleInfoAsync(record, schedule, namespace.name, false);
    return {
      scheduleId: record.scheduleId,
      memo: decodeMessage(temporal.api.common.v1.Memo, record.memoData),
      searchAttributes: remapSearchAttributePayloads(
        decodeMessage(temporal.api.common.v1.SearchAttributes, record.searchAttributesData),
        namespace?.customSearchAttributeAliases,
        'to-alias',
      ),
      info: {
        spec: schedule.spec,
        workflowType: schedule.action?.startWorkflow?.workflowType,
        notes: schedule.state?.notes ?? '',
        paused: Boolean(schedule.state?.paused),
        recentActions: info.recentActions,
        futureActionTimes: info.futureActionTimes,
        stateSizeBytes: info.stateSizeBytes,
      },
    };
  }

  private async parseScheduleQuery(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<ScheduleVisibilityQuery> {
    const [customSearchAttributeTypes, namespace] = await Promise.all([
      this.deps.store.listCustomSearchAttributes(namespaceId),
      this.deps.store.getNamespaceById(namespaceId),
    ]);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    const attributeTypes = searchAttributeTypesWithAliases(
      customSearchAttributeTypes,
      namespace.customSearchAttributeAliases,
    );
    const scheduleSystemAttributeTypes = {
      ScheduleId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      TemporalSchedulePaused: indexedValueType.INDEXED_VALUE_TYPE_BOOL,
    };
    try {
      const orderByIndex = visibilityOrderByIndex(query);
      const filterQuery = orderByIndex === undefined ? query : query.slice(0, orderByIndex).trim();
      const visibilityQuery = parseVisibilityQueryExpression(
        filterQuery,
        attributeTypes,
        scheduleSystemAttributeTypes,
        queryTime,
      );
      const orderBy = orderByIndex === undefined ? undefined : parseVisibilityOrderBy(
        query.slice(orderByIndex).replace(/^ORDER\s+BY\s+/i, ''),
        attributeTypes,
        scheduleSystemAttributeTypes,
      );
      const remapped = remapVisibilityFilterAliases({
        ...(visibilityQuery ? { visibilityQuery } : {}),
        ...(orderBy ? { orderBy } : {}),
      }, namespace.customSearchAttributeAliases, 'to-field');
      return {
        ...(remapped.visibilityQuery ? { visibilityQuery: remapped.visibilityQuery } : {}),
        ...(remapped.orderBy ? { orderBy: remapped.orderBy } : {}),
        customSearchAttributeTypes,
      };
    } catch (error) {
      if (error instanceof VisibilityQueryError) throw new RpcError(status.INVALID_ARGUMENT, error.message);
      throw error;
    }
  }

  private parseSchedulePageToken(
    tokenValue: unknown,
    query: string,
  ): { offset: number; afterScheduleId?: string; queryTime: number } {
    const tokenBytes = tokenValue instanceof Uint8Array ? tokenValue : undefined;
    if (!tokenBytes?.byteLength) return { offset: 0, queryTime: Date.now() };
    const token = Buffer.from(tokenBytes).toString('utf8');
    if (/^\d+$/.test(token)) {
      const offset = Number(token);
      if (Number.isSafeInteger(offset)) return { offset, queryTime: Date.now() };
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(token) as unknown;
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, 'Schedule page token is invalid');
    }
    const value = parsed as Record<string, unknown>;
    if (!value || value.query !== query) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Schedule page token does not match this query');
    }
    if (value.v === 2 && typeof value.afterScheduleId === 'string' && value.afterScheduleId) {
      return { offset: 0, afterScheduleId: value.afterScheduleId, queryTime: Date.now() };
    }
    const hasOffset = Number.isSafeInteger(value.offset) && Number(value.offset) >= 0;
    const hasAfterScheduleId = typeof value.afterScheduleId === 'string' && Boolean(value.afterScheduleId);
    if (value.v !== 3 || !Number.isSafeInteger(value.queryTime) || (!hasOffset && !hasAfterScheduleId) ||
      (hasOffset && hasAfterScheduleId)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Schedule page token does not match this query');
    }
    return {
      offset: hasOffset ? Number(value.offset) : 0,
      ...(hasAfterScheduleId ? { afterScheduleId: value.afterScheduleId as string } : {}),
      queryTime: Number(value.queryTime),
    };
  }

  private encodeSchedulePageToken(
    cursor: { offset?: number; afterScheduleId?: string; queryTime: number },
    query: string,
  ): Uint8Array {
    return Buffer.from(JSON.stringify({ v: 3, ...cursor, query }));
  }

  private scheduleQueryCandidates(query: ScheduleVisibilityQuery): { scheduleId?: string; paused?: boolean } {
    const candidates: { scheduleId?: string; paused?: boolean } = {};
    const collect = (expression: VisibilityQueryExpression): void => {
      if (expression.kind === 'and') {
        collect(expression.left);
        collect(expression.right);
        return;
      }
      if (expression.kind !== 'predicate' || expression.values.length !== 1 ||
        !['=', 'IN'].includes(expression.operator)) return;
      const value = expression.values[0];
      if (expression.attributeName === 'ScheduleId' &&
        !Object.hasOwn(query.customSearchAttributeTypes, expression.attributeName) && typeof value === 'string') {
        candidates.scheduleId ??= value;
      } else if (expression.attributeName === 'TemporalSchedulePaused' &&
        !Object.hasOwn(query.customSearchAttributeTypes, expression.attributeName) && typeof value === 'boolean') {
        candidates.paused ??= value;
      }
    };
    if (query.visibilityQuery) collect(query.visibilityQuery);
    return candidates;
  }

  private scheduleQueryIsSinglePausedPredicate(query: ScheduleVisibilityQuery): boolean {
    const expression = query.visibilityQuery;
    return expression?.kind === 'predicate' &&
      expression.attributeName === 'TemporalSchedulePaused' &&
      !Object.hasOwn(query.customSearchAttributeTypes, expression.attributeName) &&
      expression.operator === '=' && typeof expression.values[0] === 'boolean';
  }

  private async listScheduleQueryRecords(
    namespaceId: string,
    pageSize: number,
    afterScheduleId: string | undefined,
    candidates: { scheduleId?: string; paused?: boolean },
  ): Promise<ScheduleRecord[]> {
    if (this.chasmCoordinator) {
      return this.chasmCoordinator.list({
        namespaceId,
        pageSize,
        ...(candidates.paused === undefined ? {} : { paused: candidates.paused }),
        ...(afterScheduleId === undefined ? {} : { afterScheduleId }),
      });
    }
    if (candidates.paused !== undefined) {
      return this.deps.store.listSchedulesByPausedAfter(namespaceId, candidates.paused, pageSize, afterScheduleId);
    }
    return this.deps.store.listSchedulesAfter(namespaceId, pageSize, afterScheduleId);
  }

  private async scheduleQueryRecordsPage(
    namespaceId: string,
    query: ScheduleVisibilityQuery,
    candidates: { scheduleId?: string; paused?: boolean },
    offset: number,
    pageSize: number,
  ): Promise<{ records: ScheduleRecord[]; hasMore: boolean }> {
    const pageEnd = Math.min(offset + pageSize, Number.MAX_SAFE_INTEGER);
    const retainLimit = Math.min(pageEnd + 1, Number.MAX_SAFE_INTEGER);
    const orderBy = query.orderBy ?? [];
    const compare = (left: ScheduleOrderCandidate, right: ScheduleOrderCandidate): number =>
      compareScheduleOrderCandidates(left, right, orderBy);
    const retained: ScheduleOrderCandidate[] = [];
    const retain = (record: ScheduleRecord): void => {
      const candidate = this.scheduleOrderCandidate(record, query);
      if (candidate) retainScheduleOrderCandidate(retained, candidate, retainLimit, compare);
    };
    if (candidates.scheduleId !== undefined) {
      const record = this.chasmCoordinator
        ? await this.chasmCoordinator.get(namespaceId, candidates.scheduleId)
        : await this.deps.store.getSchedule(namespaceId, candidates.scheduleId);
      if (record) retain(record);
    } else {
      let afterScheduleId: string | undefined;
      const batchSize = 500;
      while (true) {
        const batch = await this.listScheduleQueryRecords(namespaceId, batchSize, afterScheduleId, candidates);
        if (batch.length === 0) break;
        for (const record of batch) {
          afterScheduleId = record.scheduleId;
          retain(record);
        }
        if (batch.length < batchSize) break;
      }
    }
    retained.sort(compare);
    return {
      records: retained.slice(offset, pageEnd).map(candidate => candidate.record),
      hasMore: retained.length > pageEnd,
    };
  }

  private scheduleOrderCandidate(
    record: ScheduleRecord,
    query: ScheduleVisibilityQuery,
  ): ScheduleOrderCandidate | undefined {
    const searchAttributes = this.scheduleVisibilitySearchAttributes(record, query.customSearchAttributeTypes);
    if (query.visibilityQuery && !this.scheduleVisibilityExpressionMatches(
      record, query, searchAttributes, query.visibilityQuery,
    )) return undefined;
    const valuesByAttribute = new Map<string, string | number | boolean | undefined>();
    const values = (query.orderBy ?? []).map(order => {
      if (!valuesByAttribute.has(order.attributeName)) {
        valuesByAttribute.set(order.attributeName,
          this.scheduleVisibilityValues(record, query, searchAttributes, order.attributeName)[0]);
      }
      return valuesByAttribute.get(order.attributeName);
    });
    return { record, values };
  }

  private scheduleVisibilityMatches(record: ScheduleRecord, query: ScheduleVisibilityQuery): boolean {
    if (!query.visibilityQuery) return true;
    const searchAttributes = this.scheduleVisibilitySearchAttributes(record, query.customSearchAttributeTypes);
    return this.scheduleVisibilityExpressionMatches(record, query, searchAttributes, query.visibilityQuery);
  }

  private scheduleVisibilityExpressionMatches(
    record: ScheduleRecord,
    query: ScheduleVisibilityQuery,
    searchAttributes: Record<string, Array<string | number | boolean>>,
    expression: VisibilityQueryExpression,
  ): boolean {
    if (expression.kind === 'and') {
      return this.scheduleVisibilityExpressionMatches(record, query, searchAttributes, expression.left) &&
        this.scheduleVisibilityExpressionMatches(record, query, searchAttributes, expression.right);
    }
    if (expression.kind === 'or') {
      return this.scheduleVisibilityExpressionMatches(record, query, searchAttributes, expression.left) ||
        this.scheduleVisibilityExpressionMatches(record, query, searchAttributes, expression.right);
    }
    if (expression.kind === 'not') {
      return this.scheduleVisibilityExpressionMatches(record, query, searchAttributes, negateVisibilityQueryExpression(expression.expression));
    }
    if (expression.kind !== 'predicate') return false;
    const actual = this.scheduleVisibilityValues(record, query, searchAttributes, expression.attributeName);
    const { operator, values } = expression;
    if (operator === 'IS NULL') return actual.length === 0;
    if (operator === 'IS NOT NULL') return actual.length > 0;
    if (actual.length === 0) return isVisibilityMembershipType(expression.attributeType) &&
      (operator === '!=' || operator === 'NOT IN' || operator === 'NOT STARTS_WITH');
    if (expression.attributeType === temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_TEXT) {
      const actualTokens = actual.flatMap(value => typeof value === 'string' ? tokenizeText(value) : []);
      const queryTokens = values.flatMap(value => tokenizeText(String(value)));
      const matches = actualTokens.some(value => queryTokens.includes(value));
      return operator === '!=' ? !matches : matches;
    }
    const compare = (left: string | number | boolean, right: string | number | boolean): number => {
      if (typeof left === 'number' && typeof right === 'number') return left - right;
      if (typeof left === 'boolean' && typeof right === 'boolean') return Number(left) - Number(right);
      return compareStringsOrdinal(String(left), String(right));
    };
    const matches = (actualValue: string | number | boolean): boolean => {
      if (operator === '=' || operator === 'IN') return values.some(value => compare(actualValue, value) === 0);
      if (operator === '!=' || operator === 'NOT IN') return values.every(value => compare(actualValue, value) !== 0);
      if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
        const startsWith = String(actualValue).startsWith(String(values[0] ?? ''));
        return operator === 'STARTS_WITH' ? startsWith : !startsWith;
      }
      if (operator === 'BETWEEN') return compare(actualValue, values[0]!) >= 0 && compare(actualValue, values[1]!) <= 0;
      const comparison = compare(actualValue, values[0]!);
      if (operator === '>') return comparison > 0;
      if (operator === '>=') return comparison >= 0;
      if (operator === '<') return comparison < 0;
      if (operator === '<=') return comparison <= 0;
      return false;
    };
    const isNegative = operator === '!=' || operator === 'NOT IN' || operator === 'NOT STARTS_WITH';
    return isNegative ? actual.every(matches) : actual.some(matches);
  }

  private scheduleVisibilityValues(
    record: ScheduleRecord,
    query: ScheduleVisibilityQuery,
    searchAttributes: Record<string, Array<string | number | boolean>>,
    attributeName: string,
  ): Array<string | number | boolean> {
    if (Object.hasOwn(query.customSearchAttributeTypes, attributeName)) return searchAttributes[attributeName] ?? [];
    if (attributeName === 'ScheduleId') return [record.scheduleId];
    if (attributeName === 'TemporalSchedulePaused') {
      const schedule = decodeMessage<ScheduleMessage>(temporal.api.schedule.v1.Schedule, record.scheduleData);
      return [Boolean(schedule.state?.paused)];
    }
    return [];
  }

  private scheduleVisibilitySearchAttributes(
    record: ScheduleRecord,
    customSearchAttributeTypes: Record<string, number>,
  ): Record<string, Array<string | number | boolean>> {
    const searchAttributes = decodeMessage<SearchAttributesMessage>(
      temporal.api.common.v1.SearchAttributes,
      record.searchAttributesData,
    );
    const indexedFields = searchAttributes.indexedFields;
    const result: Record<string, Array<string | number | boolean>> = {};
    if (!indexedFields || typeof indexedFields !== 'object' || Array.isArray(indexedFields)) return result;
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    for (const [name, type] of Object.entries(customSearchAttributeTypes)) {
      const payload = indexedFields[name];
      if (!payload || !(payload.data instanceof Uint8Array) || payload.data.byteLength === 0) continue;
      const metadata: unknown = payload.metadata;
      const rawEncoding: unknown = metadata instanceof Map
        ? metadata.get('encoding')
        : payload.metadata?.encoding;
      const encoding = rawEncoding instanceof Uint8Array ? Buffer.from(rawEncoding).toString('utf8') : String(rawEncoding ?? '');
      const serialized = Buffer.from(payload.data).toString('utf8');
      let decoded: unknown;
      try {
        if (encoding === 'json/plain') decoded = JSON.parse(serialized) as unknown;
        else if (encoding === 'binary/plain') decoded = serialized;
        else continue;
      } catch {
        continue;
      }
      if (decoded === null) continue;
      if (type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST) {
        if (Array.isArray(decoded) && decoded.every((value): value is string => typeof value === 'string')) {
          result[name] = decoded;
        }
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD ||
        type === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
        if (typeof decoded === 'string') result[name] = [decoded];
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_BOOL) {
        if (typeof decoded === 'boolean') result[name] = [decoded];
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_INT ||
        type === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE) {
        if (typeof decoded === 'number' && Number.isFinite(decoded) &&
          (type !== indexedValueType.INDEXED_VALUE_TYPE_INT || Number.isInteger(decoded))) result[name] = [decoded];
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) {
        const milliseconds = typeof decoded === 'string' ? parseDateTimeString(decoded)
          : typeof decoded === 'number' ? decoded / 1_000_000 : Number.NaN;
        if (Number.isFinite(milliseconds)) result[name] = [milliseconds];
      }
    }
    return result;
  }

  private async startScheduledWorkflow(
    record: ScheduleRecord,
    schedule: ScheduleMessage,
    scheduledTime: number,
    requestSuffix: string,
    info: ScheduleInfoMessage,
    actualScheduledTime: number,
    manual: boolean,
    overlapPolicy: number,
  ): Promise<string> {
    const action = schedule.action?.startWorkflow;
    if (!action) throw new RpcError(status.INVALID_ARGUMENT, 'Schedule startWorkflow action is missing');
    if (!manual && schedule.state?.limitedActions && Number(schedule.state.remainingActions ?? 0) <= 0) {
      throw new RpcError(status.FAILED_PRECONDITION, `Schedule ${record.scheduleId} has no remaining actions`);
    }
    const nominalScheduledTime = Math.floor(scheduledTime / 1000) * 1000;
    const workflowId = schedule.policies?.keepOriginalWorkflowId
      ? String(action.workflowId)
      : `${action.workflowId}-${scheduleTimestampSuffix(nominalScheduledTime)}`;
    requiredWorkflowType(action.workflowType, 'schedule.action.startWorkflow.workflowType');
    required(action.taskQueue?.name, 'schedule.action.startWorkflow.taskQueue.name');
    const namespace = await this.deps.store.getNamespaceById(record.namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${record.namespaceId} was not found`);
    this.rememberNamespaceName(namespace.id, namespace.name);
    const searchAttributes = decodeMessage<SearchAttributesMessage>(
      temporal.api.common.v1.SearchAttributes,
      encodeMessage(temporal.api.common.v1.SearchAttributes, action.searchAttributes ?? {}),
    );
    const indexedFields = { ...(searchAttributes.indexedFields ?? {}) };
    // Indexed fields hold Payload messages; encoded Payload bytes would be serialized as an empty Payload.
    const payload = (value: unknown): PayloadMessage => ({
      metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from(JSON.stringify(value)),
    });
    indexedFields.TemporalScheduledStartTime = payload(new Date(nominalScheduledTime).toISOString().replace('.000Z', 'Z'));
    indexedFields.TemporalScheduledById = payload(record.scheduleId);
    const now = Date.now();
    const defaultMaxSessionSkipCount = this.deps.config
      .workflowTimeSkippingMaxSessionSkipCountForNamespace(namespace.name);
    const scheduleTimeSkipping = this.scheduleTimeSkippingState(info, now, defaultMaxSessionSkipCount);
    const actionTimeSkippingConfig = action.timeSkippingConfig ?? undefined;
    const scheduleFastForwardConfig = scheduleTimeSkipping?.effectiveConfig.fastForwardConfig;
    const propagateScheduleFastForward = scheduleTimeSkipping?.enabled === true &&
      scheduleTimeSkipping.effectiveConfig.disablePropagation !== true &&
      scheduleFastForwardConfig?.enableFastForwardPropagation === true &&
      !scheduleTimeSkipping.fastForwardCompleted &&
      scheduleTimeSkipping.fastForwardTargetTime !== undefined;
    const inheritedFastForwardConfig = propagateScheduleFastForward
      ? {
          ...scheduleFastForwardConfig,
          duration: durationSeconds(Math.max(0,
            scheduleTimeSkipping.fastForwardTargetTime! - scheduleTimeSkipping.currentTime)),
        }
      : undefined;
    const inheritedTimeSkippingConfig = scheduleTimeSkipping?.enabled === true &&
      scheduleTimeSkipping.effectiveConfig.disablePropagation !== true
      ? {
          enabled: true,
          disablePropagation: false,
          ...(inheritedFastForwardConfig ? { fastForwardConfig: inheritedFastForwardConfig } : {}),
        }
      : undefined;
    let timeSkippingConfig: TimeSkippingConfigMessage | undefined = actionTimeSkippingConfig ?? inheritedTimeSkippingConfig;
    // inheritedFastForwardConfig is set exactly when the schedule's fast-forward propagates.
    if (inheritedFastForwardConfig && timeSkippingConfig?.enabled === true && !actionTimeSkippingConfig?.fastForwardConfig) {
      timeSkippingConfig = { ...timeSkippingConfig, fastForwardConfig: inheritedFastForwardConfig };
    }
    const propagateScheduleTime = scheduleTimeSkipping?.enabled === true &&
      scheduleTimeSkipping.effectiveConfig.disablePropagation !== true &&
      timeSkippingConfig?.enabled === true;
    const timeSkippingStatePropagation = propagateScheduleTime && scheduleTimeSkipping.currentTime > now
      ? { initialSkippedDuration: durationSeconds(scheduleTimeSkipping.currentTime - now) }
      : undefined;
    const requestId = `schedule/${record.scheduleId}/${requestSuffix}`;
    const existing = await this.deps.store.getWorkflowByStartRequest(record.namespaceId, workflowId, requestId);
    const outcomeState = decodeManualScheduleActions(record.manualActionsData);
    const allowAll = overlapPolicy === ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL;
    const lastCompletionResult = allowAll ? undefined : decodeScheduleOutcomeMessage<PayloadsMessage>(
      temporal.api.common.v1.Payloads, outcomeState.lastCompletionResult,
    );
    const continuedFailure = allowAll ? undefined : decodeScheduleOutcomeMessage<FailureMessage>(
      temporal.api.failure.v1.Failure, outcomeState.continuedFailure,
    );
    const response = existing ?? await this.deps.startWorkflowExecutionFromProcessor({
      namespace: namespace.name,
      workflowId,
      workflowType: action.workflowType,
      taskQueue: action.taskQueue,
      input: action.input,
      workflowExecutionTimeout: action.workflowExecutionTimeout,
      workflowRunTimeout: action.workflowRunTimeout,
      workflowTaskTimeout: action.workflowTaskTimeout,
      workflowIdReusePolicy: manual
        ? temporal.api.enums.v1.WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
        : action.workflowIdReusePolicy,
      retryPolicy: action.retryPolicy,
      memo: action.memo,
      searchAttributes: { ...searchAttributes, indexedFields },
      ...(lastCompletionResult !== undefined ? { lastCompletionResult } : {}),
      ...(continuedFailure !== undefined ? { continuedFailure } : {}),
      timeSkippingConfig,
      timeSkippingStatePropagation,
      header: action.header,
      identity: 'temporal-schedule',
      requestId,
    }).catch(async (error: unknown) => {
      // Another History host may have made this same start just before.
      if (!isPermanentStartError(error)) throw error;
      const started = await this.deps.store.getWorkflowByStartRequest(record.namespaceId, workflowId, requestId);
      if (!started) throw error;
      return started;
    });
    // StartWorkflowExecution answers with a StartWorkflowExecutionResponse.
    const runId = String((response as { runId?: unknown }).runId);
    const alreadyRecorded = (info.recentActions ?? []).some(actionResult =>
      actionResult.startWorkflowResult?.workflowId === workflowId && actionResult.startWorkflowResult?.runId === runId,
    );
    if (alreadyRecorded) return runId;
    const result = {
      scheduleTime: timestamp(actualScheduledTime),
      actualTime: timestamp(),
      startWorkflowResult: { workflowId, runId },
      startWorkflowStatus: ExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING,
    };
    info.actionCount = Number(info.actionCount ?? record.actionCount) + 1;
    info.recentActions = [...(info.recentActions ?? []), result].slice(-10);
    info.runningWorkflows = [...(info.runningWorkflows ?? []).filter(execution =>
      execution.workflowId !== workflowId || execution.runId !== runId,
    ), { workflowId, runId }];
    record.actionCount = Number(record.actionCount) + 1;
    if (!manual && schedule.state?.limitedActions) {
      schedule.state.remainingActions = Math.max(0, Number(schedule.state.remainingActions ?? 0) - 1);
    }
    return runId;
  }
}
