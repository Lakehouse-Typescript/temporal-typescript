import type { google, temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type { NamespaceRecord, WorkflowRecord } from '../../domain.js';
import type { NativeAsyncEventStore } from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  EventType,
  historyEvent,
  timestamp,
} from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import type { OutgoingRequest, ProtoMessage } from '../../transport/proto-types.js';
import type { ExecutionLookupRequest } from '../workflows/execution-lookup.js';
import {
  durationSeconds,
  isOpenWorkflow,
  required,
  timestampMilliseconds,
  validateNonNegativeProtobufDuration,
  validateProtobufTimestamp,
  validateTimestampMilliseconds,
  workflowKey,
} from '../workflow-service-helpers.js';
import { CHASM_TASK_WORKER_LEASE_MS } from '../../chasm/worker.js';
import { monotonicNow, waitForTimeout } from '../../timers.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../workflow-task-completion-pagination.js';
import { workflowHistoryShardId } from '../history-shards.js';

/** Skips allowed per time-skipping session when the configuration leaves `maxSessionSkipCount` unset (0). */
export const DEFAULT_MAX_SESSION_SKIP_COUNT = 100;
const namespaceNameCacheMaxSize = 10_000;

type TimeSkippingConfig = Temporal.api.common.v1.ITimeSkippingConfig;
/** A TimeSkippingConfig this module builds: its durations may carry plain-number seconds. */
type TimeSkippingConfigMessage = ProtoMessage<TimeSkippingConfig>;
/** A fast-forward's progress as this module reports it; an unset duration may be explicitly undefined. */
type FastForwardInfo = OutgoingRequest<ProtoMessage<Temporal.api.common.v1.ITimeSkippingFastForwardInfo>>;

/** A workflow's time-skipping state as derived from its History by `workflowTimeSkippingState`. */
export interface WorkflowTimeSkippingState {
  config: TimeSkippingConfig | null | undefined;
  configEventId: number;
  configEventTime: number;
  fastForwardInfo: FastForwardInfo | undefined;
  fastForwardTargetTime: number | undefined;
  fastForwardCompleted: boolean;
  sessionSkipCount: number;
  maxSessionSkipCount: number;
}

/** True while a run is waiting out its start delay / first workflow task backoff. */
export function workflowAwaitingFirstTaskBackoff(record: WorkflowRecord): boolean {
  return record.status === 'running' && record.executionTime !== undefined &&
    record.executionTime > record.startTime && record.nextEventId === 3 &&
    record.transientWorkflowTask === undefined;
}

/** True once a run has progressed far enough that its timeouts may be skipped over. */
export function workflowCanSkipTimeouts(record: WorkflowRecord): boolean {
  return record.status === 'running' && (record.transientWorkflowTask !== undefined ||
    record.nextEventId > 2 && !workflowAwaitingFirstTaskBackoff(record));
}

/** Validates the shape of a TimeSkippingConfig (workflow start, options update, or schedule patch). */
export function validateTimeSkippingConfig(
  value: unknown,
  fieldPath: string,
  baseTime?: number,
): TimeSkippingConfig | undefined {
  if (value == null) return undefined;
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${fieldPath} must be an object`);
  }
  // Not yet known to be a TimeSkippingConfig (a request field): the checks below reject mistyped fields.
  const config = value as TimeSkippingConfig;
  if (config.enabled != null && typeof config.enabled !== 'boolean') {
    throw new RpcError(status.INVALID_ARGUMENT, `${fieldPath}.enabled must be a boolean`);
  }
  if (config.disablePropagation != null && typeof config.disablePropagation !== 'boolean') {
    throw new RpcError(status.INVALID_ARGUMENT, `${fieldPath}.disablePropagation must be a boolean`);
  }
  if (config.fastForwardConfig != null) {
    const fastForward = config.fastForwardConfig;
    required(fastForward.id, `${fieldPath}.fastForwardConfig.id`);
    if (fastForward.enableFastForwardPropagation != null && typeof fastForward.enableFastForwardPropagation !== 'boolean') {
      throw new RpcError(status.INVALID_ARGUMENT,
        `${fieldPath}.fastForwardConfig.enableFastForwardPropagation must be a boolean`);
    }
    const durationValue = fastForward.duration;
    const duration = validateNonNegativeProtobufDuration(durationValue,
      `${fieldPath}.fastForwardConfig.duration`);
    const durationMs = duration ? durationMilliseconds(duration) : Number.NaN;
    if (!durationValue || !duration || !Number.isFinite(durationMs)) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `${fieldPath}.fastForwardConfig.duration must be non-negative`);
    }
    if (baseTime !== undefined) {
      validateTimestampMilliseconds(baseTime + durationMs,
        `${fieldPath}.fastForwardConfig targetTime`);
    }
  }
  if (config.maxSessionSkipCount != null &&
    (!Number.isInteger(Number(config.maxSessionSkipCount)) || Number(config.maxSessionSkipCount) < 0 ||
      Number(config.maxSessionSkipCount) > 2_147_483_647)) {
    throw new RpcError(status.INVALID_ARGUMENT,
      `${fieldPath}.maxSessionSkipCount must be a non-negative integer`);
  }
  return config;
}

/**
 * The time-skipping configuration and propagated state a successor run (retry, cron, continue-as-new,
 * or child when `sameExecutionChain` is false) starts with.
 */
export function workflowTimeSkippingStartState(
  record: WorkflowRecord,
  history: Uint8Array[],
  sameExecutionChain: boolean,
): {
  startedAt: number;
  timeSkippingConfig?: TimeSkippingConfigMessage;
  timeSkippingStatePropagation?: ProtoMessage<Temporal.api.common.v1.ITimeSkippingStatePropagation>;
} {
  const now = Date.now();
  const latestEventTime = history.length > 0
    ? timestampMilliseconds(decodeHistoryEvent(history[history.length - 1]!).eventTime)
    : record.startTime;
  const startedAt = Math.max(now, record.startTime, latestEventTime);
  const state = workflowTimeSkippingState(record, history);
  let config: TimeSkippingConfigMessage | null | undefined = state.config;
  if (!sameExecutionChain) {
    if (config?.enabled !== true || config.disablePropagation === true) config = undefined;
    else {
      const fastForward = config.fastForwardConfig;
      const propagateFastForward = fastForward?.enableFastForwardPropagation === true &&
        !state.fastForwardCompleted && state.fastForwardTargetTime !== undefined;
      config = { ...config, disablePropagation: false };
      if (propagateFastForward) {
        config.fastForwardConfig = {
          ...fastForward,
          duration: durationSeconds(Math.max(0, state.fastForwardTargetTime! - startedAt)),
        };
      } else {
        delete config.fastForwardConfig;
      }
    }
  }
  const propagation: ProtoMessage<Temporal.api.common.v1.ITimeSkippingStatePropagation> = {
    ...(startedAt > now ? { initialSkippedDuration: durationSeconds(startedAt - now) } : {}),
    ...(sameExecutionChain && state.fastForwardTargetTime !== undefined
      ? { fastForwardTargetTime: timestamp(state.fastForwardTargetTime) } : {}),
    ...(sameExecutionChain && state.config ? { initialSkipCount: state.sessionSkipCount } : {}),
  };
  const timeSkippingStatePropagation = Object.keys(propagation).length > 0 ? propagation : undefined;
  return {
    startedAt,
    ...(config ? { timeSkippingConfig: config } : {}),
    ...(timeSkippingStatePropagation ? { timeSkippingStatePropagation } : {}),
  };
}

/**
 * Derives a workflow's time-skipping state from its History: the effective configuration, the
 * fast-forward target, how many skips the session has made and whether the fast-forward completed.
 */
export function workflowTimeSkippingState(
  record: WorkflowRecord,
  history: Uint8Array[],
  defaultMaxSkipCount = DEFAULT_MAX_SESSION_SKIP_COUNT,
): WorkflowTimeSkippingState {
  let config: TimeSkippingConfig | null | undefined;
  let configEventId = 0;
  let configEventTime = record.startTime;
  let propagatedTargetTime: number | undefined;
  let propagatedSkipCount = 0;
  const transitions: Array<{
    eventId: number;
    previousEventTime: number;
    targetTime: number;
    disabledAfterFastForward: boolean | null | undefined;
  }> = [];
  let previousEventTime = 0;
  for (const data of history) {
    const event = decodeHistoryEvent(data);
    const eventType = event.eventType;
    const eventId = Number(event.eventId);
    const eventTime = timestampMilliseconds(event.eventTime);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
      const started = event.workflowExecutionStartedEventAttributes;
      if (started?.timeSkippingConfig) {
        config = started.timeSkippingConfig;
        configEventId = eventId;
        configEventTime = eventTime;
      }
      const propagation = started?.timeSkippingStatePropagation;
      if (propagation) {
        const targetTime = validateProtobufTimestamp(propagation.fastForwardTargetTime,
          'timeSkippingStatePropagation.fastForwardTargetTime');
        propagatedTargetTime = targetTime
          ? timestampMilliseconds(targetTime)
          : undefined;
        const initialSkipCount = Number(propagation.initialSkipCount ?? 0);
        propagatedSkipCount = Number.isFinite(initialSkipCount) ? Math.max(0, Math.trunc(initialSkipCount)) : 0;
      }
    } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) {
      const attributes = event.workflowExecutionOptionsUpdatedEventAttributes;
      if (attributes?.timeSkippingConfigUpdated) {
        config = attributes.timeSkippingConfig;
        configEventId = eventId;
        configEventTime = eventTime;
        propagatedTargetTime = undefined;
        propagatedSkipCount = 0;
      }
    }
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED) {
      const attributes = event.workflowExecutionTimeSkippingTransitionedEventAttributes;
      transitions.push({
        eventId,
        previousEventTime,
        targetTime: timestampMilliseconds(attributes?.targetTime),
        disabledAfterFastForward: attributes?.disabledAfterFastForward,
      });
    }
    previousEventTime = eventTime;
  }

  const fastForward = config?.fastForwardConfig;
  const fastForwardDuration = fastForward?.duration;
  const durationMs = durationMilliseconds(fastForwardDuration);
  const fastForwardTargetTime = propagatedTargetTime ?? (fastForward && Number.isFinite(durationMs)
    ? configEventTime + durationMs
    : undefined);
  let sessionSkipCount = propagatedSkipCount;
  let fastForwardCompleted = false;
  for (const transition of transitions) {
    if (transition.eventId > configEventId) {
      if (transition.targetTime > transition.previousEventTime) sessionSkipCount++;
      if (transition.disabledAfterFastForward && fastForwardTargetTime !== undefined &&
        transition.targetTime >= fastForwardTargetTime) fastForwardCompleted = true;
    }
  }

  const fastForwardInfo: FastForwardInfo | undefined = fastForward && fastForwardTargetTime !== undefined ? {
    fastForwardDuration,
    fastForwardId: String(fastForward.id ?? ''),
    targetTime: timestamp(fastForwardTargetTime),
    hasCompleted: fastForwardCompleted,
  } : undefined;
  // maxSessionSkipCount is a proto3 int32 without presence: an unset field arrives as 0, so 0 means the default.
  const configuredMax = Number(config?.maxSessionSkipCount ?? 0);
  return {
    config,
    configEventId,
    configEventTime,
    fastForwardInfo,
    fastForwardTargetTime,
    fastForwardCompleted,
    sessionSkipCount,
    maxSessionSkipCount: configuredMax > 0 ? configuredMax : defaultMaxSkipCount,
  };
}

/** The History-store operations the time-skipping subsystem uses. */
export type TimeSkippingStore = Pick<NativeAsyncEventStore,
  | 'advanceTestServiceTimeSkipping'
  | 'advanceWorkflowTimeSkippingTasks'
  | 'appendHistory'
  | 'getArchivedWorkflow'
  | 'getChasmTimeSkippingTarget'
  | 'getNamespaceById'
  | 'getTestServiceTimeSkippingState'
  | 'getWorkflow'
  | 'hasWorkflowInFlightTasks'
  | 'listHistory'
  | 'listTimeSkippingWorkflows'
  | 'nextTestServiceSleepTarget'
  | 'ownsHistoryShard'
  | 'removeTimeSkippingWorkflow'
>;

/** Everything `TimeSkippingService` needs from the rest of the History service. */
export interface TimeSkippingServiceDependencies {
  /** History store; the workflow service passes its observed store so append side effects still fire. */
  readonly store: TimeSkippingStore;
  /** Dynamic configuration gate for the workflow time-skipping APIs. */
  readonly config: Pick<WorkflowTaskCompletionPaginationConfigProvider,
    'workflowTimeSkippingEnabledForNamespace' | 'workflowTimeSkippingMaxSessionSkipCountForNamespace'>;
  /** Used to find the History shard of a time-skipping workflow that predates shard IDs on records. */
  readonly clusterRuntimeInfo: { readonly historyShardCount: number };
  /** How long PollWorkflowExecutionTimeSkipping waits before returning POLL_TIMEOUT. */
  readonly pollTimeoutMs: number;
  /** Whether this process runs the background processors (and may therefore drive due timers inline). */
  readonly runsBackgroundProcessors: boolean;
  /** CHASM task types whose pending timers can hold back the test-service clock. */
  chasmTaskTypeIds(): number[];
  resolveExecutionAsync(request: ExecutionLookupRequest): Promise<{ namespace: NamespaceRecord; record: WorkflowRecord }>;
  /** Runs one pass of the History background processors so timers made due by a skip fire promptly. */
  processDueTimers(): Promise<number>;
}

/**
 * Workflow time skipping and fast-forward: advancing a running workflow's virtual clock to its next
 * timer when it has no in-flight work, completing configured fast-forwards, advancing the test
 * service's shared clock when every time-skipping workflow is idle, and serving
 * PollWorkflowExecutionTimeSkipping. The time-skipping state itself is derived from History by the
 * pure functions in this module, which the rest of the History service also uses.
 *
 * Invariants:
 * - The virtual clock only moves forward, and only when the workflow has no in-flight tasks and the
 *   test service holds no time-skipping locks.
 * - Every skip is recorded as a WorkflowExecutionTimeSkippingTransitioned event; a session stops
 *   skipping once it reaches its configured maximum skip count.
 * - A fast-forward completes at most once: completion is recorded by a transition event with
 *   `disabledAfterFastForward`, and is not re-appended once History shows it completed.
 */
export class TimeSkippingService {
  private readonly namespaceNames = new Map<string, string>();

  constructor(private readonly deps: TimeSkippingServiceDependencies) {}

  /**
   * Advances every time-skipping workflow that has no in-flight work toward its next timer or
   * fast-forward target. A failure for one workflow is logged and does not stop the others.
   */
  async advanceDueWorkflows(): Promise<void> {
    for (const record of await this.deps.store.listTimeSkippingWorkflows()) {
      try {
        if (await this.deps.store.hasWorkflowInFlightTasks(
          workflowKey(record), Date.now(), workflowAwaitingFirstTaskBackoff(record),
        )) continue;
        const history = await this.workflowTimeSkippingHistory(record);
        const state = await this.workflowTimeSkippingState(record, history);
        await this.advanceWorkflowTimeSkippingExecution(record, state, history, false);
      } catch (error) {
        console.error(`Time skipping failed for ${record.namespaceId}/${record.workflowId}/${record.runId}`, error);
      }
    }
  }

  assertWorkflowTimeSkippingEnabled(namespaceName: string): void {
    if (!this.deps.config.workflowTimeSkippingEnabledForNamespace(namespaceName)) {
      throw new RpcError(status.PERMISSION_DENIED,
        `workflow time skipping is not enabled for namespace: ${namespaceName}`);
    }
  }

  assertWorkflowTimeSkippingConfigEnabled(namespaceName: string, value: TimeSkippingConfig | null | undefined): void {
    if (value && typeof value === 'object' && !Array.isArray(value) &&
      value.enabled === true) {
      this.assertWorkflowTimeSkippingEnabled(namespaceName);
    }
  }

  assertWorkflowOptionsTimeSkippingConfigEnabled(
    namespaceName: string,
    options: Pick<Temporal.api.workflow.v1.IWorkflowExecutionOptions, 'timeSkippingConfig'> | null | undefined,
    updateMask: google.protobuf.IFieldMask | null | undefined,
  ): void {
    const paths = Array.isArray(updateMask?.paths)
      ? updateMask.paths.map((path: unknown) => String(path).replaceAll('_', '').toLowerCase()) : [];
    if (paths.includes('timeskippingconfig')) {
      this.assertWorkflowTimeSkippingConfigEnabled(namespaceName, options?.timeSkippingConfig);
    }
  }

  async advanceWorkflowTimeSkippingExecution(
    record: WorkflowRecord,
    state: WorkflowTimeSkippingState,
    history: Uint8Array[],
    hasInFlightWork?: boolean,
  ): Promise<boolean> {
    const now = Date.now();
    const allowWorkflowStartBackoff = workflowAwaitingFirstTaskBackoff(record);
    const testServiceState = await this.deps.store.getTestServiceTimeSkippingState(now);
    if (testServiceState?.enabled && testServiceState.lockCount > 0) return false;
    const hasTasks = hasInFlightWork ?? await this.deps.store.hasWorkflowInFlightTasks(
      workflowKey(record), now, allowWorkflowStartBackoff,
    );
    if (record.status !== 'running' || state.config?.enabled !== true || state.fastForwardCompleted || hasTasks) return false;

    const latestEventTime = history.length > 0
      ? timestampMilliseconds(decodeHistoryEvent(history[history.length - 1]!).eventTime)
      : record.startTime;
    const virtualTime = Math.max(record.startTime, latestEventTime);
    const fastForwardTargetTime = state.fastForwardTargetTime;
    if (fastForwardTargetTime !== undefined && virtualTime >= fastForwardTargetTime) {
      await this.appendFastForwardCompletion(record, fastForwardTargetTime);
      return true;
    }
    if (state.sessionSkipCount >= state.maxSessionSkipCount) {
      await this.deps.store.removeTimeSkippingWorkflow(workflowKey(record));
      return false;
    }

    const sleepTarget = testServiceState?.enabled ? await this.deps.store.nextTestServiceSleepTarget() : undefined;
    const maxTime = Math.min(
      fastForwardTargetTime ?? Number.MAX_SAFE_INTEGER,
      sleepTarget ?? Number.MAX_SAFE_INTEGER,
    );
    const advanced = await this.deps.store.advanceWorkflowTimeSkippingTasks(
      workflowKey(record), maxTime, now, testServiceState?.enabled === true, allowWorkflowStartBackoff,
      workflowCanSkipTimeouts(record),
    );
    if (advanced.taskCount > 0 && advanced.targetTime !== undefined) {
      if (advanced.targetTime > virtualTime) {
        await this.appendTimeSkippingTransition(record, advanced.targetTime,
          fastForwardTargetTime !== undefined && advanced.targetTime >= fastForwardTargetTime);
      }
      return true;
    }
    if (fastForwardTargetTime !== undefined && fastForwardTargetTime <= maxTime) {
      await this.appendFastForwardCompletion(record, fastForwardTargetTime);
      return true;
    }
    return false;
  }

  async advanceTestServiceSleepTargetIfIdle(): Promise<void> {
    const now = Date.now();
    const clock = await this.deps.store.getTestServiceTimeSkippingState(now);
    if (!clock?.enabled || clock.lockCount > 0) return;
    const targetTime = await this.deps.store.nextTestServiceSleepTarget();
    if (targetTime === undefined || targetTime <= clock.currentTime) return;

    const records = await this.deps.store.listTimeSkippingWorkflows(false);
    for (const record of records) {
      const shardId = record.historyShardId ?? workflowHistoryShardId(
        record.namespaceId, record.workflowId, this.deps.clusterRuntimeInfo.historyShardCount,
      );
      if (!await this.deps.store.ownsHistoryShard(shardId)) continue;
      const allowWorkflowStartBackoff = workflowAwaitingFirstTaskBackoff(record);
      if (await this.deps.store.hasWorkflowInFlightTasks(workflowKey(record), now, allowWorkflowStartBackoff)) return;
      const history = await this.workflowTimeSkippingHistory(record);
      const state = await this.workflowTimeSkippingState(record, history);
      if (await this.advanceWorkflowTimeSkippingExecution(record, state, history, false)) return;
    }
    for (const record of records) {
      if (await this.deps.store.hasWorkflowInFlightTasks(
        workflowKey(record), targetTime, workflowAwaitingFirstTaskBackoff(record),
      )) return;
    }
    const chasmTarget = await this.deps.store.getChasmTimeSkippingTarget(
      this.deps.chasmTaskTypeIds(), clock.currentTime, targetTime, now, CHASM_TASK_WORKER_LEASE_MS,
    );
    if (chasmTarget.blocked) return;
    if (chasmTarget.targetTime !== undefined) {
      await this.deps.store.advanceTestServiceTimeSkipping(chasmTarget.targetTime, Date.now());
      return;
    }
    await this.deps.store.advanceTestServiceTimeSkipping(targetTime, Date.now());
  }

  private async appendTimeSkippingTransition(record: WorkflowRecord, targetTime: number, disabledAfterFastForward: boolean): Promise<void> {
    const current = await this.deps.store.getWorkflow(workflowKey(record));
    if (!current || current.status !== 'running') return;
    const history = await this.workflowTimeSkippingHistory(current);
    const latestEventTime = history.length > 0
      ? timestampMilliseconds(decodeHistoryEvent(history[history.length - 1]!).eventTime)
      : current.startTime;
    const wallClockTime = Date.now();
    await this.deps.store.appendHistory(workflowKey(current), [historyEvent(current.nextEventId,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
      'workflowExecutionTimeSkippingTransitionedEventAttributes', {
        targetTime: timestamp(targetTime),
        disabledAfterFastForward,
        wallClockTime: timestamp(wallClockTime),
      }, Math.max(targetTime, latestEventTime), { workerMayIgnore: true })]);
    await this.deps.store.advanceTestServiceTimeSkipping(targetTime, Date.now());
  }

  async workflowTimeSkippingHistory(record: WorkflowRecord): Promise<Uint8Array[]> {
    const liveHistory = await this.deps.store.listHistory(workflowKey(record));
    if (liveHistory.length > 0) return liveHistory;
    return (await this.deps.store.getArchivedWorkflow(workflowKey(record)))?.history ?? [];
  }

  private async workflowTimeSkippingState(
    record: WorkflowRecord,
    history: Uint8Array[],
  ): Promise<WorkflowTimeSkippingState> {
    let namespaceName = this.namespaceNames.get(record.namespaceId);
    if (namespaceName !== undefined) {
      this.rememberNamespaceName(record.namespaceId, namespaceName);
    } else {
      const namespace = await this.deps.store.getNamespaceById(record.namespaceId);
      namespaceName = namespace?.name ?? '';
      if (namespace) this.rememberNamespaceName(record.namespaceId, namespaceName);
    }
    return workflowTimeSkippingState(record, history,
      this.deps.config.workflowTimeSkippingMaxSessionSkipCountForNamespace(namespaceName));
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

  private async appendFastForwardCompletion(record: WorkflowRecord, targetTime: number): Promise<void> {
    const current = await this.deps.store.getWorkflow(workflowKey(record));
    if (!current || !isOpenWorkflow(current.status)) return;
    const history = await this.workflowTimeSkippingHistory(current);
    const state = await this.workflowTimeSkippingState(current, history);
    if (state.fastForwardCompleted) return;
    const latestEventTime = history.length > 0
      ? timestampMilliseconds(decodeHistoryEvent(history[history.length - 1]!).eventTime)
      : current.startTime;
    const wallClockTime = Date.now();
    const eventTime = Math.max(targetTime, latestEventTime);
    await this.deps.store.appendHistory(workflowKey(current), [historyEvent(current.nextEventId,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
      'workflowExecutionTimeSkippingTransitionedEventAttributes', {
        targetTime: timestamp(targetTime),
        disabledAfterFastForward: true,
        wallClockTime: timestamp(wallClockTime),
      }, eventTime, { workerMayIgnore: true })]);
    await this.deps.store.advanceTestServiceTimeSkipping(targetTime, Date.now());
  }

  async pollWorkflowExecutionTimeSkipping(
    request: ApiRequest<Temporal.api.workflowservice.v1.IPollWorkflowExecutionTimeSkippingRequest>,
    cancelled: () => boolean,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const { record: initialRecord } = await this.deps.resolveExecutionAsync({
      namespace: request.namespace,
      execution: request.workflowExecution,
    });
    this.assertWorkflowTimeSkippingEnabled(String(request.namespace ?? ''));
    const fastForwardId = required(request.fastForwardId, 'fastForwardId');
    const key = workflowKey(initialRecord);
    const deadline = monotonicNow() + this.deps.pollTimeoutMs;
    const result = temporal.api.enums.v1.FastForwardPollingResult as
      typeof temporal.api.enums.v1.FastForwardPollingResult & {
        FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_INCOMPLETE: number;
      };
    const response = (
      fastForwardPollingResult: number,
      failedReason = '',
      fastForwardInfo?: FastForwardInfo,
    ) => ({ fastForwardPollingResult, failedReason, ...(fastForwardInfo ? { fastForwardInfo } : {}) });

    while (!cancelled() && !signal?.aborted) {
      const current = await this.deps.store.getWorkflow(key);
      if (!current) return response(result.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
        'Workflow execution was deleted while waiting for fast-forward completion');
      const history = await this.workflowTimeSkippingHistory(current);
      const state = await this.workflowTimeSkippingState(current, history);
      const info = state.fastForwardInfo;
      const configuredFastForward = state.config?.fastForwardConfig;
      if (!configuredFastForward || !info) {
        return response(result.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
          'Time skipping fast-forward is no longer configured for this workflow execution');
      }
      if (String(configuredFastForward.id ?? '') !== fastForwardId) {
        return response(result.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
          'The configured fast-forward ID changed while waiting', info);
      }
      if (state.config?.enabled !== true) {
        return response(result.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
          'Time skipping was disabled while waiting for fast-forward completion', info);
      }
      if (state.fastForwardCompleted) {
        return response(result.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED, '', info);
      }
      if (!isOpenWorkflow(current.status)) {
        return response(result.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_INCOMPLETE, '', info);
      }
      if (current.status === 'running' && state.fastForwardTargetTime !== undefined) {
        const currentVirtualTime = Math.max(current.startTime, history.length > 0
          ? timestampMilliseconds(decodeHistoryEvent(history[history.length - 1]!).eventTime)
          : current.startTime);
        if (currentVirtualTime >= state.fastForwardTargetTime) {
          await this.appendFastForwardCompletion(current, state.fastForwardTargetTime);
          continue;
        }
        if (state.sessionSkipCount >= state.maxSessionSkipCount) {
          await this.deps.store.removeTimeSkippingWorkflow(key);
          return response(result.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
            `Time skipping reached its maximum of ${state.maxSessionSkipCount} skips for this configuration`, info);
        }
        if (await this.advanceWorkflowTimeSkippingExecution(current, state, history)) {
          if (this.deps.runsBackgroundProcessors) await this.deps.processDueTimers();
          continue;
        }
      }
      if (monotonicNow() >= deadline) {
        return response(result.FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT, '', info);
      }
      await waitForTimeout(Math.min(50, Math.max(1, deadline - monotonicNow())), signal);
    }
    if (cancelled() || signal?.aborted) {
      return response(result.FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT);
    }
    const current = await this.deps.store.getWorkflow(key);
    const history = current ? await this.workflowTimeSkippingHistory(current) : [];
    const info = current ? (await this.workflowTimeSkippingState(current, history)).fastForwardInfo : undefined;
    return response(result.FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT, '', info);
  }
}
