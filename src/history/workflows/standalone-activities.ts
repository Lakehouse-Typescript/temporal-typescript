/**
 * Standalone activity executions: start (including CHASM-backed activities), describe, poll, list, count,
 * request-cancel, terminate and delete, their batch targets, and the API gate.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: a standalone activity is stored as a synthetic workflow run; operations re-read that run and commit with
 * its expected next event ID, preferring the CHASM execution when the CHASM coordinator owns the activity.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { createHash, randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import {
  compareVisibilityStrings,
  standaloneExecutionSortOrderVersion,
  visibilitySortOrderVersion,
} from '../../visibility-order.js';
import type {
  ActivityExecutionPrincipalRecord,
  ActivityExecutionStateRecord,
  ChasmExecutionRecord,
  NewTask,
  NamespaceRecord,
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  VisibilityQueryExpression,
  VisibilityQueryValue,
  WorkflowRecord,
  WorkflowSortValue,
  WorkflowStatus,
} from '../../domain.js';
import type { ActivityHeartbeatRecord, TaskInvalidation } from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
  timestamp,
} from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { boundedPageSize } from '../../transport/page-size.js';
import type { EffectiveActivityOptions } from './activity-state.js';
import {
  durationSeconds,
  historyEventType,
  isOpenWorkflow,
  required,
  timestampMilliseconds,
  validateNonNegativeProtobufDuration,
  validatePolicyValue,
  validateTimestampMilliseconds,
} from '../workflow-service-helpers.js';
import { batchOperationResourceExhausted } from '../batch-operations/batch-operation-service.js';
import { temporalActivityWorkflowId, type ChasmActivityState } from '../../chasm/activity.js';
import { ChasmExecutionAlreadyStartedError } from '../../chasm/engine.js';
import { remapSearchAttributePayloads } from '../../search-attribute-aliases.js';
import { parseDateTimeString } from '../../datetime.js';
import {
  PendingActivityState,
  type RetryPolicyMessage,
  type StandaloneExecutionQueryOptions,
  activityExecutionQueryAttributes,
  activityNotStartedCancellationDetails,
  standaloneActivityWorkflowType,
  validateTaskPriority,
  workflowStartedSerializationContext,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import { monotonicNow } from '../../timers.js';

/** Members of TemporalWorkflowService that StandaloneActivities uses; see WorkflowServiceHost. */
export type StandaloneActivitiesHost = Pick<WorkflowServiceHost,
  | 'activityAttemptIsRunningAsync' | 'activityCancelRequested' | 'activityChasmCoordinator'
  | 'activityExecutionPageQuery' | 'activityExecutionQueryCount' | 'activityExecutionQueryHasLocalPredicate'
  | 'activityExecutionQueryNeedsHistory' | 'activityExecutionQueryPage' | 'activityExecutionQueryResults'
  | 'activityExecutionQueryValue' | 'activityExecutionRecordKey' | 'activityExecutionStatusGroupValue'
  | 'activityExecutionStatusName' | 'activityExecutionStoreQueryMatchSets'
  | 'activityExecutionVisibilityQueryMatches' | 'activityOptionsForAsync' | 'activityPauseRequested'
  | 'activityRetryDelay' | 'activityRetryPolicyWithDefaults' | 'asyncStore' | 'businessIdReuseLimiter'
  | 'callbacks' | 'compareStandaloneExecutionQueryResults' | 'countVisibilityWorkflows'
  | 'countVisibilityWorkflowsByStatus' | 'eagerActivityTaskResponses' | 'executionAlreadyStartedError'
  | 'getNamespaceAsync' | 'isActivityExecutionQueryAttribute' | 'key' | 'listVisibilityWorkflows'
  | 'listVisibilityWorkflowsPage' | 'mapSearchAttributePayloads' | 'parseActivityExecutionCountQueryAsync'
  | 'parseActivityExecutionVisibilityQuery' | 'pollTimeoutMs' | 'removeChasmActivityMatchingTask'
  | 'requireNamespaceByIdAsync' | 'retainedActivityExecutionState' | 'standaloneExecutionQueryMatches'
  | 'validateRequestLinks' | 'validateSearchAttributePayloads' | 'visibilityListPageState'
  | 'workerCommandTaskForActivity' | 'workflowRecordListInfos'
  | 'workflowTaskCompletionPaginationConfigProvider'
>;

type StartActivityExecutionRequest = ApiRequest<Temporal.api.workflowservice.v1.IStartActivityExecutionRequest>;

function activityDescribeToken(info: Record<string, unknown>): Buffer {
  const stableInfo = { ...info };
  // The heartbeat timestamp carries the version without hashing potentially large payloads.
  delete stableInfo.heartbeatDetails;
  return createHash('sha256').update(JSON.stringify(stableInfo)).digest();
}

function validateStandaloneActivityDeadlines(
  baseTime: number,
  startDelayMs: number,
  deadlines: readonly { field: string; milliseconds: number }[],
): number {
  const scheduledAt = validateTimestampMilliseconds(baseTime + startDelayMs, 'startDelay executionTime');
  for (const deadline of deadlines) {
    if (deadline.milliseconds > 0) {
      validateTimestampMilliseconds(scheduledAt + deadline.milliseconds, `${deadline.field} deadline`);
    }
  }
  return scheduledAt;
}

/** The fields that name a standalone activity execution in the activity execution RPCs. */
export interface StandaloneActivityRef {
  namespace?: string | null | undefined;
  activityId?: string | null | undefined;
  runId?: string | null | undefined;
}

/** A Timestamp field of activity info (standaloneActivityInfo), or undefined when the field is not an object. */
function infoTimestamp(value: unknown): { seconds?: unknown; nanos?: number | null } | undefined {
  return value !== null && typeof value === 'object' ? value : undefined;
}

/** The fields withStandaloneActivityGate reads from any standalone activity RPC. */
interface StandaloneActivityGateRequest {
  namespace?: string | null | undefined;
  workflowId?: string | null | undefined;
}

export class StandaloneActivities {
  constructor(private readonly host: StandaloneActivitiesHost) {}

  async listStandaloneActivityBatchTargets(
    namespaceId: string,
    plan: WorkflowFilter,
    maximumExecutionCount: number,
    activityType = '',
  ): Promise<Array<{ activityId: string; activityType: string; runId: string }>> {
    const filter = this.host.activityExecutionPageQuery(plan);
    const expression = plan.visibilityQuery;
    const hasLocalPredicate = this.host.activityExecutionQueryHasLocalPredicate(expression);
    const matchSets = hasLocalPredicate && expression
      ? await this.host.activityExecutionStoreQueryMatchSets(namespaceId, expression)
      : new Map<string, Set<string>>();
    const matches: Array<{ activityId: string; activityType: string; runId: string }> = [];
    let cursor: WorkflowListCursor | undefined;
    const scanPageSize = 256;
    for (;;) {
      const page = await this.host.listVisibilityWorkflowsPage(namespaceId, filter, scanPageSize, cursor);
      if (page.records.length === 0) break;
      const infos = await this.activityExecutionListInfos(page.records);
      for (let index = 0; index < infos.length; index++) {
        const info = infos[index]!;
        const record = page.records[index]!;
        if (hasLocalPredicate && expression && !this.host.activityExecutionVisibilityQueryMatches(
          expression,
          info,
          this.host.activityExecutionRecordKey(record),
          matchSets,
        )) continue;
        const activity = info.activityType as { name?: unknown } | undefined;
        const matchedActivityType = String(activity?.name ?? '');
        if (activityType && matchedActivityType !== activityType) continue;
        matches.push({
          activityId: String(info.activityId ?? ''),
          activityType: matchedActivityType,
          runId: String(info.runId ?? ''),
        });
        if (matches.length > maximumExecutionCount) {
          throw batchOperationResourceExhausted(
            `Batch operation exceeds the maximum of ${maximumExecutionCount} executions for this namespace`,
          );
        }
      }
      if (page.records.length < scanPageSize) break;
      cursor = page.cursors.at(-1);
      if (!cursor) throw new Error('Activity visibility page is missing its cursor record');
    }
    return matches;
  }

  async startActivityExecution(
    request: StartActivityExecutionRequest,
    startedByPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const activityConflictPolicies = temporal.api.enums.v1.ActivityIdConflictPolicy;
    const activityReusePolicies = temporal.api.enums.v1.ActivityIdReusePolicy;
    const idConflictPolicy = validatePolicyValue(
      request.idConflictPolicy,
      'idConflictPolicy',
      activityConflictPolicies.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING,
      [
        activityConflictPolicies.ACTIVITY_ID_CONFLICT_POLICY_UNSPECIFIED,
        activityConflictPolicies.ACTIVITY_ID_CONFLICT_POLICY_FAIL,
        activityConflictPolicies.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING,
      ],
    );
    const idReusePolicy = validatePolicyValue(
      request.idReusePolicy,
      'idReusePolicy',
      activityReusePolicies.ACTIVITY_ID_REUSE_POLICY_UNSPECIFIED,
      [
        activityReusePolicies.ACTIVITY_ID_REUSE_POLICY_UNSPECIFIED,
        activityReusePolicies.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE,
        activityReusePolicies.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
        activityReusePolicies.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE,
      ],
    );
    const startDelay = validateNonNegativeProtobufDuration(request.startDelay, 'startDelay');
    const scheduleToCloseTimeout = validateNonNegativeProtobufDuration(
      request.scheduleToCloseTimeout, 'scheduleToCloseTimeout',
    );
    const requestedScheduleToStartTimeout = validateNonNegativeProtobufDuration(
      request.scheduleToStartTimeout, 'scheduleToStartTimeout',
    );
    const scheduleToStartTimeout = requestedScheduleToStartTimeout ?? scheduleToCloseTimeout;
    const startToCloseTimeout = validateNonNegativeProtobufDuration(
      request.startToCloseTimeout, 'startToCloseTimeout',
    );
    const heartbeatTimeout = validateNonNegativeProtobufDuration(request.heartbeatTimeout, 'heartbeatTimeout');
    const startDelayMs = durationMilliseconds(startDelay);
    const scheduleToCloseMs = durationMilliseconds(scheduleToCloseTimeout);
    const scheduleToStartMs = durationMilliseconds(scheduleToStartTimeout);
    const startToCloseMs = durationMilliseconds(startToCloseTimeout);
    const heartbeatTimeoutMs = durationMilliseconds(heartbeatTimeout);
    const deadlines = [
      { field: 'scheduleToCloseTimeout', milliseconds: scheduleToCloseMs },
      { field: 'scheduleToStartTimeout', milliseconds: scheduleToStartMs },
      { field: 'startToCloseTimeout', milliseconds: startToCloseMs },
      { field: 'heartbeatTimeout', milliseconds: heartbeatTimeoutMs },
    ];
    validateStandaloneActivityDeadlines(Date.now(), startDelayMs, deadlines);
    if (startDelayMs > 0 && !this.host.workflowTaskCompletionPaginationConfigProvider
      .standaloneActivityStartDelayEnabledForNamespace(namespace.name)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'start_delay is not enabled for this namespace');
    }
    const retryPolicy = this.host.activityRetryPolicyWithDefaults(request.retryPolicy);
    request.searchAttributes = await this.host.mapSearchAttributePayloads(
      namespace.id, request.searchAttributes, 'to-field', 'searchAttributes',
    );
    await this.host.validateSearchAttributePayloads(namespace.id, request.searchAttributes, 'searchAttributes');
    validateTaskPriority(request.priority, 'priority');
    if (Array.isArray(request.completionCallbacks) && request.completionCallbacks.length > 0 &&
      !this.host.workflowTaskCompletionPaginationConfigProvider
        .standaloneActivityCallbacksEnabledForNamespace(namespace.name)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'completion callbacks are not enabled for this namespace');
    }
    this.host.callbacks.validateCompletionCallbacks(
      request.completionCallbacks,
      namespace.name,
      0,
      this.host.workflowTaskCompletionPaginationConfigProvider
        .standaloneActivityEnabledCallbackKindsForNamespace(namespace.name),
    );
    this.host.validateRequestLinks(request, namespace.name);
    const activityId = required(request.activityId, 'activityId');
    required(request.activityType?.name, 'activityType.name');
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    if (scheduleToCloseMs <= 0 && startToCloseMs <= 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'scheduleToCloseTimeout or startToCloseTimeout is required');
    }
    const hasCompletionCallbacks = Array.isArray(request.completionCallbacks) && request.completionCallbacks.length > 0;
    if (this.host.activityChasmCoordinator && !hasCompletionCallbacks && request.requestEagerExecution !== true) {
      return this.startChasmActivityExecution(
        namespace,
        {
          ...request,
          idConflictPolicy,
          idReusePolicy,
          retryPolicy,
          scheduleToStartTimeout: request.scheduleToStartTimeout ?? request.scheduleToCloseTimeout,
        },
        activityId,
        startedByPrincipal,
      );
    }
    const workflowId = this.standaloneActivityWorkflowId(activityId);
    const requestId = String(request.requestId || randomUUID());
    const previousRequest = await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, requestId);
    if (previousRequest) return { runId: previousRequest.runId, started: false };
    const current = await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (current && isOpenWorkflow(current.status)) {
      if (idConflictPolicy === activityConflictPolicies.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING) {
        return { runId: current.runId, started: false };
      }
      throw await this.host.executionAlreadyStartedError(current, `Activity ${activityId} is already running`, 'activity');
    }
    if (current && idReusePolicy === activityReusePolicies.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE) {
      throw await this.host.executionAlreadyStartedError(current, `Activity ${activityId} has already been used`, 'activity');
    }
    if (current && idReusePolicy === activityReusePolicies.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY &&
      !['failed', 'canceled', 'terminated', 'timed-out'].includes(current.status)) {
      throw await this.host.executionAlreadyStartedError(current, `Activity ${activityId} did not close with a failed status`, 'activity');
    }
    const runId = randomUUID();
    const startedAt = Date.now();
    const key = { namespaceId: namespace.id, workflowId, runId };
    const taskScheduledEventId = 2;
    const workflowStarted = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      'workflowExecutionStartedEventAttributes', {
        workflowType: { name: standaloneActivityWorkflowType },
        taskQueue: { name: taskQueue },
        input: request.input,
        workflowTaskTimeout: durationSeconds(0),
        identity: request.identity ?? '',
        workflowId,
        originalExecutionRunId: runId,
        firstExecutionRunId: runId,
        attempt: 1,
        firstWorkflowTaskBackoff: startDelay,
        requestId,
        header: request.header,
        searchAttributes: request.searchAttributes,
        completionCallbacks: request.completionCallbacks,
        ...(request.propagatedNexusSerializationContext
          ? { propagatedNexusSerializationContext: request.propagatedNexusSerializationContext } : {}),
      }, startedAt, { userMetadata: request.userMetadata, links: request.links });
    const scheduleAttributes = {
      activityId,
      activityType: request.activityType,
      taskQueue: request.taskQueue,
      header: request.header,
      input: request.input,
      scheduleToCloseTimeout,
      scheduleToStartTimeout,
      startToCloseTimeout,
      heartbeatTimeout,
      workflowTaskCompletedEventId: 0,
      retryPolicy,
      priority: request.priority,
    };
    const activityScheduled = historyEvent(taskScheduledEventId, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      'activityTaskScheduledEventAttributes', scheduleAttributes, startedAt);
    const scheduledAt = validateStandaloneActivityDeadlines(startedAt, startDelayMs, deadlines);
    const additionalTasks: NewTask[] = [{
      ...key, kind: 'activity', taskQueue, scheduledEventId: taskScheduledEventId, availableAt: scheduledAt,
    }];
    if (scheduleToCloseMs > 0) additionalTasks.push({
      ...key, kind: 'timeout', taskQueue: '', scheduledEventId: taskScheduledEventId,
      timeoutType: 'activity-schedule-to-close',
      availableAt: scheduledAt + scheduleToCloseMs,
    });
    if (scheduleToStartMs > 0) additionalTasks.push({
      ...key, kind: 'timeout', taskQueue: '', scheduledEventId: taskScheduledEventId,
      triggerEventId: taskScheduledEventId,
      timeoutType: 'activity-schedule-to-start', availableAt: scheduledAt + scheduleToStartMs,
      attempt: 0, triggerAttempt: 0,
    });
    const businessIdReuseReservation = this.host.businessIdReuseLimiter?.reserve(
      namespace.id, namespace.name, activityId, 'activity',
    );
    try {
      let created: boolean;
      try {
        created = await this.host.asyncStore.startWorkflow({
          ...key,
          requestId,
          workflowType: standaloneActivityWorkflowType,
          taskQueue,
          startedAt,
          events: [workflowStarted, activityScheduled],
          taskScheduledEventId,
          additionalTasks,
          scheduleWorkflowTask: false,
          ...(startedByPrincipal ? {
            activityExecutionState: {
              ...key,
              scheduledEventId: taskScheduledEventId,
              attempt: 1,
              state: 'scheduled' as const,
              startedByPrincipal,
              currentAttemptScheduledTime: scheduledAt,
              nextAttemptScheduleTime: scheduledAt,
            },
          } : {}),
        });
      } catch (error) {
        const duplicateRequest = await Promise.resolve()
          .then(() => this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, requestId))
          .catch(() => undefined);
        if (duplicateRequest) return { runId: duplicateRequest.runId, started: false };
        throw error;
      }
      if (!created) {
        const duplicateRequest = await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, requestId);
        if (duplicateRequest) return { runId: duplicateRequest.runId, started: false };
        const existing = await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
        if (existing && isOpenWorkflow(existing.status) && idConflictPolicy ===
          activityConflictPolicies.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING) {
          return { runId: existing.runId, started: false };
        }
        if (existing) throw await this.host.executionAlreadyStartedError(existing, `Activity ${activityId} is already running`, 'activity');
        throw new RpcError(status.ALREADY_EXISTS, `Activity ${activityId} is already running`);
      }
      businessIdReuseReservation?.commit();
      const response: Record<string, unknown> = { runId, started: true };
      if (request.requestEagerExecution === true) {
        const record = await this.host.asyncStore.getWorkflow(key);
        if (record) {
          const [eagerActivityTask] = await this.host.eagerActivityTaskResponses(
            request,
            record,
            [{ scheduledEventId: taskScheduledEventId, taskQueue }],
            new Set(),
            true,
          );
          if (eagerActivityTask) response.eagerActivityTask = eagerActivityTask;
        }
      }
      return response;
    } finally {
      businessIdReuseReservation?.release();
    }
  }

  private async startChasmActivityExecution(
    namespace: NamespaceRecord,
    request: Omit<StartActivityExecutionRequest, 'retryPolicy'> & { retryPolicy?: RetryPolicyMessage },
    activityId: string,
    startedByPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const workflowId = this.standaloneActivityWorkflowId(activityId);
    const requestId = String(request.requestId || randomUUID());
    const previousLegacyRequest = await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, requestId);
    if (previousLegacyRequest) return { runId: previousLegacyRequest.runId, started: false };

    const [legacyCurrent, chasmCurrent] = await Promise.all([
      this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId),
      this.host.activityChasmCoordinator!.lookup(namespace.id, activityId),
    ]);
    if (chasmCurrent?.execution.createRequestId === requestId) {
      return { runId: chasmCurrent.execution.runId, started: false };
    }
    const latest = [
      ...(legacyCurrent ? [{
        runId: legacyCurrent.runId,
        startTime: legacyCurrent.startTime,
        status: legacyCurrent.status,
        open: isOpenWorkflow(legacyCurrent.status),
      }] : []),
      ...(chasmCurrent ? [{
        runId: chasmCurrent.execution.runId,
        startTime: chasmCurrent.execution.startTime,
        status: chasmCurrent.state.status,
        open: chasmCurrent.execution.state === 'running' || chasmCurrent.execution.state === 'paused',
      }] : []),
    ].sort((left, right) => right.startTime - left.startTime)[0];
    if (latest?.open) {
      if (Number(request.idConflictPolicy ?? 1) ===
        temporal.api.enums.v1.ActivityIdConflictPolicy.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING) {
        return { runId: latest.runId, started: false };
      }
      throw new RpcError(status.ALREADY_EXISTS, `Activity ${activityId} is already running`);
    }
    if (latest && Number(request.idReusePolicy ?? 0) ===
      temporal.api.enums.v1.ActivityIdReusePolicy.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE) {
      throw new RpcError(status.ALREADY_EXISTS, `Activity ${activityId} has already been used`);
    }
    if (latest && Number(request.idReusePolicy ?? 0) ===
      temporal.api.enums.v1.ActivityIdReusePolicy.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY &&
      !['failed', 'canceled', 'terminated', 'timed-out'].includes(latest.status)) {
      throw new RpcError(status.ALREADY_EXISTS, `Activity ${activityId} did not close with a failed status`);
    }

    try {
      const started = await this.host.activityChasmCoordinator!.start({
        namespaceId: namespace.id,
        activityId,
        requestId,
        request,
        ...(startedByPrincipal ? { startedByPrincipal } : {}),
      });
      return { runId: started.execution.runId, started: started.created };
    } catch (error) {
      if (error instanceof ChasmExecutionAlreadyStartedError) {
        const current = await this.host.activityChasmCoordinator!.current(namespace.id, activityId);
        if (current && Number(request.idConflictPolicy ?? 1) ===
          temporal.api.enums.v1.ActivityIdConflictPolicy.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING) {
          return { runId: current.runId, started: false };
        }
        throw new RpcError(status.ALREADY_EXISTS, `Activity ${activityId} is already running`);
      }
      throw error;
    }
  }

  async describeActivityExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeActivityExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    const expectedToken = request.longPollToken?.length ? Buffer.from(request.longPollToken) : undefined;
    if (!expectedToken) return (await this.describeActivityExecutionSnapshot(request)).response;
    if (!String(request.runId ?? '')) {
      throw new RpcError(status.INVALID_ARGUMENT, 'runId must be set when longPollToken is present');
    }

    const deadline = monotonicNow() + this.host.pollTimeoutMs;
    let snapshot = await this.describeActivityExecutionSnapshot(request);
    let changeKey = snapshot.key;
    let changeVersion = changeKey
      ? await this.host.asyncStore.getWorkflowStateChangeVersion(changeKey)
      : undefined;
    if (changeKey) snapshot = await this.describeActivityExecutionSnapshot(request);
    for (;;) {
      const token = snapshot.response.longPollToken as Uint8Array | undefined;
      if (snapshot.terminal || !token || !Buffer.from(token).equals(expectedToken) || signal?.aborted) {
        return snapshot.response;
      }
      const remainingMs = deadline - monotonicNow();
      if (remainingMs <= 0) return snapshot.response;

      if (snapshot.chasmActivity) {
        const { execution, state } = snapshot.chasmActivity;
        const key = this.host.activityChasmCoordinator!.executionKey({
          namespaceId: execution.namespaceId,
          activityId: state.activityId,
          runId: execution.runId,
        });
        try {
          await this.host.activityChasmCoordinator!.waitForState(
            key,
            (_currentState, currentExecution) => currentExecution.transitionCount !== execution.transitionCount,
            { timeoutMs: remainingMs, ...(signal ? { signal } : {}) },
          );
        } catch (error) {
          if (!signal?.aborted) throw error;
          return snapshot.response;
        }
        snapshot = await this.describeActivityExecutionSnapshot(request);
      } else {
        const key = snapshot.key!;
        if (changeVersion === undefined || changeKey?.namespaceId !== key.namespaceId ||
          changeKey.workflowId !== key.workflowId || changeKey.runId !== key.runId) {
          changeKey = key;
          changeVersion = await this.host.asyncStore.getWorkflowStateChangeVersion(key);
          snapshot = await this.describeActivityExecutionSnapshot(request);
          continue;
        }
        await this.host.asyncStore.waitForWorkflowStateChange(
          key, changeVersion, Math.min(1_000, remainingMs), signal,
        );
        if (signal?.aborted) return snapshot.response;
        changeVersion = await this.host.asyncStore.getWorkflowStateChangeVersion(key);
        snapshot = await this.describeActivityExecutionSnapshot(request);
      }
      if (signal?.aborted) return snapshot.response;
      if (snapshot.chasmActivity) continue;
    }
  }

  private async describeActivityExecutionSnapshot(
    request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeActivityExecutionRequest>,
  ): Promise<{
    response: Record<string, unknown>;
    terminal: boolean;
    key?: WorkflowKey;
    chasmActivity?: { execution: ChasmExecutionRecord; state: ChasmActivityState };
  }> {
    const chasmActivity = await this.preferredChasmActivityExecution(request);
    if (chasmActivity) {
      return {
        response: await this.describeChasmActivityExecution(request, chasmActivity),
        terminal: this.isChasmActivityClosed(chasmActivity.execution, chasmActivity.state),
        chasmActivity,
      };
    }
    const { record, history } = await this.getStandaloneActivityAsync(request);
    const namespace = await this.host.requireNamespaceByIdAsync(record.namespaceId);
    const { scheduledEvent, scheduledEventId, scheduled } = this.latestStandaloneActivitySchedule(history);
    if (!scheduledEvent || !scheduled || scheduledEventId <= 0) {
      throw new RpcError(status.INTERNAL, 'Activity execution has no scheduled event');
    }
    const [options, heartbeat] = await Promise.all([
      this.host.activityOptionsForAsync(record, scheduledEventId, scheduled, history),
      this.host.asyncStore.getActivityHeartbeat(this.host.key(record), scheduledEventId),
    ]);
    const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(record), scheduledEventId);
    const info = this.standaloneActivityInfo(record, history, scheduledEvent, scheduledEventId, scheduled,
      Boolean(request.includeLastFailure), Boolean(request.includeHeartbeatDetails), options, heartbeat, executionState);
    info.searchAttributes = remapSearchAttributePayloads(
      info.searchAttributes, namespace.customSearchAttributeAliases, 'to-alias',
    );
    const terminal = this.standaloneActivityOutcome(record, history, scheduledEventId);
    const response = {
      runId: record.runId,
      info,
      ...(request.includeInput ? { input: scheduled?.input } : {}),
      ...(request.includeOutcome && terminal ? { outcome: terminal } : {}),
      ...(!terminal ? { longPollToken: activityDescribeToken(info) } : {}),
      callbacks: await this.host.callbacks.activityCallbackInfosAsync(this.host.key(record)),
    };
    return { response, terminal: Boolean(terminal), key: this.host.key(record) };
  }

  async pollActivityExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IPollActivityExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const chasmActivity = await this.preferredChasmActivityExecution(request);
    if (chasmActivity) {
      const key = this.host.activityChasmCoordinator!.executionKey({
        namespaceId: chasmActivity.execution.namespaceId,
        activityId: chasmActivity.state.activityId,
        runId: chasmActivity.execution.runId,
      });
      const propagatedNexusSerializationContext = chasmActivity.state.request.propagatedNexusSerializationContext;
      let terminal: typeof chasmActivity | undefined = chasmActivity;
      try {
        if (!this.isChasmActivityClosed(chasmActivity.execution, chasmActivity.state)) {
          terminal = await this.host.activityChasmCoordinator!.waitForState(
            key,
            state => ['completed', 'failed', 'canceled', 'terminated', 'timed-out'].includes(state.status),
            { timeoutMs: this.host.pollTimeoutMs, ...(signal ? { signal } : {}) },
          ) ?? undefined;
        }
      } catch (error) {
        if (!signal?.aborted) throw error;
        return {
          runId: chasmActivity.execution.runId,
          ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
        };
      }
      return {
        runId: terminal?.execution.runId ?? chasmActivity.execution.runId,
        ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
        ...(terminal ? { outcome: this.chasmActivityOutcome(terminal.state) } : {}),
      };
    }
    const deadline = monotonicNow() + this.host.pollTimeoutMs;
    const initialRecord = await this.getStandaloneActivityRecordAsync(request);
    const key = this.host.key(initialRecord);
    const startedEvent = await this.host.asyncStore.getHistoryEvent(key, 1);
    const propagatedNexusSerializationContext = startedEvent
      ? workflowStartedSerializationContext([startedEvent]) : undefined;
    let changeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(key);
    let record = await this.host.asyncStore.getWorkflow(key);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Activity execution was deleted while waiting for its outcome');
    for (;;) {
      if (signal?.aborted) return {
        runId: record.runId,
        ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
      };
      if (!isOpenWorkflow(record.status)) {
        const described = await this.describeActivityExecution({ ...request, runId: record.runId, includeOutcome: true });
        return {
          runId: described.runId,
          ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
          ...(described.outcome ? { outcome: described.outcome } : {}),
        };
      }
      const remainingMs = deadline - monotonicNow();
      if (remainingMs <= 0) return {
        runId: record.runId,
        ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
      };
      await this.host.asyncStore.waitForWorkflowHistoryChange(key, changeVersion, Math.min(1_000, remainingMs), signal);
      if (signal?.aborted) return {
        runId: record.runId,
        ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
      };
      changeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(key);
      const refreshed = await this.host.asyncStore.getWorkflow(key);
      if (!refreshed) throw new RpcError(status.NOT_FOUND, 'Activity execution was deleted while waiting for its outcome');
      record = refreshed;
    }
  }

  async preferredChasmActivityExecution(request: StandaloneActivityRef): Promise<{
    execution: ChasmExecutionRecord;
    state: ChasmActivityState;
  } | undefined> {
    if (!this.host.activityChasmCoordinator) return undefined;
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const activityId = required(request.activityId, 'activityId');
    const runId = String(request.runId ?? '') || undefined;
    const native = await this.host.activityChasmCoordinator.lookup(namespace.id, activityId, runId);
    if (!native) return undefined;
    const workflowId = this.standaloneActivityWorkflowId(activityId);
    const legacy = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    return !legacy || native.execution.startTime >= legacy.startTime ? native : undefined;
  }

  isChasmActivityClosed(execution: ChasmExecutionRecord, state: ChasmActivityState): boolean {
    return execution.state === 'completed' || execution.state === 'failed' ||
      ['completed', 'failed', 'canceled', 'terminated', 'timed-out'].includes(state.status);
  }

  private chasmActivityOutcome(state: ChasmActivityState): Record<string, unknown> {
    if (state.status === 'completed') return { result: state.result };
    if (state.status === 'failed' || state.status === 'timed-out') {
      return { failure: state.lastFailure ?? { message: 'Activity failed' } };
    }
    if (state.status === 'canceled') {
      return {
        failure: {
          message: state.cancelReason ?? 'Activity execution was canceled',
          canceledFailureInfo: { details: state.cancellationDetails ?? { payloads: [] } },
        },
      };
    }
    if (state.status === 'terminated') return { failure: { message: state.cancelReason ?? 'Activity execution was terminated' } };
    return {};
  }

  private async describeChasmActivityExecution(
    request: Pick<ApiRequest<Temporal.api.workflowservice.v1.IDescribeActivityExecutionRequest>,
      'includeHeartbeatDetails' | 'includeInput' | 'includeOutcome' | 'includeLastFailure'>,
    activity: { execution: ChasmExecutionRecord; state: ChasmActivityState },
  ): Promise<Record<string, unknown>> {
    const { execution, state } = activity;
    const requestState = state.request;
    const namespace = await this.host.requireNamespaceByIdAsync(execution.namespaceId);
    const statusValues: Record<string, number> = {
      completed: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_COMPLETED,
      failed: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_FAILED,
      canceled: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_CANCELED,
      terminated: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_TERMINATED,
      'timed-out': temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
      paused: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_PAUSED,
      scheduled: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_RUNNING,
      started: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_RUNNING,
      'cancel-requested': temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_RUNNING,
      'pause-requested': temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_RUNNING,
      'reset-requested': temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_RUNNING,
    };
    const runStates: Record<string, number> = {
      scheduled: PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED,
      started: PendingActivityState.PENDING_ACTIVITY_STATE_STARTED,
      'cancel-requested': PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
      'pause-requested': PendingActivityState.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED,
      'reset-requested': PendingActivityState.PENDING_ACTIVITY_STATE_STARTED,
      paused: PendingActivityState.PENDING_ACTIVITY_STATE_PAUSED,
    };
    const closeTime = execution.closeTime;
    // Stored state: ChasmActivityState.request is the start request this server kept, its retry policy defaulted.
    const retryPolicy = requestState.retryPolicy as RetryPolicyMessage | undefined;
    const searchAttributes = requestState.searchAttributes;
    const info: Record<string, unknown> = {
      activityId: state.activityId,
      runId: state.runId,
      activityType: { name: state.activityType },
      status: statusValues[state.status],
      runState: runStates[state.status] ?? PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED,
      taskQueue: state.taskQueue,
      scheduleToCloseTimeout: requestState.scheduleToCloseTimeout,
      scheduleToStartTimeout: requestState.scheduleToStartTimeout,
      startToCloseTimeout: requestState.startToCloseTimeout,
      heartbeatTimeout: requestState.heartbeatTimeout,
      retryPolicy,
      ...(request.includeHeartbeatDetails ? { heartbeatDetails: state.heartbeatDetails } : {}),
      ...(state.lastHeartbeatTime === undefined ? {} : { lastHeartbeatTime: timestamp(state.lastHeartbeatTime) }),
      ...(state.startedAt === undefined && state.lastStartedTime === undefined ? {} : {
        lastStartedTime: timestamp(state.startedAt ?? state.lastStartedTime!),
      }),
      attempt: state.attempt,
      ...(closeTime === undefined ? {} : {
        executionDuration: durationSeconds(Math.max(0, closeTime - execution.startTime)),
      }),
      scheduleTime: timestamp(state.scheduledAt),
      ...(state.scheduleToCloseTime === undefined ? {} : { expirationTime: timestamp(state.scheduleToCloseTime) }),
      ...(closeTime === undefined ? {} : { closeTime: timestamp(closeTime) }),
      lastWorkerIdentity: state.status === 'started' || state.status === 'cancel-requested' ||
        state.status === 'reset-requested'
        ? state.identity ?? '' : state.lastWorkerIdentity ?? '',
      ...(state.lastFailure ? {
        currentRetryInterval: durationSeconds(this.host.activityRetryDelay(retryPolicy, Math.max(1, state.attempt - 1), state.lastFailure)),
      } : {}),
      ...(state.lastAttemptCompleteTime === undefined ? {} : {
        lastAttemptCompleteTime: timestamp(state.lastAttemptCompleteTime),
      }),
      stateTransitionCount: execution.transitionCount,
      stateSizeBytes: Buffer.byteLength(JSON.stringify(state)),
      searchAttributes: remapSearchAttributePayloads(
        searchAttributes, namespace.customSearchAttributeAliases, 'to-alias',
      ),
      header: requestState.header,
      priority: requestState.priority,
      ...(state.startedByPrincipal ? { startedByPrincipal: state.startedByPrincipal } : {}),
      ...(state.closedByPrincipal ? { closedByPrincipal: state.closedByPrincipal } : {}),
      ...(state.lastWorkerPrincipal ? { lastWorkerPrincipal: state.lastWorkerPrincipal } : {}),
      totalHeartbeatCount: state.heartbeatCount,
      canceledReason: state.cancelReason ?? '',
      startDelay: requestState.startDelay,
      executionTime: timestamp(state.scheduledAt + state.startDelayMs),
      ...(request.includeLastFailure && state.lastFailure ? { lastFailure: state.lastFailure } : {}),
    };
    return {
      runId: execution.runId,
      info,
      ...(request.includeInput ? { input: requestState.input } : {}),
      ...(request.includeOutcome && this.isChasmActivityClosed(execution, state)
        ? { outcome: this.chasmActivityOutcome(state) } : {}),
      ...(!this.isChasmActivityClosed(execution, state) ? { longPollToken: activityDescribeToken(info) } : {}),
      callbacks: [],
    };
  }

  async listActivityExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.IListActivityExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const query = String(request.query ?? '');
    const requestIdentity = JSON.stringify([
      namespace.id, 'activity-visibility', query, visibilitySortOrderVersion, standaloneExecutionSortOrderVersion,
    ]);
    const pageState = this.host.visibilityListPageState(
      request.nextPageToken as Uint8Array | undefined,
      true,
      requestIdentity,
    );
    const plan = await this.host.parseActivityExecutionVisibilityQuery(query, namespace.id, pageState.queryTime);
    const hasLocalQuery = this.host.activityExecutionQueryNeedsHistory(plan);
    if (request.nextPageToken?.length) {
      const tokenText = Buffer.from(request.nextPageToken).toString('utf8');
      if (!/^\d+$/.test(tokenText)) {
        try {
          const tokenValue = JSON.parse(tokenText) as Record<string, unknown>;
          if (typeof tokenValue.request === 'string' && tokenValue.request !== requestIdentity) {
            throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this activity list request');
          }
        } catch (error) {
          if (error instanceof RpcError) throw error;
        }
      }
    if (plan.orderBy?.some(order => this.host.isActivityExecutionQueryAttribute(order.attributeName)) &&
      pageState.mode === 'cursor') {
        throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this activity list request');
      }
    }
    const pageSize = boundedPageSize(request.pageSize);
    const offset = pageState.offset;
    const pageQuery = this.host.activityExecutionPageQuery(plan);
    if (this.host.activityChasmCoordinator &&
      (!request.nextPageToken?.length || pageState.mode !== 'cursor') &&
      await this.host.activityChasmCoordinator.hasAny(namespace.id)) {
      return this.listActivityExecutionsIncludingChasm(
        namespace.id, plan, pageQuery, pageSize, offset, pageState.queryTime, requestIdentity,
      );
    }
    let page: Record<string, unknown>[];
    let hasMore: boolean;
    let nextPageToken: Uint8Array;

    if (!hasLocalQuery) {
      const cursorPage = pageState.mode === 'cursor'
        ? await this.host.listVisibilityWorkflowsPage(namespace.id, pageQuery, pageSize + 1, pageState.cursor)
        : undefined;
      const records = cursorPage?.records ?? await this.host.listVisibilityWorkflows(
        namespace.id, pageQuery, pageSize + 1, offset,
      );
      hasMore = records.length > pageSize;
      const returned = records.slice(0, pageSize);
      page = await this.activityExecutionListInfos(returned);
      if (hasMore && pageState.mode === 'cursor') {
        const cursor = cursorPage?.cursors[pageSize - 1];
        if (!cursor) throw new Error('Activity visibility page is missing its cursor record');
        nextPageToken = Buffer.from(JSON.stringify({
          version: 2,
          request: requestIdentity,
          cursor,
          queryTime: pageState.queryTime,
        }));
      } else if (hasMore) {
        nextPageToken = Buffer.from(JSON.stringify({
          offset: offset + returned.length,
          queryTime: pageState.queryTime,
          request: requestIdentity,
        }));
      } else {
        nextPageToken = new Uint8Array();
      }
    } else {
      const hasLocalOrder = Boolean(plan.orderBy?.some(order => this.host.isActivityExecutionQueryAttribute(order.attributeName)));
      if (hasLocalOrder) {
        const matches = await this.host.activityExecutionQueryResults(namespace.id, plan, pageQuery);
        matches.sort((left, right) => this.host.compareStandaloneExecutionQueryResults(left, right, plan.orderBy!));
        hasMore = matches.length > offset + pageSize;
        page = matches.slice(offset, offset + pageSize).map(match => match.info);
        nextPageToken = hasMore
          ? Buffer.from(JSON.stringify({
            offset: offset + page.length,
            queryTime: pageState.queryTime,
            request: requestIdentity,
          }))
          : new Uint8Array();
      } else {
        const result = await this.host.activityExecutionQueryPage(
          namespace.id, plan, pageQuery, offset, pageSize, pageState.cursor,
        );
        page = result.executions;
        hasMore = result.hasMore;
        nextPageToken = hasMore
          ? Buffer.from(JSON.stringify({
            version: 2,
            request: requestIdentity,
            cursor: result.nextCursor,
            queryTime: pageState.queryTime,
          }))
          : new Uint8Array();
      }
    }
    return {
      executions: page,
      nextPageToken,
    };
  }

  private async listActivityExecutionsIncludingChasm(
    namespaceId: string,
    plan: WorkflowFilter,
    pageQuery: WorkflowFilter,
    pageSize: number,
    offset: number,
    queryTime: number,
    requestIdentity: string,
  ): Promise<unknown> {
    type Match = {
      info: Record<string, unknown>;
      activityId: string;
      runId: string;
      sortValues: Map<string, WorkflowSortValue>;
    };
    const matches: Match[] = [];
    for (const result of await this.host.activityExecutionQueryResults(namespaceId, plan, pageQuery)) {
      if (result.record.startTime > queryTime) continue;
      const sortValues = result.sortValues;
      if (!plan.orderBy?.length) {
        sortValues.set('StartTime', timestampMilliseconds(infoTimestamp(result.info.scheduleTime)) ??
          Number(result.record.startTime));
      }
      matches.push({
        info: result.info,
        activityId: String(result.info.activityId ?? ''),
        runId: result.record.runId,
        sortValues,
      });
    }

    const queryAttributes = this.visibilityQueryAttributes(plan.visibilityQuery);
    await this.host.activityChasmCoordinator!.visit(namespaceId, async entry => {
      if (entry.startTime > queryTime) return;
      const native = await this.host.activityChasmCoordinator!.lookup(
        namespaceId, entry.businessId, entry.runId, entry,
      );
      if (!native) return;
      const described = await this.describeChasmActivityExecution({}, native);
      const fullInfo = described.info as Record<string, unknown>;
      const searchAttributes = fullInfo.searchAttributes as Record<string, unknown> | undefined;
      const info: Record<string, unknown> = {
        activityId: fullInfo.activityId,
        runId: fullInfo.runId,
        activityType: fullInfo.activityType,
        scheduleTime: fullInfo.scheduleTime,
        closeTime: fullInfo.closeTime,
        status: fullInfo.status,
        searchAttributes,
        taskQueue: fullInfo.taskQueue,
        stateTransitionCount: fullInfo.stateTransitionCount,
        stateSizeBytes: fullInfo.stateSizeBytes,
        executionDuration: fullInfo.executionDuration,
        executionTime: fullInfo.executionTime,
      };
      const key = `${this.standaloneActivityWorkflowId(entry.businessId)}\u0000${entry.runId}`;
      if (plan.visibilityQuery && !this.host.activityExecutionVisibilityQueryMatches(
        plan.visibilityQuery,
        info,
        key,
        new Map(),
        queryAttributes,
        (activityInfo, attributeName, attributeType) => this.chasmActivityQueryValue(
          activityInfo, native.state, attributeName, attributeType,
        ),
      )) return;
      const sortValues = new Map<string, WorkflowSortValue>();
      for (const order of plan.orderBy ?? []) {
        const value = this.chasmActivityQueryValue(info, native.state, order.attributeName, order.attributeType);
        sortValues.set(order.attributeName, Array.isArray(value) ? value[0] ?? null : value ?? null);
      }
      if (!plan.orderBy?.length) {
        sortValues.set('StartTime', timestampMilliseconds(infoTimestamp(info.scheduleTime)) ?? entry.startTime);
      }
      matches.push({ info, activityId: entry.businessId, runId: entry.runId, sortValues });
    });

    const orderBy = plan.orderBy?.length
      ? plan.orderBy
      : [{ attributeName: 'StartTime', attributeType: 0, direction: 'DESC' as const }];
    const compareValues = (left: WorkflowSortValue, right: WorkflowSortValue): number => {
      if (left === null || right === null) return left === right ? 0 : left === null ? 1 : -1;
      if (typeof left === 'number' && typeof right === 'number') return left - right;
      if (typeof left === 'boolean' && typeof right === 'boolean') return Number(left) - Number(right);
      return compareVisibilityStrings(String(left), String(right));
    };
    matches.sort((left, right) => {
      for (const order of orderBy) {
        const leftValue = left.sortValues.get(order.attributeName) ?? null;
        const rightValue = right.sortValues.get(order.attributeName) ?? null;
        const difference = compareValues(leftValue, rightValue);
        if (difference) return order.direction === 'ASC' ? difference : -difference;
      }
      return compareVisibilityStrings(left.runId, right.runId) ||
        compareVisibilityStrings(left.activityId, right.activityId);
    });

    const page = matches.slice(offset, offset + pageSize).map(match => match.info);
    const hasMore = matches.length > offset + pageSize;
    return {
      executions: page,
      nextPageToken: hasMore
        ? Buffer.from(JSON.stringify({ offset: offset + page.length, queryTime, request: requestIdentity }))
        : new Uint8Array(),
    };
  }

  private visibilityQueryAttributes(expression: VisibilityQueryExpression | undefined): Set<string> {
    if (!expression) return new Set();
    if (expression.kind === 'predicate') return new Set([expression.attributeName]);
    if (expression.kind === 'not') return this.visibilityQueryAttributes(expression.expression);
    return new Set([
      ...this.visibilityQueryAttributes(expression.left),
      ...this.visibilityQueryAttributes(expression.right),
    ]);
  }

  private async chasmActivityExecutionCountMatches(
    namespaceId: string,
    plan: WorkflowFilter,
    queryTime: number,
  ): Promise<Record<string, unknown>[]> {
    if (!this.host.activityChasmCoordinator) return [];
    const matches: Record<string, unknown>[] = [];
    const queryAttributes = this.visibilityQueryAttributes(plan.visibilityQuery);
    await this.host.activityChasmCoordinator.visit(namespaceId, async entry => {
      if (entry.startTime > queryTime) return;
      const native = await this.host.activityChasmCoordinator!.lookup(
        namespaceId, entry.businessId, entry.runId, entry,
      );
      if (!native) return;
      const described = await this.describeChasmActivityExecution({}, native);
      const info = described.info as Record<string, unknown>;
      if (plan.visibilityQuery && !this.host.activityExecutionVisibilityQueryMatches(
        plan.visibilityQuery,
        info,
        `${this.standaloneActivityWorkflowId(entry.businessId)}\u0000${entry.runId}`,
        new Map(),
        queryAttributes,
        (activityInfo, attributeName, attributeType) => this.chasmActivityQueryValue(
          activityInfo, native.state, attributeName, attributeType,
        ),
      )) return;
      matches.push(info);
    });
    return matches;
  }

  private chasmActivityQueryValue(
    info: Record<string, unknown>,
    state: ChasmActivityState,
    attributeName: string,
    attributeType?: number,
  ): VisibilityQueryValue | VisibilityQueryValue[] | undefined {
    const standard = this.host.activityExecutionQueryValue(info, attributeName);
    if (standard !== undefined) return standard;
    // Stored state: ChasmActivityState.request is the start request this server kept.
    const searchAttributes = state.request.searchAttributes as Temporal.api.common.v1.ISearchAttributes | undefined;
    const payload = searchAttributes?.indexedFields?.[attributeName];
    if (!payload?.data?.byteLength) return undefined;
    try {
      const data = Buffer.from(payload.data).toString('utf8');
      const encoding = payload.metadata?.encoding;
      const value: unknown = encoding && Buffer.from(encoding).toString('utf8') === 'binary/plain' ? data : JSON.parse(data);
      const indexedValueType = temporal.api.enums.v1.IndexedValueType;
      const normalize = (item: unknown): VisibilityQueryValue | undefined => {
        if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) {
          const milliseconds = typeof item === 'string' ? parseDateTimeString(item)
            : typeof item === 'number' ? item / 1_000_000 : Number.NaN;
          return Number.isFinite(milliseconds) ? milliseconds : undefined;
        }
        return typeof item === 'string' || typeof item === 'number' || typeof item === 'boolean' ? item : undefined;
      };
      if (Array.isArray(value)) {
        const values = value.map(normalize).filter((item): item is VisibilityQueryValue => item !== undefined);
        return values.length ? values : undefined;
      }
      return normalize(value);
    } catch {
      return undefined;
    }
  }

  async countActivityExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.ICountActivityExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const queryTime = Date.now();
    const { filter: plan, groupByStatus } = await this.host.parseActivityExecutionCountQueryAsync(
      String(request.query ?? ''), namespace.id, queryTime,
    );
    const filter = this.host.activityExecutionPageQuery(plan);
    const hasLocalPredicate = this.host.activityExecutionQueryHasLocalPredicate(plan.visibilityQuery);
    const chasmMatches = this.host.activityChasmCoordinator
      ? await this.chasmActivityExecutionCountMatches(namespace.id, plan, queryTime)
      : [];
    if (!groupByStatus) {
      const legacyCount = !hasLocalPredicate
        ? await this.host.countVisibilityWorkflows(namespace.id, filter)
        : await this.host.activityExecutionQueryCount(namespace.id, plan, filter);
      return { count: legacyCount + chasmMatches.length, groups: [] };
    }
    const counts = new Map<string, number>();
    if (!hasLocalPredicate) {
      for (const { status: value, count } of await this.host.countVisibilityWorkflowsByStatus(namespace.id, filter)) {
        const group = this.host.activityExecutionStatusGroupValue(value);
        if (group && count > 0) counts.set(group, (counts.get(group) ?? 0) + count);
      }
    } else {
      const queryOptions: StandaloneExecutionQueryOptions = {
        workflowType: standaloneActivityWorkflowType,
        localAttributes: activityExecutionQueryAttributes,
        listInfos: records => this.activityExecutionListInfos(records),
        queryValue: (info, _record, attributeName) => this.host.activityExecutionQueryValue(info, attributeName),
      };
      for await (const match of this.host.standaloneExecutionQueryMatches(namespace.id, plan, filter, queryOptions)) {
        const group = this.host.activityExecutionStatusName(match.info.status);
        if (group) counts.set(group, (counts.get(group) ?? 0) + 1);
      }
    }
    for (const info of chasmMatches) {
      const group = this.host.activityExecutionStatusName(info.status);
      if (group) counts.set(group, (counts.get(group) ?? 0) + 1);
    }
    const enumOrder = temporal.api.enums.v1.ActivityExecutionStatus;
    const ranks: Record<string, number> = {
      Running: enumOrder.ACTIVITY_EXECUTION_STATUS_RUNNING,
      Completed: enumOrder.ACTIVITY_EXECUTION_STATUS_COMPLETED,
      Failed: enumOrder.ACTIVITY_EXECUTION_STATUS_FAILED,
      Canceled: enumOrder.ACTIVITY_EXECUTION_STATUS_CANCELED,
      Terminated: enumOrder.ACTIVITY_EXECUTION_STATUS_TERMINATED,
      TimedOut: enumOrder.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
      Paused: enumOrder.ACTIVITY_EXECUTION_STATUS_PAUSED,
    };
    const responseGroups = [...counts].map(([value, count]) => ({ value, count }))
      .sort((left, right) => ranks[left.value]! - ranks[right.value]!)
      .map(({ value, count }) => ({
        groupValues: [{
          metadata: { encoding: Buffer.from('json/plain') },
          data: Buffer.from(JSON.stringify(value)),
        }],
        count,
      }));
    return { count: responseGroups.reduce((total, group) => total + group.count, 0), groups: responseGroups };
  }

  async activityExecutionListInfos(records: WorkflowRecord[]): Promise<Record<string, unknown>[]> {
    return this.host.workflowRecordListInfos(records, record => this.activityExecutionListInfo(record));
  }

  async withStandaloneActivityGate<Request extends StandaloneActivityGateRequest>(
    request: Request,
    operation: (request: Request) => Promise<unknown>,
    options: { allowWorkflowExecution?: boolean; operatorCommand?: boolean } = {},
  ): Promise<unknown> {
    if (options.allowWorkflowExecution && String(request.workflowId ?? '')) return operation(request);
    const namespaceName = String(request.namespace ?? '');
    if (!this.host.workflowTaskCompletionPaginationConfigProvider.standaloneActivitiesEnabledForNamespace(namespaceName)) {
      throw new RpcError(status.UNIMPLEMENTED, 'Standalone activity is disabled');
    }
    if (options.operatorCommand && !this.host.workflowTaskCompletionPaginationConfigProvider
      .standaloneActivityOperatorCommandsEnabledForNamespace(namespaceName)) {
      throw new RpcError(status.UNIMPLEMENTED, 'Standalone activity operator commands are disabled');
    }
    return operation(request);
  }

  standaloneActivityWorkflowId(activityId: string): string {
    return temporalActivityWorkflowId(activityId);
  }

  async getStandaloneActivityAsync(request: StandaloneActivityRef): Promise<{ record: WorkflowRecord; history: Uint8Array[] }> {
    const record = await this.getStandaloneActivityRecordAsync(request);
    return { record, history: await this.host.asyncStore.listHistory(record) };
  }

  async getStandaloneActivityRecordAsync(request: StandaloneActivityRef): Promise<WorkflowRecord> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const activityId = required(request.activityId, 'activityId');
    const workflowId = this.standaloneActivityWorkflowId(activityId);
    const runId = String(request.runId ?? '');
    const record = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (!record || record.workflowType !== standaloneActivityWorkflowType) {
      throw new RpcError(status.NOT_FOUND, `Activity ${activityId} was not found`);
    }
    return record;
  }

  latestStandaloneActivitySchedule(history: Uint8Array[]): {
    scheduledEvent?: Uint8Array;
    scheduledEventId: number;
    scheduled?: Temporal.api.history.v1.IActivityTaskScheduledEventAttributes;
  } {
    let scheduledEvent: Uint8Array | undefined;
    for (let index = history.length - 1; index >= 0; index--) {
      const data = history[index]!;
      if (historyEventType(data) === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        scheduledEvent = data;
        break;
      }
    }
    const scheduled = scheduledEvent ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
    return {
      ...(scheduledEvent ? { scheduledEvent } : {}),
      scheduledEventId: scheduledEvent ? historyEventId(scheduledEvent) : 0,
      ...(scheduled ? { scheduled } : {}),
    };
  }

  private standaloneActivityInfo(
    record: WorkflowRecord,
    history: Uint8Array[],
    scheduledEvent: Uint8Array | undefined,
    scheduledEventId: number,
    scheduled: Temporal.api.history.v1.IActivityTaskScheduledEventAttributes | undefined,
    includeLastFailure: boolean,
    includeHeartbeatDetails: boolean,
    options: EffectiveActivityOptions,
    heartbeat: ActivityHeartbeatRecord | undefined,
    executionState?: ActivityExecutionStateRecord,
  ): Record<string, unknown> {
    if (!scheduledEvent || !scheduled || scheduledEventId <= 0) throw new RpcError(status.INTERNAL, 'Activity execution has no scheduled event');
    let startCount = 0;
    let latestStarted: Uint8Array | undefined;
    let lastFailureEvent: Uint8Array | undefined;
    let cancelRequest: Uint8Array | undefined;
    let cancelRequested = false;
    let pauseEventId: number | undefined;
    let unpauseEventId: number | undefined;
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
        if (Number(eventAttributes(data, 'activityTaskStartedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId) {
          startCount++;
          latestStarted = data;
        }
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) {
        const attributes = eventAttributes(data, type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
          ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes');
        if (Number(attributes?.scheduledEventId ?? 0) === scheduledEventId) lastFailureEvent = data;
      } else if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) {
        cancelRequest = data;
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED) {
        if (Number(eventAttributes(data, 'activityTaskCancelRequestedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId) {
          cancelRequested = true;
        }
      } else if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED) {
        pauseEventId = historyEventId(data);
      } else if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED) {
        unpauseEventId = historyEventId(data);
      }
    }
    const pauseRequested = pauseEventId !== undefined && (unpauseEventId === undefined || pauseEventId > unpauseEventId);
    const statusValues: Record<WorkflowStatus, number> = {
      running: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_RUNNING,
      completed: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_COMPLETED,
      failed: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_FAILED,
      canceled: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_CANCELED,
      terminated: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_TERMINATED,
      'continued-as-new': temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_RUNNING,
      'timed-out': temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
      paused: temporal.api.enums.v1.ActivityExecutionStatus.ACTIVITY_EXECUTION_STATUS_PAUSED,
    };
    const startedAttributes = latestStarted ? eventAttributes(latestStarted, 'activityTaskStartedEventAttributes') : undefined;
    const startTime = Number(record.startTime);
    const closeTime = record.closeTime ?? undefined;
    const scheduleTime = timestamp(record.startTime);
    const scheduleMilliseconds = record.startTime;
    const historyLastFailure = lastFailureEvent
      ? eventAttributes(lastFailureEvent, historyEventType(lastFailureEvent) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
        ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes')
      : undefined;
    const lastHeartbeatFailure = executionState?.lastFailure
      ? { failure: executionState.lastFailure }
      : historyLastFailure;
    const activityStarted = executionState?.state === 'started';
    const propagatedNexusSerializationContext = record.workflowType === standaloneActivityWorkflowType
      ? workflowStartedSerializationContext(history) : undefined;
    const info: Record<string, unknown> = {
      activityId: scheduled.activityId ?? '',
      runId: record.runId,
      activityType: scheduled.activityType,
      status: statusValues[record.status],
      runState: record.status === 'paused'
        ? PendingActivityState.PENDING_ACTIVITY_STATE_PAUSED
        : cancelRequested
          ? PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
          : pauseRequested
            ? PendingActivityState.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED
          : activityStarted || latestStarted
            ? PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
            : PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED,
      taskQueue: options.taskQueue?.name ?? scheduled.taskQueue?.name ?? record.taskQueue,
      scheduleToCloseTimeout: options.scheduleToCloseTimeout,
      scheduleToStartTimeout: options.scheduleToStartTimeout,
      startToCloseTimeout: options.startToCloseTimeout,
      heartbeatTimeout: options.heartbeatTimeout,
      retryPolicy: options.retryPolicy,
      heartbeatDetails: includeHeartbeatDetails && heartbeat
        ? temporal.api.common.v1.Payloads.decode(heartbeat.details)
        : undefined,
      lastHeartbeatTime: heartbeat ? timestamp(heartbeat.updatedAt) : undefined,
      lastStartedTime: activityStarted && executionState?.startedAt !== undefined
        ? timestamp(executionState.startedAt)
        : executionState?.lastStartedTime !== undefined
          ? timestamp(executionState.lastStartedTime)
          : latestStarted ? decodeHistoryEvent(latestStarted).eventTime : undefined,
      attempt: Number(executionState?.attempt ?? startedAttributes?.attempt ?? (startCount || 1)),
      ...(closeTime === undefined ? {} : { executionDuration: durationSeconds(Math.max(0, closeTime - startTime)) }),
      scheduleTime,
      expirationTime: durationMilliseconds(options.scheduleToCloseTimeout) > 0
        ? timestamp(scheduleMilliseconds + durationMilliseconds(options.scheduleToCloseTimeout)) : undefined,
      closeTime: record.closeTime ? timestamp(record.closeTime) : undefined,
      lastWorkerIdentity: activityStarted
        ? executionState?.identity ?? startedAttributes?.identity ?? ''
        : executionState?.lastWorkerIdentity ?? startedAttributes?.identity ?? '',
      currentRetryInterval: lastFailureEvent || executionState?.lastFailure ? durationSeconds(this.host.activityRetryDelay(
        options.retryPolicy,
        Number(executionState ? executionState.attempt - 1 : startedAttributes?.attempt ?? 1),
        lastHeartbeatFailure?.failure,
      )) : undefined,
      lastAttemptCompleteTime: executionState?.lastAttemptCompleteTime !== undefined
        ? timestamp(executionState.lastAttemptCompleteTime)
        : lastFailureEvent ? decodeHistoryEvent(lastFailureEvent).eventTime : undefined,
      ...(record.stateTransitionCount === undefined ? {} : { stateTransitionCount: record.stateTransitionCount }),
      stateSizeBytes: record.historySizeBytes ?? history.reduce((total, event) => total + event.byteLength, 0),
      searchAttributes: eventAttributes(history[0]!, 'workflowExecutionStartedEventAttributes')?.searchAttributes,
      ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
      header: scheduled.header,
      priority: options.priority ?? scheduled.priority,
      eagerExecutionAccepted: executionState?.eagerExecutionAccepted === true,
      ...(executionState?.startedByPrincipal ? { startedByPrincipal: executionState.startedByPrincipal } : {}),
      ...(executionState?.closedByPrincipal ? { closedByPrincipal: executionState.closedByPrincipal } : {}),
      ...(executionState?.lastWorkerPrincipal ? { lastWorkerPrincipal: executionState.lastWorkerPrincipal } : {}),
      totalHeartbeatCount: heartbeat?.count ?? 0,
      canceledReason: cancelRequest ? eventAttributes(cancelRequest, 'workflowExecutionCancelRequestedEventAttributes')?.cause ?? '' : '',
      startDelay: options.startDelay,
      executionTime: timestamp(record.startTime + durationMilliseconds(options.startDelay)),
      ...(includeLastFailure && lastHeartbeatFailure?.failure ? { lastFailure: lastHeartbeatFailure.failure } : {}),
    };
    return info;
  }

  private standaloneActivityOutcome(record: WorkflowRecord, history: Uint8Array[], scheduledEventId: number): Record<string, unknown> | undefined {
    if (isOpenWorkflow(record.status)) return undefined;
    let terminal: Uint8Array | undefined;
    for (let index = history.length - 1; index >= 0; index--) {
      const data = history[index]!;
      const type = historyEventType(data);
      let terminalScheduledEventId: number | undefined;
      if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED) {
        terminalScheduledEventId = Number(eventAttributes(data, 'activityTaskCompletedEventAttributes')?.scheduledEventId ?? 0);
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED) {
        terminalScheduledEventId = Number(eventAttributes(data, 'activityTaskFailedEventAttributes')?.scheduledEventId ?? 0);
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) {
        terminalScheduledEventId = Number(eventAttributes(data, 'activityTaskTimedOutEventAttributes')?.scheduledEventId ?? 0);
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) {
        terminalScheduledEventId = Number(eventAttributes(data, 'activityTaskCanceledEventAttributes')?.scheduledEventId ?? 0);
      }
      if (terminalScheduledEventId === scheduledEventId) {
        terminal = data;
        break;
      }
    }
    if (!terminal) {
      const workflowTermination = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED);
      if (!workflowTermination) return {};
      const attrs = eventAttributes(workflowTermination, 'workflowExecutionTerminatedEventAttributes');
      return { failure: { message: attrs?.reason ?? 'Activity execution was terminated' } };
    }
    const type = historyEventType(terminal);
    if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED) {
      return { result: eventAttributes(terminal, 'activityTaskCompletedEventAttributes')?.result };
    }
    if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED) {
      const attrs = eventAttributes(terminal, 'activityTaskFailedEventAttributes');
      return { failure: attrs?.failure, retryState: attrs?.retryState };
    }
    if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) {
      const attrs = eventAttributes(terminal, 'activityTaskTimedOutEventAttributes');
      return { failure: attrs?.failure, retryState: attrs?.retryState };
    }
    if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) {
      const attrs = eventAttributes(terminal, 'activityTaskCanceledEventAttributes');
      return {
        failure: {
          message: 'Activity execution was canceled',
          canceledFailureInfo: { details: attrs?.details ?? { payloads: [] } },
        },
      };
    }
    return {};
  }

  private async activityExecutionListInfo(record: WorkflowRecord): Promise<Record<string, unknown>> {
    const history = await this.host.asyncStore.listHistory(record);
    const namespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
    const { scheduledEvent, scheduledEventId, scheduled } = this.latestStandaloneActivitySchedule(history);
    if (!scheduledEvent || !scheduled || scheduledEventId <= 0) {
      throw new RpcError(status.INTERNAL, 'Activity execution has no scheduled event');
    }
    const [options, heartbeat] = await Promise.all([
      this.host.activityOptionsForAsync(record, scheduledEventId, scheduled, history),
      this.host.asyncStore.getActivityHeartbeat(this.host.key(record), scheduledEventId),
    ]);
    const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(record), scheduledEventId);
    const info = this.standaloneActivityInfo(record, history, scheduledEvent, scheduledEventId, scheduled,
      false, false, options, heartbeat, executionState);
    const start = history[0] ? eventAttributes(history[0], 'workflowExecutionStartedEventAttributes') : undefined;
    return {
      activityId: info.activityId,
      runId: record.runId,
      activityType: scheduled?.activityType,
      scheduleTime: info.scheduleTime,
      closeTime: info.closeTime,
      status: info.status,
      searchAttributes: remapSearchAttributePayloads(
        start?.searchAttributes,
        namespace?.customSearchAttributeAliases,
        'to-alias',
      ),
      taskQueue: info.taskQueue,
      stateTransitionCount: info.stateTransitionCount,
      stateSizeBytes: info.stateSizeBytes,
      executionDuration: info.executionDuration,
      executionTime: info.executionTime,
    };
  }

  async requestCancelActivityExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRequestCancelActivityExecutionRequest>,
    principal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const chasmActivity = await this.preferredChasmActivityExecution(request);
    if (chasmActivity) {
      const { execution, state } = chasmActivity;
      const requestId = String(request.requestId ?? '');
      if (requestId && state.lastCancelRequestId === requestId) return {};
      if (this.isChasmActivityClosed(execution, state)) return {};
      const key = this.host.activityChasmCoordinator!.executionKey({
        namespaceId: execution.namespaceId,
        activityId: state.activityId,
        runId: execution.runId,
      });
      if (state.status === 'cancel-requested') {
        if (requestId) {
          await this.host.activityChasmCoordinator!.transition(key, {
            type: 'cancel-requested', now: Date.now(), requestId,
          });
        }
        return {};
      }
      if (state.status === 'started' || state.status === 'reset-requested' ||
        state.status === 'pause-requested' && state.startedAt !== undefined) {
        await this.host.activityChasmCoordinator!.transition(key, {
          type: 'cancel-requested', now: Date.now(), reason: String(request.reason ?? ''),
          ...(requestId ? { requestId } : {}),
        });
      } else {
        await this.host.activityChasmCoordinator!.transition(key, {
          type: 'canceled',
          now: Date.now(),
          details: activityNotStartedCancellationDetails(),
          ...(requestId ? { requestId } : {}),
          ...(principal ? { principal } : {}),
        });
        await this.host.removeChasmActivityMatchingTask(state);
      }
      return {};
    }
    const { record: resolvedRecord } = await this.getStandaloneActivityAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Activity execution was deleted');
      const history = await this.host.asyncStore.listHistory(key);
      if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'cancel', requestId)) return {};
      if (!isOpenWorkflow(record.status)) return {};
      const { scheduledEventId } = this.latestStandaloneActivitySchedule(history);
      if (this.host.activityCancelRequested(history, scheduledEventId)) {
        if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'cancel', requestId);
        return {};
      }
      const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
      const isRunning = await this.host.activityAttemptIsRunningAsync(history, key, scheduledEventId);
      const workerCommandTask = isRunning
        ? this.host.workerCommandTaskForActivity(record, scheduledEventId, executionState)
        : undefined;
      const events: Uint8Array[] = [];
      events.push(historyEvent(record.nextEventId, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
        'activityTaskCancelRequestedEventAttributes', { scheduledEventId, workflowTaskCompletedEventId: 0 }));
      events.push(historyEvent(record.nextEventId + events.length, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        'workflowExecutionCancelRequestedEventAttributes', {
          identity: request.identity ?? '',
          cause: String(request.reason ?? ''),
        }));
      const invalidations: TaskInvalidation[] = [];
      let statusAfterCancel: WorkflowStatus | undefined;
      if (!isRunning) {
        events.push(historyEvent(record.nextEventId + events.length, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
          'activityTaskCanceledEventAttributes', {
            details: activityNotStartedCancellationDetails(),
            latestCancelRequestedEventId: record.nextEventId,
            scheduledEventId,
            startedEventId: 0,
            identity: request.identity ?? '',
          }));
        statusAfterCancel = 'canceled';
        invalidations.push(
          { kind: 'activity', scheduledEventId, includeQueued: true },
          { kind: 'timeout', scheduledEventId, includeQueued: true },
        );
      }
      const retainedState = !isRunning
        ? this.host.retainedActivityExecutionState(record, scheduledEventId, executionState, {
          closedByPrincipal: principal,
        })
        : undefined;
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        events,
        workerCommandTask ? [workerCommandTask] : [],
        statusAfterCancel,
        requestId ? { requestType: 'cancel', requestId } : undefined,
        invalidations,
        retainedState ? { activityExecutionStateUpdate: retainedState } : undefined,
      );
      if (result === 'retry') continue;
      if (result === 'duplicate') return {};
      if (!isRunning && !retainedState) await this.host.asyncStore.clearActivityExecutionState(key, scheduledEventId);
      return {};
    }
    throw new RpcError(status.ABORTED, 'Activity changed while cancellation was being recorded');
  }

  async terminateActivityExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.ITerminateActivityExecutionRequest>,
    principal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const chasmActivity = await this.preferredChasmActivityExecution(request);
    if (chasmActivity) {
      const { execution, state } = chasmActivity;
      const requestId = String(request.requestId ?? '');
      if (requestId && state.lastTerminateRequestId === requestId) return {};
      if (this.isChasmActivityClosed(execution, state)) return {};
      const key = this.host.activityChasmCoordinator!.executionKey({
        namespaceId: execution.namespaceId,
        activityId: state.activityId,
        runId: execution.runId,
      });
      await this.host.activityChasmCoordinator!.transition(key, {
        type: 'terminated', now: Date.now(), reason: String(request.reason ?? ''),
        ...(requestId ? { requestId } : {}),
        ...(principal ? { principal } : {}),
      });
      await this.host.removeChasmActivityMatchingTask(state);
      return {};
    }
    const resolvedRecord = await this.getStandaloneActivityRecordAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Activity execution was deleted');
      if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'terminate', requestId)) return {};
      if (!isOpenWorkflow(record.status)) {
        if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'terminate', requestId);
        return {};
      }
      const history = await this.host.asyncStore.listHistory(key);
      const { scheduledEventId } = this.latestStandaloneActivitySchedule(history);
      const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
      const retainedState = this.host.retainedActivityExecutionState(record, scheduledEventId, executionState, {
        closedByPrincipal: principal,
      });
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
        'workflowExecutionTerminatedEventAttributes', {
          reason: request.reason ?? '',
          identity: request.identity ?? '',
        });
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        [event],
        [],
        'terminated',
        requestId ? { requestType: 'terminate', requestId } : undefined,
        undefined,
        retainedState ? { activityExecutionStateUpdate: retainedState } : undefined,
      );
      if (result === 'retry') continue;
      return {};
    }
    throw new RpcError(status.ABORTED, 'Activity changed while termination was being recorded');
  }

  async deleteActivityExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IDeleteActivityExecutionRequest>): Promise<unknown> {
    const chasmActivity = await this.preferredChasmActivityExecution(request);
    if (chasmActivity) {
      const key = this.host.activityChasmCoordinator!.executionKey({
        namespaceId: chasmActivity.execution.namespaceId,
        activityId: chasmActivity.state.activityId,
        runId: chasmActivity.execution.runId,
      });
      await this.host.activityChasmCoordinator!.delete(key, 'Activity execution deleted');
      await this.host.removeChasmActivityMatchingTask(chasmActivity.state);
      return {};
    }
    const resolvedRecord = await this.getStandaloneActivityRecordAsync(request);
    const key = this.host.key(resolvedRecord);
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Activity execution was already deleted');
      if (isOpenWorkflow(record.status)) {
        const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
          'workflowExecutionTerminatedEventAttributes', {
            // DeleteActivityExecutionRequest carries no reason or identity.
            reason: 'Activity execution deleted',
            identity: '',
          });
        const result = await this.host.asyncStore.appendSignalHistory(key, record.nextEventId, [event], [], 'terminated');
        if (result === 'retry') continue;
      }
      if (await this.host.asyncStore.deleteWorkflow(key)) return {};
    }
    throw new RpcError(status.ABORTED, 'Activity changed while it was being deleted');
  }
}
