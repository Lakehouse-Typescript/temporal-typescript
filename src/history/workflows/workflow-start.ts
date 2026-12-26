/**
 * Starting runs: StartWorkflowExecution, SignalWithStartWorkflowExecution and ExecuteMultiOperation, eager workflow
 * tasks, ID-reuse/conflict policies and errors, request-link and update-callback validation, and the successor runs
 * of retry, cron and continue-as-new.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: a start that loses a race with another write to the same workflow ID (startWorkflow returns false) is
 * re-evaluated and finally fails with ABORTED; a business-ID reuse reservation is taken before the commit, committed
 * after it, and always released.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type { NewTask, WorkflowRecord, WorkflowStart } from '../../domain.js';
import type { AsyncTaskEligibility } from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
  timestamp,
} from '../events.js';
import { type ApiRequest, RpcError, validateIdentifierLength } from '../../transport/grpc.js';
import { validateWorkflowCronSchedule, workflowCronBackoff } from '../cron-workflow.js';
import { validateWorkflowRequestLinks, type WorkflowRequestLinkFields } from '../workflow-links.js';
import {
  durationSeconds,
  historyEventType,
  isOpenWorkflow,
  required,
  requiredWorkflowType,
  timestampMilliseconds,
  validateNonNegativeProtobufDuration,
  validatePolicyValue,
  validateProtobufTimestamp,
  validateTimestampMilliseconds,
} from '../workflow-service-helpers.js';
import { validateTimeSkippingConfig, workflowTimeSkippingStartState } from '../time-skipping/time-skipping-service.js';
import type { BusinessIdReuseReservation } from '../business-id-reuse-limiter.js';
import {
  rolloverAutoResetPoints,
  workflowAutoResetPointsFromHistory,
} from '../workflow-versioning-search-attributes.js';
import { workflowMemoFromHistory, workflowSearchAttributesFromHistory } from '../workflow-execution-info.js';
import {
  ContinueAsNewInitiator,
  RetryState,
  type WorkerDeploymentTarget,
  effectiveWorkflowRunTimeout,
  failureIsRetryable,
  forceCloseEvents,
  isPositiveProtoDuration,
  normalizeProtoDuration,
  validateTaskPriority,
  workflowPriorityFromHistory,
  workflowStartDelayTask,
  workflowRunTimeoutDeadline,
  workflowTaskTimeoutForRun,
  workflowStatus,
  validateWorkflowPayloadSize,
  workflowMemoMessageSize,
  workflowMemoSizeExceedsLimit,
  zeroProtoDuration,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkflowStarts uses; see WorkflowServiceHost. */
export type WorkflowStartsHost = Pick<WorkflowServiceHost,
  | 'asyncStore' | 'buildWorkflowTaskStartedEventAsync' | 'businessIdReuseLimiter' | 'callbacks'
  | 'canWorkerLeaseTaskAsync' | 'checkWorkflowUpdateAdmissionLimits' | 'childCloseTasks'
  | 'enableTestServiceTimeSkipping' | 'getNamespaceAsync' | 'inheritedSessionWorkerLossTimeout' | 'key'
  | 'mapSearchAttributePayloads' | 'parentCloseTasks' | 'reactivateWorkerDeploymentVersionAsync'
  | 'searchAttributeProjectionLimitsForNamespaceId' | 'signalWorkflowExecution' | 'timeSkipping'
  | 'updateWaitStage' | 'updateWorkflowExecution' | 'validateSearchAttributePayloads'
  | 'validateWorkerDeploymentVersionOverrideAsync' | 'workflowCloseActivityWorkerCommandTasks'
  | 'workflowExecutionVersioningInfo' | 'workflowRetryDelay' | 'workflowRetryPolicyWithDefaults'
  | 'workflowSessionBinding' | 'workflowTaskCompletionPagination'
  | 'workflowTaskCompletionPaginationConfigProvider' | 'workflowTaskPollResponse'
  | 'workflowTaskScheduledEvent' | 'workflowUpdateKey' | 'workflowUpdates' | 'workflowVersioningInheritance'
  | 'workflowWrites'
>;

/** The StartWorkflowExecutionResponse a start returns. */
export interface WorkflowStartResponse {
  runId: string;
  firstExecutionRunId: string;
  started: boolean;
  status: number;
  link: Record<string, unknown>;
  eagerWorkflowTask?: Record<string, unknown>;
}

/** Deduplicates, per run, the start requests that a USE_EXISTING conflict policy attached to it. */
const startAttachmentRequestType = 'workflow-start-attachment';

/** Rejects the combinations Temporal rejects (validateWorkflowIdReusePolicy), whether or not a run exists. */
function validateWorkflowIdPolicies(requestedConflictPolicy: unknown, reusePolicy: number): void {
  const { WorkflowIdConflictPolicy, WorkflowIdReusePolicy } = temporal.api.enums.v1;
  const conflictPolicy = Number(requestedConflictPolicy ?? WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED);
  if (conflictPolicy !== WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED &&
    reusePolicy === WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid WorkflowIDReusePolicy: ' +
      'WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy.');
  }
  if (conflictPolicy === WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING &&
    reusePolicy === WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid WorkflowIDReusePolicy: ' +
      'WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy ' +
      'WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING');
  }
}

type UpdateWorkflowExecutionRequest = ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkflowExecutionRequest>;

function normalizeStartDuration(value: unknown, field: string): ReturnType<typeof normalizeProtoDuration> {
  try {
    return normalizeProtoDuration(value, field);
  } catch (error) {
    if (error instanceof RpcError && error.code === status.INVALID_ARGUMENT) {
      const cause = error.message === `${field} cannot be negative` ? 'negative duration'
        : error.message === `${field} seconds and nanos must have matching signs`
          ? 'duration has seconds and nanos with different signs' : undefined;
      if (cause) throw new RpcError(status.INVALID_ARGUMENT,
        `An invalid ${field[0]!.toUpperCase()}${field.slice(1)}Seconds is set on request. cause: ${cause}`);
    }
    throw error;
  }
}

export class WorkflowStarts {
  constructor(private readonly host: WorkflowStartsHost) {}

  async executeMultiOperation(
    request: ApiRequest<Temporal.api.workflowservice.v1.IExecuteMultiOperationRequest>,
    isCancelled: () => boolean = () => false,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const namespace = required(request.namespace, 'namespace');
    const namespaceRecord = await this.host.getNamespaceAsync(namespace);
    const operations = request.operations;
    if (!operations || operations.length !== 2 || !operations[0]?.startWorkflow || !operations[1]?.updateWorkflow) {
      throw new RpcError(status.INVALID_ARGUMENT, 'operations must contain StartWorkflow followed by UpdateWorkflow');
    }
    const startRequest = operations[0].startWorkflow;
    const updateRequest = operations[1].updateWorkflow;
    const validateOperation = <T>(operationIndex: 0 | 1, validate: () => T): T => {
      try {
        return validate();
      } catch (error) {
        if (error instanceof RpcError) throw this.multiOperationExecutionError(error, operationIndex);
        throw error;
      }
    };
    const workflowId = validateOperation(0, () => {
      if (startRequest.cronSchedule) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'operations[0].startWorkflow.cronSchedule cannot be set for ExecuteMultiOperation');
      }
      if (startRequest.requestEagerExecution) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'operations[0].startWorkflow.requestEagerExecution cannot be set for ExecuteMultiOperation');
      }
      if (startRequest.workflowStartDelay != null) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'operations[0].startWorkflow.workflowStartDelay cannot be set for ExecuteMultiOperation');
      }
      this.host.timeSkipping.assertWorkflowTimeSkippingConfigEnabled(namespace, startRequest.timeSkippingConfig);
      if (startRequest.namespace && startRequest.namespace !== namespace) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'Operation namespace must match the ExecuteMultiOperation namespace');
      }
      return required(startRequest.workflowId, 'operations[0].startWorkflow.workflowId');
    });
    if (request.resourceId && request.resourceId !== workflowId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'resourceId must match operations[0].startWorkflow.workflowId');
    }
    const updateBody = validateOperation(1, () => {
      const updateExecution = updateRequest.workflowExecution;
      if (String(updateExecution?.workflowId ?? '') !== workflowId) {
        throw new RpcError(status.INVALID_ARGUMENT, 'StartWorkflow and UpdateWorkflow must target the same workflowId');
      }
      if (String(updateExecution?.runId ?? '') || String(updateRequest.firstExecutionRunId ?? '')) {
        throw new RpcError(status.INVALID_ARGUMENT, 'UpdateWorkflow cannot specify runId or firstExecutionRunId');
      }
      if (updateRequest.namespace && updateRequest.namespace !== namespace) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'Operation namespace must match the ExecuteMultiOperation namespace');
      }
      const body = updateRequest.request;
      if (!body) throw new RpcError(status.INVALID_ARGUMENT, 'UpdateWorkflow request is required');
      this.ensureWorkflowUpdateId(body);
      required(body.input?.name, 'operations[1].updateWorkflow.request.input.name');
      this.host.updateWaitStage(updateRequest.waitPolicy?.lifecycleStage, true);
      this.validateWorkflowUpdateCallbacks(body, namespaceRecord.name);
      return body;
    });

    let startResponse: WorkflowStartResponse;
    try {
      startResponse = await this.startWorkflowExecution(
        { ...startRequest, namespace }, undefined, undefined, updateRequest,
      );
    } catch (error) {
      if (error instanceof RpcError) throw this.multiOperationExecutionError(error, 0);
      throw error;
    }
    let updateResponse: unknown;
    try {
      updateResponse = await this.host.updateWorkflowExecution({
        namespace,
        workflowExecution: { workflowId, runId: startResponse.runId },
        request: updateBody,
        waitPolicy: updateRequest.waitPolicy,
        identity: startRequest.identity ?? '',
      }, isCancelled, signal);
    } catch (error) {
      if (error instanceof RpcError) throw this.multiOperationExecutionError(error, 1);
      throw error;
    }
    const finalRecord = await this.host.asyncStore.getWorkflow({
      namespaceId: (await this.host.getNamespaceAsync(namespace)).id,
      workflowId,
      runId: String(startResponse.runId),
    });
    if (finalRecord) startResponse.status = workflowStatus(finalRecord.status);
    return { responses: [{ startWorkflow: startResponse }, { updateWorkflow: updateResponse }] };
  }

  ensureWorkflowUpdateId(request: Temporal.api.update.v1.IRequest): string {
    const meta = request.meta;
    if (!meta || typeof meta !== 'object' || Array.isArray(meta)) {
      return required(undefined, 'request.meta.updateId');
    }
    if (meta.updateId == null || meta.updateId === '') meta.updateId = randomUUID();
    return required(meta.updateId, 'request.meta.updateId');
  }

  private multiOperationExecutionError(error: RpcError, failedOperationIndex: 0 | 1): RpcError {
    const abortedStatus = {
      code: status.ABORTED,
      message: 'Operation aborted because another operation failed to start.',
      details: [{
        typeUrl: 'type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted',
        value: temporal.api.failure.v1.MultiOperationExecutionAborted.encode({}).finish(),
      }],
    };
    const failedStatus = {
      code: error.code,
      message: error.message,
      details: error.protoDetails.map(detail => ({ typeUrl: detail.typeUrl, value: detail.value })),
    };
    const detail = temporal.api.errordetails.v1.MultiOperationExecutionFailure.encode({
      statuses: failedOperationIndex === 0
        ? [failedStatus, abortedStatus]
        : [abortedStatus, failedStatus],
    }).finish();
    return new RpcError(error.code, 'Update-with-Start could not be executed.', [{
      typeUrl: 'type.googleapis.com/temporal.api.errordetails.v1.MultiOperationExecutionFailure',
      value: detail,
    }]);
  }

  async startWorkflowExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IStartWorkflowExecutionRequest>,
    initialSignal?: { name: string; input: unknown; header?: unknown; links?: readonly unknown[] | null | undefined },
    parent?: {
      namespaceId: string;
      namespace: string;
      workflowId: string;
      runId: string;
      initiatedEventId: number;
      /** The parent's root workflow; a top-level parent is its own root. */
      rootExecution?: { workflowId: string; runId: string };
      versioningRevisionNumber?: number;
      inheritedPinnedVersion?: WorkerDeploymentTarget;
      inheritedAutoUpgradeInfo?: Record<string, unknown>;
    },
    initialUpdateRequest?: UpdateWorkflowExecutionRequest,
  ): Promise<WorkflowStartResponse> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const executionLimits = this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowExecutionLimitsForNamespace(namespace.name);
    validateWorkflowPayloadSize(request.input, executionLimits.blobSizeLimitWarnBytes,
      executionLimits.blobSizeLimitErrorBytes);
    if (workflowMemoSizeExceedsLimit(workflowMemoMessageSize(request.memo),
      executionLimits.memoSizeLimitWarnBytes, executionLimits.memoSizeLimitErrorBytes)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Memo size exceeds limit.');
    }
    const conflictPolicies = temporal.api.enums.v1.WorkflowIdConflictPolicy;
    const reusePolicies = temporal.api.enums.v1.WorkflowIdReusePolicy;
    const conflictPolicy = validatePolicyValue(
      request.workflowIdConflictPolicy,
      'workflowIdConflictPolicy',
      conflictPolicies.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
      [
        conflictPolicies.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED,
        conflictPolicies.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
        conflictPolicies.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
        conflictPolicies.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
      ],
    );
    const reusePolicy = validatePolicyValue(
      request.workflowIdReusePolicy,
      'workflowIdReusePolicy',
      temporal.api.enums.v1.WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
      [
        reusePolicies.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
        reusePolicies.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
        reusePolicies.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
        reusePolicies.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
        reusePolicies.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
      ],
    );
    // A child's start carries the policies its parent's command set, which Temporal does not check together.
    if (!parent) validateWorkflowIdPolicies(request.workflowIdConflictPolicy, reusePolicy);
    const onConflictOptions = request.onConflictOptions;
    if (onConflictOptions?.attachCompletionCallbacks && !onConflictOptions.attachRequestId) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'attaching request ID is required for attaching completion callbacks');
    }
    const retryPolicy = this.host.workflowRetryPolicyWithDefaults(request.retryPolicy ?? undefined);
    request.searchAttributes = await this.host.mapSearchAttributePayloads(
      namespace.id, request.searchAttributes, 'to-field', 'searchAttributes',
    );
    await this.host.validateSearchAttributePayloads(namespace.id, request.searchAttributes, 'searchAttributes');
    validateTaskPriority(request.priority, 'priority');
    this.host.callbacks.validateCompletionCallbacks(
      request.completionCallbacks,
      namespace.name,
      0,
      this.host.workflowTaskCompletionPaginationConfigProvider
        .workflowEnabledCallbackKindsForNamespace(namespace.name),
    );
    this.validateRequestLinks(request, namespace.name);
    const validatedTimeSkippingConfig = validateTimeSkippingConfig(request.timeSkippingConfig, 'timeSkippingConfig');
    const timeSkippingConfig = this.host.enableTestServiceTimeSkipping
      ? { ...(validatedTimeSkippingConfig ?? {}), enabled: validatedTimeSkippingConfig?.enabled ?? true }
      : validatedTimeSkippingConfig;
    const publicStart = !parent && !initialSignal && !initialUpdateRequest;
    if (publicStart && !request.workflowType?.name) {
      throw new RpcError(status.INVALID_ARGUMENT, 'WorkflowType is not set on request.');
    }
    if (publicStart && !request.taskQueue?.name) throw new RpcError(status.INVALID_ARGUMENT, 'missing task queue name');
    const normalizeDuration = publicStart ? normalizeStartDuration : normalizeProtoDuration;
    const workflowExecutionTimeout = parent
      ? request.workflowExecutionTimeout
      : normalizeDuration(request.workflowExecutionTimeout, 'workflowExecutionTimeout');
    const workflowRunTimeoutInput = parent
      ? request.workflowRunTimeout
      : normalizeDuration(request.workflowRunTimeout, 'workflowRunTimeout');
    const workflowTaskTimeoutInput = parent
      ? request.workflowTaskTimeout
      : normalizeDuration(request.workflowTaskTimeout, 'workflowTaskTimeout');
    const workflowStartDelay = parent
      ? request.workflowStartDelay
      : normalizeDuration(request.workflowStartDelay, 'workflowStartDelay');
    if (!parent) {
      if (request.cronSchedule && request.workflowStartDelay != null) {
        throw new RpcError(status.INVALID_ARGUMENT, 'CronSchedule and WorkflowStartDelay may not be used together.');
      }
    }
    if (request.cronSchedule) validateWorkflowCronSchedule(String(request.cronSchedule));
    const timeSkippingStatePropagation = request.timeSkippingStatePropagation;
    if (timeSkippingStatePropagation != null &&
      (typeof timeSkippingStatePropagation !== 'object' || Array.isArray(timeSkippingStatePropagation))) {
      throw new RpcError(status.INVALID_ARGUMENT, 'timeSkippingStatePropagation must be an object');
    }
    const initialSkippedDuration = validateNonNegativeProtobufDuration(
      timeSkippingStatePropagation?.initialSkippedDuration,
      'timeSkippingStatePropagation.initialSkippedDuration',
    );
    if (timeSkippingStatePropagation?.fastForwardTargetTime != null) {
      validateProtobufTimestamp(timeSkippingStatePropagation.fastForwardTargetTime,
        'timeSkippingStatePropagation.fastForwardTargetTime');
    }
    const initialSkippedDurationMs = durationMilliseconds(initialSkippedDuration);
    if (namespace.state !== 1) throw new RpcError(status.FAILED_PRECONDITION, `Namespace ${namespace.name} is deprecated`);
    const workflowId = required(request.workflowId, 'workflowId');
    const workflowType = requiredWorkflowType(request.workflowType, 'workflowType');
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    const reactivationCandidate = await this.host.validateWorkerDeploymentVersionOverrideAsync(
      namespace.id,
      taskQueue,
      request.versioningOverride,
    );
    const requestId = request.requestId || randomUUID();
    const previousRequest = await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, requestId);
    // As in Temporal (respondToRetriedRequest), a retried start reports the run it started; a
    // signal-with-start retry signals the running run and reports started=false.
    if (previousRequest) return this.workflowStartResponse(namespace.name, previousRequest, !initialSignal);
    const runId = randomUUID();
    const wallClockTime = Date.now();
    const testServiceState = this.host.enableTestServiceTimeSkipping
      ? await this.host.asyncStore.getTestServiceTimeSkippingState(wallClockTime) : undefined;
    const startedAt = Math.max(wallClockTime, testServiceState?.currentTime ?? wallClockTime) + initialSkippedDurationMs;
    validateTimestampMilliseconds(startedAt, 'workflow start time');
    validateTimeSkippingConfig(timeSkippingConfig, 'timeSkippingConfig', startedAt);
    const executionTimeoutMs = durationMilliseconds(workflowExecutionTimeout);
    const workflowRunTimeout = effectiveWorkflowRunTimeout(workflowRunTimeoutInput, workflowExecutionTimeout);
    // A Signal-With-Start that creates a run records its signal with the requested start delay;
    // Update-With-Start rejects a start delay.
    const cronBackoff = request.cronSchedule
      ? workflowCronBackoff(String(request.cronSchedule), startedAt, startedAt) ?? 0 : 0;
    const startDelayMs = initialUpdateRequest
      ? 0
      : Math.max(cronBackoff, durationMilliseconds(workflowStartDelay));
    // As in Temporal (overrideWorkflowTaskTimeout): default 10s, capped at 120s and at the run timeout.
    const workflowTaskTimeout = workflowTaskTimeoutForRun(workflowTaskTimeoutInput, workflowRunTimeout);
    const key = { namespaceId: namespace.id, workflowId, runId };
    const startedEvent = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: workflowType },
      taskQueue: { name: taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
      input: request.input,
      workflowExecutionTimeout,
      workflowRunTimeout,
      workflowTaskTimeout,
      identity: request.identity ?? '',
      workflowId,
      originalExecutionRunId: runId,
      firstExecutionRunId: runId,
      ...(parent ? {
        parentWorkflowNamespace: parent.namespace,
        parentWorkflowNamespaceId: parent.namespaceId,
        parentWorkflowExecution: { workflowId: parent.workflowId, runId: parent.runId },
        parentInitiatedEventId: parent.initiatedEventId,
        // As in Temporal, a child has the same root workflow as its parent.
        rootWorkflowExecution: parent.rootExecution ?? { workflowId: parent.workflowId, runId: parent.runId },
        ...(parent.inheritedPinnedVersion ? { inheritedPinnedVersion: parent.inheritedPinnedVersion } : {}),
        ...(parent.inheritedAutoUpgradeInfo ? { inheritedAutoUpgradeInfo: parent.inheritedAutoUpgradeInfo } : {}),
      } : {}),
      attempt: 1,
      ...(executionTimeoutMs > 0 ? { workflowExecutionExpirationTime: timestamp(startedAt + executionTimeoutMs) } : {}),
      requestId,
      retryPolicy,
      priority: request.priority,
      cronSchedule: request.cronSchedule ?? '',
      ...(request.cronSchedule ? { initiator: ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE } : {}),
      firstWorkflowTaskBackoff: startDelayMs > 0
        ? (cronBackoff > 0 ? durationSeconds(startDelayMs) : workflowStartDelay) : durationSeconds(0),
      memo: request.memo,
      searchAttributes: request.searchAttributes,
      header: request.header,
      completionCallbacks: request.completionCallbacks,
      ...(request.propagatedNexusSerializationContext
        ? { propagatedNexusSerializationContext: request.propagatedNexusSerializationContext } : {}),
      versioningOverride: request.versioningOverride,
      ...(request.continuedFailure !== undefined ? { continuedFailure: request.continuedFailure } : {}),
      ...(request.lastCompletionResult !== undefined ? { lastCompletionResult: request.lastCompletionResult } : {}),
      timeSkippingConfig,
      timeSkippingStatePropagation,
    }, startedAt, { userMetadata: request.userMetadata, links: request.links });
    const signalEvent = initialSignal ? historyEvent(
      2,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      'workflowExecutionSignaledEventAttributes',
      {
        signalName: required(initialSignal.name, 'signalName'),
        input: initialSignal.input,
        identity: request.identity ?? '',
        header: initialSignal.header,
        requestId,
      },
      startedAt,
      { links: initialSignal.links ?? [] },
    ) : undefined;
    const initialUpdateBody = initialUpdateRequest?.request;
    const initialUpdateId = initialUpdateBody ? required(initialUpdateBody.meta?.updateId, 'request.meta.updateId') : '';
    if (initialUpdateBody && initialUpdateId) {
      this.host.checkWorkflowUpdateAdmissionLimits(namespace.name, initialUpdateId, initialUpdateBody, {
        total: 0,
        inFlight: 0,
        payloadBytes: 0,
      });
    }
    const initialUpdateAdmittedAt = startedAt;
    const taskScheduledEventId = 1 + Number(Boolean(signalEvent)) + Number(startDelayMs === 0);
    const record: WorkflowRecord = {
      ...key, workflowType, taskQueue, status: 'running',
      stickyTaskQueue: '', stickyScheduleToStartTimeoutMs: 0,
      nextEventId: taskScheduledEventId + 1, startTime: startedAt, closeTime: null,
      versioningRevisionNumber: parent?.versioningRevisionNumber ?? 0,
    };
    const scheduledEvent = startDelayMs > 0 ? undefined : await this.host.workflowTaskScheduledEvent(
      taskScheduledEventId, record, 1, workflowTaskTimeout,
    );
    const additionalTasks: NewTask[] = [];
    if (startDelayMs > 0) additionalTasks.push(workflowStartDelayTask(key, startedAt + startDelayMs));
    const runTimeoutDeadline = workflowRunTimeoutDeadline(
      startedAt,
      workflowRunTimeout,
      startDelayMs,
      executionTimeoutMs > 0 ? startedAt + executionTimeoutMs : 0,
    );
    if (runTimeoutDeadline !== undefined) additionalTasks.push({
      ...key, kind: 'timeout', taskQueue: '', scheduledEventId: 1,
      timeoutType: 'workflow-run', availableAt: runTimeoutDeadline,
    });
    if (executionTimeoutMs > 0) additionalTasks.push({
      ...key, kind: 'timeout', taskQueue: '', scheduledEventId: 1,
      timeoutType: 'workflow-execution', availableAt: startedAt + executionTimeoutMs,
    });
    const events = [
      startedEvent,
      ...(signalEvent ? [signalEvent] : []),
      ...(scheduledEvent ? [scheduledEvent] : []),
    ];
    const initialUpdateStorageKey = initialUpdateBody
      ? this.host.workflowUpdateKey(key, initialUpdateId)
      : undefined;
    const startInput = {
      ...key,
      requestId,
      workflowType,
      taskQueue,
      startedAt,
      events,
      taskScheduledEventId,
      versioningRevisionNumber: record.versioningRevisionNumber ?? 0,
      additionalTasks,
      ...(startDelayMs > 0 ? { scheduleWorkflowTask: false } : {}),
    };
    const preRegisterInitialUpdate = (): void => {
      if (!initialUpdateBody || !initialUpdateStorageKey) return;
      this.host.workflowUpdates.set(initialUpdateStorageKey, {
        key,
        updateId: initialUpdateId,
        request: initialUpdateBody,
        requestPayloadInRegistry: true,
        admittedAt: initialUpdateAdmittedAt,
        stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
        waiters: 1,
        preRegisteredWaiter: true,
      });
    };
    const clearInitialUpdate = (): void => {
      if (initialUpdateStorageKey) this.host.workflowUpdates.delete(initialUpdateStorageKey);
    };
    const terminateExisting = conflictPolicy === conflictPolicies.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING ||
      reusePolicy === reusePolicies.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING;
    let created = false;
    let businessIdReuseReservation: BusinessIdReuseReservation | undefined;
    try {
      for (let attempt = 0; attempt < 16; attempt += 1) {
        const duplicate = await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, requestId);
        if (duplicate) return this.workflowStartResponse(namespace.name, duplicate, !initialSignal);
        const current = await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
        // As in Temporal, a retried request finds the run it was attached to, even one that has closed since.
        if (current && onConflictOptions?.attachRequestId && await this.host.asyncStore.hasActivityExecutionRequest(
          this.host.key(current), startAttachmentRequestType, requestId,
        )) return this.workflowStartResponse(namespace.name, current, false, { attachedRequestId: requestId });
        if (current && isOpenWorkflow(current.status)) {
          if (conflictPolicy === conflictPolicies.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING) {
            if (initialSignal) {
              try {
                await this.host.signalWorkflowExecution({
                  namespace: namespace.name,
                  workflowExecution: { workflowId, runId: current.runId },
                  signalName: initialSignal.name,
                  input: initialSignal.input,
                  header: initialSignal.header,
                  links: initialSignal.links,
                  identity: request.identity,
                  requestId,
                  bypassWorkflowStartDelay: true,
                });
              } catch (error) {
                if (error instanceof RpcError &&
                  (error.code === status.NOT_FOUND || error.code === status.FAILED_PRECONDITION)) continue;
                throw error;
              }
            }
            if (onConflictOptions && !await this.attachStartToRunningWorkflow(namespace.name, current, request, requestId)) {
              continue;
            }
            return this.workflowStartResponse(namespace.name, current, false,
              onConflictOptions?.attachRequestId ? { attachedRequestId: requestId } : {});
          }
          if (!terminateExisting) {
            throw await this.executionAlreadyStartedError(current, `Workflow ${workflowId} is already running`, 'workflow');
          }
          businessIdReuseReservation ??= this.host.businessIdReuseLimiter?.reserve(
            namespace.id, namespace.name, workflowId, 'workflow',
          );

          const currentKey = this.host.key(current);
          this.validateInitialSignal(namespace.name, initialSignal);
          preRegisterInitialUpdate();
          try {
            // A signal buffered between these reads and the commit would be lost (see WorkflowWriteSerializer).
            created = await this.host.workflowWrites.run(currentKey, async () => {
              const currentHistory = await this.host.asyncStore.listHistory(currentKey);
              const events = forceCloseEvents(
                currentHistory, await this.host.asyncStore.listBufferedWorkflowEvents(currentKey), current.nextEventId,
              );
              events.push(historyEvent(
                current.nextEventId + events.length,
                EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
                'workflowExecutionTerminatedEventAttributes',
                {
                  // As in Temporal (common.TerminateIfRunningReason / TerminateIfRunningDetailsTemplate).
                  reason: 'TerminateIfRunning WorkflowIdReusePolicy',
                  details: {
                    payloads: [{
                      metadata: { encoding: Buffer.from('json/plain') },
                      data: Buffer.from(JSON.stringify(`terminated by new runID: ${runId}`)),
                    }],
                  },
                  identity: 'history-service',
                  cause: 0,
                },
                startedAt,
              ));
              return this.host.asyncStore.terminateWorkflowAndStartSuccessor(
                currentKey,
                current.nextEventId,
                events,
                [
                  ...await this.host.workflowCloseActivityWorkerCommandTasks(current, currentHistory),
                  ...this.host.childCloseTasks(current, currentHistory),
                  ...this.host.parentCloseTasks(current, currentHistory.concat(events)),
                ],
                startInput,
              );
            });
          } catch (error) {
            if (initialUpdateStorageKey) {
              try {
                if (!await this.host.asyncStore.getWorkflow(key)) clearInitialUpdate();
              } catch { /* Removing stale provisional state is best effort. */ }
            }
            throw error;
          }
          if (created) {
            this.host.workflowTaskCompletionPagination.clearWorkflow(current.namespaceId, current.workflowId, current.runId);
            break;
          }
          clearInitialUpdate();
          continue;
        }
        if (current && reusePolicy === reusePolicies.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE) {
          throw await this.executionAlreadyStartedError(current, `Workflow ${workflowId} has already been used`, 'workflow');
        }
        if (current && reusePolicy === reusePolicies.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY &&
          current.status === 'completed') {
          throw await this.executionAlreadyStartedError(current, `Workflow ${workflowId} has already completed`, 'workflow');
        }
        if (current && this.host.workflowTaskCompletionPaginationConfigProvider
          .workflowIdReuseStartTimeValidationEnabledForNamespace(namespace.name)) {
          const minimumIntervalMs = this.host.workflowTaskCompletionPaginationConfigProvider
            .workflowIdReuseMinimalIntervalForNamespace(namespace.name);
          if (Date.now() - current.startTime < minimumIntervalMs) {
            throw this.workflowIdReuseStartTimeValidationError(workflowId, minimumIntervalMs);
          }
        }
        businessIdReuseReservation ??= this.host.businessIdReuseLimiter?.reserve(
          namespace.id, namespace.name, workflowId, 'workflow',
        );

        this.validateInitialSignal(namespace.name, initialSignal);
        preRegisterInitialUpdate();
        try {
          created = await this.host.asyncStore.startWorkflow(startInput);
        } catch (error) {
          const duplicate = await Promise.resolve()
            .then(() => this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, requestId))
            .catch(() => undefined);
          if (duplicate) {
            clearInitialUpdate();
            return this.workflowStartResponse(namespace.name, duplicate, !initialSignal);
          }
          if (initialUpdateStorageKey) {
            try {
              if (!await this.host.asyncStore.getWorkflow(key)) clearInitialUpdate();
            } catch { /* Removing stale provisional state is best effort. */ }
          }
          throw error;
        }
        if (created) break;
        clearInitialUpdate();
      }
      if (!created) throw new RpcError(status.ABORTED, `Workflow ${workflowId} changed while its start was being recorded`);
      businessIdReuseReservation?.commit();
      await this.host.reactivateWorkerDeploymentVersionAsync(reactivationCandidate);
      const eagerWorkflowTask = await this.eagerWorkflowTask(request, record, {
        taskScheduledEventId,
        initialSignal: Boolean(initialSignal),
        parent: Boolean(parent),
        startDelayMs,
      });
      return this.workflowStartResponse(namespace.name, record, true, {
        ...(eagerWorkflowTask ? { eagerWorkflowTask } : {}), firstExecutionRunId: runId,
      });
    } finally {
      businessIdReuseReservation?.release();
    }
  }

  /**
   * Applies the onConflictOptions of a USE_EXISTING start to the running workflow. As in Temporal, one
   * WORKFLOW_EXECUTION_OPTIONS_UPDATED event carries the request ID, completion callbacks and links. Returns false when
   * the run closed first, so that the start is decided again.
   */
  private async attachStartToRunningWorkflow(
    namespaceName: string,
    current: WorkflowRecord,
    request: ApiRequest<Temporal.api.workflowservice.v1.IStartWorkflowExecutionRequest>,
    requestId: string,
  ): Promise<boolean> {
    const { attachRequestId, attachCompletionCallbacks, attachLinks } = request.onConflictOptions ?? {};
    const completionCallbacks = attachCompletionCallbacks ? request.completionCallbacks ?? [] : [];
    const links = attachLinks ? request.links ?? [] : [];
    if (!attachRequestId && links.length === 0) return true;
    const key = this.host.key(current);
    return this.host.workflowWrites.run(key, async () => {
      for (let attempt = 0; attempt < 32; attempt += 1) {
        const record = await this.host.asyncStore.getWorkflow(key);
        if (!record || !isOpenWorkflow(record.status)) return false;
        if (completionCallbacks.length > 0) {
          this.host.callbacks.validateCompletionCallbacks(
            completionCallbacks,
            namespaceName,
            (await this.host.asyncStore.listCallbackDeliveries(key)).length,
            this.host.workflowTaskCompletionPaginationConfigProvider.workflowEnabledCallbackKindsForNamespace(namespaceName),
          );
        }
        const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
          'workflowExecutionOptionsUpdatedEventAttributes', {
            ...(attachRequestId ? { attachedRequestId: requestId } : {}),
            ...(completionCallbacks.length > 0 ? { attachedCompletionCallbacks: completionCallbacks } : {}),
            identity: request.identity ?? '',
          }, Date.now(), { links });
        const result = await this.host.asyncStore.appendSignalHistory(key, record.nextEventId, [event], [], undefined,
          attachRequestId ? { requestType: startAttachmentRequestType, requestId } : undefined);
        if (result !== 'retry') return true;
      }
      throw new RpcError(status.ABORTED, 'Workflow changed while the start request was being attached to it');
    });
  }

  async reserveWorkflowBusinessIdReuse(
    namespaceId: string,
    workflowId: string,
  ): Promise<BusinessIdReuseReservation | undefined> {
    if (!this.host.businessIdReuseLimiter) return undefined;
    const namespace = await this.host.asyncStore.getNamespaceById(namespaceId);
    return this.host.businessIdReuseLimiter.reserve(
      namespaceId,
      namespace?.name ?? namespaceId,
      workflowId,
      'workflow',
    );
  }

  async startWorkflowExecutionRpc(
    request: ApiRequest<Temporal.api.workflowservice.v1.IStartWorkflowExecutionRequest>,
  ): Promise<unknown> {
    this.host.timeSkipping.assertWorkflowTimeSkippingConfigEnabled(String(request.namespace ?? ''), request.timeSkippingConfig);
    return this.startWorkflowExecution(request);
  }

  async signalWithStartWorkflowExecution(request: ApiRequest<Temporal.api.workflowservice.v1.ISignalWithStartWorkflowExecutionRequest>): Promise<unknown> {
    this.host.timeSkipping.assertWorkflowTimeSkippingConfigEnabled(String(request.namespace ?? ''), request.timeSkippingConfig);
    const conflictPolicy = temporal.api.enums.v1.WorkflowIdConflictPolicy;
    const reusePolicy = temporal.api.enums.v1.WorkflowIdReusePolicy;
    const requestedConflictPolicy = validatePolicyValue(
      request.workflowIdConflictPolicy,
      'workflowIdConflictPolicy',
      conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED,
      [
        conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED,
        conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
        conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
        conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
      ],
    );
    const requestedReusePolicy = validatePolicyValue(
      request.workflowIdReusePolicy,
      'workflowIdReusePolicy',
      reusePolicy.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
      [
        reusePolicy.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
        reusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
        reusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
        reusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
        reusePolicy.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
      ],
    );
    const effectiveConflictPolicy = requestedConflictPolicy === conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
      ? requestedReusePolicy === reusePolicy.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING
        ? conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
        : conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
      : requestedConflictPolicy;

    if (effectiveConflictPolicy !== conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED &&
      effectiveConflictPolicy !== conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING &&
      effectiveConflictPolicy !== conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING &&
      effectiveConflictPolicy !== conflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_FAIL) {
      throw new RpcError(status.INVALID_ARGUMENT, `Invalid workflowIdConflictPolicy ${effectiveConflictPolicy}`);
    }

    const requestId = String(request.requestId || randomUUID());
    const response = await this.startWorkflowExecution({
      ...request,
      requestId,
      workflowIdConflictPolicy: effectiveConflictPolicy,
    }, {
      name: request.signalName ?? '', // required() below rejects an empty name, as it did an unset one
      input: request.signalInput,
      header: request.header,
      links: request.links ?? undefined,
    });
    return {
      runId: response.runId,
      firstExecutionRunId: response.firstExecutionRunId,
      started: response.started,
      signalLink: this.workflowSignalLink(
        String(request.namespace ?? ''),
        String(request.workflowId ?? ''),
        String(response.runId ?? ''),
        requestId,
      ),
    };
  }

  workflowSignalLink(namespace: string, workflowId: string, runId: string, requestId: string): Record<string, unknown> {
    return {
      workflowEvent: {
        namespace,
        workflowId,
        runId,
        requestIdRef: {
          requestId,
          eventType: EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
        },
      },
    };
  }

  private validateInitialSignal(namespaceName: string, initialSignal: { input: unknown } | undefined): void {
    if (!initialSignal) return;
    const limits = this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowExecutionLimitsForNamespace(namespaceName);
    validateWorkflowPayloadSize(initialSignal.input, limits.blobSizeLimitWarnBytes, limits.blobSizeLimitErrorBytes);
  }

  private async workflowStartResponse(
    namespaceName: string,
    record: WorkflowRecord,
    started: boolean,
    options: { eagerWorkflowTask?: Record<string, unknown>; firstExecutionRunId?: string; attachedRequestId?: string } = {},
  ): Promise<WorkflowStartResponse> {
    const { eagerWorkflowTask, firstExecutionRunId, attachedRequestId } = options;
    const startEvent = firstExecutionRunId === undefined
      ? await this.host.asyncStore.getHistoryEvent(this.host.key(record), 1)
      : undefined;
    const attributes = startEvent ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    return {
      runId: record.runId,
      firstExecutionRunId: firstExecutionRunId ?? attributes?.firstExecutionRunId ?? record.runId,
      started,
      status: workflowStatus(record.status),
      // As in Temporal, the link names the event this request wrote, or else the start of the run it found.
      link: {
        workflowEvent: {
          namespace: namespaceName,
          workflowId: record.workflowId,
          runId: record.runId,
          ...(attachedRequestId ? {
            requestIdRef: {
              requestId: attachedRequestId, eventType: EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
            },
          } : { eventRef: { eventId: 1, eventType: EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED } }),
        },
      },
      ...(eagerWorkflowTask ? { eagerWorkflowTask } : {}),
    };
  }

  async executionAlreadyStartedError(
    record: WorkflowRecord,
    message: string,
    executionType: 'workflow' | 'activity' | 'nexus',
  ): Promise<RpcError> {
    const startEventData = await this.host.asyncStore.getHistoryEvent(this.host.key(record), 1);
    const startEvent = startEventData &&
      historyEventType(startEventData) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
      ? startEventData
      : undefined;
    const attributes = startEvent
      ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes')
      : undefined;
    const startRequestId = record.startRequestId ?? '';
    const typeUrl = executionType === 'workflow'
      ? 'type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure'
      : executionType === 'activity'
        ? 'type.googleapis.com/temporal.api.errordetails.v1.ActivityExecutionAlreadyStartedFailure'
        : 'type.googleapis.com/temporal.api.errordetails.v1.NexusOperationExecutionAlreadyStartedFailure';
    const failure = executionType === 'workflow'
      ? temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure.encode({
        startRequestId,
        runId: record.runId,
        firstExecutionRunId: String(attributes?.firstExecutionRunId ?? record.runId),
      }).finish()
      : executionType === 'activity'
        ? temporal.api.errordetails.v1.ActivityExecutionAlreadyStartedFailure.encode({ startRequestId, runId: record.runId }).finish()
        : temporal.api.errordetails.v1.NexusOperationExecutionAlreadyStartedFailure.encode({ startRequestId, runId: record.runId }).finish();
    return new RpcError(status.ALREADY_EXISTS, message, [{
      typeUrl,
      value: failure,
    }]);
  }

  private workflowIdReuseStartTimeValidationError(workflowId: string, minimumIntervalMs: number): RpcError {
    const detail = temporal.api.errordetails.v1.ResourceExhaustedFailure.encode({
      cause: temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
      scope: temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
    }).finish();
    return new RpcError(status.RESOURCE_EXHAUSTED,
      `Workflow ${workflowId} was started too recently for reuse; wait at least ${minimumIntervalMs} milliseconds before starting another run`, [{
        typeUrl: 'type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure',
        value: detail,
      }]);
  }

  private async eagerWorkflowTask(
    request: ApiRequest<Temporal.api.workflowservice.v1.IStartWorkflowExecutionRequest>,
    record: WorkflowRecord,
    options: { taskScheduledEventId: number; initialSignal: boolean; parent: boolean; startDelayMs: number },
  ): Promise<Record<string, unknown> | undefined> {
    if (!request.requestEagerExecution || options.initialSignal || options.parent || options.startDelayMs > 0) return undefined;
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    if (!this.host.workflowTaskCompletionPaginationConfigProvider
      .eagerWorkflowStartEnabledForNamespace(namespace.name)) return undefined;
    const key = this.host.key(record);
    if (await this.host.asyncStore.countQueuedTasks(namespace.id, record.taskQueue, 'workflow') !== 1 ||
      await this.host.asyncStore.countQueuedTasks(namespace.id, record.taskQueue, 'workflow-query') !== 0) return undefined;

    const workerDeploymentOptions = request.eagerWorkerDeploymentOptions ?? undefined;
    const workerControlTaskQueue = request.eagerWorkerCapabilities?.supportsWorkflowHeartbeatNotification
      ? String(request.eagerWorkerControlTaskQueue ?? '') : '';
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const canLease: AsyncTaskEligibility = async (task, workflow, transaction) =>
      task.namespaceId === key.namespaceId && task.workflowId === key.workflowId && task.runId === key.runId &&
      task.kind === 'workflow' && task.scheduledEventId === options.taskScheduledEventId &&
      await this.host.canWorkerLeaseTaskAsync(namespace.id, task, workflow, workerDeploymentOptions, undefined,
        record.taskQueue, taskQueueType, transaction);
    const leased = await this.host.asyncStore.leaseTaskAndAppendHistory(
      namespace.id,
      record.taskQueue,
      'workflow',
      `eager:${randomUUID()}`,
      60_000,
      (task, workflow, eventId, now, transaction) => this.host.buildWorkflowTaskStartedEventAsync(
        task, workflow, eventId, now, transaction, {
          identity: String(request.identity ?? ''),
          deploymentOptions: workerDeploymentOptions,
          pollerTaskQueue: record.taskQueue,
          requestId: randomUUID(),
          workerControlTaskQueue,
        }),
      canLease,
      true,
      {
        fairnessEnabled: this.host.workflowTaskCompletionPaginationConfigProvider.fairnessEnabledForTaskQueue(
          namespace.name, record.taskQueue, taskQueueType),
        fairnessPassDither: this.host.workflowTaskCompletionPaginationConfigProvider
          .fairnessPassDitherForTaskQueue(namespace.name, record.taskQueue, taskQueueType),
      },
    );
    if (!leased || leased.task.workflowId !== key.workflowId || leased.task.runId !== key.runId) return undefined;
    return this.host.workflowTaskPollResponse(leased);
  }

  async workflowCronSuccessor(
    record: WorkflowRecord,
    history: Uint8Array[],
    outcome: { failure?: unknown; lastCompletionResult?: unknown } = {},
  ): Promise<WorkflowStart | undefined> {
    const firstEvent = history.find(data => historyEventId(data) === 1);
    const started = firstEvent ? eventAttributes(firstEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const cronSchedule = String(started?.cronSchedule ?? '');
    if (!cronSchedule) return undefined;
    const timeSkipping = workflowTimeSkippingStartState(record, history, true);
    const workflowStartTime = timeSkipping.startedAt;
    const executionTime = record.executionTime ?? record.startTime + durationMilliseconds(started?.firstWorkflowTaskBackoff);
    const delay = workflowCronBackoff(cronSchedule, executionTime, workflowStartTime);
    if (delay === undefined) return undefined;
    const executionTimeout = started?.workflowExecutionTimeout;
    const workflowRunTimeout = effectiveWorkflowRunTimeout(started?.workflowRunTimeout, executionTimeout);
    let expiration = started?.workflowExecutionExpirationTime
      ? timestampMilliseconds(started.workflowExecutionExpirationTime)
      : 0;
    if (!expiration && durationMilliseconds(executionTimeout) > 0) {
      const firstRunId = String(started?.firstExecutionRunId ?? record.runId);
      const firstRun = firstRunId === record.runId
        ? record
        : await this.host.asyncStore.getWorkflow({ ...this.host.key(record), runId: firstRunId });
      expiration = (firstRun?.startTime ?? record.startTime) + durationMilliseconds(executionTimeout);
    }

    const runId = randomUUID();
    const taskQueue = started?.taskQueue?.name ?? record.taskQueue;
    const workflowType = started?.workflowType?.name ?? record.workflowType;
    const {
      maximumSearchAttributeValueSizeBytes,
      maximumAutoResetPoints,
      namespaceRetentionMilliseconds,
    } = await this.host.searchAttributeProjectionLimitsForNamespaceId(record.namespaceId);
    const previousAutoResetPoints = rolloverAutoResetPoints(
      workflowAutoResetPointsFromHistory(history, maximumAutoResetPoints, record.runId),
      record.runId,
      workflowStartTime,
      namespaceRetentionMilliseconds,
    );
    // Decoded seconds are Long objects; normalize to plain numbers.
    const workflowTaskTimeout = workflowTaskTimeoutForRun(started?.workflowTaskTimeout, workflowRunTimeout);
    const versioningInheritance = this.host.workflowVersioningInheritance(record, history, taskQueue, 'cron');
    const { versioningRevisionNumber, ...versioningEventAttributes } = versioningInheritance;
    const key = { namespaceId: record.namespaceId, workflowId: record.workflowId, runId };
    const startEvent = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      'workflowExecutionStartedEventAttributes', {
        workflowType: { name: workflowType },
        taskQueue: { name: taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
        input: started?.input,
        workflowExecutionTimeout: executionTimeout,
        workflowRunTimeout,
        workflowTaskTimeout,
        continuedExecutionRunId: record.runId,
        ...(previousAutoResetPoints.length ? { prevAutoResetPoints: { points: previousAutoResetPoints } } : {}),
        initiator: ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE,
        continuedFailure: outcome.failure,
        lastCompletionResult: 'lastCompletionResult' in outcome ? outcome.lastCompletionResult : started?.lastCompletionResult,
        originalExecutionRunId: runId,
        firstExecutionRunId: started?.firstExecutionRunId ?? record.runId,
        ...(started?.parentWorkflowExecution ? {
          parentWorkflowNamespace: started.parentWorkflowNamespace,
          parentWorkflowNamespaceId: started.parentWorkflowNamespaceId,
          parentWorkflowExecution: started.parentWorkflowExecution,
          parentInitiatedEventId: started.parentInitiatedEventId,
          rootWorkflowExecution: started.rootWorkflowExecution,
        } : {}),
        requestId: randomUUID(),
        retryPolicy: started?.retryPolicy,
        attempt: 1,
        ...(expiration > 0 ? { workflowExecutionExpirationTime: timestamp(expiration) } : {}),
        cronSchedule,
        firstWorkflowTaskBackoff: durationSeconds(delay),
        memo: workflowMemoFromHistory(history),
        searchAttributes: workflowSearchAttributesFromHistory(
          history, undefined, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
        ),
        priority: workflowPriorityFromHistory(history),
        ...versioningEventAttributes,
        workerDeploymentName: this.host.workflowExecutionVersioningInfo(history, record.versioningRevisionNumber, record).deploymentVersion?.deploymentName ?? '',
        header: started?.header,
        identity: started?.identity ?? '',
        ...(started?.propagatedNexusSerializationContext
          ? { propagatedNexusSerializationContext: started.propagatedNexusSerializationContext } : {}),
        timeSkippingConfig: timeSkipping.timeSkippingConfig,
        timeSkippingStatePropagation: timeSkipping.timeSkippingStatePropagation,
      }, workflowStartTime, { links: firstEvent ? decodeHistoryEvent(firstEvent).links ?? [] : [] });
    const nextRecord: WorkflowRecord = {
      ...key,
      workflowType,
      taskQueue,
      stickyTaskQueue: '',
      stickyScheduleToStartTimeoutMs: 0,
      status: 'running',
      nextEventId: delay > 0 ? 2 : 3,
      startTime: workflowStartTime,
      closeTime: null,
    };
    const scheduledEvent = delay > 0
      ? undefined : await this.host.workflowTaskScheduledEvent(2, nextRecord, 1, workflowTaskTimeout, workflowStartTime);
    const additionalTasks: NewTask[] = [];
    if (delay > 0) additionalTasks.push(workflowStartDelayTask(key, workflowStartTime + delay));
    const runTimeoutDeadline = workflowRunTimeoutDeadline(workflowStartTime, workflowRunTimeout, delay, expiration);
    if (runTimeoutDeadline !== undefined) additionalTasks.push({
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 1,
      timeoutType: 'workflow-run',
      availableAt: runTimeoutDeadline,
    });
    if (expiration > 0) additionalTasks.push({
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 1,
      timeoutType: 'workflow-execution',
      availableAt: expiration,
    });
    return {
      ...key,
      requestId: randomUUID(),
      workflowType,
      taskQueue,
      startedAt: workflowStartTime,
      events: [startEvent, ...(scheduledEvent ? [scheduledEvent] : [])],
      taskScheduledEventId: delay > 0 ? 1 : 2,
      versioningRevisionNumber,
      additionalTasks,
      ...(delay > 0 ? { scheduleWorkflowTask: false } : {}),
    };
  }

  async workflowRetryPlan(record: WorkflowRecord, failure?: Temporal.api.failure.v1.IFailure): Promise<{
    retryState: number;
    successor?: WorkflowStart;
  }> {
    const history = await this.host.asyncStore.listHistory(this.host.key(record));
    const firstEvent = history.find(data => historyEventId(data) === 1);
    const started = firstEvent ? eventAttributes(firstEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const sessionInfo = this.host.workflowSessionBinding(record, history);
    const timeSkipping = workflowTimeSkippingStartState(record, history, true);
    const policy = started?.retryPolicy;
    const nonRetryableTypes = Array.isArray(policy?.nonRetryableErrorTypes) ? policy.nonRetryableErrorTypes : [];
    if (!policy) {
      return { retryState: failure ? RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET : RetryState.RETRY_STATE_TIMEOUT };
    }
    if (!failureIsRetryable(failure, nonRetryableTypes)) {
      return { retryState: RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE };
    }

    const attempt = Math.max(1, Number(started?.attempt ?? 1));
    const maximumAttempts = Number(policy.maximumAttempts ?? 0);
    if (maximumAttempts > 0 && attempt >= maximumAttempts) {
      return { retryState: RetryState.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED };
    }

    const delay = this.host.workflowRetryDelay(policy, attempt, failure);
    const configuredExecutionTimeout = durationMilliseconds(started?.workflowExecutionTimeout);
    let expiration = 0;
    if (started?.workflowExecutionExpirationTime) {
      const value = started.workflowExecutionExpirationTime;
      expiration = Number(value.seconds ?? 0) * 1000 + Number(value.nanos ?? 0) / 1_000_000;
    } else if (configuredExecutionTimeout > 0) {
      const firstRunId = String(started?.firstExecutionRunId ?? record.runId);
      const firstRun = firstRunId === record.runId
        ? record
        : await this.host.asyncStore.getWorkflow({ ...this.host.key(record), runId: firstRunId });
      expiration = (firstRun?.startTime ?? record.startTime) + configuredExecutionTimeout;
    }
    const currentVirtualTime = Math.max(record.startTime, history.length > 0
      ? timestampMilliseconds(decodeHistoryEvent(history[history.length - 1]!).eventTime)
      : record.startTime, Date.now());
    if (expiration > 0 && currentVirtualTime + delay > expiration) {
      return { retryState: RetryState.RETRY_STATE_TIMEOUT };
    }

    const runId = randomUUID();
    const startedAt = timeSkipping.startedAt;
    const taskQueue = started?.taskQueue?.name ?? record.taskQueue;
    const workflowType = started?.workflowType?.name ?? record.workflowType;
    const {
      maximumSearchAttributeValueSizeBytes,
      maximumAutoResetPoints,
      namespaceRetentionMilliseconds,
    } = await this.host.searchAttributeProjectionLimitsForNamespaceId(record.namespaceId);
    const previousAutoResetPoints = rolloverAutoResetPoints(
      workflowAutoResetPointsFromHistory(history, maximumAutoResetPoints, record.runId),
      record.runId,
      startedAt,
      namespaceRetentionMilliseconds,
    );
    // Decoded seconds are Long objects; normalize to plain numbers.
    const workflowRunTimeout = effectiveWorkflowRunTimeout(started?.workflowRunTimeout, started?.workflowExecutionTimeout);
    const workflowTaskTimeout = workflowTaskTimeoutForRun(started?.workflowTaskTimeout, workflowRunTimeout);
    const executionKey = { namespaceId: record.namespaceId, workflowId: record.workflowId, runId };
    const completionCallbacks = (await this.host.asyncStore.listCallbackDeliveries(this.host.key(record), 'workflow-closed'))
      .map(delivery => delivery.callback);
    const versioningInheritance = this.host.workflowVersioningInheritance(record, history, taskQueue, 'retry');
    const { versioningRevisionNumber, ...versioningEventAttributes } = versioningInheritance;
    const startEvent = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: workflowType },
      taskQueue: { name: taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
      input: started?.input,
      workflowExecutionTimeout: started?.workflowExecutionTimeout,
      workflowRunTimeout,
      workflowTaskTimeout,
      continuedExecutionRunId: record.runId,
      ...(previousAutoResetPoints.length ? { prevAutoResetPoints: { points: previousAutoResetPoints } } : {}),
      initiator: ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_RETRY,
      continuedFailure: failure,
      originalExecutionRunId: runId,
      firstExecutionRunId: started?.firstExecutionRunId ?? record.runId,
      ...(started?.parentWorkflowExecution ? {
        parentWorkflowNamespace: started.parentWorkflowNamespace,
        parentWorkflowNamespaceId: started.parentWorkflowNamespaceId,
        parentWorkflowExecution: started.parentWorkflowExecution,
        parentInitiatedEventId: started.parentInitiatedEventId,
        rootWorkflowExecution: started.rootWorkflowExecution,
      } : {}),
      requestId: randomUUID(),
      retryPolicy: policy,
      attempt: attempt + 1,
      ...(expiration > 0 ? { workflowExecutionExpirationTime: timestamp(expiration) } : {}),
      cronSchedule: started?.cronSchedule ?? '',
      firstWorkflowTaskBackoff: durationSeconds(delay),
      completionCallbacks,
      memo: workflowMemoFromHistory(history),
      searchAttributes: workflowSearchAttributesFromHistory(
        history, undefined, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
      ),
      ...versioningEventAttributes,
      workerDeploymentName: this.host.workflowExecutionVersioningInfo(history, record.versioningRevisionNumber, record).deploymentVersion?.deploymentName ?? '',
      header: started?.header,
      identity: started?.identity ?? '',
      priority: workflowPriorityFromHistory(history),
      // The result of the last successful cron run, which this run inherited.
      ...(started?.lastCompletionResult ? { lastCompletionResult: started.lastCompletionResult } : {}),
      ...(started?.propagatedNexusSerializationContext
        ? { propagatedNexusSerializationContext: started.propagatedNexusSerializationContext } : {}),
      timeSkippingConfig: timeSkipping.timeSkippingConfig,
      timeSkippingStatePropagation: timeSkipping.timeSkippingStatePropagation,
      ...(sessionInfo?.workerQueue ? { inheritedSessionInfo: sessionInfo } : {}),
    }, startedAt, { links: firstEvent ? decodeHistoryEvent(firstEvent).links ?? [] : [] });
    const delayedFirstTask = delay > 0;
    const nextRecord: WorkflowRecord = {
      ...executionKey,
      workflowType,
      taskQueue,
      stickyTaskQueue: String(sessionInfo?.workerQueue ?? ''),
      stickyScheduleToStartTimeoutMs: 0,
      status: 'running',
      nextEventId: delayedFirstTask ? 2 : 3,
      startTime: startedAt,
      closeTime: null,
    };
    const taskScheduledEvent = delayedFirstTask
      ? undefined : await this.host.workflowTaskScheduledEvent(2, nextRecord, 1, workflowTaskTimeout);
    const additionalTasks: NewTask[] = [];
    if (delayedFirstTask) additionalTasks.push(workflowStartDelayTask(executionKey, startedAt + delay));
    const sessionLossTimeout = this.host.inheritedSessionWorkerLossTimeout(
      executionKey, sessionInfo, startedAt + delay,
    );
    if (sessionLossTimeout) additionalTasks.push(sessionLossTimeout);
    const runTimeoutDeadline = workflowRunTimeoutDeadline(startedAt, workflowRunTimeout, delay, expiration);
    if (runTimeoutDeadline !== undefined) additionalTasks.push({
      ...executionKey,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 1,
      timeoutType: 'workflow-run',
      availableAt: runTimeoutDeadline,
    });
    if (expiration > 0) additionalTasks.push({
      ...executionKey,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 1,
      timeoutType: 'workflow-execution',
      availableAt: expiration,
    });
    return {
      retryState: RetryState.RETRY_STATE_IN_PROGRESS,
      successor: {
        ...executionKey,
        requestId: randomUUID(),
        workflowType,
        taskQueue,
        startedAt,
        events: [startEvent, ...(taskScheduledEvent ? [taskScheduledEvent] : [])],
        taskScheduledEventId: delayedFirstTask ? 1 : 2,
        versioningRevisionNumber,
        ...(sessionInfo?.workerQueue ? { startTaskQueue: String(sessionInfo.workerQueue) } : {}),
        additionalTasks,
        ...(delayedFirstTask ? { scheduleWorkflowTask: false } : {}),
      },
    };
  }

  async continueAsNewPlan(
    record: WorkflowRecord,
    command: Temporal.api.command.v1.ICommand,
    completedEventId: number,
    eventId: number,
    sessionInfo?: Temporal.api.session.v1.ISessionInfo,
  ): Promise<{ event: Uint8Array; successor: WorkflowStart }> {
    const attrs = command.continueAsNewWorkflowExecutionCommandAttributes;
    if (!attrs) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'ContinueAsNewWorkflowExecutionCommandAttributes is not set on ContinueAsNewWorkflowExecutionCommand.');
    }
    if (attrs.searchAttributes != null) {
      attrs.searchAttributes = await this.host.mapSearchAttributePayloads(
        record.namespaceId,
        attrs.searchAttributes,
        'to-field',
        'continueAsNewWorkflowExecutionCommandAttributes.searchAttributes',
      );
      await this.host.validateSearchAttributePayloads(record.namespaceId, attrs.searchAttributes, 'continueAsNewWorkflowExecutionCommandAttributes.searchAttributes');
    }
    const history = await this.host.asyncStore.listHistory(this.host.key(record));
    const startEvent = history.find(data => historyEventId(data) === 1);
    const started = startEvent ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const timeSkipping = workflowTimeSkippingStartState(record, history, true);
    const runId = randomUUID();
    const startedAt = timeSkipping.startedAt;
    const autoResetLimits = await this.host.searchAttributeProjectionLimitsForNamespaceId(record.namespaceId);
    const previousAutoResetPoints = rolloverAutoResetPoints(
      workflowAutoResetPointsFromHistory(history, autoResetLimits.maximumAutoResetPoints, record.runId),
      record.runId,
      startedAt,
      autoResetLimits.namespaceRetentionMilliseconds,
    );
    const taskQueue = attrs.taskQueue?.name || started?.taskQueue?.name || record.taskQueue;
    const workflowType = requiredWorkflowType(
      { name: attrs.workflowType?.name || started?.workflowType?.name || record.workflowType }, 'workflowType',
    );
    validateIdentifierLength(workflowType, 'WorkflowType', 'workflowType');
    validateIdentifierLength(taskQueue, 'TaskQueue', 'taskQueue');
    const requestedWorkflowRunTimeout = normalizeProtoDuration(attrs.workflowRunTimeout, 'WorkflowRunTimeout');
    const inheritedWorkflowRunTimeout = normalizeProtoDuration(started?.workflowRunTimeout, 'WorkflowRunTimeout');
    const workflowExecutionTimeout = normalizeProtoDuration(started?.workflowExecutionTimeout, 'WorkflowExecutionTimeout');
    const workflowRunTimeout = normalizeProtoDuration(
      effectiveWorkflowRunTimeout(
        requestedWorkflowRunTimeout && isPositiveProtoDuration(requestedWorkflowRunTimeout)
          ? requestedWorkflowRunTimeout
          : inheritedWorkflowRunTimeout,
        workflowExecutionTimeout,
      ),
      'WorkflowRunTimeout',
    );
    const requestedWorkflowTaskTimeout = normalizeProtoDuration(attrs.workflowTaskTimeout, 'WorkflowTaskTimeout');
    const inheritedWorkflowTaskTimeout = normalizeProtoDuration(started?.workflowTaskTimeout, 'WorkflowTaskTimeout');
    let workflowTaskTimeout = requestedWorkflowTaskTimeout && isPositiveProtoDuration(requestedWorkflowTaskTimeout)
      ? requestedWorkflowTaskTimeout
      : inheritedWorkflowTaskTimeout && isPositiveProtoDuration(inheritedWorkflowTaskTimeout)
        ? inheritedWorkflowTaskTimeout : durationSeconds(10_000);
    workflowTaskTimeout = workflowTaskTimeoutForRun(workflowTaskTimeout, workflowRunTimeout);
    const backoffStartInterval = normalizeProtoDuration(attrs.backoffStartInterval, 'BackoffStartInterval') ?? zeroProtoDuration();
    const delay = durationMilliseconds(backoffStartInterval);
    let expiration = 0;
    if (started?.workflowExecutionExpirationTime) {
      const value = started.workflowExecutionExpirationTime;
      expiration = Number(value.seconds ?? 0) * 1000 + Number(value.nanos ?? 0) / 1_000_000;
    } else {
      const timeoutMs = durationMilliseconds(workflowExecutionTimeout);
      if (timeoutMs > 0) {
        const firstRunId = String(started?.firstExecutionRunId ?? record.runId);
        const firstRun = firstRunId === record.runId
          ? record
          : await this.host.asyncStore.getWorkflow({ ...this.host.key(record), runId: firstRunId });
        expiration = (firstRun?.startTime ?? record.startTime) + timeoutMs;
      }
    }
    const executionKey = { namespaceId: record.namespaceId, workflowId: record.workflowId, runId };
    const requestedInitiator = Number(attrs.initiator ?? ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED);
    const initiator = requestedInitiator || ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_WORKFLOW;
    const initialVersioningBehavior = Number(attrs.initialVersioningBehavior ??
      temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED);
    const input = attrs.input;
    const header = attrs.header;
    const memo = attrs.memo;
    const searchAttributes = attrs.searchAttributes;
    const cronSchedule = String(attrs.cronSchedule ?? '');
    const retryPolicy = this.host.workflowRetryPolicyWithDefaults(attrs.retryPolicy ?? undefined);
    const completionCallbacks = (await this.host.asyncStore.listCallbackDeliveries(this.host.key(record), 'workflow-closed'))
      .map(delivery => delivery.callback);
    const priority = workflowPriorityFromHistory(history);
    const links = startEvent ? decodeHistoryEvent(startEvent).links ?? [] : [];
    const versioningInheritance = this.host.workflowVersioningInheritance(
      record,
      history,
      taskQueue,
      'continue-as-new',
      initialVersioningBehavior,
    );
    const { versioningRevisionNumber, ...versioningEventAttributes } = versioningInheritance;
    const continuedFailure = attrs.failure;
    const lastCompletionResult = attrs.lastCompletionResult;
    const event = historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW, 'workflowExecutionContinuedAsNewEventAttributes', {
      newExecutionRunId: runId,
      workflowType: { name: workflowType },
      taskQueue: {
        ...attrs.taskQueue, name: taskQueue,
        kind: attrs.taskQueue?.kind || temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
      },
      input,
      workflowRunTimeout,
      workflowTaskTimeout,
      workflowTaskCompletedEventId: completedEventId,
      backoffStartInterval,
      initiator: requestedInitiator,
      failure: continuedFailure,
      lastCompletionResult,
      header,
      memo,
      searchAttributes,
      inheritBuildId: attrs.inheritBuildId ?? false,
      initialVersioningBehavior,
    });
    const start = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: workflowType },
      taskQueue: { name: taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
      input,
      workflowExecutionTimeout,
      workflowRunTimeout,
      workflowTaskTimeout,
      continuedExecutionRunId: record.runId,
      ...(previousAutoResetPoints.length ? { prevAutoResetPoints: { points: previousAutoResetPoints } } : {}),
      initiator,
      continuedFailure,
      lastCompletionResult,
      originalExecutionRunId: runId,
      firstExecutionRunId: started?.firstExecutionRunId ?? record.runId,
      ...(started?.propagatedNexusSerializationContext
        ? { propagatedNexusSerializationContext: started.propagatedNexusSerializationContext } : {}),
      ...(started?.parentWorkflowExecution ? {
        parentWorkflowNamespace: started.parentWorkflowNamespace,
        parentWorkflowNamespaceId: started.parentWorkflowNamespaceId,
        parentWorkflowExecution: started.parentWorkflowExecution,
        parentInitiatedEventId: started.parentInitiatedEventId,
        rootWorkflowExecution: started.rootWorkflowExecution,
      } : {}),
      requestId: randomUUID(),
      retryPolicy,
      attempt: 1,
      priority,
      ...(expiration > 0 ? { workflowExecutionExpirationTime: timestamp(expiration) } : {}),
      cronSchedule,
      firstWorkflowTaskBackoff: durationSeconds(delay),
      memo,
      searchAttributes,
      ...versioningEventAttributes,
      header,
      completionCallbacks,
      identity: started?.identity ?? '',
      timeSkippingConfig: timeSkipping.timeSkippingConfig,
      timeSkippingStatePropagation: timeSkipping.timeSkippingStatePropagation,
      ...(sessionInfo?.workerQueue ? { inheritedSessionInfo: sessionInfo } : {}),
    }, startedAt, { links });
    const delayedFirstTask = delay > 0;
    const nextRecord: WorkflowRecord = {
      ...executionKey,
      workflowType,
      taskQueue,
      stickyTaskQueue: String(sessionInfo?.workerQueue ?? ''),
      stickyScheduleToStartTimeoutMs: 0,
      status: 'running',
      nextEventId: delayedFirstTask ? 2 : 3,
      startTime: startedAt,
      closeTime: null,
    };
    const scheduled = delayedFirstTask ? undefined : await this.host.workflowTaskScheduledEvent(2, nextRecord, 1, workflowTaskTimeout);
    const additionalTasks: NewTask[] = [];
    if (delayedFirstTask) additionalTasks.push(workflowStartDelayTask(executionKey, startedAt + delay));
    const sessionLossTimeout = this.host.inheritedSessionWorkerLossTimeout(
      executionKey, sessionInfo, startedAt + delay,
    );
    if (sessionLossTimeout) additionalTasks.push(sessionLossTimeout);
    const runTimeoutDeadline = workflowRunTimeoutDeadline(startedAt, workflowRunTimeout, delay, expiration);
    if (runTimeoutDeadline !== undefined) additionalTasks.push({
      ...executionKey, kind: 'timeout', taskQueue: '', scheduledEventId: 1,
      timeoutType: 'workflow-run', availableAt: runTimeoutDeadline,
    });
    if (expiration > 0) additionalTasks.push({
      ...executionKey, kind: 'timeout', taskQueue: '', scheduledEventId: 1,
      timeoutType: 'workflow-execution', availableAt: expiration,
    });
    return {
      event,
      successor: {
        ...executionKey,
        requestId: randomUUID(),
        workflowType,
        taskQueue,
        startedAt,
        events: [start, ...(scheduled ? [scheduled] : [])],
        taskScheduledEventId: delayedFirstTask ? 1 : 2,
        versioningRevisionNumber,
        ...(sessionInfo?.workerQueue ? { startTaskQueue: String(sessionInfo.workerQueue) } : {}),
        additionalTasks,
        ...(delayedFirstTask ? { scheduleWorkflowTask: false } : {}),
      },
    };
  }

  validateRequestLinks(request: WorkflowRequestLinkFields, namespaceName: string): void {
    validateWorkflowRequestLinks(request, {
      maxLinksPerRequest: this.host.workflowTaskCompletionPaginationConfigProvider
        .maxLinksPerRequestForNamespace(namespaceName),
      linkMaxSize: this.host.workflowTaskCompletionPaginationConfigProvider.linkMaxSizeForNamespace(namespaceName),
    });
  }

  validateWorkflowUpdateCallbacks(
    request: WorkflowRequestLinkFields & { requestId?: string | null | undefined },
    namespaceName: string,
    existingCount = 0,
  ): void {
    this.host.callbacks.validateCompletionCallbacks(
      request.completionCallbacks,
      namespaceName,
      existingCount,
      this.host.workflowTaskCompletionPaginationConfigProvider.workflowEnabledCallbackKindsForNamespace(namespaceName),
    );
    if (Array.isArray(request.completionCallbacks) && request.completionCallbacks.length > 0) {
      required(request.requestId, 'request.requestId');
    }
    this.validateRequestLinks(request, namespaceName);
  }
}
