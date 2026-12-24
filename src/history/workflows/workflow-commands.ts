/**
 * Applying one workflow command of a completion (applyCommand): validation and the events and tasks each command
 * type produces.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: called by workflow-task completion while it builds a completion; it only reads, and the completion is
 * committed by the caller.
 */
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal, temporalProtoRoot } from '../../temporal-proto.js';
import type { temporal as Temporal } from '@temporalio/proto';
import type { NamespaceRecord, NewTask, WorkflowRecord, WorkflowStart, WorkflowStatus } from '../../domain.js';
import type { TaskInvalidation } from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
} from '../events.js';
import { RpcError, validateIdentifierLength } from '../../transport/grpc.js';
import { workflowProtocolMessageTypeUrl } from '../workflow-update-protocol.js';
import { workflowMemoFromHistory } from '../workflow-execution-info.js';
import { validateWorkflowCronSchedule } from '../cron-workflow.js';
import {
  decodeMessage,
  historyEventType,
  required,
  requiredWorkflowType,
  validateNonNegativeProtobufDuration,
} from '../workflow-service-helpers.js';
import { validateNexusOperationHeader } from '../nexus-http-headers.js';
import { workflowTimeSkippingStartState } from '../time-skipping/time-skipping-service.js';
import {
  nexusCancelRequested,
  nexusOperationClosed,
  nexusOperationScheduled,
  nexusOperationStarted,
} from '../nexus/nexus-history.js';
import {
  CommandType,
  type WorkflowProtocolCommandContext,
  WorkflowTaskCommandFailureError,
  WorkflowTaskFailedCause,
  activityNotStartedCancellationDetails,
  effectiveWorkflowRunTimeout,
  mergeTaskPriority,
  normalizeActivityTimeouts,
  normalizeProtoDuration,
  normalizeTimerStartToFireTimeout,
  pendingTimerStartedEventId,
  validateTaskPriority,
  workflowMemoMessageSize,
  workflowMemoSizeExceedsLimit,
  workflowPayloadMessageSize,
  workflowPayloadSizeExceedsLimit,
  workflowPriorityFromHistory,
  workflowTaskTimeoutForRun,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkflowCommands uses; see WorkflowServiceHost. */
export type WorkflowCommandsHost = Pick<WorkflowServiceHost,
  | 'activityAttemptIsRunningAsync' | 'activityCancelRequested' | 'activityRetryPolicyWithDefaults'
  | 'applyWorkflowUpdateMessages' | 'asyncStore' | 'cancelActivityWorkerCommandEnabled' | 'continueAsNewPlan'
  | 'getNamespaceAsync' | 'key' | 'mapSearchAttributePayloads' | 'nexus' | 'pendingActivitiesAsync'
  | 'workflowTaskCompletionPaginationConfigProvider'
  | 'pendingActivitiesWithPauses' | 'validateSearchAttributePayloads' | 'workerCommandTaskForActivity'
  | 'workflowCronSuccessor' | 'workflowEventTime' | 'workflowRetryPolicyWithDefaults'
>;

function payloadFieldsDataSize(fields: unknown): number {
  if (fields == null || typeof fields !== 'object' || Array.isArray(fields)) return 0;
  return Object.entries(fields as Record<string, { data?: Uint8Array } | undefined>)
    .reduce((size, [key, payload]) => size + Buffer.byteLength(key) + (payload?.data?.byteLength ?? 0), 0);
}

function payloadsMapSize(fields: unknown): number {
  if (fields == null || typeof fields !== 'object' || Array.isArray(fields)) return 0;
  return Object.entries(fields as Record<string, unknown>)
    .reduce((size, [key, payloads]) => size + Buffer.byteLength(key) +
      temporal.api.common.v1.Payloads.encode((payloads ?? {}) as Temporal.api.common.v1.IPayloads).finish().byteLength, 0);
}

export class WorkflowCommands {
  constructor(private readonly host: WorkflowCommandsHost) {}

  private async commandNamespace(record: WorkflowRecord, requested: string | null | undefined): Promise<NamespaceRecord> {
    const source = await this.host.asyncStore.getNamespaceById(record.namespaceId);
    if (!source) throw new RpcError(status.NOT_FOUND, `Namespace ${record.namespaceId} was not found`);
    if (!requested || requested === source.name) return source;
    validateIdentifierLength(requested, 'Namespace', 'namespace');
    const target = await this.host.asyncStore.getNamespaceByName(requested);
    if (!target) throw new RpcError(status.INVALID_ARGUMENT, `Namespace ${requested} was not found`);
    if (!this.host.workflowTaskCompletionPaginationConfigProvider.crossNamespaceCommandsEnabled()) {
      throw new RpcError(status.INVALID_ARGUMENT, 'cross namespace commands are not allowed');
    }
    if (source.isGlobalNamespace || target.isGlobalNamespace) {
      const sourceClusters = source.replicationConfig.clusters;
      const targetClusters = target.replicationConfig.clusters;
      if (sourceClusters.length !== 1 || targetClusters.length !== 1 ||
        sourceClusters[0]?.clusterName !== targetClusters[0]?.clusterName) {
        throw new RpcError(status.INVALID_ARGUMENT, `unable to process cross namespace command between ${source.name} and ${target.name}`);
      }
    }
    return target;
  }

  private async commandExecutionLimits(
    record: WorkflowRecord,
    protocolContext?: WorkflowProtocolCommandContext,
  ) {
    if (protocolContext?.getWorkflowExecutionLimits) return protocolContext.getWorkflowExecutionLimits();
    const namespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${record.namespaceId} was not found`);
    return this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowExecutionLimitsForNamespace(namespace.name);
  }

  private async validateCommandPayloadSize(
    record: WorkflowRecord,
    size: number,
    message: string,
    failedCause: number,
    protocolContext?: WorkflowProtocolCommandContext,
  ): Promise<void> {
    const limits = await this.commandExecutionLimits(record, protocolContext);
    if (workflowPayloadSizeExceedsLimit(size, limits.blobSizeLimitWarnBytes, limits.blobSizeLimitErrorBytes)) {
      throw new WorkflowTaskCommandFailureError(status.INVALID_ARGUMENT, message, failedCause, true);
    }
  }

  private async validateCommandMemoSize(
    record: WorkflowRecord,
    memo: unknown,
    message: string,
    failedCause: number,
    protocolContext?: WorkflowProtocolCommandContext,
  ): Promise<void> {
    const limits = await this.commandExecutionLimits(record, protocolContext);
    if (workflowMemoSizeExceedsLimit(workflowMemoMessageSize(memo),
      limits.memoSizeLimitWarnBytes, limits.memoSizeLimitErrorBytes)) {
      throw new WorkflowTaskCommandFailureError(status.INVALID_ARGUMENT, message, failedCause, true);
    }
  }

  async applyCommand(
    command: Temporal.api.command.v1.ICommand,
    eventId: number,
    completedEventId: number,
    record: WorkflowRecord,
    protocolContext: WorkflowProtocolCommandContext,
  ): Promise<{
    events?: Uint8Array[];
    event?: Uint8Array;
    tasks?: NewTask[];
    invalidateTasks?: TaskInvalidation[];
    rejectedWorkflowUpdateIds?: string[];
    status?: WorkflowStatus;
    successorWorkflow?: WorkflowStart;
  }> {
    const commandType: Temporal.api.enums.v1.CommandType = command.commandType ??
      CommandType.COMMAND_TYPE_UNSPECIFIED;
    switch (commandType) {
      case CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK: {
        const attrs = command.scheduleActivityTaskCommandAttributes ?? {};
        validateTaskPriority(attrs.priority, 'scheduleActivityTaskCommandAttributes.priority');
        const activityId = required(attrs.activityId, 'scheduleActivityTaskCommandAttributes.activityId');
        const activityType = required(attrs.activityType?.name, 'scheduleActivityTaskCommandAttributes.activityType.name');
        validateIdentifierLength(activityId, 'ActivityId', 'activityId');
        validateIdentifierLength(activityType, 'ActivityType', 'activityType');
        const retryPolicy = this.host.activityRetryPolicyWithDefaults(attrs.retryPolicy);
        const taskQueue = attrs.taskQueue?.name || record.taskQueue;
        validateIdentifierLength(taskQueue, 'TaskQueue', 'taskQueue');
        const startedEvent = protocolContext.history.find(data =>
          historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
        const workflowRunTimeout = startedEvent
          ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes')?.workflowRunTimeout
          : undefined;
        const timeouts = normalizeActivityTimeouts(attrs, workflowRunTimeout);
        const activityIdPending = protocolContext.isActivityIdPending
          ? protocolContext.isActivityIdPending(activityId)
          : this.host.pendingActivitiesWithPauses(protocolContext.history, undefined, new Map())
            .some(activity => String(activity.activityId ?? '') === activityId);
        if (activityIdPending) {
          throw new WorkflowTaskCommandFailureError(
            status.INVALID_ARGUMENT,
            `Activity ID ${activityId} is already in use by this Workflow Execution`,
            WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_SCHEDULE_ACTIVITY_DUPLICATE_ID,
          );
        }
        const sessionOptions = attrs.sessionOptions;
        const usesWorkflowSession = Boolean(sessionOptions?.workflowSession);
        if (sessionOptions && !usesWorkflowSession) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'scheduleActivityTaskCommandAttributes.sessionOptions must select workflowSession');
        }
        if (usesWorkflowSession && attrs.taskQueue?.name !== record.taskQueue) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'Workflow-session activities must use the workflow task queue');
        }
        const sessionWorkerQueue = usesWorkflowSession ? String(protocolContext.sessionInfo?.workerQueue ?? '') : '';
        if (usesWorkflowSession && !sessionWorkerQueue) {
          throw new RpcError(status.FAILED_PRECONDITION,
            'a workflow-session activity requires a workflow task started by a session worker');
        }
        await this.validateCommandPayloadSize(record, workflowPayloadMessageSize(attrs.input),
          'ScheduleActivityTaskCommandAttributes.Input exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES, protocolContext);
        const scheduledAt = Date.now();
        const tasks: NewTask[] = [{
          ...this.host.key(record), kind: 'activity', taskQueue: sessionWorkerQueue || taskQueue,
          scheduledEventId: eventId, availableAt: scheduledAt,
        }];
        const scheduleToCloseMs = durationMilliseconds(timeouts.scheduleToCloseTimeout);
        const scheduleToStartMs = durationMilliseconds(timeouts.scheduleToStartTimeout);
        if (scheduleToCloseMs > 0) tasks.push({
          ...this.host.key(record), kind: 'timeout', taskQueue: '', scheduledEventId: eventId,
          timeoutType: 'activity-schedule-to-close', availableAt: scheduledAt + scheduleToCloseMs,
        });
        if (scheduleToStartMs > 0) tasks.push({
          ...this.host.key(record), kind: 'timeout', taskQueue: '', scheduledEventId: eventId,
          timeoutType: 'activity-schedule-to-start', availableAt: scheduledAt + scheduleToStartMs,
          attempt: 0, triggerAttempt: 0,
        });
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, 'activityTaskScheduledEventAttributes', {
            activityId,
            activityType: { name: activityType },
            taskQueue: { ...attrs.taskQueue, name: taskQueue },
            header: attrs.header,
            input: attrs.input,
            scheduleToCloseTimeout: timeouts.scheduleToCloseTimeout,
            scheduleToStartTimeout: timeouts.scheduleToStartTimeout,
            startToCloseTimeout: timeouts.startToCloseTimeout,
            heartbeatTimeout: timeouts.heartbeatTimeout,
            workflowTaskCompletedEventId: completedEventId,
            retryPolicy,
            useWorkflowBuildId: attrs.useWorkflowBuildId ?? false,
            priority: attrs.priority,
            sessionOptions,
          }, scheduledAt),
          tasks,
        };
      }
      case CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION: {
        const attrs = command.scheduleNexusOperationCommandAttributes ?? {};
        const endpointName = required(attrs.endpoint, 'scheduleNexusOperationCommandAttributes.endpoint');
        const service = required(attrs.service, 'scheduleNexusOperationCommandAttributes.service');
        const operation = required(attrs.operation, 'scheduleNexusOperationCommandAttributes.operation');
        validateNexusOperationHeader(attrs.nexusHeader, 'scheduleNexusOperationCommandAttributes.nexusHeader');
        const endpointRecord = await this.host.asyncStore.getNexusEndpointByName(endpointName);
        if (!endpointRecord) throw new RpcError(status.NOT_FOUND, `Nexus endpoint ${endpointName} was not found`);
        const endpoint = decodeMessage<Temporal.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, endpointRecord.endpointData);
        const worker = endpoint.spec?.target?.worker;
        const external = endpoint.spec?.target?.external;
        if (!worker && !external) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus endpoint has no valid target');
        const targetNamespace = worker ? await this.host.getNamespaceAsync(worker.namespace) : undefined;
        const taskQueue = worker ? required(worker.taskQueue, 'Nexus endpoint target taskQueue') : '';
        const scheduleToCloseTimeout = validateNonNegativeProtobufDuration(
          attrs.scheduleToCloseTimeout,
          'scheduleNexusOperationCommandAttributes.scheduleToCloseTimeout',
        );
        const scheduleToStartTimeout = validateNonNegativeProtobufDuration(
          attrs.scheduleToStartTimeout,
          'scheduleNexusOperationCommandAttributes.scheduleToStartTimeout',
        );
        const startToCloseTimeout = validateNonNegativeProtobufDuration(
          attrs.startToCloseTimeout,
          'scheduleNexusOperationCommandAttributes.startToCloseTimeout',
        );
        const requestId = randomUUID();
        const scheduledAt = Date.now();
        const scheduleToCloseMs = durationMilliseconds(scheduleToCloseTimeout);
        const scheduleToStartMs = durationMilliseconds(scheduleToStartTimeout);
        const tasks: NewTask[] = [{
          ...this.host.key(record),
          kind: worker ? 'nexus' : 'nexus-external',
          taskQueue,
          ...(targetNamespace ? { taskQueueNamespaceId: targetNamespace.id } : {}),
          scheduledEventId: eventId,
          availableAt: scheduledAt,
        }];
        if (scheduleToCloseMs > 0) tasks.push({
          ...this.host.key(record), kind: 'timeout', taskQueue: '', scheduledEventId: eventId,
          timeoutType: 'nexus-schedule-to-close', availableAt: scheduledAt + scheduleToCloseMs,
        });
        if (scheduleToStartMs > 0) tasks.push({
          ...this.host.key(record), kind: 'timeout', taskQueue: '', scheduledEventId: eventId,
          timeoutType: 'nexus-schedule-to-start', availableAt: scheduledAt + scheduleToStartMs,
        });
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, 'nexusOperationScheduledEventAttributes', {
            endpoint: endpointName,
            endpointId: endpoint.id,
            service,
            operation,
            input: attrs.input,
            scheduleToCloseTimeout,
            scheduleToStartTimeout,
            startToCloseTimeout,
            nexusHeader: attrs.nexusHeader,
            workflowTaskCompletedEventId: completedEventId,
            requestId,
          }, scheduledAt),
          tasks,
        };
      }
      case CommandType.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION: {
        const attrs = command.requestCancelNexusOperationCommandAttributes ?? {};
        const scheduledEventId = Number(attrs.scheduledEventId ?? 0);
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId <= 0) {
          throw new RpcError(status.INVALID_ARGUMENT, 'requestCancelNexusOperationCommandAttributes.scheduledEventId must be positive');
        }
        const history = await this.host.asyncStore.listHistory(record);
        const scheduled = nexusOperationScheduled(history, scheduledEventId);
        if (!scheduled) throw new RpcError(status.FAILED_PRECONDITION, `Nexus operation ${scheduledEventId} was not found`);
        if (nexusOperationClosed(history, scheduledEventId) || nexusCancelRequested(history, scheduledEventId)) return {};
        const cancelRequestedEvent = historyEvent(eventId, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
          'nexusOperationCancelRequestedEventAttributes', {
            scheduledEventId,
            workflowTaskCompletedEventId: completedEventId,
          });
        const started = nexusOperationStarted(history, scheduledEventId);
        return {
          event: cancelRequestedEvent,
          ...(started ? { tasks: [await this.host.nexus.nexusCancelTask(record, scheduled, scheduledEventId, eventId)] } : {}),
        };
      }
      case CommandType.COMMAND_TYPE_START_TIMER: {
        const attrs = command.startTimerCommandAttributes ?? {};
        const timerId = required(attrs.timerId, 'startTimerCommandAttributes.timerId');
        validateIdentifierLength(timerId, 'TimerId', 'timerId');
        const startToFireTimeout = normalizeTimerStartToFireTimeout(attrs.startToFireTimeout);
        const pendingTimerEventId = protocolContext.getPendingTimerStartedEventId
          ? protocolContext.getPendingTimerStartedEventId(timerId)
          : pendingTimerStartedEventId(protocolContext.history, timerId);
        if (pendingTimerEventId !== undefined) {
          throw new WorkflowTaskCommandFailureError(
            status.INVALID_ARGUMENT,
            `Timer ID ${timerId} is already in use by this Workflow Execution`,
            WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_START_TIMER_DUPLICATE_ID,
          );
        }
        const delay = durationMilliseconds(startToFireTimeout);
        const startedAt = this.host.workflowEventTime(record, protocolContext.history);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_TIMER_STARTED, 'timerStartedEventAttributes', {
            timerId,
            startToFireTimeout,
            workflowTaskCompletedEventId: completedEventId,
          }, startedAt),
          tasks: [{
            ...this.host.key(record), kind: 'timer', taskQueue: '', scheduledEventId: eventId,
            availableAt: startedAt + Math.max(0, delay),
          }],
        };
      }
      case CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION: {
        const attrs = command.completeWorkflowExecutionCommandAttributes;
        if (!attrs) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'CompleteWorkflowExecutionCommandAttributes is not set on CompleteWorkflowExecutionCommand.');
        }
        await this.validateCommandPayloadSize(record, workflowPayloadMessageSize(attrs.result),
          'CompleteWorkflowExecutionCommandAttributes.Result exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_COMPLETE_WORKFLOW_EXECUTION_ATTRIBUTES, protocolContext);
        const successorWorkflow = await this.host.workflowCronSuccessor(record, protocolContext.history, {
          lastCompletionResult: attrs.result,
        });
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, 'workflowExecutionCompletedEventAttributes', {
            result: attrs.result,
            workflowTaskCompletedEventId: completedEventId,
            newExecutionRunId: successorWorkflow?.runId ?? '',
          }),
          status: 'completed',
          ...(successorWorkflow ? { successorWorkflow } : {}),
        };
      }
      case CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION: {
        const attrs = command.failWorkflowExecutionCommandAttributes;
        if (!attrs) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'FailWorkflowExecutionCommandAttributes is not set on FailWorkflowExecutionCommand.');
        }
        if (attrs.failure == null) {
          throw new RpcError(status.INVALID_ARGUMENT, 'Failure is not set on FailWorkflowExecutionCommand.');
        }
        await this.validateCommandPayloadSize(record,
          temporal.api.failure.v1.Failure.encode(attrs.failure).finish().byteLength,
          'FailWorkflowExecutionCommandAttributes.Failure exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_FAIL_WORKFLOW_EXECUTION_ATTRIBUTES, protocolContext);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, 'workflowExecutionFailedEventAttributes', {
            failure: attrs.failure, retryState: 0, workflowTaskCompletedEventId: completedEventId,
          }),
          status: 'failed',
        };
      }
      case CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION: {
        const attrs = command.cancelWorkflowExecutionCommandAttributes;
        if (!attrs) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'CancelWorkflowExecutionCommandAttributes is not set on CancelWorkflowExecutionCommand.');
        }
        const links = protocolContext.history.flatMap(data =>
          historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED
            ? decodeHistoryEvent(data).links ?? []
            : []);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, 'workflowExecutionCanceledEventAttributes', {
            details: attrs.details, workflowTaskCompletedEventId: completedEventId,
          }, Date.now(), { links }),
          status: 'canceled',
        };
      }
      case CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION: {
        const attrs = command.continueAsNewWorkflowExecutionCommandAttributes ?? {};
        await this.validateCommandPayloadSize(record, workflowPayloadMessageSize(attrs.input),
          'ContinueAsNewWorkflowExecutionCommandAttributes. Input exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CONTINUE_AS_NEW_ATTRIBUTES, protocolContext);
        await this.validateCommandMemoSize(record, attrs.memo,
          'ContinueAsNewWorkflowExecutionCommandAttributes. Memo exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CONTINUE_AS_NEW_ATTRIBUTES, protocolContext);
        const plan = await this.host.continueAsNewPlan(record, command, completedEventId, eventId, protocolContext.sessionInfo);
        return { event: plan.event, status: 'continued-as-new', successorWorkflow: plan.successor };
      }
      case CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION: {
        const attrs = command.startChildWorkflowExecutionCommandAttributes ?? {};
        const workflowId = required(attrs.workflowId, 'startChildWorkflowExecutionCommandAttributes.workflowId');
        const workflowType = requiredWorkflowType(attrs.workflowType, 'startChildWorkflowExecutionCommandAttributes.workflowType');
        validateIdentifierLength(workflowId, 'WorkflowId', 'workflowId');
        validateIdentifierLength(workflowType, 'WorkflowType', 'workflowType');
        const retryPolicy = this.host.workflowRetryPolicyWithDefaults(attrs.retryPolicy);
        validateTaskPriority(attrs.priority, 'startChildWorkflowExecutionCommandAttributes.priority');
        const taskQueue = attrs.taskQueue?.name || record.taskQueue;
        validateIdentifierLength(taskQueue, 'TaskQueue', 'taskQueue');
        const workflowExecutionTimeout = normalizeProtoDuration(
          attrs.workflowExecutionTimeout, 'WorkflowExecutionTimeout',
        );
        const requestedWorkflowRunTimeout = normalizeProtoDuration(attrs.workflowRunTimeout, 'WorkflowRunTimeout');
        const workflowRunTimeout = effectiveWorkflowRunTimeout(
          requestedWorkflowRunTimeout,
          workflowExecutionTimeout,
        );
        const requestedWorkflowTaskTimeout = normalizeProtoDuration(attrs.workflowTaskTimeout, 'WorkflowTaskTimeout');
        const workflowTaskTimeout = workflowTaskTimeoutForRun(requestedWorkflowTaskTimeout, workflowRunTimeout);
        const cronSchedule = String(attrs.cronSchedule ?? '');
        if (cronSchedule) {
          try {
            validateWorkflowCronSchedule(cronSchedule);
          } catch (error) {
            throw new RpcError(status.INVALID_ARGUMENT,
              `BadStartChildExecutionAttributes: invalid CronSchedule on StartChildWorkflowExecutionCommand: ` +
              `${error instanceof Error ? error.message : String(error)}. WorkflowId=${workflowId} ` +
              `WorkflowType=${workflowType} Namespace=${attrs.namespace ?? ''}`);
          }
        }
        const childNamespace = await this.commandNamespace(record, attrs.namespace);
        const namespaceName = childNamespace.name;
        // Remapping returns an unset value unchanged, so only a set one needs writing back.
        if (attrs.searchAttributes && childNamespace) {
          attrs.searchAttributes = await this.host.mapSearchAttributePayloads(
            childNamespace.id,
            attrs.searchAttributes,
            'to-field',
            'startChildWorkflowExecutionCommandAttributes.searchAttributes',
          );
        }
        if (childNamespace) {
          await this.host.validateSearchAttributePayloads(
            childNamespace.id,
            attrs.searchAttributes,
            'startChildWorkflowExecutionCommandAttributes.searchAttributes',
          );
        }
        await this.validateCommandPayloadSize(record, workflowPayloadMessageSize(attrs.input),
          'StartChildWorkflowExecutionCommandAttributes. Input exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES, protocolContext);
        await this.validateCommandMemoSize(record, attrs.memo,
          'StartChildWorkflowExecutionCommandAttributes.Memo exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES, protocolContext);
        const timeSkipping = workflowTimeSkippingStartState(record, protocolContext.history, false);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED, 'startChildWorkflowExecutionInitiatedEventAttributes', {
            namespace: namespaceName,
            namespaceId: childNamespace?.id ?? '',
            workflowId,
            workflowType: { name: workflowType },
            taskQueue: {
              ...attrs.taskQueue, name: taskQueue,
              kind: attrs.taskQueue?.kind || temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
            },
            input: attrs.input,
            workflowExecutionTimeout,
            workflowRunTimeout,
            workflowTaskTimeout,
            parentClosePolicy: attrs.parentClosePolicy || temporal.api.enums.v1.ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE,
            control: attrs.control ?? '',
            workflowTaskCompletedEventId: completedEventId,
            workflowIdReusePolicy: attrs.workflowIdReusePolicy ?? 1,
            retryPolicy,
            cronSchedule,
            header: attrs.header,
            memo: attrs.memo,
            searchAttributes: attrs.searchAttributes,
            inheritBuildId: attrs.inheritBuildId ?? false,
            versioningOverride: attrs.versioningOverride,
            priority: mergeTaskPriority(
              workflowPriorityFromHistory(protocolContext.history),
              attrs.priority,
            ),
            timeSkippingConfig: timeSkipping.timeSkippingConfig,
            timeSkippingStatePropagation: timeSkipping.timeSkippingStatePropagation,
          }),
          tasks: [{ ...this.host.key(record), kind: 'child-start', taskQueue: '', scheduledEventId: eventId }],
        };
      }
      case CommandType.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION: {
        const attrs = command.requestCancelExternalWorkflowExecutionCommandAttributes ?? {};
        const workflowId = required(attrs.workflowId, 'requestCancelExternalWorkflowExecutionCommandAttributes.workflowId');
        const targetNamespace = await this.commandNamespace(record, attrs.namespace);
        const namespace = targetNamespace.name;
        if (protocolContext.initiatedChildWorkflowIds?.has(workflowId)) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Start and RequestCancel for child workflow is not allowed in same workflow task. WorkflowId=${workflowId} Namespace=${namespace}`);
        }
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, 'requestCancelExternalWorkflowExecutionInitiatedEventAttributes', {
            workflowTaskCompletedEventId: completedEventId,
            namespace,
            namespaceId: targetNamespace.id,
            workflowExecution: { workflowId, runId: attrs.runId ?? '' },
            control: attrs.control ?? '',
            childWorkflowOnly: attrs.childWorkflowOnly ?? false,
            reason: attrs.reason ?? '',
          }),
          tasks: [{ ...this.host.key(record), kind: 'external-cancel', taskQueue: '', scheduledEventId: eventId }],
        };
      }
      case CommandType.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION: {
        const attrs = command.signalExternalWorkflowExecutionCommandAttributes ?? {};
        const workflowId = required(attrs.execution?.workflowId, 'signalExternalWorkflowExecutionCommandAttributes.execution.workflowId');
        const targetNamespace = await this.commandNamespace(record, attrs.namespace);
        const namespace = targetNamespace.name;
        const signalName = required(attrs.signalName, 'signalExternalWorkflowExecutionCommandAttributes.signalName');
        await this.validateCommandPayloadSize(record, workflowPayloadMessageSize(attrs.input),
          'SignalExternalWorkflowExecutionCommandAttributes.Input exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SIGNAL_WORKFLOW_EXECUTION_ATTRIBUTES, protocolContext);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, 'signalExternalWorkflowExecutionInitiatedEventAttributes', {
            workflowTaskCompletedEventId: completedEventId,
            namespace,
            namespaceId: targetNamespace.id,
            workflowExecution: { workflowId, runId: attrs.execution?.runId ?? '' },
            signalName,
            input: attrs.input,
            control: attrs.control ?? '',
            childWorkflowOnly: attrs.childWorkflowOnly ?? false,
            header: attrs.header,
          }),
          tasks: [{ ...this.host.key(record), kind: 'external-signal', taskQueue: '', scheduledEventId: eventId }],
        };
      }
      case CommandType.COMMAND_TYPE_CANCEL_TIMER: {
        const attrs = command.cancelTimerCommandAttributes ?? {};
        const timerId = required(attrs.timerId, 'cancelTimerCommandAttributes.timerId');
        validateIdentifierLength(timerId, 'TimerId', 'timerId');
        const startedEventId = protocolContext.getPendingTimerStartedEventId
          ? protocolContext.getPendingTimerStartedEventId(timerId)
          : pendingTimerStartedEventId(protocolContext.history, timerId);
        if (startedEventId === undefined) {
          throw new RpcError(status.FAILED_PRECONDITION, `Timer ${timerId} is not pending`);
        }
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_TIMER_CANCELED, 'timerCanceledEventAttributes', {
            timerId,
            startedEventId,
            workflowTaskCompletedEventId: completedEventId,
            identity: protocolContext.identity,
          }),
          invalidateTasks: [{ kind: 'timer', scheduledEventId: startedEventId, includeQueued: true }],
        };
      }
      case CommandType.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK: {
        const attrs = command.requestCancelActivityTaskCommandAttributes ?? {};
        const scheduledEventId = Number(attrs.scheduledEventId ?? 0);
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId <= 0) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'requestCancelActivityTaskCommandAttributes.scheduledEventId must be positive');
        }
        const cancellationState = protocolContext.getActivityCancellationState
          ? await protocolContext.getActivityCancellationState(scheduledEventId)
          : undefined;
        const scheduled = cancellationState?.scheduled ?? protocolContext.history.find(data =>
          historyEventType(data) === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED &&
          historyEventId(data) === scheduledEventId,
        );
        if (!scheduled) {
          throw new RpcError(status.FAILED_PRECONDITION, `Activity scheduled event ${scheduledEventId} was not found`);
        }
        if (cancellationState?.cancelRequested ?? this.host.activityCancelRequested(protocolContext.history, scheduledEventId)) {
          throw new RpcError(status.FAILED_PRECONDITION,
            `Activity scheduled event ${scheduledEventId} already has a cancel request`);
        }
        const cancelRequestedEvent = historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
          'activityTaskCancelRequestedEventAttributes', {
            scheduledEventId,
            workflowTaskCompletedEventId: completedEventId,
          });
        // As in Temporal, a request for an activity whose close the worker has not seen yet is recorded, and no more.
        if (cancellationState?.closeBuffered) return { event: cancelRequestedEvent };
        const pending = cancellationState?.pending ?? (await this.host.pendingActivitiesAsync(
          protocolContext.history, this.host.key(record),
        )).some(activity => Number(activity.scheduledEventId) === scheduledEventId);
        if (!pending) {
          throw new RpcError(status.FAILED_PRECONDITION, `Activity scheduled event ${scheduledEventId} is not pending`);
        }
        const isRunning = cancellationState?.isRunning ?? await this.host.activityAttemptIsRunningAsync(
          protocolContext.history, this.host.key(record), scheduledEventId,
        );
        if (isRunning) {
          const executionState = cancellationState
            ? cancellationState.executionState
            : await this.host.asyncStore.getActivityExecutionState(this.host.key(record), scheduledEventId);
          const workerCommandsEnabled = isRunning &&
            await this.host.cancelActivityWorkerCommandEnabled(record.namespaceId);
          const workerCommandTask = workerCommandsEnabled
            ? this.host.workerCommandTaskForActivity(record, scheduledEventId, executionState)
            : undefined;
          return {
            event: cancelRequestedEvent,
            ...(workerCommandTask ? { tasks: [workerCommandTask] } : {}),
          };
        }
        const canceledEvent = historyEvent(eventId + 1, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
          'activityTaskCanceledEventAttributes', {
            details: activityNotStartedCancellationDetails(),
            latestCancelRequestedEventId: eventId,
            scheduledEventId,
            startedEventId: 0,
            identity: protocolContext.identity,
          });
        return {
          events: [cancelRequestedEvent, canceledEvent],
          invalidateTasks: [
            { kind: 'activity', scheduledEventId, includeQueued: true },
            { kind: 'timeout', scheduledEventId, includeQueued: true },
          ],
        };
      }
      case CommandType.COMMAND_TYPE_RECORD_MARKER: {
        const attrs = command.recordMarkerCommandAttributes;
        if (!attrs) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'RecordMarkerCommandAttributes is not set on RecordMarkerCommand.');
        }
        const markerName = required(attrs.markerName, 'recordMarkerCommandAttributes.markerName');
        validateIdentifierLength(markerName, 'MarkerName', 'markerName');
        await this.validateCommandPayloadSize(record, payloadsMapSize(attrs.details),
          'RecordMarkerCommandAttributes.Details exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_RECORD_MARKER_ATTRIBUTES, protocolContext);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_MARKER_RECORDED, 'markerRecordedEventAttributes', {
            markerName, details: attrs.details, header: attrs.header,
            workflowTaskCompletedEventId: completedEventId,
          }),
        };
      }
      case CommandType.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES: {
        const attrs = command.upsertWorkflowSearchAttributesCommandAttributes;
        if (!attrs) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'UpsertWorkflowSearchAttributesCommandAttributes is not set on UpsertWorkflowSearchAttributesCommand.');
        }
        if (attrs.searchAttributes == null) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'SearchAttributes is not set on UpsertWorkflowSearchAttributesCommand.');
        }
        const indexedFields = attrs.searchAttributes.indexedFields;
        if (indexedFields == null || typeof indexedFields !== 'object' || Array.isArray(indexedFields) ||
          Object.keys(indexedFields).length === 0) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'IndexedFields is not set on UpsertWorkflowSearchAttributesCommand.');
        }
        attrs.searchAttributes = await this.host.mapSearchAttributePayloads(
          record.namespaceId,
          attrs.searchAttributes,
          'to-field',
          'upsertWorkflowSearchAttributesCommandAttributes.searchAttributes',
        );
        await this.host.validateSearchAttributePayloads(
          record.namespaceId,
          attrs.searchAttributes,
          'upsertWorkflowSearchAttributesCommandAttributes.searchAttributes',
        );
        await this.validateCommandPayloadSize(record, payloadFieldsDataSize(indexedFields),
          'UpsertWorkflowSearchAttributesCommandAttributes exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SEARCH_ATTRIBUTES, protocolContext);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, 'upsertWorkflowSearchAttributesEventAttributes', {
            searchAttributes: attrs.searchAttributes, workflowTaskCompletedEventId: completedEventId,
          }),
        };
      }
      case CommandType.COMMAND_TYPE_PROTOCOL_MESSAGE: {
        const messageId = required(command.protocolMessageCommandAttributes?.messageId,
          'protocolMessageCommandAttributes.messageId');
        const message = protocolContext.messages.get(messageId);
        if (!message) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Protocol message command references unknown message ID ${messageId}`);
        }
        const messageTypeUrl = workflowProtocolMessageTypeUrl(message);
        const messageBodySize = message.body
          ? temporalProtoRoot.google.protobuf.Any.encode(message.body).finish().byteLength
          : 0;
        await this.validateCommandPayloadSize(record, messageBodySize,
          `Message type ${messageTypeUrl} exceeds size limit.`,
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE, protocolContext);
        if (protocolContext.consumedMessageIds.has(messageId)) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Protocol message ID ${messageId} is referenced by more than one command`);
        }
        protocolContext.consumedMessageIds.add(messageId);
        const workflowUpdateHistoryIndex = workflowProtocolMessageTypeUrl(message).includes('temporal.api.update.v1.')
          ? protocolContext.getWorkflowUpdateHistoryIndex?.() : undefined;
        const updateApplication = this.host.applyWorkflowUpdateMessages(
          [message], protocolContext.history, eventId, this.host.key(record), workflowUpdateHistoryIndex,
          protocolContext.updateSequencingEventId,
        );
        return {
          events: updateApplication.events,
          ...(updateApplication.rejectedUpdateIds.length > 0
            ? { rejectedWorkflowUpdateIds: updateApplication.rejectedUpdateIds }
            : {}),
        };
      }
      case CommandType.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES: {
        const attrs = command.modifyWorkflowPropertiesCommandAttributes;
        if (!attrs) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'ModifyWorkflowPropertiesCommandAttributes is not set on ModifyWorkflowPropertiesCommand.');
        }
        if (!attrs.upsertedMemo) {
          throw new RpcError(status.INVALID_ARGUMENT, 'UpsertedMemo is not set on ModifyWorkflowPropertiesCommand.');
        }
        const memoFields = attrs.upsertedMemo.fields;
        if (memoFields == null || typeof memoFields !== 'object' || Array.isArray(memoFields)) {
          throw new RpcError(status.INVALID_ARGUMENT,
            'UpsertedMemo.Fields is not set on ModifyWorkflowPropertiesCommand.');
        }
        await this.validateCommandPayloadSize(record, payloadFieldsDataSize(memoFields),
          'ModifyWorkflowPropertiesCommandAttributes exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_MODIFY_WORKFLOW_PROPERTIES_ATTRIBUTES, protocolContext);
        const currentMemoFields = workflowMemoFromHistory(protocolContext.history)?.fields as
          Record<string, unknown> | undefined;
        await this.validateCommandMemoSize(record, { fields: { ...currentMemoFields, ...memoFields } },
          'ModifyWorkflowPropertiesCommandAttributes. Memo exceeds size limit.',
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_MODIFY_WORKFLOW_PROPERTIES_ATTRIBUTES, protocolContext);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED, 'workflowPropertiesModifiedEventAttributes', {
            upsertedMemo: attrs.upsertedMemo,
            workflowTaskCompletedEventId: completedEventId,
          }),
        };
      }
      case CommandType.COMMAND_TYPE_UNSPECIFIED:
        throw new RpcError(status.INVALID_ARGUMENT, `Workflow command ${commandType} is not implemented`);
      default: {
        const unsupportedCommandType: never = commandType;
        throw new RpcError(status.INVALID_ARGUMENT, `Workflow command ${unsupportedCommandType} is not implemented`);
      }
    }
  }
}
