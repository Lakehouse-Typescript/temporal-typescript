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
import { temporal } from '../../temporal-proto.js';
import type { temporal as Temporal } from '@temporalio/proto';
import type { NewTask, WorkflowRecord, WorkflowStart, WorkflowStatus } from '../../domain.js';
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
import { normalizeScheduleSpec } from '../schedule-engine.js';
import {
  decodeMessage,
  durationSeconds,
  historyEventType,
  required,
  validateNonNegativeProtobufDuration,
} from '../workflow-service-helpers.js';
import { workflowTimeSkippingStartState } from '../time-skipping/time-skipping-service.js';
import {
  nexusCancelRequested,
  nexusOperationClosed,
  nexusOperationScheduled,
  nexusOperationStarted,
} from '../nexus/nexus-history.js';
import {
  CommandType,
  type ProtoDurationValue,
  type WorkflowProtocolCommandContext,
  WorkflowTaskCommandFailureError,
  WorkflowTaskFailedCause,
  activityNotStartedCancellationDetails,
  effectiveWorkflowRunTimeout,
  isPositiveProtoDuration,
  mergeTaskPriority,
  normalizeActivityTimeouts,
  normalizeProtoDuration,
  normalizeTimerStartToFireTimeout,
  pendingTimerStartedEventId,
  validateTaskPriority,
  workflowPriorityFromHistory,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkflowCommands uses; see WorkflowServiceHost. */
export type WorkflowCommandsHost = Pick<WorkflowServiceHost,
  | 'activityAttemptIsRunningAsync' | 'activityCancelRequested' | 'activityRetryPolicyWithDefaults'
  | 'applyWorkflowUpdateMessages' | 'asyncStore' | 'cancelActivityWorkerCommandEnabled' | 'continueAsNewPlan'
  | 'getNamespaceAsync' | 'key' | 'mapSearchAttributePayloads' | 'nexus' | 'pendingActivitiesAsync'
  | 'pendingActivitiesWithPauses' | 'validateSearchAttributePayloads' | 'workerCommandTaskForActivity'
  | 'workflowCronSuccessor' | 'workflowEventTime' | 'workflowRetryPolicyWithDefaults'
>;

export class WorkflowCommands {
  constructor(private readonly host: WorkflowCommandsHost) {}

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
        const plan = await this.host.continueAsNewPlan(record, command, completedEventId, eventId, protocolContext.sessionInfo);
        return { event: plan.event, status: 'continued-as-new', successorWorkflow: plan.successor };
      }
      case CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION: {
        const attrs = command.startChildWorkflowExecutionCommandAttributes ?? {};
        const workflowId = required(attrs.workflowId, 'startChildWorkflowExecutionCommandAttributes.workflowId');
        const workflowType = required(attrs.workflowType?.name, 'startChildWorkflowExecutionCommandAttributes.workflowType.name');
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
        let workflowTaskTimeout = requestedWorkflowTaskTimeout && isPositiveProtoDuration(requestedWorkflowTaskTimeout)
          ? requestedWorkflowTaskTimeout
          : durationSeconds(10_000);
        if (workflowRunTimeout && durationMilliseconds(workflowRunTimeout) > 0 &&
          durationMilliseconds(workflowTaskTimeout) > durationMilliseconds(workflowRunTimeout)) {
          workflowTaskTimeout = workflowRunTimeout as ProtoDurationValue;
        }
        const cronSchedule = String(attrs.cronSchedule ?? '');
        if (cronSchedule) {
          try {
            normalizeScheduleSpec({ cronString: [cronSchedule] });
          } catch (error) {
            throw new RpcError(status.INVALID_ARGUMENT,
              `Invalid CronSchedule on StartChildWorkflowExecutionCommand: ${error instanceof Error ? error.message : String(error)}`);
          }
        }
        const parentNamespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
        if (!parentNamespace) throw new RpcError(status.NOT_FOUND, `Namespace ${record.namespaceId} was not found`);
        const namespaceName = attrs.namespace ? required(attrs.namespace, 'startChildWorkflowExecutionCommandAttributes.namespace') : parentNamespace.name;
        validateIdentifierLength(namespaceName, 'Namespace', 'namespace');
        const childNamespace = attrs.namespace
          ? await this.host.asyncStore.getNamespaceByName(namespaceName)
          : parentNamespace;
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
        const timeSkipping = workflowTimeSkippingStartState(record, protocolContext.history, false);
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED, 'startChildWorkflowExecutionInitiatedEventAttributes', {
            namespace: namespaceName,
            namespaceId: childNamespace?.id ?? '',
            workflowId,
            workflowType: { name: workflowType },
            taskQueue: { name: taskQueue },
            input: attrs.input,
            workflowExecutionTimeout,
            workflowRunTimeout,
            workflowTaskTimeout,
            parentClosePolicy: attrs.parentClosePolicy ?? 1,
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
        const parentNamespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
        const namespace = String(attrs.namespace || parentNamespace?.name || '');
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, 'requestCancelExternalWorkflowExecutionInitiatedEventAttributes', {
            workflowTaskCompletedEventId: completedEventId,
            namespace,
            namespaceId: namespace === parentNamespace?.name
              ? record.namespaceId
              : (await this.host.asyncStore.getNamespaceByName(namespace))?.id ?? '',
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
        const parentNamespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
        const namespace = String(attrs.namespace || parentNamespace?.name || '');
        return {
          event: historyEvent(eventId, EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, 'signalExternalWorkflowExecutionInitiatedEventAttributes', {
            workflowTaskCompletedEventId: completedEventId,
            namespace,
            namespaceId: namespace === parentNamespace?.name
              ? record.namespaceId
              : (await this.host.asyncStore.getNamespaceByName(namespace))?.id ?? '',
            workflowExecution: { workflowId, runId: attrs.execution?.runId ?? '' },
            signalName: required(attrs.signalName, 'signalExternalWorkflowExecutionCommandAttributes.signalName'),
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
        const pending = cancellationState?.pending ?? (await this.host.pendingActivitiesAsync(
          protocolContext.history, this.host.key(record),
        )).some(activity => Number(activity.scheduledEventId) === scheduledEventId);
        if (!pending) {
          throw new RpcError(status.FAILED_PRECONDITION, `Activity scheduled event ${scheduledEventId} is not pending`);
        }
        const cancelRequestedEvent = historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
          'activityTaskCancelRequestedEventAttributes', {
            scheduledEventId,
            workflowTaskCompletedEventId: completedEventId,
          });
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
        if (protocolContext.consumedMessageIds.has(messageId)) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Protocol message ID ${messageId} is referenced by more than one command`);
        }
        protocolContext.consumedMessageIds.add(messageId);
        const workflowUpdateHistoryIndex = workflowProtocolMessageTypeUrl(message).includes('temporal.api.update.v1.')
          ? protocolContext.getWorkflowUpdateHistoryIndex?.() : undefined;
        const updateApplication = this.host.applyWorkflowUpdateMessages(
          [message], protocolContext.history, eventId, this.host.key(record), workflowUpdateHistoryIndex,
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
