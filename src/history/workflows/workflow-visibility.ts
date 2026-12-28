/**
 * Visibility for workflow executions: DescribeWorkflowExecution (pending activities, children, Nexus operations,
 * pause info), list/scan/count (open, closed, query-based and admin cross-namespace listings), list page tokens and
 * visibility query parsing, through the optional external visibility reader or the store.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: none; read-only.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type {
  NamespaceRecord,
  TaskStateRecord,
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowRecord,
  WorkflowStatus,
} from '../../domain.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  ExecutionStatus,
  historyEventId,
  timestamp,
  workflowTaskHistorySnapshot,
} from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { hashPageRequestIdentity } from '../../transport/page-offset-token.js';
import type { ProtoMessage } from '../../transport/proto-types.js';
import { boundedPageSize } from '../../transport/page-size.js';
import {
  durationSeconds,
  historyEventType,
  isOpenWorkflow,
  timestampMilliseconds,
  validateProtobufTimestamp,
  visibilityGroupByIndex,
  visibilityOrderByIndex,
} from '../workflow-service-helpers.js';
import {
  internalNexusHttpWorkflowType,
  nexusCircuitDestination,
  standaloneNexusWorkflowType,
} from '../nexus/nexus-history.js';
import { systemSearchAttributes } from '../../search-attributes.js';
import {
  remapSearchAttributePayloads,
  remapVisibilityFilterAliases,
  searchAttributeTypesWithAliases,
} from '../../search-attribute-aliases.js';
import {
  DEFAULT_MAX_AUTO_RESET_POINTS,
  DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  workflowAutoResetPointsFromHistory,
} from '../workflow-versioning-search-attributes.js';
import {
  parseVisibilityOrderBy,
  parseVisibilityQueryExpression,
  VisibilityQueryError,
} from '../../visibility-query.js';
import { activityArchetypeId, nexusOperationArchetypeId, workflowArchetypeId } from '../../chasm/archetypes.js';
import {
  readWorkflowExecutionInfoHistory,
  workflowMemoFromHistory,
  workflowSearchAttributesFromHistory,
} from '../workflow-execution-info.js';
import {
  adminWorkflowExecutionStates,
  effectiveWorkflowRunTimeout,
  standaloneActivityWorkflowType,
  workflowExecutionListReadConcurrency,
  workflowPriorityFromHistory,
  workflowRootExecution,
  workflowRunTimeoutDeadline,
  workflowStartedSerializationContext,
  workflowStatus,
} from './workflow-service-support.js';
import { assertRunIdFormat } from './history-page-tokens.js';
import { compareVisibilityStrings, visibilitySortOrderVersion } from '../../visibility-order.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkflowVisibility uses; see WorkflowServiceHost. */
export type WorkflowVisibilityHost = Pick<WorkflowServiceHost,
  | 'asyncStore' | 'autoResetPointsLimitForNamespace' | 'callbacks' | 'getNamespaceAsync'
  | 'historyPageMaxEvents' | 'key' | 'nexusCircuitBreaker' | 'pendingActivitiesAsync'
  | 'pendingChildExecutions' | 'requireNamespaceByIdAsync' | 'resolveExecutionAsync'
  | 'searchAttributeValueSizeLimitForNamespace'
  | 'visibilityReader' | 'workflowExecutionVersioningInfo' | 'workflowTaskHistoryView'
>;

/** temporal.server.api.adminservice.v1.ListExecutionsRequest (CountExecutionsRequest has no paging fields). */
export interface AdminExecutionsRequest {
  namespace?: string | null | undefined;
  query?: string | null | undefined;
  pageSize?: number | null | undefined;
  nextPageToken?: Uint8Array | null | undefined;
}

/**
 * The filters of ListOpenWorkflowExecutions and ListClosedWorkflowExecutions. Neither request has
 * closeTimeFilter; it is read for in-process callers, though none passes it.
 */
type ExecutionListFilterRequest =
  Pick<ApiRequest<Temporal.api.workflowservice.v1.IListClosedWorkflowExecutionsRequest>,
    'startTimeFilter' | 'executionFilter' | 'typeFilter'> & {
    closeTimeFilter?: Temporal.api.filter.v1.IStartTimeFilter | null | undefined;
  };

function executionFilterTimestampMilliseconds(value: unknown, field: string): number {
  const timestampValue = validateProtobufTimestamp(value, field);
  if (!timestampValue) throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  return timestampValue.seconds * 1_000 + timestampValue.nanos / 1_000_000;
}

// Activity details use the full History separately. These high-volume events cannot affect any of
// the remaining Describe fields, so discard them once before the workflow, child and Nexus scans.
const ignoredWorkflowInfoEvents = new Set<number>([
  EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
  EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
  EventType.EVENT_TYPE_MARKER_RECORDED,
  EventType.EVENT_TYPE_TIMER_STARTED,
  EventType.EVENT_TYPE_TIMER_FIRED,
  EventType.EVENT_TYPE_TIMER_CANCELED,
]);

export class WorkflowVisibility {
  constructor(private readonly host: WorkflowVisibilityHost) {}

  async describeWorkflowExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeWorkflowExecutionRequest>): Promise<unknown> {
    assertRunIdFormat(request.execution?.runId);
    const { record } = await this.host.resolveExecutionAsync(request);
    const key = this.host.key(record);
    const [fullHistory, namespace] = await Promise.all([
      this.host.workflowTaskHistoryView(key),
      this.host.requireNamespaceByIdAsync(record.namespaceId),
    ]);
    const history = fullHistory.filter(data => !ignoredWorkflowInfoEvents.has(historyEventType(data)));
    const maximumSearchAttributeValueSizeBytes = this.host.searchAttributeValueSizeLimitForNamespace(namespace.name);
    const maximumAutoResetPoints = this.host.autoResetPointsLimitForNamespace(namespace.name);
    const startedEvent = history.find(data => historyEventId(data) === 1);
    const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const pendingPromise = this.host.pendingActivitiesAsync(fullHistory, key, undefined, true);
    const pendingNexusOperationsPromise = this.pendingNexusOperations(history, key);
    const callbacksPromise = this.host.callbacks.workflowCallbackInfosAsync(key);
    const autoResetPoints = workflowAutoResetPointsFromHistory(
      history, maximumAutoResetPoints, record.runId,
    );
    const pauseInfo = this.workflowPauseInfo(history);
    const propagatedNexusSerializationContext = workflowStartedSerializationContext(history);
    const taskHistory = workflowTaskHistorySnapshot(history, { includeLatestStartedAttempt: false });
    const { workflowTaskState: taskState, latestScheduledEvent: lastScheduled, latestStartedEvent: lastStarted } = taskHistory;
    const versioningInfo = this.host.workflowExecutionVersioningInfo(history, record.versioningRevisionNumber, record);
    const executionTimeMs = record.executionTime ??
      record.startTime + durationMilliseconds(started?.firstWorkflowTaskBackoff);
    const lastScheduledTime = lastScheduled ? decodeHistoryEvent(lastScheduled).eventTime : undefined;
    const [pending, pendingNexusOperations, callbacks, bufferedEvents] = await Promise.all([
      pendingPromise, pendingNexusOperationsPromise, callbacksPromise,
      isOpenWorkflow(record.status) ? this.host.asyncStore.listBufferedWorkflowEvents(key) : [],
    ]);
    const requestIdInfos = this.requestIdInfos(record, history, bufferedEvents);
    const historyWithBuffered = bufferedEvents.length ? history.concat(bufferedEvents) : history;
    return {
      executionConfig: {
        taskQueue: { name: record.taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
        workflowExecutionTimeout: started?.workflowExecutionTimeout,
        workflowRunTimeout: started?.workflowRunTimeout,
        defaultWorkflowTaskTimeout: started?.workflowTaskTimeout,
        userMetadata: startedEvent ? decodeHistoryEvent(startedEvent).userMetadata : undefined,
      },
      workflowExecutionInfo: {
        execution: { workflowId: record.workflowId, runId: record.runId },
        type: { name: record.workflowType },
        startTime: timestamp(record.startTime),
        closeTime: record.closeTime ? timestamp(record.closeTime) : undefined,
        status: workflowStatus(record.status),
        historyLength: record.nextEventId - 1,
        historySizeBytes: record.historySizeBytes ?? fullHistory.reduce((size, event) => size + event.byteLength, 0),
        ...(record.stateTransitionCount === undefined ? {} : { stateTransitionCount: record.stateTransitionCount }),
        taskQueue: record.taskQueue,
        // As in Temporal: the start time plus the first workflow task backoff (start delay, cron, retry).
        executionTime: timestamp(executionTimeMs),
        ...(record.closeTime ? { executionDuration: durationSeconds(Math.max(0, record.closeTime - executionTimeMs)) } : {}),
        firstRunId: String(started?.firstExecutionRunId || record.runId),
        ...(started?.parentWorkflowExecution?.workflowId ? {
          parentNamespaceId: String(started.parentWorkflowNamespaceId ?? ''),
          parentExecution: started.parentWorkflowExecution,
        } : {}),
        rootExecution: workflowRootExecution(record, history),
        memo: workflowMemoFromHistory(history),
        searchAttributes: remapSearchAttributePayloads(workflowSearchAttributesFromHistory(
          history, record.reportedProblems, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
        ), namespace.customSearchAttributeAliases, 'to-alias'),
        ...(autoResetPoints.length ? { autoResetPoints: { points: autoResetPoints } } : {}),
        versioningInfo,
        workerDeploymentName: versioningInfo.deploymentVersion?.deploymentName ?? '',
        priority: workflowPriorityFromHistory(history),
      },
      pendingActivities: pending,
      pendingChildren: this.host.pendingChildExecutions(historyWithBuffered),
      pendingWorkflowTask: taskState === 'none' ? undefined : {
        state: taskState === 'started' ? 2 : 1,
        scheduledEventId: lastScheduled ? historyEventId(lastScheduled) : 0,
        startedEventId: lastStarted ? historyEventId(lastStarted) : 0,
        // As in Temporal (PendingWorkflowTaskInfo): when the task was scheduled and started, and its attempt.
        scheduledTime: lastScheduledTime,
        originalScheduledTime: lastScheduledTime,
        ...(taskState === 'started' && lastStarted ? { startedTime: decodeHistoryEvent(lastStarted).eventTime } : {}),
        attempt: Math.max(1, Number(lastScheduled
          ? eventAttributes(lastScheduled, 'workflowTaskScheduledEventAttributes')?.attempt ?? 1
          : 1)),
      },
      callbacks,
      pendingNexusOperations,
      workflowExtendedInfo: {
        ...this.workflowLifetimeInfo(record, startedEvent),
        cancelRequested: historyWithBuffered
          .some(data => historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED),
        requestIdInfos,
        ...(pauseInfo ? { pauseInfo } : {}),
        ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
      },
    };
  }

  /** When the run started, was reset and will time out. A reset run keeps the start event of the run it was reset from. */
  private workflowLifetimeInfo(
    record: WorkflowRecord,
    startedEvent: Uint8Array | undefined,
  ): ProtoMessage<Temporal.api.workflow.v1.IWorkflowExecutionExtendedInfo> {
    const event = startedEvent ? decodeHistoryEvent(startedEvent) : undefined;
    const started = event?.workflowExecutionStartedEventAttributes;
    if (!event || !started) return {};
    const isReset = Boolean(started.originalExecutionRunId) && started.originalExecutionRunId !== record.runId;
    const executionTimeoutMs = durationMilliseconds(started.workflowExecutionTimeout);
    const executionExpiration = timestampMilliseconds(started.workflowExecutionExpirationTime) ||
      (executionTimeoutMs > 0 ? timestampMilliseconds(event.eventTime) + executionTimeoutMs : 0);
    const runExpiration = workflowRunTimeoutDeadline(
      record.startTime, effectiveWorkflowRunTimeout(started.workflowRunTimeout, started.workflowExecutionTimeout),
      isReset ? 0 : durationMilliseconds(started.firstWorkflowTaskBackoff), executionExpiration,
    );
    return {
      originalStartTime: event.eventTime ?? null,
      ...(isReset ? { lastResetTime: timestamp(record.startTime) } : {}),
      ...(executionExpiration > 0 ? { executionExpirationTime: timestamp(executionExpiration) } : {}),
      ...(runExpiration === undefined ? {} : { runExpirationTime: timestamp(runExpiration) }),
    };
  }

  /** The start requests this run answers for: the one that created it and those attached to it since. */
  private requestIdInfos(
    record: WorkflowRecord,
    history: readonly Uint8Array[],
    bufferedEvents: readonly Uint8Array[],
  ): Record<string, { eventType: number; eventId: number; buffered: boolean }> {
    const infos = new Map<string, { eventType: number; eventId: number; buffered: boolean }>();
    // A reset stores its request ID with a prefix (see WorkflowControl.resetWorkflowExecution).
    const startRequestId = record.startRequestId?.replace(/^reset:/, '');
    if (startRequestId) {
      infos.set(startRequestId, { eventType: EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, eventId: 1, buffered: false });
    }
    for (const [events, buffered] of [[history, false], [bufferedEvents, true]] as const) {
      for (const data of events) {
        const eventType = historyEventType(data);
        if (eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) continue;
        const requestId = eventAttributes(data, 'workflowExecutionOptionsUpdatedEventAttributes')?.attachedRequestId;
        if (requestId) infos.set(requestId, { eventType, eventId: buffered ? 0 : historyEventId(data), buffered });
      }
    }
    return Object.fromEntries(infos);
  }

  async pendingNexusOperations(history: Uint8Array[], key: WorkflowKey): Promise<Record<string, unknown>[]> {
    const scheduled = new Map<number, {
      scheduledTime: Temporal.api.history.v1.IHistoryEvent['eventTime'];
      attributes: Temporal.api.history.v1.INexusOperationScheduledEventAttributes;
    }>();
    const started = new Map<number, Temporal.api.history.v1.INexusOperationStartedEventAttributes | null | undefined>();
    const cancelRequested = new Map<number, {
      eventId: number;
      eventTime: { seconds?: unknown; nanos?: number | null } | null | undefined;
      attributes: Temporal.api.history.v1.INexusOperationCancelRequestedEventAttributes | null | undefined;
    }>();
    const cancelCompleted = new Map<number, { eventTime: { seconds?: unknown; nanos?: number | null } | null | undefined }>();
    const cancelFailed = new Map<number, {
      eventTime: { seconds?: unknown; nanos?: number | null } | null | undefined;
      failure: Temporal.api.failure.v1.IFailure | null | undefined;
    }>();
    const closed = new Set<number>();
    for (const data of history) {
      const eventType = historyEventType(data);
      if (eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED &&
        eventType !== EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT) continue;
      const event = decodeHistoryEvent(data);
      if (eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED) {
        scheduled.set(Number(event.eventId), {
          scheduledTime: event.eventTime,
          // A NEXUS_OPERATION_SCHEDULED event carries these attributes.
          attributes: event.nexusOperationScheduledEventAttributes!,
        });
      } else if (eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED) {
        const attrs = event.nexusOperationStartedEventAttributes;
        started.set(Number(attrs?.scheduledEventId ?? 0), attrs);
      } else if (eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED) {
        const attrs = event.nexusOperationCancelRequestedEventAttributes;
        cancelRequested.set(Number(attrs?.scheduledEventId ?? 0), {
          eventId: Number(event.eventId), eventTime: event.eventTime, attributes: attrs,
        });
      } else if (eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED) {
        const attrs = event.nexusOperationCancelRequestCompletedEventAttributes;
        cancelCompleted.set(Number(attrs?.scheduledEventId ?? 0), { eventTime: event.eventTime });
      } else if (eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED) {
        const attrs = event.nexusOperationCancelRequestFailedEventAttributes;
        cancelFailed.set(Number(attrs?.scheduledEventId ?? 0), {
          eventTime: event.eventTime,
          failure: attrs?.failure,
        });
      } else if (
        eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
        eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED ||
        eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
        eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT
      ) {
        const attrs = eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED
          ? event.nexusOperationCompletedEventAttributes
          : eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED
            ? event.nexusOperationFailedEventAttributes
            : eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED
              ? event.nexusOperationCanceledEventAttributes : event.nexusOperationTimedOutEventAttributes;
        closed.add(Number(attrs?.scheduledEventId ?? 0));
      }
    }
    const now = Date.now();
    const State = temporal.api.enums.v1.PendingNexusOperationState;
    const CancellationState = temporal.api.enums.v1.NexusOperationCancellationState;
    const openOperations = [...scheduled.entries()].filter(([scheduledEventId]) => !closed.has(scheduledEventId));
    const taskStatesByScheduledEventId = new Map<number, {
      task: TaskStateRecord | undefined;
      cancelTask: TaskStateRecord | undefined;
    }>();
    for (let offset = 0; offset < openOperations.length; offset += workflowExecutionListReadConcurrency) {
      const batch = openOperations.slice(offset, offset + workflowExecutionListReadConcurrency);
      const taskStates = await Promise.all(batch.map(async ([scheduledEventId]) => {
        const task = await this.host.asyncStore.getTaskState(key, scheduledEventId, 'nexus') ??
          await this.host.asyncStore.getTaskState(key, scheduledEventId, 'nexus-external');
        const cancellation = cancelRequested.get(scheduledEventId);
        const cancelTask = cancellation
          ? await this.host.asyncStore.getTaskState(key, scheduledEventId, 'nexus-cancel') ??
            await this.host.asyncStore.getTaskState(key, scheduledEventId, 'nexus-external-cancel')
          : undefined;
        return [scheduledEventId, { task, cancelTask }] as const;
      }));
      for (const [scheduledEventId, taskState] of taskStates) {
        taskStatesByScheduledEventId.set(scheduledEventId, taskState);
      }
    }
    const results: Record<string, unknown>[] = [];
    for (const [scheduledEventId, item] of scheduled.entries()) {
      if (closed.has(scheduledEventId)) continue;
      const start = started.get(scheduledEventId);
      const taskState = taskStatesByScheduledEventId.get(scheduledEventId);
      const task = taskState?.task;
      const backingOff = !start && task?.state === 'queued' && task.availableAt > now;
      const circuitDestination = nexusCircuitDestination(item.attributes);
      const circuitBlockedUntil = circuitDestination
        ? this.host.nexusCircuitBreaker.blockedUntil(key.namespaceId, circuitDestination, now) : undefined;
      const circuitBlocked = circuitBlockedUntil !== undefined;
      const cancellation = cancelRequested.get(scheduledEventId);
      const cancelTask = taskState?.cancelTask;
      const completed = cancelCompleted.has(scheduledEventId);
      const failed = cancelFailed.get(scheduledEventId);
      const cancelBackingOff = !completed && !failed && cancelTask?.state === 'queued' && cancelTask.availableAt > now;
      const cancelState = completed ? CancellationState.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED
        : failed ? CancellationState.NEXUS_OPERATION_CANCELLATION_STATE_FAILED
          : cancellation && circuitBlocked ? CancellationState.NEXUS_OPERATION_CANCELLATION_STATE_BLOCKED
            : cancelBackingOff ? CancellationState.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF
              : CancellationState.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED;
      const scheduledTime = item.scheduledTime;
      results.push({
        endpoint: String(item.attributes.endpoint ?? ''),
        service: String(item.attributes.service ?? ''),
        operation: String(item.attributes.operation ?? ''),
        operationId: String(start?.operationId ?? start?.operationToken ?? ''),
        operationToken: String(start?.operationToken ?? start?.operationId ?? ''),
        scheduledEventId,
        scheduledTime,
        scheduleToCloseTimeout: item.attributes.scheduleToCloseTimeout,
        scheduleToStartTimeout: item.attributes.scheduleToStartTimeout,
        startToCloseTimeout: item.attributes.startToCloseTimeout,
        state: start ? State.PENDING_NEXUS_OPERATION_STATE_STARTED
          : circuitBlocked ? State.PENDING_NEXUS_OPERATION_STATE_BLOCKED
            : backingOff ? State.PENDING_NEXUS_OPERATION_STATE_BACKING_OFF
              : State.PENDING_NEXUS_OPERATION_STATE_SCHEDULED,
        attempt: Math.max(1, Number(task?.attempt ?? 0)),
        ...(!start && circuitBlocked && circuitBlockedUntil !== undefined
          ? { nextAttemptScheduleTime: timestamp(circuitBlockedUntil) }
          : !start && backingOff && task ? { nextAttemptScheduleTime: timestamp(task.availableAt) } : {}),
        ...(!start && circuitBlocked ? { blockedReason: 'The circuit breaker is open.' } : {}),
        ...(cancellation ? {
          cancellationInfo: {
            requestedTime: cancellation.eventTime,
            state: cancelState,
            attempt: Math.max(1, Number(cancelTask?.attempt ?? 0)),
            ...(completed || failed ? { lastAttemptCompleteTime: (completed ? cancelCompleted.get(scheduledEventId) : failed)?.eventTime } : {}),
            ...(failed?.failure ? { lastAttemptFailure: failed.failure } : {}),
            ...(circuitBlocked && circuitBlockedUntil !== undefined
              ? { nextAttemptScheduleTime: timestamp(circuitBlockedUntil) }
              : cancelBackingOff && cancelTask ? { nextAttemptScheduleTime: timestamp(cancelTask.availableAt) } : {}),
            blockedReason: circuitBlocked ? 'The circuit breaker is open.' : '',
          },
        } : {}),
      });
    }
    return results;
  }

  private workflowPauseInfo(history: Uint8Array[]): Record<string, unknown> | undefined {
    for (let index = history.length - 1; index >= 0; index--) {
      const transition = history[index]!;
      const type = historyEventType(transition);
      if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED) return undefined;
      if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED) {
        const attrs = eventAttributes(transition, 'workflowExecutionPausedEventAttributes');
        return {
          identity: attrs?.identity ?? '',
          reason: attrs?.reason ?? '',
          pausedTime: decodeHistoryEvent(transition).eventTime,
        };
      }
    }
    return undefined;
  }

  async listOpenWorkflowExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.IListOpenWorkflowExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const filter = this.executionListFilter(request, 'open');
    return this.listExecutionsPage(namespace, filter, request.maximumPageSize, request.nextPageToken ?? undefined);
  }

  async listClosedWorkflowExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.IListClosedWorkflowExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const filter = this.executionListFilter(request, 'closed');
    const statusFilter = Number(request.statusFilter?.status ?? 0);
    if (statusFilter) filter.status = this.workflowStatusFromProto(statusFilter);
    return this.listExecutionsPage(namespace, filter, request.maximumPageSize, request.nextPageToken ?? undefined);
  }

  visibilityListPageState(
    token: Uint8Array | undefined,
    allowCursor = true,
    requestIdentity?: string,
  ): {
    mode: 'cursor' | 'offset';
    offset: number;
    queryTime: number;
    cursor?: WorkflowListCursor;
    request?: string;
  } {
    if (!token?.length) return { mode: allowCursor ? 'cursor' : 'offset', offset: 0, queryTime: Date.now() };
    const tokenText = Buffer.from(token).toString('utf8');
    if (/^\d+$/.test(tokenText)) {
      if (requestIdentity !== undefined) {
        throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this workflow list request');
      }
      const offset = Number(tokenText);
      if (Number.isSafeInteger(offset)) return { mode: 'offset', offset, queryTime: Date.now() };
    } else {
      try {
        const parsed = JSON.parse(tokenText) as Record<string, unknown>;
        if (parsed.version === 2) {
          const queryTime = parsed.queryTime === undefined ? Date.now() : Number(parsed.queryTime);
          const cursorValue = parsed.cursor as Record<string, unknown> | undefined;
          const sortValues = cursorValue?.sortValues;
          if (allowCursor && typeof parsed.request === 'string' &&
            (requestIdentity === undefined || parsed.request === requestIdentity) &&
            Number.isSafeInteger(queryTime) && queryTime > 0 && Array.isArray(sortValues) &&
            sortValues.every(value => value === null || typeof value === 'string' ||
              typeof value === 'number' && Number.isFinite(value) || typeof value === 'boolean')) {
            return {
              mode: 'cursor',
              offset: 0,
              queryTime,
              cursor: { sortValues: sortValues as WorkflowListCursor['sortValues'] },
              request: parsed.request,
            };
          }
          throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this workflow list request');
        }
        const offset = Number(parsed.offset);
        const queryTime = Number(parsed.queryTime);
        const matchesRequest = requestIdentity === undefined ||
          (parsed.requestHash !== undefined
            ? parsed.requestHash === hashPageRequestIdentity(requestIdentity)
            : parsed.request === requestIdentity);
        if (matchesRequest &&
          Number.isSafeInteger(offset) && offset >= 0 && Number.isSafeInteger(queryTime) && queryTime > 0) {
          return { mode: 'offset', offset, queryTime };
        }
      } catch {
        // The token is reported through the shared validation error below.
      }
    }
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken must contain a valid visibility page cursor');
  }

  async listWorkflowExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.IListWorkflowExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const requestIdentity = JSON.stringify([
      namespace.id, 'visibility', String(request.query ?? ''), visibilitySortOrderVersion,
    ]);
    const page = this.visibilityListPageState(
      request.nextPageToken as Uint8Array | undefined,
      true,
      requestIdentity,
    );
    const filter = await this.parseVisibilityQueryAsync(String(request.query ?? ''), namespace.id, page.queryTime);
    return this.listExecutionsPage(
      namespace,
      filter,
      request.pageSize,
      request.nextPageToken as Uint8Array | undefined,
      page.queryTime,
      page.offset,
      page.cursor,
      requestIdentity,
      page.mode,
    );
  }

  async listAdminExecutions(request: AdminExecutionsRequest): Promise<unknown> {
    const namespaceName = String(request.namespace ?? '').trim();
    const query = String(request.query ?? '');
    const requestIdentity = JSON.stringify([namespaceName, query, visibilitySortOrderVersion]);
    const page = this.adminExecutionListPageState(request.nextPageToken, requestIdentity);
    const namespace = namespaceName ? await this.host.getNamespaceAsync(namespaceName) : undefined;
    const filter = namespace
      ? await this.parseVisibilityQueryAsync(query, namespace.id, page.queryTime)
      : this.parseVisibilityQueryWithAttributes(query, {}, page.queryTime);
    filter.includeInternal = true;

    const pageSize = boundedPageSize(request.pageSize);
    const cursorPage = page.mode === 'cursor'
      ? namespace
        ? await this.listVisibilityWorkflowsPage(namespace.id, filter, pageSize + 1, page.cursor)
        : await this.listVisibilityWorkflowsAcrossNamespacesPage(filter, pageSize + 1, page.cursor)
      : undefined;
    const fetched = cursorPage?.records ?? (namespace
      ? await this.listVisibilityWorkflows(namespace.id, filter, pageSize + 1, page.offset)
      : await this.listVisibilityWorkflowsAcrossNamespaces(filter, pageSize + 1, page.offset));
    const hasMore = fetched.length > pageSize;
    const records = fetched.slice(0, pageSize);
    const namespaceById = new Map((namespace ? [namespace] : await this.host.asyncStore.listNamespaces())
      .map(item => [item.id, item] as const));
    const executions = await this.workflowRecordListInfos(records, async record => {
      const closed = record.status !== 'running' && record.status !== 'paused';
      const historySizeBytes = record.historySizeBytes ?? (closed
        ? (await readWorkflowExecutionInfoHistory(
          this.host.asyncStore,
          this.host.key(record),
          this.host.historyPageMaxEvents,
          { includeEvents: false },
        )).historySizeBytes
        : 0);
      const closeTime = record.closeTime ?? undefined;
      const executionTime = record.executionTime ?? record.startTime;
      const executionDurationMs = closeTime === undefined ? undefined : Math.max(0, closeTime - executionTime);
      const namespaceRecord = namespaceById.get(record.namespaceId);
      return {
        namespaceId: record.namespaceId,
        namespace: namespaceRecord?.name ?? '',
        archetypeId: this.adminExecutionArchetypeId(record.workflowType),
        businessId: record.workflowId,
        runId: record.runId,
        state: closed
          ? adminWorkflowExecutionStates.WORKFLOW_EXECUTION_STATE_COMPLETED
          : adminWorkflowExecutionStates.WORKFLOW_EXECUTION_STATE_RUNNING,
        startTime: timestamp(record.startTime),
        ...(closeTime === undefined ? {} : { closeTime: timestamp(closeTime) }),
        ...(executionDurationMs === undefined ? {} : {
          executionDuration: {
            seconds: Math.floor(executionDurationMs / 1_000),
            nanos: Math.floor((executionDurationMs % 1_000) * 1_000_000),
          },
        }),
        historyLength: closed ? record.nextEventId - 1 : 0,
        historySizeBytes,
        ...(closed && record.stateTransitionCount !== undefined
          ? { stateTransitionCount: record.stateTransitionCount } : {}),
      };
    }, workflowExecutionListReadConcurrency);
    const nextOffset = page.offset + records.length;
    const nextCursor = cursorPage?.cursors[records.length - 1];
    if (hasMore && page.mode === 'cursor' && !nextCursor) {
      throw new Error('Admin workflow visibility page is missing its cursor record');
    }
    return {
      executions,
      nextPageToken: hasMore
        ? page.mode === 'cursor'
          ? Buffer.from(JSON.stringify({ version: 2, request: requestIdentity, cursor: nextCursor, queryTime: page.queryTime }))
          : Buffer.from(JSON.stringify({ version: 1, request: requestIdentity, offset: nextOffset, queryTime: page.queryTime }))
        : new Uint8Array(),
    };
  }

  async countAdminExecutions(request: Omit<AdminExecutionsRequest, 'pageSize' | 'nextPageToken'>): Promise<unknown> {
    const namespaceName = String(request.namespace ?? '').trim();
    const query = String(request.query ?? '');
    const namespace = namespaceName ? await this.host.getNamespaceAsync(namespaceName) : undefined;
    const { filter, groupByAttribute } = await this.parseCountVisibilityQueryAsync(query, namespace?.id);
    filter.includeInternal = true;

    if (!groupByAttribute) {
      return {
        count: namespace
          ? await this.countVisibilityWorkflows(namespace.id, filter)
          : await this.countVisibilityWorkflowsAcrossNamespaces(filter),
      };
    }

    const values = groupByAttribute === 'ExecutionStatus'
      ? (namespace
        ? await this.countVisibilityWorkflowsByStatus(namespace.id, filter)
        : await this.countVisibilityWorkflowsAcrossNamespacesByStatus(filter))
        .sort((left, right) => workflowStatus(left.status) - workflowStatus(right.status))
        .map(({ status: workflowExecutionStatus, count }) => ({
          value: this.workflowStatusGroupValue(workflowExecutionStatus), count,
        }))
      : await this.countVisibilityWorkflowsBySearchAttribute(namespace?.id, filter, groupByAttribute);
    const groups = values.map(({ value, count }) => ({
      groupValues: [{
        metadata: { encoding: Buffer.from('json/plain') },
        data: Buffer.from(JSON.stringify(value)),
      }],
      count,
    }));
    return { count: groups.reduce((total, group) => total + group.count, 0), groups };
  }

  private adminExecutionListPageState(
    value: unknown,
    requestIdentity: string,
  ): {
    mode: 'cursor' | 'offset';
    offset: number;
    queryTime: number;
    cursor?: WorkflowListCursor;
  } {
    // protobufjs can decode an unset bytes field as an empty array: treat it as no token.
    if (value === undefined || value === null || Array.isArray(value) && value.length === 0) {
      return { mode: 'cursor', offset: 0, queryTime: Date.now() };
    }
    if (!(value instanceof Uint8Array)) throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken must be bytes');
    if (value.byteLength === 0) return { mode: 'cursor', offset: 0, queryTime: Date.now() };
    let cursor: Record<string, unknown>;
    try {
      cursor = JSON.parse(Buffer.from(value).toString('utf8')) as Record<string, unknown>;
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    }
    if (cursor.version === 2) {
      const cursorValue = cursor.cursor as Record<string, unknown> | undefined;
      const sortValues = cursorValue?.sortValues;
      const queryTime = Number(cursor.queryTime);
      if (cursor.request !== requestIdentity || !Number.isSafeInteger(queryTime) || queryTime <= 0 ||
        !Array.isArray(sortValues) || !sortValues.every(item => item === null || typeof item === 'string' ||
          typeof item === 'number' && Number.isFinite(item) || typeof item === 'boolean')) {
        throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this execution list request');
      }
      return {
        mode: 'cursor',
        offset: 0,
        queryTime,
        cursor: { sortValues: sortValues as WorkflowListCursor['sortValues'] },
      };
    }
    const offset = Number(cursor.offset);
    const queryTime = Number(cursor.queryTime);
    if (cursor.version !== 1 || cursor.request !== requestIdentity || !Number.isSafeInteger(offset) || offset < 0 ||
      !Number.isSafeInteger(queryTime) || queryTime <= 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this execution list request');
    }
    return { mode: 'offset', offset, queryTime };
  }

  private adminExecutionArchetypeId(workflowType: string): number {
    if (workflowType === standaloneActivityWorkflowType) return activityArchetypeId;
    if (workflowType === standaloneNexusWorkflowType || workflowType === internalNexusHttpWorkflowType) {
      return nexusOperationArchetypeId;
    }
    return workflowArchetypeId;
  }

  async countWorkflowExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.ICountWorkflowExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const { filter, groupByAttribute } = await this.parseCountVisibilityQueryAsync(
      String(request.query ?? ''), namespace.id,
    );
    if (!groupByAttribute) return { count: await this.countVisibilityWorkflows(namespace.id, filter) };

    const groups = groupByAttribute === 'ExecutionStatus'
      ? (await this.countVisibilityWorkflowsByStatus(namespace.id, filter))
        .sort((left, right) => workflowStatus(left.status) - workflowStatus(right.status))
        .map(({ status: workflowExecutionStatus, count }) => ({
          value: this.workflowStatusGroupValue(workflowExecutionStatus), count,
        }))
      : (await this.countVisibilityWorkflowsBySearchAttribute(namespace.id, filter, groupByAttribute))
        .sort((left, right) => compareVisibilityStrings(left.value, right.value));
    const responseGroups = groups.map(({ value, count }) => ({
      groupValues: [{
        metadata: { encoding: Buffer.from('json/plain') },
        data: Buffer.from(JSON.stringify(value)),
      }],
      count,
    }));
    return { count: responseGroups.reduce((total, group) => total + group.count, 0), groups: responseGroups };
  }

  private workflowStatusGroupValue(value: WorkflowStatus): string {
    switch (value) {
      case 'running': return 'Running';
      case 'completed': return 'Completed';
      case 'failed': return 'Failed';
      case 'canceled': return 'Canceled';
      case 'terminated': return 'Terminated';
      case 'continued-as-new': return 'ContinuedAsNew';
      case 'timed-out': return 'TimedOut';
      case 'paused': return 'Paused';
    }
  }

  async workflowRecordListInfos(
    records: WorkflowRecord[],
    getInfo: (record: WorkflowRecord) => Promise<Record<string, unknown>>,
    concurrency = 32,
  ): Promise<Record<string, unknown>[]> {
    const infos: Record<string, unknown>[] = [];
    for (let start = 0; start < records.length; start += concurrency) {
      infos.push(...await Promise.all(records.slice(start, start + concurrency).map(getInfo)));
    }
    return infos;
  }

  private executionListFilter(request: ExecutionListFilterRequest, scope: 'open' | 'closed'): WorkflowFilter {
    const timeFilter = request.startTimeFilter;
    const earliest = timeFilter?.earliestTime
      ? executionFilterTimestampMilliseconds(timeFilter.earliestTime, 'startTimeFilter.earliestTime') : undefined;
    const latest = timeFilter?.latestTime
      ? executionFilterTimestampMilliseconds(timeFilter.latestTime, 'startTimeFilter.latestTime') : undefined;
    // As in Temporal (errEarliestTimeIsGreaterThanLatestTime).
    if (earliest !== undefined && latest !== undefined && earliest > latest) {
      throw new RpcError(status.INVALID_ARGUMENT, 'EarliestTime in StartTimeFilter should not be larger than LatestTime');
    }
    if (scope === 'open') {
      return {
        openOnly: true,
        ...this.executionListIdentityFilter(request),
        ...(earliest !== undefined ? { startTimeAfter: earliest } : {}),
        ...(latest !== undefined ? { startTimeBefore: latest } : {}),
      };
    }
    // As in Temporal, the time filter of a closed listing bounds the close time.
    const closeTimeFilter = request.closeTimeFilter;
    const closeAfter = [earliest, closeTimeFilter?.earliestTime
      ? executionFilterTimestampMilliseconds(closeTimeFilter.earliestTime, 'closeTimeFilter.earliestTime') : undefined]
      .filter((value): value is number => value !== undefined);
    const closeBefore = [latest, closeTimeFilter?.latestTime
      ? executionFilterTimestampMilliseconds(closeTimeFilter.latestTime, 'closeTimeFilter.latestTime') : undefined]
      .filter((value): value is number => value !== undefined);
    return {
      excludeRunning: true,
      ...this.executionListIdentityFilter(request),
      ...(closeAfter.length ? { closeTimeAfter: Math.max(...closeAfter) } : {}),
      ...(closeBefore.length ? { closeTimeBefore: Math.min(...closeBefore) } : {}),
    };
  }

  private executionListIdentityFilter(
    request: Pick<ExecutionListFilterRequest, 'executionFilter' | 'typeFilter'>,
  ): Pick<WorkflowFilter, 'workflowId' | 'workflowType'> {
    return {
      ...(request.executionFilter?.workflowId ? { workflowId: request.executionFilter.workflowId } : {}),
      ...(request.typeFilter?.name ? { workflowType: request.typeFilter.name } : {}),
    };
  }

  async listExecutionsPage(
    namespace: NamespaceRecord,
    filter: WorkflowFilter,
    requestedSize: unknown,
    nextPageToken: Uint8Array | undefined,
    visibilityQueryTime?: number,
    visibilityOffset?: number,
    visibilityCursor?: WorkflowListCursor,
    visibilityRequestIdentity?: string,
    visibilityPageMode?: 'cursor' | 'offset',
  ): Promise<unknown> {
    const pageSize = boundedPageSize(requestedSize);
    const requestIdentity = visibilityRequestIdentity ??
      JSON.stringify([namespace.id, filter, visibilitySortOrderVersion]);
    const page = visibilityPageMode === undefined
      ? this.visibilityListPageState(nextPageToken, true, requestIdentity)
      : {
        mode: visibilityPageMode,
        offset: visibilityOffset ?? 0,
        queryTime: visibilityQueryTime ?? Date.now(),
        ...(visibilityCursor === undefined ? {} : { cursor: visibilityCursor }),
      };
    const offset = page.offset;
    const cursorPage = page.mode === 'cursor'
      ? await this.listVisibilityWorkflowsPage(namespace.id, filter, pageSize + 1, page.cursor)
      : undefined;
    const fetched = cursorPage?.records ?? await this.listVisibilityWorkflows(namespace.id, filter, pageSize + 1, offset);
    const hasMore = fetched.length > pageSize;
    const records = fetched.slice(0, pageSize);
    const executions = await this.workflowRecordListInfos(records, async record => {
      const { events, historySizeBytes } = await readWorkflowExecutionInfoHistory(
        this.host.asyncStore,
        this.host.key(record),
        this.host.historyPageMaxEvents,
        { countBytes: record.historySizeBytes === undefined },
      );
      return this.workflowExecutionInfo(
        record, events, historySizeBytes,
        this.host.searchAttributeValueSizeLimitForNamespace(namespace.name),
        this.host.autoResetPointsLimitForNamespace(namespace.name),
        namespace.customSearchAttributeAliases,
      );
    }, workflowExecutionListReadConcurrency);
    const nextOffset = offset + records.length;
    const nextCursor = cursorPage?.cursors[records.length - 1];
    if (hasMore && page.mode === 'cursor' && !nextCursor) {
      throw new Error('Workflow visibility page is missing its cursor record');
    }
    return {
      executions,
      nextPageToken: hasMore
        ? page.mode === 'cursor'
          ? Buffer.from(JSON.stringify({
            version: 2,
            request: requestIdentity,
            cursor: nextCursor,
            queryTime: page.queryTime,
          }))
          : Buffer.from(JSON.stringify({
            offset: nextOffset,
            queryTime: page.queryTime,
            requestHash: hashPageRequestIdentity(requestIdentity),
          }))
        : new Uint8Array(),
    };
  }

  listVisibilityWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ) {
    return this.host.visibilityReader
      ? this.host.visibilityReader.listWorkflowsPage(namespaceId, filter, pageSize, cursor)
      : this.host.asyncStore.listWorkflowsPage(namespaceId, filter, pageSize, cursor);
  }

  listVisibilityWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<WorkflowRecord[]> {
    return this.host.visibilityReader
      ? this.host.visibilityReader.listWorkflows(namespaceId, filter, pageSize, offset)
      : this.host.asyncStore.listWorkflows(namespaceId, filter, pageSize, offset);
  }

  private listVisibilityWorkflowsAcrossNamespaces(
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<WorkflowRecord[]> {
    return this.host.visibilityReader
      ? this.host.visibilityReader.listWorkflowsAcrossNamespaces(filter, pageSize, offset)
      : this.host.asyncStore.listWorkflowsAcrossNamespaces(filter, pageSize, offset);
  }

  private listVisibilityWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ) {
    return this.host.visibilityReader
      ? this.host.visibilityReader.listWorkflowsAcrossNamespacesPage(filter, pageSize, cursor)
      : this.host.asyncStore.listWorkflowsAcrossNamespacesPage(filter, pageSize, cursor);
  }

  countVisibilityWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    return this.host.visibilityReader
      ? this.host.visibilityReader.countWorkflows(namespaceId, filter)
      : this.host.asyncStore.countWorkflows(namespaceId, filter);
  }

  private countVisibilityWorkflowsAcrossNamespaces(filter: WorkflowFilter): Promise<number> {
    return this.host.visibilityReader
      ? this.host.visibilityReader.countWorkflowsAcrossNamespaces(filter)
      : this.host.asyncStore.countWorkflowsAcrossNamespaces(filter);
  }

  countVisibilityWorkflowsByStatus(
    namespaceId: string,
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.host.visibilityReader
      ? this.host.visibilityReader.countWorkflowsByStatus(namespaceId, filter)
      : this.host.asyncStore.countWorkflowsByStatus(namespaceId, filter);
  }

  countVisibilityWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    return this.host.visibilityReader
      ? this.host.visibilityReader.countWorkflowsBySearchAttribute(namespaceId, filter, attributeName)
      : this.host.asyncStore.countWorkflowsBySearchAttribute(namespaceId, filter, attributeName);
  }

  private countVisibilityWorkflowsAcrossNamespacesByStatus(
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.host.visibilityReader
      ? this.host.visibilityReader.countWorkflowsAcrossNamespacesByStatus(filter)
      : this.host.asyncStore.countWorkflowsAcrossNamespacesByStatus(filter);
  }

  workflowExecutionInfo(
    record: WorkflowRecord,
    history: Uint8Array[],
    historySizeBytes?: number,
    maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
    maximumAutoResetPoints = DEFAULT_MAX_AUTO_RESET_POINTS,
    aliases?: Record<string, string>,
  ): Record<string, unknown> {
    const versioningInfo = this.host.workflowExecutionVersioningInfo(history, record.versioningRevisionNumber, record);
    const autoResetPoints = workflowAutoResetPointsFromHistory(
      history, maximumAutoResetPoints, record.runId,
    );
    return {
      execution: { workflowId: record.workflowId, runId: record.runId },
      type: { name: record.workflowType },
      startTime: timestamp(record.startTime),
      closeTime: record.closeTime ? timestamp(record.closeTime) : undefined,
      status: workflowStatus(record.status),
      historyLength: record.nextEventId - 1,
      historySizeBytes: record.historySizeBytes ?? historySizeBytes ?? history.reduce((size, event) => size + event.byteLength, 0),
      ...(record.stateTransitionCount === undefined ? {} : { stateTransitionCount: record.stateTransitionCount }),
      taskQueue: record.taskQueue,
      executionTime: timestamp(record.executionTime ?? record.startTime),
      // As in Temporal visibility: a closed run reports how long it ran after its execution time.
      ...(record.closeTime ? {
        executionDuration: durationSeconds(Math.max(0, record.closeTime - (record.executionTime ?? record.startTime))),
      } : {}),
      memo: workflowMemoFromHistory(history),
      searchAttributes: remapSearchAttributePayloads(workflowSearchAttributesFromHistory(
        history, record.reportedProblems, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
      ), aliases, 'to-alias'),
      ...(autoResetPoints.length ? { autoResetPoints: { points: autoResetPoints } } : {}),
      versioningInfo,
      workerDeploymentName: versioningInfo.deploymentVersion?.deploymentName ?? '',
    };
  }

  async parseVisibilityQueryAsync(query: string, namespaceId: string, queryTime = Date.now()): Promise<WorkflowFilter> {
    const [customAttributeTypes, namespace] = await Promise.all([
      this.host.asyncStore.listCustomSearchAttributes(namespaceId),
      this.host.asyncStore.getNamespaceById(namespaceId),
    ]);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    return this.parseVisibilityQueryWithAttributes(
      query, customAttributeTypes, queryTime, namespace.customSearchAttributeAliases,
    );
  }

  parseVisibilityQueryWithAttributes(
    query: string,
    customAttributeTypes: Record<string, number>,
    queryTime: number,
    aliases?: Record<string, string>,
  ): WorkflowFilter {
    try {
      const attributeTypes = searchAttributeTypesWithAliases(customAttributeTypes, aliases);
      const orderByIndex = visibilityOrderByIndex(query);
      const filterQuery = orderByIndex === undefined ? query : query.slice(0, orderByIndex).trim();
      const visibilityQuery = parseVisibilityQueryExpression(
        filterQuery,
        attributeTypes,
        systemSearchAttributes,
        queryTime,
        { datetimeNumbersRequireIntegerNanoseconds: true, requireRfc3339DateString: true },
      );
      const orderBy = orderByIndex === undefined ? undefined : parseVisibilityOrderBy(
        query.slice(orderByIndex).replace(/^ORDER\s+BY\s+/i, ''),
        attributeTypes,
        systemSearchAttributes,
      );
      return remapVisibilityFilterAliases({
        ...(visibilityQuery ? { visibilityQuery } : {}),
        visibilityQuerySpecified: true,
        ...(orderBy ? { orderBy } : {}),
      }, aliases, 'to-field');
    } catch (error) {
      if (error instanceof VisibilityQueryError) throw new RpcError(status.INVALID_ARGUMENT, error.message);
      throw error;
    }
  }

  private async parseCountVisibilityQueryAsync(
    query: string,
    namespaceId: string | undefined,
  ): Promise<{ filter: WorkflowFilter; groupByAttribute?: string }> {
    const groupByIndex = this.countGroupByIndex(query);
    if (groupByIndex === undefined) {
      return {
        filter: namespaceId === undefined
          ? this.parseVisibilityQueryWithAttributes(query, {}, Date.now())
          : await this.parseVisibilityQueryAsync(query, namespaceId),
      };
    }
    const groupBy = /^GROUP\s+BY\s+([A-Za-z_][A-Za-z0-9_]*)$/i.exec(query.slice(groupByIndex).trim());
    if (!groupBy) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Count queries support grouping by a single Search Attribute');
    }
    const suppliedName = groupBy[1]!;
    const canonicalName = suppliedName.toLowerCase() === 'executionstatus'
      ? 'ExecutionStatus'
      : suppliedName.toLowerCase() === 'temporalnamespacedivision'
        ? 'TemporalNamespaceDivision'
        : suppliedName;
    const namespace = namespaceId ? await this.host.asyncStore.getNamespaceById(namespaceId) : undefined;
    if (namespaceId && !namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    const fieldName = namespace
      ? Object.entries(namespace.customSearchAttributeAliases ?? {})
        .find(([, alias]) => alias === canonicalName)?.[0] ?? canonicalName
      : canonicalName;
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    if (fieldName !== 'ExecutionStatus' && fieldName !== 'TemporalNamespaceDivision') {
      if (!fieldName.startsWith('TemporalLowCardinalityKeyword')) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'Count queries support ExecutionStatus, TemporalNamespaceDivision, or registered TemporalLowCardinalityKeyword attributes registered as Keyword');
      }
      const registeredTypes = namespaceId === undefined
        ? await this.customSearchAttributeTypesAcrossNamespaces(fieldName)
        : [(await this.host.asyncStore.listCustomSearchAttributes(namespaceId!))[fieldName]];
      if (!registeredTypes.some(type => type !== undefined) ||
        registeredTypes.some(type => type !== undefined && type !== indexedValueType.INDEXED_VALUE_TYPE_KEYWORD)) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'Count queries support ExecutionStatus, TemporalNamespaceDivision, or registered TemporalLowCardinalityKeyword attributes registered as Keyword');
      }
    }
    return {
      filter: namespaceId === undefined
        ? this.parseVisibilityQueryWithAttributes(query.slice(0, groupByIndex).trim(), {}, Date.now())
        : await this.parseVisibilityQueryAsync(query.slice(0, groupByIndex).trim(), namespaceId),
      groupByAttribute: fieldName,
    };
  }

  private async customSearchAttributeTypesAcrossNamespaces(attributeName: string): Promise<number[]> {
    const namespaces = await this.host.asyncStore.listNamespaces();
    const types: number[] = [];
    for (let offset = 0; offset < namespaces.length; offset += 32) {
      const registries = await Promise.all(namespaces.slice(offset, offset + 32).map(namespace =>
        this.host.asyncStore.listCustomSearchAttributes(namespace.id)));
      for (const registry of registries) {
        const type = registry[attributeName];
        if (type !== undefined) types.push(type);
      }
    }
    return types;
  }

  countGroupByIndex(query: string): number | undefined {
    return visibilityGroupByIndex(query);
  }

  private workflowStatusFromProto(value: number): WorkflowStatus {
    switch (value) {
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING: return 'running';
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED: return 'completed';
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED: return 'failed';
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED: return 'canceled';
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED: return 'terminated';
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW: return 'continued-as-new';
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT: return 'timed-out';
      case ExecutionStatus.WORKFLOW_EXECUTION_STATUS_PAUSED: return 'paused';
      default: throw new RpcError(status.INVALID_ARGUMENT, `Unknown workflow status ${value}`);
    }
  }
}
