/**
 * Standalone Nexus operation executions: start, describe, poll, list, count, request-cancel, terminate and delete,
 * their batch targets, and the API gate.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: a standalone Nexus operation is stored as a synthetic workflow run (standaloneNexusWorkflowId);
 * operations re-read it and commit with its expected next event ID.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type {
  NewTask,
  WorkflowFilter,
  WorkflowKey,
  VisibilityQueryExpression,
  WorkflowRecord,
  WorkflowStatus,
} from '../../domain.js';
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
import {
  decodeMessage,
  durationSeconds,
  historyEventType,
  isOpenWorkflow,
  required,
  timestampMilliseconds,
  validateNonNegativeProtobufDuration,
  validateTimestampMilliseconds,
} from '../workflow-service-helpers.js';
import { validateNexusOperationHeader } from '../nexus-http-headers.js';
import { batchOperationResourceExhausted } from '../batch-operations/batch-operation-service.js';
import {
  standaloneNexusOperationId, standaloneNexusWorkflowId, standaloneNexusWorkflowType,
} from '../nexus/nexus-history.js';
import { remapSearchAttributePayloads } from '../../search-attribute-aliases.js';
import {
  type StandaloneExecutionQueryOptions,
  nexusOperationQueryAttributes,
  nexusSerializationContextFromTarget,
  standaloneNexusCancellationReasonRequestType,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import { monotonicNow } from '../../timers.js';
import { standaloneExecutionSortOrderVersion, visibilitySortOrderVersion } from '../../visibility-order.js';

/** Members of TemporalWorkflowService that StandaloneNexusOperations uses; see WorkflowServiceHost. */
export type StandaloneNexusOperationsHost = Pick<WorkflowServiceHost,
  | 'activityExecutionQueryHasLocalPredicate' | 'activityExecutionQueryNeedsHistory' | 'asyncStore'
  | 'businessIdReuseLimiter' | 'callbacks' | 'compareStandaloneExecutionQueryResults'
  | 'countVisibilityWorkflows' | 'countVisibilityWorkflowsBySearchAttribute'
  | 'countVisibilityWorkflowsByStatus' | 'executionAlreadyStartedError' | 'getNamespaceAsync'
  | 'isActivityExecutionQueryAttribute' | 'key' | 'listVisibilityWorkflows' | 'listVisibilityWorkflowsPage'
  | 'mapSearchAttributePayloads' | 'nexus' | 'nexusOperationExecutionPageQuery'
  | 'nexusOperationExecutionQueryValue' | 'nexusOperationExecutionStatusGroupValue'
  | 'nexusOperationExecutionStatusName' | 'parseNexusOperationCountQueryAsync'
  | 'parseNexusOperationVisibilityQuery' | 'pendingNexusOperations' | 'pollTimeoutMs'
  | 'requireNamespaceByIdAsync' | 'standaloneExecutionQueryCount' | 'standaloneExecutionQueryGroupCounts'
  | 'standaloneExecutionQueryPage' | 'standaloneExecutionQueryResults' | 'validateRequestLinks'
  | 'validateSearchAttributePayloads' | 'visibilityListPageState' | 'workflowRecordListInfos'
  | 'workflowTaskCompletionPaginationConfigProvider'
>;

type NexusOperationScheduledAttributes = Temporal.api.history.v1.INexusOperationScheduledEventAttributes;

interface StandaloneNexusHistorySnapshot {
  stateSizeBytes: number;
  started?: Temporal.api.history.v1.INexusOperationStartedEventAttributes;
  cancellationRequest?: {
    eventId: number;
    eventTime: Temporal.api.history.v1.IHistoryEvent['eventTime'];
  };
  firstTerminal?: Temporal.api.history.v1.HistoryEvent;
  latestTerminal?: Temporal.api.history.v1.HistoryEvent;
  terminated?: Temporal.api.history.v1.HistoryEvent;
}

/** The fields that name a standalone Nexus operation in Describe, Poll, RequestCancel, Terminate and Delete. */
interface StandaloneNexusOperationRef {
  namespace?: string | null | undefined;
  operationId?: string | null | undefined;
  runId?: string | null | undefined;
}

function validateStandaloneNexusDeadlines(
  baseTime: number,
  deadlines: readonly { field: string; milliseconds: number }[],
): void {
  for (const deadline of deadlines) {
    if (deadline.milliseconds > 0) {
      validateTimestampMilliseconds(baseTime + deadline.milliseconds, `${deadline.field} deadline`);
    }
  }
}

export class StandaloneNexusOperations {
  constructor(private readonly host: StandaloneNexusOperationsHost) {}

  async listStandaloneNexusOperationBatchTargets(
    namespaceId: string,
    plan: WorkflowFilter,
    maximumExecutionCount: number,
  ): Promise<Array<{ operationId: string; runId: string }>> {
    const filter = this.host.nexusOperationExecutionPageQuery(plan);
    const results = await this.host.standaloneExecutionQueryResults(namespaceId, plan, filter, {
      workflowType: standaloneNexusWorkflowType,
      localAttributes: nexusOperationQueryAttributes,
      listInfos: records => this.standaloneNexusOperationListInfos(records),
      queryValue: (info, record, attributeName) =>
        this.host.nexusOperationExecutionQueryValue(info, record, attributeName),
    });
    if (results.length > maximumExecutionCount) {
      throw batchOperationResourceExhausted(
        `Batch operation exceeds the maximum of ${maximumExecutionCount} executions for this namespace`,
      );
    }
    return results.map(result => ({
      operationId: String(result.info.operationId ?? this.standaloneNexusOperationId(result.record)),
      runId: result.record.runId,
    }));
  }

  async withStandaloneNexusOperationGate<Request extends { namespace?: string | null | undefined }>(
    request: Request,
    operation: (request: Request) => Promise<unknown>,
  ): Promise<unknown> {
    if (!this.host.workflowTaskCompletionPaginationConfigProvider
      .standaloneNexusOperationsEnabledForNamespace(String(request.namespace ?? ''))) {
      throw new RpcError(status.UNIMPLEMENTED, 'Standalone Nexus operation is disabled');
    }
    return operation(request);
  }

  async startNexusOperationExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IStartNexusOperationExecutionRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    request.searchAttributes = await this.host.mapSearchAttributePayloads(
      namespace.id, request.searchAttributes, 'to-field', 'searchAttributes',
    );
    await this.host.validateSearchAttributePayloads(namespace.id, request.searchAttributes, 'searchAttributes');
    this.host.callbacks.validateCompletionCallbacks(
      request.completionCallbacks,
      namespace.name,
      0,
      this.host.workflowTaskCompletionPaginationConfigProvider
        .standaloneNexusOperationEnabledCallbackKindsForNamespace(namespace.name),
    );
    this.host.validateRequestLinks(request, namespace.name);
    const operationId = required(request.operationId, 'operationId');
    const endpointName = required(request.endpoint, 'endpoint');
    const service = required(request.service, 'service');
    const operation = required(request.operation, 'operation');
    validateNexusOperationHeader(request.nexusHeader, 'nexusHeader');
    const scheduleToCloseTimeout = validateNonNegativeProtobufDuration(
      request.scheduleToCloseTimeout, 'scheduleToCloseTimeout',
    );
    const scheduleToStartTimeout = validateNonNegativeProtobufDuration(
      request.scheduleToStartTimeout, 'scheduleToStartTimeout',
    );
    const startToCloseTimeout = validateNonNegativeProtobufDuration(
      request.startToCloseTimeout, 'startToCloseTimeout',
    );
    const scheduleToCloseMs = durationMilliseconds(scheduleToCloseTimeout);
    const scheduleToStartMs = durationMilliseconds(scheduleToStartTimeout);
    const startToCloseMs = durationMilliseconds(startToCloseTimeout);
    if (scheduleToCloseMs <= 0 && startToCloseMs <= 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'scheduleToCloseTimeout or startToCloseTimeout is required');
    }
    const deadlines = [
      { field: 'scheduleToCloseTimeout', milliseconds: scheduleToCloseMs },
      { field: 'scheduleToStartTimeout', milliseconds: scheduleToStartMs },
      { field: 'startToCloseTimeout', milliseconds: startToCloseMs },
    ];
    validateStandaloneNexusDeadlines(Date.now(), deadlines);
    const endpointRecord = await this.host.asyncStore.getNexusEndpointByName(endpointName) ??
      await this.host.asyncStore.getNexusEndpoint(endpointName);
    if (!endpointRecord) throw new RpcError(status.NOT_FOUND, `Nexus endpoint ${endpointName} was not found`);
    const endpoint = decodeMessage<Temporal.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, endpointRecord.endpointData);
    const worker = endpoint.spec?.target?.worker;
    const external = endpoint.spec?.target?.external;
    if (!worker && !external) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus endpoint has no valid target');

    const reusePolicy = Number(request.idReusePolicy ?? temporal.api.enums.v1.NexusOperationIdReusePolicy.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE) ||
      temporal.api.enums.v1.NexusOperationIdReusePolicy.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE;
    const conflictPolicy = Number(request.idConflictPolicy ?? temporal.api.enums.v1.NexusOperationIdConflictPolicy.NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL) ||
      temporal.api.enums.v1.NexusOperationIdConflictPolicy.NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL;
    const ReusePolicy = temporal.api.enums.v1.NexusOperationIdReusePolicy;
    const ConflictPolicy = temporal.api.enums.v1.NexusOperationIdConflictPolicy;
    if (![ReusePolicy.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE,
      ReusePolicy.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
      ReusePolicy.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE].includes(reusePolicy)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'idReusePolicy is invalid');
    }
    if (![ConflictPolicy.NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL,
      ConflictPolicy.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING].includes(conflictPolicy)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'idConflictPolicy is invalid');
    }

    const workflowId = this.standaloneNexusWorkflowId(operationId);
    const callerRequestId = String(request.requestId || randomUUID());
    const previousRequest = await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, callerRequestId);
    if (previousRequest) return { runId: previousRequest.runId, started: false };
    const current = await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (current && isOpenWorkflow(current.status)) {
      if (conflictPolicy === ConflictPolicy.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING) {
        return { runId: current.runId, started: false };
      }
      throw await this.host.executionAlreadyStartedError(current, `Nexus operation ${operationId} is already running`, 'nexus');
    }
    if (current && reusePolicy === ReusePolicy.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE) {
      throw await this.host.executionAlreadyStartedError(current, `Nexus operation ${operationId} has already been used`, 'nexus');
    }
    if (current && reusePolicy === ReusePolicy.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY &&
      !['failed', 'canceled', 'terminated', 'timed-out'].includes(current.status)) {
      throw await this.host.executionAlreadyStartedError(current, `Nexus operation ${operationId} did not close with an unsuccessful status`, 'nexus');
    }

    const runId = randomUUID();
    const handlerRequestId = randomUUID();
    const startedAt = Date.now();
    validateStandaloneNexusDeadlines(startedAt, deadlines);
    const key: WorkflowKey = { namespaceId: namespace.id, workflowId, runId };
    const taskQueue = worker ? required(worker.taskQueue, 'Nexus endpoint target taskQueue') : '';
    const targetNamespace = worker ? await this.host.getNamespaceAsync(required(worker.namespace, 'Nexus endpoint target namespace')) : undefined;
    // The scheduled event's nexusHeader is a map<string, string>, as for a workflow's ScheduleNexusOperation command.
    const nexusHeader: Record<string, string> = {};
    for (const [name, value] of Object.entries(request.nexusHeader ?? {})) nexusHeader[name] = String(value);
    const scheduledEventId = 2;
    const scheduledAttributes = {
      endpoint: endpointRecord.name,
      endpointId: endpointRecord.id,
      service,
      operation,
      input: request.input,
      ...(scheduleToCloseTimeout ? { scheduleToCloseTimeout } : {}),
      ...(scheduleToStartTimeout ? { scheduleToStartTimeout } : {}),
      ...(startToCloseTimeout ? { startToCloseTimeout } : {}),
      nexusHeader,
      workflowTaskCompletedEventId: 0,
      requestId: handlerRequestId,
    };
    const workflowStarted = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      'workflowExecutionStartedEventAttributes', {
        workflowType: { name: standaloneNexusWorkflowType },
        taskQueue: { name: taskQueue },
        input: request.input ? { payloads: [request.input] } : { payloads: [] },
        workflowTaskTimeout: durationSeconds(0),
        identity: request.identity ?? '',
        workflowId,
        originalExecutionRunId: runId,
        firstExecutionRunId: runId,
        attempt: 1,
        requestId: callerRequestId,
        searchAttributes: request.searchAttributes,
        completionCallbacks: request.completionCallbacks,
        propagatedNexusSerializationContext: {
          endpoint: endpointRecord.name,
          service,
          operation,
        },
      }, startedAt, { userMetadata: request.userMetadata, links: request.links });
    const scheduledEvent = historyEvent(scheduledEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
      'nexusOperationScheduledEventAttributes', scheduledAttributes, startedAt);
    const additionalTasks: NewTask[] = [{
      ...key,
      kind: worker ? 'nexus' : 'nexus-external',
      taskQueue,
      ...(targetNamespace ? { taskQueueNamespaceId: targetNamespace.id } : {}),
      scheduledEventId,
      availableAt: startedAt,
    }];
    if (scheduleToStartMs > 0) additionalTasks.push({
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId,
      timeoutType: 'nexus-schedule-to-start',
      availableAt: startedAt + scheduleToStartMs,
    });
    if (scheduleToCloseMs > 0) additionalTasks.push({
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId,
      timeoutType: 'nexus-schedule-to-close',
      availableAt: startedAt + scheduleToCloseMs,
    });
    const businessIdReuseReservation = this.host.businessIdReuseLimiter?.reserve(
      namespace.id, namespace.name, operationId, 'nexus-operation',
    );
    try {
      let created: boolean;
      try {
        created = await this.host.asyncStore.startWorkflow({
          ...key,
          requestId: callerRequestId,
          workflowType: standaloneNexusWorkflowType,
          taskQueue,
          startedAt,
          events: [workflowStarted, scheduledEvent],
          taskScheduledEventId: scheduledEventId,
          additionalTasks,
          scheduleWorkflowTask: false,
        });
      } catch (error) {
        const duplicateRequest = await Promise.resolve()
          .then(() => this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, callerRequestId))
          .catch(() => undefined);
        if (duplicateRequest) return { runId: duplicateRequest.runId, started: false };
        throw error;
      }
      if (!created) {
        const duplicateRequest = await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, callerRequestId);
        if (duplicateRequest) return { runId: duplicateRequest.runId, started: false };
        const existing = await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
        if (existing && isOpenWorkflow(existing.status) && conflictPolicy ===
          ConflictPolicy.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING) {
          return { runId: existing.runId, started: false };
        }
        if (existing) throw await this.host.executionAlreadyStartedError(existing, `Nexus operation ${operationId} is already running`, 'nexus');
        throw new RpcError(status.ALREADY_EXISTS, `Nexus operation ${operationId} is already running`);
      }
      businessIdReuseReservation?.commit();
      return { runId, started: true };
    } finally {
      businessIdReuseReservation?.release();
    }
  }

  async describeNexusOperationExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeNexusOperationExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const expectedToken = request.longPollToken?.length ? Buffer.from(request.longPollToken) : undefined;
    if (!expectedToken) return (await this.describeNexusOperationExecutionSnapshot(request)).response;
    if (!String(request.runId ?? '')) {
      throw new RpcError(status.INVALID_ARGUMENT, 'runId must be set when longPollToken is present');
    }

    const deadline = monotonicNow() + this.host.pollTimeoutMs;
    let snapshot = await this.describeNexusOperationExecutionSnapshot(request);
    let changeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(snapshot.key);
    snapshot = await this.describeNexusOperationExecutionSnapshot(request);
    for (;;) {
      if (snapshot.terminal || !snapshot.token || !snapshot.token.equals(expectedToken) || signal?.aborted) {
        return snapshot.response;
      }
      const remainingMs = deadline - monotonicNow();
      if (remainingMs <= 0) return snapshot.response;

      await this.host.asyncStore.waitForWorkflowHistoryChange(
        snapshot.key, changeVersion, Math.min(1_000, remainingMs), signal,
      );
      if (signal?.aborted) return snapshot.response;
      changeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(snapshot.key);
      snapshot = await this.describeNexusOperationExecutionSnapshot(request);
    }
  }

  private async describeNexusOperationExecutionSnapshot(
    request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeNexusOperationExecutionRequest>,
  ): Promise<{ response: Record<string, unknown>; key: WorkflowKey; token: Buffer | undefined; terminal: boolean }> {
    const { record, history } = await this.getStandaloneNexusOperation(request);
    const { scheduledEvent, scheduledEventId, scheduled } = this.latestStandaloneNexusSchedule(history);
    const historySnapshot = this.standaloneNexusHistorySnapshot(history, scheduledEventId);
    const info = await this.standaloneNexusOperationInfo(
      record, history, historySnapshot, scheduledEvent, scheduledEventId, scheduled, true,
    );
    const outcome = this.standaloneNexusOperationOutcome(record, historySnapshot);
    const token = outcome ? undefined : Buffer.from(String(record.nextEventId));
    const response = {
      runId: record.runId,
      info,
      ...(request.includeInput ? { input: scheduled?.input } : {}),
      ...(request.includeOutcome && outcome?.result ? { result: outcome.result } : {}),
      ...(request.includeOutcome && outcome?.failure ? { failure: outcome.failure } : {}),
      ...(token ? { longPollToken: token } : {}),
      completionCallbacks: await this.host.callbacks.nexusCallbackInfos(this.host.key(record)),
    };
    return { response, key: this.host.key(record), token, terminal: Boolean(outcome) };
  }

  async pollNexusOperationExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IPollNexusOperationExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const waitStage = Number(request.waitStage ?? temporal.api.enums.v1.NexusOperationWaitStage.NEXUS_OPERATION_WAIT_STAGE_UNSPECIFIED);
    const Stage = temporal.api.enums.v1.NexusOperationWaitStage;
    if (![Stage.NEXUS_OPERATION_WAIT_STAGE_UNSPECIFIED, Stage.NEXUS_OPERATION_WAIT_STAGE_STARTED,
      Stage.NEXUS_OPERATION_WAIT_STAGE_CLOSED].includes(waitStage)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'waitStage is invalid');
    }
    const deadline = monotonicNow() + this.host.pollTimeoutMs;
    const initialRecord = await this.getStandaloneNexusOperationRecordAsync(request);
    const key = this.host.key(initialRecord);
    let changeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(key);
    let record = await this.host.asyncStore.getWorkflow(key);
    if (!record) {
      throw new RpcError(status.NOT_FOUND, `Nexus operation ${this.standaloneNexusOperationId(initialRecord)} was not found`);
    }
    let history = await this.host.asyncStore.listHistory(record);
    for (;;) {
      const { scheduledEventId, scheduled } = this.latestStandaloneNexusSchedule(history);
      const historySnapshot = this.standaloneNexusHistorySnapshot(history, scheduledEventId);
      const started = historySnapshot.started;
      const outcome = this.standaloneNexusOperationOutcome(record, historySnapshot);
      const propagatedNexusSerializationContext = nexusSerializationContextFromTarget(scheduled);
      const currentStage = outcome ? Stage.NEXUS_OPERATION_WAIT_STAGE_CLOSED
        : started ? Stage.NEXUS_OPERATION_WAIT_STAGE_STARTED : Stage.NEXUS_OPERATION_WAIT_STAGE_UNSPECIFIED;
      if (signal?.aborted || waitStage === Stage.NEXUS_OPERATION_WAIT_STAGE_UNSPECIFIED ||
        currentStage >= waitStage || monotonicNow() >= deadline) {
        return {
          runId: record.runId,
          waitStage: currentStage,
          ...(started?.operationToken ? { operationToken: started.operationToken } : {}),
          ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
          ...(outcome?.result ? { result: outcome.result } : {}),
          ...(outcome?.failure ? { failure: outcome.failure } : {}),
        };
      }
      const remainingMs = deadline - monotonicNow();
      if (remainingMs <= 0) continue;
      await this.host.asyncStore.waitForWorkflowHistoryChange(key, changeVersion, Math.min(1_000, remainingMs), signal);
      if (signal?.aborted) continue;
      changeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(key);
      const refreshed = await this.host.asyncStore.getWorkflow(key);
      if (!refreshed) {
        throw new RpcError(status.NOT_FOUND, `Nexus operation ${this.standaloneNexusOperationId(initialRecord)} was not found`);
      }
      record = refreshed;
      history = await this.host.asyncStore.listHistory(record);
    }
  }

  async listNexusOperationExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.IListNexusOperationExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const query = String(request.query ?? '');
    const requestIdentity = JSON.stringify([
      namespace.id, 'nexus-operation-visibility', query, visibilitySortOrderVersion,
      standaloneExecutionSortOrderVersion,
    ]);
    const pageState = this.host.visibilityListPageState(
      request.nextPageToken as Uint8Array | undefined,
      true,
      requestIdentity,
    );
    const plan = await this.host.parseNexusOperationVisibilityQuery(query, namespace.id, pageState.queryTime);
    const hasLocalQuery = this.host.activityExecutionQueryNeedsHistory(plan, nexusOperationQueryAttributes);
    if (request.nextPageToken?.length) {
      const tokenText = Buffer.from(request.nextPageToken).toString('utf8');
      if (!/^\d+$/.test(tokenText)) {
        try {
          const tokenValue = JSON.parse(tokenText) as Record<string, unknown>;
          if (typeof tokenValue.request === 'string' && tokenValue.request !== requestIdentity) {
            throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this Nexus operation list request');
          }
        } catch (error) {
          if (error instanceof RpcError) throw error;
        }
      }
      if (plan.orderBy?.some(order => this.host.isActivityExecutionQueryAttribute(order.attributeName)) &&
        pageState.mode === 'cursor') {
        throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken does not match this Nexus operation list request');
      }
    }
    const pageSize = boundedPageSize(request.pageSize);
    const offset = pageState.offset;
    const filter = this.host.nexusOperationExecutionPageQuery(plan);
    let page: Record<string, unknown>[];
    let hasMore: boolean;
    let nextPageToken: Uint8Array;
    if (!hasLocalQuery) {
      const cursorPage = pageState.mode === 'cursor'
        ? await this.host.listVisibilityWorkflowsPage(namespace.id, filter, pageSize + 1, pageState.cursor)
        : undefined;
      const records = cursorPage?.records ?? await this.host.listVisibilityWorkflows(namespace.id, filter, pageSize + 1, offset);
      hasMore = records.length > pageSize;
      const returned = records.slice(0, pageSize);
      page = await this.standaloneNexusOperationListInfos(returned);
      if (hasMore && pageState.mode === 'cursor') {
        const cursor = cursorPage?.cursors[pageSize - 1];
        if (!cursor) throw new Error('Nexus operation visibility page is missing its cursor record');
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
      const queryOptions: StandaloneExecutionQueryOptions = {
        workflowType: standaloneNexusWorkflowType,
        localAttributes: nexusOperationQueryAttributes,
        listInfos: records => this.standaloneNexusOperationListInfos(records),
        queryValue: (info, record, attributeName) =>
          this.host.nexusOperationExecutionQueryValue(info, record, attributeName),
      };
      if (plan.orderBy?.some(order => this.host.isActivityExecutionQueryAttribute(order.attributeName, nexusOperationQueryAttributes))) {
        const matches = await this.host.standaloneExecutionQueryResults(namespace.id, plan, filter, queryOptions);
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
        const result = await this.host.standaloneExecutionQueryPage(
          namespace.id, plan, filter, offset, pageSize, queryOptions, pageState.cursor,
        );
        hasMore = result.hasMore;
        page = result.executions.map(match => match.info);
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
    return { operations: page, nextPageToken };
  }

  async countNexusOperationExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.ICountNexusOperationExecutionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const { filter: plan, groupByAttribute } = await this.host.parseNexusOperationCountQueryAsync(
      String(request.query ?? ''), namespace.id, Date.now(),
    );
    const filter = this.host.nexusOperationExecutionPageQuery(plan);
    const hasLocalPredicate = this.host.activityExecutionQueryHasLocalPredicate(
      plan.visibilityQuery,
      nexusOperationQueryAttributes,
    );
    const queryOptions: StandaloneExecutionQueryOptions = {
      workflowType: standaloneNexusWorkflowType,
      localAttributes: nexusOperationQueryAttributes,
      listInfos: records => this.standaloneNexusOperationListInfos(records),
      queryValue: (info, record, attributeName) =>
        this.host.nexusOperationExecutionQueryValue(info, record, attributeName),
    };
    if (!groupByAttribute) {
      if (!hasLocalPredicate) return { count: await this.host.countVisibilityWorkflows(namespace.id, filter), groups: [] };
      return {
        count: await this.host.standaloneExecutionQueryCount(namespace.id, plan, filter, queryOptions),
        groups: [],
      };
    }
    let groups: Array<{ value: string; count: number }>;
    if (groupByAttribute === 'ExecutionStatus' && hasLocalPredicate) {
      groups = await this.host.standaloneExecutionQueryGroupCounts(
        namespace.id,
        plan,
        filter,
        queryOptions,
        match => this.host.nexusOperationExecutionStatusName(match.info.status),
      );
    } else {
      const candidateGroups = groupByAttribute === 'ExecutionStatus'
        ? (await this.host.countVisibilityWorkflowsByStatus(namespace.id, filter)).flatMap(({ status: value, count }) => {
          const group = this.host.nexusOperationExecutionStatusGroupValue(value);
          return group && count > 0 ? [{ value: group, count }] : [];
        })
        : await this.host.countVisibilityWorkflowsBySearchAttribute(namespace.id, filter, groupByAttribute);
      if (groupByAttribute === 'ExecutionStatus') {
        groups = candidateGroups;
      } else if (!hasLocalPredicate) {
        groups = candidateGroups;
      } else {
        groups = [];
        const attributeType = (await this.host.asyncStore.listCustomSearchAttributes(namespace.id))[groupByAttribute];
        if (attributeType === undefined) throw new RpcError(status.INVALID_ARGUMENT,
          `Search Attribute ${groupByAttribute} is not registered in this Namespace`);
        for (const candidate of candidateGroups) {
          const predicate: VisibilityQueryExpression = {
            kind: 'predicate',
            attributeName: groupByAttribute,
            attributeType,
            operator: '=',
            values: [candidate.value],
          };
          const groupedPlan: WorkflowFilter = {
            ...plan,
            visibilityQuery: plan.visibilityQuery
              ? { kind: 'and', left: plan.visibilityQuery, right: predicate }
              : predicate,
          };
          const groupedFilter = this.host.nexusOperationExecutionPageQuery(groupedPlan);
          const count = await this.host.standaloneExecutionQueryCount(
            namespace.id, groupedPlan, groupedFilter, queryOptions,
          );
          if (count > 0) groups.push({ value: candidate.value, count });
        }
      }
    }
    if (groupByAttribute === 'ExecutionStatus') {
      const enumOrder = temporal.api.enums.v1.NexusOperationExecutionStatus;
      const ranks: Record<string, number> = {
        Running: enumOrder.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
        Completed: enumOrder.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED,
        Failed: enumOrder.NEXUS_OPERATION_EXECUTION_STATUS_FAILED,
        Canceled: enumOrder.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED,
        Terminated: enumOrder.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED,
        TimedOut: enumOrder.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT,
      };
      groups.sort((left, right) => (ranks[left.value] ?? Number.MAX_SAFE_INTEGER) -
        (ranks[right.value] ?? Number.MAX_SAFE_INTEGER));
    } else {
      groups.sort((left, right) => left.value < right.value ? -1 : left.value > right.value ? 1 : 0);
    }
    const responseGroups = groups.map(({ value, count }) => ({
      groupValues: [{
        metadata: { encoding: Buffer.from('json/plain') },
        data: Buffer.from(JSON.stringify(value)),
      }],
      count,
    }));
    return { count: responseGroups.reduce((total, group) => total + group.count, 0), groups: responseGroups };
  }

  private async standaloneNexusOperationListInfos(records: WorkflowRecord[]): Promise<Record<string, unknown>[]> {
    return this.host.workflowRecordListInfos(records, record => this.standaloneNexusOperationListInfo(record));
  }

  async requestCancelNexusOperationExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IRequestCancelNexusOperationExecutionRequest>): Promise<unknown> {
    const resolvedRecord = await this.getStandaloneNexusOperationRecordAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Nexus operation execution was deleted');
      const history = await this.host.asyncStore.listHistory(key);
      if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'nexus-cancel', requestId)) return {};
      if (!isOpenWorkflow(record.status)) {
        if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'nexus-cancel', requestId);
        return {};
      }
      const { scheduledEventId, scheduled } = this.latestStandaloneNexusSchedule(history);
      if (!scheduled) throw new RpcError(status.INTERNAL, 'Nexus operation execution has no scheduled event');
      const historySnapshot = this.standaloneNexusHistorySnapshot(history, scheduledEventId);
      const cancellationRequest = historySnapshot.cancellationRequest;
      if (historySnapshot.firstTerminal || cancellationRequest) {
        if (cancellationRequest) await this.persistStandaloneNexusCancellationReason(key, scheduledEventId, request.reason);
        if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'nexus-cancel', requestId);
        return {};
      }
      const eventId = record.nextEventId;
      const event = historyEvent(eventId, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
        'nexusOperationCancelRequestedEventAttributes', {
          scheduledEventId,
          workflowTaskCompletedEventId: 0,
        });
      const started = historySnapshot.started;
      const tasks = started ? [await this.host.nexus.nexusCancelTask(record, scheduled, scheduledEventId, eventId)] : [];
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        [event],
        tasks,
        undefined,
        requestId ? { requestType: 'nexus-cancel', requestId } : undefined,
        undefined,
        {
          activityExecutionRequestDataUpdates: [{
            requestType: standaloneNexusCancellationReasonRequestType,
            requestId: String(scheduledEventId),
            requestData: Buffer.from(String(request.reason ?? ''), 'utf8'),
          }],
        },
      );
      if (result === 'retry') continue;
      return {};
    }
    throw new RpcError(status.ABORTED, 'Nexus operation changed repeatedly while cancellation was being recorded');
  }

  private async persistStandaloneNexusCancellationReason(
    key: WorkflowKey,
    scheduledEventId: number,
    reason: unknown,
  ): Promise<void> {
    const requestId = String(scheduledEventId);
    if (await this.host.asyncStore.getActivityExecutionRequestData(key, standaloneNexusCancellationReasonRequestType, requestId)) return;
    await this.host.asyncStore.recordActivityExecutionRequestData(
      key,
      standaloneNexusCancellationReasonRequestType,
      requestId,
      Buffer.from(String(reason ?? ''), 'utf8'),
    );
  }

  async terminateNexusOperationExecution(request: ApiRequest<Temporal.api.workflowservice.v1.ITerminateNexusOperationExecutionRequest>): Promise<unknown> {
    const resolvedRecord = await this.getStandaloneNexusOperationRecordAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Nexus operation execution was deleted');
      if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'nexus-terminate', requestId)) return {};
      if (!isOpenWorkflow(record.status)) {
        if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'nexus-terminate', requestId);
        return {};
      }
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
        requestId ? { requestType: 'nexus-terminate', requestId } : undefined,
      );
      if (result === 'retry') continue;
      return {};
    }
    throw new RpcError(status.ABORTED, 'Nexus operation changed repeatedly while termination was being recorded');
  }

  async deleteNexusOperationExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IDeleteNexusOperationExecutionRequest>): Promise<unknown> {
    const { record } = await this.getStandaloneNexusOperation(request);
    if (isOpenWorkflow(record.status)) {
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
        'workflowExecutionTerminatedEventAttributes', {
          reason: 'Nexus operation execution deleted',
          identity: '', // DeleteNexusOperationExecutionRequest carries no identity.
        });
      await this.host.asyncStore.appendHistory(this.host.key(record), [event], [], 'terminated');
    }
    if (!await this.host.asyncStore.deleteWorkflow(this.host.key(record))) {
      throw new RpcError(status.NOT_FOUND, `Nexus operation ${this.standaloneNexusOperationId(record)} was already deleted`);
    }
    return {};
  }

  standaloneNexusWorkflowId(operationId: string): string {
    return standaloneNexusWorkflowId(operationId);
  }

  standaloneNexusOperationId(record: WorkflowRecord): string {
    return standaloneNexusOperationId(record);
  }

  private async getStandaloneNexusOperation(
    request: StandaloneNexusOperationRef,
  ): Promise<{ record: WorkflowRecord; history: Uint8Array[] }> {
    const record = await this.getStandaloneNexusOperationRecordAsync(request);
    return { record, history: await this.host.asyncStore.listHistory(record) };
  }

  private async getStandaloneNexusOperationRecordAsync(request: StandaloneNexusOperationRef): Promise<WorkflowRecord> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const operationId = required(request.operationId, 'operationId');
    const workflowId = this.standaloneNexusWorkflowId(operationId);
    const runId = String(request.runId ?? '');
    const record = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (!record || record.workflowType !== standaloneNexusWorkflowType) {
      throw new RpcError(status.NOT_FOUND, `Nexus operation ${operationId} was not found`);
    }
    return record;
  }

  private latestStandaloneNexusSchedule(history: Uint8Array[]): {
    scheduledEvent?: Uint8Array;
    scheduledEventId: number;
    scheduled?: NexusOperationScheduledAttributes;
  } {
    const event = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED);
    const scheduled = event ? eventAttributes(event, 'nexusOperationScheduledEventAttributes') : undefined;
    return {
      ...(event ? { scheduledEvent: event } : {}),
      scheduledEventId: event ? historyEventId(event) : 0,
      ...(scheduled ? { scheduled } : {}),
    };
  }

  private standaloneNexusHistorySnapshot(
    history: Uint8Array[],
    scheduledEventId: number,
  ): StandaloneNexusHistorySnapshot {
    const snapshot: StandaloneNexusHistorySnapshot = { stateSizeBytes: 0 };
    let startedMatchSeen = false;
    let cancellationMatchSeen = false;
    for (const data of history) {
      snapshot.stateSizeBytes += data.byteLength;
      const type = historyEventType(data);
      if (type !== EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED &&
        type !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED &&
        type !== EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED &&
        type !== EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED &&
        type !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED &&
        type !== EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT &&
        type !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED) continue;
      const event = decodeHistoryEvent(data);
      if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED && !startedMatchSeen) {
        const attributes = event.nexusOperationStartedEventAttributes;
        if (Number(attributes?.scheduledEventId ?? 0) === scheduledEventId) {
          startedMatchSeen = true;
          if (attributes) snapshot.started = attributes;
        }
      } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED && !cancellationMatchSeen) {
        const attributes = event.nexusOperationCancelRequestedEventAttributes;
        if (Number(attributes?.scheduledEventId ?? 0) === scheduledEventId) {
          cancellationMatchSeen = true;
          if (attributes) snapshot.cancellationRequest = {
            eventId: historyEventId(data),
            eventTime: event.eventTime,
          };
        }
      } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
        type === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED ||
        type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
        type === EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT) {
        const attributes = type === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED
          ? event.nexusOperationCompletedEventAttributes
          : type === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED
            ? event.nexusOperationFailedEventAttributes
            : type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED
              ? event.nexusOperationCanceledEventAttributes : event.nexusOperationTimedOutEventAttributes;
        if (Number(attributes?.scheduledEventId ?? 0) === scheduledEventId) {
          snapshot.firstTerminal ??= event;
          snapshot.latestTerminal = event;
        }
      } else if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED && !snapshot.terminated) {
        snapshot.terminated = event;
      }
    }
    return snapshot;
  }

  private standaloneNexusOperationOutcome(record: WorkflowRecord, snapshot: StandaloneNexusHistorySnapshot): {
    result?: Temporal.api.common.v1.IPayload;
    failure?: Temporal.api.failure.v1.IFailure;
  } | undefined {
    const terminal = snapshot.latestTerminal;
    if (terminal) {
      if (terminal.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED) {
        const result = terminal.nexusOperationCompletedEventAttributes?.result;
        return { result: result ?? { metadata: {}, data: new Uint8Array() } };
      }
      const failure = terminal.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED
        ? terminal.nexusOperationFailedEventAttributes?.failure
        : terminal.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED
          ? terminal.nexusOperationCanceledEventAttributes?.failure
          : terminal.nexusOperationTimedOutEventAttributes?.failure;
      return { failure: failure ?? { message: 'Nexus operation failed' } };
    }
    if (!isOpenWorkflow(record.status)) {
      const attrs = snapshot.terminated?.workflowExecutionTerminatedEventAttributes;
      return { failure: { message: String(attrs?.reason ?? 'Nexus operation execution was terminated') } };
    }
    return undefined;
  }

  private async standaloneNexusOperationInfo(
    record: WorkflowRecord,
    history: Uint8Array[],
    historySnapshot: StandaloneNexusHistorySnapshot,
    scheduledEvent: Uint8Array | undefined,
    scheduledEventId: number,
    scheduled: NexusOperationScheduledAttributes | undefined,
    includeCancellationReason = false,
  ): Promise<Record<string, unknown>> {
    if (!scheduledEvent || !scheduled || scheduledEventId <= 0) {
      throw new RpcError(status.INTERNAL, 'Nexus operation execution has no scheduled event');
    }
    const startEvent = history.find(data => historyEventId(data) === 1);
    const start = startEvent ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const startUserMetadata = startEvent ? decodeHistoryEvent(startEvent).userMetadata : undefined;
    const namespace = await this.host.requireNamespaceByIdAsync(record.namespaceId);
    const scheduleTime = decodeHistoryEvent(scheduledEvent).eventTime;
    const scheduleTimeMs = timestampMilliseconds(scheduleTime);
    const started = historySnapshot.started;
    const pending = (await this.host.pendingNexusOperations(history, this.host.key(record))).find(item => item.scheduledEventId === scheduledEventId);
    let cancellationInfo = pending?.cancellationInfo as Record<string, unknown> | undefined;
    if (includeCancellationReason) {
      const cancellationRequest = historySnapshot.cancellationRequest;
      if (cancellationRequest) {
        const reasonData = await this.host.asyncStore.getActivityExecutionRequestData(
          this.host.key(record), standaloneNexusCancellationReasonRequestType, String(scheduledEventId),
        );
        cancellationInfo = {
          ...cancellationInfo,
          ...(!cancellationInfo?.requestedTime
            ? { requestedTime: cancellationRequest.eventTime }
            : {}),
          reason: reasonData ? Buffer.from(reasonData).toString('utf8') : '',
        };
      }
    }
    const pendingAttempt = pending?.attempt;
    const task = pendingAttempt === undefined
      ? await this.host.asyncStore.getTaskState(this.host.key(record), scheduledEventId, 'nexus') ??
        await this.host.asyncStore.getTaskState(this.host.key(record), scheduledEventId, 'nexus-external')
      : undefined;
    const statusValues: Record<WorkflowStatus, number> = {
      running: temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
      completed: temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED,
      failed: temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_FAILED,
      canceled: temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED,
      terminated: temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED,
      'continued-as-new': temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
      'timed-out': temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT,
      paused: temporal.api.enums.v1.NexusOperationExecutionStatus.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
    };
    const nexusHeader: Record<string, string> = { ...scheduled.nexusHeader };
    const outcome = this.standaloneNexusOperationOutcome(record, historySnapshot);
    const closedEvent = historySnapshot.firstTerminal;
    const closeTimeMs = closedEvent ? timestampMilliseconds(closedEvent.eventTime) : record.closeTime ?? undefined;
    const executionNow = closeTimeMs ?? Date.now();
    const scheduleToCloseMs = durationMilliseconds(scheduled.scheduleToCloseTimeout);
    const latestFailure = outcome?.failure;
    const state = record.status !== 'running'
      ? temporal.api.enums.v1.PendingNexusOperationState.PENDING_NEXUS_OPERATION_STATE_UNSPECIFIED
      : pending?.state ?? temporal.api.enums.v1.PendingNexusOperationState.PENDING_NEXUS_OPERATION_STATE_SCHEDULED;
    return {
      operationId: this.standaloneNexusOperationId(record),
      runId: record.runId,
      endpoint: String(scheduled.endpoint ?? ''),
      service: String(scheduled.service ?? ''),
      operation: String(scheduled.operation ?? ''),
      status: statusValues[record.status],
      state,
      ...(scheduled.scheduleToCloseTimeout ? { scheduleToCloseTimeout: scheduled.scheduleToCloseTimeout } : {}),
      ...(scheduled.scheduleToStartTimeout ? { scheduleToStartTimeout: scheduled.scheduleToStartTimeout } : {}),
      ...(scheduled.startToCloseTimeout ? { startToCloseTimeout: scheduled.startToCloseTimeout } : {}),
      attempt: Math.max(1, Number(pendingAttempt ?? task?.attempt ?? 1)),
      scheduleTime,
      ...(scheduleToCloseMs > 0 ? { expirationTime: timestamp(scheduleTimeMs + scheduleToCloseMs) } : {}),
      ...(record.closeTime !== null ? { closeTime: timestamp(record.closeTime) } : {}),
      ...(closedEvent ? { lastAttemptCompleteTime: closedEvent.eventTime } : {}),
      ...(latestFailure ? { lastAttemptFailure: latestFailure } : {}),
      ...(pending?.nextAttemptScheduleTime ? { nextAttemptScheduleTime: pending.nextAttemptScheduleTime } : {}),
      executionDuration: durationSeconds(Math.max(0, executionNow - scheduleTimeMs)),
      ...(cancellationInfo ? { cancellationInfo } : {}),
      blockedReason: String(pending?.blockedReason ?? ''),
      requestId: String(scheduled.requestId ?? ''),
      operationToken: String(started?.operationToken ?? started?.operationId ?? ''),
      ...(record.stateTransitionCount === undefined ? {} : { stateTransitionCount: record.stateTransitionCount }),
      ...(start?.searchAttributes ? {
        searchAttributes: remapSearchAttributePayloads(
          start.searchAttributes, namespace.customSearchAttributeAliases, 'to-alias',
        ),
      } : {}),
      nexusHeader,
      // User metadata is a field of the start event itself, not of its attributes.
      ...(startUserMetadata ? { userMetadata: startUserMetadata } : {}),
      links: [],
      identity: String(start?.identity ?? ''),
      stateSizeBytes: historySnapshot.stateSizeBytes,
    };
  }

  private async standaloneNexusOperationListInfo(record: WorkflowRecord): Promise<Record<string, unknown>> {
    const history = await this.host.asyncStore.listHistory(record);
    const { scheduledEvent, scheduledEventId, scheduled } = this.latestStandaloneNexusSchedule(history);
    const historySnapshot = this.standaloneNexusHistorySnapshot(history, scheduledEventId);
    const info = await this.standaloneNexusOperationInfo(
      record, history, historySnapshot, scheduledEvent, scheduledEventId, scheduled,
    );
    return {
      operationId: info.operationId,
      runId: record.runId,
      endpoint: info.endpoint,
      service: info.service,
      operation: info.operation,
      scheduleTime: info.scheduleTime,
      ...(info.closeTime ? { closeTime: info.closeTime } : {}),
      status: info.status,
      ...(info.searchAttributes ? { searchAttributes: info.searchAttributes } : {}),
      stateTransitionCount: info.stateTransitionCount,
      ...(record.closeTime === null ? {} : { executionDuration: info.executionDuration }),
      stateSizeBytes: info.stateSizeBytes,
      requestId: info.requestId,
    };
  }
}
