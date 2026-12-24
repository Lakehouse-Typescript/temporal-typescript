import type { google, temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import {
  type BatchOperationRecord,
  HistoryShardOwnershipLostError,
  type NamespaceRecord,
  type WorkflowFilter,
  type WorkflowKey,
  type WorkflowListCursor,
  type WorkflowRecord,
} from '../../domain.js';
import type {
  BatchOperationListCursor,
  BatchOperationListPosition,
  NativeAsyncEventStore,
} from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  eventAttributes,
  EventType,
  historyEventId,
  timestamp,
} from '../events.js';
import {
  decodeOffsetPageToken,
  hashPageRequestIdentity,
} from '../../transport/page-offset-token.js';
import { boundedPageSize } from '../../transport/page-size.js';
import { type ApiRequest, RpcError, type RpcRequest } from '../../transport/grpc.js';
import { batchOperationResourceExhausted } from './batch-operation-errors.js';
import type {
  InternalRequestIdField,
  InternalWorkflowRuleScanJobIdField,
} from '../../transport/internal-request-fields.js';
import type { ProtoMessage } from '../../transport/proto-types.js';
import {
  decodeMessage,
  encodeMessage,
  historyEventType,
  isOpenWorkflow,
  required,
  temporalSystemNamespaceName,
} from '../workflow-service-helpers.js';
import { temporalActivityWorkflowId } from '../../chasm/activity.js';
import {
  workflowRuleScanRequest,
  type WorkflowRuleScanRequest,
  workflowRuleRecordExpired,
  workflowRuleSpecExpired,
} from '../workflow-rules/workflow-rule-service.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../workflow-task-completion-pagination.js';

const BatchOperationState = temporal.api.enums.v1.BatchOperationState;
const BatchOperationType = temporal.api.enums.v1.BatchOperationType;
const ExecutionType = temporal.api.enums.v1.ExecutionType;
const batchExecutionTypes = new Set<number>([
  ExecutionType.EXECUTION_TYPE_WORKFLOW,
  ExecutionType.EXECUTION_TYPE_ACTIVITY,
  ExecutionType.EXECUTION_TYPE_NEXUS_OPERATION,
]);
const workflowRuleScanChunkSize = 1_000;

function encodeBatchOperationPageToken(
  offset: number,
  cursor: BatchOperationListCursor,
  requestIdentity: string,
): Uint8Array {
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new RpcError(status.INTERNAL, 'Cannot encode an invalid batch operation page offset');
  }
  return Buffer.from(JSON.stringify({
    version: 1,
    requestHash: hashPageRequestIdentity(requestIdentity),
    offset,
    cursor,
  }));
}

function decodeBatchOperationPagePosition(
  token: Uint8Array | null | undefined,
  requestIdentity: string,
): BatchOperationListPosition {
  if (!token?.byteLength) return { offset: 0 };
  try {
    const parsed = JSON.parse(Buffer.from(token).toString('utf8')) as unknown;
    if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const value = parsed as Record<string, unknown>;
      const cursor = value.cursor as Record<string, unknown> | undefined;
      if ((value.version === 1 || value.version === 2) && value.requestHash === hashPageRequestIdentity(requestIdentity) &&
        cursor !== undefined && typeof cursor === 'object' && cursor !== null &&
        Number.isSafeInteger(cursor.startTime) && Number(cursor.startTime) >= 0 &&
        typeof cursor.jobId === 'string' && cursor.jobId &&
        (value.version === 2 || Number.isSafeInteger(value.offset) && Number(value.offset) >= 0)) {
        return {
          offset: value.version === 2 ? 0 : Number(value.offset),
          after: { startTime: Number(cursor.startTime), jobId: cursor.jobId },
        };
      }
    }
  } catch {
    // Let the shared offset-token decoder return the standard invalid-token error.
  }
  return { offset: decodeOffsetPageToken(token, requestIdentity) };
}

class WorkflowRuleScanParentInactiveError extends Error {}

/** A batch job whose stored data can never be processed. */
class InvalidBatchOperationError extends Error {}

const allNamespacesAdminBatchJobIdPrefix = 'all-namespaces-';
const adminRefreshTasksBatchOperationType = 22;

export interface BatchExecutionTarget {
  type: number;
  businessId: string;
  runId: string;
  namespaceId?: string;
}

type StartBatchOperationRequest = Temporal.api.workflowservice.v1.IStartBatchOperationRequest;

/** A batch operation field of StartBatchOperationRequest, or AdminService's `refreshTasksOperation`. */
type BatchOperationName = NonNullable<StartBatchOperationRequest['operation']> | 'refreshTasksOperation';

/**
 * A batch job's request: a StartBatchOperationRequest, or the one an admin batch job stores (as JSON), which also
 * carries the caller's `identity` and may instead hold AdminService's field-less `refreshTasksOperation`.
 */
type BatchRequest = ApiRequest<StartBatchOperationRequest> & {
  identity?: string;
  refreshTasksOperation?: Record<string, never> | null;
};

/**
 * A batch request's operation message, read through the fields of every batch operation message: a field the set
 * operation's message does not have reads as undefined.
 */
type BatchOperationAction =
  & Temporal.api.batch.v1.IBatchOperationTermination
  & Temporal.api.batch.v1.IBatchOperationSignal
  & Temporal.api.batch.v1.IBatchOperationCancellation
  & Temporal.api.batch.v1.IBatchOperationDeletion
  & Temporal.api.batch.v1.IBatchOperationReset
  & Temporal.api.batch.v1.IBatchOperationUpdateWorkflowExecutionOptions
  & Temporal.api.batch.v1.IBatchOperationUnpauseActivities
  & Temporal.api.batch.v1.IBatchOperationResetActivities
  & Temporal.api.batch.v1.IBatchOperationUpdateActivityOptions
  & Temporal.api.batch.v1.IBatchOperationCancelActivities
  & Temporal.api.batch.v1.IBatchOperationTerminateActivities
  & Temporal.api.batch.v1.IBatchOperationDeleteActivities
  & Temporal.api.batch.v1.IBatchOperationCancelNexusOperations
  & Temporal.api.batch.v1.IBatchOperationTerminateNexusOperations
  & Temporal.api.batch.v1.IBatchOperationDeleteNexusOperations;

/** AdminService's StartAdminBatchOperationRequest (`temporal.server.api.adminservice.v1`). */
export interface AdminBatchOperationRequest {
  namespace?: string | null;
  visibilityQuery?: string | null;
  jobId?: string | null;
  reason?: string | null;
  executions?: Temporal.api.common.v1.IWorkflowExecution[] | null;
  identity?: string | null;
  allNamespaces?: boolean | null;
  /** temporal.server.api.adminservice.v1.BatchOperationRefreshTasks, a message without fields. */
  refreshTasksOperation?: Record<string, never> | null;
  delegationOperation?: Temporal.api.enums.v1.BatchOperationType | null;
}

/** AdminService's ListExecutionsRequest, which `listAdminExecutions` serves. */
interface AdminListExecutionsRequest {
  namespace: string;
  query: string;
  pageSize: number;
  nextPageToken: Uint8Array;
}

/** A WorkflowService request a batch job builds: int64 fields may be plain numbers. */
type BatchApiRequest<Request> = ApiRequest<ProtoMessage<Request>>;

/**
 * The WorkflowService request each per-target batch operation sends: exactly the method's request message. A target
 * on a shard another History host owns is forwarded over gRPC (HistoryShardRequestRouter), which encodes the request
 * as that message; internal request metadata carries fields that the public message does not define.
 */
export interface BatchWorkflowOperationRequests {
  deleteActivityExecution: BatchApiRequest<Temporal.api.workflowservice.v1.IDeleteActivityExecutionRequest>;
  deleteNexusOperationExecution: BatchApiRequest<Temporal.api.workflowservice.v1.IDeleteNexusOperationExecutionRequest>;
  deleteWorkflowExecution: BatchApiRequest<Temporal.api.workflowservice.v1.IDeleteWorkflowExecutionRequest>;
  requestCancelActivityExecution: BatchApiRequest<Temporal.api.workflowservice.v1.IRequestCancelActivityExecutionRequest>;
  requestCancelNexusOperationExecution:
    BatchApiRequest<Temporal.api.workflowservice.v1.IRequestCancelNexusOperationExecutionRequest>;
  requestCancelWorkflowExecution:
    BatchApiRequest<Temporal.api.workflowservice.v1.IRequestCancelWorkflowExecutionRequest>;
  resetActivity: BatchApiRequest<Temporal.api.workflowservice.v1.IResetActivityRequest>;
  resetActivityExecution: BatchApiRequest<Temporal.api.workflowservice.v1.IResetActivityExecutionRequest>;
  resetWorkflowExecution: BatchApiRequest<Temporal.api.workflowservice.v1.IResetWorkflowExecutionRequest>;
  signalWorkflowExecution:
    BatchApiRequest<Temporal.api.workflowservice.v1.ISignalWorkflowExecutionRequest>;
  terminateActivityExecution: BatchApiRequest<Temporal.api.workflowservice.v1.ITerminateActivityExecutionRequest>;
  terminateNexusOperationExecution:
    BatchApiRequest<Temporal.api.workflowservice.v1.ITerminateNexusOperationExecutionRequest>;
  terminateWorkflowExecution: BatchApiRequest<Temporal.api.workflowservice.v1.ITerminateWorkflowExecutionRequest>;
  triggerWorkflowRule: BatchApiRequest<Temporal.api.workflowservice.v1.ITriggerWorkflowRuleRequest>
    & InternalWorkflowRuleScanJobIdField;
  unpauseActivity: BatchApiRequest<Temporal.api.workflowservice.v1.IUnpauseActivityRequest>;
  unpauseActivityExecution: BatchApiRequest<Temporal.api.workflowservice.v1.IUnpauseActivityExecutionRequest>;
  updateActivityExecutionOptions:
    BatchApiRequest<Temporal.api.workflowservice.v1.IUpdateActivityExecutionOptionsRequest>;
  updateActivityOptions: BatchApiRequest<Temporal.api.workflowservice.v1.IUpdateActivityOptionsRequest>;
  updateWorkflowExecutionOptions:
    BatchApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkflowExecutionOptionsRequest>;
}

interface AdminBatchOperationEnvelope {
  kind: 'admin-batch-operation';
  version: 1;
  operationName: string;
  request: BatchRequest;
}

function workflowRuleScanChunkJobId(parentJobId: string, scanId: string, chunkIndex: number): string {
  return `${parentJobId}/workflow-rule-scan/${scanId}/${String(chunkIndex).padStart(8, '0')}`;
}

function workflowListCursorFromUnknown(value: unknown): WorkflowListCursor | undefined {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const sortValues = (value as { sortValues?: unknown }).sortValues;
  if (!Array.isArray(sortValues) || !sortValues.every(item => item === null || typeof item === 'string' ||
    typeof item === 'boolean' || typeof item === 'number' && Number.isFinite(item))) return undefined;
  return { sortValues: sortValues as WorkflowListCursor['sortValues'] };
}

export interface BatchOperationProgress {
  cursor: number;
  completeCount: number;
  failureCount: number;
  inFlightIndexes: number[];
  retryIndexes: number[];
  lastOperationStartTime: number;
  workflowRuleScanCursor?: WorkflowListCursor;
  workflowRuleScanCurrentChunkJobId?: string;
  workflowRuleScanNextChunkIndex?: number;
  workflowRuleScanFinished?: boolean;
}

export { batchOperationResourceExhausted } from './batch-operation-errors.js';

/** The History-store operations the batch operation subsystem uses. */
export type BatchOperationStore = Pick<NativeAsyncEventStore,
  | 'claimDueBatchOperations'
  | 'countWorkflows'
  | 'createBatchOperation'
  | 'getBatchOperation'
  | 'getCurrentWorkflow'
  | 'getNamespaceById'
  | 'getWorkflow'
  | 'getWorkflowRule'
  | 'isHistoryClusterLeader'
  | 'listBatchOperationPage'
  | 'listHistory'
  | 'listWorkflowsPage'
  | 'listWorkflowsPage'
  | 'updateBatchOperation'
>;

/**
 * WorkflowService operations a batch job applies to its targets. Each is run as an internal caller
 * through the same shard-routed path as the corresponding RPC (see `runWorkflowOperation`).
 */
export type BatchWorkflowOperation = keyof BatchWorkflowOperationRequests;

/**
 * Everything `BatchOperationService` needs from the rest of the History service. The per-target
 * workflow, activity and Nexus operations, visibility query parsing and standalone-execution scans
 * stay owned by `TemporalWorkflowService`; batch jobs only reach them through these callbacks.
 */
export interface BatchOperationServiceDependencies {
  /** History store; the workflow service passes its observed store so append side effects still fire. */
  readonly store: BatchOperationStore;
  /** Dynamic configuration: batch limits, rates, concurrency and standalone-execution feature gates. */
  readonly config: Pick<WorkflowTaskCompletionPaginationConfigProvider,
    | 'batcherConcurrencyForNamespace'
    | 'batcherRPSForNamespace'
    | 'batchOperationsForStandaloneActivitiesEnabledForNamespace'
    | 'batchOperationsForStandaloneNexusOperationsEnabledForNamespace'
    | 'maxConcurrentAdminBatchOperation'
    | 'maxConcurrentBatchOperationForNamespace'
    | 'maxExecutionCountBatchOperationForNamespace'
    | 'standaloneActivitiesEnabledForNamespace'
    | 'standaloneNexusOperationsEnabledForNamespace'
  >;
  /** This cluster's name: admin batches only target namespaces that are active here. */
  readonly clusterName: string;
  /** Resolves a request's namespace name (NOT_FOUND when it does not exist). */
  getNamespaceAsync(namespace: unknown): Promise<NamespaceRecord>;
  /** Returns, creating it on first use, the system namespace that owns admin batch jobs. */
  ensureAdminBatchNamespace(): Promise<NamespaceRecord>;
  assertWorkflowOptionsTimeSkippingConfigEnabled(
    namespaceName: string,
    options: Pick<Temporal.api.workflow.v1.IWorkflowExecutionOptions, 'timeSkippingConfig'> | null | undefined,
    updateMask: google.protobuf.IFieldMask | null | undefined,
  ): void;
  parseVisibilityQueryAsync(query: string, namespaceId: string, queryTime?: number): Promise<WorkflowFilter>;
  parseVisibilityQueryWithAttributes(
    query: string,
    customAttributeTypes: Record<string, number>,
    queryTime: number,
    aliases?: Record<string, string>,
  ): WorkflowFilter;
  parseActivityExecutionVisibilityQuery(query: string, namespaceId: string, queryTime: number): Promise<WorkflowFilter>;
  parseNexusOperationVisibilityQuery(query: string, namespaceId: string, queryTime: number): Promise<WorkflowFilter>;
  /** Cross-namespace visibility listing (AdminService ListExecutions) used by all-namespace admin batches. */
  listAdminExecutions(request: AdminListExecutionsRequest): Promise<unknown>;
  listStandaloneActivityBatchTargets(
    namespaceId: string,
    plan: WorkflowFilter,
    maximumExecutionCount: number,
    activityType?: string,
  ): Promise<Array<{ activityId: string; activityType: string; runId: string }>>;
  listStandaloneNexusOperationBatchTargets(
    namespaceId: string,
    plan: WorkflowFilter,
    maximumExecutionCount: number,
  ): Promise<Array<{ operationId: string; runId: string }>>;
  /** Maps a standalone Nexus operation ID to the synthetic workflow ID that stores it. */
  standaloneNexusWorkflowId(operationId: string): string;
  /** Regenerates a workflow's pending tasks (admin refresh-tasks batches). */
  refreshWorkflowTasksFromProcessor(key: WorkflowKey): Promise<void>;
  /**
   * Runs one per-target operation through the routed WorkflowService path. The request may carry the target's
   * idempotency key (`<jobId>/<index>`) as `requestId`, even where the request message has no such field.
   */
  runWorkflowOperation<Operation extends BatchWorkflowOperation>(
    operation: Operation,
    request: BatchWorkflowOperationRequests[Operation] & InternalRequestIdField & InternalWorkflowRuleScanJobIdField,
  ): Promise<unknown>;
}

/**
 * The batch operation subsystem of the History service: the StartBatchOperation, StopBatchOperation,
 * DescribeBatchOperation and ListBatchOperations RPCs, AdminService batch jobs (including
 * all-namespace task refreshes), and the background processor that drives every running batch job,
 * including workflow-rule scans, to completion.
 *
 * Invariants:
 * - Targets are resolved once, when the job starts, and persisted with the job; processing walks
 *   that list with a persisted cursor and in-flight/retry index sets, so a job resumes where it left
 *   off after a restart or ownership change.
 * - Job state changes are conditional on the job's expected current state, so a stopped job is not
 *   resurrected by a processor that was mid-pass.
 * - Each target is acted on through the same WorkflowService operation an external client would use,
 *   with a deterministic per-target request ID (`<jobId>/<index>`) so retries are idempotent.
 * - Throughput is bounded by the per-namespace batcher RPS and concurrency settings.
 */
export class BatchOperationService {
  constructor(private readonly deps: BatchOperationServiceDependencies) {}

  private adminBatchOperationEnvelope(data: Uint8Array): AdminBatchOperationEnvelope | undefined {
    try {
      const value = JSON.parse(Buffer.from(data).toString('utf8')) as Partial<AdminBatchOperationEnvelope>;
      if (value.kind !== 'admin-batch-operation' || value.version !== 1 ||
        typeof value.operationName !== 'string' || !value.request || typeof value.request !== 'object') return undefined;
      return value as AdminBatchOperationEnvelope;
    } catch {
      return undefined;
    }
  }

  async startAdminBatchOperation(request: ApiRequest<AdminBatchOperationRequest>): Promise<{ workflowId: string }> {
    const operationName = this.adminBatchOperationName(request);
    const allNamespaces = request.allNamespaces === true;
    const namespaceName = String(request.namespace ?? '').trim();
    const visibilityQuery = String(request.visibilityQuery ?? '').trim();
    const jobId = String(request.jobId ?? '');
    const reason = String(request.reason ?? '');
    const identity = String(request.identity ?? '');
    const requestedExecutions = Array.isArray(request.executions)
      ? request.executions : [];
    if (!reason) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'must provide required parameters: Operation, Reason, one of (Namespace OR AllNamespaces), AND one of (Query OR Executions)');
    }
    if ((allNamespaces && (operationName !== 'refreshTasksOperation' || namespaceName ||
      requestedExecutions.length > 0 || !visibilityQuery)) ||
      (!allNamespaces && !namespaceName) || (!visibilityQuery && requestedExecutions.length === 0)) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'must provide required parameters: Operation, Reason, one of (Namespace OR AllNamespaces), AND one of (Query OR Executions)');
    }
    if (visibilityQuery && requestedExecutions.length > 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'batch query and executions are mutually exclusive');
    }
    if (!jobId) throw new RpcError(status.INVALID_ARGUMENT, 'JobId is not set on request.');
    if (jobId.includes(':')) throw new RpcError(status.INVALID_ARGUMENT, "JobId cannot contain ':'");

    const systemNamespace = await this.deps.ensureAdminBatchNamespace();
    const targetNamespace = allNamespaces ? undefined : await this.deps.getNamespaceAsync(namespaceName);
    if (targetNamespace && operationName !== 'refreshTasksOperation' &&
      targetNamespace.replicationConfig.activeClusterName !== this.deps.clusterName) {
      throw new RpcError(status.FAILED_PRECONDITION,
        `Namespace ${targetNamespace.name} is active on cluster ${targetNamespace.replicationConfig.activeClusterName}`);
    }
    if (allNamespaces) this.deps.parseVisibilityQueryWithAttributes(visibilityQuery, {}, Date.now());

    const maximumExecutionCount = this.deps.config
      .maxExecutionCountBatchOperationForNamespace(targetNamespace?.name ?? systemNamespace.name);
    const action: { identity?: string; reason?: string } = operationName === 'refreshTasksOperation'
      ? {}
      : { identity, reason };
    const targetType = this.adminBatchTargetType(operationName);
    const normalizedRequest: BatchRequest = {
      namespace: targetNamespace?.name ?? systemNamespace.name,
      reason,
      identity,
      visibilityQuery,
      maxOperationsPerSecond: 0,
      [operationName]: action,
      targetExecutions: requestedExecutions.map(execution => ({
        type: targetType,
        businessId: required(execution.workflowId, 'executions.workflowId'),
        ...(execution.runId ? { runId: String(execution.runId) } : {}),
      })),
    };
    let executions: BatchExecutionTarget[];
    if (allNamespaces) {
      executions = await this.adminBatchTargetsAcrossNamespaces(visibilityQuery, maximumExecutionCount);
    } else {
      executions = (await this.batchExecutionTargets(
        targetNamespace!.id,
        normalizedRequest,
        operationName,
        maximumExecutionCount,
      )).map(target => ({ ...target, namespaceId: targetNamespace!.id }));
    }

    const adminJobId = allNamespaces
      ? `${allNamespacesAdminBatchJobIdPrefix}${jobId}`
      : `${targetNamespace!.name}:${jobId}`;
    const now = Date.now();
    const progress: BatchOperationProgress = {
      cursor: 0, completeCount: 0, failureCount: 0,
      inFlightIndexes: [], retryIndexes: [], lastOperationStartTime: 0,
    };
    const envelope: AdminBatchOperationEnvelope = {
      kind: 'admin-batch-operation',
      version: 1,
      operationName,
      request: normalizedRequest,
    };
    const created = await this.deps.store.createBatchOperation({
      namespaceId: systemNamespace.id,
      jobId: adminJobId,
      requestData: Buffer.from(JSON.stringify(envelope)),
      executionsData: Buffer.from(JSON.stringify(executions)),
      progressData: Buffer.from(JSON.stringify(progress)),
      operationType: operationName === 'refreshTasksOperation'
        ? adminRefreshTasksBatchOperationType
        : this.batchOperationType(operationName),
      state: executions.length ? BatchOperationState.BATCH_OPERATION_STATE_RUNNING
        : BatchOperationState.BATCH_OPERATION_STATE_COMPLETED,
      startTime: now,
      closeTime: executions.length ? null : now,
      nextActionTime: executions.length ? now : null,
      reason,
    }, this.deps.config.maxConcurrentAdminBatchOperation());
    if (created === 'max-concurrent') {
      throw batchOperationResourceExhausted(
        'Max concurrent admin batch operations is reached',
        temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT,
      );
    }
    if (created === 'already-exists') {
      throw new RpcError(status.ALREADY_EXISTS, `Admin batch operation ${adminJobId} already exists`);
    }
    return { workflowId: adminJobId };
  }

  private adminBatchOperationName(request: ApiRequest<AdminBatchOperationRequest>): BatchOperationName {
    // protobufjs decodes an unset `delegation_operation` as its enum default 0, so a oneof member is
    // present only as an own, non-null property of the decoded message.
    const present = (field: 'refreshTasksOperation' | 'delegationOperation'): boolean =>
      Object.prototype.hasOwnProperty.call(request, field) && request[field] !== undefined && request[field] !== null;
    const hasRefresh = present('refreshTasksOperation');
    const hasDelegation = present('delegationOperation');
    if (hasRefresh === hasDelegation) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Exactly one admin batch operation must be specified');
    }
    if (hasRefresh) return 'refreshTasksOperation';
    const types: Record<number, BatchOperationName> = {
      [BatchOperationType.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW]: 'terminationOperation',
      [BatchOperationType.BATCH_OPERATION_TYPE_DELETE_WORKFLOW]: 'deletionOperation',
      [BatchOperationType.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY]: 'terminateActivitiesOperation',
      [BatchOperationType.BATCH_OPERATION_TYPE_DELETE_ACTIVITY]: 'deleteActivitiesOperation',
      19: 'terminateNexusOperationsOperation',
      21: 'deleteNexusOperationsOperation',
    };
    const operationName = types[Number(request.delegationOperation)];
    if (!operationName) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `Unsupported admin batch delegation operation ${String(request.delegationOperation)}`);
    }
    return operationName;
  }

  private adminBatchTargetType(operationName: string): number {
    if (operationName === 'terminateActivitiesOperation' || operationName === 'deleteActivitiesOperation') {
      return ExecutionType.EXECUTION_TYPE_ACTIVITY;
    }
    if (operationName === 'terminateNexusOperationsOperation' || operationName === 'deleteNexusOperationsOperation') {
      return ExecutionType.EXECUTION_TYPE_NEXUS_OPERATION;
    }
    return ExecutionType.EXECUTION_TYPE_WORKFLOW;
  }

  private async adminBatchTargetsAcrossNamespaces(
    query: string,
    maximumExecutionCount: number,
  ): Promise<BatchExecutionTarget[]> {
    const targets: BatchExecutionTarget[] = [];
    let nextPageToken: Uint8Array<ArrayBufferLike> = new Uint8Array();
    const seenTokens = new Set<string>();
    do {
      const page = await this.deps.listAdminExecutions({
        namespace: '',
        query,
        pageSize: 1_000,
        nextPageToken,
      }) as RpcRequest;
      const executions = (page.executions ?? []) as RpcRequest[];
      for (const execution of executions) {
        targets.push({
          type: ExecutionType.EXECUTION_TYPE_WORKFLOW,
          namespaceId: required(execution.namespaceId, 'execution.namespaceId'),
          businessId: required(execution.businessId, 'execution.businessId'),
          runId: required(execution.runId, 'execution.runId'),
        });
        if (targets.length > maximumExecutionCount) {
          throw batchOperationResourceExhausted(
            `Batch operation exceeds the maximum of ${maximumExecutionCount} executions for this namespace`,
          );
        }
        if (targets.length > 1_000_000) {
          throw new RpcError(status.RESOURCE_EXHAUSTED, 'Batch query matches more than one million executions');
        }
      }
      const token = page.nextPageToken instanceof Uint8Array ? page.nextPageToken : new Uint8Array();
      const tokenKey = Buffer.from(token).toString('base64');
      if (token.length && seenTokens.has(tokenKey)) {
        throw new RpcError(status.INTERNAL, 'Admin batch execution query returned a repeated page token');
      }
      if (token.length) seenTokens.add(tokenKey);
      nextPageToken = token;
    } while (nextPageToken.length > 0);
    return targets;
  }

  async startBatchOperation(request: ApiRequest<Temporal.api.workflowservice.v1.IStartBatchOperationRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const jobId = required(request.jobId, 'jobId');
    const operationName = this.batchOperationName(request);
    const operationType = this.batchOperationType(operationName);
    const operation = this.batchOperationAction(request, operationName);
    if (operationName === 'updateWorkflowOptionsOperation') {
      this.deps.assertWorkflowOptionsTimeSkippingConfigEnabled(
        namespace.name,
        operation.workflowExecutionOptions,
        operation.updateMask,
      );
    } else if (operationName === 'resetOperation') {
      const options = operation.options;
      if (options != null) {
        if (!this.batchResetTarget(options)) {
          throw new RpcError(status.INVALID_ARGUMENT, 'batch reset missing target');
        }
      } else {
        const resetType = Number(operation.resetType ?? temporal.api.enums.v1.ResetType.RESET_TYPE_UNSPECIFIED);
        if (resetType !== temporal.api.enums.v1.ResetType.RESET_TYPE_FIRST_WORKFLOW_TASK &&
          resetType !== temporal.api.enums.v1.ResetType.RESET_TYPE_LAST_WORKFLOW_TASK) {
          throw new RpcError(status.INVALID_ARGUMENT, `unknown batch reset type ${resetType}`);
        }
      }
      for (const postResetOperation of operation.postResetOperations ?? []) {
        const update = postResetOperation.updateWorkflowOptions;
        if (update) this.deps.assertWorkflowOptionsTimeSkippingConfigEnabled(
          namespace.name,
          update.workflowExecutionOptions,
          update.updateMask,
        );
      }
    }
    if ([
      'cancelActivitiesOperation', 'terminateActivitiesOperation', 'deleteActivitiesOperation',
    ].includes(operationName) && (
      !this.deps.config
        .batchOperationsForStandaloneActivitiesEnabledForNamespace(namespace.name) ||
      !this.deps.config.standaloneActivitiesEnabledForNamespace(namespace.name)
    )) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `Batch operation ${operationName} is not supported for this namespace`);
    }
    if ([
      'cancelNexusOperationsOperation', 'terminateNexusOperationsOperation', 'deleteNexusOperationsOperation',
    ].includes(operationName) && (
      !this.deps.config
        .batchOperationsForStandaloneNexusOperationsEnabledForNamespace(namespace.name) ||
      !this.deps.config.standaloneNexusOperationsEnabledForNamespace(namespace.name)
    )) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `Batch operation ${operationName} is not supported for this namespace`);
    }
    const maxOperationsPerSecond = Number(request.maxOperationsPerSecond ?? 0);
    if (maxOperationsPerSecond < 0 || !Number.isFinite(maxOperationsPerSecond)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'maxOperationsPerSecond must be non-negative');
    }
    const maximumExecutionCount = this.deps.config
      .maxExecutionCountBatchOperationForNamespace(namespace.name);
    const maximumConcurrentOperations = this.deps.config
      .maxConcurrentBatchOperationForNamespace(namespace.name);
    const executions = await this.batchExecutionTargets(namespace.id, request, operationName, maximumExecutionCount);
    const now = Date.now();
    const progress: BatchOperationProgress = {
      cursor: 0, completeCount: 0, failureCount: 0,
      inFlightIndexes: [], retryIndexes: [], lastOperationStartTime: 0,
    };
    const state = executions.length ? BatchOperationState.BATCH_OPERATION_STATE_RUNNING
      : BatchOperationState.BATCH_OPERATION_STATE_COMPLETED;
    const created = await this.deps.store.createBatchOperation({
      namespaceId: namespace.id,
      jobId,
      requestData: encodeMessage(temporal.api.workflowservice.v1.StartBatchOperationRequest, request),
      executionsData: Buffer.from(JSON.stringify(executions)),
      progressData: Buffer.from(JSON.stringify(progress)),
      operationType,
      state,
      startTime: now,
      closeTime: executions.length ? null : now,
      nextActionTime: executions.length ? now : null,
      reason: String(request.reason ?? ''),
    }, maximumConcurrentOperations);
    if (created === 'max-concurrent') {
      throw batchOperationResourceExhausted(
        'Max concurrent batch operations is reached',
        temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT,
      );
    }
    if (created === 'already-exists') throw new RpcError(status.ALREADY_EXISTS, `Batch operation ${jobId} already exists`);
    return {};
  }

  async stopBatchOperation(request: ApiRequest<Temporal.api.workflowservice.v1.IStopBatchOperationRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const jobId = required(request.jobId, 'jobId');
    const record = await this.deps.store.getBatchOperation(namespace.id, jobId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Batch operation ${jobId} was not found`);
    const ruleScan = workflowRuleScanRequest(record.requestData);
    if (ruleScan?.scanMode === 'chunk') throw new RpcError(status.NOT_FOUND, `Batch operation ${jobId} was not found`);
    if (record.state !== BatchOperationState.BATCH_OPERATION_STATE_RUNNING) return {};
    let child: BatchOperationRecord | undefined;
    if (ruleScan?.scanMode === 'paged') {
      const childJobId = this.batchOperationProgress(record).workflowRuleScanCurrentChunkJobId;
      child = childJobId ? await this.deps.store.getBatchOperation(namespace.id, childJobId) : undefined;
    }
    await this.deps.store.updateBatchOperation({
      ...record,
      state: BatchOperationState.BATCH_OPERATION_STATE_FAILED,
      closeTime: Date.now(),
      nextActionTime: null,
      reason: String(request.reason ?? ''),
    }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
    if (child?.state === BatchOperationState.BATCH_OPERATION_STATE_RUNNING) {
      await this.deps.store.updateBatchOperation({
        ...child,
        state: BatchOperationState.BATCH_OPERATION_STATE_FAILED,
        closeTime: Date.now(),
        nextActionTime: null,
        reason: String(request.reason ?? ''),
      }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
    }
    return {};
  }

  async describeBatchOperation(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeBatchOperationRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const jobId = required(request.jobId, 'jobId');
    const record = await this.deps.store.getBatchOperation(namespace.id, jobId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Batch operation ${jobId} was not found`);
    const adminBatch = this.adminBatchOperationEnvelope(record.requestData);
    if (adminBatch) {
      const executions = this.decodeBatchExecutions(record);
      const progress = this.batchOperationProgress(record, executions.length);
      return {
        operationType: this.batchOperationPublicType(record),
        jobId: record.jobId,
        state: record.state,
        startTime: timestamp(record.startTime),
        ...(record.closeTime === null ? {} : { closeTime: timestamp(record.closeTime) }),
        totalOperationCount: executions.length,
        completeOperationCount: progress.completeCount,
        failureOperationCount: progress.failureCount,
        identity: String(adminBatch.request.identity ?? ''),
        reason: record.reason,
        query: String(adminBatch.request.visibilityQuery ?? ''),
        executions: executions.map(execution => ({
          type: execution.type,
          businessId: execution.businessId,
          runId: execution.runId,
        })),
      };
    }
    const ruleScan = workflowRuleScanRequest(record.requestData);
    if (ruleScan) {
      if (ruleScan.scanMode === 'chunk') throw new RpcError(status.NOT_FOUND, `Batch operation ${jobId} was not found`);
      const pagedProgress = ruleScan.scanMode === 'paged' ? this.pagedWorkflowRuleScanProgress(record) : undefined;
      const chunks = ruleScan.scanMode === 'paged'
        ? await this.workflowRuleScanChunks(namespace.id, record.jobId, String(ruleScan.scanId ?? ''), pagedProgress!)
        : [];
      const executions = ruleScan.scanMode === 'paged'
        ? chunks.flatMap(chunk => this.decodeBatchExecutions(chunk))
        : this.decodeBatchExecutions(record);
      const progress = pagedProgress ?? this.batchOperationProgress(record, executions.length);
      let completeCount = progress.completeCount;
      let failureCount = progress.failureCount;
      if (ruleScan.scanMode === 'paged' && progress.workflowRuleScanCurrentChunkJobId) {
        const activeChunk = chunks.find(chunk => chunk.jobId === progress.workflowRuleScanCurrentChunkJobId);
        if (activeChunk) {
          const activeProgress = this.batchOperationProgress(
            activeChunk, this.decodeBatchExecutions(activeChunk).length,
          );
          completeCount += activeProgress.completeCount;
          failureCount += activeProgress.failureCount;
        }
      }
      return {
        operationType: record.operationType,
        jobId: record.jobId,
        state: record.state,
        startTime: timestamp(record.startTime),
        ...(record.closeTime === null ? {} : { closeTime: timestamp(record.closeTime) }),
        totalOperationCount: executions.length,
        completeOperationCount: completeCount,
        failureOperationCount: failureCount,
        identity: String(ruleScan.identity ?? ''),
        reason: record.reason,
        query: String(ruleScan.query ?? ''),
        executions,
      };
    }
    const startRequest = decodeMessage<StartBatchOperationRequest>(
      temporal.api.workflowservice.v1.StartBatchOperationRequest, record.requestData);
    const executions = this.decodeBatchExecutions(record);
    const progress = this.batchOperationProgress(record, executions.length);
    const action = this.batchOperationAction(startRequest, this.batchOperationName(startRequest));
    return {
      operationType: record.operationType,
      jobId: record.jobId,
      state: record.state,
      startTime: timestamp(record.startTime),
      ...(record.closeTime === null ? {} : { closeTime: timestamp(record.closeTime) }),
      totalOperationCount: executions.length,
      completeOperationCount: progress.completeCount,
      failureOperationCount: progress.failureCount,
      identity: String(action?.identity ?? ''),
      reason: record.reason,
      query: String(startRequest.visibilityQuery ?? ''),
      executions,
    };
  }

  async listBatchOperations(request: ApiRequest<Temporal.api.workflowservice.v1.IListBatchOperationsRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const pageSize = boundedPageSize(request.pageSize);
    const requestIdentity = JSON.stringify(['ListBatchOperations', namespace.id]);
    const position = decodeBatchOperationPagePosition(request.nextPageToken, requestIdentity);
    const page = await this.deps.store.listBatchOperationPage(namespace.id, pageSize, position,
      requestData => workflowRuleScanRequest(requestData)?.scanMode !== 'chunk');
    if (page.hasMore && !page.nextCursor) throw new RpcError(status.INTERNAL, 'Batch operation page cursor is missing');
    return {
      operationInfo: page.records.map(record => this.batchOperationInfo(record)),
      nextPageToken: page.hasMore
        ? encodeBatchOperationPageToken(page.nextOffset, page.nextCursor!, requestIdentity)
        : new Uint8Array(),
    };
  }

  private async workflowRuleScanChunks(
    namespaceId: string,
    parentJobId: string,
    scanId: string,
    progress: BatchOperationProgress,
  ): Promise<BatchOperationRecord[]> {
    if (!scanId) throw new Error(`Workflow rule scan ${parentJobId} has no scan identifier`);
    const chunkCount = progress.workflowRuleScanNextChunkIndex ?? 0;
    const chunks = new Map<string, { record: BatchOperationRecord; index: number }>();
    const collect = async (indexes: number[]): Promise<void> => {
      const records = await Promise.all(indexes.map(index =>
        this.deps.store.getBatchOperation(namespaceId, workflowRuleScanChunkJobId(parentJobId, scanId, index))));
      records.forEach((record, position) => {
        const index = indexes[position]!;
        const scan = record && workflowRuleScanRequest(record.requestData);
        if (index < chunkCount && (!record || scan?.scanMode !== 'chunk' || scan.parentJobId !== parentJobId ||
          scan.scanId !== scanId || scan.chunkIndex !== index)) {
          throw new Error(`Workflow rule scan chunk ${workflowRuleScanChunkJobId(parentJobId, scanId, index)} is missing or invalid`);
        }
        if (record && scan?.scanMode === 'chunk' && scan.parentJobId === parentJobId && scan.scanId === scanId &&
          scan.chunkIndex === index) {
          chunks.set(record.jobId, { record, index });
        }
      });
    };
    for (let start = 0; start < chunkCount; start += 50) {
      await collect(Array.from({ length: Math.min(50, chunkCount - start) }, (_, offset) => start + offset));
    }
    if (progress.workflowRuleScanCurrentChunkJobId && !chunks.has(progress.workflowRuleScanCurrentChunkJobId)) {
      const record = await this.deps.store.getBatchOperation(namespaceId, progress.workflowRuleScanCurrentChunkJobId);
      const scan = record && workflowRuleScanRequest(record.requestData);
      if (record && scan?.scanMode === 'chunk' && scan.parentJobId === parentJobId &&
        scan.scanId === scanId && Number.isSafeInteger(scan.chunkIndex) && Number(scan.chunkIndex) >= 0) {
        chunks.set(record.jobId, { record, index: Number(scan.chunkIndex) });
      }
    }
    if (!progress.workflowRuleScanCurrentChunkJobId) await collect([chunkCount]);
    return [...chunks.values()].sort((left, right) => left.index - right.index).map(chunk => chunk.record);
  }

  private batchOperationInfo(record: BatchOperationRecord): Record<string, unknown> {
    return {
      jobId: record.jobId,
      state: record.state,
      startTime: timestamp(record.startTime),
      ...(record.closeTime === null ? {} : { closeTime: timestamp(record.closeTime) }),
      operationType: this.batchOperationPublicType(record),
    };
  }

  private batchOperationPublicType(record: BatchOperationRecord): number {
    return this.adminBatchOperationEnvelope(record.requestData)?.operationName === 'refreshTasksOperation'
      ? BatchOperationType.BATCH_OPERATION_TYPE_UNSPECIFIED
      : record.operationType;
  }

  private batchOperationName(request: BatchRequest): BatchOperationName {
    const names: BatchOperationName[] = [
      'terminationOperation', 'signalOperation', 'cancellationOperation', 'deletionOperation',
      'resetOperation', 'updateWorkflowOptionsOperation', 'unpauseActivitiesOperation',
      'resetActivitiesOperation', 'updateActivityOptionsOperation', 'cancelActivitiesOperation',
      'terminateActivitiesOperation', 'deleteActivitiesOperation', 'cancelNexusOperationsOperation',
      'terminateNexusOperationsOperation', 'deleteNexusOperationsOperation', 'refreshTasksOperation',
    ];
    const present = names.filter(name => request[name] != null);
    const name = present[0];
    if (present.length !== 1 || name === undefined || String(request.operation ?? name) !== name) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Exactly one batch operation must be specified');
    }
    if (!request[name] || typeof request[name] !== 'object') {
      throw new RpcError(status.INVALID_ARGUMENT, `${name} is required`);
    }
    return name;
  }

  /** The operation message `batchOperationName` found set on `request`. */
  private batchOperationAction(request: BatchRequest, name: BatchOperationName): BatchOperationAction {
    return request[name] ?? {};
  }

  private batchOperationType(operationName: string): number {
    const types: Record<string, number> = {
      terminationOperation: BatchOperationType.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW,
      signalOperation: BatchOperationType.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW,
      cancellationOperation: BatchOperationType.BATCH_OPERATION_TYPE_CANCEL_WORKFLOW,
      deletionOperation: BatchOperationType.BATCH_OPERATION_TYPE_DELETE_WORKFLOW,
      resetOperation: BatchOperationType.BATCH_OPERATION_TYPE_RESET_WORKFLOW,
      updateWorkflowOptionsOperation: BatchOperationType.BATCH_OPERATION_TYPE_UPDATE_WORKFLOW_EXECUTION_OPTIONS,
      unpauseActivitiesOperation: BatchOperationType.BATCH_OPERATION_TYPE_UNPAUSE_ACTIVITY,
      updateActivityOptionsOperation: BatchOperationType.BATCH_OPERATION_TYPE_UPDATE_ACTIVITY_OPTIONS,
      resetActivitiesOperation: BatchOperationType.BATCH_OPERATION_TYPE_RESET_ACTIVITY,
      terminateActivitiesOperation: BatchOperationType.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY,
      cancelActivitiesOperation: BatchOperationType.BATCH_OPERATION_TYPE_CANCEL_ACTIVITY,
      deleteActivitiesOperation: BatchOperationType.BATCH_OPERATION_TYPE_DELETE_ACTIVITY,
      terminateNexusOperationsOperation: BatchOperationType.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION,
      cancelNexusOperationsOperation: BatchOperationType.BATCH_OPERATION_TYPE_CANCEL_NEXUS_OPERATION,
      deleteNexusOperationsOperation: BatchOperationType.BATCH_OPERATION_TYPE_DELETE_NEXUS_OPERATION,
      refreshTasksOperation: BatchOperationType.BATCH_OPERATION_TYPE_UNSPECIFIED,
    };
    const type = types[operationName];
    if (type === undefined) throw new RpcError(status.UNIMPLEMENTED, `Batch operation ${operationName} is not available in this service version`);
    return type;
  }

  private batchResetTarget(
    options: Temporal.api.common.v1.IResetOptions,
  ): 'firstWorkflowTask' | 'lastWorkflowTask' | 'workflowTaskId' | 'buildId' | undefined {
    const target = options.target;
    if (target === 'firstWorkflowTask' || target === 'lastWorkflowTask' ||
      target === 'workflowTaskId' || target === 'buildId') return target;
    if (options.firstWorkflowTask != null) return 'firstWorkflowTask';
    if (options.lastWorkflowTask != null) return 'lastWorkflowTask';
    if (options.workflowTaskId != null) return 'workflowTaskId';
    if (options.buildId != null) return 'buildId';
    return undefined;
  }

  private async batchResetWorkflowTaskEventId(
    namespaceId: string,
    workflowId: string,
    runId: string,
    target: 'firstWorkflowTask' | 'lastWorkflowTask',
  ): Promise<number> {
    const history = await this.deps.store.listHistory({ namespaceId, workflowId, runId });
    const events = target === 'firstWorkflowTask' ? history : [...history].reverse();
    let scheduledFallback: number | undefined;
    for (const data of events) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) return historyEventId(data);
      if (type !== EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) continue;
      const eventIdAfterSchedule = historyEventId(data) + 1;
      if (target === 'firstWorkflowTask') scheduledFallback ??= eventIdAfterSchedule;
      else scheduledFallback = eventIdAfterSchedule;
    }
    if (scheduledFallback !== undefined) return scheduledFallback;
    throw new RpcError(status.FAILED_PRECONDITION, `Workflow ${workflowId} has no workflow task to reset to`);
  }

  private async batchExecutionTargets(
    namespaceId: string,
    request: BatchRequest,
    operationName: BatchOperationName,
    maximumExecutionCount: number,
  ): Promise<BatchExecutionTarget[]> {
    const requestedQuery = String(request.visibilityQuery ?? '').trim();
    const legacyExecutions = request.executions ?? [];
    const targetExecutions = request.targetExecutions ?? [];
    const standaloneActivityOperation = [
      'cancelActivitiesOperation', 'terminateActivitiesOperation', 'deleteActivitiesOperation',
    ].includes(operationName);
    const workflowActivityOperation = [
      'unpauseActivitiesOperation', 'resetActivitiesOperation', 'updateActivityOptionsOperation',
    ].includes(operationName);
    const nexusOperation = [
      'cancelNexusOperationsOperation', 'terminateNexusOperationsOperation', 'deleteNexusOperationsOperation',
    ].includes(operationName);
    const action = this.batchOperationAction(request, operationName);
    const activitySelector = String(action.activity ?? '');
    const activityType = activitySelector === 'type' ? String(action.type ?? '') : '';
    const matchAllActivities = activitySelector === 'matchAll' && Boolean(action.matchAll);
    if (workflowActivityOperation &&
      !(activitySelector === 'type' && activityType.trim()) && !matchAllActivities) {
      throw new RpcError(status.INVALID_ARGUMENT, `${operationName} requires an activity type or matchAll selector`);
    }
    const query = workflowActivityOperation && requestedQuery
      ? `(${requestedQuery}) AND (ExecutionStatus = 'Running' OR ExecutionStatus = 'Paused')`
      : requestedQuery;
    if (query && (legacyExecutions.length || targetExecutions.length)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'visibilityQuery and targetExecutions are mutually exclusive');
    }
    if (legacyExecutions.length && targetExecutions.length) {
      throw new RpcError(status.INVALID_ARGUMENT, 'executions and targetExecutions cannot both be specified');
    }
    if ((nexusOperation || standaloneActivityOperation) && legacyExecutions.length) {
      throw new RpcError(status.INVALID_ARGUMENT,
        nexusOperation ? 'Nexus operation batch operations require targetExecutions'
          : 'Standalone Activity batch operations require targetExecutions');
    }
    const unique = new Map<string, BatchExecutionTarget>();
    const seenRequestedTargets = new Set<string>();
    const addTarget = (target: BatchExecutionTarget): void => {
      const key = JSON.stringify([target.namespaceId ?? '', target.type, target.businessId, target.runId]);
      unique.set(key, target);
      if (unique.size > maximumExecutionCount) {
        throw batchOperationResourceExhausted(
          `Batch operation exceeds the maximum of ${maximumExecutionCount} executions for this namespace`,
        );
      }
    };
    const addRequestedTargetOnce = (type: number, businessId: string, runId: string | undefined): boolean => {
      const key = JSON.stringify([type, businessId, runId]);
      if (seenRequestedTargets.has(key)) return false;
      seenRequestedTargets.add(key);
      return true;
    };
    if (query) {
      if (standaloneActivityOperation) {
        const filter = await this.deps.parseActivityExecutionVisibilityQuery(query, namespaceId, Date.now());
        const activities = await this.deps.listStandaloneActivityBatchTargets(namespaceId, filter, maximumExecutionCount);
        for (const target of activities) addTarget({
          type: ExecutionType.EXECUTION_TYPE_ACTIVITY,
          businessId: target.activityId,
          runId: target.runId,
        });
      } else if (nexusOperation) {
        const filter = await this.deps.parseNexusOperationVisibilityQuery(query, namespaceId, Date.now());
        const operations = await this.deps.listStandaloneNexusOperationBatchTargets(namespaceId, filter, maximumExecutionCount);
        for (const target of operations) addTarget({
          type: ExecutionType.EXECUTION_TYPE_NEXUS_OPERATION,
          businessId: target.operationId,
          runId: target.runId,
        });
      } else {
        const filter = await this.deps.parseVisibilityQueryAsync(query, namespaceId);
        const count = await this.deps.store.countWorkflows(namespaceId, filter);
        if (count > maximumExecutionCount) {
          throw batchOperationResourceExhausted(
            `Batch operation exceeds the maximum of ${maximumExecutionCount} executions for this namespace`,
          );
        }
        if (count > 1_000_000) throw new RpcError(status.RESOURCE_EXHAUSTED, 'Batch query matches more than one million executions');
        let cursor: WorkflowListCursor | undefined;
        let listed = 0;
        while (listed < count) {
          const pageSize = Math.min(1000, count - listed);
          const page = await this.deps.store.listWorkflowsPage(namespaceId, filter, pageSize, cursor);
          if (page.records.length !== page.cursors.length) {
            throw new Error('Workflow visibility page returned a mismatched record and cursor count');
          }
          for (const record of page.records) addTarget({
            type: ExecutionType.EXECUTION_TYPE_WORKFLOW,
            businessId: record.workflowId,
            runId: record.runId,
          });
          listed += page.records.length;
          if (page.records.length < pageSize) break;
          cursor = page.cursors.at(-1);
          if (!cursor) throw new Error('Workflow visibility page returned no cursor for its last record');
        }
      }
    } else {
      if (legacyExecutions.length) {
        for (const execution of legacyExecutions) {
          const businessId = required(execution.workflowId, 'executions.workflowId');
          // An unset run ID decodes as the empty string.
          const requestedRunId = execution.runId || undefined;
          if (!addRequestedTargetOnce(ExecutionType.EXECUTION_TYPE_WORKFLOW, businessId, requestedRunId)) continue;
          const current = requestedRunId === undefined
            ? await this.deps.store.getCurrentWorkflow(namespaceId, businessId) : undefined;
          addTarget({
            type: ExecutionType.EXECUTION_TYPE_WORKFLOW,
            businessId,
            runId: requestedRunId ?? current?.runId ?? '',
          });
        }
      }
      if (targetExecutions.length) {
        for (const execution of targetExecutions) {
          const defaultType = standaloneActivityOperation ? ExecutionType.EXECUTION_TYPE_ACTIVITY
            : nexusOperation ? ExecutionType.EXECUTION_TYPE_NEXUS_OPERATION
              : ExecutionType.EXECUTION_TYPE_WORKFLOW;
          const type = Number(execution.type ?? defaultType) || defaultType;
          if (standaloneActivityOperation && type !== ExecutionType.EXECUTION_TYPE_ACTIVITY) {
            throw new RpcError(status.INVALID_ARGUMENT, 'Standalone Activity batch operations require Activity execution targets');
          }
          if (workflowActivityOperation && type !== ExecutionType.EXECUTION_TYPE_WORKFLOW) {
            throw new RpcError(status.INVALID_ARGUMENT, 'Workflow Activity batch operations require Workflow execution targets');
          }
          if (nexusOperation && type !== ExecutionType.EXECUTION_TYPE_NEXUS_OPERATION) {
            throw new RpcError(status.INVALID_ARGUMENT, 'Nexus operation batch operations require Nexus operation execution targets');
          }
          if (!standaloneActivityOperation && !nexusOperation && type !== ExecutionType.EXECUTION_TYPE_WORKFLOW) {
            throw new RpcError(status.INVALID_ARGUMENT, 'Workflow batch operations require Workflow execution targets');
          }
          const businessId = required(execution.businessId, 'targetExecutions.businessId');
          // An unset run ID decodes as the empty string.
          const requestedRunId = execution.runId || undefined;
          if (!addRequestedTargetOnce(type, businessId, requestedRunId)) continue;
          if (standaloneActivityOperation) {
            const current = requestedRunId === undefined
              ? await this.deps.store.getCurrentWorkflow(namespaceId, temporalActivityWorkflowId(businessId)) : undefined;
            addTarget({ type, businessId, runId: requestedRunId ?? current?.runId ?? '' });
          } else if (nexusOperation) {
            const current = requestedRunId === undefined
              ? await this.deps.store.getCurrentWorkflow(namespaceId, this.deps.standaloneNexusWorkflowId(businessId))
              : undefined;
            addTarget({ type, businessId, runId: requestedRunId ?? current?.runId ?? '' });
          } else {
            const current = requestedRunId === undefined
              ? await this.deps.store.getCurrentWorkflow(namespaceId, businessId) : undefined;
            addTarget({ type, businessId, runId: requestedRunId ?? current?.runId ?? '' });
          }
        }
      }
      if (!legacyExecutions.length && !targetExecutions.length) {
        throw new RpcError(status.INVALID_ARGUMENT, 'visibilityQuery or targetExecutions is required');
      }
    }
    return [...unique.values()];
  }

  private async firstWorkflowTaskForBuildId(
    namespaceId: string,
    workflowId: string,
    runId: string,
    buildId: string,
    currentRunOnly: boolean,
  ): Promise<{ runId: string; eventId: number } | undefined> {
    const runs: Array<{ record: WorkflowRecord; history: Uint8Array[] }> = [];
    const seenRunIds = new Set<string>();
    let record = await this.deps.store.getWorkflow({ namespaceId, workflowId, runId });
    while (record && !seenRunIds.has(record.runId)) {
      seenRunIds.add(record.runId);
      const history = await this.deps.store.listHistory(record);
      runs.push({ record, history });
      if (currentRunOnly) break;
      const started = history.find(data => historyEventId(data) === 1);
      const previousRunId = String(started
        ? eventAttributes(started, 'workflowExecutionStartedEventAttributes')?.continuedExecutionRunId ?? ''
        : '');
      if (!previousRunId) break;
      record = await this.deps.store.getWorkflow({ namespaceId, workflowId, runId: previousRunId });
    }

    if (!currentRunOnly) runs.reverse();
    for (const run of runs) {
      for (const data of run.history) {
        const event = decodeHistoryEvent(data);
        if (event.eventType !== EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED &&
          event.eventType !== EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED &&
          event.eventType !== EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED) continue;
        const completed = event.workflowTaskCompletedEventAttributes;
        const workerVersion = event.workflowTaskStartedEventAttributes?.workerVersion ?? completed?.workerVersion ??
          event.workflowTaskFailedEventAttributes?.workerVersion;
        const workerBuildId = String(workerVersion?.buildId ?? completed?.deploymentVersion?.buildId ?? '');
        if (workerBuildId === buildId) return { runId: run.record.runId, eventId: Number(event.eventId) };
      }
    }
    return undefined;
  }

  private decodeBatchRequest(record: BatchOperationRecord): StartBatchOperationRequest {
    try {
      return decodeMessage<StartBatchOperationRequest>(
        temporal.api.workflowservice.v1.StartBatchOperationRequest, record.requestData);
    } catch (error) {
      throw new InvalidBatchOperationError(`Batch operation ${record.jobId} has invalid request data`, { cause: error });
    }
  }

  private decodeBatchExecutions(record: BatchOperationRecord): BatchExecutionTarget[] {
    let parsed: unknown;
    try {
      parsed = JSON.parse(Buffer.from(record.executionsData).toString('utf8')) as unknown;
    } catch (error) {
      throw new InvalidBatchOperationError(`Batch operation ${record.jobId} has invalid execution data`, { cause: error });
    }
    if (!Array.isArray(parsed)) throw new InvalidBatchOperationError(`Batch operation ${record.jobId} execution data must be an array`);
    return parsed.map((value: unknown, index: number) => {
      if (!value || typeof value !== 'object' || Array.isArray(value)) {
        throw new InvalidBatchOperationError(`Batch operation ${record.jobId} execution ${index} must be an object`);
      }
      const target = value as Record<string, unknown>;
      if (!Number.isSafeInteger(target.type) || !batchExecutionTypes.has(target.type as number) ||
        typeof target.businessId !== 'string' || !target.businessId ||
        typeof target.runId !== 'string' ||
        target.namespaceId !== undefined && (typeof target.namespaceId !== 'string' || !target.namespaceId)) {
        throw new InvalidBatchOperationError(`Batch operation ${record.jobId} execution ${index} has invalid fields`);
      }
      return {
        type: target.type as number,
        businessId: target.businessId,
        runId: target.runId,
        ...(target.namespaceId === undefined ? {} : { namespaceId: target.namespaceId as string }),
      };
    });
  }

  private batchOperationProgress(record: BatchOperationRecord, executionCount?: number): BatchOperationProgress {
    let parsed: unknown;
    try {
      parsed = JSON.parse(Buffer.from(record.progressData).toString('utf8')) as unknown;
    } catch (error) {
      throw new InvalidBatchOperationError(`Batch operation ${record.jobId} has invalid progress data`, { cause: error });
    }
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new InvalidBatchOperationError(`Batch operation ${record.jobId} progress data must be an object`);
    }
    const progressData = parsed as Record<string, unknown>;
    const count = (field: string): number => {
      const value = progressData[field];
      if (value === undefined) return 0;
      if (!Number.isSafeInteger(value) || Number(value) < 0) {
        throw new InvalidBatchOperationError(`Batch operation ${record.jobId} has invalid progress field ${field}`);
      }
      return Number(value);
    };
    const indexes = (field: 'inFlightIndexes' | 'retryIndexes'): number[] => {
      const value = progressData[field];
      if (value === undefined) return [];
      if (!Array.isArray(value) || !value.every(index => Number.isSafeInteger(index) && Number(index) >= 0)) {
        throw new InvalidBatchOperationError(`Batch operation ${record.jobId} has invalid progress field ${field}`);
      }
      return value as number[];
    };
    const cursor = count('cursor');
    const completeCount = count('completeCount');
    const failureCount = count('failureCount');
    const inFlightIndexes = indexes('inFlightIndexes');
    const retryIndexes = indexes('retryIndexes');
    const lastOperationStartTime = count('lastOperationStartTime');
    const scanCursorValue = progressData.workflowRuleScanCursor;
    const scanCursor = scanCursorValue === undefined ? undefined : workflowListCursorFromUnknown(scanCursorValue);
    const currentChunkJobIdValue = progressData.workflowRuleScanCurrentChunkJobId;
    const currentChunkJobId = currentChunkJobIdValue === undefined ? undefined : currentChunkJobIdValue;
    const nextChunkIndexValue = progressData.workflowRuleScanNextChunkIndex;
    const nextChunkIndex = nextChunkIndexValue === undefined ? undefined : nextChunkIndexValue;
    const scanFinishedValue = progressData.workflowRuleScanFinished;
    if ((scanCursorValue !== undefined && !scanCursor) ||
      currentChunkJobId !== undefined && (typeof currentChunkJobId !== 'string' || !currentChunkJobId) ||
      nextChunkIndex !== undefined && (!Number.isSafeInteger(nextChunkIndex) || Number(nextChunkIndex) < 0) ||
      scanFinishedValue !== undefined && typeof scanFinishedValue !== 'boolean') {
      throw new InvalidBatchOperationError(`Batch operation ${record.jobId} has invalid workflow rule scan progress`);
    }
    if (executionCount !== undefined && (cursor > executionCount || completeCount + failureCount > executionCount ||
      [...inFlightIndexes, ...retryIndexes].some(index => index >= executionCount || index >= cursor))) {
      throw new InvalidBatchOperationError(`Batch operation ${record.jobId} progress is outside its execution list`);
    }
    return {
      cursor,
      completeCount,
      failureCount,
      inFlightIndexes,
      retryIndexes,
      lastOperationStartTime,
      ...(scanCursor ? { workflowRuleScanCursor: scanCursor } : {}),
      ...(typeof currentChunkJobId === 'string' ? { workflowRuleScanCurrentChunkJobId: currentChunkJobId } : {}),
      ...(typeof nextChunkIndex === 'number' ? { workflowRuleScanNextChunkIndex: nextChunkIndex } : {}),
      ...(typeof scanFinishedValue === 'boolean' ? { workflowRuleScanFinished: scanFinishedValue } : {}),
    };
  }

  private pagedWorkflowRuleScanProgress(record: BatchOperationRecord): BatchOperationProgress {
    let parsed: Partial<BatchOperationProgress>;
    try {
      const value = JSON.parse(Buffer.from(record.progressData).toString('utf8')) as unknown;
      if (!value || typeof value !== 'object' || Array.isArray(value)) throw new TypeError('progress is not an object');
      parsed = value as Partial<BatchOperationProgress>;
    } catch (error) {
      throw new InvalidBatchOperationError(`Workflow rule scan ${record.jobId} has invalid progress data`, { cause: error });
    }
    if ((parsed.workflowRuleScanCursor !== undefined && !workflowListCursorFromUnknown(parsed.workflowRuleScanCursor)) ||
      !Number.isSafeInteger(parsed.workflowRuleScanNextChunkIndex) ||
      Number(parsed.workflowRuleScanNextChunkIndex) < 0 || typeof parsed.workflowRuleScanFinished !== 'boolean' ||
      (parsed.workflowRuleScanCurrentChunkJobId !== undefined &&
        (typeof parsed.workflowRuleScanCurrentChunkJobId !== 'string' || !parsed.workflowRuleScanCurrentChunkJobId))) {
      throw new InvalidBatchOperationError(`Workflow rule scan ${record.jobId} has invalid progress data`);
    }
    return this.batchOperationProgress(record);
  }

  async processDueBatchOperations(): Promise<number> {
    if (!(await this.deps.store.isHistoryClusterLeader())) return 0;
    const now = Date.now();
    const records = await this.deps.store.claimDueBatchOperations(now, 100, 30_000);
    let processed = 0;
    for (const record of records) {
      try {
        const adminBatch = this.adminBatchOperationEnvelope(record.requestData);
        if (adminBatch) {
          await this.processAdminBatchOperation(record, adminBatch);
          processed++;
          continue;
        }
        const ruleScan = workflowRuleScanRequest(record.requestData);
        if (ruleScan) {
          await this.processWorkflowRuleScanBatch(record, ruleScan);
          processed++;
          continue;
        }
        const request = this.decodeBatchRequest(record);
        const executions = this.decodeBatchExecutions(record);
        const progress = this.batchOperationProgress(record, executions.length);
        const effectiveRate = this.effectiveBatchOperationRPS(
          String(request.namespace ?? record.namespaceId),
          request.maxOperationsPerSecond,
        );
        if (effectiveRate <= 0) {
          await this.deferBatchOperation(record);
          processed++;
          continue;
        }
        const concurrency = Math.max(1,
          this.deps.config.batcherConcurrencyForNamespace(
            String(request.namespace ?? record.namespaceId),
          ));
        await this.processBatchOperationTargets(
          record, progress, executions, effectiveRate, concurrency,
          (target, index) => this.applyBatchOperation(record, request, target, index),
        );
        processed++;
      } catch (error) {
        const invalid = error instanceof InvalidBatchOperationError ||
          (error instanceof RpcError && error.code === status.INVALID_ARGUMENT);
        if (!invalid) {
          // Anything else, such as a store error, may pass: the job stays running and is due again when this claim expires.
          console.error(`Batch operation ${record.jobId} will be retried`, error);
          continue;
        }
        const updated: BatchOperationRecord = {
          ...record,
          state: BatchOperationState.BATCH_OPERATION_STATE_FAILED,
          closeTime: Date.now(),
          nextActionTime: null,
          reason: error.message,
        };
        await this.deps.store.updateBatchOperation(updated, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
        processed++;
      }
    }
    return processed;
  }

  private async processAdminBatchOperation(
    record: BatchOperationRecord,
    adminBatch: AdminBatchOperationEnvelope,
  ): Promise<void> {
    const request = adminBatch.request;
    const executions = this.decodeBatchExecutions(record);
    const progress = this.batchOperationProgress(record, executions.length);
    const namespaceName = String(request.namespace ?? temporalSystemNamespaceName);
    const effectiveRate = this.effectiveBatchOperationRPS(namespaceName, request.maxOperationsPerSecond);
    if (effectiveRate <= 0) {
      await this.deferBatchOperation(record);
      return;
    }
    const concurrency = Math.max(1,
      this.deps.config.batcherConcurrencyForNamespace(namespaceName));
    await this.processBatchOperationTargets(
      record,
      progress,
      executions,
      effectiveRate,
      concurrency,
      (target, index) => this.applyBatchOperation(record, request, target, index),
    );
  }

  private async processWorkflowRuleScanBatch(record: BatchOperationRecord, scan: WorkflowRuleScanRequest): Promise<void> {
    const namespace = await this.deps.store.getNamespaceById(record.namespaceId);
    const namespaceName = namespace?.name ?? record.namespaceId;
    if (scan.scanMode === 'chunk') {
      const parentJobId = String(scan.parentJobId ?? '');
      if (!parentJobId || !scan.scanId || !Number.isSafeInteger(scan.chunkIndex) || Number(scan.chunkIndex) < 0) {
        throw new InvalidBatchOperationError(`Workflow rule scan chunk ${record.jobId} has invalid parent metadata`);
      }
      const parent = await this.deps.store.getBatchOperation(record.namespaceId, parentJobId);
      const parentScan = parent && workflowRuleScanRequest(parent.requestData);
      if (!parent || parent.state !== BatchOperationState.BATCH_OPERATION_STATE_RUNNING ||
        parentScan?.scanMode !== 'paged' || parentScan.scanId !== scan.scanId) {
        await this.deps.store.updateBatchOperation({
          ...record,
          state: BatchOperationState.BATCH_OPERATION_STATE_FAILED,
          closeTime: Date.now(),
          nextActionTime: null,
          reason: 'Workflow rule scan is no longer active',
        }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
        return;
      }
    }
    const executions = this.decodeBatchExecutions(record);
    const progress = scan.scanMode === 'paged'
      ? this.pagedWorkflowRuleScanProgress(record)
      : this.batchOperationProgress(record, executions.length);
    const effectiveRate = this.effectiveBatchOperationRPS(
      namespaceName,
      scan.maxOperationsPerSecond,
    );
    if (effectiveRate <= 0) {
      await this.deferBatchOperation(record);
      return;
    }
    if (scan.scanMode === 'paged') {
      await this.processWorkflowRuleScanPage(record, scan);
      return;
    }
    const concurrency = Math.max(1,
      this.deps.config.batcherConcurrencyForNamespace(namespaceName));
    await this.processBatchOperationTargets(record, progress, executions, effectiveRate, concurrency,
      target => this.applyWorkflowRuleScanTarget(record, scan, target));
  }

  private async processWorkflowRuleScanPage(record: BatchOperationRecord, scan: WorkflowRuleScanRequest): Promise<void> {
    const progress = this.pagedWorkflowRuleScanProgress(record);
    const currentChunkJobId = progress.workflowRuleScanCurrentChunkJobId;
    if (currentChunkJobId) {
      const currentChunk = await this.deps.store.getBatchOperation(record.namespaceId, currentChunkJobId);
      if (!currentChunk) throw new InvalidBatchOperationError(`Workflow rule scan chunk ${currentChunkJobId} was not found`);
      if (currentChunk.state === BatchOperationState.BATCH_OPERATION_STATE_RUNNING) {
        await this.deferBatchOperation(record);
        return;
      }
      if (currentChunk.state !== BatchOperationState.BATCH_OPERATION_STATE_COMPLETED) {
        await this.deps.store.updateBatchOperation({
          ...record,
          state: BatchOperationState.BATCH_OPERATION_STATE_FAILED,
          closeTime: Date.now(),
          nextActionTime: null,
          reason: currentChunk.reason || `Workflow rule scan chunk ${currentChunkJobId} failed`,
        }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
        return;
      }
      const chunkProgress = this.batchOperationProgress(currentChunk);
      progress.completeCount += chunkProgress.completeCount;
      progress.failureCount += chunkProgress.failureCount;
      progress.lastOperationStartTime = chunkProgress.lastOperationStartTime;
      delete progress.workflowRuleScanCurrentChunkJobId;
    }

    if (progress.workflowRuleScanFinished) {
      await this.deps.store.updateBatchOperation({
        ...record,
        progressData: Buffer.from(JSON.stringify(progress)),
        state: BatchOperationState.BATCH_OPERATION_STATE_COMPLETED,
        closeTime: Date.now(),
        nextActionTime: null,
      }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
      return;
    }

    const ruleRecord = await this.deps.store.getWorkflowRule(record.namespaceId, String(scan.ruleId ?? ''));
    if (!ruleRecord || ruleRecord.scanJobId !== record.jobId || workflowRuleRecordExpired(ruleRecord)) {
      progress.workflowRuleScanFinished = true;
      await this.deps.store.updateBatchOperation({
        ...record,
        progressData: Buffer.from(JSON.stringify(progress)),
        state: BatchOperationState.BATCH_OPERATION_STATE_COMPLETED,
        closeTime: Date.now(),
        nextActionTime: null,
      }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
      return;
    }

    const filter = {
      ...await this.deps.parseVisibilityQueryAsync(String(scan.query ?? ''), record.namespaceId),
      openOnly: true,
    };
    // The scan needs the matching set, not display order. Ignore mutable ORDER BY keys so they cannot move
    // workflows across the keyset cursor while targets are collected.
    delete filter.orderBy;
    const page = await this.deps.store.listWorkflowsPage(
      record.namespaceId, filter, workflowRuleScanChunkSize, progress.workflowRuleScanCursor,
    );
    if (page.records.length !== page.cursors.length) {
      throw new Error('Workflow visibility page returned a mismatched record and cursor count');
    }
    if (page.records.length === 0) {
      progress.workflowRuleScanFinished = true;
      await this.deps.store.updateBatchOperation({
        ...record,
        progressData: Buffer.from(JSON.stringify(progress)),
        state: BatchOperationState.BATCH_OPERATION_STATE_COMPLETED,
        closeTime: Date.now(),
        nextActionTime: null,
      }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
      return;
    }
    const cursorAfter = page.cursors.at(-1);
    if (!cursorAfter) throw new Error('Workflow visibility page returned no cursor for its last record');
    const chunkIndex = progress.workflowRuleScanNextChunkIndex ?? 0;
    if (!Number.isSafeInteger(chunkIndex) || chunkIndex < 0 || chunkIndex >= Number.MAX_SAFE_INTEGER) {
      throw new InvalidBatchOperationError(`Workflow rule scan ${record.jobId} exceeded the supported chunk count`);
    }
    const scanId = String(scan.scanId ?? '');
    if (!scanId) throw new InvalidBatchOperationError(`Workflow rule scan ${record.jobId} has no scan identifier`);
    const chunkJobId = workflowRuleScanChunkJobId(record.jobId, scanId, chunkIndex);
    const chunkRequest: { workflowRuleScan: WorkflowRuleScanRequest } = {
      workflowRuleScan: {
        ruleId: String(scan.ruleId ?? ''),
        identity: String(scan.identity ?? ''),
        query: String(scan.query ?? ''),
        maxOperationsPerSecond: Number(scan.maxOperationsPerSecond ?? 0),
        scanMode: 'chunk',
        scanId,
        parentJobId: record.jobId,
        chunkIndex,
        cursorAfter,
      },
    };
    const now = Date.now();
    const child: BatchOperationRecord = {
      namespaceId: record.namespaceId,
      jobId: chunkJobId,
      requestData: Buffer.from(JSON.stringify(chunkRequest)),
      executionsData: Buffer.from(JSON.stringify(page.records.map(workflow => ({
        type: ExecutionType.EXECUTION_TYPE_WORKFLOW,
        businessId: workflow.workflowId,
        runId: workflow.runId,
      } satisfies BatchExecutionTarget)))),
      progressData: Buffer.from(JSON.stringify({
        cursor: 0,
        completeCount: 0,
        failureCount: 0,
        inFlightIndexes: [],
        retryIndexes: [],
        lastOperationStartTime: progress.lastOperationStartTime,
      } satisfies BatchOperationProgress)),
      operationType: BatchOperationType.BATCH_OPERATION_TYPE_UNSPECIFIED,
      state: BatchOperationState.BATCH_OPERATION_STATE_RUNNING,
      startTime: now,
      closeTime: null,
      nextActionTime: now,
      reason: '',
    };
    const created = await this.deps.store.createBatchOperation(child);
    if (created === 'max-concurrent') {
      throw batchOperationResourceExhausted('Max concurrent batch operations is reached',
        temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT);
    }
    let committedCursor = cursorAfter;
    if (created === 'already-exists') {
      const existing = await this.deps.store.getBatchOperation(record.namespaceId, chunkJobId);
      const existingScan = existing && workflowRuleScanRequest(existing.requestData);
      if (!existing || existingScan?.scanMode !== 'chunk' || existingScan.parentJobId !== record.jobId ||
        existingScan.scanId !== scanId ||
        existingScan.chunkIndex !== chunkIndex) {
        throw new InvalidBatchOperationError(`Workflow rule scan chunk ${chunkJobId} conflicts with an existing batch operation`);
      }
      const existingCursor = workflowListCursorFromUnknown(existingScan.cursorAfter);
      if (!existingCursor) throw new InvalidBatchOperationError(`Workflow rule scan chunk ${chunkJobId} has invalid cursor metadata`);
      committedCursor = existingCursor;
    }
    progress.workflowRuleScanCursor = committedCursor;
    progress.workflowRuleScanNextChunkIndex = chunkIndex + 1;
    progress.workflowRuleScanCurrentChunkJobId = chunkJobId;
    if (page.records.length < workflowRuleScanChunkSize) progress.workflowRuleScanFinished = true;
    const updated = await this.deps.store.updateBatchOperation({
      ...record,
      progressData: Buffer.from(JSON.stringify(progress)),
      nextActionTime: Date.now() + 1_000,
    }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
    if (!updated) throw new Error(`Workflow rule scan ${record.jobId} stopped while creating a chunk`);
  }

  private async applyWorkflowRuleScanTarget(
    record: BatchOperationRecord,
    scan: WorkflowRuleScanRequest,
    target: BatchExecutionTarget,
  ): Promise<void> {
    const workflow = await this.deps.store.getWorkflow({
      namespaceId: record.namespaceId,
      workflowId: target.businessId,
      runId: target.runId,
    });
    const ruleRecord = await this.deps.store.getWorkflowRule(record.namespaceId, String(scan.ruleId ?? ''));
    if (workflow && isOpenWorkflow(workflow.status) && ruleRecord) {
      const scanJobId = scan.scanMode === 'chunk' ? String(scan.parentJobId ?? '') : record.jobId;
      if (ruleRecord.scanJobId !== scanJobId) return;
      const rule = decodeMessage<Temporal.api.rules.v1.IWorkflowRule>(temporal.api.rules.v1.WorkflowRule, ruleRecord.ruleData);
      const spec = rule.spec;
      if (spec && !workflowRuleSpecExpired(spec) && Array.isArray(spec.actions) &&
        spec.actions.some(action => action.activityPause)) {
        if (scan.scanMode === 'chunk') {
          const parentJobId = String(scan.parentJobId ?? '');
          const parent = parentJobId
            ? await this.deps.store.getBatchOperation(record.namespaceId, parentJobId)
            : undefined;
          const parentScan = parent && workflowRuleScanRequest(parent.requestData);
          if (!parent || parent.state !== BatchOperationState.BATCH_OPERATION_STATE_RUNNING ||
            parentScan?.scanMode !== 'paged' || parentScan.scanId !== scan.scanId ||
            this.pagedWorkflowRuleScanProgress(parent).workflowRuleScanCurrentChunkJobId !== record.jobId) {
            throw new WorkflowRuleScanParentInactiveError('Workflow rule scan is no longer active');
          }
        }
        await this.deps.runWorkflowOperation('triggerWorkflowRule', {
          namespace: record.namespaceId,
          execution: { workflowId: target.businessId, runId: target.runId },
          id: ruleRecord.ruleId,
          identity: String(scan.identity ?? rule.createdByIdentity ?? ''),
          workflowRuleScanJobId: scanJobId,
        });
      }
    }
  }

  private async processBatchOperationTargets(
    record: BatchOperationRecord,
    progress: BatchOperationProgress,
    executions: BatchExecutionTarget[],
    effectiveRate: number,
    concurrency: number,
    apply: (target: BatchExecutionTarget, index: number) => Promise<void>,
  ): Promise<void> {
    if (progress.cursor > executions.length || progress.completeCount + progress.failureCount > executions.length ||
      [...progress.inFlightIndexes, ...progress.retryIndexes].some(index => index >= executions.length || index >= progress.cursor)) {
      throw new InvalidBatchOperationError(`Batch operation ${record.jobId} progress is outside its execution list`);
    }
    const retryIndexes = new Set(progress.retryIndexes);
    const inFlightIndexes = new Set(progress.inFlightIndexes);
    const pendingIndexes = [...new Set([...retryIndexes, ...inFlightIndexes])];
    const selectedIndexes = pendingIndexes.slice(0, concurrency);
    for (const index of selectedIndexes) {
      retryIndexes.delete(index);
      inFlightIndexes.add(index);
    }
    while (inFlightIndexes.size < concurrency && progress.cursor < executions.length) {
      const index = progress.cursor++;
      inFlightIndexes.add(index);
      selectedIndexes.push(index);
    }
    progress.retryIndexes = [...retryIndexes];
    progress.inFlightIndexes = [...inFlightIndexes];

    let claimedUntil = Infinity;
    let writeTail: Promise<void> = Promise.resolve();
    let stopped = false;
    // Every snapshot holds the whole progress, so a later write also covers one that failed.
    const persistProgress = (): Promise<void> => {
      const snapshot = {
        ...record,
        progressData: Buffer.from(JSON.stringify(progress)),
        nextActionTime: Date.now() + 30_000,
      };
      const write = writeTail.then(async () => {
        // Once the claim has expired another pass may own the job, and its progress must not be overwritten.
        stopped ||= Date.now() >= claimedUntil || !await this.deps.store.updateBatchOperation(
          snapshot, BatchOperationState.BATCH_OPERATION_STATE_RUNNING,
        );
        if (stopped) throw new Error(`Batch operation ${record.jobId} stopped while processing`);
        claimedUntil = snapshot.nextActionTime;
      });
      writeTail = write.catch(() => undefined);
      return write;
    };

    if (selectedIndexes.length > 0) await persistProgress();
    const renewLease = selectedIndexes.length > 0
      ? setInterval(() => { void persistProgress().catch(() => undefined); }, 10_000)
      : undefined;
    renewLease?.unref();

    let startGate: Promise<void> = Promise.resolve();
    const reserveStart = (): Promise<void> => {
      const scheduled = startGate.then(async () => {
        const intervalMs = Math.max(1, Math.ceil(1000 / effectiveRate));
        const nextStartAt = progress.lastOperationStartTime + intervalMs;
        const delayMs = nextStartAt - Date.now();
        if (delayMs > 0 && !stopped) await new Promise<void>(resolve => setTimeout(resolve, delayMs));
        progress.lastOperationStartTime = Date.now();
        await persistProgress();
      });
      startGate = scheduled.catch(() => undefined);
      return scheduled;
    };

    try {
      // A target whose start could not be recorded stays in flight for the next pass.
      await Promise.allSettled(selectedIndexes.map(async index => {
        await reserveStart();
        try {
          await apply(executions[index]!, index);
          progress.completeCount++;
        } catch (error) {
          if (error instanceof WorkflowRuleScanParentInactiveError || this.isRetryableOwnerRoutingFailure(error)) {
            retryIndexes.add(index);
          }
          else progress.failureCount++;
        }
        inFlightIndexes.delete(index);
        progress.inFlightIndexes = [...inFlightIndexes];
        progress.retryIndexes = [...retryIndexes];
        await persistProgress();
      }));
    } finally {
      if (renewLease) clearInterval(renewLease);
    }
    await writeTail;
    if (stopped) return;

    const complete = progress.cursor >= executions.length &&
      inFlightIndexes.size === 0 && retryIndexes.size === 0;
    const now = Date.now();
    const nextStartAt = progress.lastOperationStartTime + Math.max(1, Math.ceil(1000 / effectiveRate));
    const nextActionTime = complete ? null
      : retryIndexes.size > 0 ? now + 1_000
        : Math.max(now, nextStartAt);
    await this.deps.store.updateBatchOperation({
      ...record,
      progressData: Buffer.from(JSON.stringify(progress)),
      state: complete ? BatchOperationState.BATCH_OPERATION_STATE_COMPLETED : BatchOperationState.BATCH_OPERATION_STATE_RUNNING,
      closeTime: complete ? now : null,
      nextActionTime,
    }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
  }

  private effectiveBatchOperationRPS(namespaceName: string, requestedRate: unknown): number {
    const configuredRate = this.deps.config.batcherRPSForNamespace(namespaceName);
    const requested = Number(requestedRate ?? 0);
    return requested > 0 ? Math.min(requested, configuredRate) : configuredRate;
  }

  private isRetryableOwnerRoutingFailure(error: unknown): boolean {
    if (error instanceof HistoryShardOwnershipLostError) return true;
    return Boolean(error && typeof error === 'object' && 'code' in error &&
      Number((error as { code?: unknown }).code) === status.UNAVAILABLE);
  }

  private async deferBatchOperation(record: BatchOperationRecord): Promise<void> {
    await this.deps.store.updateBatchOperation({
      ...record,
      nextActionTime: Date.now() + 1_000,
    }, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
  }

  private async applyBatchOperation(
    batch: BatchOperationRecord,
    request: BatchRequest,
    target: BatchExecutionTarget,
    index: number,
  ): Promise<void> {
    const namespaceId = target.namespaceId ?? batch.namespaceId;
    const namespace = await this.deps.store.getNamespaceById(namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, 'Batch operation namespace was not found');
    const operationId = `${batch.jobId}/${index}`;
    const operationName = this.batchOperationName(request);
    const action = this.batchOperationAction(request, operationName);
    const identity = String(action.identity ?? 'batch-operation');
    if (operationName === 'refreshTasksOperation') {
      if (target.type !== ExecutionType.EXECUTION_TYPE_WORKFLOW || !target.runId) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Task refresh requires a workflow execution target');
      }
      await this.deps.refreshWorkflowTasksFromProcessor({
        namespaceId,
        workflowId: target.businessId,
        runId: target.runId,
      });
      return;
    }
    if (target.type === ExecutionType.EXECUTION_TYPE_NEXUS_OPERATION) {
      if (!target.runId) throw new RpcError(status.NOT_FOUND, `Nexus operation ${target.businessId} was not found when the batch started`);
      const nexusRequest = {
        namespace: namespace.name,
        operationId: target.businessId,
        runId: target.runId,
        identity,
        requestId: operationId,
      };
      if (operationName === 'cancelNexusOperationsOperation') {
        await this.deps.runWorkflowOperation('requestCancelNexusOperationExecution',
          { ...nexusRequest, reason: String(action.reason ?? '') });
      } else if (operationName === 'terminateNexusOperationsOperation') {
        await this.deps.runWorkflowOperation('terminateNexusOperationExecution',
          { ...nexusRequest, reason: String(action.reason ?? '') });
      } else if (operationName === 'deleteNexusOperationsOperation') {
        try {
          await this.deps.runWorkflowOperation('deleteNexusOperationExecution',
            { namespace: nexusRequest.namespace, operationId: nexusRequest.operationId, runId: nexusRequest.runId });
        } catch (error) {
          if (!(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
        }
      } else {
        throw new RpcError(status.INVALID_ARGUMENT, 'Nexus operation target type is not supported for this batch action');
      }
      return;
    }
    if (target.type === ExecutionType.EXECUTION_TYPE_ACTIVITY) {
      if (!target.runId) throw new RpcError(status.NOT_FOUND, `Activity ${target.businessId} was not found when the batch started`);
      const activityRequest = {
        namespace: namespace.name,
        activityId: target.businessId,
        runId: target.runId,
        identity,
        requestId: operationId,
      };
      if (operationName === 'unpauseActivitiesOperation') {
        // UnpauseActivityExecutionRequest has no reset fields, so a batch's resetAttempts and resetHeartbeat apply
        // only to Workflow activities (UnpauseActivityRequest), not to standalone ones.
        await this.deps.runWorkflowOperation('unpauseActivityExecution', {
          ...activityRequest,
          reason: request.reason ?? '',
          jitter: action.jitter,
        });
      } else if (operationName === 'resetActivitiesOperation') {
        await this.deps.runWorkflowOperation('resetActivityExecution', {
          ...activityRequest,
          resetHeartbeat: action.resetHeartbeat,
          keepPaused: action.keepPaused,
          jitter: action.jitter,
          restoreOriginalOptions: action.restoreOriginalOptions,
        });
      } else if (operationName === 'updateActivityOptionsOperation') {
        await this.deps.runWorkflowOperation('updateActivityExecutionOptions', {
          ...activityRequest,
          activityOptions: action.activityOptions,
          updateMask: action.updateMask,
          restoreOriginal: action.restoreOriginal,
        });
      } else if (operationName === 'cancelActivitiesOperation') {
        await this.deps.runWorkflowOperation('requestCancelActivityExecution',
          { ...activityRequest, reason: action.reason ?? request.reason ?? '' });
      } else if (operationName === 'terminateActivitiesOperation') {
        await this.deps.runWorkflowOperation('terminateActivityExecution',
          { ...activityRequest, reason: action.reason ?? request.reason ?? '' });
      } else if (operationName === 'deleteActivitiesOperation') {
        try {
          await this.deps.runWorkflowOperation('deleteActivityExecution',
            { namespace: activityRequest.namespace, activityId: activityRequest.activityId, runId: activityRequest.runId });
        } catch (error) {
          if (!(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
        }
      } else {
        throw new RpcError(status.UNIMPLEMENTED, `Batch operation ${operationName} is not available`);
      }
      return;
    }
    if (target.type !== ExecutionType.EXECUTION_TYPE_WORKFLOW) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Batch operation target type is not supported');
    }
    if (!target.runId) throw new RpcError(status.NOT_FOUND, `Workflow ${target.businessId} was not found when the batch started`);
    const execution = { workflowId: target.businessId, runId: target.runId };
    // As in Temporal's batcher, NotFound (the run already closed or was deleted) is not a failure.
    if (operationName === 'terminationOperation') {
      try {
        await this.deps.runWorkflowOperation('terminateWorkflowExecution', {
          namespace: namespace.name, workflowExecution: execution, reason: request.reason ?? '',
          details: action.details, identity,
        });
      } catch (error) {
        if (!(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
      }
    } else if (operationName === 'signalOperation') {
      try {
        await this.deps.runWorkflowOperation('signalWorkflowExecution', {
          namespace: namespace.name, workflowExecution: execution, signalName: action.signal, input: action.input,
          header: action.header, identity, requestId: operationId,
        });
      } catch (error) {
        if (!(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
      }
    } else if (operationName === 'cancellationOperation') {
      await this.deps.runWorkflowOperation('requestCancelWorkflowExecution', {
        namespace: namespace.name, workflowExecution: execution, identity,
        reason: action.reason ?? request.reason ?? '', requestId: operationId,
      });
    } else if (operationName === 'deletionOperation') {
      try {
        await this.deps.runWorkflowOperation('deleteWorkflowExecution',
          { namespace: namespace.name, workflowExecution: execution });
      } catch (error) {
        if (!(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
      }
    } else if (operationName === 'resetOperation') {
      const hasOptions = action.options != null;
      const options: Temporal.api.common.v1.IResetOptions = action.options ?? {};
      let resetRunId = target.runId;
      let workflowTaskFinishEventId: number | undefined;
      const resetTarget = hasOptions ? this.batchResetTarget(options) : undefined;
      if (hasOptions && resetTarget === 'workflowTaskId') {
        workflowTaskFinishEventId = Number(options.workflowTaskId);
      } else if (hasOptions && resetTarget === 'buildId') {
        const buildId = required(options.buildId, 'resetOperation.options.buildId');
        const match = await this.firstWorkflowTaskForBuildId(
          batch.namespaceId, target.businessId, target.runId, buildId, Boolean(options.currentRunOnly),
        );
        if (!match) return;
        resetRunId = match.runId;
        workflowTaskFinishEventId = match.eventId;
      } else {
        let taskTarget = resetTarget;
        if (!hasOptions) {
          const resetType = Number(action.resetType ?? temporal.api.enums.v1.ResetType.RESET_TYPE_UNSPECIFIED);
          taskTarget = resetType === temporal.api.enums.v1.ResetType.RESET_TYPE_FIRST_WORKFLOW_TASK
            ? 'firstWorkflowTask'
            : resetType === temporal.api.enums.v1.ResetType.RESET_TYPE_LAST_WORKFLOW_TASK
              ? 'lastWorkflowTask' : undefined;
          if (!taskTarget) throw new RpcError(status.INVALID_ARGUMENT, `unknown batch reset type ${resetType}`);
        }
        if (taskTarget !== 'firstWorkflowTask' && taskTarget !== 'lastWorkflowTask') {
          throw new RpcError(status.INVALID_ARGUMENT, 'batch reset missing target');
        }
        workflowTaskFinishEventId = await this.batchResetWorkflowTaskEventId(
          batch.namespaceId, target.businessId, target.runId, taskTarget,
        );
      }
      await this.deps.runWorkflowOperation('resetWorkflowExecution', {
        namespace: namespace.name,
        workflowExecution: { workflowId: target.businessId, runId: resetRunId },
        workflowTaskFinishEventId,
        resetReapplyType: hasOptions ? options.resetReapplyType ?? 0 : action.resetReapplyType ?? 0,
        resetReapplyExcludeTypes: hasOptions ? options.resetReapplyExcludeTypes ?? [] : [],
        postResetOperations: action.postResetOperations ?? [],
        reason: request.reason ?? '',
        requestId: operationId,
      });
    } else if (operationName === 'updateWorkflowOptionsOperation') {
      await this.deps.runWorkflowOperation('updateWorkflowExecutionOptions', {
        namespace: namespace.name,
        workflowExecution: execution,
        workflowExecutionOptions: action.workflowExecutionOptions,
        updateMask: action.updateMask,
        identity,
      });
    } else if (operationName === 'unpauseActivitiesOperation') {
      const activitySelector = String(action.activity ?? '');
      const selector = activitySelector === 'type'
        ? { type: required(action.type, 'unpauseActivitiesOperation.type') }
        : activitySelector === 'matchAll' && Boolean(action.matchAll)
          ? { unpauseAll: true }
          : undefined;
      if (!selector) throw new RpcError(status.INVALID_ARGUMENT, 'unpauseActivitiesOperation requires an activity type or matchAll selector');
      await this.deps.runWorkflowOperation('unpauseActivity', {
        namespace: namespace.name,
        execution,
        ...selector,
        identity,
        requestId: operationId,
        resetAttempts: action.resetAttempts,
        resetHeartbeat: action.resetHeartbeat,
        jitter: action.jitter,
      });
    } else if (operationName === 'resetActivitiesOperation') {
      const activitySelector = String(action.activity ?? '');
      const selector = activitySelector === 'type'
        ? { type: required(action.type, 'resetActivitiesOperation.type') }
        : activitySelector === 'matchAll' && Boolean(action.matchAll)
          ? { matchAll: true }
          : undefined;
      if (!selector) throw new RpcError(status.INVALID_ARGUMENT, 'resetActivitiesOperation requires an activity type or matchAll selector');
      await this.deps.runWorkflowOperation('resetActivity', {
        namespace: namespace.name,
        execution,
        ...selector,
        identity,
        requestId: operationId,
        resetHeartbeat: action.resetHeartbeat,
        jitter: action.jitter,
        keepPaused: action.keepPaused,
        restoreOriginalOptions: action.restoreOriginalOptions,
      });
    } else if (operationName === 'updateActivityOptionsOperation') {
      const activitySelector = String(action.activity ?? '');
      const selector = activitySelector === 'type'
        ? { type: required(action.type, 'updateActivityOptionsOperation.type') }
        : activitySelector === 'matchAll' && Boolean(action.matchAll)
          ? { matchAll: true }
          : undefined;
      if (!selector) throw new RpcError(status.INVALID_ARGUMENT, 'updateActivityOptionsOperation requires an activity type or matchAll selector');
      await this.deps.runWorkflowOperation('updateActivityOptions', {
        namespace: namespace.name,
        execution,
        ...selector,
        identity,
        requestId: operationId,
        activityOptions: action.activityOptions,
        updateMask: action.updateMask,
        restoreOriginal: action.restoreOriginal,
      });
    } else {
      throw new RpcError(status.UNIMPLEMENTED, `Batch operation ${operationName} is not available`);
    }
  }
}
