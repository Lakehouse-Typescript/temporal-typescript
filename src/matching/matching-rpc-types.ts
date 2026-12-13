/**
 * Message types of the internal `temporal.server.api.matchingservice.v1.MatchingService`, whose protobuf
 * definitions live in `src/transport/proto-service.ts`. Every field is optional and nullable because a
 * protobufjs-decoded message and a request built in process may each omit any of them; int64 fields are
 * `Long` after decoding and plain numbers or strings when built in process.
 */
import type { temporal as TemporalProto } from '@temporalio/proto';
import type { Int64Like, OutgoingRequest, ProtoMessage } from '../transport/proto-types.js';

export type WorkflowTaskPollRequest = OutgoingRequest<TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueRequest>;
export type ActivityTaskPollRequest = OutgoingRequest<TemporalProto.api.workflowservice.v1.IPollActivityTaskQueueRequest>;
export type NexusTaskPollRequest = OutgoingRequest<TemporalProto.api.workflowservice.v1.IPollNexusTaskQueueRequest>;

/**
 * The fields Matching reads from a frontend poll request of any kind. All three kinds share these fields,
 * except `sessionOptions` (workflow and activity polls only) and `taskQueueMetadata` (activity polls only).
 */
export type TaskPollRequest = Pick<NexusTaskPollRequest,
  | 'namespace'
  | 'taskQueue'
  | 'pollerGroupId'
  | 'identity'
  | 'workerInstanceKey'
  | 'workerVersionCapabilities'
  | 'deploymentOptions'
  | 'pollerPoolInfo'>
  & Pick<WorkflowTaskPollRequest, 'sessionOptions'>
  & Pick<ActivityTaskPollRequest, 'taskQueueMetadata'>;

type TaskQueueMessage = TemporalProto.api.taskqueue.v1.ITaskQueue;
type WorkflowExecutionMessage = TemporalProto.api.common.v1.IWorkflowExecution;
type ResolvedPrincipalMessage = TemporalProto.api.common.v1.IResolvedPrincipal;

/** A Nexus header map. In-process callers may still pass it JSON-encoded; Matching normalizes both forms. */
export type NexusHeaderInput = { [name: string]: string } | string | null;

type NexusStartOperationRequest = TemporalProto.api.nexus.v1.IStartOperationRequest;

/** The `temporal.api.nexus.v1.Request` a Nexus dispatch carries, with header maps in either accepted form. */
export type NexusDispatchRequest = Omit<TemporalProto.api.nexus.v1.IRequest, 'header' | 'startOperation'> & {
  header?: NexusHeaderInput;
  startOperation?: (Omit<NexusStartOperationRequest, 'callbackHeader'> & {
    callbackHeader?: NexusHeaderInput;
  }) | null;
};

export type NexusRequest = TemporalProto.api.nexus.v1.IRequest;

/** A frontend poll response (`PollWorkflowTaskQueueResponse` and so on) as `matching-protocol.ts` builds it. */
export type FrontendPollResponse = Record<string, unknown>;
export type NexusResponse = TemporalProto.api.nexus.v1.IResponse;

export interface PollConditions {
  minPriority?: number | null;
  noWait?: boolean | null;
}

interface MatchingPollFields {
  namespaceId?: string | null;
  pollerId?: string | null;
  forwardedSource?: string | null;
  conditions?: PollConditions | null;
  partitionId?: number | null;
  partitionIdSet?: boolean | null;
}

export interface MatchingPollWorkflowTaskQueueRequest extends MatchingPollFields {
  pollRequest?: WorkflowTaskPollRequest | null;
}

export interface MatchingPollActivityTaskQueueRequest extends MatchingPollFields {
  pollRequest?: ActivityTaskPollRequest | null;
  resolvedPrincipal?: ResolvedPrincipalMessage | null;
}

export interface MatchingPollNexusTaskQueueRequest extends MatchingPollFields {
  request?: NexusTaskPollRequest | null;
}

/** Any of the three poll requests: workflow and activity polls carry `pollRequest`, Nexus polls `request`. */
export interface MatchingPollRequest extends MatchingPollFields {
  pollRequest?: TaskPollRequest | null;
  request?: TaskPollRequest | null;
  resolvedPrincipal?: ResolvedPrincipalMessage | null;
}

type PollerGroupFields = 'pollerGroupId' | 'pollerGroupInfos' | 'pollerGroupsInfo';

export interface MatchingPollWorkflowTaskQueueResponse extends Omit<
  ProtoMessage<TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueResponse>, PollerGroupFields> {
  nextEventId?: Int64Like | null;
  stickyExecutionEnabled?: boolean | null;
  branchToken?: Uint8Array | null;
  /** A `History` message after a gRPC hop; in-process responses carry encoded events. */
  rawHistory?: TemporalProto.api.history.v1.IHistory | Uint8Array[] | null;
}

export type MatchingPollActivityTaskQueueResponse = Omit<
  ProtoMessage<TemporalProto.api.workflowservice.v1.IPollActivityTaskQueueResponse>, 'pollerGroupInfos' | 'pollerGroupsInfo'>;

export type NexusTaskPollResponse = ProtoMessage<TemporalProto.api.workflowservice.v1.IPollNexusTaskQueueResponse>;

export interface MatchingPollNexusTaskQueueResponse {
  response?: NexusTaskPollResponse | null;
}

export type MatchingPollResponse =
  | MatchingPollWorkflowTaskQueueResponse
  | MatchingPollActivityTaskQueueResponse
  | MatchingPollNexusTaskQueueResponse;

export interface DispatchWorkerCommandRequest {
  namespaceId?: string | null;
  taskQueue?: TaskQueueMessage | null;
  dispatchId?: string | null;
  request?: NexusRequest | null;
  timeoutMs?: number | null;
}

export interface DispatchWorkerCommandResponse {
  responsePayload?: Uint8Array | null;
  failureJson?: string | null;
  timedOut?: boolean | null;
}

export interface RespondWorkerCommandRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  dispatchId?: string | null;
  responsePayload?: Uint8Array | null;
  failureJson?: string | null;
}

export interface DispatchNexusTaskRequest {
  namespaceId?: string | null;
  taskQueue?: TaskQueueMessage | null;
  dispatchId?: string | null;
  request?: NexusDispatchRequest | null;
  timeoutMs?: number | null;
  operationTimeoutMs?: number | null;
}

export interface DispatchNexusTaskResponse {
  response?: NexusResponse | null;
  failureJson?: string | null;
  timedOut?: boolean | null;
}

export interface RespondNexusTaskDispatchRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  dispatchId?: string | null;
  response?: NexusResponse | null;
  failureJson?: string | null;
}

export interface CancelOutstandingPollRequest {
  namespaceId?: string | null;
  taskQueueType?: number | null;
  taskQueue?: TaskQueueMessage | null;
  pollerId?: string | null;
  rememberForPendingPoll?: boolean | null;
}

export interface CancelOutstandingWorkerPollsRequest {
  namespaceId?: string | null;
  taskQueue?: TaskQueueMessage | null;
  taskQueueType?: number | null;
  workerInstanceKey?: string | null;
  workerIdentity?: string | null;
}

export interface CancelOutstandingWorkerPollsResponse {
  cancelledCount?: number | null;
}

export interface SyncTaskQueueTaskRequest {
  /** A JSON-encoded `MatchingTaskSnapshot`; in-process callers may pass it base64-encoded. */
  payload?: Uint8Array | string | null;
}

export interface AddSpeculativeWorkflowTaskRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  workflowExecution?: WorkflowExecutionMessage | null;
  createdAt?: Int64Like | null;
  attempt?: number | null;
}

export interface GetTaskQueueTasksRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
  subqueue?: number | null;
  inclusiveMinPass?: Int64Like | null;
  inclusiveMinTaskId?: Int64Like | null;
  exclusiveMaxTaskId?: Int64Like | null;
  afterTaskPass?: Int64Like | null;
  afterTaskId?: Int64Like | null;
  limit?: number | null;
}

export interface GetTaskQueueTasksResponse {
  tasksJson?: string | null;
}

export interface GetTaskQueuePartitionOwnersRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
}

export interface GetTaskQueuePartitionOwnersResponse {
  ownersJson?: string | null;
  partitionCount?: number | null;
}

export interface GetTaskQueuePartitionDiagnosticsRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
  partitionId?: number | null;
  workerCommands?: boolean | null;
}

export interface GetTaskQueuePartitionDiagnosticsResponse {
  approximateBacklogCount?: Int64Like | null;
  approximateBacklogAgeMs?: Int64Like | null;
  pollersJson?: string | null;
  tasksAddRate?: number | null;
  tasksDispatchRate?: number | null;
}

export interface GetTaskQueueUserDataRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  lastKnownUserDataVersion?: Int64Like | null;
  waitNewData?: boolean | null;
  taskQueueType?: number | null;
  onlyIfLoaded?: boolean | null;
  lastKnownEphemeralDataVersion?: Int64Like | null;
}

export interface GetTaskQueueUserDataResponse {
  userData?: Uint8Array | null;
  ephemeralData?: Uint8Array | null;
}

export interface ApplyTaskQueueUserDataReplicationEventRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  userData?: Uint8Array | null;
}

export interface DeleteNamespaceUserDataRequest {
  namespaceId?: string | null;
}

export interface SyncTaskQueueVersioningProjectionRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  sourceRevision?: Int64Like | null;
  payloadJson?: string | null;
}

export interface SyncWorkerDeploymentTaskQueueDataRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
  deploymentName?: string | null;
  routingConfigBase64?: string | null;
  upsertBuildIds?: string[] | null;
  forgetBuildIds?: string[] | null;
  removeDeployment?: boolean | null;
}

/** A response message without fields. */
export type EmptyMessage = Record<string, never>;

interface Method<Request, Response> {
  request: Request;
  response: Response;
}

/** Request and response message of every MatchingService method, keyed by the camel-cased method name. */
export interface MatchingRpcMethods {
  pollWorkflowTaskQueue: Method<MatchingPollWorkflowTaskQueueRequest, MatchingPollWorkflowTaskQueueResponse>;
  pollActivityTaskQueue: Method<MatchingPollActivityTaskQueueRequest, MatchingPollActivityTaskQueueResponse>;
  pollNexusTaskQueue: Method<MatchingPollNexusTaskQueueRequest, MatchingPollNexusTaskQueueResponse>;
  dispatchWorkerCommand: Method<DispatchWorkerCommandRequest, DispatchWorkerCommandResponse>;
  respondWorkerCommand: Method<RespondWorkerCommandRequest, EmptyMessage>;
  dispatchNexusTask: Method<DispatchNexusTaskRequest, DispatchNexusTaskResponse>;
  respondNexusTaskDispatch: Method<RespondNexusTaskDispatchRequest, EmptyMessage>;
  cancelOutstandingPoll: Method<CancelOutstandingPollRequest, EmptyMessage>;
  cancelOutstandingWorkerPolls: Method<CancelOutstandingWorkerPollsRequest, CancelOutstandingWorkerPollsResponse>;
  syncTaskQueueTask: Method<SyncTaskQueueTaskRequest, EmptyMessage>;
  addSpeculativeWorkflowTask: Method<AddSpeculativeWorkflowTaskRequest, EmptyMessage>;
  getTaskQueueTasks: Method<GetTaskQueueTasksRequest, GetTaskQueueTasksResponse>;
  getTaskQueuePartitionOwners: Method<GetTaskQueuePartitionOwnersRequest, GetTaskQueuePartitionOwnersResponse>;
  getTaskQueuePartitionDiagnostics: Method<GetTaskQueuePartitionDiagnosticsRequest, GetTaskQueuePartitionDiagnosticsResponse>;
  getTaskQueueUserData: Method<GetTaskQueueUserDataRequest, GetTaskQueueUserDataResponse>;
  applyTaskQueueUserDataReplicationEvent: Method<ApplyTaskQueueUserDataReplicationEventRequest, EmptyMessage>;
  deleteNamespaceUserData: Method<DeleteNamespaceUserDataRequest, EmptyMessage>;
  syncTaskQueueVersioningProjection: Method<SyncTaskQueueVersioningProjectionRequest, EmptyMessage>;
  syncWorkerDeploymentTaskQueueData: Method<SyncWorkerDeploymentTaskQueueDataRequest, EmptyMessage>;
}

export type MatchingRpcMethodName = keyof MatchingRpcMethods;
export type MatchingRpcRequest<M extends MatchingRpcMethodName> = MatchingRpcMethods[M]['request'];
export type MatchingRpcResponse<M extends MatchingRpcMethodName> = MatchingRpcMethods[M]['response'];
export type MatchingPollMethodName = 'pollWorkflowTaskQueue' | 'pollActivityTaskQueue' | 'pollNexusTaskQueue';

/** A Nexus header map from either accepted form; throws a TypeError when it is malformed. */
export function nexusHeaderMap(value: unknown, label: string): Record<string, string> {
  if (value === undefined || value === null) return {};
  let parsed: unknown = value;
  if (typeof value === 'string') {
    try {
      parsed = JSON.parse(value) as unknown;
    } catch {
      throw new TypeError(`${label} is not valid JSON`);
    }
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new TypeError(`${label} must be an object`);
  return Object.fromEntries(Object.entries(parsed).map(([name, headerValue]) => [name, String(headerValue)]));
}

/**
 * Returns a Nexus dispatch request with `header` and `startOperation.callbackHeader` as the string maps the
 * protobuf declares. protobufjs encodes a JSON string given for a map field as a map of its characters, so a
 * JSON-encoded header must be converted before the request is sent over gRPC. Throws a TypeError when either
 * header is malformed.
 */
export function normalizeNexusDispatchRequest(request: NexusDispatchRequest): NexusRequest {
  const header = nexusHeaderMap(request.header, 'header');
  const { startOperation, ...rest } = request;
  const normalized: NexusRequest = { ...rest, header };
  if (startOperation === null) {
    normalized.startOperation = null;
  } else if (startOperation !== undefined) {
    const { callbackHeader, ...startFields } = startOperation;
    normalized.startOperation = {
      ...startFields,
      ...(callbackHeader === undefined || callbackHeader === null
        ? {}
        : { callbackHeader: nexusHeaderMap(callbackHeader, 'startOperation.callbackHeader') }),
    };
  }
  return normalized;
}
