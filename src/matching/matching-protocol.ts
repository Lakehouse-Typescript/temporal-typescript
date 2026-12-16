import type { temporal as TemporalProto } from '@temporalio/proto';
import type { LeasedTask } from '../domain.js';
import type { OutgoingRequest, ProtoMessage } from '../transport/proto-types.js';

/**
 * A workflow task poll response from History or Matching. int64 fields are `Long` once decoded and plain
 * numbers when built in process; `rawHistory` is a `History` message after a gRPC hop.
 */
type WorkflowTaskResponse = ProtoMessage<TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueResponse> & {
  rawHistory?: Uint8Array[] | TemporalProto.api.history.v1.IHistory | null;
  nextEventId?: unknown;
  stickyExecutionEnabled?: boolean | null;
};
type ActivityTaskResponse = ProtoMessage<TemporalProto.api.workflowservice.v1.IPollActivityTaskQueueResponse> & {
  scheduledEventId?: unknown;
};
type NexusTaskResponse = ProtoMessage<TemporalProto.api.workflowservice.v1.IPollNexusTaskQueueResponse>;
type RpcResponse = Record<string, unknown>;

export function toMatchingWorkflowTaskQueueResponse(response: WorkflowTaskResponse): RpcResponse {
  const events = response.history?.events ?? [];
  const lastEventId = events.length ? Number(events[events.length - 1]?.eventId ?? 0) : 0;
  return {
    taskToken: response.taskToken ?? new Uint8Array(),
    workflowExecution: response.workflowExecution,
    workflowType: response.workflowType,
    previousStartedEventId: response.previousStartedEventId ?? 0,
    startedEventId: response.startedEventId ?? 0,
    attempt: response.attempt ?? 0,
    nextEventId: response.nextEventId ?? (events.length ? lastEventId + 1 : 0),
    backlogCountHint: response.backlogCountHint ?? 0,
    stickyExecutionEnabled: response.stickyExecutionEnabled ?? false,
    query: response.query,
    workflowExecutionTaskQueue: response.workflowExecutionTaskQueue,
    scheduledTime: response.scheduledTime,
    startedTime: response.startedTime,
    queries: response.queries ?? {},
    messages: response.messages ?? [],
    history: response.history,
    nextPageToken: response.nextPageToken ?? new Uint8Array(),
    pollerScalingDecision: response.pollerScalingDecision,
    rawHistory: response.rawHistory,
  };
}

export function toWorkflowTaskQueueResponse(
  response: WorkflowTaskResponse,
  pollRequest: OutgoingRequest<TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueRequest>,
): RpcResponse {
  if (!response.taskToken?.length) return {};
  return {
    taskToken: response.taskToken ?? new Uint8Array(),
    workflowExecution: response.workflowExecution,
    workflowType: response.workflowType,
    previousStartedEventId: response.previousStartedEventId ?? 0,
    startedEventId: response.startedEventId ?? 0,
    nextEventId: response.nextEventId ?? 0,
    attempt: response.attempt ?? 0,
    backlogCountHint: response.backlogCountHint ?? 0,
    stickyExecutionEnabled: response.stickyExecutionEnabled ?? false,
    query: response.query,
    workflowExecutionTaskQueue: response.workflowExecutionTaskQueue,
    scheduledTime: response.scheduledTime,
    startedTime: response.startedTime,
    queries: response.queries ?? {},
    messages: response.messages ?? [],
    history: response.history,
    nextPageToken: response.nextPageToken ?? new Uint8Array(),
    pollerScalingDecision: response.pollerScalingDecision,
    rawHistory: response.rawHistory,
    pollerGroupId: String(pollRequest.pollerGroupId ?? ''),
    pollerGroupInfos: [],
  };
}

export function toWorkflowTaskQueuePollResponseFromHistory(
  response: WorkflowTaskResponse,
  leasedTask: LeasedTask,
  pollRequest: OutgoingRequest<TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueRequest>,
): RpcResponse {
  return {
    taskToken: Buffer.from(String(leasedTask.taskToken ?? ''), 'base64url'),
    workflowExecution: { workflowId: leasedTask.workflowId, runId: leasedTask.runId },
    workflowType: response.workflowType,
    previousStartedEventId: response.previousStartedEventId ?? 0,
    startedEventId: response.startedEventId ?? 0,
    nextEventId: response.nextEventId ?? 0,
    attempt: response.attempt ?? leasedTask.attempt ?? 0,
    backlogCountHint: 0,
    stickyExecutionEnabled: response.stickyExecutionEnabled ?? false,
    query: response.query,
    workflowExecutionTaskQueue: response.workflowExecutionTaskQueue ?? { name: leasedTask.taskQueue },
    scheduledTime: response.scheduledTime,
    startedTime: response.startedTime,
    queries: response.queries ?? {},
    messages: response.messages ?? [],
    history: response.history,
    nextPageToken: response.nextPageToken ?? new Uint8Array(),
    pollerGroupId: String(pollRequest.pollerGroupId ?? ''),
    pollerGroupInfos: [],
  };
}

export function toMatchingActivityTaskQueueResponse(response: ActivityTaskResponse): RpcResponse {
  return {
    taskToken: response.taskToken ?? new Uint8Array(),
    workflowExecution: response.workflowExecution,
    activityId: response.activityId ?? '',
    activityType: response.activityType,
    input: response.input,
    scheduledTime: response.scheduledTime,
    scheduleToCloseTimeout: response.scheduleToCloseTimeout,
    startedTime: response.startedTime,
    startToCloseTimeout: response.startToCloseTimeout,
    heartbeatTimeout: response.heartbeatTimeout,
    attempt: response.attempt ?? 0,
    currentAttemptScheduledTime: response.currentAttemptScheduledTime,
    heartbeatDetails: response.heartbeatDetails,
    workflowType: response.workflowType,
    workflowNamespace: response.workflowNamespace ?? '',
    header: response.header,
    pollerScalingDecision: response.pollerScalingDecision,
    priority: response.priority,
    retryPolicy: response.retryPolicy,
    activityRunId: response.activityRunId ?? '',
    propagatedNexusSerializationContext: response.propagatedNexusSerializationContext,
    scheduledEventId: response.scheduledEventId ?? 0,
  };
}

export function toActivityTaskQueueResponse(response: ActivityTaskResponse): RpcResponse {
  if (!response.taskToken?.length) return {};
  return {
    taskToken: response.taskToken ?? new Uint8Array(),
    workflowExecution: response.workflowExecution,
    activityId: response.activityId ?? '',
    activityType: response.activityType,
    input: response.input,
    scheduledTime: response.scheduledTime,
    scheduleToCloseTimeout: response.scheduleToCloseTimeout,
    startedTime: response.startedTime,
    startToCloseTimeout: response.startToCloseTimeout,
    heartbeatTimeout: response.heartbeatTimeout,
    attempt: response.attempt ?? 0,
    currentAttemptScheduledTime: response.currentAttemptScheduledTime,
    heartbeatDetails: response.heartbeatDetails,
    workflowType: response.workflowType,
    workflowNamespace: response.workflowNamespace ?? '',
    header: response.header,
    pollerScalingDecision: response.pollerScalingDecision,
    priority: response.priority,
    retryPolicy: response.retryPolicy,
    activityRunId: response.activityRunId ?? '',
    propagatedNexusSerializationContext: response.propagatedNexusSerializationContext,
    scheduledEventId: response.scheduledEventId ?? 0,
    pollerGroupInfos: [] as TemporalProto.api.taskqueue.v1.PollerGroupInfo.$Properties[],
  };
}

export function toMatchingNexusTaskQueueResponse(response: NexusTaskResponse): RpcResponse {
  return { response };
}

export function toNexusTaskQueueResponse(
  envelope: { response?: NexusTaskResponse | null },
): NexusTaskResponse | RpcResponse {
  return envelope.response?.taskToken?.length ? envelope.response : {};
}
