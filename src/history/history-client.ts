import { Client, status, type MethodDefinition } from '@grpc/grpc-js';
import { historyServiceDefinition } from '../transport/proto-service.js';
import { grpcChannelCredentials } from '../transport/security.js';
import { grpcMessageSizeOptions } from '../transport/grpc.js';
import { checkGrpcServiceHealth } from '../transport/grpc-health.js';
import { nexusRequestTimeoutMs, replicationRequestTimeoutMs } from '../config/runtime-settings.js';
import type { temporal as TemporalProto } from '@temporalio/proto';
import type {
  ActivityExecutionPrincipalRecord,
  LeasedTask,
  MatchingTaskDropReason,
  MatchingTaskSnapshot,
} from '../domain.js';
import type {
  ActivityTaskPollRequest,
  NexusTaskPollRequest,
  TaskPollRequest,
  WorkflowTaskPollRequest,
} from '../matching/matching-rpc-types.js';
import type { MatchingQueueConfig } from '../matching/matching-task-store.js';
import type { Int64Like } from '../transport/proto-types.js';

interface HistoryMethodDefinition extends MethodDefinition<unknown, unknown> {
  path: string;
}

type WorkflowTaskPollResponse = TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueResponse;
type ActivityTaskPollResponse = TemporalProto.api.workflowservice.v1.IPollActivityTaskQueueResponse;
type NexusTaskPollResponse = TemporalProto.api.workflowservice.v1.IPollNexusTaskQueueResponse;

/** Fields of the History `Record*TaskStarted` requests that Matching and the frontend send. */
interface TaskStartedRequest {
  namespaceId: string;
  workflowExecution: { workflowId: string; runId: string };
  scheduledEventId: number;
  requestId: string;
  taskToken: Uint8Array;
  taskId: string;
  attempt: number;
  leaseUntil: number;
  taskRevision?: number | undefined;
}

export interface RecordWorkflowTaskStartedRequest extends TaskStartedRequest {
  pollRequest: WorkflowTaskPollRequest;
}

export interface RecordActivityTaskStartedRequest extends TaskStartedRequest {
  pollRequest: ActivityTaskPollRequest;
  resolvedPrincipal?: ActivityExecutionPrincipalRecord;
}

export interface RecordNexusTaskStartedRequest extends TaskStartedRequest {
  pollRequest: NexusTaskPollRequest;
  taskKind: string;
}

export interface MatchingTaskEligibilityDecision {
  eligible: boolean;
  leaseMs?: number;
  dropReason?: MatchingTaskDropReason;
}

/**
 * Responses of the internal `server.api.historyservice.v1.HistoryService` methods this client calls, as
 * protobufjs decodes them (see `src/transport/proto-service.ts`).
 */
interface HistoryRpcResponses {
  recordWorkflowTaskStarted: { pollResponse?: WorkflowTaskPollResponse | null };
  pollSpeculativeWorkflowTask: { pollResponse?: WorkflowTaskPollResponse | null };
  recordActivityTaskStarted: { pollResponse?: ActivityTaskPollResponse | null };
  recordNexusTaskStarted: { pollResponse?: NexusTaskPollResponse | null };
  prepareMatchingPoll: {
    namespaceName?: string | null;
    namespaceState?: number | null;
    activeClusterName?: string | null;
    queueConfigJson?: string | null;
  };
  getPollerScalingStats: {
    approximateBacklogCount?: Int64Like | null;
    approximateBacklogAgeMs?: Int64Like | null;
    tasksAddRate?: number | null;
    tasksDispatchRate?: number | null;
    taskAddToDispatchRatio?: number | null;
    enablePollerScalingDecisionMetrics?: boolean | null;
    totalTargetPollers?: Int64Like | null;
    activePollerCount?: number | null;
  };
  evaluateMatchingTaskCandidates: { decisionsJson?: string | null; queueConfigJson?: string | null };
  listMatchingTaskSnapshots: { snapshotsJson?: string | null };
  signalWorkerControllerTaskAdded: EmptyResponse;
  applyReplicationSnapshot: { result?: string | null };
  queueTaskQueueUserDataReplication: { result?: string | null };
  handleNexusHttpRequest: { statusCode?: number | null; headersJson?: string | null; body?: Uint8Array | null };
  getNexusEndpointAuthorizationNamespace: { namespace?: string | null };
  completeNexusOperationFromCallback: { success?: boolean | null };
  registerFrontendHost: EmptyResponse;
  countActiveFrontendHosts: { count?: number | null };
  removeFrontendHost: EmptyResponse;
  registerClusterServiceMember: EmptyResponse;
  removeClusterServiceMember: EmptyResponse;
}

type EmptyResponse = Record<string, never>;
type HistoryRpcMethodName = keyof HistoryRpcResponses;

export interface NexusHttpRpcResponse {
  statusCode: number;
  headers: Record<string, string>;
  body: Uint8Array;
}

export class TemporalHistoryClient {
  private readonly client: Client;

  constructor(address: string, private readonly timeoutMs = 10_000, private readonly maxAttempts = 3) {
    this.client = new Client(address, grpcChannelCredentials(), grpcMessageSizeOptions);
  }

  async recordWorkflowTaskStarted(request: RecordWorkflowTaskStartedRequest): Promise<WorkflowTaskPollResponse> {
    const response = await this.call('recordWorkflowTaskStarted', request);
    return response.pollResponse ?? {};
  }

  async pollSpeculativeWorkflowTask(
    namespaceId: string,
    taskQueue: string,
    pollRequest: TaskPollRequest,
    workflowExecution: { workflowId: string; runId: string },
  ): Promise<WorkflowTaskPollResponse> {
    const response = await this.call('pollSpeculativeWorkflowTask', {
      namespaceId,
      taskQueue,
      pollRequestJson: JSON.stringify(pollRequest),
      workflowExecution,
    }, { timeoutMs: 1_000, maxAttempts: 1 });
    return response.pollResponse ?? {};
  }

  async recordActivityTaskStarted(request: RecordActivityTaskStartedRequest): Promise<ActivityTaskPollResponse> {
    const response = await this.call('recordActivityTaskStarted', request);
    return response.pollResponse ?? {};
  }

  async recordNexusTaskStarted(request: RecordNexusTaskStartedRequest): Promise<NexusTaskPollResponse> {
    const response = await this.call('recordNexusTaskStarted', request);
    return response.pollResponse ?? {};
  }

  async prepareMatchingPoll(request: {
    namespaceId: string;
    taskQueue: string;
    taskQueueType: number;
    pollerId: string;
    pollRequest: TaskPollRequest;
  }): Promise<{ namespaceName: string; namespaceState: number; activeClusterName: string; queueConfig: MatchingQueueConfig }> {
    const response = await this.call('prepareMatchingPoll', {
      namespaceId: request.namespaceId,
      taskQueue: request.taskQueue,
      taskQueueType: request.taskQueueType,
      pollerId: request.pollerId,
      pollRequestJson: JSON.stringify(request.pollRequest),
    });
    return {
      namespaceName: String(response.namespaceName ?? ''),
      namespaceState: Number(response.namespaceState ?? 0),
      activeClusterName: String(response.activeClusterName ?? ''),
      queueConfig: this.parseJsonObject(response.queueConfigJson, 'queue configuration'),
    };
  }

  async getPollerScalingStats(request: {
    namespaceId: string;
    taskQueue: string;
    taskQueueType: number;
    workerInstanceKey?: string;
    identity?: string;
    targetPollers?: number;
    recordTargetPoller?: boolean;
  }): Promise<{
    approximateBacklogCount: number;
    approximateBacklogAgeMs: number;
    tasksAddRate: number;
    tasksDispatchRate: number;
    taskAddToDispatchRatio: number;
    enablePollerScalingDecisionMetrics: boolean;
    totalTargetPollers: number;
    activePollerCount: number;
  }> {
    const response = await this.call('getPollerScalingStats', request);
    return {
      approximateBacklogCount: Number(response.approximateBacklogCount ?? 0),
      approximateBacklogAgeMs: Number(response.approximateBacklogAgeMs ?? 0),
      tasksAddRate: Number(response.tasksAddRate ?? 0),
      tasksDispatchRate: Number(response.tasksDispatchRate ?? 0),
      taskAddToDispatchRatio: Number(response.taskAddToDispatchRatio ?? 1.2),
      enablePollerScalingDecisionMetrics: response.enablePollerScalingDecisionMetrics === true,
      totalTargetPollers: Number(response.totalTargetPollers ?? 0),
      activePollerCount: Number(response.activePollerCount ?? 0),
    };
  }

  async evaluateMatchingTaskCandidates(request: {
    namespaceId: string;
    taskQueue: string;
    taskQueueType: number;
    kind: string;
    pollRequest: TaskPollRequest;
    candidates: LeasedTask[];
  }): Promise<{
    decisions: Map<string, MatchingTaskEligibilityDecision>;
    queueConfig: MatchingQueueConfig;
  }> {
    const response = await this.call('evaluateMatchingTaskCandidates', {
      namespaceId: request.namespaceId,
      taskQueue: request.taskQueue,
      taskQueueType: request.taskQueueType,
      kind: request.kind,
      pollRequestJson: JSON.stringify(request.pollRequest),
      candidatesJson: JSON.stringify(request.candidates),
    });
    const decisions = this.parseJsonObject(response.decisionsJson, 'matching eligibility decisions');
    return {
      decisions: new Map(Object.entries(decisions).map(([id, decision]) => [id, eligibilityDecision(decision)])),
      queueConfig: this.parseJsonObject(response.queueConfigJson, 'queue configuration'),
    };
  }

  async listMatchingTaskSnapshots(afterTaskId: string, pageSize = 500): Promise<MatchingTaskSnapshot[]> {
    const response = await this.call('listMatchingTaskSnapshots', { afterTaskId, pageSize });
    const snapshots = JSON.parse(String(response.snapshotsJson ?? '[]')) as unknown;
    if (!Array.isArray(snapshots)) throw new Error('History service returned invalid matching task snapshots');
    return snapshots as MatchingTaskSnapshot[];
  }

  async signalWorkerControllerTaskAdded(request: {
    namespaceId: string;
    businessId: string;
    taskQueue: string;
    taskQueueType: number;
    availableAt?: number;
  }): Promise<void> {
    await this.call('signalWorkerControllerTaskAdded', request);
  }

  async applyReplicationSnapshot(request: {
    senderClusterName: string;
    snapshotJson: string;
    snapshotSequence: number;
  }, signal?: AbortSignal): Promise<string> {
    const response = await this.call('applyReplicationSnapshot', request, {
      timeoutMs: replicationRequestTimeoutMs(),
      maxAttempts: 1,
      ...(signal ? { signal } : {}),
    });
    return String(response.result ?? 'applied');
  }

  async queueTaskQueueUserDataReplication(request: {
    namespaceId: string;
    taskQueue: string;
    sourceVersion: number;
    dataBase64: string;
  }): Promise<'queued' | 'deferred' | 'ignored' | 'stale'> {
    const response = await this.call('queueTaskQueueUserDataReplication', request);
    const result = String(response.result ?? '');
    if (result !== 'queued' && result !== 'deferred' && result !== 'ignored' && result !== 'stale') {
      throw new Error('History service returned an invalid task queue user data replication result');
    }
    return result;
  }

  async handleNexusHttpRequest(request: {
    endpointId?: string;
    namespaceName?: string;
    taskQueue?: string;
    service: string;
    operation: string;
    cancel: boolean;
    url: string;
    headers: Record<string, string>;
    body: Uint8Array;
    signal?: AbortSignal;
  }): Promise<NexusHttpRpcResponse> {
    const response = await this.call('handleNexusHttpRequest', {
      ...(request.endpointId === undefined ? {} : { endpointId: request.endpointId }),
      ...(request.namespaceName === undefined ? {} : { namespaceName: request.namespaceName }),
      ...(request.taskQueue === undefined ? {} : { taskQueue: request.taskQueue }),
      service: request.service,
      operation: request.operation,
      cancel: request.cancel,
      url: request.url,
      headersJson: JSON.stringify(request.headers),
      body: Buffer.from(request.body),
    }, {
      timeoutMs: 305_000,
      maxAttempts: 1,
      ...(request.signal ? { signal: request.signal } : {}),
    });
    let headers: Record<string, string>;
    try {
      const parsed = JSON.parse(String(response.headersJson ?? '{}')) as unknown;
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('headers must be an object');
      headers = Object.fromEntries(Object.entries(parsed).map(([name, value]) => [name, String(value)]));
    } catch (error) {
      throw new Error(`History service returned invalid Nexus response headers: ${String(error)}`, { cause: error });
    }
    return {
      statusCode: Number(response.statusCode ?? 500),
      headers,
      body: response.body instanceof Uint8Array ? response.body : new Uint8Array(),
    };
  }

  async getNexusEndpointAuthorizationNamespace(endpointId: string, signal?: AbortSignal): Promise<string> {
    const response = await this.call('getNexusEndpointAuthorizationNamespace', { endpointId },
      signal ? { signal } : {});
    return String(response.namespace ?? '');
  }

  async completeNexusOperationFromCallback(request: {
    namespaceName: string;
    callbackToken: string;
    operationState: string;
    body: Uint8Array;
    contentType: string;
    headers: Record<string, string>;
  }, signal?: AbortSignal): Promise<void> {
    await this.call('completeNexusOperationFromCallback', {
      namespaceName: request.namespaceName,
      callbackToken: request.callbackToken,
      operationState: request.operationState,
      body: Buffer.from(request.body),
      contentType: request.contentType,
      headersJson: JSON.stringify(request.headers),
    }, { timeoutMs: nexusRequestTimeoutMs(), maxAttempts: 1, ...(signal ? { signal } : {}) });
  }

  close(): void {
    this.client.close();
  }

  isHistoryServiceServing(): Promise<boolean> {
    return checkGrpcServiceHealth(this.client, 'server.api.historyservice.v1.HistoryService');
  }

  async registerFrontendHost(hostId: string, serviceAddress: string, leaseUntil: number): Promise<void> {
    await this.call('registerFrontendHost', { hostId, serviceAddress, leaseUntil });
  }

  async countActiveFrontendHosts(now: number): Promise<number> {
    const response = await this.call('countActiveFrontendHosts', { now });
    const count = Number(response.count ?? 0);
    if (!Number.isSafeInteger(count) || count < 0) {
      throw new Error('History service returned an invalid Frontend host count');
    }
    return count;
  }

  async removeFrontendHost(hostId: string): Promise<void> {
    await this.call('removeFrontendHost', { hostId });
  }

  async registerClusterServiceMember(member: {
    hostId: string;
    role: 'frontend' | 'history' | 'matching' | 'worker';
    rpcAddress: string;
    rpcPort: number;
    sessionStartedAt: number;
    lastHeartbeatAt: number;
    leaseUntil: number;
  }): Promise<void> {
    await this.call('registerClusterServiceMember', member);
  }

  async removeClusterServiceMember(hostId: string): Promise<void> {
    await this.call('removeClusterServiceMember', { hostId });
  }

  private parseJsonObject(value: unknown, label: string): Record<string, unknown> {
    try {
      const parsed = JSON.parse(String(value ?? '{}')) as unknown;
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('expected an object');
      return parsed as Record<string, unknown>;
    } catch (error) {
      throw new Error(`History service returned invalid ${label}: ${String(error)}`, { cause: error });
    }
  }

  private async call<M extends HistoryRpcMethodName>(
    methodName: M,
    request: object,
    options: { timeoutMs?: number; maxAttempts?: number; signal?: AbortSignal } = {},
  ): Promise<HistoryRpcResponses[M]> {
    const method = historyServiceDefinition[methodName] as HistoryMethodDefinition;
    const timeoutMs = options.timeoutMs ?? this.timeoutMs;
    const maxAttempts = options.maxAttempts ?? this.maxAttempts;
    for (let attempt = 0; ; attempt++) {
      try {
        return await new Promise<HistoryRpcResponses[M]>((resolve, reject) => {
          let settled = false;
          let abortListener: (() => void) | undefined;
          const call = this.client.makeUnaryRequest(
            method.path,
            method.requestSerialize as (value: object) => Buffer,
            method.responseDeserialize as (value: Buffer) => HistoryRpcResponses[M],
            request,
            { deadline: Date.now() + timeoutMs },
            (error, response) => {
              settled = true;
              if (options.signal && abortListener) options.signal.removeEventListener('abort', abortListener);
              if (error) reject(error);
              else resolve(response ?? {} as HistoryRpcResponses[M]);
            },
          );
          if (options.signal) {
            abortListener = () => call.cancel();
            options.signal.addEventListener('abort', abortListener, { once: true });
            if (settled) options.signal.removeEventListener('abort', abortListener);
            else if (options.signal.aborted) call.cancel();
          }
        });
      } catch (error) {
        const code = Number((error as { code?: unknown } | null)?.code);
        const transient = code === status.UNAVAILABLE || code === status.DEADLINE_EXCEEDED;
        if (!transient || attempt + 1 >= maxAttempts) throw error;
        await new Promise(resolve => setTimeout(resolve, 50 * (2 ** attempt)));
      }
    }
  }
}

function eligibilityDecision(value: unknown): MatchingTaskEligibilityDecision {
  const decision = value && typeof value === 'object' ? value as Record<string, unknown> : undefined;
  const leaseMs = Number(decision?.leaseMs);
  const dropReason = decision?.dropReason;
  return {
    eligible: decision?.eligible === true,
    ...(Number.isFinite(leaseMs) ? { leaseMs } : {}),
    ...(dropReason === 'not_found' || dropReason === 'expired_read' || dropReason === 'auto_reset'
      ? { dropReason } : {}),
  };
}
