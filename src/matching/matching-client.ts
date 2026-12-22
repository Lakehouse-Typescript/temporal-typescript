import { randomUUID } from 'node:crypto';
import { Client, status, type ClientUnaryCall, type MethodDefinition } from '@grpc/grpc-js';
import {
  acquireAddressedGrpcClient,
  closeAddressedGrpcClients,
  type AddressedGrpcClientLease,
} from '../transport/addressed-grpc-client-cache.js';
import { matchingServiceDefinition } from '../transport/proto-service.js';
import { temporal } from '../temporal-proto.js';
import type { ActivityExecutionPrincipalRecord, MatchingTaskSnapshot, SpeculativeWorkflowTask } from '../domain.js';
import {
  toActivityTaskQueueResponse,
  toNexusTaskQueueResponse,
  toWorkflowTaskQueueResponse,
} from './matching-protocol.js';
import type {
  MatchingTaskQueuePartitionPoller,
  MatchingTaskQueueQuery,
  MatchingTaskQueueRecord,
} from './matching-task-store.js';
import type { MatchingPollClient } from './matching-service.js';
import { grpcChannelCredentials } from '../transport/security.js';
import { monotonicNow } from '../timers.js';
import { grpcMessageSizeOptions, RpcError, type RpcCallContext } from '../transport/grpc.js';
import {
  matchingPollPartitionIndex,
  type MatchingPartitionOwner,
} from './matching-partition-ownership.js';
import {
  matchingTaskPartitionIndex,
  matchingTaskQueueParentPartitionIndex,
} from './task-queue-partitions.js';
import { matchingTaskQueueType } from './matching-task-store.js';
import { decodeVersionedTaskQueueUserData } from './worker-deployment-user-data.js';
import {
  normalizeNexusDispatchRequest,
  type ActivityTaskPollRequest,
  type DispatchNexusTaskResponse,
  type DispatchWorkerCommandResponse,
  type EmptyMessage,
  type FrontendPollResponse,
  type GetTaskQueuePartitionDiagnosticsResponse,
  type GetTaskQueueTasksResponse,
  type MatchingPollMethodName,
  type MatchingPollRequest,
  type MatchingPollResponse,
  type MatchingRpcMethodName,
  type MatchingRpcRequest,
  type MatchingRpcResponse,
  type NexusDispatchRequest,
  type NexusRequest,
  type NexusResponse,
  type NexusTaskPollRequest,
  type NexusTaskPollResponse,
  type SyncTaskQueueTaskRequest,
  type TaskPollRequest,
  type WorkflowTaskPollRequest,
} from './matching-rpc-types.js';

type OnRpcCancelled = NonNullable<RpcCallContext['onCancelled']>;

interface MatchingMethodDefinition extends MethodDefinition<unknown, unknown> {
  path: string;
}

interface ForwardPollOptions {
  methodName: MatchingPollMethodName;
  namespaceId: string;
  taskQueue: string;
  taskQueueType: number;
  sourcePartitionId: number;
  parentPartitionId: number;
  request: MatchingPollRequest;
  cancelled: () => boolean;
  onCancelled?: OnRpcCancelled;
}

function matchingPollResponseHasTask(
  methodName: MatchingPollMethodName,
  response: MatchingPollResponse | undefined,
): boolean {
  let token: unknown;
  if (methodName === 'pollNexusTaskQueue') {
    token = response && 'response' in response ? response.response?.taskToken : undefined;
  } else {
    token = response && 'taskToken' in response ? response.taskToken : undefined;
  }
  if (typeof token === 'string') return token.length > 0;
  if (Buffer.isBuffer(token) || token instanceof Uint8Array) return token.byteLength > 0;
  return Array.isArray(token) && token.length > 0;
}

const partitionOwnerCacheTtlMs = 1_000;
const partitionOwnerCacheMaxEntries = 10_000;
const defaultUnaryDeadlineMs = 10_000;
// Must cover the server-side worker-command timeout (at most 30 s) plus transport overhead.
const workerCommandDeadlineGraceMs = 5_000;
// A started task that arrives after its fan-out poll settled is handed to the next poll of the same
// worker on the same queue. It is only useful while the task's start-to-close timeout can still be met.
const lateTaskResponseTtlMs = 10_000;
const lateTaskResponseCleanupIntervalMs = 1_000;
const lateTaskResponseMaxPerKey = 32;
const lateTaskResponseMaxKeys = 1_000;
const matchingRpcFanoutConcurrency = 16;

async function settleLimit<T>(
  operations: readonly (() => Promise<T>)[],
  concurrency: number,
): Promise<PromiseSettledResult<T>[]> {
  const results = new Array<PromiseSettledResult<T>>(operations.length);
  let next = 0;
  const workerCount = Math.min(operations.length, concurrency);
  await Promise.all(Array.from({ length: workerCount }, async () => {
    while (true) {
      const index = next++;
      if (index >= operations.length) return;
      try {
        results[index] = { status: 'fulfilled', value: await operations[index]!() };
      } catch (reason) {
        results[index] = { status: 'rejected', reason };
      }
    }
  }));
  return results;
}

interface LateTaskResponse {
  response: MatchingPollResponse;
  expiresAt: number;
}

function matchingRequestSupportsPartitionTree(request: TaskPollRequest): boolean {
  return !request.sessionOptions?.singleSession &&
    Number(request.taskQueue?.kind ?? temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL) ===
      temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL;
}

export class TemporalMatchingClient implements MatchingPollClient {
  private readonly bootstrapAddresses: string[];
  private readonly clients = new Map<string, Client>();
  private readonly activeClientCalls = new Map<Client, number>();
  private readonly activePollers = new Map<string, Map<string, Map<string, Set<string>>>>();
  private readonly cancelledPollers = new Set<string>();
  private readonly partitionOwnerCache = new Map<string, { owners: MatchingPartitionOwner[]; expiresAt: number }>();
  private localTaskSync?: {
    address: string;
    sync: (request: SyncTaskQueueTaskRequest) => Promise<EmptyMessage>;
  };
  private readonly lateTaskResponses = new Map<string, LateTaskResponse[]>();
  private readonly lateTaskReceivers = new Map<string, Set<(response: MatchingPollResponse) => boolean>>();
  private lateTaskResponseCleanupTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(address: string | readonly string[], private readonly timeoutMs = 55_000) {
    this.bootstrapAddresses = [...new Set((typeof address === 'string' ? [address] : [...address])
      .map(value => value.trim()).filter(Boolean))];
    if (this.bootstrapAddresses.length === 0) throw new Error('At least one Matching target address is required');
  }

  /** Routes task snapshots to the matching service listening at this address in the same process. */
  setLocalTaskSync(address: string, sync: (request: SyncTaskQueueTaskRequest) => Promise<EmptyMessage>): void {
    this.localTaskSync = { address, sync };
  }

  async pollWorkflowTaskQueue(
    namespaceId: string,
    request: WorkflowTaskPollRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<FrontendPollResponse> {
    const pollerId = randomUUID();
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    return this.withTrackedPoll(namespaceId, request, taskQueueType, pollerId,
      [], async trackTarget => {
      const ownerResult = await this.pollOwner(namespaceId, request, taskQueueType, pollerId);
      const usePartitionTree = matchingRequestSupportsPartitionTree(request);
      const internalRequest = {
        namespaceId,
        pollerId,
        pollRequest: request,
        partitionId: ownerResult.partitionId,
        partitionIdSet: true,
      };
      const response = !usePartitionTree
        ? await this.pollAcrossOwners('pollWorkflowTaskQueue', {
          namespaceId, pollerId, pollRequest: request,
        }, cancelled, ownerResult.address, ownerResult.owners, namespaceId,
        String(request.taskQueue?.name ?? ''), taskQueueType, onCancelled, trackTarget)
        : await this.unaryWithPartitionOwnerFailover('pollWorkflowTaskQueue', internalRequest, cancelled,
          namespaceId, String(request.taskQueue?.name ?? ''), taskQueueType, ownerResult.partitionId, onCancelled,
          trackTarget, ownerResult.owners);
      return toWorkflowTaskQueueResponse(response ?? {}, request);
    });
  }

  async pollActivityTaskQueue(
    namespaceId: string,
    request: ActivityTaskPollRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
    principal?: ActivityExecutionPrincipalRecord,
  ): Promise<FrontendPollResponse> {
    const pollerId = randomUUID();
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
    return this.withTrackedPoll(namespaceId, request, taskQueueType, pollerId,
      [], async trackTarget => {
      const ownerResult = await this.pollOwner(namespaceId, request, taskQueueType, pollerId);
      const usePartitionTree = matchingRequestSupportsPartitionTree(request);
      const internalRequest = {
        namespaceId,
        pollerId,
        pollRequest: request,
        ...(principal ? { resolvedPrincipal: principal } : {}),
        partitionId: ownerResult.partitionId,
        partitionIdSet: true,
      };
      const response = !usePartitionTree
        ? await this.pollAcrossOwners('pollActivityTaskQueue', {
          namespaceId, pollerId, pollRequest: request,
          ...(principal ? { resolvedPrincipal: principal } : {}),
        }, cancelled, ownerResult.address, ownerResult.owners, namespaceId,
        String(request.taskQueue?.name ?? ''), taskQueueType, onCancelled, trackTarget)
        : await this.unaryWithPartitionOwnerFailover('pollActivityTaskQueue', internalRequest, cancelled,
          namespaceId, String(request.taskQueue?.name ?? ''), taskQueueType, ownerResult.partitionId, onCancelled,
          trackTarget, ownerResult.owners);
      return toActivityTaskQueueResponse(response ?? {});
    });
  }

  async pollNexusTaskQueue(
    namespaceId: string,
    request: NexusTaskPollRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<FrontendPollResponse | NexusTaskPollResponse> {
    const pollerId = randomUUID();
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
    return this.withTrackedPoll(namespaceId, request, taskQueueType, pollerId,
      [], async trackTarget => {
      const ownerResult = await this.pollOwner(namespaceId, request, taskQueueType, pollerId);
      const workerCommandsQueue = Number(request.taskQueue?.kind ?? 0) ===
        temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_WORKER_COMMANDS;
      const workerCommandsPartition = matchingTaskPartitionIndex(
        `${namespaceId}:worker-commands:${String(request.taskQueue?.name ?? '')}`,
        ownerResult.owners.length,
      );
      const workerCommandsOwner = ownerResult.owners.find(owner => owner.partitionId === workerCommandsPartition);
      const usePartitionTree = matchingRequestSupportsPartitionTree(request);
      const internalRequest = {
        namespaceId,
        pollerId,
        request,
        partitionId: ownerResult.partitionId,
        partitionIdSet: true,
      };
      let response: MatchingRpcResponse<'pollNexusTaskQueue'> | undefined;
      if (workerCommandsQueue) {
        const targetAddress = workerCommandsOwner?.address ?? ownerResult.address;
        trackTarget(targetAddress);
        response = await this.unary('pollNexusTaskQueue', {
          namespaceId,
          pollerId,
          request,
        }, cancelled, true, targetAddress, onCancelled);
      } else if (usePartitionTree) {
        response = await this.unaryWithPartitionOwnerFailover('pollNexusTaskQueue', internalRequest, cancelled,
          namespaceId, String(request.taskQueue?.name ?? ''), taskQueueType, ownerResult.partitionId, onCancelled,
          trackTarget, ownerResult.owners);
      } else {
        response = await this.pollAcrossOwners('pollNexusTaskQueue', {
          namespaceId, pollerId, request,
        }, cancelled, ownerResult.address, ownerResult.owners, namespaceId,
        String(request.taskQueue?.name ?? ''), taskQueueType, onCancelled, trackTarget);
      }
      return toNexusTaskQueueResponse(response ?? {});
    });
  }

  async dispatchWorkerCommand(
    namespaceId: string,
    taskQueue: string,
    request: NexusRequest,
    timeoutMs: number,
  ): Promise<DispatchWorkerCommandResponse> {
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const partitionId = matchingTaskPartitionIndex(`${namespaceId}:worker-commands:${taskQueue}`, owners.length);
    const owner = owners.find(candidate => candidate.partitionId === partitionId);
    if (!owner) throw new Error(`Matching partition ${partitionId} has no registered owner`);
    // The server holds the call for up to timeoutMs (it validates the 100..30000 ms range itself), so the
    // client deadline must outlast it; the default unary deadline would cut long dispatches short.
    const serverTimeoutMs = Number.isFinite(timeoutMs) ? Math.min(30_000, Math.max(100, timeoutMs)) : 30_000;
    return await this.unary('dispatchWorkerCommand', {
      namespaceId,
      taskQueue: {
        name: taskQueue,
        kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_WORKER_COMMANDS,
      },
      dispatchId: randomUUID(),
      request,
      timeoutMs,
    }, () => false, false, owner.address, undefined, serverTimeoutMs + workerCommandDeadlineGraceMs) ?? {};
  }

  async respondWorkerCommand(
    namespaceId: string,
    taskQueue: string,
    dispatchId: string,
    responsePayload = new Uint8Array(),
    failureJson = '',
  ): Promise<void> {
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const partitionId = matchingTaskPartitionIndex(`${namespaceId}:worker-commands:${taskQueue}`, owners.length);
    const owner = owners.find(candidate => candidate.partitionId === partitionId);
    if (!owner) throw new Error(`Matching partition ${partitionId} has no registered owner`);
    await this.unary('respondWorkerCommand', {
      namespaceId,
      taskQueue,
      dispatchId,
      responsePayload,
      failureJson,
    }, () => false, false, owner.address);
  }

  async dispatchNexusTask(
    namespaceId: string,
    taskQueue: string,
    request: NexusDispatchRequest,
    timeoutMs: number,
    signal?: AbortSignal,
    operationTimeoutMs = 0,
  ): Promise<DispatchNexusTaskResponse> {
    let dispatchRequest: NexusRequest;
    try {
      // JSON-encoded header maps would reach Matching as maps of their characters, so convert them first.
      dispatchRequest = normalizeNexusDispatchRequest(request);
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, 'Nexus dispatch header is invalid');
    }
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const owner = owners.find(candidate => candidate.partitionId === 0);
    if (!owner) throw new Error('Matching root partition has no registered owner');
    const cancelled = (): boolean => signal?.aborted ?? false;
    const onCancelled: OnRpcCancelled | undefined = signal
      ? listener => {
        signal.addEventListener('abort', listener, { once: true });
        return () => signal.removeEventListener('abort', listener);
      }
      : undefined;
    return await this.unary('dispatchNexusTask', {
      namespaceId,
      taskQueue: {
        name: taskQueue,
        kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
      },
      dispatchId: randomUUID(),
      request: dispatchRequest,
      timeoutMs,
      operationTimeoutMs,
    }, cancelled, true, owner.address, onCancelled, timeoutMs + 5_000) ?? { timedOut: true };
  }

  async respondNexusTaskDispatch(
    namespaceId: string,
    taskQueue: string,
    dispatchId: string,
    response?: NexusResponse,
    failureJson = '',
  ): Promise<void> {
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const owner = owners.find(candidate => candidate.partitionId === 0);
    if (!owner) throw new Error('Matching root partition has no registered owner');
    await this.unary('respondNexusTaskDispatch', {
      namespaceId,
      taskQueue,
      dispatchId,
      ...(response ? { response } : {}),
      failureJson,
    }, () => false, false, owner.address);
  }

  async forwardPollToParent(options: ForwardPollOptions): Promise<MatchingPollResponse | undefined> {
    return this.unaryWithPartitionOwnerFailover(options.methodName, {
      ...options.request,
      namespaceId: options.namespaceId,
      partitionId: options.parentPartitionId,
      partitionIdSet: true,
      forwardedSource: String(options.sourcePartitionId),
    }, options.cancelled, options.namespaceId, options.taskQueue, options.taskQueueType,
    options.parentPartitionId, options.onCancelled);
  }

  async cancelWorkerPolls(
    namespaceId: string,
    taskQueues: string[],
    taskQueueTypes: number[],
    identity: string,
    workerInstanceKey = '',
  ): Promise<void> {
    const cancellations: Array<() => Promise<unknown>> = [];
    for (const taskQueue of taskQueues) {
      for (const taskQueueType of taskQueueTypes) {
        const queuePollers = this.activePollers.get(this.queueKey(namespaceId, taskQueue, taskQueueType));
        const workerPollers = workerInstanceKey
          ? queuePollers?.get(this.pollerOwnerKey('workerInstanceKey', workerInstanceKey))
          : undefined;
        for (const pollerId of workerPollers?.keys() ?? []) this.cancelledPollers.add(pollerId);
        const identityPollers = identity
          ? queuePollers?.get(this.pollerOwnerKey('identity', identity))
          : undefined;
        if (workerInstanceKey) {
          const bootstrapTargets = new Set(this.bootstrapAddresses);
          for (const target of bootstrapTargets) {
            cancellations.push(() => this.unary('cancelOutstandingWorkerPolls', {
              namespaceId,
              taskQueue: { name: taskQueue },
              taskQueueType,
              workerInstanceKey,
              workerIdentity: identity,
            }, () => false, false, target));
          }
          const partitionOwners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType)
            .catch(() => []);
          const targets = new Set([
            ...bootstrapTargets,
            ...partitionOwners.map(owner => owner.address),
          ]);
          for (const pollers of queuePollers?.values() ?? []) {
            for (const addresses of pollers.values()) {
              for (const address of addresses) targets.add(address);
            }
          }
          for (const target of targets) {
            if (!bootstrapTargets.has(target)) {
              cancellations.push(() => this.unary('cancelOutstandingWorkerPolls', {
                namespaceId,
                taskQueue: { name: taskQueue },
                taskQueueType,
                workerInstanceKey,
                workerIdentity: identity,
              }, () => false, false, target));
            }
          }
        }
        // Keyless polls still need explicit cancellation by their poller IDs.
        for (const [pollerId, pollerTargets] of identityPollers ?? []) {
          this.cancelledPollers.add(pollerId);
          for (const target of pollerTargets) {
            cancellations.push(() => this.cancelPollAtTarget(
              namespaceId, taskQueue, taskQueueType, pollerId, target,
            ));
          }
        }
      }
    }
    const results = await settleLimit(cancellations, matchingRpcFanoutConcurrency);
    const successful = results.some(result => result.status === 'fulfilled');
    if (!successful && results.length > 0) {
      const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
      throw failure?.reason;
    }
  }

  async syncTaskQueueTask(snapshot: MatchingTaskSnapshot): Promise<void> {
    const namespaceId = String(snapshot.pollNamespaceId || snapshot.namespaceId || '');
    const taskQueue = String(snapshot.taskQueue ?? '');
    const taskQueueType = matchingTaskQueueType(snapshot.kind);
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const partitionId = matchingTaskPartitionIndex(snapshot.id);
    const owner = owners.find(candidate => candidate.partitionId === partitionId);
    await this.unaryWithOwnerFailover('syncTaskQueueTask', {
      payload: Buffer.from(JSON.stringify(snapshot)),
    }, () => false, false, owner?.address ?? this.bootstrapAddresses[0]!, owners,
    namespaceId, taskQueue, taskQueueType);
  }

  async syncTaskQueueVersioningProjection(request: {
    namespaceId: string;
    taskQueue: string;
    sourceRevision: number;
    payloadJson: string;
  }): Promise<void> {
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const owners = await this.getTaskQueuePartitionOwners(request.namespaceId, request.taskQueue, taskQueueType);
    const rootOwner = owners.find(owner => owner.partitionId === 0) ?? owners[0];
    await this.unaryWithOwnerFailover('syncTaskQueueVersioningProjection', request, () => false, false,
      rootOwner?.address ?? this.bootstrapAddresses[0]!, owners,
      request.namespaceId, request.taskQueue, taskQueueType);
  }

  async deleteNamespaceUserData(namespaceId: string): Promise<void> {
    let lastError: unknown;
    for (const target of this.bootstrapAddresses) {
      try {
        await this.unary('deleteNamespaceUserData', { namespaceId }, () => false, false, target);
        return;
      } catch (error) {
        lastError = error;
        if (Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw error;
      }
    }
    throw lastError instanceof Error ? lastError : new Error('Matching namespace cleanup is unavailable');
  }

  async syncWorkerDeploymentTaskQueueData(request: {
    namespaceId: string;
    taskQueue: string;
    taskQueueType: number;
    deploymentName: string;
    routingConfig?: Uint8Array;
    upsertBuildIds?: string[];
    forgetBuildIds?: string[];
    removeDeployment?: boolean;
  }): Promise<void> {
    const routingTaskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const owners = await this.getTaskQueuePartitionOwners(request.namespaceId, request.taskQueue, routingTaskQueueType);
    const rootOwner = owners.find(owner => owner.partitionId === 0) ?? owners[0];
    await this.unaryWithOwnerFailover('syncWorkerDeploymentTaskQueueData', {
      namespaceId: request.namespaceId,
      taskQueue: request.taskQueue,
      taskQueueType: request.taskQueueType,
      deploymentName: request.deploymentName,
      routingConfigBase64: request.routingConfig ? Buffer.from(request.routingConfig).toString('base64') : '',
      upsertBuildIds: request.upsertBuildIds ?? [],
      forgetBuildIds: request.forgetBuildIds ?? [],
      removeDeployment: Boolean(request.removeDeployment),
    }, () => false, false, rootOwner?.address ?? this.bootstrapAddresses[0]!, owners,
    request.namespaceId, request.taskQueue, routingTaskQueueType);
  }

  async getTaskQueueUserData(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<Uint8Array | undefined> {
    const routingTaskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, routingTaskQueueType);
    const rootOwner = owners.find(owner => owner.partitionId === 0) ?? owners[0];
    const response = await this.unaryWithOwnerFailover('getTaskQueueUserData', {
      namespaceId,
      taskQueue,
      taskQueueType,
      lastKnownUserDataVersion: 0,
      waitNewData: false,
    }, () => false, false, rootOwner?.address ?? this.bootstrapAddresses[0]!, owners,
    namespaceId, taskQueue, routingTaskQueueType);
    const encoded = response?.userData;
    if (!(encoded instanceof Uint8Array)) return undefined;
    return decodeVersionedTaskQueueUserData(encoded).data;
  }

  async getTaskQueueUserDataVersioned(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId = 0,
  ): Promise<{ data: Uint8Array; version: number } | undefined> {
    if (!Number.isSafeInteger(partitionId) || partitionId < 0) {
      throw new RangeError('Task queue partition ID must be a non-negative safe integer');
    }
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const owner = owners.find(candidate => candidate.partitionId === partitionId);
    if (!owner) throw new RangeError(`Matching partition ${partitionId} was not found`);
    const response = await this.unaryWithOwnerFailover('getTaskQueueUserData', {
      namespaceId,
      taskQueue,
      taskQueueType,
      lastKnownUserDataVersion: 0,
      lastKnownEphemeralDataVersion: -1,
      waitNewData: false,
    }, () => false, false, owner.address, owners, namespaceId, taskQueue, taskQueueType);
    const encoded = response?.userData;
    if (!(encoded instanceof Uint8Array)) return undefined;
    return decodeVersionedTaskQueueUserData(encoded);
  }

  async applyTaskQueueUserDataReplicationEvent(request: {
    namespaceId: string;
    taskQueue: string;
    dataBase64: string;
  }): Promise<void> {
    await this.unary('applyTaskQueueUserDataReplicationEvent', {
      namespaceId: request.namespaceId,
      taskQueue: request.taskQueue,
      userData: Buffer.from(request.dataBase64, 'base64'),
    }, () => false, false);
  }

  async addSpeculativeWorkflowTask(task: SpeculativeWorkflowTask): Promise<void> {
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const owners = await this.getTaskQueuePartitionOwners(task.namespaceId, task.taskQueue, taskQueueType);
    const targets = new Set(owners.map(owner => owner.address));
    if (targets.size === 0) targets.add(this.bootstrapAddresses[0]!);
    const results = await settleLimit([...targets].map(target => () => this.unary('addSpeculativeWorkflowTask', {
      namespaceId: task.namespaceId,
      taskQueue: task.taskQueue,
      workflowExecution: { workflowId: task.workflowId, runId: task.runId },
      createdAt: task.createdAt,
      attempt: task.attempt,
    }, () => false, false, target)), matchingRpcFanoutConcurrency);
    const successful = results.some(result => result.status === 'fulfilled');
    if (!successful && results.length > 0) {
      const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
      throw failure?.reason;
    }
  }

  async getTaskQueuePartitionOwners(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<MatchingPartitionOwner[]> {
    const cacheKey = this.queueKey(namespaceId, taskQueue, taskQueueType);
    const cached = this.partitionOwnerCache.get(cacheKey);
    if (cached && cached.expiresAt > monotonicNow()) return cached.owners;
    if (cached) this.partitionOwnerCache.delete(cacheKey);
    let lastError: unknown;
    for (const target of this.bootstrapAddresses) {
      try {
        const response = await this.unary('getTaskQueuePartitionOwners', {
          namespaceId,
          taskQueue,
          taskQueueType,
        }, () => false, false, target);
        const owners = JSON.parse(String(response?.ownersJson ?? '[]')) as unknown;
        if (!Array.isArray(owners) || owners.some(owner => !owner || typeof owner !== 'object' ||
          !Number.isSafeInteger((owner as MatchingPartitionOwner).partitionId) ||
          ((owner as MatchingPartitionOwner).parentPartitionId !== undefined &&
            !Number.isSafeInteger((owner as MatchingPartitionOwner).parentPartitionId)) ||
          typeof (owner as MatchingPartitionOwner).address !== 'string' ||
          typeof (owner as MatchingPartitionOwner).hostName !== 'string')) {
          throw new Error('Matching returned an invalid partition owner map');
        }
        const parsedOwners = owners as MatchingPartitionOwner[];
        const partitionCount = Number(response?.partitionCount ?? 0);
        if (!Number.isSafeInteger(partitionCount) || partitionCount !== parsedOwners.length ||
          parsedOwners.some((owner, index) => owner.partitionId !== index ||
            owner.parentPartitionId !== matchingTaskQueueParentPartitionIndex(index))) {
          throw new Error('Matching returned an incomplete partition owner map');
        }
        this.cachePartitionOwners(cacheKey, parsedOwners);
        return parsedOwners;
      } catch (error) {
        lastError = error;
        if (Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw error;
      }
    }
    throw lastError instanceof Error ? lastError : new Error('Matching partition owners are unavailable');
  }

  async getTaskQueuePartitionDiagnostics(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    workerCommands = false,
  ): Promise<{
    approximateBacklogCount: number;
    approximateBacklogAgeMs: number;
    tasksAddRate: number;
    tasksDispatchRate: number;
    pollers: MatchingTaskQueuePartitionPoller[];
  }> {
    let response: GetTaskQueuePartitionDiagnosticsResponse | undefined;
    let lastError: unknown;
    const request = { namespaceId, taskQueue, taskQueueType, partitionId, ...(workerCommands ? { workerCommands: true } : {}) };
    if (workerCommands) {
      if (taskQueueType !== temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS) {
        throw new Error('Worker-command diagnostics require a Nexus task queue');
      }
      const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
      const workerCommandsPartition = matchingTaskPartitionIndex(
        `${namespaceId}:worker-commands:${taskQueue}`,
        owners.length,
      );
      const owner = owners.find(candidate => candidate.partitionId === workerCommandsPartition);
      if (!owner) throw new Error(`Matching worker-command partition ${workerCommandsPartition} has no registered owner`);
      try {
        response = await this.unary('getTaskQueuePartitionDiagnostics', {
          ...request,
          partitionId: workerCommandsPartition,
        }, () => false, false, owner.address);
      } catch (error) {
        if (Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw error;
        this.partitionOwnerCache.delete(this.queueKey(namespaceId, taskQueue, taskQueueType));
        const updatedOwners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType).catch(() => []);
        const updatedOwner = updatedOwners.find(candidate => candidate.partitionId === workerCommandsPartition);
        if (!updatedOwner || updatedOwner.address === owner.address) throw error;
        response = await this.unary('getTaskQueuePartitionDiagnostics', {
          ...request,
          partitionId: workerCommandsPartition,
        }, () => false, false, updatedOwner.address);
      }
    } else {
      for (const target of this.bootstrapAddresses) {
        try {
          response = await this.unary('getTaskQueuePartitionDiagnostics', request, () => false, false, target);
          break;
        } catch (error) {
          lastError = error;
          if (Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw error;
        }
      }
    }
    if (response === undefined && lastError) throw lastError;
    const approximateBacklogCount = Number(response?.approximateBacklogCount ?? 0);
    const approximateBacklogAgeMs = Number(response?.approximateBacklogAgeMs ?? 0);
    if (!Number.isSafeInteger(approximateBacklogCount) || approximateBacklogCount < 0 ||
      !Number.isSafeInteger(approximateBacklogAgeMs) || approximateBacklogAgeMs < 0) {
      throw new Error('Matching returned invalid task queue partition backlog statistics');
    }
    const tasksAddRate = Number(response?.tasksAddRate ?? 0);
    const tasksDispatchRate = Number(response?.tasksDispatchRate ?? 0);
    if (!Number.isFinite(tasksAddRate) || tasksAddRate < 0 ||
      !Number.isFinite(tasksDispatchRate) || tasksDispatchRate < 0) {
      throw new Error('Matching returned invalid task queue partition task rates');
    }
    let pollers: unknown;
    try {
      pollers = JSON.parse(String(response?.pollersJson ?? '[]')) as unknown;
    } catch {
      throw new Error('Matching returned invalid task queue partition pollers');
    }
    if (!Array.isArray(pollers) || pollers.some(poller => !poller || typeof poller !== 'object' ||
      typeof (poller as MatchingTaskQueuePartitionPoller).identity !== 'string' ||
      typeof (poller as MatchingTaskQueuePartitionPoller).workerInstanceKey !== 'string' ||
      ((poller as MatchingTaskQueuePartitionPoller).lastPollTime !== undefined &&
        (!Number.isSafeInteger((poller as MatchingTaskQueuePartitionPoller).lastPollTime) ||
          (poller as MatchingTaskQueuePartitionPoller).lastPollTime! < 0)) ||
      ((poller as MatchingTaskQueuePartitionPoller).ratePerSecond !== undefined &&
        (!Number.isFinite((poller as MatchingTaskQueuePartitionPoller).ratePerSecond) ||
          (poller as MatchingTaskQueuePartitionPoller).ratePerSecond! < 0)))) {
      throw new Error('Matching returned invalid task queue partition pollers');
    }
    return {
      approximateBacklogCount,
      approximateBacklogAgeMs,
      tasksAddRate,
      tasksDispatchRate,
      pollers: pollers as MatchingTaskQueuePartitionPoller[],
    };
  }

  async getTaskQueueTasks(query: MatchingTaskQueueQuery): Promise<MatchingTaskQueueRecord[]> {
    const request = {
      namespaceId: query.namespaceId,
      taskQueue: query.taskQueue,
      taskQueueType: query.taskQueueType,
      subqueue: query.subqueue,
      inclusiveMinPass: query.inclusiveMinPass,
      inclusiveMinTaskId: query.inclusiveMinTaskId ?? '0',
      exclusiveMaxTaskId: query.exclusiveMaxTaskId ?? '0',
      ...(query.afterTaskPass === undefined ? {} : { afterTaskPass: query.afterTaskPass }),
      ...(query.afterTaskId === undefined ? {} : { afterTaskId: query.afterTaskId }),
      limit: query.limit,
    };
    let response: GetTaskQueueTasksResponse | undefined;
    let lastError: unknown;
    for (const target of this.bootstrapAddresses) {
      try {
        response = await this.unary('getTaskQueueTasks', request, () => false, false, target);
        break;
      } catch (error) {
        lastError = error;
        if (Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw error;
      }
    }
    if (!response && lastError) throw lastError;
    const tasksJson = String(response?.tasksJson ?? '[]');
    const records = JSON.parse(tasksJson) as unknown;
    if (!Array.isArray(records)) throw new Error('Matching returned an invalid task queue response');
    return records as MatchingTaskQueueRecord[];
  }

  close(): void {
    closeAddressedGrpcClients(this.clients, this.activeClientCalls);
    this.partitionOwnerCache.clear();
    this.lateTaskResponses.clear();
    if (this.lateTaskResponseCleanupTimer) clearTimeout(this.lateTaskResponseCleanupTimer);
    this.lateTaskResponseCleanupTimer = undefined;
  }

  private cachePartitionOwners(cacheKey: string, owners: MatchingPartitionOwner[]): void {
    const now = monotonicNow();
    // Sticky queue names are unique per worker process, so entries must be evicted, not just ignored.
    this.partitionOwnerCache.delete(cacheKey);
    this.partitionOwnerCache.set(cacheKey, { owners, expiresAt: now + partitionOwnerCacheTtlMs });
    for (const [key, entry] of this.partitionOwnerCache) {
      if (entry.expiresAt > now && this.partitionOwnerCache.size <= partitionOwnerCacheMaxEntries) break;
      this.partitionOwnerCache.delete(key);
    }
  }

  private lateTaskKey(
    methodName: MatchingPollMethodName,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    request: MatchingPollRequest,
  ): string {
    const pollRequest = request.pollRequest ?? request.request ?? {};
    const worker = String(pollRequest.workerInstanceKey ?? '') || String(pollRequest.identity ?? '');
    return JSON.stringify([methodName, namespaceId, taskQueue, taskQueueType, worker]);
  }

  /**
   * Hands a task that was started by a sibling host after the fan-out poll settled to another in-flight
   * poll of the same worker, or buffers it for that worker's next poll, instead of dropping it.
   */
  private handOffLateTask(key: string, response: MatchingPollResponse): void {
    for (const receive of this.lateTaskReceivers.get(key) ?? []) {
      if (receive(response)) return;
    }
    const now = monotonicNow();
    const buffered = (this.lateTaskResponses.get(key) ?? []).filter(entry => entry.expiresAt > now);
    buffered.push({ response, expiresAt: now + lateTaskResponseTtlMs });
    while (buffered.length > lateTaskResponseMaxPerKey) {
      buffered.shift();
      console.warn('Dropping a started Matching task because the late-task buffer for its queue is full');
    }
    this.lateTaskResponses.delete(key);
    this.lateTaskResponses.set(key, buffered);
    for (const [bufferedKey, entries] of this.lateTaskResponses) {
      if (this.lateTaskResponses.size <= lateTaskResponseMaxKeys && entries.some(entry => entry.expiresAt > now)) break;
      this.lateTaskResponses.delete(bufferedKey);
      if (entries.some(entry => entry.expiresAt > now)) {
        console.warn('Dropping started Matching tasks because the late-task buffer is full');
      }
    }
    this.scheduleLateTaskResponseCleanup();
  }

  private takeLateTask(key: string): MatchingPollResponse | undefined {
    const buffered = this.lateTaskResponses.get(key);
    if (!buffered) return undefined;
    const now = monotonicNow();
    let response: MatchingPollResponse | undefined;
    while (buffered.length > 0 && !response) {
      const entry = buffered.shift()!;
      if (entry.expiresAt > now) response = entry.response;
    }
    if (buffered.length === 0) this.lateTaskResponses.delete(key);
    return response;
  }

  private scheduleLateTaskResponseCleanup(): void {
    if (this.lateTaskResponseCleanupTimer || this.lateTaskResponses.size === 0) return;
    this.lateTaskResponseCleanupTimer = setTimeout(() => {
      this.lateTaskResponseCleanupTimer = undefined;
      const now = monotonicNow();
      for (const [key, entries] of this.lateTaskResponses) {
        const live = entries.filter(entry => entry.expiresAt > now);
        if (live.length === entries.length) continue;
        if (live.length > 0) this.lateTaskResponses.set(key, live);
        else this.lateTaskResponses.delete(key);
      }
      this.scheduleLateTaskResponseCleanup();
    }, lateTaskResponseCleanupIntervalMs);
    this.lateTaskResponseCleanupTimer.unref();
  }

  private async withTrackedPoll<T>(
    namespaceId: string,
    request: TaskPollRequest,
    taskQueueType: number,
    pollerId: string,
    targetAddresses: readonly string[],
    poll: (trackTarget: (address: string) => void) => Promise<T>,
  ): Promise<T> {
    const taskQueue = String(request.taskQueue?.name ?? '');
    const identity = String(request.identity ?? '');
    const pollerOwnerKeys = [
      ...(identity ? [this.pollerOwnerKey('identity', identity)] : []),
      ...(request.workerInstanceKey
        ? [this.pollerOwnerKey('workerInstanceKey', String(request.workerInstanceKey))]
        : []),
    ];
    const key = this.queueKey(namespaceId, taskQueue, taskQueueType);
    const queuePollers = this.activePollers.get(key) ?? new Map<string, Map<string, Set<string>>>();
    const trackedTargets = new Set(targetAddresses);
    for (const pollerOwnerKey of pollerOwnerKeys) {
      const workerPollers = queuePollers.get(pollerOwnerKey) ?? new Map<string, Set<string>>();
      workerPollers.set(pollerId, trackedTargets);
      queuePollers.set(pollerOwnerKey, workerPollers);
    }
    if (pollerOwnerKeys.length > 0) this.activePollers.set(key, queuePollers);
    const trackTarget = (address: string): void => {
      if (trackedTargets.has(address)) return;
      trackedTargets.add(address);
      if (this.cancelledPollers.has(pollerId)) {
        void this.cancelPollAtTarget(namespaceId, taskQueue, taskQueueType, pollerId, address).catch(() => undefined);
      }
    };
    try {
      return await poll(trackTarget);
    } finally {
      this.cancelledPollers.delete(pollerId);
      for (const pollerOwnerKey of pollerOwnerKeys) {
        const workerPollers = queuePollers.get(pollerOwnerKey);
        workerPollers?.delete(pollerId);
        if (workerPollers?.size === 0) queuePollers.delete(pollerOwnerKey);
      }
      if (pollerOwnerKeys.length > 0 && queuePollers.size === 0) this.activePollers.delete(key);
    }
  }

  private cancelPollAtTarget(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    pollerId: string,
    targetAddress: string,
  ): Promise<unknown> {
    return this.unary('cancelOutstandingPoll', {
      namespaceId,
      taskQueueType,
      taskQueue: { name: taskQueue },
      pollerId,
      rememberForPendingPoll: true,
    }, () => false, false, targetAddress);
  }

  private queueKey(namespaceId: string, taskQueue: string, taskQueueType: number): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType]);
  }

  private pollerOwnerKey(kind: 'identity' | 'workerInstanceKey', value: string): string {
    return JSON.stringify([kind, value]);
  }

  private unary<M extends MatchingRpcMethodName>(
    methodName: M,
    request: MatchingRpcRequest<M>,
    cancelled: () => boolean = () => false,
    longPoll = false,
    targetAddress = this.bootstrapAddresses[0]!,
    onCancelled?: OnRpcCancelled,
    deadlineMs?: number,
  ): Promise<MatchingRpcResponse<M> | undefined> {
    if (cancelled()) return Promise.resolve(undefined);
    const local = this.localTaskSync;
    if (methodName === 'syncTaskQueueTask' && local?.address === targetAddress) {
      return new Promise((resolve, reject) => {
        const timeout = setTimeout(() => reject(new RpcError(status.DEADLINE_EXCEEDED, 'Deadline exceeded')),
          deadlineMs ?? (longPoll ? this.timeoutMs : defaultUnaryDeadlineMs));
        Promise.resolve().then(() => local.sync(request as SyncTaskQueueTaskRequest)).then(result => {
          clearTimeout(timeout);
          resolve(result as MatchingRpcResponse<M>);
        }, error => {
          clearTimeout(timeout);
          reject(error);
        });
      });
    }
    const method = matchingServiceDefinition[methodName] as MatchingMethodDefinition;
    return new Promise((resolve, reject) => {
      let clientLease: AddressedGrpcClientLease<Client>;
      try {
        clientLease = acquireAddressedGrpcClient(
          this.clients,
          this.activeClientCalls,
          targetAddress,
          () => new Client(targetAddress, grpcChannelCredentials(), grpcMessageSizeOptions),
        );
      } catch (error) {
        reject(error);
        return;
      }
      let completed = false;
      let cancellationPoll: ReturnType<typeof setInterval> | undefined;
      let removeCancellationListener: (() => void) | undefined;
      let call: ClientUnaryCall;
      try {
        call = clientLease.client.makeUnaryRequest(
          method.path,
          method.requestSerialize as (value: MatchingRpcRequest<M>) => Buffer,
          method.responseDeserialize as (value: Buffer) => MatchingRpcResponse<M>,
          request,
          { deadline: Date.now() + (deadlineMs ?? (longPoll ? this.timeoutMs : defaultUnaryDeadlineMs)) },
          (error, response) => {
            completed = true;
            clientLease.release();
            if (cancellationPoll) clearInterval(cancellationPoll);
            removeCancellationListener?.();
            if (error) {
              if (cancelled()) resolve(undefined);
              else reject(error);
            } else {
              // Every MatchingService response field is optional, so an absent response is an empty message.
              resolve(response ?? {} as MatchingRpcResponse<M>);
            }
          },
        );
      } catch (error) {
        clientLease.release();
        reject(error);
        return;
      }
      if (longPoll && !completed && onCancelled) {
        removeCancellationListener = onCancelled(() => call.cancel());
        if (cancelled()) call.cancel();
      } else if (longPoll && !completed) {
        cancellationPoll = setInterval(() => {
          if (!cancelled()) return;
          clearInterval(cancellationPoll);
          call.cancel();
        }, 25);
      }
    });
  }

  private async pollAcrossOwners<M extends MatchingPollMethodName>(
    methodName: M,
    request: MatchingRpcRequest<M>,
    cancelled: () => boolean,
    preferredAddress: string,
    owners: MatchingPartitionOwner[],
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    onCancelled?: OnRpcCancelled,
    trackTarget?: (address: string) => void,
  ): Promise<MatchingRpcResponse<M> | undefined> {
    if (cancelled()) return undefined;
    const queueKey = this.queueKey(namespaceId, taskQueue, taskQueueType);
    const lateTaskKey = this.lateTaskKey(methodName, namespaceId, taskQueue, taskQueueType, request);
    // Late tasks are keyed by method name (see lateTaskKey), so they are always responses of `methodName`.
    const buffered = this.takeLateTask(lateTaskKey) as MatchingRpcResponse<M> | undefined;
    if (buffered) return buffered;
    const initialAddresses = [...new Set([preferredAddress, ...owners.map(owner => owner.address)])];
    return new Promise((resolve, reject) => {
      let settled = false;
      let pending = 0;
      let refreshingOwners = false;
      let lastUnavailable: unknown;
      const settledCancellation = new AbortController();
      const callOnCancelled: OnRpcCancelled | undefined = onCancelled
        ? listener => {
          const abortListener = (): void => listener();
          settledCancellation.signal.addEventListener('abort', abortListener, { once: true });
          const removeUpstreamListener = onCancelled(listener);
          return () => {
            settledCancellation.signal.removeEventListener('abort', abortListener);
            removeUpstreamListener();
          };
        }
        : undefined;
      const inFlight = new Set<string>();
      const failed = new Map<string, unknown>();
      const attempts = new Map<string, number>();

      const receiveLateTask = (response: MatchingPollResponse): boolean => {
        if (settled || cancelled()) return false;
        finish(response as MatchingRpcResponse<M>);
        return true;
      };
      const receivers = this.lateTaskReceivers.get(lateTaskKey) ?? new Set();
      receivers.add(receiveLateTask);
      this.lateTaskReceivers.set(lateTaskKey, receivers);

      const finish = (response?: MatchingRpcResponse<M>, error?: unknown): void => {
        if (settled) return;
        settled = true;
        receivers.delete(receiveLateTask);
        if (receivers.size === 0 && this.lateTaskReceivers.get(lateTaskKey) === receivers) {
          this.lateTaskReceivers.delete(lateTaskKey);
        }
        settledCancellation.abort();
        if (error !== undefined) reject(error);
        else resolve(response);
      };

      const finishIfIdle = (): void => {
        if (settled || pending > 0 || refreshingOwners) return;
        if (cancelled()) {
          finish();
        } else if (failed.size > 0) {
          finish(undefined, lastUnavailable ?? failed.values().next().value);
        } else {
          finish({});
        }
      };

      const launch = (addresses: readonly string[]): void => {
        for (const address of addresses) {
          if (settled || cancelled()) break;
          if (inFlight.has(address) || (attempts.get(address) ?? 0) >= 2) continue;
          attempts.set(address, (attempts.get(address) ?? 0) + 1);
          inFlight.add(address);
          pending += 1;
          trackTarget?.(address);
          void this.unary(methodName, request, () => cancelled() || settled, true, address, callOnCancelled)
            .then(response => {
              failed.delete(address);
              if (!matchingPollResponseHasTask(methodName, response)) return;
              // Only one owner may deliver to this poll. Any other host that started a task before it
              // observed the cancellation hands it on rather than losing it until its timeout.
              if (!settled && !cancelled()) finish(response);
              else this.handOffLateTask(lateTaskKey, response!);
            })
            .catch(error => {
              if (settled || cancelled()) return;
              if (Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) {
                finish(undefined, error);
                return;
              }
              failed.set(address, error);
              lastUnavailable = error;
              if (refreshingOwners) return;
              this.partitionOwnerCache.delete(queueKey);
              refreshingOwners = true;
              void this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType)
                .then(refreshedOwners => {
                  if (settled) return;
                  const refreshedAddresses = [...new Set(refreshedOwners.map(owner => owner.address))];
                  const activeAddresses = new Set(refreshedAddresses);
                  for (const failedAddress of failed.keys()) {
                    if (!activeAddresses.has(failedAddress)) failed.delete(failedAddress);
                  }
                  launch(refreshedAddresses);
                })
                .catch(() => undefined)
                .finally(() => {
                  refreshingOwners = false;
                  finishIfIdle();
                });
            })
            .finally(() => {
              inFlight.delete(address);
              pending -= 1;
              finishIfIdle();
            });
        }
      };

      launch(initialAddresses);
      finishIfIdle();
    });
  }

  private async pollOwner(
    namespaceId: string,
    request: TaskPollRequest,
    taskQueueType: number,
    pollerId: string,
  ): Promise<{ address: string; owners: MatchingPartitionOwner[]; partitionId: number }> {
    const taskQueue = String(request.taskQueue?.name ?? '');
    const workerInstanceKey = String(request.workerInstanceKey ?? '');
    const owners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const partitionId = matchingPollPartitionIndex(namespaceId, taskQueue, taskQueueType, pollerId, workerInstanceKey);
    const owner = owners.find(candidate => candidate.partitionId === partitionId);
    if (!owner) throw new Error(`Matching partition ${partitionId} has no registered owner`);
    return { address: owner.address, owners, partitionId };
  }

  private async unaryWithPartitionOwnerFailover<M extends MatchingPollMethodName>(
    methodName: M,
    request: MatchingRpcRequest<M>,
    cancelled: () => boolean,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    onCancelled?: OnRpcCancelled,
    trackTarget?: (address: string) => void,
    initialOwners?: readonly MatchingPartitionOwner[],
  ): Promise<MatchingRpcResponse<M> | undefined> {
    const ownerForPartition = (owners: readonly MatchingPartitionOwner[]): MatchingPartitionOwner | undefined =>
      owners.find(owner => owner.partitionId === partitionId);
    const owners = initialOwners ?? await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const owner = ownerForPartition(owners);
    if (!owner) throw new Error(`Matching partition ${partitionId} has no registered owner`);
    trackTarget?.(owner.address);
    try {
      return await this.unary(methodName, request, cancelled, true, owner.address, onCancelled);
    } catch (error) {
      if (cancelled() || Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw error;
      this.partitionOwnerCache.delete(this.queueKey(namespaceId, taskQueue, taskQueueType));
      const updatedOwners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType).catch(() => []);
      const updatedOwner = ownerForPartition(updatedOwners);
      if (!updatedOwner || updatedOwner.address === owner.address) throw error;
      trackTarget?.(updatedOwner.address);
      return this.unary(methodName, request, cancelled, true, updatedOwner.address, onCancelled);
    }
  }

  private async unaryWithOwnerFailover<M extends MatchingRpcMethodName>(
    methodName: M,
    request: MatchingRpcRequest<M>,
    cancelled: () => boolean,
    longPoll: boolean,
    targetAddress: string,
    owners: MatchingPartitionOwner[],
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<MatchingRpcResponse<M> | undefined> {
    try {
      return await this.unary(methodName, request, cancelled, longPoll, targetAddress);
    } catch (error) {
      if (cancelled() || Number((error as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw error;
      this.partitionOwnerCache.delete(this.queueKey(namespaceId, taskQueue, taskQueueType));
      const updatedOwners = await this.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType).catch(() => []);
      const targets = [...new Set([
        ...updatedOwners.map(owner => owner.address),
        ...owners.map(owner => owner.address),
        ...this.bootstrapAddresses,
      ])].filter(address => address !== targetAddress);
      let lastError: unknown = error;
      for (const target of targets) {
        if (cancelled()) return undefined;
        try {
          return await this.unary(methodName, request, cancelled, longPoll, target);
        } catch (retryError) {
          lastError = retryError;
          if (Number((retryError as { code?: unknown } | null)?.code) !== status.UNAVAILABLE) throw retryError;
        }
      }
      throw lastError;
    }
  }

}
