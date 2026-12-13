import type { ActivityExecutionPrincipalRecord, MatchingTaskSnapshot, NewTask, SpeculativeWorkflowTask } from '../domain.js';
import type { AsyncTaskEligibility, NativeAsyncEventStore } from '../persistence/store.js';
import type { RpcCallContext } from '../transport/grpc.js';
import { monotonicNow } from '../timers.js';
import type {
  RecordActivityTaskStartedRequest,
  RecordNexusTaskStartedRequest,
  RecordWorkflowTaskStartedRequest,
} from '../history/history-client.js';
import type { temporal as TemporalProto } from '@temporalio/proto';
import type {
  ActivityTaskPollRequest,
  DispatchNexusTaskResponse,
  DispatchWorkerCommandResponse,
  FrontendPollResponse,
  NexusDispatchRequest,
  NexusRequest,
  NexusResponse,
  NexusTaskPollRequest,
  NexusTaskPollResponse,
  TaskPollRequest,
  WorkflowTaskPollRequest,
} from './matching-rpc-types.js';

export type OnRpcCancelled = NonNullable<RpcCallContext['onCancelled']>;

export interface MatchingTaskPollOptions {
  namespaceId: string;
  taskQueue: string;
  alternateTaskQueues?: string[];
  kind: NewTask['kind'] | NewTask['kind'][];
  owner: string;
  cancelled: () => boolean;
  queueConfigForTaskQueue?: (taskQueue: string, kind: NewTask['kind']) =>
    Record<string, unknown> | Promise<Record<string, unknown>>;
  buildStartedEvent: Parameters<NativeAsyncEventStore['leaseTaskAndAppendHistory']>[5];
  leaseMs?: Parameters<NativeAsyncEventStore['leaseTaskAndAppendHistory']>[4];
  canLease?: AsyncTaskEligibility;
  leaseSpeculativeWorkflowTask?: (canLease?: AsyncTaskEligibility) => Awaited<ReturnType<NativeAsyncEventStore['leaseTaskAndAppendHistory']>> |
    Promise<Awaited<ReturnType<NativeAsyncEventStore['leaseTaskAndAppendHistory']>>>;
  appendStartedEvent?: boolean;
}

export interface MatchingPollClient {
  pollWorkflowTaskQueue(
    namespaceId: string,
    request: WorkflowTaskPollRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<FrontendPollResponse>;
  pollActivityTaskQueue(
    namespaceId: string,
    request: ActivityTaskPollRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
    principal?: ActivityExecutionPrincipalRecord,
  ): Promise<FrontendPollResponse>;
  pollNexusTaskQueue(
    namespaceId: string,
    request: NexusTaskPollRequest,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<FrontendPollResponse | NexusTaskPollResponse>;
  dispatchWorkerCommand(
    namespaceId: string,
    taskQueue: string,
    request: NexusRequest,
    timeoutMs: number,
  ): Promise<DispatchWorkerCommandResponse>;
  respondWorkerCommand(
    namespaceId: string,
    taskQueue: string,
    dispatchId: string,
    responsePayload?: Uint8Array,
    failureJson?: string,
  ): Promise<void>;
  dispatchNexusTask(
    namespaceId: string,
    taskQueue: string,
    request: NexusDispatchRequest,
    timeoutMs: number,
    signal?: AbortSignal,
    operationTimeoutMs?: number,
  ): Promise<DispatchNexusTaskResponse>;
  respondNexusTaskDispatch(
    namespaceId: string,
    taskQueue: string,
    dispatchId: string,
    response?: NexusResponse,
    failureJson?: string,
  ): Promise<void>;
  cancelWorkerPolls(
    namespaceId: string,
    taskQueues: string[],
    taskQueueTypes: number[],
    identity: string,
    workerInstanceKey?: string,
  ): Promise<void>;
  syncTaskQueueTask(snapshot: MatchingTaskSnapshot): Promise<void>;
  addSpeculativeWorkflowTask(task: SpeculativeWorkflowTask): Promise<void>;
  getTaskQueueUserData?(namespaceId: string, taskQueue: string, taskQueueType: number): Promise<Uint8Array | undefined>;
  syncWorkerDeploymentTaskQueueData?(request: {
    namespaceId: string;
    taskQueue: string;
    taskQueueType: number;
    deploymentName: string;
    routingConfig?: Uint8Array;
    upsertBuildIds?: string[];
    forgetBuildIds?: string[];
    removeDeployment?: boolean;
  }): Promise<void>;
  getTaskQueuePartitionOwners(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<import('./matching-partition-ownership.js').MatchingPartitionOwner[]>;
  getTaskQueuePartitionDiagnostics(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    workerCommands?: boolean,
  ): Promise<{
    approximateBacklogCount: number;
    approximateBacklogAgeMs: number;
    tasksAddRate: number;
    tasksDispatchRate: number;
    pollers: import('./matching-task-store.js').MatchingTaskQueuePartitionPoller[];
  }>;
  close(): void;
}

export interface HistoryTaskStartClient {
  recordWorkflowTaskStarted(
    request: RecordWorkflowTaskStartedRequest,
  ): Promise<TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueResponse>;
  pollSpeculativeWorkflowTask(
    namespaceId: string,
    taskQueue: string,
    pollRequest: TaskPollRequest,
    workflowExecution: { workflowId: string; runId: string },
  ): Promise<TemporalProto.api.workflowservice.v1.IPollWorkflowTaskQueueResponse>;
  recordActivityTaskStarted(
    request: RecordActivityTaskStartedRequest,
  ): Promise<TemporalProto.api.workflowservice.v1.IPollActivityTaskQueueResponse>;
  recordNexusTaskStarted(
    request: RecordNexusTaskStartedRequest,
  ): Promise<TemporalProto.api.workflowservice.v1.IPollNexusTaskQueueResponse>;
  close(): void;
}

type MatchingTaskStore = Pick<NativeAsyncEventStore, 'leaseTaskAndAppendHistory'>;

interface WorkerPollShutdown {
  sequence: number;
  cancelledAtMonotonicMs: number;
}

const workerPollShutdownMaxEntries = 10_000;
const workerPollShutdownMinRetentionMs = 120_000;

export class TemporalMatchingService {
  // Each cancellation is stamped with a process-wide, strictly increasing sequence number. A poll is
  // cancelled when a newer stamp than the one current at its start appears, so evicting an entry can
  // never spuriously cancel a poll; it can only forget a cancellation that every affected poll has
  // already observed or outlived.
  private readonly workerPollShutdowns = new Map<string, WorkerPollShutdown>();
  private workerPollShutdownSequence = 0;
  private readonly workerPollShutdownRetentionMs: number;

  constructor(
    private readonly store: MatchingTaskStore,
    private readonly pollTimeoutMs = 50_000,
  ) {
    this.workerPollShutdownRetentionMs = Math.max(workerPollShutdownMinRetentionMs, pollTimeoutMs * 2);
  }

  async pollTask(
    options: MatchingTaskPollOptions,
  ): Promise<Awaited<ReturnType<NativeAsyncEventStore['leaseTaskAndAppendHistory']>>> {
    const deadline = monotonicNow() + this.pollTimeoutMs;
    const kinds = Array.isArray(options.kind) ? options.kind : [options.kind];
    const taskQueues = [...new Set([options.taskQueue, ...(options.alternateTaskQueues ?? [])].filter(Boolean))];
    while (!options.cancelled() && monotonicNow() < deadline) {
      for (const taskQueue of taskQueues) {
        for (const taskKind of kinds) {
          const queueConfigOverrides = options.queueConfigForTaskQueue
            ? await options.queueConfigForTaskQueue(taskQueue, taskKind)
            : undefined;
          const task = await this.store.leaseTaskAndAppendHistory(
            options.namespaceId,
            taskQueue,
            taskKind,
            options.owner,
            options.leaseMs ?? 60_000,
            options.buildStartedEvent,
            options.canLease,
            options.appendStartedEvent ?? true,
            queueConfigOverrides,
          );
          if (task) return task;
          if (taskQueue === options.taskQueue && taskKind === 'workflow' && options.leaseSpeculativeWorkflowTask) {
            const speculative = await options.leaseSpeculativeWorkflowTask(options.canLease);
            if (speculative) return speculative;
          }
        }
      }
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    return undefined;
  }

  workerPollCancellation(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    transportCancelled: () => boolean,
    workerInstanceKey = '',
  ): () => boolean {
    const keys = [
      this.workerPollKey(namespaceId, taskQueue, taskQueueType, identity),
      this.workerPollKey(namespaceId, taskQueue, taskQueueType, '*'),
      ...(workerInstanceKey ? [this.workerInstancePollKey(namespaceId, taskQueue, taskQueueType, workerInstanceKey)] : []),
    ];
    this.evictWorkerPollShutdowns(monotonicNow());
    const startedAfter = this.workerPollShutdownSequence;
    return () => transportCancelled() ||
      keys.some(key => (this.workerPollShutdowns.get(key)?.sequence ?? 0) > startedAfter);
  }

  cancelWorkerPolls(
    namespaceId: string,
    taskQueues: string[],
    taskQueueTypes: number[],
    identity: string,
    workerInstanceKey = '',
  ): void {
    const now = monotonicNow();
    this.evictWorkerPollShutdowns(now);
    for (const taskQueue of taskQueues) {
      for (const taskQueueType of taskQueueTypes) {
        if (identity) {
          this.recordWorkerPollShutdown(this.workerPollKey(namespaceId, taskQueue, taskQueueType, identity), now);
        }
        if (workerInstanceKey) {
          this.recordWorkerPollShutdown(
            this.workerInstancePollKey(namespaceId, taskQueue, taskQueueType, workerInstanceKey), now,
          );
        }
      }
    }
  }

  /** Number of retained cancellation records; exposed for leak regression tests. */
  get retainedWorkerPollShutdownCount(): number {
    return this.workerPollShutdowns.size;
  }

  private recordWorkerPollShutdown(key: string, nowMonotonicMs: number): void {
    this.workerPollShutdownSequence += 1;
    this.workerPollShutdowns.delete(key);
    this.workerPollShutdowns.set(key, {
      sequence: this.workerPollShutdownSequence,
      cancelledAtMonotonicMs: nowMonotonicMs,
    });
    while (this.workerPollShutdowns.size > workerPollShutdownMaxEntries) {
      const oldestKey = this.workerPollShutdowns.keys().next().value;
      if (oldestKey === undefined) break;
      this.workerPollShutdowns.delete(oldestKey);
    }
  }

  private evictWorkerPollShutdowns(nowMonotonicMs: number): void {
    // Entries are kept in cancellation order, so expired ones are always at the front.
    for (const [key, shutdown] of this.workerPollShutdowns) {
      if (nowMonotonicMs - shutdown.cancelledAtMonotonicMs < this.workerPollShutdownRetentionMs) break;
      this.workerPollShutdowns.delete(key);
    }
  }

  private workerPollKey(namespaceId: string, taskQueue: string, taskQueueType: number, identity: string): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType, identity]);
  }

  private workerInstancePollKey(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
  ): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType, 'workerInstanceKey', workerInstanceKey]);
  }
}
