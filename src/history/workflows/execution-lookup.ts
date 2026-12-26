/**
 * Shared lookups and guards: workflow keys, task-start transaction checks, execution resolution, shard ownership,
 * workflow-task timeouts and scheduled events, workflow event time, and the next workflow task after an append.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: none.
 */
import { status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import {
  HistoryShardOwnershipLostError,
  type NewTask,
  type NamespaceRecord,
  type WorkflowKey,
  type WorkflowRecord,
} from '../../domain.js';
import type { AsyncTaskStartTransactionContext, TaskStartTransactionContext } from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
  type WorkflowTaskHistorySummary,
} from '../events.js';
import { RpcError } from '../../transport/grpc.js';
import { durationSeconds, required, timestampMilliseconds } from '../workflow-service-helpers.js';
import { internalNexusHttpWorkflowType, standaloneNexusWorkflowType } from '../nexus/nexus-history.js';
import { workflowHistoryShardId } from '../history-shards.js';
import { workflowTaskStartToCloseTimeout } from '../workflow-task-retry-timeout.js';
import {
  historyState,
  standaloneActivityWorkflowType,
  workflowStartDelayDeadline,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/**
 * A request that names a workflow execution: most WorkflowService requests carry it as `execution`, the
 * signal, cancel, terminate and similar requests as `workflowExecution`.
 */
export interface ExecutionLookupRequest {
  namespace?: string | null | undefined;
  execution?: Temporal.api.common.v1.IWorkflowExecution | null | undefined;
  workflowExecution?: Temporal.api.common.v1.IWorkflowExecution | null | undefined;
}

/** Members of TemporalWorkflowService that ExecutionLookup uses; see WorkflowServiceHost. */
export type ExecutionLookupHost = Pick<WorkflowServiceHost,
  'asyncStore' | 'clusterRuntimeInfo' | 'workflowTaskCompletionPaginationConfigProvider'>;

export class ExecutionLookup {
  constructor(private readonly host: ExecutionLookupHost) {}

  requiredTaskStartTransaction(transaction?: TaskStartTransactionContext): TaskStartTransactionContext {
    if (!transaction) throw new Error('Task-start operation is missing its persistence transaction context');
    return transaction;
  }

  requiredAsyncTaskStartTransaction(
    transaction?: AsyncTaskStartTransactionContext,
  ): AsyncTaskStartTransactionContext {
    if (!transaction) throw new Error('Task-start operation is missing its persistence transaction context');
    return transaction;
  }

  async resolveExecutionAsync(request: ExecutionLookupRequest): Promise<{ namespace: NamespaceRecord; record: WorkflowRecord }> {
    const namespaceName = required(request.namespace, 'namespace');
    const namespace = await this.host.asyncStore.getNamespaceByName(namespaceName);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName} was not found`);
    const workflowId = required(request.execution?.workflowId ?? request.workflowExecution?.workflowId, 'execution.workflowId');
    const runId = request.execution?.runId ?? request.workflowExecution?.runId;
    const record = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId} was not found`);
    return { namespace, record };
  }

  key(value: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>): WorkflowKey {
    return { namespaceId: value.namespaceId, workflowId: value.workflowId, runId: value.runId };
  }

  workflowExecutionKey(key: WorkflowKey): string {
    return JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
  }

  async assertWorkflowShardOwnership(workflow: WorkflowRecord): Promise<void> {
    const shardId = workflow.historyShardId ?? workflowHistoryShardId(
      workflow.namespaceId,
      workflow.workflowId,
      this.host.clusterRuntimeInfo.historyShardCount,
    );
    if (!await this.host.asyncStore.ownsHistoryShard(shardId)) throw new HistoryShardOwnershipLostError(shardId);
  }

  workflowTaskTimeoutFromHistory(history: readonly Uint8Array[]): { seconds: number; nanos: number } {
    return this.workflowTaskTimeoutFromStart(history.find(data => historyEventId(data) === 1));
  }

  private workflowTaskTimeoutFromStart(started: Uint8Array | undefined): { seconds: number; nanos: number } {
    const configured = started ? eventAttributes(started, 'workflowExecutionStartedEventAttributes')?.workflowTaskTimeout : undefined;
    // Decoded seconds are Long objects; normalize to plain numbers, as the return type promises.
    return configured ? durationSeconds(durationMilliseconds(configured)) : durationSeconds(10_000);
  }

  async workflowTaskScheduledEvent(
    eventId: number,
    record: WorkflowRecord,
    attempt = 1,
    timeout?: { seconds?: number; nanos?: number },
    eventTime = Date.now(),
  ): Promise<Uint8Array> {
    // Only the start event carries the run's task timeout. Avoid copying or loading the entire history.
    const defaultTimeout = timeout ?? this.workflowTaskTimeoutFromStart(
      await this.host.asyncStore.getHistoryEvent(this.key(record), 1),
    );
    const startToCloseTimeout = workflowTaskStartToCloseTimeout(
      defaultTimeout, record, eventId, attempt,
      this.host.workflowTaskCompletionPaginationConfigProvider.workflowTaskRetryMaxIntervalMs(),
    );
    // As in Temporal (CurrentTaskQueue): a task for a workflow with a sticky queue is scheduled there.
    // Callers that clear the sticky queue in the same write pass the record without it.
    const taskQueue = record.stickyTaskQueue
      ? { name: record.stickyTaskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_STICKY, normalName: record.taskQueue }
      : { name: record.taskQueue, kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL };
    return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {
      taskQueue,
      startToCloseTimeout,
      attempt,
    }, eventTime);
  }

  workflowEventTime(record: WorkflowRecord, history: Uint8Array[]): number {
    const latest = history.at(-1);
    return Math.max(Date.now(), latest ? timestampMilliseconds(decodeHistoryEvent(latest).eventTime) : record.startTime);
  }

  /**
   * Returns the Workflow Task to schedule after appending events, or none when a task is already
   * pending. `scheduledEventId` must be the ID of the WorkflowTaskScheduled event the caller appends;
   * it defaults to the event after one appended event, which callers that append more must override.
   */
  nextWorkflowTask(
    record: WorkflowRecord,
    history: readonly Uint8Array[] | WorkflowTaskHistorySummary,
    key: WorkflowKey,
    scheduledEventId = record.nextEventId + 1,
    bypassWorkflowStartDelay = false,
  ): NewTask[] {
    let workflowTaskState: 'none' | 'scheduled' | 'started';
    let startDelayDeadline: number | undefined;
    if ('workflowTaskState' in history) {
      workflowTaskState = history.workflowTaskState;
      startDelayDeadline = history.startDelayDeadline;
    } else {
      workflowTaskState = historyState(history);
      startDelayDeadline = workflowStartDelayDeadline(history);
    }
    if (record.workflowType === standaloneActivityWorkflowType || record.workflowType === internalNexusHttpWorkflowType ||
      record.workflowType === standaloneNexusWorkflowType ||
      record.status !== 'running' || record.transientWorkflowTask || workflowTaskState !== 'none') return [];
    if (!bypassWorkflowStartDelay && startDelayDeadline !== undefined && startDelayDeadline > Date.now()) return [];
    return [{ ...this.key(key), kind: 'workflow', taskQueue: record.taskQueue, scheduledEventId }];
  }
}
