/**
 * Pure helpers, constants and types shared by TemporalWorkflowService and its components: command-failure causes and
 * command-sequence validation, protobuf Duration normalization and activity timeouts, retry policies, task
 * priorities, workflow-heartbeat notification inputs, namespace descriptions, Worker Deployment routing types, and
 * the runtime-info defaults.
 *
 * State: none (module constants only). Loading the module asserts that every Temporal command type has a
 * workflow-task failure cause.
 */
import { status } from '@grpc/grpc-js';
import type { google, temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import { compareStringsOrdinal } from '../../string-order.js';
import { maximumTemporalDurationMs } from '../../temporal-duration.js';
import type {
  ActivityExecutionStateRecord,
  ActivityPauseRecord,
  LeasedTask,
  NewTask,
  NamespaceRecord,
  WorkerDeploymentVersionRecord,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowRecord,
  WorkflowSortValue,
  WorkflowStatus,
} from '../../domain.js';
import type { NativeAsyncEventStore } from '../../persistence/store.js';
import type { WorkflowExecutionLimits } from '../workflow-task-completion-pagination.js';
import {
  activityOutcomeAttributes,
  activityScheduleIdentity,
  closedActivityScheduledEventId,
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  ExecutionStatus,
  historyEvent,
  historyEventHeader,
  historyEventId,
  historyEventsWithIds,
  isWorkflowTaskInputHistoryEvent,
  pendingFirstWorkflowTaskBackoff,
  timestamp,
  workflowTaskHistoryState,
} from '../events.js';
import type { OutgoingRequest, ProtoMessage } from '../../transport/proto-types.js';
import { RpcError } from '../../transport/grpc.js';
import {
  durationSeconds,
  historyEventType,
  timestampMilliseconds,
  validateNonNegativeProtobufDuration,
} from '../workflow-service-helpers.js';
import { DEFAULT_HISTORY_SHARD_COUNT } from '../history-shards.js';
import { syntheticWorkflowTypes } from '../../chasm/archetypes.js';
import { isValidMatchingTaskFairnessWeight } from '../../matching/matching-task-store.js';
import type { CancellableTimeout } from '../../timers.js';
import type { WorkflowUpdateHistoryIndex } from '../workflow-update-protocol.js';
import type { WorkerDeploymentTarget } from '../worker-deployment-target.js';

export type { WorkerDeploymentTarget };

export const adminWorkflowExecutionStates = (temporal as unknown as {
  lookupEnum(name: string): { values: Record<string, number> };
}).lookupEnum('server.api.enums.v1.WorkflowExecutionState').values as {
  WORKFLOW_EXECUTION_STATE_RUNNING: number;
  WORKFLOW_EXECUTION_STATE_COMPLETED: number;
};

export const CommandType = temporal.api.enums.v1.CommandType;
export const workflowExecutionListReadConcurrency = 8;
export const taskQueueVersionReadConcurrency = 8;
export const PendingActivityState = temporal.api.enums.v1.PendingActivityState;
export const TimeoutType = temporal.api.enums.v1.TimeoutType;
export const RetryState = temporal.api.enums.v1.RetryState;
export const WorkflowTaskFailedCause = temporal.api.enums.v1.WorkflowTaskFailedCause;
export const goZeroTimestampNanoseconds = -62_135_596_800_000_000_000n;

export function matchingTaskQueueTypeForKind(kind: NewTask['kind']): number {
  const taskQueueTypes = temporal.api.enums.v1.TaskQueueType;
  if (kind === 'activity') return taskQueueTypes.TASK_QUEUE_TYPE_ACTIVITY;
  if (kind.startsWith('nexus')) {
    return taskQueueTypes.TASK_QUEUE_TYPE_NEXUS;
  }
  return taskQueueTypes.TASK_QUEUE_TYPE_WORKFLOW;
}

const workflowTaskCommandFailureCauses: Record<number, number> = {
  [CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_START_TIMER]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_TIMER_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_CANCEL_TIMER]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CANCEL_TIMER_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_RECORD_MARKER]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_RECORD_MARKER_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_COMPLETE_WORKFLOW_EXECUTION_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_FAIL_WORKFLOW_EXECUTION_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CANCEL_WORKFLOW_EXECUTION_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CONTINUE_AS_NEW_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SIGNAL_WORKFLOW_EXECUTION_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SEARCH_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_PROTOCOL_MESSAGE]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE,
  [CommandType.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_MODIFY_WORKFLOW_PROPERTIES_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES,
  [CommandType.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION]: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES,
};

const unsupportedWorkflowCommandTypes = Object.entries(CommandType)
  .filter(([name, value]) => name.startsWith('COMMAND_TYPE_') &&
    typeof value === 'number' &&
    value !== CommandType.COMMAND_TYPE_UNSPECIFIED &&
    !Object.prototype.hasOwnProperty.call(workflowTaskCommandFailureCauses, value))
  .map(([name]) => name);
if (unsupportedWorkflowCommandTypes.length > 0) {
  throw new Error(`WorkflowService is missing command handling for ${unsupportedWorkflowCommandTypes.join(', ')}`);
}

export class WorkflowTaskCommandFailureError extends RpcError {
  constructor(code: number, message: string, readonly failedCause: number, readonly terminateWorkflow = false) {
    super(code, message);
  }
}

export function workflowTaskCommandFailure(
  commandType: unknown,
  error: unknown,
): { cause: number; message: string; terminateWorkflow: boolean } | undefined {
  if (error instanceof WorkflowTaskCommandFailureError) {
    return { cause: error.failedCause, message: error.message, terminateWorkflow: error.terminateWorkflow };
  }
  if (!(error instanceof RpcError)) return undefined;
  const isCommandError = error.code === status.INVALID_ARGUMENT || error.code === status.FAILED_PRECONDITION ||
    (error.code === status.NOT_FOUND && Number(commandType) === CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION);
  if (!isCommandError) return undefined;
  const cause = workflowTaskCommandFailureCauses[Number(commandType)];
  if (cause === undefined) return undefined;
  return {
    cause,
    message: error.message,
    terminateWorkflow: false,
  };
}

const workflowCloseCommandTypes = new Set<number>([
  CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
  CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
  CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
  CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
]);

/**
 * As in Temporal (commandAttrValidator.validateCommandSequence): a close command must be the last
 * command; otherwise the completion is rejected before anything is recorded.
 */
export function validateWorkflowCommandSequence(
  commands: readonly Pick<Temporal.api.command.v1.ICommand, 'commandType'>[],
): void {
  const commandTypeNames = CommandType as unknown as Record<number, string>;
  let closeCommand: number | undefined;
  for (const command of commands) {
    if (closeCommand !== undefined) {
      throw new RpcError(status.INVALID_ARGUMENT, `invalid command sequence: [${commands.map(value =>
        commandTypeNames[Number(value.commandType ?? 0)] ?? String(value.commandType)).join(', ')}], command ${
        commandTypeNames[closeCommand] ?? String(closeCommand)} must be the last command.`);
    }
    const commandType = Number(command.commandType ?? 0);
    if (workflowCloseCommandTypes.has(commandType)) closeCommand = commandType;
  }
}

export class PendingTimerStartedEventIndex {
  private readonly pending = new Map<string, number>();
  private readonly timerIdByStartedEventId = new Map<number, string>();
  private processedEventCount = 0;

  constructor(private readonly history: readonly Uint8Array[]) {}

  get(timerId: string): number | undefined {
    while (this.processedEventCount < this.history.length) {
      const data = this.history[this.processedEventCount]!;
      this.processEvent(data);
      this.processedEventCount++;
    }
    return this.pending.get(timerId);
  }

  private processEvent(data: Uint8Array): void {
    const eventType = historyEventType(data);
    if (eventType === EventType.EVENT_TYPE_TIMER_STARTED) {
      const attrs = eventAttributes(data, 'timerStartedEventAttributes');
      const startedEventId = historyEventId(data);
      const startedTimerId = String(attrs?.timerId ?? '');
      this.pending.set(startedTimerId, startedEventId);
      this.timerIdByStartedEventId.set(startedEventId, startedTimerId);
      return;
    }
    if (eventType !== EventType.EVENT_TYPE_TIMER_FIRED && eventType !== EventType.EVENT_TYPE_TIMER_CANCELED) return;
    const attributeName = eventType === EventType.EVENT_TYPE_TIMER_FIRED
      ? 'timerFiredEventAttributes' : 'timerCanceledEventAttributes';
    const attrs = eventAttributes(data, attributeName);
    const startedEventId = Number(attrs?.startedEventId ?? 0);
    const startedTimerId = this.timerIdByStartedEventId.get(startedEventId);
    if (startedTimerId === undefined || startedTimerId !== String(attrs?.timerId ?? '')) return;
    this.timerIdByStartedEventId.delete(startedEventId);
    if (this.pending.get(startedTimerId) === startedEventId) this.pending.delete(startedTimerId);
  }
}

type WorkflowActivityHistoryEntry =
  | { kind: 'scheduled' }
  | { kind: 'started'; eventId: number; startedAt: number }
  | {
    kind: 'outcome';
    eventType: number;
    startedEventId: number;
    retryState: number;
    retryInProgress: boolean;
    eventId?: number;
    data?: Uint8Array;
  };

/** A task-local view of one activity's cancellation validation state. */
export interface WorkflowActivityCancellationState {
  scheduled: boolean;
  cancelRequested: boolean;
  pending: boolean;
  isRunning: boolean;
  /** The activity closed while the workflow task ran, and the event that says so is still buffered behind the task. */
  closeBuffered?: boolean;
  executionState?: ActivityExecutionStateRecord | undefined;
}

function isActivityOutcomeType(type: number): boolean {
  return type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
    type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
    type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT ||
    type === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED;
}

/** Full History is numbered from one. Partial histories may put the schedule at a different offset. */
export function activityScheduledEvent(history: readonly Uint8Array[], scheduledEventId: number): Uint8Array | undefined {
  const indexed = history[scheduledEventId - 1];
  if (indexed) {
    const { eventId, eventType } = historyEventHeader(indexed);
    if (eventId === scheduledEventId) return eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED ? indexed : undefined;
  }
  return history.find(data => historyEventId(data) === scheduledEventId &&
    historyEventType(data) === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED);
}

/** A cancellation can only follow its schedule. Skip unrelated activity payloads, including results. */
export function latestActivityCancelRequest(
  history: readonly Uint8Array[],
  scheduledEventId: number,
): Uint8Array | undefined {
  for (let index = history.length - 1; index >= 0; index--) {
    const data = history[index]!;
    const { eventId, eventType } = historyEventHeader(data);
    if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED && eventId === scheduledEventId) break;
    if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED &&
      Number(eventAttributes(data, 'activityTaskCancelRequestedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId) {
      return data;
    }
  }
  return undefined;
}

/**
 * Scheduling and session routing need only open schedules. Drop closed schedules by event ID before decoding
 * any inputs. The same command batch can append cancellations and reuse an activity ID between lookups.
 */
export class PendingActivityIndex {
  private readonly schedules = new Map<number, Uint8Array>();
  private countsById?: Map<string, number>;
  private processed = 0;

  constructor(private readonly history: readonly Uint8Array[]) {}

  has(activityId: string): boolean {
    this.advance();
    if (!this.countsById) {
      this.countsById = new Map();
      for (const data of this.schedules.values()) {
        this.adjustCount(data, 1);
      }
    }
    return this.countsById.has(activityId);
  }

  sessionScheduledEventIds(): number[] {
    this.advance();
    const ids: number[] = [];
    for (const [id, data] of this.schedules) {
      if (activityScheduleIdentity(data).workflowSession) {
        ids.push(id);
      }
    }
    return ids;
  }

  private adjustCount(data: Uint8Array, delta: 1 | -1): void {
    if (!this.countsById) {
      return;
    }
    const id = activityScheduleIdentity(data).activityId;
    const count = (this.countsById.get(id) ?? 0) + delta;
    if (count === 0) {
      this.countsById.delete(id);
    } else {
      this.countsById.set(id, count);
    }
  }

  private advance(): void {
    for (; this.processed < this.history.length; this.processed++) {
      const data = this.history[this.processed]!;
      const { eventId, eventType } = historyEventHeader(data);
      if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        this.schedules.set(eventId, data);
        this.adjustCount(data, 1);
      } else if (this.schedules.size && isActivityOutcomeType(eventType)) {
        const id = closedActivityScheduledEventId(data, eventType);
        if (id === null) {
          continue;
        }
        const schedule = this.schedules.get(id);
        if (schedule) {
          this.schedules.delete(id);
          this.adjustCount(schedule, -1);
        }
      }
    }
  }
}

/** Incrementally indexes scheduled activities, attempts, outcomes, and cancellation state for a workflow history. */
export class WorkflowActivityHistoryIndex {
  private readonly scheduledEventIds = new Set<number>();
  private readonly cancelRequestedScheduledEventIds = new Set<number>();
  private readonly entriesByScheduledEventId = new Map<number, WorkflowActivityHistoryEntry[]>();
  private readonly scheduledEventsByScheduledEventId = new Map<number, Uint8Array>();
  private readonly scheduledAttributesByScheduledEventId = new Map<number, Temporal.api.history.v1.IActivityTaskScheduledEventAttributes>();
  private readonly latestStartedEventsByScheduledEventId = new Map<number, Uint8Array>();
  private readonly latestOutcomeEventsByScheduledEventId = new Map<number, Uint8Array>();
  private readonly latestFailureOrTimeoutEventsByScheduledEventId = new Map<number, Uint8Array>();
  private readonly latestRetryEventsByScheduledEventId = new Map<number, Uint8Array>();
  private readonly latestStartedEventIds = new Map<number, number>();
  private readonly maximumStartedEventIds = new Map<number, number>();
  private readonly maximumClosedStartedEventIds = new Map<number, number>();
  private readonly maximumFailedStartedEventIds = new Map<number, number>();
  private latestWorkflowPauseEventId = 0;
  private latestWorkflowUnpauseEventId = 0;
  private processedEventCount = 0;

  constructor(private readonly history: readonly Uint8Array[]) {}

  hasScheduledEvent(scheduledEventId: number): boolean {
    this.processNewEvents();
    return this.scheduledEventIds.has(scheduledEventId);
  }

  hasCancelRequest(scheduledEventId: number): boolean {
    this.processNewEvents();
    return this.cancelRequestedScheduledEventIds.has(scheduledEventId);
  }

  scheduledEvent(scheduledEventId: number): Uint8Array | undefined {
    this.processNewEvents();
    return this.scheduledEventsByScheduledEventId.get(scheduledEventId);
  }

  /** See activityScheduledAt. */
  scheduledAt(scheduledEventId: number): number | undefined {
    const scheduledEvent = this.scheduledEvent(scheduledEventId);
    return scheduledEvent ? activityScheduledAt(this.history, scheduledEvent) : undefined;
  }

  scheduledAttributes(scheduledEventId: number): Temporal.api.history.v1.IActivityTaskScheduledEventAttributes | undefined {
    this.processNewEvents();
    return this.scheduledAttributesByScheduledEventId.get(scheduledEventId);
  }

  latestActivityStart(scheduledEventId: number): Uint8Array | undefined {
    this.processNewEvents();
    return this.latestStartedEventsByScheduledEventId.get(scheduledEventId);
  }

  latestActivityOutcome(scheduledEventId: number): Uint8Array | undefined {
    this.processNewEvents();
    return this.latestOutcomeEventsByScheduledEventId.get(scheduledEventId);
  }

  latestActivityFailureOrTimeout(scheduledEventId: number): Uint8Array | undefined {
    this.processNewEvents();
    return this.latestFailureOrTimeoutEventsByScheduledEventId.get(scheduledEventId);
  }

  latestActivityRetryEvent(scheduledEventId: number): Uint8Array | undefined {
    this.processNewEvents();
    return this.latestRetryEventsByScheduledEventId.get(scheduledEventId);
  }

  latestActivityResetTriggerEvent(scheduledEventId: number): Uint8Array | undefined {
    this.processNewEvents();
    const entries = this.entriesByScheduledEventId.get(scheduledEventId) ?? [];
    for (let index = entries.length - 1; index >= 0; index--) {
      const entry = entries[index]!;
      if (entry.kind === 'outcome' && (entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT ||
        entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED)) return entry.data;
    }
    return undefined;
  }

  activityRetryStateAfter(scheduledEventId: number, afterEventId: number): number | undefined {
    this.processNewEvents();
    const entries = this.entriesByScheduledEventId.get(scheduledEventId) ?? [];
    for (let index = entries.length - 1; index >= 0; index--) {
      const entry = entries[index]!;
      if (entry.kind === 'outcome' && entry.eventId !== undefined && entry.eventId > afterEventId &&
        (entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
          entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT)) return entry.retryState;
    }
    return undefined;
  }

  activityFailureOrTimeoutEvent(scheduledEventId: number, eventId: number): Uint8Array | undefined {
    this.processNewEvents();
    for (const entry of this.entriesByScheduledEventId.get(scheduledEventId) ?? []) {
      if (entry.kind === 'outcome' && entry.eventId === eventId) return entry.data;
    }
    return undefined;
  }

  workflowExecutionPauseRequested(): boolean {
    this.processNewEvents();
    return this.latestWorkflowPauseEventId > this.latestWorkflowUnpauseEventId;
  }

  activityStartCountBefore(scheduledEventId: number, eventId: number): number {
    this.processNewEvents();
    let count = 0;
    for (const entry of this.entriesByScheduledEventId.get(scheduledEventId) ?? []) {
      if (entry.kind === 'started' && entry.eventId < eventId) count++;
    }
    return count;
  }

  hasActivityAttemptResolutionAfter(scheduledEventId: number, eventId: number): boolean {
    this.processNewEvents();
    return (this.maximumStartedEventIds.get(scheduledEventId) ?? 0) > eventId ||
      (this.maximumFailedStartedEventIds.get(scheduledEventId) ?? 0) > eventId;
  }

  isPending(scheduledEventId: number, pause?: ActivityPauseRecord): boolean {
    this.processNewEvents();
    let pending = false;
    let lastStartedAt = 0;
    for (const entry of this.entriesByScheduledEventId.get(scheduledEventId) ?? []) {
      if (entry.kind === 'scheduled') {
        pending = true;
        lastStartedAt = 0;
      } else if (entry.kind === 'started') {
        if (pending) lastStartedAt = entry.startedAt;
      } else if (entry.kind === 'outcome' && pending) {
        if (entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED && pause &&
          pause.pausedAt >= lastStartedAt && pause.pausedAt > 0) continue;
        if ((entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
          entry.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) && entry.retryInProgress) {
          lastStartedAt = 0;
          continue;
        }
        pending = false;
      }
    }
    return pending;
  }

  isAttemptRunning(scheduledEventId: number): boolean {
    this.processNewEvents();
    const latestStartedEventId = this.latestStartedEventIds.get(scheduledEventId);
    return latestStartedEventId !== undefined &&
      (this.maximumClosedStartedEventIds.get(scheduledEventId) ?? 0) < latestStartedEventId;
  }

  private processNewEvents(): void {
    while (this.processedEventCount < this.history.length) {
      const data = this.history[this.processedEventCount]!;
      this.processEvent(data);
      this.processedEventCount++;
    }
  }

  private processEvent(data: Uint8Array): void {
    const eventType = historyEventType(data);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED) {
      this.latestWorkflowPauseEventId = historyEventId(data);
      return;
    }
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED) {
      this.latestWorkflowUnpauseEventId = historyEventId(data);
      return;
    }
    if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
      const attributes = eventAttributes(data, 'activityTaskScheduledEventAttributes');
      const scheduledEventId = historyEventId(data);
      this.scheduledEventsByScheduledEventId.set(scheduledEventId, data);
      if (attributes) this.scheduledAttributesByScheduledEventId.set(scheduledEventId, attributes);
      this.scheduledEventIds.add(scheduledEventId);
      this.appendEntry(scheduledEventId, { kind: 'scheduled' });
      return;
    }
    if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
      const event = decodeHistoryEvent(data);
      const attrs = event.activityTaskStartedEventAttributes;
      const scheduledEventId = Number(attrs?.scheduledEventId ?? 0);
      const eventId = historyEventId(data);
      this.latestStartedEventIds.set(scheduledEventId, eventId);
      if (eventId > (this.maximumStartedEventIds.get(scheduledEventId) ?? 0)) {
        this.maximumStartedEventIds.set(scheduledEventId, eventId);
      }
      this.latestStartedEventsByScheduledEventId.set(scheduledEventId, data);
      this.appendEntry(scheduledEventId, {
        kind: 'started',
        eventId,
        startedAt: timestampMilliseconds(event.eventTime),
      });
      return;
    }
    if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED) {
      const scheduledEventId = Number(eventAttributes(data, 'activityTaskCancelRequestedEventAttributes')?.scheduledEventId ?? 0);
      this.cancelRequestedScheduledEventIds.add(scheduledEventId);
      return;
    }
    if (!isActivityOutcomeType(eventType)) return;
    const attrs = activityOutcomeAttributes(data);
    const scheduledEventId = Number(attrs?.scheduledEventId ?? 0);
    const startedEventId = Number(attrs?.startedEventId ?? 0);
    const retryState = Number(attrs?.retryState ?? RetryState.RETRY_STATE_UNSPECIFIED);
    this.latestOutcomeEventsByScheduledEventId.set(scheduledEventId, data);
    if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
      eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) {
      this.latestFailureOrTimeoutEventsByScheduledEventId.set(scheduledEventId, data);
      if (Number(attrs?.retryState ?? RetryState.RETRY_STATE_UNSPECIFIED) === RetryState.RETRY_STATE_IN_PROGRESS) {
        this.latestRetryEventsByScheduledEventId.set(scheduledEventId, data);
      }
      if (startedEventId > (this.maximumFailedStartedEventIds.get(scheduledEventId) ?? 0)) {
        this.maximumFailedStartedEventIds.set(scheduledEventId, startedEventId);
      }
    }
    this.appendEntry(scheduledEventId, {
      kind: 'outcome',
      eventType,
      startedEventId,
      retryState,
      retryInProgress: retryState === RetryState.RETRY_STATE_IN_PROGRESS,
      ...(eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT ||
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED
        ? { eventId: historyEventId(data), data }
        : {}),
    });
    if (startedEventId > (this.maximumClosedStartedEventIds.get(scheduledEventId) ?? 0)) {
      this.maximumClosedStartedEventIds.set(scheduledEventId, startedEventId);
    }
  }

  private appendEntry(scheduledEventId: number, entry: WorkflowActivityHistoryEntry): void {
    let entries = this.entriesByScheduledEventId.get(scheduledEventId);
    if (!entries) {
      entries = [];
      this.entriesByScheduledEventId.set(scheduledEventId, entries);
    }
    entries.push(entry);
  }
}

/**
 * When an activity's schedule-to-close time starts to count: when it was scheduled or, for an activity that a workflow
 * reset carried into this run, when the reset created the run. As in Temporal (failInflightActivity), a reset long after
 * the activity was scheduled does not time it out at once.
 */
export function activityScheduledAt(history: readonly Uint8Array[], scheduledEvent: Uint8Array): number {
  const scheduledEventId = historyEventId(scheduledEvent);
  for (let index = history.length - 1; index >= 0; index -= 1) {
    const data = history[index]!;
    if (historyEventId(data) <= scheduledEventId) break;
    if (historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED &&
      eventAttributes(data, 'workflowTaskFailedEventAttributes')?.cause ===
        WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW) {
      return timestampMilliseconds(decodeHistoryEvent(data).eventTime);
    }
  }
  return timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime);
}

/** The activities, by scheduled event ID, that `events` (those buffered behind a workflow task, say) close. */
export function closedActivityScheduledEventIds(events: readonly Uint8Array[]): Set<number> {
  const closed = new Set<number>();
  for (const data of events) {
    if (!isActivityOutcomeType(historyEventType(data))) continue;
    const attributes = activityOutcomeAttributes(data);
    if (!attributes || Number(attributes.retryState ?? 0) === RetryState.RETRY_STATE_IN_PROGRESS) continue;
    closed.add(Number(attributes.scheduledEventId ?? 0));
  }
  return closed;
}

export function pendingTimerStartedEventId(history: readonly Uint8Array[], timerId: string): number | undefined {
  return new PendingTimerStartedEventIndex(history).get(timerId);
}

export type ProtoDurationValue = { seconds: number; nanos: number };

export const zeroProtoDuration = (): ProtoDurationValue => ({ seconds: 0, nanos: 0 });

export function normalizeProtoDuration(value: unknown, field: string): ProtoDurationValue | undefined {
  const duration = validateNonNegativeProtobufDuration(value, field);
  if (!duration) return undefined;
  const seconds = BigInt(duration.seconds);
  const nanos = duration.nanos;
  const maximumDurationSeconds = BigInt(maximumTemporalDurationMs / 1000);
  if (seconds > maximumDurationSeconds || seconds === maximumDurationSeconds && nanos > 0) {
    return { seconds: Number(maximumDurationSeconds), nanos: 0 };
  }
  return { seconds: Number(seconds), nanos };
}

export function normalizeTimerStartToFireTimeout(value: unknown): ProtoDurationValue | undefined {
  return normalizeProtoDuration(value, 'StartToFireTimeout');
}

function compareProtoDurations(left: ProtoDurationValue, right: ProtoDurationValue): number {
  return left.seconds === right.seconds ? left.nanos - right.nanos : left.seconds - right.seconds;
}

function minimumProtoDuration(left: ProtoDurationValue, right: ProtoDurationValue): ProtoDurationValue {
  return { ...(compareProtoDurations(left, right) <= 0 ? left : right) };
}

export function isPositiveProtoDuration(value: ProtoDurationValue): boolean {
  return value.seconds > 0 || value.seconds === 0 && value.nanos > 0;
}

export function normalizeActivityTimeouts(
  attributes: {
    scheduleToCloseTimeout?: unknown;
    scheduleToStartTimeout?: unknown;
    startToCloseTimeout?: unknown;
    heartbeatTimeout?: unknown;
  },
  workflowRunTimeoutValue: unknown,
): {
  scheduleToCloseTimeout: ProtoDurationValue;
  scheduleToStartTimeout: ProtoDurationValue;
  startToCloseTimeout: ProtoDurationValue;
  heartbeatTimeout: ProtoDurationValue;
} {
  let scheduleToCloseTimeout = normalizeProtoDuration(attributes.scheduleToCloseTimeout, 'ScheduleToCloseTimeout') ?? zeroProtoDuration();
  let scheduleToStartTimeout = normalizeProtoDuration(attributes.scheduleToStartTimeout, 'ScheduleToStartTimeout') ?? zeroProtoDuration();
  let startToCloseTimeout = normalizeProtoDuration(attributes.startToCloseTimeout, 'StartToCloseTimeout') ?? zeroProtoDuration();
  let heartbeatTimeout = normalizeProtoDuration(attributes.heartbeatTimeout, 'HeartbeatTimeout') ?? zeroProtoDuration();
  const workflowRunTimeout = normalizeProtoDuration(workflowRunTimeoutValue, 'WorkflowRunTimeout') ?? zeroProtoDuration();

  if (isPositiveProtoDuration(scheduleToCloseTimeout)) {
    scheduleToStartTimeout = isPositiveProtoDuration(scheduleToStartTimeout)
      ? minimumProtoDuration(scheduleToStartTimeout, scheduleToCloseTimeout)
      : { ...scheduleToCloseTimeout };
    startToCloseTimeout = isPositiveProtoDuration(startToCloseTimeout)
      ? minimumProtoDuration(startToCloseTimeout, scheduleToCloseTimeout)
      : { ...scheduleToCloseTimeout };
  } else if (isPositiveProtoDuration(startToCloseTimeout)) {
    scheduleToCloseTimeout = { ...workflowRunTimeout };
    if (!isPositiveProtoDuration(scheduleToStartTimeout)) scheduleToStartTimeout = { ...workflowRunTimeout };
  } else {
    throw new RpcError(status.INVALID_ARGUMENT,
      'a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the Activity');
  }

  if (isPositiveProtoDuration(workflowRunTimeout)) {
    scheduleToCloseTimeout = minimumProtoDuration(scheduleToCloseTimeout, workflowRunTimeout);
    scheduleToStartTimeout = minimumProtoDuration(scheduleToStartTimeout, workflowRunTimeout);
    startToCloseTimeout = minimumProtoDuration(startToCloseTimeout, workflowRunTimeout);
    heartbeatTimeout = minimumProtoDuration(heartbeatTimeout, workflowRunTimeout);
  }
  heartbeatTimeout = minimumProtoDuration(heartbeatTimeout, startToCloseTimeout);

  return { scheduleToCloseTimeout, scheduleToStartTimeout, startToCloseTimeout, heartbeatTimeout };
}

export const resetWorkflowTaskAttemptCauses = new Set<number>([
  WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW,
  WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_FAILOVER_CLOSE_COMMAND,
]);
export const ContinueAsNewInitiator = temporal.api.enums.v1.ContinueAsNewInitiator;
export const StartChildFailureCause = temporal.api.enums.v1.StartChildWorkflowExecutionFailedCause;
export const SignalExternalFailureCause = temporal.api.enums.v1.SignalExternalWorkflowExecutionFailedCause;
export const CancelExternalFailureCause = temporal.api.enums.v1.CancelExternalWorkflowExecutionFailedCause;
export const workflowTaskFailedCauseEnumValues = (temporal as unknown as {
  lookupEnum(name: string): { values: Record<string, number> };
}).lookupEnum('temporal.api.enums.v1.WorkflowTaskFailedCause').values;
export const timeoutTypeEnumValues = (temporal as unknown as {
  lookupEnum(name: string): { values: Record<string, number> };
}).lookupEnum('temporal.api.enums.v1.TimeoutType').values;
export function enumSymbolForValue(enumValues: Record<string, number>, value: unknown): string {
  const numericValue = Number(value);
  return Object.entries(enumValues).find(([, enumValue]) => enumValue === numericValue)?.[0] ?? String(value);
}
export const standaloneActivityWorkflowType = syntheticWorkflowTypes.standaloneActivity;
export const standaloneNexusCancellationReasonRequestType = 'nexus-cancel-reason';

export const activityExecutionQueryAttributes = new Set([
  'ActivityId', 'ActivityType', 'TaskQueue', 'ExecutionStatus', 'StartTime',
]);
export const nexusOperationQueryAttributes = new Set([
  'OperationId', 'Endpoint', 'Service', 'Operation', 'RequestId', 'ExecutionStatus',
  'StartTime', 'CloseTime', 'ExecutionTime', 'ExecutionDuration', 'StateTransitionCount', 'StateSizeBytes',
]);

export interface StandaloneExecutionQueryResult {
  record: WorkflowRecord;
  info: Record<string, unknown>;
  sortValues: Map<string, WorkflowSortValue>;
  cursor?: WorkflowListCursor;
}

export interface StandaloneExecutionQueryOptions {
  workflowType: string;
  localAttributes: ReadonlySet<string>;
  listInfos: (records: WorkflowRecord[]) => Promise<Record<string, unknown>[]>;
  queryValue: (info: Record<string, unknown>, record: WorkflowRecord, attributeName: string) =>
    string | number | boolean | undefined;
}
export const workerDeploymentTaskQueueBindingField = '__temporalWorkerDeploymentName';

export function failureIsRetryable(
  failure: Temporal.api.failure.v1.IFailure | null | undefined,
  nonRetryableTypes: string[],
): boolean {
  if (!failure) return true;
  if (failure.terminatedFailureInfo != null || failure.canceledFailureInfo != null) return false;

  const timeoutFailureInfo = failure.timeoutFailureInfo;
  if (timeoutFailureInfo) {
    const timeoutType = Number(timeoutFailureInfo.timeoutType);
    const failureType = timeoutType === TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE
      ? 'TemporalTimeout:StartToClose'
      : timeoutType === TimeoutType.TIMEOUT_TYPE_HEARTBEAT
        ? 'TemporalTimeout:Heartbeat'
        : undefined;
    return failureType !== undefined && !nonRetryableTypes.includes(failureType);
  }

  const serverFailureInfo = failure.serverFailureInfo;
  if (serverFailureInfo) return !serverFailureInfo.nonRetryable;

  const applicationFailureInfo = failure.applicationFailureInfo;
  if (applicationFailureInfo) {
    return !applicationFailureInfo.nonRetryable && !nonRetryableTypes.includes(String(applicationFailureInfo.type ?? ''));
  }
  return true;
}

export const terminalEvents = new Set([
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
]);

/** A protobuf Duration as decoded (Long seconds) or built in process (number seconds). */
export type DurationMessage = ProtoMessage<google.protobuf.IDuration>;

/** A RetryPolicy whose durations may have Long or number seconds, and whose fields may be explicitly undefined. */
export type RetryPolicyMessage = OutgoingRequest<ProtoMessage<Temporal.api.common.v1.IRetryPolicy>>;

/** Returns whichever of the two timeouts ends the run first (zero or unset means no limit). */
export function effectiveWorkflowRunTimeout<Run extends DurationMessage, Execution extends DurationMessage>(
  runTimeout: Run | null | undefined,
  executionTimeout: Execution | null | undefined,
): Run | Execution | null | undefined {
  const runTimeoutMs = durationMilliseconds(runTimeout);
  const executionTimeoutMs = durationMilliseconds(executionTimeout);
  if (executionTimeoutMs <= 0) return runTimeout;
  if (runTimeoutMs <= 0 || executionTimeoutMs < runTimeoutMs) return executionTimeout;
  return runTimeout;
}

const maximumWorkflowTaskTimeoutMs = 120_000;

export function workflowTaskTimeoutForRun(
  requested: Parameters<typeof durationMilliseconds>[0],
  runTimeout: Parameters<typeof durationMilliseconds>[0],
) {
  const requestedMs = durationMilliseconds(requested);
  const runTimeoutMs = durationMilliseconds(runTimeout);
  return durationSeconds(Math.min(
    requestedMs > 0 ? requestedMs : 10_000,
    maximumWorkflowTaskTimeoutMs,
    runTimeoutMs > 0 ? runTimeoutMs : Number.POSITIVE_INFINITY,
  ));
}

export function workflowRunTimeoutDeadline(
  startTime: number,
  runTimeout: DurationMessage | null | undefined,
  firstTaskBackoffMs: number,
  executionExpiration: number,
): number | undefined {
  const runTimeoutMs = durationMilliseconds(runTimeout);
  if (runTimeoutMs <= 0) return undefined;
  const deadline = startTime + runTimeoutMs + Math.max(0, firstTaskBackoffMs);
  return executionExpiration > 0 ? Math.min(deadline, executionExpiration) : deadline;
}

/** An update cannot be admitted to a run that is not running: closed is ErrWorkflowCompleted, as in Temporal. */
export function workflowNotReady(message: string): RpcError {
  return new RpcError(status.FAILED_PRECONDITION, message, [{
    typeUrl: 'type.googleapis.com/temporal.api.errordetails.v1.WorkflowNotReadyFailure',
    value: temporal.api.errordetails.v1.WorkflowNotReadyFailure.encode({}).finish(),
  }]);
}

export function workflowClosingError(): RpcError {
  const detail = temporal.api.errordetails.v1.ResourceExhaustedFailure.encode({
    cause: temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
    scope: temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
  }).finish();
  return new RpcError(status.RESOURCE_EXHAUSTED, 'workflow operation can not be applied because workflow is closing', [{
    typeUrl: 'type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure',
    value: detail,
  }]);
}

export function validateWorkflowPayloadSize(input: unknown, warnLimit: number, errorLimit: number): void {
  if (workflowPayloadSizeExceedsLimit(workflowPayloadMessageSize(input), warnLimit, errorLimit)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Blob data size exceeds limit.');
  }
}

export function workflowPayloadMessageSize(input: unknown): number {
  return temporal.api.common.v1.Payloads.encode((input ?? {}) as Temporal.api.common.v1.IPayloads).finish().byteLength;
}

export function truncateWorkflowFailure(
  failure: Temporal.api.failure.v1.IFailure,
  maxSize: number,
  maxDepth = 20,
): Temporal.api.failure.v1.IFailure {
  const truncate = (value: string | null | undefined): string => {
    const truncated = truncateUtf8(value ?? '', maxSize);
    maxSize -= Buffer.byteLength(truncated, 'utf8');
    if (truncated) maxSize -= 4;
    return truncated;
  };
  const result: Temporal.api.failure.v1.IFailure = {};

  if (failure.applicationFailureInfo) {
    result.applicationFailureInfo = {
      nonRetryable: failure.applicationFailureInfo.nonRetryable ?? false,
      type: truncate(failure.applicationFailureInfo.type),
    };
    result.failureInfo = 'applicationFailureInfo';
    maxSize -= 8;
  } else if (failure.serverFailureInfo) {
    result.serverFailureInfo = { nonRetryable: failure.serverFailureInfo.nonRetryable ?? false };
    result.failureInfo = 'serverFailureInfo';
    maxSize -= 4;
  }

  result.source = truncate(failure.source);
  result.message = truncate(failure.message);
  result.stackTrace = truncate(failure.stackTrace);
  if (failure.cause && maxSize > 4 && maxDepth > 0) {
    result.cause = truncateWorkflowFailure(failure.cause, maxSize - 4, maxDepth - 1);
  }
  return result;
}

function truncateUtf8(value: string, maxBytes: number): string {
  const budget = Math.max(0, maxBytes);
  if (Buffer.byteLength(value, 'utf8') <= budget) return value;
  let result = '';
  let used = 0;
  for (const character of value) {
    const bytes = Buffer.byteLength(character, 'utf8');
    if (used + bytes > budget) break;
    result += character;
    used += bytes;
  }
  return result;
}

export function workflowMemoMessageSize(input: unknown): number {
  return temporal.api.common.v1.Memo.encode((input ?? {}) as Temporal.api.common.v1.IMemo).finish().byteLength;
}

export function workflowPayloadSizeExceedsLimit(size: number, warnLimit: number, errorLimit: number): boolean {
  return size > warnLimit && size > errorLimit;
}

export function workflowMemoSizeExceedsLimit(size: number, warnLimit: number, errorLimit: number): boolean {
  return size > warnLimit && size > errorLimit;
}

export function workflowSignalLimitExceededError(): RpcError {
  return new RpcError(status.INVALID_ARGUMENT, 'exceeded workflow execution limit for signal events');
}

export async function workflowTaskIsInFailedState(
  record: Pick<WorkflowRecord,
    'status' | 'workflowTaskAttempt' | 'workflowTaskAttemptsSinceLastSuccess' | 'transientWorkflowTask' | 'nextEventId'>,
  key: WorkflowKey,
  asyncStore: Pick<NativeAsyncEventStore, 'getTaskState'>,
): Promise<boolean> {
  if (record.status !== 'running') return false;
  if ((record.workflowTaskAttempt ?? 0) >= 3) return true;
  if (record.workflowTaskAttempt !== undefined || (record.workflowTaskAttemptsSinceLastSuccess ?? 0) < 2) return false;
  const transientAttempt = record.transientWorkflowTask?.attempt ?? 0;
  if (transientAttempt >= 3) return true;
  const retry = await asyncStore.getTaskState(key, record.nextEventId, 'workflow');
  return retry?.state === 'queued' && retry.attempt >= 2;
}

export function workflowUpdateNotAdmittedError(record: Pick<WorkflowRecord, 'status'>): RpcError {
  return record.status === 'paused'
    ? new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is paused')
    : new RpcError(status.NOT_FOUND, 'workflow execution already completed');
}

export function workflowStatus(value: WorkflowStatus): number {
  switch (value) {
    case 'running': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING;
    case 'completed': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED;
    case 'failed': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED;
    case 'canceled': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED;
    case 'terminated': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED;
    case 'continued-as-new': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW;
    case 'timed-out': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT;
    case 'paused': return ExecutionStatus.WORKFLOW_EXECUTION_STATUS_PAUSED;
  }
}

export function isWorkerNexusTaskKind(kind: NewTask['kind']): kind is 'nexus' | 'nexus-cancel' | 'nexus-handler-callback' {
  return kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback';
}

export function activityRetryPolicyDefault(): RetryPolicyMessage {
  return {
    initialInterval: { seconds: 1 },
    backoffCoefficient: 2,
    maximumInterval: { seconds: 100 },
    maximumAttempts: 0,
  };
}

const retryPolicyTimeoutTypeNames = new Set(['StartToClose', 'ScheduleToStart', 'ScheduleToClose', 'Heartbeat']);
const maximumProtobufDurationSeconds = 315_576_000_000;

function retryPolicyDuration(
  value: DurationMessage | null | undefined,
  field: string,
): { milliseconds: number; value?: DurationMessage } {
  if (value == null) return { milliseconds: 0 };
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, `invalid ${field} set on retry policy: invalid duration`);
  }
  const duration = value;
  const seconds = Number(duration.seconds ?? 0);
  const nanos = Number(duration.nanos ?? 0);
  if (!Number.isSafeInteger(seconds) || Math.abs(seconds) > maximumProtobufDurationSeconds ||
    !Number.isInteger(nanos) || Math.abs(nanos) >= 1_000_000_000 ||
    seconds > 0 && nanos < 0 || seconds < 0 && nanos > 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `invalid ${field} set on retry policy: invalid duration`);
  }
  const milliseconds = seconds * 1000 + nanos / 1_000_000;
  if (!Number.isFinite(milliseconds) || milliseconds < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `invalid ${field} set on retry policy: duration cannot be negative`);
  }
  return milliseconds > maximumTemporalDurationMs
    ? { milliseconds: maximumTemporalDurationMs, value: durationSeconds(maximumTemporalDurationMs) }
    : { milliseconds, value: duration };
}

export function validateAndCapRetryPolicy(policy: RetryPolicyMessage | null | undefined): RetryPolicyMessage | undefined {
  if (policy == null) return undefined;
  if (typeof policy !== 'object' || Array.isArray(policy)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'retry policy must be an object');
  }
  const maximumAttempts = Number(policy.maximumAttempts ?? 0);
  if (maximumAttempts === 1) return policy;

  const initialInterval = retryPolicyDuration(policy.initialInterval, 'InitialInterval');
  const backoffCoefficient = Number(policy.backoffCoefficient ?? 0);
  if (backoffCoefficient < 1) {
    throw new RpcError(status.INVALID_ARGUMENT, 'BackoffCoefficient cannot be less than 1 on retry policy.');
  }
  const maximumInterval = retryPolicyDuration(policy.maximumInterval, 'MaximumInterval');
  if (maximumInterval.milliseconds > 0 && maximumInterval.milliseconds < initialInterval.milliseconds) {
    throw new RpcError(status.INVALID_ARGUMENT, 'MaximumInterval cannot be less than InitialInterval on retry policy.');
  }
  if (maximumAttempts < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, 'MaximumAttempts cannot be negative on retry policy.');
  }

  const nonRetryableErrorTypes = policy.nonRetryableErrorTypes ?? [];
  if (!Array.isArray(nonRetryableErrorTypes)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'NonRetryableErrorTypes must be a list');
  }
  for (const rawType of nonRetryableErrorTypes) {
    if (typeof rawType !== 'string') throw new RpcError(status.INVALID_ARGUMENT, 'NonRetryableErrorTypes must contain strings');
    if (!rawType.startsWith('TemporalTimeout:')) continue;
    const timeoutType = rawType.slice('TemporalTimeout:'.length);
    if (!retryPolicyTimeoutTypeNames.has(timeoutType)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Invalid timeout type value: ${timeoutType}.`);
    }
  }

  return {
    ...policy,
    ...(initialInterval.value ? { initialInterval: initialInterval.value } : {}),
    ...(maximumInterval.value ? { maximumInterval: maximumInterval.value } : {}),
  };
}

export function retryPolicyWithDefaults(policy: RetryPolicyMessage, defaults: RetryPolicyMessage): RetryPolicyMessage {
  const initialInterval = durationMilliseconds(policy.initialInterval) === 0
    ? defaults.initialInterval
    : policy.initialInterval;
  const initialIntervalMs = durationMilliseconds(initialInterval);
  const maximumInterval = durationMilliseconds(policy.maximumInterval) === 0
    ? durationSeconds(initialIntervalMs * 100)
    : policy.maximumInterval;
  const configuredCoefficient = Number(policy.backoffCoefficient ?? 0);
  const normalized = validateAndCapRetryPolicy({
    ...policy,
    initialInterval,
    backoffCoefficient: configuredCoefficient === 0 ? defaults.backoffCoefficient : policy.backoffCoefficient,
    maximumInterval,
    maximumAttempts: Number(policy.maximumAttempts ?? defaults.maximumAttempts ?? 0),
  });
  if (!normalized) throw new RpcError(status.INTERNAL, 'Retry policy defaults were not applied');
  return normalized;
}

export function validateTaskPriority(value: unknown, field: string): void {
  if (!value) return;
  const priority = value as Record<string, unknown>;
  const priorityKey = Number(priority.priorityKey ?? 0);
  if (priorityKey !== 0 && (!Number.isInteger(priorityKey) || priorityKey < 1 || priorityKey > 5)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.priorityKey must be between 1 and 5, or zero to inherit`);
  }
  const fairnessKey = String(priority.fairnessKey ?? '');
  if (Buffer.byteLength(fairnessKey, 'utf8') > 64) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.fairnessKey is limited to 64 bytes`);
  }
  const fairnessWeight = Number(priority.fairnessWeight ?? 0);
  if (!isValidMatchingTaskFairnessWeight(fairnessWeight, true)) {
    throw new RpcError(status.INVALID_ARGUMENT,
      `${field}.fairnessWeight must be zero or between 0.001 and 1000`);
  }
}

export function workflowPriorityFromHistory(
  history: readonly Uint8Array[],
): Temporal.api.common.v1.IPriority | null | undefined {
  const startEvent = history.find(data => historyEventId(data) === 1);
  const started = startEvent
    ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes')
    : undefined;
  let priority = started?.priority;
  for (const data of history) {
    if (historyEventType(data) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) continue;
    const options = eventAttributes(data, 'workflowExecutionOptionsUpdatedEventAttributes');
    if (options?.priority != null) priority = options.priority;
  }
  return priority;
}

export function mergeTaskPriority(
  inherited: Temporal.api.common.v1.IPriority | null | undefined,
  override: Temporal.api.common.v1.IPriority | null | undefined,
): Temporal.api.common.v1.IPriority | undefined {
  if (inherited == null && override == null) return undefined;
  return {
    priorityKey: Number(override?.priorityKey ?? 0) || Number(inherited?.priorityKey ?? 0) || 0,
    fairnessKey: String(override?.fairnessKey || inherited?.fairnessKey || ''),
    fairnessWeight: Number(override?.fairnessWeight ?? 0) || Number(inherited?.fairnessWeight ?? 0) || 0,
  };
}

export function activityNotStartedCancellationDetails(): { payloads: Array<{ metadata: { encoding: Buffer }; data: Buffer }> } {
  return {
    payloads: [{
      metadata: { encoding: Buffer.from('json/plain') },
      data: Buffer.from(JSON.stringify('ACTIVITY_ID_NOT_STARTED')),
    }],
  };
}

/**
 * A stored worker config layer: the JSON form of a `temporal.api.sdk.v1.WorkerConfig`, whose `pollerBehavior` names
 * the poller-behavior oneof that is set.
 */
export interface WorkerConfigLayer {
  [field: string]: unknown;
  simplePollerBehavior?: Record<string, unknown>;
  autoscalingPollerBehavior?: Record<string, unknown>;
}

export function mergeWorkerConfigLayers(group: WorkerConfigLayer, instance: WorkerConfigLayer): WorkerConfigLayer {
  const merged: WorkerConfigLayer = { ...group, ...instance };
  for (const field of ['simplePollerBehavior', 'autoscalingPollerBehavior'] as const) {
    if (group[field] && instance[field]) merged[field] = { ...group[field], ...instance[field] };
  }
  if (instance.pollerBehavior === 'simplePollerBehavior') delete merged.autoscalingPollerBehavior;
  else if (instance.pollerBehavior === 'autoscalingPollerBehavior') delete merged.simplePollerBehavior;
  else merged.pollerBehavior = group.pollerBehavior;
  return merged;
}

export function historyState(events: readonly Uint8Array[]): 'none' | 'scheduled' | 'started' {
  return workflowTaskHistoryState(events);
}

/**
 * The events that come before the closing event when a run is terminated from outside its workflow task. As in Temporal
 * (workflow.TerminateWorkflow), a started workflow task is failed with FORCE_CLOSE_COMMAND, and the events buffered
 * behind it are written rather than lost with the run.
 */
export function forceCloseEvents(
  history: readonly Uint8Array[],
  bufferedWorkflowEvents: readonly Uint8Array[],
  nextEventId: number,
): Uint8Array[] {
  const events: Uint8Array[] = [];
  const startedTaskEvent = historyState(history) === 'started'
    ? history.filter(data => historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED).at(-1)
    : undefined;
  if (startedTaskEvent) {
    events.push(historyEvent(nextEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED, 'workflowTaskFailedEventAttributes', {
      scheduledEventId: Number(eventAttributes(startedTaskEvent, 'workflowTaskStartedEventAttributes')?.scheduledEventId ?? 0),
      startedEventId: historyEventId(startedTaskEvent),
      cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND,
      identity: 'history-service',
    }));
  }
  events.push(...historyEventsWithIds(bufferedWorkflowEvents, nextEventId + events.length));
  return events;
}

/** The due time for a first Workflow Task whose start event carries a backoff, until it is scheduled. */
export function workflowStartDelayDeadline(history: readonly Uint8Array[]): number | undefined {
  const pendingBackoff = pendingFirstWorkflowTaskBackoff(history);
  if (!pendingBackoff) return undefined;
  return timestampMilliseconds(decodeHistoryEvent(pendingBackoff.startedEvent).eventTime) + pendingBackoff.backoffMs;
}

export function workflowStartDelayTask(key: WorkflowKey, availableAt: number): NewTask {
  return {
    ...key,
    kind: 'timeout',
    taskQueue: '',
    scheduledEventId: 1,
    timeoutType: 'workflow-start-delay',
    availableAt,
  };
}

const workflowHeartbeatNotificationEventTypeNames = new Map<number, string>();
for (const [name, value] of Object.entries(EventType)) {
  if (!name.startsWith('EVENT_TYPE_') || typeof value !== 'number') continue;
  const eventTypeName = name.slice('EVENT_TYPE_'.length).toLowerCase().split('_')
    .map(part => part.charAt(0).toUpperCase() + part.slice(1)).join('');
  workflowHeartbeatNotificationEventTypeNames.set(value, eventTypeName);
}

interface WorkflowHeartbeatNotificationBufferedInputMetric {
  eventType: string;
  estimatedFirstInput: boolean;
  operation?: string;
}

export function workflowHeartbeatNotificationMetricEventType(eventType: number): string {
  if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED) return 'UpdateAdmitted';
  return workflowHeartbeatNotificationEventTypeNames.get(eventType) ?? `EventType${eventType}`;
}

export function workflowHeartbeatNotificationBufferedInputMetrics(
  history: readonly Uint8Array[],
  appendedInputEvents: readonly Uint8Array[],
): WorkflowHeartbeatNotificationBufferedInputMetric[] {
  const appendedEventIds = new Set(appendedInputEvents.map(historyEventId));
  const metrics: WorkflowHeartbeatNotificationBufferedInputMetric[] = [];
  let workflowTaskStarted = false;
  let taskHasBufferedInput = false;
  for (const eventData of history) {
    const eventType = historyEventType(eventData);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      workflowTaskStarted = true;
      taskHasBufferedInput = false;
      continue;
    }
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) {
      workflowTaskStarted = false;
      taskHasBufferedInput = false;
      continue;
    }
    if (!workflowTaskStarted || !appendedEventIds.has(historyEventId(eventData)) ||
      !isWorkflowTaskInputHistoryEvent(eventData)) continue;

    const isUpdate = eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED;
    metrics.push({
      eventType: workflowHeartbeatNotificationMetricEventType(eventType),
      estimatedFirstInput: !taskHasBufferedInput,
      ...(isUpdate ? { operation: 'workflow_context' } : {}),
    });
    taskHasBufferedInput = true;
  }
  return metrics;
}

export function isWorkflowHeartbeatNotificationInputEvent(eventData: Uint8Array): boolean {
  try {
    return isWorkflowTaskInputHistoryEvent(eventData);
  } catch {
    return false;
  }
}

export function workflowStartedSerializationContext(
  history: readonly Uint8Array[],
): Temporal.api.nexus.v1.IPropagatedSerializationContext | null | undefined {
  const startedEvent = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
  return startedEvent
    ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes')?.propagatedNexusSerializationContext
    : undefined;
}

export function nexusSerializationContextFromTarget(
  target: Temporal.api.nexus.v1.IPropagatedSerializationContext | null | undefined,
): Temporal.api.nexus.v1.IPropagatedSerializationContext | undefined {
  if (!target?.endpoint || !target.service || !target.operation) return undefined;
  return {
    endpoint: String(target.endpoint),
    service: String(target.service),
    operation: String(target.operation),
  };
}

/** As in Temporal: the started event's root workflow, or the run itself when it has none. */
export function workflowRootExecution(
  record: Pick<WorkflowRecord, 'workflowId' | 'runId'>,
  history: Uint8Array[],
): { workflowId: string; runId: string } {
  const startedEvent = history.find(data => historyEventId(data) === 1);
  const root = startedEvent
    ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes')?.rootWorkflowExecution
    : undefined;
  return root?.workflowId
    ? { workflowId: String(root.workflowId), runId: String(root.runId ?? '') }
    : { workflowId: record.workflowId, runId: record.runId };
}

const workflowTaskWakeEventTypes = new Set([
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
  EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
  EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED,
  EventType.EVENT_TYPE_TIMER_FIRED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
  EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
  EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
  EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
]);

export function workflowShouldWakeAfter(events: readonly Uint8Array[], startedEventId: number): boolean {
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const { eventId, eventType } = historyEventHeader(events[index]!);
    if (eventId <= startedEventId) return false;
    if (workflowTaskWakeEventTypes.has(eventType)) return true;
  }
  return false;
}

export interface TemporalNamespaceCapabilities {
  eagerWorkflowStart: boolean;
  syncUpdate: boolean;
  asyncUpdate: boolean;
  workerHeartbeats: boolean;
  reportedProblemsSearchAttribute: boolean;
  workflowPause: boolean;
  standaloneActivities: boolean;
  workerPollCompleteOnShutdown: boolean;
  pollerAutoscaling: boolean;
  pollerAutoscalingAutoEnroll: boolean;
  workerCommands: boolean;
  standaloneNexusOperation: boolean;
  workflowUpdateCallbacks: boolean;
  standaloneActivityStartDelay: boolean;
  standaloneActivityBatchOperations: boolean;
  standaloneActivityOperatorCommands: boolean;
  standaloneNexusOperationBatchOperations: boolean;
  standaloneNexusOperationNexusHandlerCallbacks: boolean;
  workflowTaskCompletionPagination: boolean;
  automaticActivityRescheduling: boolean;
}

function namespaceInfo(
  namespace: NamespaceRecord,
  capabilities: TemporalNamespaceCapabilities,
): Record<string, unknown> {
  return {
    id: namespace.id,
    name: namespace.name,
    description: namespace.description,
    ownerEmail: namespace.ownerEmail,
    state: namespace.state,
    data: namespace.data,
    capabilities,
    supportsSchedules: true,
  };
}

export function namespaceDescription(
  namespace: NamespaceRecord,
  capabilities: TemporalNamespaceCapabilities,
): Record<string, unknown> {
  return {
    namespaceInfo: namespaceInfo(namespace, capabilities),
    config: {
      workflowExecutionRetentionTtl: durationSeconds(namespace.retentionSeconds * 1000),
      badBinaries: {
        binaries: Object.fromEntries(Object.entries(namespace.badBinaries ?? {}).map(([checksum, info]) => [checksum, {
          reason: info.reason,
          operator: info.operator,
          ...(info.createTime === null ? {} : { createTime: timestamp(info.createTime) }),
        }])),
      },
      historyArchivalState: namespace.historyArchivalState,
      historyArchivalUri: namespace.historyArchivalUri,
      visibilityArchivalState: namespace.visibilityArchivalState,
      visibilityArchivalUri: namespace.visibilityArchivalUri,
      customSearchAttributeAliases: namespace.customSearchAttributeAliases ?? {},
    },
    replicationConfig: namespace.replicationConfig,
    failoverVersion: namespace.failoverVersion,
    isGlobalNamespace: namespace.isGlobalNamespace,
    failoverHistory: namespace.failoverHistory.map(entry => ({
      failoverTime: timestamp(entry.failoverTime),
      failoverVersion: entry.failoverVersion,
    })),
    pollerGroupInfos: [],
  };
}

export interface WorkflowQueryWaiter {
  resolve(value: unknown): void;
  reject(error: unknown): void;
  timeout: CancellableTimeout;
}

export interface WorkflowUpdateUsage {
  total: number;
  inFlight: number;
  payloadBytes: number;
}

export interface SpeculativeWorkflowTaskQueueItem {
  key: WorkflowKey;
  taskQueue: string;
  createdAt: number;
  attempt: number;
  scheduleToStartTimer?: ReturnType<typeof setTimeout>;
  materializing?: boolean;
  materializationFailureLogged?: boolean;
}

export interface WorkerDeploymentCurrentRoute {
  deploymentName: string;
  target?: WorkerDeploymentTarget;
  changedAt: number;
  updateAt?: number;
}

export interface WorkerDeploymentRampingRoute extends WorkerDeploymentCurrentRoute {
  percentage: number;
}

export interface WorkerDeploymentRoutingInfo {
  current: WorkerDeploymentCurrentRoute | undefined;
  ramping: WorkerDeploymentRampingRoute | undefined;
}

export function latestWorkerDeploymentRoute<T extends {
  deploymentName: string;
  changedAt: number;
  target?: WorkerDeploymentTarget;
}>(
  current: T | undefined,
  candidate: T,
): T {
  const currentIsVersioned = Boolean(current?.target);
  const candidateIsVersioned = Boolean(candidate.target);
  if (!current || (candidateIsVersioned && !currentIsVersioned) ||
    (candidateIsVersioned === currentIsVersioned && (candidate.changedAt > current.changedAt ||
      (candidate.changedAt === current.changedAt &&
        compareStringsOrdinal(candidate.deploymentName, current.deploymentName) < 0)))) {
    return candidate;
  }
  return current;
}

export interface WorkerDeploymentVersionReactivationCandidate {
  record: WorkerDeploymentVersionRecord;
  revisionNumber: number;
  shouldReactivate: boolean;
}

/** The workflow that signaled or canceled another one through a command (history-internal only). */
export interface ExternalWorkflowRequestSource {
  externalWorkflowExecution: { workflowId: string; runId: string };
  externalInitiatedEventId?: number;
}

export interface WorkflowProtocolCommandContext {
  messages: Map<string, Temporal.api.protocol.v1.IMessage>;
  consumedMessageIds: Set<string>;
  history: Uint8Array[];
  identity: string;
  getWorkflowExecutionLimits?: () => Promise<WorkflowExecutionLimits>;
  updateSequencingEventId?: number;
  getWorkflowUpdateHistoryIndex?: () => WorkflowUpdateHistoryIndex;
  getPendingTimerStartedEventId?: (timerId: string) => number | undefined;
  isActivityIdPending?: (activityId: string) => boolean;
  initiatedChildWorkflowIds?: ReadonlySet<string>;
  getActivityCancellationState?: (scheduledEventId: number) => Promise<WorkflowActivityCancellationState>;
  sessionInfo?: Temporal.api.session.v1.ISessionInfo | undefined;
}

export interface ActiveMatchingWorkerPoll {
  generation: number;
}

export interface TemporalClusterRuntimeInfo {
  historyShardCount: number;
  persistenceStore: string;
  visibilityStore: string;
}

export const defaultClusterRuntimeInfo: TemporalClusterRuntimeInfo = {
  historyShardCount: DEFAULT_HISTORY_SHARD_COUNT,
  persistenceStore: 'sqlite',
  visibilityStore: 'sqlite',
};

/**
 * The 0-based activity attempt an activity timeout task was created for. Every store increments a
 * task's `attempt` when it leases the task, so the creation value is pinned in `triggerAttempt`;
 * tasks written before that was done are assumed to be on their first lease.
 */
export function activityTimeoutCreatedAttempt(task: LeasedTask): number {
  return task.triggerAttempt ?? Math.max(0, task.attempt - 1);
}

/** Delay before re-checking a child close whose start the parent has not recorded yet. */
export const childCloseRecheckDelayMs = 1_000;

/** Maximum tasks of one kind a background pass processes per namespace (see `processDueTimers`). */
export const dueTaskBatchLimit = 256;
