/**
 * The values that flow between the phases of RespondWorkflowTaskCompleted (see WorkflowTaskCompletion in
 * ./workflow-task-completion.ts), and the computations over them that need no service state: event ids, the
 * WORKFLOW_TASK_COMPLETED event, task invalidations, protocol message indexing and small command predicates.
 *
 * State: owns none; every function here is a pure function of its arguments (historyEvent reads the clock).
 */
import { status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import type {
  ActivityExecutionStateRecord,
  LeasedTask,
  NewTask,
  WorkflowRecord,
  WorkflowStart,
  WorkflowStatus,
  WorkflowVersioningTransitionUpdate,
} from '../../domain.js';
import type { TaskInvalidation, WorkflowStickyQueueUpdate } from '../../persistence/store.js';
import { eventAttributes, EventType, historyEvent, historyEventId } from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { workflowProtocolMessageTypeUrl } from '../workflow-update-protocol.js';
import type { WorkflowUpdateHistoryIndex } from '../workflow-update-protocol.js';
import { historyEventType } from '../workflow-service-helpers.js';
import {
  workerDeploymentPollOptions,
  workerDeploymentVersionString,
} from '../deployments/worker-deployment-records.js';
import type { WorkflowTaskCompletionPaginationSettings } from '../workflow-task-completion-pagination.js';
import type { WorkflowUpdateSnapshot } from '../workflow-update-state.js';
import { CommandType, type WorkerDeploymentTarget } from './workflow-service-support.js';

export type RespondWorkflowTaskCompletedRequest =
  ApiRequest<Temporal.api.workflowservice.v1.IRespondWorkflowTaskCompletedRequest>;
export type WorkflowCommand = Temporal.api.command.v1.ICommand;
export type WorkflowProtocolMessage = Temporal.api.protocol.v1.IMessage;

/** The command list a completion applies, and the release of the page buffer it was merged from. */
export interface FinalCompletionCommands {
  /** Buffered intermediate pages first, then the final page's own commands. */
  readonly commands: WorkflowCommand[];
  /** Releases the merged page buffer (if any); only the first call does anything. */
  readonly releasePageBuffer: () => void;
}

/** The leased workflow or query task a completion or failure request's task token names. */
export interface LeasedWorkflowTask {
  readonly token: string;
  readonly task: LeasedTask;
  /** Set when the task is speculative: leased from memory, with no events persisted yet. */
  readonly speculativeTask: LeasedTask | undefined;
}

/** A workflow task (not query task) completion whose final command list is known. */
export interface WorkflowTaskCompletionInput extends LeasedWorkflowTask, FinalCompletionCommands {
  readonly request: RespondWorkflowTaskCompletedRequest;
  /** The open workflow; its versioningRevisionNumber is set from the task before classification. */
  readonly record: WorkflowRecord;
  readonly paginationSettings: WorkflowTaskCompletionPaginationSettings;
  /** Durable inputs held aside until this Workflow Task's completion events are appended. */
  readonly bufferedWorkflowEvents: Uint8Array[];
}

/** Event ids of the task being completed, and where the completion's own events start. */
export interface WorkflowTaskCompletionEventIds {
  readonly completedScheduledEventId: number;
  readonly startedEventId: number;
  /** Id of the WORKFLOW_TASK_COMPLETED event, which the events produced by commands reference. */
  readonly completedEventId: number;
  /** Id of the first appended event; the next event's id is this plus the number of events appended so far. */
  readonly completionEventIdBase: number;
}

/** Everything about a completion that stays fixed while its commands are applied and committed. */
export interface WorkflowTaskCompletionContext extends WorkflowTaskCompletionInput, WorkflowTaskCompletionEventIds {
  /** Persisted history as read before the commands were applied. */
  readonly currentHistory: readonly Uint8Array[];
  /** Built on first Workflow Update history check and advanced as the completion appends Update lifecycle events. */
  workflowUpdateHistoryIndex?: WorkflowUpdateHistoryIndex;
  /** See isTransientWorkflowTask. */
  readonly transientTask: boolean;
  /** The workflow session the task ran in, if any (never for speculative tasks). */
  readonly sessionInfo: Temporal.api.session.v1.ISessionInfo | undefined;
  readonly versioningRevisionNumber: number;
  /** Set when this completion ends an active worker-versioning transition. */
  readonly versioningTransition: WorkflowVersioningTransitionUpdate | undefined;
  readonly workerDeployment: CompletingWorkerDeployment;
  /** The deployment version a one-time versioning override targets, if the workflow has one. */
  readonly oneTimeOverrideTarget: WorkerDeploymentTarget | undefined;
  /** The deployment version of the completing worker, when it runs with VERSIONED worker versioning. */
  readonly completedWorkerTarget: WorkerDeploymentTarget | undefined;
}

/** An activity scheduled with requestEagerExecution, which may be dispatched to the completing worker. */
export interface EagerActivitySchedule {
  scheduledEventId: number;
  taskQueue: string;
}

/**
 * What a completion will write, built up while its commands and messages are applied. The collections are filled
 * in place by the phases; none is ever replaced.
 */
export interface WorkflowTaskCompletionDraft {
  /** History events to append, starting at completionEventIdBase. */
  readonly events: Uint8Array[];
  readonly newTasks: NewTask[];
  readonly taskInvalidations: TaskInvalidation[];
  readonly eagerActivitySchedules: EagerActivitySchedule[];
  /** Activities the completion requested cancellation of; these are not dispatched eagerly. */
  readonly eagerActivityCancelScheduledEventIds: Set<number>;
  /** Attempts observed when deciding whether to cancel immediately or wait for a running worker. */
  activityCancellationStates?: Map<number, ActivityExecutionStateRecord | undefined>;
  /** Updates the completion's messages rejected; their callback deliveries are discarded. */
  readonly rejectedWorkflowUpdateIds: Set<string>;
}

/** The result of applying a completion's commands. */
export interface AppliedCompletionCommands {
  /** Set when a command closed the workflow; the commands after it were not applied. */
  readonly finalStatus: WorkflowStatus | undefined;
  /** The run that continues this one (continue-as-new, retry or cron), if any. */
  readonly successorWorkflow: WorkflowStart | undefined;
  /** The completion's protocol messages by ID (see indexProtocolMessages). */
  readonly protocolMessages: Map<string, WorkflowProtocolMessage>;
  /** IDs of the messages processed so far; the unreferenced-message phase adds to it. */
  readonly consumedProtocolMessageIds: Set<string>;
}

/** Why the workflow needs another workflow task after this completion. */
export interface CompletionFollowUp {
  /** New events (a signal, say) arrived after the completed task started. */
  readonly workflowWakeAfterStartedTask: boolean;
  /** An update arrived after the completed task started. */
  readonly updateWakeAfterStartedTask: boolean;
  /** A speculative task is enqueued in memory after the commit, for updates that arrived while this one ran. */
  readonly enqueueSpeculativeFollowUp: boolean;
}

/** The workflow-record changes a completion commits along with its events and tasks. */
export interface CompletionRecordUpdates {
  readonly finalStatus: WorkflowStatus | undefined;
  readonly successorWorkflow: WorkflowStart | undefined;
  readonly stickyTaskQueueUpdate: WorkflowStickyQueueUpdate | null;
  /** Start of the current run of workflow task heartbeats, or null to clear it. */
  readonly workflowTaskHeartbeatStartedAtUpdate: number | null;
}

/**
 * What rolling back a completion that failed before it committed restores. The phases set the flags as they go,
 * because the error that triggers the rollback can be thrown from any of them.
 */
export interface CompletionRollback {
  /** Update state before the completion touched it. */
  readonly updateStateSnapshot: WorkflowUpdateSnapshot;
  /** The speculative task was taken from the in-memory lease table; the rollback puts it back. */
  speculativeTaskClaimed: boolean;
  /**
   * The server already persisted an outcome for the task itself (a heartbeat timeout, or a task failure on the
   * worker's behalf); the error then reaches the worker without rolling back the update state that outcome recorded.
   */
  outcomePersisted: boolean;
}

/** How the apply-and-commit phase ended: committed, or dropped as a no-op speculative completion. */
export type CompletionOutcome =
  | { readonly committed: true; readonly finalStatus: WorkflowStatus | undefined; readonly followUp: CompletionFollowUp }
  | { readonly committed: false; readonly response: { resetHistoryEventId: number } };

/** The deployment options the completing worker reported, and whether it runs with VERSIONED worker versioning. */
export interface CompletingWorkerDeployment {
  readonly options: Temporal.api.deployment.v1.IWorkerDeploymentOptions | undefined;
  readonly versioned: boolean;
}

/** Wraps a release callback so that only its first call runs it. */
export function releaseOnce(release: (() => void) | undefined): () => void {
  let pending = release;
  return () => {
    pending?.();
    pending = undefined;
  };
}

/** Whether the task's WORKFLOW_TASK_STARTED event is already in persisted history. */
export function workflowTaskStartPersisted(task: LeasedTask, history: readonly Uint8Array[]): boolean {
  const transientStartedEventId = Number(task.startedEventId ?? task.scheduledEventId + 1);
  return history.some(data =>
    historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED &&
    historyEventId(data) === transientStartedEventId,
  );
}

/**
 * Whether the task is a transient retry: an attempt > 1 task whose WORKFLOW_TASK_SCHEDULED and STARTED events are
 * held in memory (task.transientHistory) rather than persisted, so the completion writes them. Speculative tasks
 * are never transient.
 */
export function isTransientWorkflowTask(
  task: LeasedTask,
  speculativeTask: LeasedTask | undefined,
  currentHistory: readonly Uint8Array[],
): boolean {
  return !speculativeTask && task.attempt > 1 &&
    Boolean(task.transientHistory?.length === 2) && !workflowTaskStartPersisted(task, currentHistory);
}

/**
 * The completion's event ids. A speculative task's SCHEDULED, STARTED and COMPLETED events are written at the end
 * of history; a transient task's are rewritten from its scheduled event id; a normal task appends COMPLETED.
 */
export function workflowTaskCompletionEventIds(
  task: LeasedTask,
  speculativeTask: LeasedTask | undefined,
  record: WorkflowRecord,
  transientTask: boolean,
): WorkflowTaskCompletionEventIds {
  if (speculativeTask) {
    return {
      completedScheduledEventId: record.nextEventId,
      startedEventId: record.nextEventId + 1,
      completedEventId: record.nextEventId + 2,
      completionEventIdBase: record.nextEventId,
    };
  }
  return {
    completedScheduledEventId: task.scheduledEventId,
    startedEventId: task.startedEventId ?? record.nextEventId - 1,
    completedEventId: record.nextEventId,
    completionEventIdBase: transientTask ? task.scheduledEventId : record.nextEventId,
  };
}

/** The completing worker's deployment, from its deployment options (or legacy deployment). */
export function completingWorkerDeployment(request: RespondWorkflowTaskCompletedRequest): CompletingWorkerDeployment {
  const options = workerDeploymentPollOptions(request);
  return {
    options,
    versioned: Number(options?.workerVersioningMode ?? 0) ===
      temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED,
  };
}

/** The WORKFLOW_TASK_COMPLETED event, with the completing worker's identity, metadata and deployment version. */
export function workflowTaskCompletedEvent(
  request: RespondWorkflowTaskCompletedRequest,
  eventIds: WorkflowTaskCompletionEventIds,
  deployment: CompletingWorkerDeployment,
): Uint8Array {
  const deploymentName = String(deployment.options?.deploymentName ?? '');
  const buildId = String(deployment.options?.buildId ?? '');
  return historyEvent(eventIds.completedEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
    'workflowTaskCompletedEventAttributes', {
      scheduledEventId: eventIds.completedScheduledEventId,
      startedEventId: eventIds.startedEventId,
      identity: request.identity ?? '',
      binaryChecksum: request.binaryChecksum ?? '',
      workerVersion: request.workerVersionStamp,
      sdkMetadata: request.sdkMetadata,
      meteringMetadata: request.meteringMetadata,
      deployment: request.deployment,
      versioningBehavior: request.versioningBehavior,
      workerDeploymentName: deployment.versioned ? deploymentName : '',
      workerDeploymentVersion: deployment.versioned ? workerDeploymentVersionString(deploymentName, buildId) : '',
      ...(deployment.versioned ? { deploymentVersion: { deploymentName, buildId } } : {}),
    });
}

/**
 * The timeout tasks a completion invalidates: the completed task's own and, when the task ran on a non-exclusive
 * session worker queue, that of the previous workflow task on the same queue. A speculative task has none.
 */
export function completionTaskInvalidations(
  ctx: Pick<WorkflowTaskCompletionContext, 'task' | 'speculativeTask' | 'currentHistory' | 'startedEventId' | 'sessionInfo'>,
): TaskInvalidation[] {
  if (ctx.speculativeTask) return [];
  const invalidations: TaskInvalidation[] = [
    { kind: 'timeout', scheduledEventId: ctx.task.scheduledEventId, includeQueued: true },
  ];
  const previousScheduledEventId = previousSessionTaskScheduledEventId(
    ctx.currentHistory, ctx.startedEventId, ctx.sessionInfo,
  );
  if (previousScheduledEventId !== undefined) {
    invalidations.push({ kind: 'timeout', scheduledEventId: previousScheduledEventId, includeQueued: true });
  }
  return invalidations;
}

/**
 * The scheduled event id of the workflow task started before this one, when both ran on the same non-exclusive
 * session worker queue.
 */
function previousSessionTaskScheduledEventId(
  currentHistory: readonly Uint8Array[],
  startedEventId: number,
  sessionInfo: Temporal.api.session.v1.ISessionInfo | undefined,
): number | undefined {
  if (!sessionInfo?.workerQueue || sessionInfo.exclusiveWorker) return undefined;
  const previousStarted = currentHistory.filter(data =>
    historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED &&
    historyEventId(data) < startedEventId,
  ).at(-1);
  if (!previousStarted) return undefined;
  const attributes = eventAttributes(previousStarted, 'workflowTaskStartedEventAttributes');
  const previousSessionInfo = attributes?.sessionInfo;
  const previousScheduledEventId = Number(attributes?.scheduledEventId ?? 0);
  return previousSessionInfo?.workerQueue === sessionInfo.workerQueue && previousScheduledEventId > 0
    ? previousScheduledEventId
    : undefined;
}

/** The completion's protocol messages by ID. IDs must be present and unique (INVALID_ARGUMENT otherwise). */
export function indexProtocolMessages(
  request: Pick<RespondWorkflowTaskCompletedRequest, 'messages'>,
): Map<string, WorkflowProtocolMessage> {
  const protocolMessages = new Map<string, WorkflowProtocolMessage>();
  for (const message of request.messages ?? []) {
    const messageId = String(message.id ?? '');
    if (!messageId) throw new RpcError(status.INVALID_ARGUMENT, 'Workflow protocol message ID is required');
    if (protocolMessages.has(messageId)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Workflow protocol message ID ${messageId} is duplicated`);
    }
    protocolMessages.set(messageId, message);
  }
  return protocolMessages;
}

/** The scheduled event id a RequestCancelActivityTask command names, when it is a positive safe integer. */
export function cancelledActivityScheduledEventId(command: WorkflowCommand): number | undefined {
  if (command.commandType !== CommandType.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK) return undefined;
  const scheduledEventId = Number(command.requestCancelActivityTaskCommandAttributes?.scheduledEventId ?? 0);
  return Number.isSafeInteger(scheduledEventId) && scheduledEventId > 0 ? scheduledEventId : undefined;
}

/**
 * The eager dispatch a ScheduleActivityTask command asked for (requestEagerExecution, outside a workflow session),
 * once the command produced its ACTIVITY_TASK_SCHEDULED event.
 */
export function eagerActivitySchedule(
  command: WorkflowCommand,
  appliedEvent: Uint8Array | undefined,
  eventId: number,
  record: WorkflowRecord,
): EagerActivitySchedule | undefined {
  if (command.commandType !== CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK ||
    !command.scheduleActivityTaskCommandAttributes?.requestEagerExecution || !appliedEvent ||
    command.scheduleActivityTaskCommandAttributes?.sessionOptions?.workflowSession ||
    historyEventType(appliedEvent) !== EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
    return undefined;
  }
  const scheduled = eventAttributes(appliedEvent, 'activityTaskScheduledEventAttributes');
  return {
    scheduledEventId: eventId,
    taskQueue: String(scheduled?.taskQueue?.name ?? record.taskQueue),
  };
}

/**
 * Whether the completion consists only of update rejections: every command is a PROTOCOL_MESSAGE command for an
 * update Rejection message, one per message, and every message was consumed.
 */
export function completesOnlyWithUpdateRejections(
  commands: WorkflowCommand[],
  protocolMessages: Map<string, WorkflowProtocolMessage>,
  consumedProtocolMessageIds: Set<string>,
): boolean {
  return commands.length > 0 &&
    commands.length === protocolMessages.size &&
    consumedProtocolMessageIds.size === protocolMessages.size &&
    commands.every(command => {
      if (command.commandType !== CommandType.COMMAND_TYPE_PROTOCOL_MESSAGE) return false;
      const messageId = String(command.protocolMessageCommandAttributes?.messageId ?? '');
      return workflowProtocolMessageTypeUrl(protocolMessages.get(messageId))
        .endsWith('temporal.api.update.v1.Rejection');
    });
}

/**
 * The task's own SCHEDULED and STARTED events that precede its WORKFLOW_TASK_TIMED_OUT when they are not persisted:
 * the first two draft events of a speculative task, or a transient task's in-memory history.
 */
export function unpersistedWorkflowTaskEvents(
  ctx: Pick<WorkflowTaskCompletionContext, 'task' | 'speculativeTask' | 'transientTask'>,
  events: Uint8Array[],
): Uint8Array[] {
  if (ctx.speculativeTask) return events.slice(0, 2);
  if (ctx.transientTask) return [...(ctx.task.transientHistory ?? [])];
  return [];
}
