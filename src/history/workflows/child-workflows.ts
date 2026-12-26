/**
 * Child workflows and cross-workflow requests: child start and close tasks and their resolution events in the
 * parent, parent-close policies, external signal/cancel tasks and their resolution, and the pending-children
 * views used by describe and reset.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: every handler runs on a leased task from the due-task pass and completes it either alone or in the same
 * store call that appends the resolution events (completeTaskAndAppendHistory); a handler that throws leaves the task
 * leased for a retry.
 */
import { status } from '@grpc/grpc-js';
import type { LeasedTask, NewTask, WorkflowKey, WorkflowRecord, WorkflowSignalAppendResult } from '../../domain.js';
import { HistoryShardOwnershipLostError, WorkflowHistoryConflictError } from '../../domain.js';
import { decodeHistoryEvent, eventAttributes, EventType, historyEvent, historyEventId } from '../events.js';
import { RpcError } from '../../transport/grpc.js';
import { historyEventType, isOpenWorkflow, timestampMilliseconds } from '../workflow-service-helpers.js';
import {
  CancelExternalFailureCause,
  RetryState,
  SignalExternalFailureCause,
  StartChildFailureCause,
  childCloseRecheckDelayMs,
  forceCloseEvents,
  workflowRootExecution,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import { childCloseTasks, parentCloseTasks } from '../../persistence/workflow-close-tasks.js';

/** Members of TemporalWorkflowService that ChildWorkflows uses; see WorkflowServiceHost. */
export type ChildWorkflowsHost = Pick<WorkflowServiceHost,
  | 'asyncStore' | 'key' | 'nextWorkflowTask' | 'externalWorkflowFromProcessor' | 'startChildWorkflowFromProcessor'
  | 'terminateWorkflowFromProcessor' | 'recordChildCompletionFromProcessor' | 'workerDeploymentVersionTargetFromOverride'
  | 'workflowCloseActivityWorkerCommandTasks' | 'workflowTaskScheduledEventFromHistory' | 'workflowVersioningInheritance'
  | 'workflowWrites'
>;

export class ChildWorkflows {
  constructor(private readonly host: ChildWorkflowsHost) {}

  async processChildStartTask(task: LeasedTask): Promise<void> {
    const parent = await this.host.asyncStore.getWorkflow(task);
    const parentNamespace = parent ? await this.host.asyncStore.getNamespaceById(parent.namespaceId) : undefined;
    const history = parent ? await this.host.asyncStore.listHistory(parent) : [];
    const initiatedEvent = history.find(data => historyEventId(data) === task.scheduledEventId);
    const initiated = initiatedEvent
      ? eventAttributes(initiatedEvent, 'startChildWorkflowExecutionInitiatedEventAttributes')
      : undefined;
    if (!parent || !initiated || !parentNamespace) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const alreadyResolved = history.some(data => {
      const eventType = historyEventType(data);
      if (
        eventType !== EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED &&
        eventType !== EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED
      ) return false;
      const attributeName = eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED
        ? 'childWorkflowExecutionStartedEventAttributes'
        : 'startChildWorkflowExecutionFailedEventAttributes';
      return Number(eventAttributes(data, attributeName)?.initiatedEventId ?? 0) === task.scheduledEventId;
    });
    if (alreadyResolved) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }

    const namespaceName = String(initiated.namespace || parentNamespace.name);
    const childNamespace = await this.host.asyncStore.getNamespaceByName(namespaceName);
    if (!childNamespace) {
      await this.appendChildStartResolution(task, EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
        'startChildWorkflowExecutionFailedEventAttributes', {
          namespace: namespaceName,
          namespaceId: '',
          workflowId: initiated.workflowId ?? '',
          workflowType: initiated.workflowType,
          initiatedEventId: task.scheduledEventId,
          cause: StartChildFailureCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND,
          workflowTaskCompletedEventId: Number(initiated.workflowTaskCompletedEventId ?? 0),
        });
      return;
    }
    const childTaskQueue = String(initiated.taskQueue?.name ?? parent.taskQueue);
    const recordChildStartFailure = (cause: number) => this.appendChildStartResolution(
      task,
      EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
      'startChildWorkflowExecutionFailedEventAttributes',
      {
        namespace: namespaceName,
        namespaceId: childNamespace.id,
        workflowId: initiated.workflowId ?? '',
        workflowType: initiated.workflowType,
        initiatedEventId: task.scheduledEventId,
        cause,
        workflowTaskCompletedEventId: Number(initiated.workflowTaskCompletedEventId ?? 0),
      },
    );
    if (initiated.versioningOverride != null) {
      try {
        this.host.workerDeploymentVersionTargetFromOverride(initiated.versioningOverride);
      } catch (error) {
        if (!(error instanceof RpcError) || error.code !== status.INVALID_ARGUMENT) throw error;
        await recordChildStartFailure(
          StartChildFailureCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE,
        );
        return;
      }
    }

    const requestId = `child:${parent.runId}:${task.scheduledEventId}`;
    let child: WorkflowRecord | undefined;
    let childHasVersioningOverride = initiated.versioningOverride != null;
    try {
      const existing = await this.host.asyncStore.getWorkflowByStartRequest(childNamespace.id, String(initiated.workflowId), requestId);
      if (existing) child = existing;
      else {
        const childVersioning: ReturnType<ChildWorkflowsHost['workflowVersioningInheritance']> = initiated.versioningOverride
          ? { versioningOverride: initiated.versioningOverride, versioningRevisionNumber: 0 }
          : this.host.workflowVersioningInheritance(parent, history, childTaskQueue, 'child', undefined, childNamespace.id);
        childHasVersioningOverride = childVersioning.versioningOverride != null;
        const response = await this.host.startChildWorkflowFromProcessor({
          namespace: childNamespace.name,
          workflowId: initiated.workflowId,
          workflowType: initiated.workflowType,
          taskQueue: initiated.taskQueue,
          input: initiated.input,
          workflowExecutionTimeout: initiated.workflowExecutionTimeout,
          workflowRunTimeout: initiated.workflowRunTimeout,
          workflowTaskTimeout: initiated.workflowTaskTimeout,
          retryPolicy: initiated.retryPolicy,
          cronSchedule: initiated.cronSchedule,
          memo: initiated.memo,
          searchAttributes: initiated.searchAttributes,
          priority: initiated.priority,
          versioningOverride: childVersioning.versioningOverride,
          timeSkippingConfig: initiated.timeSkippingConfig,
          timeSkippingStatePropagation: initiated.timeSkippingStatePropagation,
          header: initiated.header,
          workflowIdReusePolicy: initiated.workflowIdReusePolicy,
          workflowIdConflictPolicy: 1,
          requestId,
          identity: 'child-workflow',
        }, {
          namespaceId: parent.namespaceId,
          namespace: parentNamespace.name,
          workflowId: parent.workflowId,
          runId: parent.runId,
          initiatedEventId: task.scheduledEventId,
          rootExecution: workflowRootExecution(parent, history),
          versioningRevisionNumber: childVersioning.versioningRevisionNumber,
          ...(childVersioning.inheritedPinnedVersion ? { inheritedPinnedVersion: childVersioning.inheritedPinnedVersion } : {}),
          ...(childVersioning.inheritedAutoUpgradeInfo ? { inheritedAutoUpgradeInfo: childVersioning.inheritedAutoUpgradeInfo } : {}),
        }) as { runId: string };
        child = await this.host.asyncStore.getWorkflow({
          namespaceId: childNamespace.id,
          workflowId: String(initiated.workflowId),
          runId: response.runId,
        });
      }
    } catch (error) {
      const invalidVersioningOverride = childHasVersioningOverride && error instanceof RpcError &&
        error.code === status.FAILED_PRECONDITION &&
        error.message.startsWith('Worker Deployment Version ') &&
        error.message.includes(' is not present in task queue ');
      if (!(error instanceof RpcError) || (
        error.code !== status.ALREADY_EXISTS && error.code !== status.NOT_FOUND && !invalidVersioningOverride
      )) throw error;
      const cause = invalidVersioningOverride
        ? StartChildFailureCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE
        : error.code === status.ALREADY_EXISTS
          ? StartChildFailureCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS
          : StartChildFailureCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND;
      await recordChildStartFailure(cause);
      return;
    }
    if (!child) throw new Error(`Child workflow ${String(initiated.workflowId)} could not be loaded after start`);

    const currentParent = await this.host.asyncStore.getWorkflow(task);
    if (!currentParent || !isOpenWorkflow(currentParent.status)) {
      await this.applyChildParentClosePolicy(task.taskToken, child, Number(initiated.parentClosePolicy ?? 1));
      return;
    }
    await this.appendChildStartResolution(task, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
      'childWorkflowExecutionStartedEventAttributes', {
        namespace: childNamespace.name,
        namespaceId: childNamespace.id,
        initiatedEventId: task.scheduledEventId,
        workflowExecution: { workflowId: child.workflowId, runId: child.runId },
        workflowType: { name: child.workflowType },
        header: initiated.header,
      });
  }

  private async appendChildStartResolution(
    task: LeasedTask,
    eventType: number,
    attributeName: string,
    attributes: Record<string, unknown>,
  ): Promise<void> {
    const parent = await this.host.asyncStore.getWorkflow(task);
    if (!parent || !isOpenWorkflow(parent.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const history = await this.host.asyncStore.listHistory(parent);
    const event = historyEvent(parent.nextEventId, eventType, attributeName, attributes);
    const tasks = this.host.nextWorkflowTask(parent, history, parent);
    const events = tasks.length
      ? [event, await this.host.workflowTaskScheduledEventFromHistory(parent.nextEventId + 1, parent, history)]
      : [event];
    await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, parent, events, {
      newTasks: tasks,
    });
  }

  async processChildCloseTask(task: LeasedTask): Promise<void> {
    const child = await this.host.asyncStore.getWorkflow(task);
    if (!child || isOpenWorkflow(child.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const childHistory = await this.host.asyncStore.listHistory(child);
    const startEvent = childHistory.find(data => historyEventId(data) === 1);
    const started = startEvent ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const parentExecution = started?.parentWorkflowExecution;
    const parentNamespaceId = String(started?.parentWorkflowNamespaceId ?? '');
    const initiatedEventId = Number(started?.parentInitiatedEventId ?? task.scheduledEventId);
    const firstExecutionRunId = String(started?.firstExecutionRunId ?? child.runId);
    if (!parentExecution?.workflowId || !parentExecution?.runId || !parentNamespaceId || initiatedEventId <= 0) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const parentKey: WorkflowKey = {
      namespaceId: parentNamespaceId,
      workflowId: parentExecution.workflowId,
      runId: parentExecution.runId,
    };
    let parent = await this.host.asyncStore.getWorkflow(parentKey);
    const parentHistory = parent ? await this.host.asyncStore.listHistory(parent) : [];
    const findStartedInParent = (history: Uint8Array[]): Uint8Array | undefined => history.find(data => {
      if (historyEventType(data) !== EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) return false;
      const attributes = eventAttributes(data, 'childWorkflowExecutionStartedEventAttributes');
      const execution = attributes?.workflowExecution;
      return Number(attributes?.initiatedEventId ?? 0) === initiatedEventId &&
        String(execution?.workflowId ?? '') === child.workflowId &&
        String(execution?.runId ?? '') === firstExecutionRunId;
    });
    let startedInParent = findStartedInParent(parentHistory);
    if ((!parent || !isOpenWorkflow(parent.status) || !startedInParent) && parentExecution.workflowId) {
      const currentParent = await this.host.asyncStore.getCurrentWorkflow(parentNamespaceId, parentExecution.workflowId);
      if (currentParent && currentParent.runId !== parentExecution.runId && isOpenWorkflow(currentParent.status)) {
        const currentHistory = await this.host.asyncStore.listHistory(currentParent);
        const currentStarted = findStartedInParent(currentHistory);
        if (currentStarted) {
          parent = currentParent;
          startedInParent = currentStarted;
        }
      }
    }
    if (!parent || !isOpenWorkflow(parent.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    if (!startedInParent) {
      // The child closed before its parent recorded ChildWorkflowExecutionStarted. Check again
      // shortly rather than holding the lease until it expires.
      await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, child, [], {
        newTasks: [{
          ...this.host.key(child), kind: 'child-close', taskQueue: '', scheduledEventId: task.scheduledEventId,
          availableAt: Date.now() + childCloseRecheckDelayMs,
        }],
      });
      return;
    }
    await this.host.recordChildCompletionFromProcessor(
      this.host.key(parent), this.host.key(child), initiatedEventId, firstExecutionRunId,
    );
    await this.host.asyncStore.completeTask(task.taskToken);
  }

  async recordChildCompletion(parentKey: WorkflowKey, source: {
    child: WorkflowKey; initiatedEventId: number; firstExecutionRunId: string;
  }): Promise<Record<string, never>> {
    const child = await this.host.asyncStore.getWorkflow(source.child);
    const namespace = child ? await this.host.asyncStore.getNamespaceById(child.namespaceId) : undefined;
    if (!child || !namespace) throw new RpcError(status.NOT_FOUND, 'Child workflow was not found');
    const childHistory = await this.host.asyncStore.listHistory(child);
    if (!childHistory.length || isOpenWorkflow(child.status)) {
      throw new RpcError(status.ABORTED, 'Child workflow has not closed');
    }
    for (let attempt = 0; attempt < 32; attempt++) {
      const parent = await this.host.asyncStore.getWorkflow(parentKey);
      if (!parent || !isOpenWorkflow(parent.status)) throw new RpcError(status.ABORTED, 'Parent workflow changed');
      const history = await this.host.asyncStore.listHistory(parent);
      const started = history.find(data => {
        if (historyEventType(data) !== EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) return false;
        const attributes = eventAttributes(data, 'childWorkflowExecutionStartedEventAttributes');
        return Number(attributes?.initiatedEventId ?? 0) === source.initiatedEventId &&
          (!attributes?.namespaceId || attributes.namespaceId === child.namespaceId) &&
          attributes?.workflowExecution?.workflowId === child.workflowId &&
          attributes.workflowExecution.runId === source.firstExecutionRunId;
      });
      if (!started) throw new RpcError(status.ABORTED, 'Parent workflow changed');
      const closeTypes = [
        EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
        EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
        EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
        EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
        EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
      ];
      const attributesByType = {
        [closeTypes[0]!]: 'childWorkflowExecutionCompletedEventAttributes',
        [closeTypes[1]!]: 'childWorkflowExecutionFailedEventAttributes',
        [closeTypes[2]!]: 'childWorkflowExecutionCanceledEventAttributes',
        [closeTypes[3]!]: 'childWorkflowExecutionTimedOutEventAttributes',
        [closeTypes[4]!]: 'childWorkflowExecutionTerminatedEventAttributes',
      } as const;
      const names: Record<number, (typeof attributesByType)[keyof typeof attributesByType]> = attributesByType;
      if (history.some(data => {
        const name = names[historyEventType(data)];
        return name && Number(eventAttributes(data, name)?.initiatedEventId ?? 0) === source.initiatedEventId;
      })) return {};
      const event = this.childCompletionEvent(child, childHistory, parent.nextEventId, source.initiatedEventId,
        historyEventId(started), namespace.name, namespace.id);
      const tasks = this.host.nextWorkflowTask(parent, history, parent);
      const events = tasks.length
        ? [event, await this.host.workflowTaskScheduledEventFromHistory(parent.nextEventId + 1, parent, history)]
        : [event];
      const result = await this.host.asyncStore.appendSignalHistory(parentKey, parent.nextEventId, events, tasks);
      if (result !== 'retry') return {};
    }
    throw new RpcError(status.ABORTED, 'Parent workflow changed');
  }

  private childCompletionEvent(
    child: WorkflowRecord,
    childHistory: Uint8Array[],
    eventId: number,
    initiatedEventId: number,
    startedEventId: number,
    namespace: string,
    namespaceId: string,
  ): Uint8Array {
    const terminal = childHistory.at(-1)!;
    const type = historyEventType(terminal);
    const common = {
      namespace,
      namespaceId,
      workflowExecution: { workflowId: child.workflowId, runId: child.runId },
      workflowType: { name: child.workflowType },
      initiatedEventId,
      startedEventId,
    };
    if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED) {
      return historyEvent(eventId, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED, 'childWorkflowExecutionCompletedEventAttributes', {
        ...common,
        result: eventAttributes(terminal, 'workflowExecutionCompletedEventAttributes')?.result,
      });
    }
    if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED) {
      const attrs = eventAttributes(terminal, 'workflowExecutionFailedEventAttributes');
      return historyEvent(eventId, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED, 'childWorkflowExecutionFailedEventAttributes', {
        ...common,
        failure: attrs?.failure,
        retryState: attrs?.retryState ?? RetryState.RETRY_STATE_UNSPECIFIED,
      });
    }
    if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED) {
      return historyEvent(eventId, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED, 'childWorkflowExecutionCanceledEventAttributes', {
        ...common,
        details: eventAttributes(terminal, 'workflowExecutionCanceledEventAttributes')?.details,
      });
    }
    if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT) {
      return historyEvent(eventId, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT, 'childWorkflowExecutionTimedOutEventAttributes', {
        ...common,
        retryState: eventAttributes(terminal, 'workflowExecutionTimedOutEventAttributes')?.retryState ?? RetryState.RETRY_STATE_TIMEOUT,
      });
    }
    return historyEvent(eventId, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED, 'childWorkflowExecutionTerminatedEventAttributes', {
      ...common,
      reason: eventAttributes(terminal, 'workflowExecutionTerminatedEventAttributes')?.reason ?? '',
      details: eventAttributes(terminal, 'workflowExecutionTerminatedEventAttributes')?.details,
    });
  }

  async processParentCloseTask(task: LeasedTask): Promise<void> {
    const parent = await this.host.asyncStore.getWorkflow(task);
    const history = parent ? await this.host.asyncStore.listHistory(parent) : [];
    const initiatedEvent = history.find(data => historyEventId(data) === task.scheduledEventId);
    const initiated = initiatedEvent
      ? eventAttributes(initiatedEvent, 'startChildWorkflowExecutionInitiatedEventAttributes')
      : undefined;
    const startedEvent = history.find(data =>
      historyEventType(data) === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED &&
      Number(eventAttributes(data, 'childWorkflowExecutionStartedEventAttributes')?.initiatedEventId ?? 0) === task.scheduledEventId,
    );
    const childInfo = startedEvent ? eventAttributes(startedEvent, 'childWorkflowExecutionStartedEventAttributes') : undefined;
    const execution = childInfo?.workflowExecution;
    const childNamespaceId = String(childInfo?.namespaceId ?? '');
    if (!initiated || !execution?.workflowId || !execution?.runId || !childNamespaceId) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const child = await this.findCurrentChildRun({
      namespaceId: childNamespaceId,
      workflowId: execution.workflowId,
      runId: execution.runId,
    });
    // findCurrentChildRun follows retries and continue-as-new to the open run, so a missing
    // or closed result means no child run remains for the parent close policy to act on.
    if (!child || !isOpenWorkflow(child.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    await this.applyChildParentClosePolicy(task.taskToken, child, Number(initiated.parentClosePolicy ?? 1));
  }

  private async findCurrentChildRun(key: WorkflowKey): Promise<WorkflowRecord | undefined> {
    let record = await this.host.asyncStore.getWorkflow(key);
    const seen = new Set<string>();
    let firstExecutionRunId: string | undefined;
    while (record && !isOpenWorkflow(record.status)) {
      if (seen.has(record.runId)) return undefined;
      seen.add(record.runId);
      const history = await this.host.asyncStore.listHistory(record);
      const startedEvent = history.find(data => historyEventId(data) === 1);
      const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
      firstExecutionRunId ??= String(started?.firstExecutionRunId ?? record.runId);
      const terminal = history.at(-1);
      if (!terminal) return undefined;
      const type = historyEventType(terminal);
      const attrs = type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED
        ? eventAttributes(terminal, 'workflowExecutionFailedEventAttributes')
        : type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT
          ? eventAttributes(terminal, 'workflowExecutionTimedOutEventAttributes')
          : type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
            ? eventAttributes(terminal, 'workflowExecutionContinuedAsNewEventAttributes')
            : undefined;
      const nextRunId = attrs?.newExecutionRunId;
      if (nextRunId) {
        record = await this.host.asyncStore.getWorkflow({ ...key, runId: nextRunId });
        continue;
      }
      const current = await this.host.asyncStore.getCurrentWorkflow(key.namespaceId, key.workflowId);
      if (!current || current.runId === record.runId) return undefined;
      const currentHistory = await this.host.asyncStore.listHistory(current);
      const currentStartEvent = currentHistory.find(data => historyEventId(data) === 1);
      const currentStarted = currentStartEvent
        ? eventAttributes(currentStartEvent, 'workflowExecutionStartedEventAttributes') : undefined;
      if (String(currentStarted?.firstExecutionRunId ?? current.runId) !== firstExecutionRunId) return undefined;
      record = current;
    }
    return record;
  }

  async applyChildParentClosePolicy(taskToken: string, child: WorkflowRecord, policy: number): Promise<void> {
    const childKey = this.host.key(child);
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const currentChild = await this.host.asyncStore.getWorkflow(childKey);
      if (!currentChild || !isOpenWorkflow(currentChild.status) || policy === 2) {
        await this.host.asyncStore.completeTask(taskToken);
        return;
      }
      let result: WorkflowSignalAppendResult | 'already-requested';
      try {
        // The parent's own cycle has ended by now, so only the child's is held here (see WorkflowWriteSerializer).
        result = await this.host.workflowWrites.run(childKey, () => policy === 3
          ? this.requestChildCancelOnParentClose(taskToken, currentChild)
          : this.terminateChildOnParentClose(currentChild));
      } catch (error) {
        if (!(error instanceof HistoryShardOwnershipLostError)) throw error;
        await this.applyChildParentClosePolicyOnOwner(taskToken, currentChild, policy);
        return;
      }
      if (result === 'retry') continue;
      await this.host.asyncStore.completeTask(taskToken);
      return;
    }
    throw new Error(`Child workflow ${child.workflowId}/${child.runId} changed while applying its parent close policy`);
  }

  private async requestChildCancelOnParentClose(
    taskToken: string, child: WorkflowRecord,
  ): Promise<WorkflowSignalAppendResult | 'already-requested'> {
    const childKey = this.host.key(child);
    const history = await this.host.asyncStore.listHistory(childKey);
    const buffered = await this.host.asyncStore.listBufferedWorkflowEvents(childKey);
    if ([...history, ...buffered].some(data =>
      historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED)) return 'already-requested';
    const childStartedEvent = history.find(data => historyEventId(data) === 1);
    const parentExecution = childStartedEvent
      ? eventAttributes(childStartedEvent, 'workflowExecutionStartedEventAttributes')?.parentWorkflowExecution
      : undefined;
    const events = [historyEvent(child.nextEventId,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
      'workflowExecutionCancelRequestedEventAttributes', {
        cause: '',
        identity: 'parent-close',
        requestId: `parent-close:${taskToken}`,
        // As in Temporal (applyParentClosePolicy), the request names the closed parent.
        ...(parentExecution?.workflowId ? {
          externalWorkflowExecution: {
            workflowId: String(parentExecution.workflowId),
            runId: String(parentExecution.runId ?? ''),
          },
        } : {}),
      })];
    const tasks = this.host.nextWorkflowTask(child, history, child);
    if (tasks.length) events.push(await this.host.workflowTaskScheduledEventFromHistory(child.nextEventId + 1, child, history));
    return this.host.asyncStore.appendSignalHistory(childKey, child.nextEventId, events, tasks);
  }

  private async terminateChildOnParentClose(child: WorkflowRecord): Promise<WorkflowSignalAppendResult> {
    const childKey = this.host.key(child);
    const history = await this.host.asyncStore.listHistory(childKey);
    const events = forceCloseEvents(
      history, await this.host.asyncStore.listBufferedWorkflowEvents(childKey), child.nextEventId,
    );
    events.push(historyEvent(child.nextEventId + events.length,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, 'workflowExecutionTerminatedEventAttributes', {
        reason: 'Parent workflow closed',
        identity: 'parent-close',
        cause: 0,
      }));
    return this.host.asyncStore.appendSignalHistory(
      childKey,
      child.nextEventId,
      events,
      [
        ...await this.host.workflowCloseActivityWorkerCommandTasks(child, history),
        ...this.childCloseTasks(child, history),
        ...this.parentCloseTasks(child, history),
      ],
      'terminated',
    );
  }

  private async applyChildParentClosePolicyOnOwner(taskToken: string, child: WorkflowRecord, policy: number): Promise<void> {
    const namespace = await this.host.asyncStore.getNamespaceById(child.namespaceId);
    if (!namespace || !isOpenWorkflow(child.status) || policy === 2) {
      await this.host.asyncStore.completeTask(taskToken);
      return;
    }
    const request = {
      namespace: namespace.name,
      workflowExecution: { workflowId: child.workflowId, runId: child.runId },
      identity: 'parent-close',
    };
    try {
      if (policy === 3) {
        const history = await this.host.asyncStore.listHistory(child);
        const started = history.find(data => historyEventId(data) === 1);
        const parent = started ? eventAttributes(started, 'workflowExecutionStartedEventAttributes')?.parentWorkflowExecution : undefined;
        if (!parent?.workflowId || !parent.runId) throw new Error('Child workflow is missing its parent');
        await this.host.externalWorkflowFromProcessor('requestCancelWorkflowExecution', {
          ...request, requestId: `parent-close:${taskToken}`,
        }, { externalWorkflowExecution: { workflowId: parent.workflowId, runId: parent.runId } });
      } else {
        await this.host.terminateWorkflowFromProcessor({ ...request, reason: 'Parent workflow closed' });
      }
    } catch (error) {
      if (!(error instanceof RpcError) ||
        (error.code !== status.NOT_FOUND && error.code !== status.FAILED_PRECONDITION)) throw error;
    }
    await this.host.asyncStore.completeTask(taskToken);
  }

  async processExternalWorkflowTask(task: LeasedTask): Promise<void> {
    const source = await this.host.asyncStore.getWorkflow(task);
    const sourceNamespace = source ? await this.host.asyncStore.getNamespaceById(source.namespaceId) : undefined;
    const sourceHistory = source ? await this.host.asyncStore.listHistory(source) : [];
    const signal = task.kind === 'external-signal';
    const initiatedEvent = sourceHistory.find(data => historyEventId(data) === task.scheduledEventId);
    const decodedInitiated = initiatedEvent ? decodeHistoryEvent(initiatedEvent) : undefined;
    const signalInitiated = decodedInitiated?.signalExternalWorkflowExecutionInitiatedEventAttributes ?? undefined;
    const cancelInitiated = decodedInitiated?.requestCancelExternalWorkflowExecutionInitiatedEventAttributes ?? undefined;
    const initiated = signal ? signalInitiated : cancelInitiated;
    if (!source || !sourceNamespace || !initiated || !isOpenWorkflow(source.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const namespaceName = String(initiated.namespace || sourceNamespace.name);
    const targetNamespace = await this.host.asyncStore.getNamespaceByName(namespaceName);
    const execution = initiated.workflowExecution;
    const workflowId = String(execution?.workflowId ?? '');
    const requestedRunId = String(execution?.runId ?? '');
    const targetClaimId = String(task.scheduledEventId);
    const storedTarget = requestedRunId ? undefined
      : await this.host.asyncStore.getActivityExecutionRequestData(source, 'external-workflow-target', targetClaimId);
    const runId = requestedRunId || (storedTarget ? Buffer.from(storedTarget).toString('utf8') : '');
    let target: WorkflowRecord | undefined;
    let failureCause: number | undefined;
    if (!targetNamespace) {
      failureCause = signal
        ? SignalExternalFailureCause.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND
        : CancelExternalFailureCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND;
    } else if (workflowId === source.workflowId && targetNamespace.id === source.namespaceId) {
      // As in Temporal, a workflow cannot signal or cancel its own workflow ID, whichever run the command names.
      failureCause = signal
        ? SignalExternalFailureCause.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
        : CancelExternalFailureCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND;
    } else if (workflowId) {
      target = runId
        ? await this.host.asyncStore.getWorkflow({ namespaceId: targetNamespace.id, workflowId, runId })
        : await this.host.asyncStore.getCurrentWorkflow(targetNamespace.id, workflowId);
      if (!target) {
        failureCause = signal
          ? SignalExternalFailureCause.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
          : CancelExternalFailureCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND;
      }
    }
    if (target && initiated.childWorkflowOnly) {
      const targetHistory = await this.host.asyncStore.listHistory(target);
      const startEvent = targetHistory.find(data => historyEventId(data) === 1);
      const started = startEvent ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes') : undefined;
      const parent = started?.parentWorkflowExecution;
      if (parent?.workflowId !== source.workflowId || parent?.runId !== source.runId ||
        (started?.parentWorkflowNamespaceId && started.parentWorkflowNamespaceId !== source.namespaceId)) {
        target = undefined;
        failureCause = signal
          ? SignalExternalFailureCause.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
          : CancelExternalFailureCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND;
      }
    }
    let delivered = false;
    if (target && (!isOpenWorkflow(target.status) ||
      (!runId && target.startTime > timestampMilliseconds(decodedInitiated?.eventTime)))) {
      const previousDelivery = await this.externalWorkflowDeliveryTarget(target, source, task, signal,
        runId !== '', timestampMilliseconds(decodedInitiated?.eventTime));
      if (previousDelivery) {
        target = previousDelivery;
        delivered = true;
      }
    }
    if (target && !delivered && !isOpenWorkflow(target.status)) {
      target = undefined;
      failureCause = signal
        ? SignalExternalFailureCause.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
        : CancelExternalFailureCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND;
    }

    if (target && !delivered && !requestedRunId && !storedTarget) {
      // Pin the chosen run before delivery so a retry cannot reach a later run with the same Workflow ID.
      const claim = await this.host.asyncStore.appendSignalHistory(source, source.nextEventId, [], [], undefined,
        { requestType: 'external-workflow-target-claim', requestId: targetClaimId }, undefined, {
          activityExecutionRequestDataUpdates: [{
            requestType: 'external-workflow-target', requestId: targetClaimId, requestData: Buffer.from(target.runId),
          }],
        });
      if (claim !== 'appended') throw new WorkflowHistoryConflictError(source.nextEventId, source.nextEventId + 1);
    }

    if (target && targetNamespace) {
      const requestId = `external:${source.runId}:${task.scheduledEventId}`;
      try {
        if (signal) {
          if (!delivered) await this.host.externalWorkflowFromProcessor('signalWorkflowExecution', {
            namespace: targetNamespace.name,
            workflowExecution: { workflowId: target.workflowId, runId: target.runId },
            signalName: signalInitiated?.signalName,
            input: signalInitiated?.input,
            header: signalInitiated?.header,
            identity: 'external-workflow',
            requestId,
          }, { externalWorkflowExecution: { workflowId: source.workflowId, runId: source.runId } });
          await this.appendExternalWorkflowResolution(task, EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
            'externalWorkflowExecutionSignaledEventAttributes', {
              initiatedEventId: task.scheduledEventId,
              namespace: targetNamespace.name,
              namespaceId: targetNamespace.id,
              workflowExecution: { workflowId: target.workflowId, runId: target.runId },
              control: initiated.control ?? '',
            });
        } else {
          if (!delivered) await this.host.externalWorkflowFromProcessor('requestCancelWorkflowExecution', {
            namespace: targetNamespace.name,
            workflowExecution: { workflowId: target.workflowId, runId: target.runId },
            identity: 'external-workflow',
            reason: cancelInitiated?.reason ?? '',
            requestId,
          }, {
            externalWorkflowExecution: { workflowId: source.workflowId, runId: source.runId },
            externalInitiatedEventId: task.scheduledEventId,
          });
          await this.appendExternalWorkflowResolution(task, EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
            'externalWorkflowExecutionCancelRequestedEventAttributes', {
              initiatedEventId: task.scheduledEventId,
              namespace: targetNamespace.name,
              namespaceId: targetNamespace.id,
              workflowExecution: { workflowId: target.workflowId, runId: target.runId },
              control: initiated.control ?? '',
            });
        }
        return;
      } catch (error) {
        // The target closed after it was resolved: signal reports NOT_FOUND, cancel FAILED_PRECONDITION.
        if (!(error instanceof RpcError) ||
          (error.code !== status.FAILED_PRECONDITION && error.code !== status.NOT_FOUND)) throw error;
        failureCause = signal
          ? SignalExternalFailureCause.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
          : CancelExternalFailureCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND;
      }
    }

    const failureEventType = signal
      ? EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED
      : EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED;
    const failureAttribute = signal
      ? 'signalExternalWorkflowExecutionFailedEventAttributes'
      : 'requestCancelExternalWorkflowExecutionFailedEventAttributes';
    await this.appendExternalWorkflowResolution(task, failureEventType, failureAttribute, {
      cause: failureCause ?? 0,
      workflowTaskCompletedEventId: Number(initiated.workflowTaskCompletedEventId ?? 0),
      namespace: namespaceName,
      namespaceId: targetNamespace?.id ?? '',
      workflowExecution: { workflowId, runId: requestedRunId },
      initiatedEventId: task.scheduledEventId,
      control: initiated.control ?? '',
    });
  }

  /** Finds a delivery committed before the sender could record its outcome. */
  private async externalWorkflowDeliveryTarget(
    target: WorkflowRecord, source: WorkflowRecord, task: LeasedTask, signal: boolean,
    explicitRun: boolean, initiatedAt: number,
  ): Promise<WorkflowRecord | undefined> {
    const requestId = `external:${source.runId}:${task.scheduledEventId}`;
    const visited = new Set<string>();
    let candidate: WorkflowRecord | undefined = target;
    while (candidate && !visited.has(candidate.runId)) {
      visited.add(candidate.runId);
      if (!signal && await this.host.asyncStore.hasActivityExecutionRequest(candidate, 'workflow-cancel', requestId)) return candidate;
      const history = await this.host.asyncStore.listHistory(candidate);
      const buffered = await this.host.asyncStore.listBufferedWorkflowEvents(candidate);
      for (const data of [...history, ...buffered]) {
        const type = historyEventType(data);
        if (signal && type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED &&
          eventAttributes(data, 'workflowExecutionSignaledEventAttributes')?.requestId === requestId) return candidate;
        if (!signal && type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) {
          const attrs = eventAttributes(data, 'workflowExecutionCancelRequestedEventAttributes');
          if (attrs?.externalWorkflowExecution?.workflowId === source.workflowId &&
            attrs.externalWorkflowExecution.runId === source.runId &&
            Number(attrs.externalInitiatedEventId) === task.scheduledEventId) return candidate;
        }
      }
      if (explicitRun || candidate.startTime <= initiatedAt) break;
      const start = history.find(data => historyEventId(data) === 1);
      const previousRunId = start ? String(eventAttributes(start, 'workflowExecutionStartedEventAttributes')?.continuedExecutionRunId ?? '') : '';
      if (!previousRunId) break;
      candidate = await this.host.asyncStore.getWorkflow({ ...candidate, runId: previousRunId });
    }
    return undefined;
  }

  private async appendExternalWorkflowResolution(
    task: LeasedTask,
    eventType: number,
    attributeName: string,
    attributes: Record<string, unknown>,
  ): Promise<void> {
    const source = await this.host.asyncStore.getWorkflow(task);
    if (!source || !isOpenWorkflow(source.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const history = await this.host.asyncStore.listHistory(source);
    const event = historyEvent(source.nextEventId, eventType, attributeName, attributes);
    const tasks = this.host.nextWorkflowTask(source, history, source);
    const events = tasks.length
      ? [event, await this.host.workflowTaskScheduledEventFromHistory(source.nextEventId + 1, source, history)]
      : [event];
    await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, source, events, {
      newTasks: tasks,
      mutation: { clearActivityExecutionRequestData: {
        requestType: 'external-workflow-target', requestId: String(task.scheduledEventId),
      } },
    });
  }

  pendingChildExecutions(history: Uint8Array[]): Array<Record<string, unknown>> {
    const pending = new Map<number, {
      workflowId: string;
      runId: string;
      workflowTypeName: string;
      initiatedId: number;
      parentClosePolicy: number;
    }>();
    const closedTypes = new Set([
      EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
    ]);
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED) {
        const attrs = eventAttributes(data, 'startChildWorkflowExecutionInitiatedEventAttributes');
        const initiatedId = historyEventId(data);
        pending.set(initiatedId, {
          workflowId: String(attrs?.workflowId ?? ''),
          runId: '',
          workflowTypeName: String(attrs?.workflowType?.name ?? ''),
          initiatedId,
          parentClosePolicy: Number(attrs?.parentClosePolicy ?? 1),
        });
      } else if (type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) {
        const attrs = eventAttributes(data, 'childWorkflowExecutionStartedEventAttributes');
        const initiatedId = Number(attrs?.initiatedEventId ?? 0);
        const child = pending.get(initiatedId);
        if (!child) continue;
        const execution = attrs?.workflowExecution;
        child.workflowId = String(execution?.workflowId ?? child.workflowId);
        child.runId = String(execution?.runId ?? '');
        child.workflowTypeName = String(attrs?.workflowType?.name ?? child.workflowTypeName);
      } else if (closedTypes.has(type)) {
        const attributeName = type === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED
          ? 'startChildWorkflowExecutionFailedEventAttributes'
          : type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED ? 'childWorkflowExecutionCompletedEventAttributes'
            : type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED ? 'childWorkflowExecutionFailedEventAttributes'
              : type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED ? 'childWorkflowExecutionCanceledEventAttributes'
                : type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT ? 'childWorkflowExecutionTimedOutEventAttributes'
                  : 'childWorkflowExecutionTerminatedEventAttributes';
        const attrs = eventAttributes(data, attributeName);
        pending.delete(Number(attrs?.initiatedEventId ?? 0));
      }
    }
    return [...pending.values()];
  }

  pendingChildStartTasks(history: Uint8Array[], key: WorkflowKey): NewTask[] {
    const initiated = new Set<number>();
    const started = new Set<number>();
    const failed = new Set<number>();
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED) initiated.add(historyEventId(data));
      else if (type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) {
        started.add(Number(eventAttributes(data, 'childWorkflowExecutionStartedEventAttributes')?.initiatedEventId ?? 0));
      } else if (type === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED) {
        failed.add(Number(eventAttributes(data, 'startChildWorkflowExecutionFailedEventAttributes')?.initiatedEventId ?? 0));
      }
    }
    return [...initiated].filter(id => !started.has(id) && !failed.has(id)).map(scheduledEventId => ({
      ...key,
      kind: 'child-start',
      taskQueue: '',
      scheduledEventId,
    }));
  }

  childCloseTasks(record: WorkflowRecord, history: readonly Uint8Array[]): NewTask[] {
    return childCloseTasks(this.host.key(record), history);
  }

  parentCloseTasks(record: WorkflowRecord, history: readonly Uint8Array[]): NewTask[] {
    return parentCloseTasks(this.host.key(record), history);
  }
}
