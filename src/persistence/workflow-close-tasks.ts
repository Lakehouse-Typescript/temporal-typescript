/**
 * Close-time tasks that a run's own History determines, for the one close a History store makes by itself: the
 * termination it substitutes for an append that pushes a run past its History count or size limit. Every other close
 * is built by the History service, which adds these same tasks through the same functions (ChildWorkflows in
 * src/history/workflows/child-workflows.ts) alongside the closing event. The stores add the worker-command tasks that
 * cancel running Activities themselves, on every close, from their own Activity state.
 *
 * Without these tasks a limit-terminated child never reports CHILD_WORKFLOW_EXECUTION_TERMINATED to its parent, and a
 * limit-terminated parent never applies its children's parent close policies.
 */
import type { NewTask, WorkflowKey } from '../domain.js';
import { eventAttributes, EventType, historyEventId, historyEventType } from '../history/events.js';
import { temporal } from '../temporal-proto.js';

const PARENT_CLOSE_POLICY_TERMINATE = temporal.api.enums.v1.ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE;
const PARENT_CLOSE_POLICY_ABANDON = temporal.api.enums.v1.ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON;

/**
 * The child-close task that reports the run's close to its parent (when it has one), then a parent-close task for each
 * child the run started whose parent close policy is not ABANDON. `history` is the run's History before the close.
 */
export function workflowCloseRelationTasks(key: WorkflowKey, history: readonly Uint8Array[]): NewTask[] {
  return [...childCloseTasks(key, history), ...parentCloseTasks(key, history)];
}

/** The task that reports the run's close to its parent, if the run is a child workflow. */
export function childCloseTasks(key: WorkflowKey, history: readonly Uint8Array[]): NewTask[] {
  const startedEvent = history.find(data => historyEventId(data) === 1);
  const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
  const parent = started?.parentWorkflowExecution;
  const parentInitiatedEventId = Number(started?.parentInitiatedEventId ?? 0);
  if (!parent?.workflowId || !parent.runId || parentInitiatedEventId <= 0) return [];
  return [{ ...workflowKey(key), kind: 'child-close', taskQueue: '', scheduledEventId: parentInitiatedEventId }];
}

/** One task per child the run started whose parent close policy is not ABANDON, to apply that policy. */
export function parentCloseTasks(key: WorkflowKey, history: readonly Uint8Array[]): NewTask[] {
  const startedChildren = new Set<number>();
  for (const data of history) {
    if (historyEventType(data) !== EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) continue;
    startedChildren.add(Number(eventAttributes(data, 'childWorkflowExecutionStartedEventAttributes')?.initiatedEventId ?? 0));
  }
  const tasks: NewTask[] = [];
  for (const data of history) {
    if (historyEventType(data) !== EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED) continue;
    const initiatedEventId = historyEventId(data);
    const policy = Number(eventAttributes(data, 'startChildWorkflowExecutionInitiatedEventAttributes')?.parentClosePolicy ??
      PARENT_CLOSE_POLICY_TERMINATE);
    if (startedChildren.has(initiatedEventId) && policy !== PARENT_CLOSE_POLICY_ABANDON) {
      tasks.push({ ...workflowKey(key), kind: 'parent-close', taskQueue: '', scheduledEventId: initiatedEventId });
    }
  }
  return tasks;
}

function workflowKey(key: WorkflowKey): WorkflowKey {
  return { namespaceId: key.namespaceId, workflowId: key.workflowId, runId: key.runId };
}
