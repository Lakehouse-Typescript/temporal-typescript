import { eventAttributes, EventType, historyEventType } from '../history/events.js';

/**
 * The "previous started event ID" Temporal reports to workers is the started event of the last *completed* workflow
 * task. A failed or timed-out task's started event does not count: the worker never committed that task, so events
 * after the last completion are still new to it. Stores find it by scanning history backwards with this function.
 *
 * Returns the started event ID that a WORKFLOW_TASK_COMPLETED event references, or undefined for any other event.
 */
export function completedWorkflowTaskStartedEventId(eventData: Uint8Array): number | undefined {
  if (historyEventType(eventData) !== EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) return undefined;
  return Number(eventAttributes(eventData, 'workflowTaskCompletedEventAttributes')?.startedEventId ?? 0);
}
