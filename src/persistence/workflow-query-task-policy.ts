import type { WorkflowStatus } from '../domain.js';
import {
  EventType,
  historyEventHeader,
  pendingFirstWorkflowTaskBackoff,
  workflowTaskHistoryState,
  type WorkflowQueryTaskPolicySummary,
} from '../history/events.js';
import type { WorkflowQueryTaskCreation } from './store.js';

export function shouldCreateStandaloneWorkflowQueryTask(
  policy: WorkflowQueryTaskCreation | undefined,
  workflowStatus: WorkflowStatus | undefined,
  history: readonly Uint8Array[],
): boolean {
  if (policy !== 'when-needed') return policy ?? true;
  if (workflowStatus !== 'running') return true;
  if (workflowTaskHistoryState(history) === 'scheduled' || pendingFirstWorkflowTaskBackoff(history)) return false;
  return true;
}

export function shouldCreateStandaloneWorkflowQueryTaskFromSummary(
  policy: WorkflowQueryTaskCreation | undefined,
  workflowStatus: WorkflowStatus | undefined,
  summary: WorkflowQueryTaskPolicySummary,
): boolean {
  if (policy !== 'when-needed') return policy ?? true;
  if (workflowStatus !== 'running') return true;
  return summary.workflowTaskState !== 'scheduled' && !summary.pendingFirstWorkflowTaskBackoff;
}

export class WorkflowQueryTaskHistoryScanner {
  private expectedEventId: number;
  private foundLatestTransition = false;
  private completeValue: boolean;
  private decisionValue: boolean | undefined;

  constructor(throughEventId: number) {
    this.expectedEventId = throughEventId;
    this.completeValue = !Number.isSafeInteger(throughEventId) || throughEventId < 0;
    if (throughEventId === 0) {
      this.completeValue = true;
      this.decisionValue = true;
    }
  }

  get complete(): boolean {
    return this.completeValue;
  }

  get decision(): boolean | undefined {
    return this.decisionValue;
  }

  get beforeEventId(): number {
    return this.expectedEventId + 1;
  }

  get pageSize(): number {
    return Math.min(100, this.expectedEventId);
  }

  acceptPage(events: readonly Uint8Array[]): void {
    if (this.completeValue) throw new Error('Workflow query history scanner is complete');
    const requestedPageSize = this.pageSize;
    if (events.length === 0 || events.length > requestedPageSize) {
      this.completeValue = true;
      return;
    }
    for (const event of events) {
      const header = historyEventHeader(event);
      if (header.eventId !== this.expectedEventId) {
        this.completeValue = true;
        return;
      }
      this.expectedEventId -= 1;
      if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) {
        this.decisionValue = this.foundLatestTransition;
        this.completeValue = true;
        return;
      }
      if (!this.foundLatestTransition && (
        header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED ||
        header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
        header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
        header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT
      )) {
        this.foundLatestTransition = true;
      }
      if (header.eventId === 1) {
        this.decisionValue = pendingFirstWorkflowTaskBackoff([event]) === undefined;
        this.completeValue = true;
        return;
      }
    }
    if (this.expectedEventId === 0) {
      this.decisionValue = true;
      this.completeValue = true;
    } else if (events.length !== requestedPageSize) {
      this.completeValue = true;
    }
  }
}
