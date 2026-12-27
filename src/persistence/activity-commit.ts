import { WorkflowHistoryConflictError, type ActivityExecutionStateRecord } from '../domain.js';

/**
 * An activity can start or enter backoff without advancing History. Conversely, a retry
 * writes no events of its own, so it must explicitly check for a new cancel request.
 */
export interface ActivityCommitCondition {
  nextEventId: number;
  stateTransitionCount?: number | undefined;
  attempts?: ReadonlyMap<number, ActivityExecutionStateRecord | undefined>;
}

/** @internal Activity metadata changed while the History event IDs stayed the same. */
export class ActivityStateConflictError extends WorkflowHistoryConflictError {
  constructor(nextEventId: number, scheduledEventId: number) {
    super(nextEventId, nextEventId);
    this.name = 'ActivityStateConflictError';
    this.message = `Activity scheduled at event ${scheduledEventId} changed during the commit`;
  }
}

/**
 * Called under the workflow write lock. An unchanged counter saves a read per cancellation.
 * On older rows without a counter, or after unrelated writes, check just the affected attempts.
 */
export function needsActivityStateCheck(
  condition: ActivityCommitCondition,
  nextEventId: number,
  stateTransitionCount: number | undefined,
): boolean {
  if (condition.nextEventId !== nextEventId) throw new WorkflowHistoryConflictError(condition.nextEventId, nextEventId);
  return condition.attempts !== undefined &&
    (stateTransitionCount === undefined || condition.stateTransitionCount !== stateTransitionCount);
}

export function assertActivityAttempt(
  nextEventId: number,
  scheduledEventId: number,
  expected: ActivityExecutionStateRecord | undefined,
  current: ActivityExecutionStateRecord | undefined,
): void {
  if (expected?.state !== current?.state || expected?.attempt !== current?.attempt ||
    expected?.requestId !== current?.requestId || expected?.workerTaskToken !== current?.workerTaskToken) {
    throw new ActivityStateConflictError(nextEventId, scheduledEventId);
  }
}
