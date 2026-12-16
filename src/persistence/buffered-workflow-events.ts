export const maxBufferedWorkflowEventsPageSize = 1_000;

export function validateBufferedWorkflowEventsPage(afterSequenceId: number, limit: number): void {
  if (!Number.isSafeInteger(afterSequenceId) || afterSequenceId < 0) {
    throw new RangeError('Buffered event cursor must be a non-negative safe integer');
  }
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > maxBufferedWorkflowEventsPageSize) {
    throw new RangeError(`Buffered event page size must be between 1 and ${maxBufferedWorkflowEventsPageSize}`);
  }
}
