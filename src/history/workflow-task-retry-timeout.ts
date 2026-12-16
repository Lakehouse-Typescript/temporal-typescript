import { fingerprint32 } from 'farmhashjs';
import type { WorkflowKey } from '../domain.js';

export const defaultWorkflowTaskRetryMaxIntervalMs = 10 * 60 * 1_000;
export const maximumWorkflowTaskRetryIntervalMs = 9_223_372_036_854;

const initialRetryIntervalMs = 5_000;
const retryBackoffMinAttempts = 3;

/** Adds the retry delay to the Workflow Task's start-to-close timeout. */
export function workflowTaskStartToCloseTimeout(
  timeout: { seconds?: number | null; nanos?: number | null },
  key: WorkflowKey,
  scheduledEventId: number,
  attempt: number,
  maxIntervalMs = defaultWorkflowTaskRetryMaxIntervalMs,
): { seconds: number; nanos: number } {
  const seconds = timeout.seconds ?? 0;
  const nanos = timeout.nanos ?? 0;
  if (attempt <= retryBackoffMinAttempts) return { seconds, nanos };

  const intervalMs = Math.min(
    initialRetryIntervalMs * 2 ** Math.min(attempt - retryBackoffMinAttempts - 1, 42),
    maxIntervalMs === 0 ? maximumWorkflowTaskRetryIntervalMs : maxIntervalMs,
  );
  // Keep jitter stable for a task across history reads, restarts, and shard handoffs.
  const hash = fingerprint32(JSON.stringify([key.namespaceId, key.workflowId, key.runId, scheduledEventId, attempt]));
  const delayMs = Math.floor(intervalMs * (0.8 + 0.2 * hash / 0x1_0000_0000));
  const totalNanos = nanos + (delayMs % 1_000) * 1_000_000;
  return {
    seconds: seconds + Math.floor(delayMs / 1_000) + Math.floor(totalNanos / 1_000_000_000),
    nanos: totalNanos % 1_000_000_000,
  };
}
