export const MAX_DURABLE_RETRY_DELAY_MS = 60_000;

export interface RetryBackoffOptions {
  initialIntervalMs?: number;
  maximumDelayMs?: number;
  minimumDelayMs?: number;
}

/** Exponential durable-task retry delay with bounded jitter and an optional minimum delay. */
export function retryDelayMsWithJitter(attempts: number, options: RetryBackoffOptions = {}): number {
  const initialIntervalMs = options.initialIntervalMs ?? 250;
  const maximumDelayMs = options.maximumDelayMs ?? MAX_DURABLE_RETRY_DELAY_MS;
  const minimumDelayMs = options.minimumDelayMs ?? 0;
  if (!Number.isSafeInteger(attempts) || attempts < 0 || !Number.isSafeInteger(initialIntervalMs) ||
    initialIntervalMs < 1 || !Number.isSafeInteger(maximumDelayMs) || maximumDelayMs < 1 ||
    !Number.isSafeInteger(minimumDelayMs) || minimumDelayMs < 0 || minimumDelayMs > maximumDelayMs) {
    throw new RangeError('Durable retry backoff options are invalid');
  }
  const backoffMs = Math.max(minimumDelayMs,
    Math.min(maximumDelayMs, initialIntervalMs * 2 ** Math.min(attempts, 8)));
  const jitteredMs = Math.round(backoffMs * (0.8 + Math.random() * 0.4));
  return Math.max(minimumDelayMs, Math.min(maximumDelayMs, jitteredMs));
}
