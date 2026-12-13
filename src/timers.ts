import { performance } from 'node:perf_hooks';

export const MAX_NODE_TIMER_DELAY_MS = 2_147_483_647;

export interface CancellableTimeout {
  clear(): void;
}

/** Returns a process-local monotonic timestamp for elapsed-time budgets and caches. */
export function monotonicNow(): number {
  return performance.now();
}

/**
 * Schedules a timeout without Node's oversized-delay coercion. Delays above the native timer limit
 * are re-armed in bounded chunks until the original monotonic deadline is reached.
 */
export function scheduleTimeout(callback: () => void, delayMs: number): CancellableTimeout {
  if (!Number.isFinite(delayMs)) throw new RangeError('Timeout duration must be finite');
  const deadline = monotonicNow() + Math.max(0, delayMs);
  let timer: ReturnType<typeof setTimeout> | undefined;
  let cleared = false;

  const arm = (): void => {
    if (cleared) return;
    const remainingMs = deadline - monotonicNow();
    if (remainingMs <= 0) {
      cleared = true;
      timer = undefined;
      callback();
      return;
    }
    timer = setTimeout(arm, Math.min(remainingMs, MAX_NODE_TIMER_DELAY_MS));
  };

  timer = setTimeout(arm, Math.min(Math.max(0, delayMs), MAX_NODE_TIMER_DELAY_MS));
  return {
    clear(): void {
      if (cleared) return;
      cleared = true;
      if (timer) clearTimeout(timer);
      timer = undefined;
    },
  };
}

/** Waits for a timeout or resolves immediately when the signal is aborted. */
export function waitForTimeout(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.resolve();
  return new Promise(resolve => {
    const finish = (): void => {
      timer.clear();
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    const timer = scheduleTimeout(finish, delayMs);
    signal?.addEventListener('abort', finish, { once: true });
    if (signal?.aborted) finish();
  });
}

export function leaseRefreshIntervalMs(leaseMs: number, minimumMs = 1_000): number {
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 0) {
    throw new RangeError('Lease duration must be a non-negative safe integer');
  }
  if (!Number.isSafeInteger(minimumMs) || minimumMs < 1 || minimumMs > MAX_NODE_TIMER_DELAY_MS) {
    throw new RangeError('Minimum timer interval must be a positive safe integer within the Node timer range');
  }
  return Math.min(MAX_NODE_TIMER_DELAY_MS, Math.max(minimumMs, Math.floor(leaseMs / 3)));
}
