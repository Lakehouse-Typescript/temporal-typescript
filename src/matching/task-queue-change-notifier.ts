import { monotonicNow, scheduleTimeout } from '../timers.js';

interface QueueVersion {
  version: number;
  expiresAt: number;
}

const queueVersionTtlMs = 60_000;
const maxTrackedQueueVersions = 10_000;

export class MatchingTaskQueueChangeNotifier {
  // Every entry has the same TTL and is re-inserted on update, so the map stays ordered by expiry.
  private readonly versions = new Map<string, QueueVersion>();
  private readonly waiters = new Map<string, Set<() => void>>();
  private expiryTimer: ReturnType<typeof setTimeout> | undefined;
  private expiryTimerAt: number | undefined;

  /** Number of retained queue versions; exposed for leak regression tests. */
  get trackedQueueCount(): number {
    return this.versions.size;
  }

  getVersion(namespaceId: string, taskQueue: string): number {
    const key = this.key(namespaceId, taskQueue);
    const state = this.versions.get(key);
    if (!state) return 0;
    if (state.expiresAt <= monotonicNow()) {
      this.versions.delete(key);
      this.scheduleExpiryCleanup();
      return 0;
    }
    return state.version;
  }

  notify(namespaceId: string, taskQueue: string): void {
    const key = this.key(namespaceId, taskQueue);
    const current = this.getVersion(namespaceId, taskQueue);
    const version = current >= Number.MAX_SAFE_INTEGER ? 1 : current + 1;
    const now = monotonicNow();
    this.versions.delete(key);
    this.versions.set(key, { version, expiresAt: now + queueVersionTtlMs });
    this.evictExpired(now);
    this.evictOverCapacity();
    this.scheduleExpiryCleanup();
    for (const wake of this.waiters.get(key) ?? []) wake();
  }

  close(): void {
    this.clearExpiryTimer();
  }

  private scheduleExpiryCleanup(): void {
    const first = this.versions.values().next().value as QueueVersion | undefined;
    if (!first) {
      this.clearExpiryTimer();
      return;
    }
    if (this.expiryTimer && this.expiryTimerAt === first.expiresAt) return;
    this.clearExpiryTimer();
    this.expiryTimerAt = first.expiresAt;
    this.expiryTimer = setTimeout(() => {
      this.expiryTimer = undefined;
      this.expiryTimerAt = undefined;
      this.evictExpired(monotonicNow());
      this.scheduleExpiryCleanup();
    }, Math.max(0, first.expiresAt - monotonicNow()));
    this.expiryTimer.unref();
  }

  private clearExpiryTimer(): void {
    if (this.expiryTimer) clearTimeout(this.expiryTimer);
    this.expiryTimer = undefined;
    this.expiryTimerAt = undefined;
  }

  private evictExpired(now: number): void {
    for (const [key, state] of this.versions) {
      if (state.expiresAt > now) break;
      // Waiters on an expired queue still hold its old version; they wake on their own timeout.
      this.versions.delete(key);
    }
  }

  private evictOverCapacity(): void {
    while (this.versions.size > maxTrackedQueueVersions) {
      const oldestKey = this.versions.keys().next().value as string | undefined;
      if (oldestKey === undefined) return;
      this.versions.delete(oldestKey);
    }
  }

  waitForChange(
    namespaceId: string,
    taskQueue: string,
    afterVersion: number,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<void> {
    if (signal?.aborted || this.getVersion(namespaceId, taskQueue) !== afterVersion) return Promise.resolve();
    const key = this.key(namespaceId, taskQueue);
    return new Promise(resolve => {
      const listeners = this.waiters.get(key) ?? new Set<() => void>();
      let settled = false;
      const finish = (): void => {
        if (settled) return;
        settled = true;
        timer.clear();
        signal?.removeEventListener('abort', finish);
        listeners.delete(finish);
        if (listeners.size === 0) this.waiters.delete(key);
        resolve();
      };
      const timer = scheduleTimeout(finish, timeoutMs);
      listeners.add(finish);
      this.waiters.set(key, listeners);
      signal?.addEventListener('abort', finish, { once: true });
      if (signal?.aborted || this.getVersion(namespaceId, taskQueue) !== afterVersion) finish();
    });
  }

  private key(namespaceId: string, taskQueue: string): string {
    return JSON.stringify([namespaceId, taskQueue]);
  }
}
