import { randomUUID } from 'node:crypto';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { retryDelayMsWithJitter } from '../persistence/retry-backoff.js';
import { leaseRefreshIntervalMs, monotonicNow } from '../timers.js';
import { ChasmEngine } from './engine.js';
import { ChasmRegistry } from './registry.js';

export interface ChasmTaskWorkerOptions {
  workerId?: string;
  leaseMs?: number;
  /** Attempts after which a failing task is dropped with a terminal error log instead of retried. */
  maxAttempts?: number;
}

export const CHASM_TASK_WORKER_LEASE_MS = 30_000;
export const CHASM_TASK_WORKER_MAX_ATTEMPTS = 20;

export class ChasmTaskLeaseLostError extends Error {
  constructor(taskId: string, workerId: string) {
    super(`CHASM task lease ${taskId} is no longer owned by ${workerId}`);
    this.name = 'ChasmTaskLeaseLostError';
  }
}

export class ChasmTaskWorker {
  private readonly workerId: string;
  private readonly leaseMs: number;
  private readonly maxAttempts: number;

  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly engine: ChasmEngine,
    private readonly registry: ChasmRegistry,
    options: ChasmTaskWorkerOptions = {},
  ) {
    this.workerId = options.workerId ?? `chasm-${randomUUID()}`;
    this.leaseMs = options.leaseMs ?? CHASM_TASK_WORKER_LEASE_MS;
    this.maxAttempts = options.maxAttempts ?? CHASM_TASK_WORKER_MAX_ATTEMPTS;
    if (!this.workerId || !Number.isSafeInteger(this.leaseMs) || this.leaseMs < 1_000 ||
      !Number.isSafeInteger(this.maxAttempts) || this.maxAttempts < 1) {
      throw new Error('CHASM task worker identity, lease duration, or attempt limit is invalid');
    }
  }

  async runOnce(now = Date.now()): Promise<boolean> {
    const leaseClockStartedAt = monotonicNow();
    const leaseClockNow = (): number => now + Math.floor(monotonicNow() - leaseClockStartedAt);
    const clock = await this.store.getTestServiceTimeSkippingState(now);
    const taskTime = clock?.enabled ? clock.currentTime : now;
    const task = await this.store.leaseChasmTask(
      taskTime, this.leaseMs, this.workerId, this.registry.taskTypeIds(), now,
    );
    if (!task) return false;

    const heartbeatIntervalMs = leaseRefreshIntervalMs(this.leaseMs, 250);
    const leaseLost = new AbortController();
    let leaseUntil = task.leaseUntil ?? now + this.leaseMs;
    const leaseCheckAt = leaseClockNow();
    if (leaseUntil <= leaseCheckAt) return true;
    if (leaseUntil - leaseCheckAt <= heartbeatIntervalMs * 2) {
      const renewedAt = leaseClockNow();
      const renewedUntil = renewedAt + this.leaseMs;
      if (!await this.store.renewChasmTaskLease(task.id, this.workerId, task.attempt, renewedAt, renewedUntil) ||
        renewedUntil - leaseClockNow() <= heartbeatIntervalMs) return true;
      leaseUntil = renewedUntil;
    }
    let renewal: Promise<void> | undefined;
    const heartbeat = setInterval(() => {
      if (renewal || leaseLost.signal.aborted) return;
      const renewedAt = leaseClockNow();
      const renewedUntil = renewedAt + this.leaseMs;
      renewal = this.store.renewChasmTaskLease(task.id, this.workerId, task.attempt, renewedAt, renewedUntil)
        .then(renewed => {
          if (!renewed) throw new ChasmTaskLeaseLostError(task.id, this.workerId);
          leaseUntil = renewedUntil;
        })
        .catch(error => {
          // A refused renewal means another worker owns the task. A failed renewal only matters once the
          // current lease has run out, because only then can another worker claim the task.
          if (error instanceof ChasmTaskLeaseLostError || leaseClockNow() >= leaseUntil) {
            console.error(`CHASM task ${task.id} lost its lease; aborting its side effect`, error);
            leaseLost.abort(error instanceof ChasmTaskLeaseLostError ? error : new ChasmTaskLeaseLostError(task.id, this.workerId));
          } else {
            console.error(`CHASM task lease renewal for ${task.id} failed`, error);
          }
        })
        .finally(() => { renewal = undefined; });
    }, heartbeatIntervalMs);
    heartbeat.unref();

    try {
      const processing = this.engine.processClaimedTask(task, this.workerId, taskTime, leaseLost.signal);
      // The task is no longer ours once the lease is lost; stop waiting even if the side effect ignores the signal.
      processing.catch(() => undefined);
      const completed = await new Promise<boolean>((resolve, reject) => {
        const onAbort = (): void => resolve(false);
        leaseLost.signal.addEventListener('abort', onAbort, { once: true });
        processing.then(resolve, reject).finally(() => leaseLost.signal.removeEventListener('abort', onAbort));
      });
      if (leaseLost.signal.aborted) return true;
      if (!completed) throw new Error(`CHASM task ${task.id} could not commit its transition`);
      return true;
    } catch (error) {
      // Without the lease the retry belongs to whichever worker holds the task now.
      if (leaseLost.signal.aborted) return true;
      if (task.attempt >= this.maxAttempts) {
        console.error(`CHASM task ${task.id} (type ${task.taskTypeId}) for ${task.businessId}/${task.runId} ` +
          `failed permanently after ${task.attempt} attempts and was dropped`, error);
        await this.store.completeChasmTask(task.id, this.workerId, task.attempt);
        return true;
      }
      const retryDelayMs = retryDelayMsWithJitter(task.attempt);
      await this.store.retryChasmTask(task.id, this.workerId, task.attempt, taskTime + retryDelayMs);
      throw error;
    } finally {
      clearInterval(heartbeat);
      if (renewal) await renewal;
    }
  }
}
