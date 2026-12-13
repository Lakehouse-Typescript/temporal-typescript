import { createHash } from 'node:crypto';
import type { WorkflowKey } from '../domain.js';
import { historyEventType } from './events.js';
import { temporal } from '../temporal-proto.js';
import { monotonicNow, scheduleTimeout } from '../timers.js';

interface WorkflowHistoryChangeState {
  version: number;
  expiresAt: number;
}

const stateLifetimeMs = 60_000;
const maxTrackedExecutions = 50_000;
const workflowUpdateEventTypes = new Set([
  temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
  temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
  temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED,
  temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
]);

export function hasWorkflowUpdateHistoryEvent(events: Uint8Array[]): boolean {
  return events.some(eventData => workflowUpdateEventTypes.has(historyEventType(eventData)));
}

export class WorkflowHistoryChangeNotifier {
  private readonly states = new Map<string, WorkflowHistoryChangeState>();
  private readonly waiters = new Map<string, Set<() => void>>();

  key(key: WorkflowKey): string {
    return createHash('sha256')
      .update(JSON.stringify([key.namespaceId, key.workflowId, key.runId]))
      .digest('hex');
  }

  getVersion(key: WorkflowKey): number {
    const hash = this.key(key);
    const state = this.states.get(hash);
    if (!state) return 0;
    if (state.expiresAt <= monotonicNow()) {
      this.states.delete(hash);
      return 0;
    }
    return state.version;
  }

  notify(key: WorkflowKey): void {
    this.notifyHash(this.key(key));
  }

  notifyHash(hash: string): void {
    if (!/^[a-f0-9]{64}$/.test(hash)) return;
    const current = this.states.get(hash);
    const now = monotonicNow();
    const version = current && current.expiresAt > now ? current.version : 0;
    this.states.delete(hash);
    this.states.set(hash, {
      version: version >= Number.MAX_SAFE_INTEGER ? 1 : version + 1,
      expiresAt: now + stateLifetimeMs,
    });
    this.evictExpiredStates();
    for (const wake of this.waiters.get(hash) ?? []) wake();
  }

  waitForChange(key: WorkflowKey, afterVersion: number, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted || this.getVersion(key) !== afterVersion) return Promise.resolve();
    const hash = this.key(key);
    return new Promise(resolve => {
      const listeners = this.waiters.get(hash) ?? new Set<() => void>();
      let settled = false;
      const finish = (): void => {
        if (settled) return;
        settled = true;
        timer.clear();
        signal?.removeEventListener('abort', finish);
        listeners.delete(finish);
        if (listeners.size === 0) this.waiters.delete(hash);
        resolve();
      };
      const timer = scheduleTimeout(finish, timeoutMs);
      listeners.add(finish);
      this.waiters.set(hash, listeners);
      signal?.addEventListener('abort', finish, { once: true });
      if (signal?.aborted || this.getVersion(key) !== afterVersion) finish();
    });
  }

  private evictExpiredStates(): void {
    const now = monotonicNow();
    for (const [hash, state] of this.states) {
      if (state.expiresAt > now && this.states.size <= maxTrackedExecutions) break;
      this.states.delete(hash);
    }
  }
}

/** Keeps execution-state waiters independent from history-event waiters. */
export class WorkflowStateChangeNotifier extends WorkflowHistoryChangeNotifier {}
