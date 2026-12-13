/**
 * Tells the History role's Matching task outbox processor that a store call may have queued tasks for Matching.
 *
 * Store triggers write a Matching task outbox row whenever a workflow, query, activity or Nexus task is created,
 * changed or deleted, and a background processor delivers those rows to Matching. Polling the outbox on an interval
 * alone made every task wait part of that interval (25 ms) before a waiting poller could receive it, which was most
 * of a poll's latency. `signalStoreWrites` wraps the store so that each successful call of a method that creates or
 * changes such tasks notifies the processor, which then drains at once.
 *
 * The signal is a hint, so the set of methods need not be exact: a call that queued nothing costs the processor one
 * empty claim, and a write through a method not listed is still delivered by the interval.
 */
const taskWritingMethods = new Set([
  'appendHistory',
  'appendSignalHistory',
  'applyReplicationSnapshot',
  'clearStaleStickyWorkflowTask',
  'clearStaleStickyWorkflowTasks',
  'clearWorkflowStickyTaskQueue',
  'commitChasmTransition',
  'commitChasmUpdateWithStart',
  'completeSpeculativeWorkflowTaskAndAppendHistory',
  'completeTask',
  'completeTaskAndAppendHistory',
  'createChasmExecution',
  'enqueueTask',
  'enqueueWorkflowQuery',
  'fallbackStickyWorkflowTask',
  'leaseTaskAndAppendHistory',
  'refreshHistoryTasks',
  'reopenWorkflow',
  'requeueExpiredTasks',
  'requeueWorkflowQuery',
  'resetWorkflowExecution',
  'scheduleCallbackHandlerTask',
  'shutdownWorkerStickyTaskQueue',
  'startLeasedTaskAndAppendHistory',
  'startQueuedTaskAndAppendHistory',
  'startWorkflow',
  'terminateWorkflowAndStartSuccessor',
  'updateQueuedActivityTask',
]);

export function writesMatchingTasks(method: string): boolean {
  return taskWritingMethods.has(method);
}

/** Listeners called after store calls that may have queued Matching tasks. */
export class StoreWriteSignal {
  private readonly listeners = new Set<() => void>();

  /** Calls `listener` after each such call until the returned function is called. */
  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  notify(): void {
    for (const listener of this.listeners) listener();
  }
}

export function signalStoreWrites<T extends object>(store: T, signal: StoreWriteSignal): T {
  return new Proxy(store, {
    get(target, property) {
      const value: unknown = Reflect.get(target, property, target);
      if (typeof value !== 'function' || typeof property !== 'string' || !writesMatchingTasks(property)) return value;
      return (...args: unknown[]): unknown => {
        const result: unknown = Reflect.apply(value, target, args);
        if (!(result instanceof Promise)) {
          signal.notify();
          return result;
        }
        return result.then((settled: unknown) => {
          signal.notify();
          return settled;
        });
      };
    },
  });
}
