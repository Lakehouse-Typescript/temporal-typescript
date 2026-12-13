/**
 * Persistence latency instrumentation.
 *
 * `instrumentStoreLatency` wraps a store object so that every method call reports which method ran, how long it took
 * (until its promise settled, for asynchronous methods) and whether it threw or rejected. Server persistence stores
 * use the wrapper so the Prometheus endpoint shows latency and errors per store operation.
 *
 * Methods that wait for a change (`waitFor…`) are long polls rather than database calls and are passed through
 * untimed. Properties that are not functions are returned unchanged, so the wrapper is transparent to `instanceof`
 * checks and to callers that read store fields.
 */

/** Receives one completed store call. */
export type PersistenceOperationRecorder = (operation: string, durationSeconds: number, failed: boolean) => void;

function isLongPoll(property: string): boolean {
  return property.startsWith('waitFor');
}

export function instrumentStoreLatency<T extends object>(store: T, record: PersistenceOperationRecorder): T {
  return new Proxy(store, {
    get(target, property) {
      const value: unknown = Reflect.get(target, property, target);
      if (typeof value !== 'function' || typeof property !== 'string' || isLongPoll(property)) return value;
      return (...args: unknown[]): unknown => {
        const startedAt = performance.now();
        const finish = (failed: boolean) => record(property, Math.max(0, performance.now() - startedAt) / 1000, failed);
        let result: unknown;
        try {
          result = Reflect.apply(value, target, args);
        } catch (error) {
          finish(true);
          throw error;
        }
        if (result instanceof Promise) {
          return result.then(
            (settled: unknown) => {
              finish(false);
              return settled;
            },
            (error: unknown) => {
              finish(true);
              throw error;
            },
          );
        }
        finish(false);
        return result;
      };
    },
  });
}
