import assert from 'node:assert/strict';
import { Metadata, type ServerUnaryCall } from '@grpc/grpc-js';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import type { AsyncMatchingTaskStore } from '../src/matching/matching-task-store.js';
import type { TemporalHistoryClient } from '../src/history/history-client.js';

test('worker command dispatch handles cancellation from the gRPC event', async () => {
  const service = new TemporalMatchingRpcService(
    {} as AsyncMatchingTaskStore,
    {} as TemporalHistoryClient,
  );
  const dispatch = service.handlers().dispatchWorkerCommand as unknown as (
    call: ServerUnaryCall<Record<string, unknown>, unknown>,
    callback: (error: Error | null, response?: unknown) => void,
  ) => void;
  let notifyCancelled: (() => void) | undefined;
  let listenerRemoved = false;
  let intervalCount = 0;
  const originalSetInterval = globalThis.setInterval;
  globalThis.setInterval = ((...args: Parameters<typeof setInterval>) => {
    intervalCount += 1;
    return originalSetInterval(...args);
  }) as typeof setInterval;

  try {
    const response = new Promise((resolve, reject) => {
      dispatch({
        request: {
          namespaceId: 'namespace-id',
          taskQueue: {
            name: 'worker-command-queue',
            kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_WORKER_COMMANDS,
          },
          dispatchId: 'dispatch-id',
          request: { command: 'execute' },
          timeoutMs: 30_000,
        },
        cancelled: false,
        metadata: new Metadata(),
        getDeadline: () => new Date(Date.now() + 30_000),
        getPath: () => '/temporal.api.matchingservice.v1.MatchingService/DispatchWorkerCommand',
        on: (_event: string | symbol, listener: (...args: unknown[]) => void) => {
          notifyCancelled = listener as () => void;
          return undefined as never;
        },
        removeListener: () => {
          listenerRemoved = true;
          return undefined as never;
        },
      } as unknown as ServerUnaryCall<Record<string, unknown>, unknown>, (error, value) => {
        if (error) reject(error);
        else resolve(value);
      });
    });

    assert.ok(notifyCancelled);
    assert.equal(intervalCount, 0);
    notifyCancelled();
    assert.deepEqual(await response, { timedOut: true });
    assert.equal(listenerRemoved, true);
  } finally {
    globalThis.setInterval = originalSetInterval;
  }
});
