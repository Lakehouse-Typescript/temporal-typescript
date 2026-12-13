import assert from 'node:assert/strict';
import type { Client } from '@grpc/grpc-js';
import { test } from 'node:test';
import { TemporalMatchingClient } from '../src/matching/matching-client.js';

test('does not poll for cancellation while a unary Matching RPC is in flight', async () => {
  const target = '127.0.0.1:7235';
  const matchingClient = new TemporalMatchingClient(target);
  const internals = matchingClient as unknown as {
    clients: Map<string, Client>;
    unary: (...args: unknown[]) => Promise<unknown>;
  };
  internals.clients.get(target)?.close();
  internals.clients.set(target, {
    makeUnaryRequest(...args: unknown[]) {
      const callback = args[5] as (error: unknown, response?: unknown) => void;
      queueMicrotask(() => callback(null, {}));
      return { cancel() {} };
    },
    close() {},
  } as unknown as Client);

  const originalSetInterval = globalThis.setInterval;
  let intervalCount = 0;
  globalThis.setInterval = ((...args: Parameters<typeof setInterval>) => {
    intervalCount += 1;
    return originalSetInterval(...args);
  }) as typeof globalThis.setInterval;

  try {
    await internals.unary('getTaskQueuePartitionOwners', {}, () => false, false, target);
  } finally {
    globalThis.setInterval = originalSetInterval;
    matchingClient.close();
  }

  assert.equal(intervalCount, 0);
});

test('keeps cancellation polling for a long-running Matching poll', async () => {
  const target = '127.0.0.1:7235';
  const matchingClient = new TemporalMatchingClient(target);
  const internals = matchingClient as unknown as {
    clients: Map<string, Client>;
    unary: (...args: unknown[]) => Promise<unknown>;
  };
  internals.clients.get(target)?.close();
  let rpcCancelled = false;
  internals.clients.set(target, {
    makeUnaryRequest(...args: unknown[]) {
      const callback = args[5] as (error: unknown, response?: unknown) => void;
      return {
        cancel() {
          rpcCancelled = true;
          callback(new Error('cancelled'));
        },
      };
    },
    close() {},
  } as unknown as Client);

  let pollerCancelled = false;
  try {
    const response = internals.unary('pollWorkflowTaskQueue', {}, () => pollerCancelled, true, target);
    await new Promise(resolve => setTimeout(resolve, 0));
    pollerCancelled = true;
    assert.equal(await response, undefined);
    assert.equal(rpcCancelled, true);
  } finally {
    matchingClient.close();
  }
});

test('cancels a proxied long poll from the gRPC cancellation event', async () => {
  const target = '127.0.0.1:7235';
  const matchingClient = new TemporalMatchingClient(target);
  const internals = matchingClient as unknown as {
    clients: Map<string, Client>;
    unary: (...args: unknown[]) => Promise<unknown>;
  };
  internals.clients.get(target)?.close();
  let rpcCancelled = false;
  let rpcCallback: ((error: unknown, response?: unknown) => void) | undefined;
  internals.clients.set(target, {
    makeUnaryRequest(...args: unknown[]) {
      rpcCallback = args[5] as (error: unknown, response?: unknown) => void;
      return {
        cancel() {
          rpcCancelled = true;
          rpcCallback?.(new Error('cancelled'));
        },
      };
    },
    close() {},
  } as unknown as Client);

  const originalSetInterval = globalThis.setInterval;
  let intervalCount = 0;
  globalThis.setInterval = ((...args: Parameters<typeof setInterval>) => {
    intervalCount += 1;
    return originalSetInterval(...args);
  }) as typeof globalThis.setInterval;

  let pollerCancelled = false;
  let notifyCancelled: (() => void) | undefined;
  const onCancelled = (listener: () => void): (() => void) => {
    notifyCancelled = listener;
    return () => { notifyCancelled = undefined; };
  };

  try {
    const response = internals.unary(
      'pollWorkflowTaskQueue', {}, () => pollerCancelled, true, target, onCancelled,
    );
    assert.ok(notifyCancelled);
    pollerCancelled = true;
    notifyCancelled();
    assert.equal(await response, undefined);
  } finally {
    globalThis.setInterval = originalSetInterval;
    matchingClient.close();
  }

  assert.equal(intervalCount, 0);
  assert.equal(rpcCancelled, true);
});

test('stops sibling owner polls after one owner returns a task', async () => {
  const firstTarget = '127.0.0.1:7235';
  const secondTarget = '127.0.0.1:7236';
  const matchingClient = new TemporalMatchingClient(firstTarget);
  const internals = matchingClient as unknown as {
    clients: Map<string, Client>;
    pollAcrossOwners: (...args: unknown[]) => Promise<Record<string, unknown> | undefined>;
  };
  internals.clients.get(firstTarget)?.close();
  let siblingCancelled = false;
  internals.clients.set(firstTarget, {
    makeUnaryRequest(...args: unknown[]) {
      const callback = args[5] as (error: unknown, response?: unknown) => void;
      queueMicrotask(() => callback(null, { taskToken: new Uint8Array([1]) }));
      return { cancel() {} };
    },
    close() {},
  } as unknown as Client);
  internals.clients.set(secondTarget, {
    makeUnaryRequest(...args: unknown[]) {
      const callback = args[5] as (error: unknown, response?: unknown) => void;
      return {
        cancel() {
          siblingCancelled = true;
          callback(new Error('cancelled'));
        },
      };
    },
    close() {},
  } as unknown as Client);
  const onCancelled = (_listener: () => void): (() => void) => () => undefined;

  try {
    const response = await internals.pollAcrossOwners(
      'pollWorkflowTaskQueue', {}, () => false, firstTarget,
      [
        { partitionId: 0, hostId: 'first', hostName: 'first', address: firstTarget, leaseUntil: 1 },
        { partitionId: 1, hostId: 'second', hostName: 'second', address: secondTarget, leaseUntil: 1 },
      ],
      'namespace', 'queue', 1, onCancelled,
    );
    assert.deepEqual(response?.taskToken, new Uint8Array([1]));
    assert.equal(siblingCancelled, true);
  } finally {
    matchingClient.close();
  }
});
