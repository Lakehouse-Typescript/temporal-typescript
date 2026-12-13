import assert from 'node:assert/strict';
import type { Client } from '@grpc/grpc-js';
import { test } from 'node:test';
import { TemporalMatchingClient } from '../src/matching/matching-client.js';
import type { MatchingPartitionOwner } from '../src/matching/matching-partition-ownership.js';

const firstTarget = '127.0.0.1:7245';
const secondTarget = '127.0.0.1:7246';

interface ClientInternals {
  clients: Map<string, Client>;
  pollAcrossOwners: (...args: unknown[]) => Promise<Record<string, unknown> | undefined>;
  partitionOwnerCache: Map<string, { owners: MatchingPartitionOwner[]; expiresAt: number }>;
  cachePartitionOwners: (key: string, owners: MatchingPartitionOwner[]) => void;
}

function owners(): MatchingPartitionOwner[] {
  return [
    { partitionId: 0, hostId: 'first', hostName: 'first', address: firstTarget, leaseUntil: 1 } as MatchingPartitionOwner,
    { partitionId: 1, hostId: 'second', hostName: 'second', address: secondTarget, leaseUntil: 1 } as MatchingPartitionOwner,
  ];
}

function fakeHost(respond: (callback: (error: unknown, response?: unknown) => void, calls: number) => void): {
  client: Client;
  calls: () => number;
} {
  let calls = 0;
  return {
    calls: () => calls,
    client: {
      makeUnaryRequest(...args: unknown[]) {
        calls += 1;
        const callback = args[5] as (error: unknown, response?: unknown) => void;
        respond(callback, calls);
        // Both hosts already started their task, so cancelling the call cannot stop the response.
        return { cancel() {} };
      },
      close() {},
    } as unknown as Client,
  };
}

const stickyRequest = {
  namespaceId: 'namespace',
  pollerId: 'poller',
  pollRequest: { identity: 'worker-1', taskQueue: { name: 'sticky-queue', kind: 2 } },
};

test('a task started by a second owner after the fan-out settled is redelivered, not dropped', async () => {
  const matchingClient = new TemporalMatchingClient(firstTarget);
  const internals = matchingClient as unknown as ClientInternals;
  internals.clients.get(firstTarget)?.close();
  const first = fakeHost(callback => queueMicrotask(() => callback(null, { taskToken: new Uint8Array([1]) })));
  const second = fakeHost((callback, calls) => {
    if (calls === 1) queueMicrotask(() => queueMicrotask(() => callback(null, { taskToken: new Uint8Array([2]) })));
  });
  internals.clients.set(firstTarget, first.client);
  internals.clients.set(secondTarget, second.client);
  const onCancelled = (_listener: () => void): (() => void) => () => undefined;

  try {
    const firstResponse = await internals.pollAcrossOwners(
      'pollWorkflowTaskQueue', stickyRequest, () => false, firstTarget, owners(),
      'namespace', 'sticky-queue', 1, onCancelled,
    );
    assert.deepEqual(firstResponse?.taskToken, new Uint8Array([1]));
    // Let the second host's late response arrive.
    await new Promise(resolve => setTimeout(resolve, 10));
    const callsBefore = first.calls() + second.calls();

    const secondResponse = await internals.pollAcrossOwners(
      'pollWorkflowTaskQueue', stickyRequest, () => false, firstTarget, owners(),
      'namespace', 'sticky-queue', 1, onCancelled,
    );
    assert.deepEqual(secondResponse?.taskToken, new Uint8Array([2]));
    assert.equal(first.calls() + second.calls(), callsBefore, 'the buffered task is served without new RPCs');
  } finally {
    matchingClient.close();
  }
});

test('a late task is handed to a concurrently waiting poll of the same worker', async () => {
  const matchingClient = new TemporalMatchingClient(firstTarget);
  const internals = matchingClient as unknown as ClientInternals;
  internals.clients.get(firstTarget)?.close();
  let releaseLateTask!: () => void;
  const lateTaskReady = new Promise<void>(resolve => { releaseLateTask = resolve; });
  // The first host answers the first poll immediately; the second host answers that same poll late.
  // Every later RPC hangs so the second poll can only complete through the handoff.
  const first = fakeHost((callback, calls) => {
    if (calls === 1) queueMicrotask(() => callback(null, { taskToken: new Uint8Array([1]) }));
  });
  const second = fakeHost((callback, calls) => {
    if (calls === 1) void lateTaskReady.then(() => callback(null, { taskToken: new Uint8Array([2]) }));
  });
  internals.clients.set(firstTarget, first.client);
  internals.clients.set(secondTarget, second.client);
  const onCancelled = (_listener: () => void): (() => void) => () => undefined;

  try {
    const firstResponse = await internals.pollAcrossOwners(
      'pollWorkflowTaskQueue', stickyRequest, () => false, firstTarget, owners(),
      'namespace', 'sticky-queue', 1, onCancelled,
    );
    assert.deepEqual(firstResponse?.taskToken, new Uint8Array([1]));
    let secondCancelled = false;
    const secondResponse = internals.pollAcrossOwners(
      'pollWorkflowTaskQueue', stickyRequest, () => secondCancelled, firstTarget, owners(),
      'namespace', 'sticky-queue', 1, onCancelled,
    );
    releaseLateTask();
    const response = await Promise.race([
      secondResponse,
      new Promise<undefined>(resolve => setTimeout(() => resolve(undefined), 1_000)),
    ]);
    secondCancelled = true;
    assert.deepEqual(response?.taskToken, new Uint8Array([2]));
  } finally {
    matchingClient.close();
  }
});

test('a task that arrives after the caller cancelled is kept for the worker instead of resolved', async () => {
  const matchingClient = new TemporalMatchingClient(firstTarget);
  const internals = matchingClient as unknown as ClientInternals;
  internals.clients.get(firstTarget)?.close();
  let cancelled = false;
  const first = fakeHost((callback, calls) => {
    if (calls === 1) {
      setTimeout(() => {
        cancelled = true;
        callback(null, { taskToken: new Uint8Array([7]) });
      }, 1);
    } else {
      queueMicrotask(() => callback(null, {}));
    }
  });
  internals.clients.set(firstTarget, first.client);
  const onlyFirst = owners().slice(0, 1);
  const onCancelled = (_listener: () => void): (() => void) => () => undefined;

  try {
    const response = await internals.pollAcrossOwners(
      'pollWorkflowTaskQueue', stickyRequest, () => cancelled, firstTarget, onlyFirst,
      'namespace', 'sticky-queue', 1, onCancelled,
    );
    assert.equal(response, undefined);
    const redelivered = await internals.pollAcrossOwners(
      'pollWorkflowTaskQueue', stickyRequest, () => false, firstTarget, onlyFirst,
      'namespace', 'sticky-queue', 1, onCancelled,
    );
    assert.deepEqual(redelivered?.taskToken, new Uint8Array([7]));
  } finally {
    matchingClient.close();
  }
});

test('expired partition owner cache entries are evicted for unique sticky queues', () => {
  const matchingClient = new TemporalMatchingClient(firstTarget);
  const internals = matchingClient as unknown as ClientInternals;
  try {
    for (let index = 0; index < 100; index += 1) {
      internals.cachePartitionOwners(`sticky-${index}`, owners());
    }
    assert.equal(internals.partitionOwnerCache.size, 100);
    for (const entry of internals.partitionOwnerCache.values()) entry.expiresAt = Number.NEGATIVE_INFINITY;
    internals.cachePartitionOwners('sticky-new', owners());
    assert.equal(internals.partitionOwnerCache.size, 1);
  } finally {
    matchingClient.close();
  }
});
