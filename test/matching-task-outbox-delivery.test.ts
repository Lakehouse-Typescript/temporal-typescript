/**
 * The History role's Matching task outbox drain (src/server/outbox-delivery.ts) with a fake store and Matching
 * client: it delivers a claimed batch's tasks a few at a time, in creation order, and retries only those whose
 * delivery failed.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { MatchingTaskOutboxRecord, MatchingTaskSnapshot } from '../src/domain.js';
import { createOutboxDrains, type OutboxDeliveryDependencies } from '../src/server/outbox-delivery.js';

function outboxItem(index: number): MatchingTaskOutboxRecord {
  return {
    attempts: 0,
    leaseUntil: 15_000,
    snapshot: {
      id: `task-${index}`,
      revision: 1,
      kind: 'activity',
      namespaceId: 'n',
      pollNamespaceId: 'n',
      workflowId: `w-${index}`,
      runId: 'r',
      taskQueue: 'q',
      scheduledEventId: 5,
      state: 'queued',
      availableAt: 0,
      // Claimed newest first; the drain starts them oldest first.
      createdAt: 1_000 + index,
      temporalTaskId: String(index + 1),
      priorityKey: 3,
      fairnessKey: '',
      fairnessWeight: 1,
    } as unknown as MatchingTaskSnapshot,
  };
}

function drainWith(items: MatchingTaskOutboxRecord[], sync: (snapshot: MatchingTaskSnapshot) => Promise<void>) {
  const completed: string[] = [];
  const retried: string[] = [];
  const undeliverable: Array<[string, string]> = [];
  const store = {
    hasOwnedHistoryShards: async () => true,
    claimMatchingTaskOutbox: async () => items,
    completeMatchingTaskOutbox: async (id: string, _revision: number, _leaseUntil: number, undeliverableError?: string) => {
      completed.push(id);
      if (undeliverableError) undeliverable.push([id, undeliverableError]);
    },
    retryMatchingTaskOutbox: async (id: string) => { retried.push(id); },
  };
  const drains = createOutboxDrains({
    config: { cluster: { name: 'active' } },
    asyncStore: store,
    matchingClient: { syncTaskQueueTask: sync },
  } as unknown as OutboxDeliveryDependencies);
  return { drain: () => drains.drainMatchingTaskOutbox(), completed, retried, undeliverable };
}

test('a claimed batch is delivered a few tasks at a time, oldest first, and each is completed after its delivery', async () => {
  const items = Array.from({ length: 10 }, (_, index) => outboxItem(9 - index));
  const started: string[] = [];
  let inFlight = 0;
  let maxInFlight = 0;
  const { drain, completed, retried } = drainWith(items, async snapshot => {
    started.push(snapshot.id);
    inFlight++;
    maxInFlight = Math.max(maxInFlight, inFlight);
    await new Promise(resolve => setTimeout(resolve, 5));
    assert.equal(completed.includes(snapshot.id), false, 'completed only after Matching has the task');
    inFlight--;
  });
  assert.deepEqual(await drain(), { processed: 10, failures: 0 });
  assert.deepEqual(started, Array.from({ length: 10 }, (_, index) => `task-${index}`));
  assert.ok(maxInFlight > 1, `deliveries overlap (at most ${maxInFlight} at once)`);
  assert.ok(maxInFlight <= 4, `at most 4 deliveries at once, saw ${maxInFlight}`);
  assert.deepEqual([...completed].sort(), [...started].sort());
  assert.deepEqual(retried, []);
});

test('a failed delivery is retried later without holding back the rest of the batch', async () => {
  const items = Array.from({ length: 6 }, (_, index) => outboxItem(index));
  const { drain, completed, retried } = drainWith(items, async snapshot => {
    if (snapshot.id === 'task-2') throw new Error('matching unavailable');
  });
  const errors: unknown[] = [];
  const consoleError = console.error;
  console.error = (...args: unknown[]) => { errors.push(args); };
  try {
    assert.deepEqual(await drain(), { processed: 6, failures: 1 });
  } finally {
    console.error = consoleError;
  }
  assert.deepEqual(retried, ['task-2']);
  assert.deepEqual([...completed].sort(), ['task-0', 'task-1', 'task-3', 'task-4', 'task-5']);
  assert.equal(errors.length, 1);
});

test('a snapshot Matching rejects as invalid is retired with its error instead of retried forever', async () => {
  const items = [outboxItem(0), outboxItem(1)];
  const { drain, completed, retried, undeliverable } = drainWith(items, async snapshot => {
    if (snapshot.id === 'task-1') throw Object.assign(new Error('3 INVALID_ARGUMENT: namespaceId is required'), { code: 3 });
  });
  const consoleError = console.error;
  const errors: unknown[] = [];
  console.error = (...args: unknown[]) => { errors.push(args); };
  try {
    assert.deepEqual(await drain(), { processed: 2, failures: 1 });
  } finally {
    console.error = consoleError;
  }
  assert.deepEqual(retried, [], 'an invalid snapshot is not retried');
  assert.deepEqual([...completed].sort(), ['task-0', 'task-1']);
  assert.equal(undeliverable.length, 1);
  assert.equal(undeliverable[0]![0], 'task-1');
  assert.match(undeliverable[0]![1], /namespaceId is required/);
  assert.equal(errors.length, 1, 'logged once');
});

test('workflow delivery shares namespace reads within a batch and refreshes them on the next claim', async () => {
  const items = Array.from({ length: 50 }, (_, i) => {
    const item = outboxItem(i);
    return { ...item, snapshot: { ...item.snapshot, kind: 'workflow', namespaceId: i % 2 ? 'a' : 'b' } };
  });
  const reads: string[] = [];
  const drains = createOutboxDrains({
    config: { cluster: { name: 'active' } },
    historyClient: {},
    asyncStore: {
      hasOwnedHistoryShards: async () => true,
      claimMatchingTaskOutbox: async () => items,
      completeMatchingTaskOutbox: async () => {},
      retryMatchingTaskOutbox: async () => {},
      getNamespaceById: async (id: string) => { reads.push(id); return {}; },
    },
    matchingClient: { syncTaskQueueTask: async () => {} },
  } as unknown as OutboxDeliveryDependencies);
  for (let i = 1; i <= 2; i++) {
    assert.deepEqual(await drains.drainMatchingTaskOutbox(), { processed: 50, failures: 0 });
    assert.equal(reads.filter(id => id === 'a').length, i);
    assert.equal(reads.filter(id => id === 'b').length, i);
  }
});
