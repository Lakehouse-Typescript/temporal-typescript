import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Database } from 'better-sqlite3';
import type { TemporalHistoryClient } from '../src/history/history-client.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import { asyncifyMatchingTaskStore, type MatchingTaskCandidatePageQuery } from '../src/matching/matching-task-store.js';
import { SQLiteMatchingTaskStore } from '../src/matching/sqlite-matching-task-store.js';
import { temporal } from '../src/temporal-proto.js';
import { matchingTaskIdInPartition, matchingTaskSnapshot } from './support/matching-store-backends.js';

test('single-partition FIFO preserves durable virtual time across leases and fairness changes', t => {
  const now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const store = new SQLiteMatchingTaskStore(':memory:', 16, { hostName: 'fifo-test' });
  t.after(() => store.close());
  const db = (store as unknown as { db: Database }).db;
  const namespaceId = 'fifo-namespace';
  const taskQueue = 'fifo';
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  const options = { namespaceId, taskQueue, taskQueueType, partitionId: 0, kind: 'activity' as const,
    owner: 'worker', leaseMs: 30_000, queueConfig: {}, eligible: () => ({ eligible: true }) };
  const add = (name: string, createdAt: number, fairnessKey = '') => {
    const id = matchingTaskIdInPartition(name, 0);
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id, createdAt, fairnessKey }));
    return id;
  };
  const state = () => db.prepare(`SELECT virtual_finish, updated_at FROM matching_task_fairness_state_v2
    WHERE namespace_id = ? AND task_queue = ? AND partition_id = 0 AND priority_key = 3 AND fairness_key = ''`)
    .get(namespaceId, taskQueue) as { virtual_finish: number; updated_at: number };
  const lease = (expected: string, fairnessEnabled = false) => {
    const task = store.leaseTask({ ...options, queueConfig: { fairnessEnabled } });
    assert.equal(task?.id, expected);
    store.completeTask(expected);
  };

  const first = add('first', now - 4_000, 'z');
  const second = add('second', now - 3_000, 'a');
  const third = add('third', now - 2_000);
  const fourth = add('fourth', now - 1_000);
  store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
  lease(first);
  assert.deepEqual(state(), { virtual_finish: 1, updated_at: now });
  lease(second);
  assert.deepEqual(state(), { virtual_finish: 2, updated_at: now });

  db.prepare(`UPDATE matching_task_fairness_state_v2 SET virtual_finish = 42, updated_at = ?`)
    .run(now - 60_001);
  lease(third);
  assert.deepEqual(state(), { virtual_finish: 1, updated_at: now });
  db.prepare(`UPDATE matching_task_fairness_state_v2 SET virtual_finish = 42, updated_at = ?`)
    .run(now - 60_000);
  lease(fourth);
  assert.deepEqual(state(), { virtual_finish: 43, updated_at: now });

  const emptyKey = add('empty-key', now - 2_000);
  const otherKey = add('other-key', now - 1_000, 'other');
  lease(otherKey, true);
  lease(emptyKey, true);
});

test('single-partition FIFO respects priority, eligibility, timestamps and ID ties', t => {
  const now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const store = new SQLiteMatchingTaskStore(':memory:', 16, { hostName: 'fifo-order-test' });
  t.after(() => store.close());
  const namespaceId = 'fifo-order';
  const taskQueue = 'queue';
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  let seed = 123456789;
  const random = () => {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return seed >>> 0;
  };
  const remaining = Array.from({ length: 40 }, (_, index) => {
    const id = matchingTaskIdInPartition(`task-${index}`, 0);
    const priorityKey = 1 + random() % 3;
    const createdAt = now - 1_000 * (1 + random() % 4);
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, {
      id, priorityKey, createdAt, fairnessKey: `key-${random() % 5}`,
    }));
    return { id, priorityKey, createdAt };
  });
  store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
  for (let round = 0; remaining.length > 0; round++) {
    const decisions = new Map(remaining.map((item, index) => [item.id, {
      eligible: (index + round) % 3 !== 0 || remaining.length === 1,
      leaseMs: 2_000 + index,
    }]));
    const expected = remaining.filter(item => decisions.get(item.id)!.eligible).sort((a, b) =>
      a.priorityKey - b.priorityKey || a.createdAt - b.createdAt || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))[0]!;
    const task = store.leaseTask({ namespaceId, taskQueue, taskQueueType, partitionId: 0, kind: 'activity',
      owner: 'worker', leaseMs: 30_000, queueConfig: {}, eligibleTasks: decisions });
    assert.equal(task?.id, expected.id);
    store.completeTask(expected.id);
    remaining.splice(remaining.indexOf(expected), 1);
  }
});

test('polling finds the oldest task beyond a fairness-key page and follows config changes', async t => {
  const store = new SQLiteMatchingTaskStore(':memory:', 16, { hostName: 'fifo-page-test' });
  t.after(() => store.close());
  const namespaceId = 'fifo-page';
  const taskQueue = 'queue';
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
  const now = Date.now();
  const oldest = matchingTaskIdInPartition('oldest', 0);
  store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, {
    id: oldest, kind: 'workflow', createdAt: now - 20_000, fairnessKey: 'zeta',
  }));
  const newer = Array.from({ length: 513 }, (_, index) => {
    const id = matchingTaskIdInPartition(`newer-${index}`, 0);
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, {
      id, kind: 'workflow', createdAt: now - 10_000 + index, fairnessKey: 'alpha',
    }));
    return id;
  });
  store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
  const query = { namespaceId, taskQueue, kind: 'workflow' as const, partitionId: 0 };
  assert.ok(!store.listCandidatePage(query).candidates.some(candidate => candidate.id === oldest));
  assert.equal(store.listCandidatePage({ ...query, orderByFifo: true }).candidates[0]?.id, oldest);

  const direct = store.leaseTask({ ...query, taskQueueType, owner: 'worker', leaseMs: 30_000,
    queueConfig: {}, eligible: () => ({ eligible: true }) });
  assert.equal(direct?.id, oldest);
  store.releaseTask(oldest, direct!.taskToken);

  let preparedFairness = false;
  let evaluatedFairness = false;
  let started: { taskId: string; taskToken: Uint8Array } | undefined;
  const history = {
    async prepareMatchingPoll() { return { namespaceName: 'ns', queueConfig: { fairnessEnabled: preparedFairness } }; },
    async evaluateMatchingTaskCandidates(request: { candidates: Array<{ id: string }> }) {
      return { decisions: new Map(request.candidates.map(candidate => [candidate.id, { eligible: true }])),
        queueConfig: { fairnessEnabled: evaluatedFairness } };
    },
    async recordWorkflowTaskStarted(request: { taskId: string; taskToken: Uint8Array }) {
      started = request;
      return { taskToken: request.taskToken };
    },
  } as unknown as TemporalHistoryClient;
  const queries: MatchingTaskCandidatePageQuery[] = [];
  const listPage = store.listCandidatePage.bind(store);
  store.listCandidatePage = pageQuery => { queries.push(pageQuery); return listPage(pageQuery); };
  const service = new TemporalMatchingRpcService(asyncifyMatchingTaskStore(store), history, 5_000) as unknown as {
    poll(request: Record<string, unknown>, kind: 'workflow', cancelled: () => boolean): Promise<unknown>;
  };
  const poll = async (expected: string) => {
    queries.length = 0;
    started = undefined;
    await service.poll({ namespaceId, pollerId: 'poller',
      pollRequest: { identity: 'worker', taskQueue: { name: taskQueue, kind: 1 } } }, 'workflow', () => false);
    const result = started as { taskId: string; taskToken: Uint8Array } | undefined;
    assert.equal(result?.taskId, expected);
    store.releaseTask(result!.taskId, Buffer.from(result!.taskToken).toString('base64url'));
  };
  await poll(oldest);
  assert.ok(queries.some(item => item.orderByFifo === true));

  preparedFairness = true;
  await poll(oldest);
  assert.ok(queries.some(item => !item.orderByFifo));
  assert.ok(queries.some(item => item.orderByFifo === true), 'a changed setting re-fetches in FIFO order');

  preparedFairness = false;
  evaluatedFairness = true;
  await poll(newer[0]!);
  assert.ok(queries.some(item => item.orderByFifo === true));
  assert.ok(queries.some(item => !item.orderByFifo), 'a changed setting re-fetches in fairness order');
});

test('fairness considers a key behind a full page of another key', async t => {
  const store = new SQLiteMatchingTaskStore(':memory:', 16, { hostName: 'fair-page-test' });
  t.after(() => store.close());
  const namespaceId = 'fair-page';
  const taskQueue = 'queue';
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  const now = Date.now();
  const add = (name: string, fairnessKey: string, createdAt: number) => {
    const id = matchingTaskIdInPartition(name, 0);
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id, fairnessKey, createdAt }));
    return id;
  };
  const first = add('alpha-0', 'alpha', now - 10_000);
  for (let index = 1; index < 513; index += 1) add(`alpha-${index}`, 'alpha', now - 10_000 + index);
  const other = add('zeta', 'zeta', now - 1_000);
  store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
  const options = { namespaceId, taskQueue, taskQueueType, partitionId: 0, kind: 'activity' as const,
    owner: 'worker', leaseMs: 30_000, queueConfig: { fairnessEnabled: true }, eligible: () => ({ eligible: true }) };
  const firstLease = store.leaseTask(options);
  assert.equal(firstLease?.id, first);
  store.completeTask(first);
  const secondLease = store.leaseTask(options);
  assert.equal(secondLease?.id, other, 'the unserved key gets its turn');
  store.releaseTask(other, secondLease!.taskToken);

  let started = '';
  const queueConfig = { fairnessEnabled: true, fairnessWeightOverrides: { zeta: 4 } };
  const history = {
    async prepareMatchingPoll() { return { namespaceName: 'ns', queueConfig }; },
    async evaluateMatchingTaskCandidates(request: { candidates: Array<{ id: string }> }) {
      return { decisions: new Map(request.candidates.map(candidate => [candidate.id, { eligible: true }])), queueConfig };
    },
    async recordActivityTaskStarted(request: { taskId: string; taskToken: Uint8Array }) {
      started = request.taskId;
      return { taskToken: request.taskToken };
    },
  } as unknown as TemporalHistoryClient;
  const service = new TemporalMatchingRpcService(asyncifyMatchingTaskStore(store), history, 5_000) as unknown as {
    poll(request: Record<string, unknown>, kind: 'activity', cancelled: () => boolean): Promise<unknown>;
  };
  await service.poll({ namespaceId, pollerId: 'poller',
    pollRequest: { identity: 'worker', taskQueue: { name: taskQueue, kind: 1 } } }, 'activity', () => false);
  assert.equal(started, other, 'polling includes the key with the higher configured weight');
});

test('fairness probes rotate through a queue with many keys', async t => {
  const store = new SQLiteMatchingTaskStore(':memory:', 16, { hostName: 'fair-rotation-test' });
  t.after(() => store.close());
  const namespaceId = 'fair-rotation';
  const taskQueue = 'queue';
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  const now = Date.now();
  for (let index = 0; index < 500; index += 1) {
    const id = matchingTaskIdInPartition(`alpha-${index}`, 0);
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id, fairnessKey: 'alpha', createdAt: now - 10_000 + index }));
  }
  for (let index = 0; index < 40; index += 1) {
    const key = `key-${String(index).padStart(2, '0')}`;
    const id = matchingTaskIdInPartition(key, 0);
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id, fairnessKey: key, createdAt: now - 1_000 + index }));
  }
  store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
  const probes: string[] = [];
  const listPage = store.listCandidatePage.bind(store);
  store.listCandidatePage = query => {
    if (query.after?.afterFairnessKey) probes.push(query.after.fairnessKey);
    return listPage(query);
  };
  let started: { taskId: string; taskToken: Uint8Array } | undefined;
  const history = {
    async prepareMatchingPoll() { return { namespaceName: 'ns', queueConfig: { fairnessEnabled: true } }; },
    async evaluateMatchingTaskCandidates(request: { candidates: Array<{ id: string }> }) {
      return { decisions: new Map(request.candidates.map(candidate => [candidate.id, { eligible: true }])),
        queueConfig: { fairnessEnabled: true } };
    },
    async recordActivityTaskStarted(request: { taskId: string; taskToken: Uint8Array }) {
      started = request;
      return { taskToken: request.taskToken };
    },
  } as unknown as TemporalHistoryClient;
  const service = new TemporalMatchingRpcService(asyncifyMatchingTaskStore(store), history, 5_000) as unknown as {
    poll(request: Record<string, unknown>, kind: 'activity', cancelled: () => boolean): Promise<unknown>;
  };
  for (let index = 0; index < 4; index += 1) {
    await service.poll({ namespaceId, pollerId: 'poller',
      pollRequest: { identity: 'worker', taskQueue: { name: taskQueue, kind: 1 } } }, 'activity', () => false);
    const result = started as { taskId: string; taskToken: Uint8Array } | undefined;
    assert.ok(result);
    store.releaseTask(result.taskId, Buffer.from(result.taskToken).toString('base64url'));
  }
  assert.ok(probes.includes('alpha'));
  assert.ok(probes.includes('key-15'));
  assert.ok(probes.includes('key-31'));
});

test('fairness probes reach an eligible task behind an ineligible key head', async t => {
  const store = new SQLiteMatchingTaskStore(':memory:', 16, { hostName: 'fair-eligibility-test' });
  t.after(() => store.close());
  const namespaceId = 'fair-eligibility';
  const taskQueue = 'queue';
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  const now = Date.now();
  const add = (name: string, fairnessKey: string, createdAt: number) => {
    const id = matchingTaskIdInPartition(name, 0);
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id, fairnessKey, createdAt }));
    return id;
  };
  for (let index = 0; index < 500; index += 1) add(`alpha-${index}`, 'alpha', now - 10_000 + index);
  const blocked = add('zeta-blocked', 'zeta', now - 2_000);
  const eligible = add('zeta-eligible', 'zeta', now - 1_000);
  store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
  const queueConfig = { fairnessEnabled: true, fairnessWeightOverrides: { zeta: 4 } };
  const options = { namespaceId, taskQueue, taskQueueType, partitionId: 0, kind: 'activity' as const,
    owner: 'worker', leaseMs: 30_000, queueConfig, eligible: (task: { id: string }) => ({ eligible: task.id !== blocked }) };
  let directFound = false;
  for (let index = 0; index < 5; index += 1) {
    const task = store.leaseTask(options);
    assert.ok(task);
    if (task.id === eligible) directFound = true;
    store.releaseTask(task.id, task.taskToken);
  }
  assert.ok(directFound, 'direct leases reach the eligible task');

  let started: { taskId: string; taskToken: Uint8Array } | undefined;
  const history = {
    async prepareMatchingPoll() { return { namespaceName: 'ns', queueConfig }; },
    async evaluateMatchingTaskCandidates(request: { candidates: Array<{ id: string }> }) {
      return { decisions: new Map(request.candidates.map(candidate => [candidate.id, { eligible: candidate.id !== blocked }])), queueConfig };
    },
    async recordActivityTaskStarted(request: { taskId: string; taskToken: Uint8Array }) {
      started = request;
      return { taskToken: request.taskToken };
    },
  } as unknown as TemporalHistoryClient;
  const service = new TemporalMatchingRpcService(asyncifyMatchingTaskStore(store), history, 5_000) as unknown as {
    poll(request: Record<string, unknown>, kind: 'activity', cancelled: () => boolean): Promise<unknown>;
  };
  let polledEligible = false;
  for (let index = 0; index < 5; index += 1) {
    await service.poll({ namespaceId, pollerId: 'poller',
      pollRequest: { identity: 'worker', taskQueue: { name: taskQueue, kind: 1 } } }, 'activity', () => false);
    const result = started as { taskId: string; taskToken: Uint8Array } | undefined;
    assert.ok(result);
    if (result.taskId === eligible) polledEligible = true;
    store.releaseTask(result.taskId, Buffer.from(result.taskToken).toString('base64url'));
  }
  assert.ok(polledEligible, 'polls reach the eligible task');
});

test('idle workflow polls skip candidate pages and still observe tasks arriving before sleep', async t => {
  const store = new SQLiteMatchingTaskStore(':memory:', 16);
  t.after(() => store.close());
  const namespaceId = 'idle';
  const taskQueue = 'queue';
  store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id: 'unrelated-activity' }));
  const pages = t.mock.method(store, 'listCandidatePage');
  const wait = store.waitForTaskQueueChange.bind(store);
  let idleReads: number | undefined;
  store.waitForTaskQueueChange = (...args) => {
    idleReads = pages.mock.callCount();
    store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id: 'new-workflow', kind: 'workflow' }));
    return wait(...args);
  };
  const history = {
    prepareMatchingPoll: async () => ({ namespaceName: 'ns', queueConfig: {} }),
    evaluateMatchingTaskCandidates: async () => ({
      decisions: new Map([['new-workflow', { eligible: true }]]), queueConfig: {},
    }),
    recordWorkflowTaskStarted: async () => ({ taskToken: Buffer.from([1]) }),
  } as unknown as TemporalHistoryClient;
  const service = new TemporalMatchingRpcService(asyncifyMatchingTaskStore(store), history, 2_000) as unknown as {
    poll(request: Record<string, unknown>, kind: 'workflow', cancelled: () => boolean): Promise<{ taskToken?: Uint8Array }>;
  };
  const response = await service.poll({
    namespaceId, pollerId: 'poller', pollRequest: { identity: 'worker', taskQueue: { name: taskQueue } },
  }, 'workflow', () => false);
  assert.equal(response.taskToken?.length, 1);
  assert.equal(idleReads, 0);
  assert.ok(pages.mock.callCount() > 0);
});

test('SQLite readiness includes due tasks and expired leases for the requested queue type', t => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const store = new SQLiteMatchingTaskStore(':memory:', 16);
  t.after(() => store.close());
  const namespaceId = 'ready';
  const taskQueue = 'queue';
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  const ready = () => store.hasReadyTasks(namespaceId, taskQueue, taskQueueType);
  store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id: 'delayed', availableAt: now + 100 }));
  assert.equal(ready(), false);
  now += 100;
  assert.equal(ready(), true);
  assert.equal(store.hasReadyTasks(namespaceId, 'other', taskQueueType), false);
  const leased = store.leaseTask({ namespaceId, taskQueue, taskQueueType, kind: 'activity', owner: 'worker',
    leaseMs: 30_000, queueConfig: {}, eligible: () => ({ eligible: true }) });
  assert.ok(leased);
  assert.equal(ready(), false);
  now = leased.leaseUntil;
  assert.equal(ready(), true);
});
