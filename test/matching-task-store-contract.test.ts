/**
 * One contract for every Matching task store, run through the `AsyncMatchingTaskStore` interface the
 * Matching service calls: SQLite and the Cassandra fake always; PostgreSQL and MySQL when
 * TEMPORAL_TEST_POSTGRES_URL / TEMPORAL_TEST_MYSQL_URL are set. Expectations are SQLite's (the
 * reference implementation); where a backend intentionally differs the assertion says so.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { describe, test } from 'node:test';
import type { LeasedTask, MatchingTaskKind, MatchingTaskSnapshot } from '../src/domain.js';
import type {
  AsyncMatchingTaskStore,
  MatchingTaskCandidateCursor,
  MatchingTaskLeaseOptions,
  MatchingTaskPollerOptions,
  MatchingTaskQueueQuery,
} from '../src/matching/matching-task-store.js';
import {
  matchingTaskPartitionIndex,
  matchingTaskQueueParentPartitionIndex,
  matchingTaskQueuePartitionCount,
} from '../src/matching/task-queue-partitions.js';
import { temporal } from '../src/temporal-proto.js';
import {
  MATCHING_STORE_TEST_ADDRESS,
  MATCHING_STORE_TEST_HOST_NAME,
  matchingStoreBackends,
  matchingTaskIdInPartition,
  matchingTaskSnapshot,
  matchingStoreTestOptions,
  openMatchingStore,
  type MatchingStoreBackend,
} from './support/matching-store-backends.js';

const { TaskQueueType } = temporal.api.enums.v1;
const ACTIVITY = TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
const WORKFLOW = TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
const HOST_ID = 'matching-contract-host-1';

const taskIdInPartition = matchingTaskIdInPartition;
const taskSnapshot = matchingTaskSnapshot;

function leaseOptions(
  namespaceId: string,
  taskQueue: string,
  partitionId: number,
  overrides: Partial<MatchingTaskLeaseOptions> = {},
): MatchingTaskLeaseOptions {
  return {
    namespaceId,
    taskQueue,
    partitionId,
    kind: 'activity',
    taskQueueType: ACTIVITY,
    owner: 'worker-a',
    leaseMs: 30_000,
    queueConfig: {},
    eligible: () => ({ eligible: true }),
    ...overrides,
  };
}

/** The fields every backend must agree on for a candidate or leased task. */
function taskView(task: LeasedTask): Record<string, unknown> {
  return {
    id: task.id,
    kind: task.kind,
    namespaceId: task.namespaceId,
    workflowId: task.workflowId,
    runId: task.runId,
    taskQueue: task.taskQueue,
    scheduledEventId: task.scheduledEventId,
    attempt: task.attempt,
    partitionId: task.partitionId,
    matchingTaskRevision: task.matchingTaskRevision,
    leaseOwner: task.leaseOwner,
  };
}

async function candidateIds(
  store: AsyncMatchingTaskStore,
  namespaceId: string,
  taskQueue: string,
  partitionId: number,
  kind: MatchingTaskKind = 'activity',
): Promise<string[]> {
  return (await store.listCandidates(namespaceId, taskQueue, kind, 50, partitionId)).map(task => task.id);
}

/** Leases until the queue is empty and returns the leased task IDs in order. */
async function drainLeases(
  store: AsyncMatchingTaskStore,
  options: MatchingTaskLeaseOptions,
  limit = 20,
): Promise<string[]> {
  const leased: string[] = [];
  for (let index = 0; index < limit; index += 1) {
    const task = await store.leaseTask(options);
    if (!task) break;
    leased.push(task.id);
  }
  return leased;
}

function pollerOptions(
  namespaceId: string,
  taskQueue: string,
  partitionId: number,
  pollerId: string,
  overrides: Partial<MatchingTaskPollerOptions> = {},
): MatchingTaskPollerOptions {
  return {
    namespaceId,
    taskQueue,
    taskQueueType: ACTIVITY,
    partitionId,
    pollerId,
    identity: `identity-${pollerId}`,
    workerInstanceKey: `instance-${pollerId}`,
    leaseMs: 30_000,
    ...overrides,
  };
}

function queueQuery(namespaceId: string, taskQueue: string, overrides: Partial<MatchingTaskQueueQuery> = {}): MatchingTaskQueueQuery {
  return {
    namespaceId,
    taskQueue,
    taskQueueType: ACTIVITY,
    subqueue: 0,
    inclusiveMinPass: '0',
    limit: 100,
    ...overrides,
  };
}

type QueueRecords = Awaited<ReturnType<AsyncMatchingTaskStore['listTaskQueueTasks']>>;

function passView(records: QueueRecords): string[] {
  return records.map(record => `${record.taskPass}/${record.taskId}`);
}

/** Pages through `listTaskQueueTasks` with the (pass, ID) cursor of each page's last record. */
async function listAllPages(store: AsyncMatchingTaskStore, query: MatchingTaskQueueQuery): Promise<string[][]> {
  const pages: string[][] = [];
  let after: { afterTaskPass: string; afterTaskId: string } | undefined;
  for (let index = 0; index < 50; index += 1) {
    const page = await store.listTaskQueueTasks({ ...query, ...after });
    if (page.length === 0) return pages;
    pages.push(passView(page));
    const last = page.at(-1)!;
    after = { afterTaskPass: last.taskPass, afterTaskId: last.taskId };
  }
  throw new Error('listTaskQueueTasks did not terminate');
}

function open(t: Parameters<typeof openMatchingStore>[0], backend: MatchingStoreBackend) {
  return openMatchingStore(t, backend, { hostId: HOST_ID });
}

for (const backend of matchingStoreBackends) {
  describe(`Matching task store contract on ${backend}`, matchingStoreTestOptions(backend), () => {
    test('starts unbootstrapped, reports not ready until bootstrap completes, then stays bootstrapped', async t => {
      const { store } = await open(t, backend);
      assert.equal(await store.needsBootstrap(), true);
      await assert.rejects(store.healthCheck(), /not ready/);
      await store.completeBootstrap();
      assert.equal(await store.needsBootstrap(), false);
      await store.healthCheck();
      await store.completeBootstrap();
      assert.equal(await store.needsBootstrap(), false, 'completing twice is idempotent');
    });

    test('task queue user data is versioned by compare-and-set', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      assert.equal(await store.getTaskQueueUserData(namespaceId, 'queue-a'), undefined);
      assert.deepEqual(await store.updateTaskQueueUserData(namespaceId, 'queue-a', 0, 'djE=', 1_000, false), {
        namespaceId, taskQueue: 'queue-a', version: 1, dataBase64: 'djE=', updatedAt: 1_000,
      });
      assert.equal(await store.updateTaskQueueUserData(namespaceId, 'queue-a', 0, 'c3RhbGU=', 1_100, false), undefined,
        'an insert at version 0 loses to the existing row');
      assert.equal(await store.updateTaskQueueUserData(namespaceId, 'queue-a', 7, 'ZnV0dXJl', 1_100, false), undefined,
        'a version from the future is rejected');
      assert.deepEqual(await store.updateTaskQueueUserData(namespaceId, 'queue-a', 1, 'djI=', 2_000, false), {
        namespaceId, taskQueue: 'queue-a', version: 2, dataBase64: 'djI=', updatedAt: 2_000,
      });
      assert.deepEqual(await store.getTaskQueueUserData(namespaceId, 'queue-a'), {
        namespaceId, taskQueue: 'queue-a', version: 2, dataBase64: 'djI=', updatedAt: 2_000,
      });
      assert.equal(await store.getTaskQueueUserData(namespaceId, 'queue-b'), undefined, 'queues are independent');
      assert.equal(await store.getTaskQueueUserData(randomUUID(), 'queue-a'), undefined, 'namespaces are independent');
      await assert.rejects(Promise.resolve().then(() => store.updateTaskQueueUserData(namespaceId, 'queue-a', -1, 'eA==', 1)),
        /non-negative safe integer/);
      await assert.rejects(Promise.resolve().then(() => store.updateTaskQueueUserData(namespaceId, 'queue-a', 2, 'eA==', -5)),
        /updatedAt must be a non-negative safe integer/);
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(10_000), 0, 'replicate=false writes no outbox');
    });

    test('a retried user data update that already committed is reported per backend', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      await store.updateTaskQueueUserData(namespaceId, 'retry-queue', 0, 'b25l', 1_000, false);
      const retried = await store.updateTaskQueueUserData(namespaceId, 'retry-queue', 0, 'b25l', 1_000, false);
      // Cassandra has no transactions, so it treats an identical retry of a committed CAS as success;
      // the relational stores report the version conflict. Both leave version 1 in place.
      assert.deepEqual(retried, backend === 'cassandra'
        ? { namespaceId, taskQueue: 'retry-queue', version: 1, dataBase64: 'b25l', updatedAt: 1_000 }
        : undefined);
      assert.equal((await store.getTaskQueueUserData(namespaceId, 'retry-queue'))?.version, 1);
    });

    test('the user data replication outbox is leased, retried, superseded and completed by lease token', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      await store.updateTaskQueueUserData(namespaceId, 'outbox-queue', 0, 'djE=', 1_000);
      await store.updateTaskQueueUserData(namespaceId, 'outbox-queue', 1, 'djI=', 2_000);
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(1_999), 0, 'not yet available');
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(2_000), 1, 'one row per queue, latest revision');

      const [claimed, ...extra] = await store.claimTaskQueueUserDataReplicationOutbox(3_000, 500, 10);
      assert.deepEqual(extra, []);
      assert.deepEqual(claimed, {
        namespaceId, taskQueue: 'outbox-queue', revision: 2, leaseUntil: 3_500, version: 2, dataBase64: 'djI=', attempts: 0,
      });
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(3_000), 0, 'a leased row is not pending');
      assert.deepEqual(await store.claimTaskQueueUserDataReplicationOutbox(3_100, 500, 10), [], 'the lease is exclusive');

      assert.equal(await store.completeTaskQueueUserDataReplicationOutbox(namespaceId, 'outbox-queue', 2, 3_499), false,
        'a stale lease token cannot complete');
      assert.equal(await store.retryTaskQueueUserDataReplicationOutbox(namespaceId, 'outbox-queue', 1, 3_500, 4_000, 'x'), false,
        'retry must name the leased revision');
      assert.equal(await store.retryTaskQueueUserDataReplicationOutbox(
        namespaceId, 'outbox-queue', 2, 3_500, 4_000, 'remote unavailable'), true);
      assert.equal(await store.retryTaskQueueUserDataReplicationOutbox(
        namespaceId, 'outbox-queue', 2, 3_500, 4_000, 'again'), false, 'the retry released the lease');
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(3_999), 0, 'backed off');
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(4_000), 1);

      const [retried] = await store.claimTaskQueueUserDataReplicationOutbox(4_000, 1_000, 10);
      assert.deepEqual(retried, {
        namespaceId, taskQueue: 'outbox-queue', revision: 2, leaseUntil: 5_000, version: 2, dataBase64: 'djI=', attempts: 1,
      });

      // A newer user data version arrives while revision 2 is leased: the lease is superseded.
      await store.updateTaskQueueUserData(namespaceId, 'outbox-queue', 2, 'djM=', 4_500);
      assert.equal(await store.completeTaskQueueUserDataReplicationOutbox(namespaceId, 'outbox-queue', 2, 5_000), false,
        'the superseded lease cannot complete');
      const [latest] = await store.claimTaskQueueUserDataReplicationOutbox(6_000, 1_000, 10);
      assert.deepEqual(latest, {
        namespaceId, taskQueue: 'outbox-queue', revision: 3, leaseUntil: 7_000, version: 3, dataBase64: 'djM=', attempts: 0,
      });
      assert.equal(await store.completeTaskQueueUserDataReplicationOutbox(namespaceId, 'outbox-queue', 3, 7_000), true);
      assert.equal(await store.completeTaskQueueUserDataReplicationOutbox(namespaceId, 'outbox-queue', 3, 7_000), false,
        'completion is not repeated');
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(100_000), 0);
      assert.deepEqual(await store.claimTaskQueueUserDataReplicationOutbox(100_000, 1_000, 10), []);
    });

    test('outbox claims are ordered by availability and bounded by the limit', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      await store.updateTaskQueueUserData(namespaceId, 'late', 0, 'bGF0ZQ==', 3_000);
      await store.updateTaskQueueUserData(namespaceId, 'early', 0, 'ZWFybHk=', 1_000);
      await store.updateTaskQueueUserData(namespaceId, 'middle', 0, 'bWlkZGxl', 2_000);
      await store.updateTaskQueueUserData(namespaceId, 'unreplicated', 0, 'bm8=', 500, false);
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(10_000), 3);
      const first = await store.claimTaskQueueUserDataReplicationOutbox(10_000, 1_000, 2);
      assert.deepEqual(first.map(record => record.taskQueue), ['early', 'middle']);
      const second = await store.claimTaskQueueUserDataReplicationOutbox(10_000, 1_000, 2);
      assert.deepEqual(second.map(record => record.taskQueue), ['late']);
      for (const record of [...first, ...second]) {
        assert.equal(await store.completeTaskQueueUserDataReplicationOutbox(
          record.namespaceId, record.taskQueue, record.revision, record.leaseUntil), true);
      }
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(1_000_000), 0);
    });

    test('worker versioning projections apply once per source revision against the expected user data version', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      assert.equal(await store.applyWorkerVersioningProjection(namespaceId, 'versioned', 1, 0, 'cDE=', 100), 'applied');
      assert.deepEqual(await store.getTaskQueueUserData(namespaceId, 'versioned'), {
        namespaceId, taskQueue: 'versioned', version: 1, dataBase64: 'cDE=', updatedAt: 100,
      });
      assert.equal(await store.applyWorkerVersioningProjection(namespaceId, 'versioned', 1, 1, 'cDFi', 150), 'stale',
        'the same source revision is not applied twice');
      assert.equal(await store.applyWorkerVersioningProjection(namespaceId, 'versioned', 2, 0, 'cDI=', 200), 'conflict',
        'the user data moved past the expected version');
      assert.equal(await store.applyWorkerVersioningProjection(namespaceId, 'versioned', 2, 1, 'cDI=', 200), 'applied');
      await store.updateTaskQueueUserData(namespaceId, 'versioned', 2, 'dTM=', 300, false);
      assert.equal(await store.applyWorkerVersioningProjection(namespaceId, 'versioned', 3, 2, 'cDM=', 400), 'conflict');
      assert.equal(await store.applyWorkerVersioningProjection(namespaceId, 'versioned', 2, 3, 'cDM=', 400), 'stale');
      assert.equal(await store.applyWorkerVersioningProjection(namespaceId, 'versioned', 3, 3, 'cDM=', 400), 'applied');
      assert.deepEqual(await store.getTaskQueueUserData(namespaceId, 'versioned'), {
        namespaceId, taskQueue: 'versioned', version: 4, dataBase64: 'cDM=', updatedAt: 400,
      });
      assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(1_000_000), 0, 'projections do not replicate');
      await assert.rejects(Promise.resolve().then(() => store.applyWorkerVersioningProjection(namespaceId, 'versioned', 0, 4, 'eA==', 1)),
        /revision must be a positive safe integer/);
    });

    test('snapshots apply by revision: add, change, ignore older, tombstone, and resurrect only with a newer revision', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 0;
      const id = taskIdInPartition(`snap-${backend}`, partitionId);
      const first = taskSnapshot(namespaceId, 'snapshots', { id, revision: 1, scheduledEventId: 5 });
      assert.deepEqual(await store.applySnapshot(first), { changed: true, added: true });
      assert.deepEqual(await store.applySnapshot(first), { changed: false, added: false }, 'same revision is a no-op');
      assert.deepEqual(await store.applySnapshot({ ...first, revision: 2, scheduledEventId: 9 }), { changed: true, added: false });
      assert.deepEqual(await store.applySnapshot({ ...first, revision: 1, scheduledEventId: 1 }), { changed: false, added: false },
        'an older revision is ignored');
      const [candidate] = await store.listCandidates(namespaceId, 'snapshots', 'activity', 10, partitionId);
      assert.deepEqual(candidate && taskView(candidate), {
        id, kind: 'activity', namespaceId, workflowId: `wf-${id}`, runId: `run-${id}`, taskQueue: 'snapshots',
        scheduledEventId: 9, attempt: 2, partitionId, matchingTaskRevision: 2, leaseOwner: 'matching',
      });

      assert.deepEqual(await store.applySnapshot({ ...first, state: 'deleted', revision: 3 }), { changed: true, added: false });
      assert.deepEqual(await candidateIds(store, namespaceId, 'snapshots', partitionId), []);
      assert.deepEqual(await store.applySnapshot({ ...first, revision: 3 }), { changed: false, added: false },
        'the tombstone revision blocks a replay');
      assert.deepEqual(await store.applySnapshot({ ...first, revision: 4 }), { changed: true, added: true },
        'a newer revision re-adds the task');
      assert.deepEqual(await candidateIds(store, namespaceId, 'snapshots', partitionId), [id]);
      assert.deepEqual(await store.applySnapshot({ ...first, state: 'completed', revision: 5 }), { changed: true, added: false });
      assert.deepEqual(await candidateIds(store, namespaceId, 'snapshots', partitionId), []);

      const unknown = taskIdInPartition(`unknown-${backend}`, partitionId);
      assert.deepEqual(await store.applySnapshot({ ...taskSnapshot(namespaceId, 'snapshots', { id: unknown }), state: 'deleted', revision: 2 }),
        { changed: true, added: false }, 'deleting an unknown task records its revision');
      assert.deepEqual(await store.applySnapshot(taskSnapshot(namespaceId, 'snapshots', { id: unknown, revision: 2 })),
        { changed: false, added: false }, 'the out-of-order create that follows its own deletion is ignored');
      assert.deepEqual(await candidateIds(store, namespaceId, 'snapshots', partitionId), []);
    });

    test('snapshot validation rejects incomplete, malformed and misrouted snapshots', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const base = taskSnapshot(namespaceId, 'validation', { id: `invalid-${randomUUID()}` });
      const rejects = (snapshot: MatchingTaskSnapshot, pattern: RegExp) =>
        assert.rejects(Promise.resolve().then(() => store.applySnapshot(snapshot)), pattern);
      await rejects({ ...base, revision: 0 }, /snapshot is incomplete/);
      await rejects({ ...base, state: 'started' as MatchingTaskSnapshot['state'] }, /invalid state/);
      await rejects({ ...base, temporalTaskId: '0' }, /invalid Temporal task ID/);
      await rejects({ ...base, temporalTaskId: 'abc' }, /invalid Temporal task ID/);
      await rejects({ ...base, temporalTaskId: '9223372036854775808' }, /Temporal task ID/);
      await rejects({ ...base, kind: 'workflow-query' }, /invalid task metadata/);
      await rejects({ ...base, historyShardId: 999 }, /invalid History shard ID/);
      assert.deepEqual(await candidateIds(store, namespaceId, 'validation', matchingTaskPartitionIndex(base.id)), []);
    });

    test('candidates are listed by priority, fairness key, creation time and ID, skipping future and leased tasks', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 1;
      const now = Date.now();
      const ids = ['a', 'b', 'c', 'd', 'e', 'f'].map(name => taskIdInPartition(`order-${name}-${backend}`, partitionId));
      const [low, highNew, highOld, future, fairB, fairA] = ids as [string, string, string, string, string, string];
      await store.applySnapshot(taskSnapshot(namespaceId, 'ordered', { id: low, priorityKey: 5, createdAt: now - 9_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'ordered', { id: highNew, priorityKey: 1, createdAt: now - 1_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'ordered', { id: highOld, priorityKey: 1, createdAt: now - 2_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'ordered', { id: future, priorityKey: 1, availableAt: now + 600_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'ordered', { id: fairB, priorityKey: 3, fairnessKey: 'b', createdAt: now - 8_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'ordered', { id: fairA, priorityKey: 3, fairnessKey: 'a', createdAt: now - 1_000 }));
      // A workflow task on the same queue name is a different queue type.
      await store.applySnapshot(taskSnapshot(namespaceId, 'ordered', {
        id: taskIdInPartition(`order-wf-${backend}`, partitionId), kind: 'workflow', priorityKey: 1,
      }));

      assert.deepEqual(await candidateIds(store, namespaceId, 'ordered', partitionId), [highOld, highNew, fairA, fairB, low]);
      assert.deepEqual((await store.listCandidates(namespaceId, 'ordered', 'activity', 2, partitionId)).map(task => task.id),
        [highOld, highNew], 'the limit keeps the best candidates');
      assert.deepEqual(await candidateIds(store, namespaceId, 'ordered', partitionId + 1), [], 'other partitions are empty');
      assert.deepEqual((await store.listCandidates(namespaceId, 'ordered', 'activity', 10, undefined, [partitionId, partitionId + 1]))
        .map(task => task.id), [highOld, highNew, fairA, fairB, low], 'a partition set merges in candidate order');
      assert.deepEqual(await store.listCandidates(namespaceId, 'ordered', 'activity', 10, undefined, []), []);
      await assert.rejects(Promise.resolve().then(() => store.listCandidates(namespaceId, 'ordered', 'activity', 10, 0, [0])),
        /either one Matching partition or a partition set/);

      await store.getTaskQueuePartitionOwners(namespaceId, 'ordered', ACTIVITY);
      const leased = await store.leaseTask(leaseOptions(namespaceId, 'ordered', partitionId));
      assert.equal(leased?.id, highOld);
      assert.deepEqual(await candidateIds(store, namespaceId, 'ordered', partitionId), [highNew, fairA, fairB, low]);
      assert.deepEqual(await candidateIds(store, namespaceId, 'ordered', partitionId, 'workflow'),
        [taskIdInPartition(`order-wf-${backend}`, partitionId)]);
    });

    test('lease, release, complete and drop round-trip with tokens and attempts', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 2;
      const first = taskIdInPartition(`lease-1-${backend}`, partitionId);
      const second = taskIdInPartition(`lease-2-${backend}`, partitionId);
      const now = Date.now();
      await store.applySnapshot(taskSnapshot(namespaceId, 'leases', { id: first, createdAt: now - 5_000, attempt: 1 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'leases', { id: second, createdAt: now - 4_000, attempt: 3 }));
      await store.getTaskQueuePartitionOwners(namespaceId, 'leases', ACTIVITY);

      const before = Date.now();
      const leased = await store.leaseTask(leaseOptions(namespaceId, 'leases', partitionId, { leaseMs: 30_000 }));
      assert.ok(leased);
      assert.deepEqual(taskView(leased), {
        id: first, kind: 'activity', namespaceId, workflowId: `wf-${first}`, runId: `run-${first}`, taskQueue: 'leases',
        scheduledEventId: 5, attempt: 2, partitionId, matchingTaskRevision: 1, leaseOwner: 'worker-a',
      });
      assert.match(leased.taskToken, /^[A-Za-z0-9_-]{43}$/, 'a random base64url token');
      assert.ok(leased.leaseUntil >= before + 30_000 && leased.leaseUntil <= Date.now() + 30_000);
      assert.equal(await store.dropQueuedTask(first), undefined, 'a leased task is not dropped');

      await store.releaseTask(first, 'not-the-token');
      assert.deepEqual(await candidateIds(store, namespaceId, 'leases', partitionId), [second], 'a wrong token does not release');
      await store.releaseTask(first, leased.taskToken);
      assert.deepEqual(await candidateIds(store, namespaceId, 'leases', partitionId), [first, second]);

      const again = await store.leaseTask(leaseOptions(namespaceId, 'leases', partitionId, { owner: 'worker-b' }));
      assert.equal(again?.id, first);
      assert.equal(again?.attempt, 3, 'each lease counts an attempt');
      assert.notEqual(again?.taskToken, leased.taskToken, 'a new lease has a new token');
      await store.releaseTask(first, leased.taskToken);
      assert.deepEqual(await candidateIds(store, namespaceId, 'leases', partitionId), [second], 'the old token is dead');

      await store.completeTask(first);
      await store.completeTask(first);
      assert.deepEqual(await store.dropQueuedTask(second), { namespaceId, taskQueue: 'leases' });
      assert.equal(await store.dropQueuedTask(second), undefined);
      assert.deepEqual(await candidateIds(store, namespaceId, 'leases', partitionId), []);
      assert.equal(await store.leaseTask(leaseOptions(namespaceId, 'leases', partitionId)), undefined);
      assert.deepEqual(await store.applySnapshot(taskSnapshot(namespaceId, 'leases', { id: first, revision: 1 })),
        { changed: false, added: false }, 'a completed task is not revived by its old snapshot');
    });

    test('completing a task by its token leaves a newer lease or a newer version of the task alone', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 2;
      const id = taskIdInPartition(`fenced-${backend}`, partitionId);
      const snapshot = taskSnapshot(namespaceId, 'fenced', { id });
      await store.applySnapshot(snapshot);
      await store.getTaskQueuePartitionOwners(namespaceId, 'fenced', ACTIVITY);
      const lease = async () => {
        const leased = await store.leaseTask(leaseOptions(namespaceId, 'fenced', partitionId));
        assert.equal(leased?.id, id);
        return leased!.taskToken;
      };
      const first = await lease();
      await store.releaseTask(id, first);
      const second = await lease();
      await store.completeTask(id, first);
      await store.releaseTask(id, second);
      assert.deepEqual(await candidateIds(store, namespaceId, 'fenced', partitionId), [id], 'the newer lease survives');

      const third = await lease();
      await store.releaseTask(id, third);
      assert.equal((await store.applySnapshot({ ...snapshot, revision: 2, attempt: 2 })).changed, true);
      await store.completeTask(id, third);
      assert.deepEqual(await candidateIds(store, namespaceId, 'fenced', partitionId), [id], 'the newer version survives');

      await store.completeTask(id, await lease());
      assert.equal(await store.leaseTask(leaseOptions(namespaceId, 'fenced', partitionId)), undefined);
      assert.deepEqual(await store.applySnapshot({ ...snapshot, revision: 2, attempt: 2 }), { changed: false, added: false });
    });

    test('leasing honours eligibility decisions, per-task lease durations and the concurrency limit', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 3;
      const now = Date.now();
      const older = taskIdInPartition(`elig-1-${backend}`, partitionId);
      const newer = taskIdInPartition(`elig-2-${backend}`, partitionId);
      await store.applySnapshot(taskSnapshot(namespaceId, 'eligibility', { id: older, createdAt: now - 5_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'eligibility', { id: newer, createdAt: now - 4_000 }));
      await store.getTaskQueuePartitionOwners(namespaceId, 'eligibility', ACTIVITY);

      assert.equal(await store.leaseTask(leaseOptions(namespaceId, 'eligibility', partitionId, {
        eligible: () => ({ eligible: false }),
      })), undefined, 'nothing is leased when nothing is eligible');
      const leased = await store.leaseTask(leaseOptions(namespaceId, 'eligibility', partitionId, {
        eligibleTasks: new Map([[older, { eligible: false }], [newer, { eligible: true, leaseMs: 5_000 }]]),
      }));
      assert.equal(leased?.id, newer, 'an ineligible older task is skipped');
      assert.ok(leased && leased.leaseUntil <= Date.now() + 5_000, 'the per-task lease duration wins');

      const limited = { queueConcurrencyLimit: { concurrencyLimit: { concurrentTasks: 1 } } };
      assert.equal(await store.leaseTask(leaseOptions(namespaceId, 'eligibility', partitionId, { queueConfig: limited })), undefined,
        'one task is already leased');
      await store.completeTask(newer);
      assert.equal((await store.leaseTask(leaseOptions(namespaceId, 'eligibility', partitionId, { queueConfig: limited })))?.id, older);
    });

    test('a queue rate limit of zero leases nothing and reports the rate limit', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 0;
      await store.applySnapshot(taskSnapshot(namespaceId, 'rate', { id: taskIdInPartition(`rate-${backend}`, partitionId) }));
      await store.getTaskQueuePartitionOwners(namespaceId, 'rate', ACTIVITY);
      let rateLimited = 0;
      assert.equal(await store.leaseTask(leaseOptions(namespaceId, 'rate', partitionId, {
        queueConfig: { queueRateLimit: { rateLimit: { requestsPerSecond: 0 } } },
        onRateLimited: () => { rateLimited += 1; },
      })), undefined);
      assert.equal(rateLimited, 1);
      assert.equal((await store.leaseTask(leaseOptions(namespaceId, 'rate', partitionId, {
        queueConfig: { queueRateLimit: { rateLimit: { requestsPerSecond: 1_000 } } },
      })))?.kind, 'activity', 'a generous limit leases');
    });

    test('with fairness disabled, equal-priority tasks lease oldest first whatever their fairness key', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 0;
      const now = Date.now();
      const oldestZ = taskIdInPartition(`fifo-z-${backend}`, partitionId);
      const newerA = taskIdInPartition(`fifo-a-${backend}`, partitionId);
      await store.applySnapshot(taskSnapshot(namespaceId, 'fifo', { id: oldestZ, fairnessKey: 'zeta', createdAt: now - 9_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'fifo', { id: newerA, fairnessKey: 'alpha', createdAt: now - 1_000 }));
      await store.getTaskQueuePartitionOwners(namespaceId, 'fifo', ACTIVITY);
      assert.deepEqual(await drainLeases(store, leaseOptions(namespaceId, 'fifo', partitionId)), [oldestZ, newerA]);
    });

    test('FIFO candidate pages follow priority, creation time and ID across fairness keys', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const now = Date.now();
      const entries = [
        { name: 'first', priorityKey: 1, createdAt: now - 2_000, fairnessKey: 'z' },
        { name: 'second', priorityKey: 2, createdAt: now - 9_000, fairnessKey: 'z' },
        { name: 'third-a', priorityKey: 2, createdAt: now - 8_000, fairnessKey: 'b' },
        { name: 'third-b', priorityKey: 2, createdAt: now - 8_000, fairnessKey: 'a' },
        { name: 'last', priorityKey: 3, createdAt: now - 10_000, fairnessKey: 'a' },
      ];
      const ids: string[] = [];
      for (const entry of entries) {
        const id = taskIdInPartition(`fifo-page-${entry.name}`, 0);
        ids.push(id);
        await store.applySnapshot(taskSnapshot(namespaceId, 'fifo-pages', { ...entry, id }));
      }
      const query = { namespaceId, taskQueue: 'fifo-pages', kind: 'activity' as const, partitionId: 0, limit: 2 };
      assert.ok(store.listCandidatePage);
      for (const preferOrderedScan of [false, true]) {
        const actual: string[] = [];
        let after: MatchingTaskCandidateCursor | undefined;
        for (let pageNumber = 0; pageNumber < 10; pageNumber++) {
          const page = await store.listCandidatePage({ ...query, orderByFifo: true, preferOrderedScan,
            ...(after ? { after } : {}) });
          actual.push(...page.candidates.map(candidate => candidate.id));
          if (!page.nextCursor) break;
          after = page.nextCursor;
        }
        assert.deepEqual(actual, ids);
      }
      const fairPage = await store.listCandidatePage(query);
      assert.deepEqual(fairPage.candidates.map(candidate => candidate.id), [ids[0], ids[3]],
        'the default index still orders by fairness key within priority');
      await store.getTaskQueuePartitionOwners(namespaceId, 'fifo-pages', ACTIVITY);
      assert.equal((await store.leaseTask(leaseOptions(namespaceId, 'fifo-pages', 0)))?.id, ids[0]);
    });

    test('fairness-key cursors skip the rest of a key and return aligned cursors', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const now = Date.now();
      const ids: string[] = [];
      for (const [index, key] of ['a', 'a', 'a', 'b', 'b', 'c'].entries()) {
        const id = taskIdInPartition(`fair-key-${index}`, 0);
        ids.push(id);
        await store.applySnapshot(taskSnapshot(namespaceId, 'fair-key-pages', {
          id, fairnessKey: key, createdAt: now - 10_000 + index,
        }));
      }
      assert.ok(store.listCandidatePage);
      const query = { namespaceId, taskQueue: 'fair-key-pages', kind: 'activity' as const, partitionId: 0,
        limit: 2, includeCursors: true };
      const first = await store.listCandidatePage(query);
      assert.deepEqual(first.candidates.map(task => task.id), ids.slice(0, 2));
      assert.deepEqual(first.cursors?.map(cursor => cursor.taskId), ids.slice(0, 2));
      assert.ok(first.nextCursor);
      for (const preferOrderedScan of [false, true]) {
        const next = await store.listCandidatePage({ ...query, preferOrderedScan,
          after: { ...first.nextCursor, afterFairnessKey: true } });
        assert.deepEqual(next.candidates.map(task => task.id), ids.slice(3, 5));
        assert.deepEqual(next.cursors?.map(cursor => cursor.taskId), ids.slice(3, 5));
      }
    });

    test('with fairness enabled, equal-weight keys are interleaved', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 0;
      const now = Date.now();
      const ids: Record<string, string> = {};
      for (const [index, name] of ['a1', 'a2', 'a3', 'b1', 'b2', 'b3'].entries()) {
        ids[name] = taskIdInPartition(`fair-${name}-${backend}`, partitionId);
        await store.applySnapshot(taskSnapshot(namespaceId, 'fair', {
          id: ids[name]!, fairnessKey: name[0]!, createdAt: now - 10_000 + index,
        }));
      }
      await store.getTaskQueuePartitionOwners(namespaceId, 'fair', ACTIVITY);
      const leased = await drainLeases(store, leaseOptions(namespaceId, 'fair', partitionId, { queueConfig: { fairnessEnabled: true } }));
      assert.deepEqual(leased, [ids.a1, ids.b1, ids.a2, ids.b2, ids.a3, ids.b3]);
    });

    test('with fairness enabled, a heavier key is served first and in proportion to its weight', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 0;
      const now = Date.now();
      const heavy = [0, 1].map(index => taskIdInPartition(`weight-h${index}-${backend}`, partitionId));
      const light = taskIdInPartition(`weight-l-${backend}`, partitionId);
      await store.applySnapshot(taskSnapshot(namespaceId, 'weights', { id: light, fairnessKey: 'light', createdAt: now - 9_000 }));
      for (const [index, id] of heavy.entries()) {
        await store.applySnapshot(taskSnapshot(namespaceId, 'weights', {
          id, fairnessKey: 'heavy', fairnessWeight: 4, createdAt: now - 5_000 + index,
        }));
      }
      await store.getTaskQueuePartitionOwners(namespaceId, 'weights', ACTIVITY);
      const leased = await drainLeases(store, leaseOptions(namespaceId, 'weights', partitionId, { queueConfig: { fairnessEnabled: true } }));
      assert.deepEqual(leased, [heavy[0], heavy[1], light], 'weight 4 finishes two tasks (0.25, 0.5) before weight 1 (1.0)');
    });

    test('a fairness key that returns after others were served gets its share, not a catch-up burst', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const keyOf = new Map<string, string>();
      const add = async (key: string, count: number) => {
        for (let index = 0; index < count; index += 1) {
          const id = taskIdInPartition(`return-${key}-${keyOf.size}-${backend}`, 0);
          await store.applySnapshot(taskSnapshot(namespaceId, 'return', {
            id, fairnessKey: key, createdAt: Date.now() - 10_000 + keyOf.size,
          }));
          keyOf.set(id, key);
        }
      };
      const serve = async (count: number) => (await drainLeases(store, leaseOptions(namespaceId, 'return', 0,
        { queueConfig: { fairnessEnabled: true }, leaseMs: 600_000 }), count)).map(id => keyOf.get(id)!);
      await store.getTaskQueuePartitionOwners(namespaceId, 'return', ACTIVITY);
      await add('busy', 1);
      await add('idle', 1);
      assert.deepEqual(await serve(2), ['busy', 'idle']);
      await add('busy', 20);
      assert.equal((await serve(12)).length, 12);
      await add('idle', 10);
      const served = await serve(10);
      const share = served.filter(key => key === 'idle').length;
      assert.ok(share >= 5 && share <= 6, `the returning key took ${share} of 10 turns: ${served.join(' ')}`);
    });

    test('continuously backlogged keys receive their weighted share', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const now = Date.now();
      const heavy = new Set<string>();
      for (const key of ['alpha', 'zeta']) {
        for (let index = 0; index < 12; index += 1) {
          const id = taskIdInPartition(`weighted-${key}-${index}-${backend}`, 0);
          if (key === 'zeta') heavy.add(id);
          await store.applySnapshot(taskSnapshot(namespaceId, 'weighted', {
            id, fairnessKey: key, fairnessWeight: key === 'zeta' ? 4 : 1, createdAt: now - 10_000 + index,
          }));
        }
      }
      await store.getTaskQueuePartitionOwners(namespaceId, 'weighted', ACTIVITY);
      const leased = await drainLeases(store, leaseOptions(namespaceId, 'weighted', 0,
        { queueConfig: { fairnessEnabled: true }, leaseMs: 600_000 }), 10);
      assert.equal(leased.length, 10);
      assert.equal(leased.filter(id => heavy.has(id)).length, 8);
    });

    test('task queue listing pages by (task pass, Temporal task ID) and filters by pass, ID range and subqueue', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const add = (name: string, temporalTaskId: string, fairnessKey: string, fairnessWeight = 1, priorityKey = 5) =>
        store.applySnapshot(taskSnapshot(namespaceId, 'listed', {
          id: `list-${name}-${backend}`, temporalTaskId, fairnessKey, fairnessWeight, priorityKey, workflowId: `wf-${name}`,
        }));
      // Passes advance by 1000 / weight per fairness key: "a" 1000/2000/3000, "b" 1000/2000,
      // "c" (weight 0.5) 2000/4000. All passes have four digits (see the next test for why).
      await add('a50', '50', 'a');
      await add('b10', '10', 'b');
      await add('a20', '20', 'a');
      await add('b40', '40', 'b');
      await add('a30', '30', 'a');
      await add('c60', '60', 'c', 0.5);
      await add('c70', '70', 'c', 0.5);
      await add('p1', '80', 'a', 1, 1);

      const all = await store.listTaskQueueTasks(queueQuery(namespaceId, 'listed'));
      assert.deepEqual(passView(all), ['1000/10', '1000/50', '2000/20', '2000/40', '2000/60', '3000/30', '4000/70']);
      assert.deepEqual(all[4], {
        namespaceId, workflowId: 'wf-c60', runId: `run-list-c60-${backend}`, scheduledEventId: 5,
        createdAt: all[4]!.createdAt, priorityKey: 5, fairnessKey: 'c', fairnessWeight: 0.5, taskId: '60', taskPass: '2000',
      });
      assert.deepEqual(await listAllPages(store, queueQuery(namespaceId, 'listed', { limit: 3 })),
        [['1000/10', '1000/50', '2000/20'], ['2000/40', '2000/60', '3000/30'], ['4000/70']]);

      assert.deepEqual(passView(await store.listTaskQueueTasks(queueQuery(namespaceId, 'listed', { inclusiveMinPass: '2000', limit: 2 }))),
        ['2000/20', '2000/40']);
      assert.deepEqual(passView(await store.listTaskQueueTasks(queueQuery(namespaceId, 'listed', {
        inclusiveMinTaskId: '20', exclusiveMaxTaskId: '60',
      }))), ['1000/50', '2000/20', '2000/40', '3000/30']);
      assert.deepEqual(passView(await store.listTaskQueueTasks(queueQuery(namespaceId, 'listed', { subqueue: 1 }))), ['1000/80'],
        'a second priority gets the next subqueue');
      assert.deepEqual(await store.listTaskQueueTasks(queueQuery(namespaceId, 'listed', { taskQueueType: WORKFLOW })), []);
      assert.deepEqual(await store.listTaskQueueTasks(queueQuery(namespaceId, 'listed', { limit: 0 })), []);

      await store.getTaskQueuePartitionOwners(namespaceId, 'listed', ACTIVITY);
      const leasedTask = await store.leaseTask(leaseOptions(namespaceId, 'listed', matchingTaskPartitionIndex(`list-a50-${backend}`), {
        eligible: task => ({ eligible: task.id === `list-a50-${backend}` }),
      }));
      assert.equal(leasedTask?.id, `list-a50-${backend}`);
      await store.completeTask(`list-c60-${backend}`);
      await store.dropQueuedTask(`list-b10-${backend}`);
      assert.deepEqual(passView(await store.listTaskQueueTasks(queueQuery(namespaceId, 'listed', { limit: 3 }))),
        ['1000/50', '2000/20', '2000/40'], 'leased tasks stay listed; completed and dropped tasks leave');
    });

    test('task queue listing orders task passes numerically across digit counts', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      // Weight 2 gives key "h" a 500 stride: passes 500 and 1000 next to key "a" at 1000 and 2000.
      for (const [name, temporalTaskId, fairnessKey, fairnessWeight] of [
        ['a1', '11', 'a', 1], ['h1', '12', 'h', 2], ['a2', '13', 'a', 1], ['h2', '14', 'h', 2],
      ] as const) {
        await store.applySnapshot(taskSnapshot(namespaceId, 'digits', {
          id: `digits-${name}-${backend}`, temporalTaskId, fairnessKey, fairnessWeight,
        }));
      }
      assert.deepEqual(passView(await store.listTaskQueueTasks(queueQuery(namespaceId, 'digits'))),
        ['500/12', '1000/11', '1000/14', '2000/13']);
      assert.deepEqual((await listAllPages(store, queueQuery(namespaceId, 'digits', { limit: 1 }))).flat(),
        ['500/12', '1000/11', '1000/14', '2000/13'], 'paging returns every task once');
    });

    test('queue depth and partition backlog count ready and lease-expired tasks', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const partitionId = 1;
      const now = Date.now();
      const ready = taskIdInPartition(`depth-ready-${backend}`, partitionId);
      const leased = taskIdInPartition(`depth-leased-${backend}`, partitionId);
      const future = taskIdInPartition(`depth-future-${backend}`, partitionId);
      await store.applySnapshot(taskSnapshot(namespaceId, 'depth', { id: ready, createdAt: now - 4_000 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'depth', { id: leased, createdAt: now - 7_000, priorityKey: 1 }));
      await store.applySnapshot(taskSnapshot(namespaceId, 'depth', { id: future, createdAt: now - 1_000, availableAt: now + 60_000 }));
      await store.getTaskQueuePartitionOwners(namespaceId, 'depth', ACTIVITY);
      const lease = await store.leaseTask(leaseOptions(namespaceId, 'depth', partitionId, { leaseMs: 10_000 }));
      assert.equal(lease?.id, leased);

      const at = Date.now();
      assert.deepEqual(await store.getQueueBacklogStats?.(at), {
        approximateBacklogCount: 1, approximateBacklogAgeMs: at - (now - 4_000),
      });
      assert.deepEqual(await store.getQueueBacklogStats?.(at + 20_000), {
        approximateBacklogCount: 2, approximateBacklogAgeMs: at + 20_000 - (now - 7_000),
      });
      assert.equal(await store.getQueueDepth(at), 1, 'only the ready task');
      assert.equal(await store.getQueueDepth(at + 20_000), 2, 'the lease has expired by then');
      assert.equal(await store.getQueueDepth(at + 120_000), 3, 'the future task is available by then');
      assert.deepEqual(await store.getTaskQueuePartitionBacklogStats(namespaceId, 'depth', ACTIVITY, partitionId, at), {
        approximateBacklogCount: 1, approximateBacklogAgeMs: at - (now - 4_000),
      });
      assert.deepEqual(await store.getTaskQueuePartitionBacklogStats(namespaceId, 'depth', ACTIVITY, partitionId, at + 20_000), {
        approximateBacklogCount: 2, approximateBacklogAgeMs: at + 20_000 - (now - 7_000),
      });
      assert.deepEqual(await store.getTaskQueuePartitionBacklogStats(namespaceId, 'depth', ACTIVITY, partitionId + 1, at), {
        approximateBacklogCount: 0, approximateBacklogAgeMs: 0,
      });
      await assert.rejects(Promise.resolve().then(() =>
        store.getTaskQueuePartitionBacklogStats(namespaceId, 'depth', ACTIVITY, matchingTaskQueuePartitionCount, at)), RangeError);
      await assert.rejects(Promise.resolve().then(() =>
        store.getTaskQueuePartitionBacklogStats(namespaceId, 'depth', 99, partitionId, at)), RangeError);
    });

    test('pollers register per partition, unregister, and keep a recent-poller history', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      await store.registerTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 0, 'p0'));
      await store.registerTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 2, 'p2'));
      await store.registerTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 2, 'p2b', { identity: 'a-first' }));
      await store.registerTaskQueuePoller({ ...pollerOptions(namespaceId, 'pollers', 1, 'wf'), taskQueueType: WORKFLOW });
      assert.deepEqual(await store.getTaskQueuePollerPartitions(namespaceId, 'pollers', ACTIVITY), [0, 2]);
      assert.deepEqual(await store.getTaskQueuePollerPartitions(namespaceId, 'pollers', WORKFLOW), [1]);
      const now = Date.now();
      const sortedPollers = async (partitionId: number, at: number) =>
        (await store.listTaskQueuePartitionPollers(namespaceId, 'pollers', ACTIVITY, partitionId, at))
          .sort((left, right) => left.identity.localeCompare(right.identity));
      assert.deepEqual(await sortedPollers(2, now), [
        { identity: 'a-first', workerInstanceKey: 'instance-p2b' },
        { identity: 'identity-p2', workerInstanceKey: 'instance-p2' },
      ]);

      await store.unregisterTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 0, 'p0'));
      await store.unregisterTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 3, 'never-registered'));
      assert.deepEqual(await store.getTaskQueuePollerPartitions(namespaceId, 'pollers', ACTIVITY), [2]);
      assert.deepEqual(await sortedPollers(0, Date.now()), [{ identity: 'identity-p0', workerInstanceKey: 'instance-p0' }],
        'an unregistered poller stays in the recent-poller history');
      assert.deepEqual(await sortedPollers(0, now + 10 * 60_000), [], 'the history expires after five minutes');

      await store.registerTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 0, 'p0'));
      assert.deepEqual(await store.getTaskQueuePollerPartitions(namespaceId, 'pollers', ACTIVITY), [0, 2], 're-registration revives');
      await assert.rejects(Promise.resolve().then(() =>
        store.registerTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 0, 'short', { leaseMs: 500 }))), /registration is invalid/);
      await assert.rejects(Promise.resolve().then(() =>
        store.registerTaskQueuePoller(pollerOptions(namespaceId, 'pollers', matchingTaskQueuePartitionCount, 'far'))),
      /registration is invalid/);
      await assert.rejects(Promise.resolve().then(() =>
        store.registerTaskQueuePoller(pollerOptions(namespaceId, 'pollers', 0, 'anon', { identity: '' }))), /registration is invalid/);
      await assert.rejects(Promise.resolve().then(() =>
        store.listTaskQueuePartitionPollers(namespaceId, 'pollers', ACTIVITY, -1, now)), RangeError);
    });

    test('a poller leases from descendant partitions only while it is their nearest active ancestor', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const child = 1;
      assert.equal(matchingTaskQueueParentPartitionIndex(child), 0);
      const task = taskIdInPartition(`poller-lease-${backend}`, child);
      await store.applySnapshot(taskSnapshot(namespaceId, 'tree', { id: task }));
      await store.getTaskQueuePartitionOwners(namespaceId, 'tree', ACTIVITY);
      const viaRoot = leaseOptions(namespaceId, 'tree', child, { pollerPartitionId: 0, pollerId: 'root-poller' });

      assert.equal(await store.leaseTask(viaRoot), undefined, 'an unregistered poller cannot lease');
      await store.registerTaskQueuePoller(pollerOptions(namespaceId, 'tree', 0, 'root-poller'));
      await store.registerTaskQueuePoller(pollerOptions(namespaceId, 'tree', child, 'child-poller'));
      assert.equal(await store.leaseTask(viaRoot), undefined, 'the child partition has its own active poller');
      await store.unregisterTaskQueuePoller(pollerOptions(namespaceId, 'tree', child, 'child-poller'));
      assert.equal((await store.leaseTask(viaRoot))?.id, task, 'the root poller now covers the idle child');
    });

    test('partition owners cover every partition with its parent and this host', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const before = Date.now();
      const owners = await store.getTaskQueuePartitionOwners(namespaceId, 'owned', ACTIVITY);
      assert.deepEqual(owners.map(owner => ({ ...owner, leaseUntil: 0 })),
        Array.from({ length: matchingTaskQueuePartitionCount }, (_, partitionId) => {
          const parentPartitionId = matchingTaskQueueParentPartitionIndex(partitionId);
          return {
            partitionId,
            ...(parentPartitionId === undefined ? {} : { parentPartitionId }),
            hostId: backend === 'sqlite' ? 'sqlite-local' : HOST_ID,
            hostName: MATCHING_STORE_TEST_HOST_NAME,
            address: MATCHING_STORE_TEST_ADDRESS,
            leaseUntil: 0,
          };
        }));
      assert.ok(owners.every(owner => owner.leaseUntil > before), 'every owner lease is live');
      assert.deepEqual(await store.getTaskQueuePartitionOwners(namespaceId, 'owned', ACTIVITY), owners, 'assignment is stable');
    });

    test('task queue changes bump the change version and wake waiters', async t => {
      const { store } = await open(t, backend);
      const namespaceId = randomUUID();
      const initial = await store.getTaskQueueChangeVersion(namespaceId, 'changes');
      assert.equal(initial, 0);
      await store.applySnapshot(taskSnapshot(namespaceId, 'changes', { id: `change-${randomUUID()}` }));
      const afterAdd = await store.getTaskQueueChangeVersion(namespaceId, 'changes');
      assert.ok(afterAdd > initial, `the version moved (${initial} -> ${afterAdd})`);
      assert.equal(await store.getTaskQueueChangeVersion(namespaceId, 'other-queue'), 0);

      let started = Date.now();
      await store.waitForTaskQueueChange(namespaceId, 'changes', initial, 5_000);
      assert.ok(Date.now() - started < 1_000, 'a stale version returns immediately');

      const current = await store.getTaskQueueChangeVersion(namespaceId, 'changes');
      started = Date.now();
      const waiting = store.waitForTaskQueueChange(namespaceId, 'changes', current, 5_000);
      await store.updateTaskQueueUserData(namespaceId, 'changes', 0, 'd2FrZQ==', 1, false);
      await waiting;
      assert.ok(Date.now() - started < 4_000, 'a user data write wakes the waiter');

      const settled = await store.getTaskQueueChangeVersion(namespaceId, 'changes');
      started = Date.now();
      await store.waitForTaskQueueChange(namespaceId, 'changes', settled + 1_000, 5_000);
      const controller = new AbortController();
      const aborted = store.waitForTaskQueueChange(namespaceId, 'changes', await store.getTaskQueueChangeVersion(namespaceId, 'changes'),
        5_000, controller.signal);
      controller.abort();
      await aborted;
      assert.ok(Date.now() - started < 4_000, 'an abort ends the wait');
    });
  });
}
