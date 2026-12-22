/**
 * Cassandra-only behaviour of the Matching task store on the Cassandra fake: token-indexed task
 * starts and completions, activity heartbeats, workflow task snapshots, the queue statistics
 * readers, durable change versions and host membership, plus crash recovery — each failure is
 * injected with `fake.beforeExecute` at a chosen statement and a later call must repair the state.
 * The shared contract every backend meets lives in `matching-task-store-contract.test.ts`.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import type { MatchingTaskSnapshot } from '../src/domain.js';
import type { CassandraMatchingTaskStore } from '../src/matching/cassandra-matching-task-store.js';
import { matchingFairCandidates, matchingFairnessCandidatePageSize, type MatchingTaskLeaseOptions } from '../src/matching/matching-task-store.js';
import { matchingTaskQueuePartitionCount } from '../src/matching/task-queue-partitions.js';
import { temporal } from '../src/temporal-proto.js';
import {
  createAggregatingFakeCassandra,
  matchingTaskIdInPartition,
  matchingTaskSnapshot,
  openCassandraMatchingStore,
  type AggregatingFakeCassandra,
} from './support/matching-store-backends.js';

const ACTIVITY = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
const WORKFLOW = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;

/** A store on a fresh (or the given, shared) fake. */
async function openStore(t: TestContext, hostId = 'cassandra-host-1', fake?: AggregatingFakeCassandra) {
  const shared = fake ?? await createAggregatingFakeCassandra();
  return openCassandraMatchingStore(t, { fake: shared, hostId, hostName: `name-${hostId}`, address: `${hostId}:7235` });
}

function lease(namespaceId: string, taskQueue: string, partitionId: number, overrides: Partial<MatchingTaskLeaseOptions> = {}) {
  return {
    namespaceId,
    taskQueue,
    partitionId,
    kind: 'activity' as const,
    taskQueueType: ACTIVITY,
    owner: 'worker-a',
    leaseMs: 30_000,
    queueConfig: {},
    eligible: () => ({ eligible: true }),
    ...overrides,
  };
}

/** Adds one task in `partitionId` and leases it; returns the snapshot and the lease. */
async function addAndLease(store: CassandraMatchingTaskStore, namespaceId: string, taskQueue: string, partitionId: number,
  overrides: Partial<MatchingTaskSnapshot> = {}) {
  const snapshot = matchingTaskSnapshot(namespaceId, taskQueue, {
    id: matchingTaskIdInPartition(`${taskQueue}-${randomUUID()}`, partitionId), ...overrides,
  });
  await store.applySnapshot(snapshot);
  await store.getTaskQueuePartitionOwners(namespaceId, taskQueue, ACTIVITY);
  const leased = await store.leaseTask(lease(namespaceId, taskQueue, partitionId, { kind: snapshot.kind as 'activity' }));
  assert.equal(leased?.id, snapshot.id);
  return { snapshot, leased: leased! };
}

function rowsFor(fake: AggregatingFakeCassandra, table: string, taskId: string): Array<Record<string, unknown>> {
  return fake.dump(table).filter(row => row.task_id === taskId);
}

function crashOn(fake: AggregatingFakeCassandra, pattern: RegExp, times = 1): () => number {
  let crashes = 0;
  fake.beforeExecute = query => {
    if (crashes < times && pattern.test(query.replace(/\s+/g, ' '))) {
      crashes += 1;
      throw new Error('simulated crash');
    }
  };
  return () => crashes;
}

test('fairness probes use Cassandra continuation pages when a partition fills the scan budget', async t => {
  const { store } = await openStore(t);
  const namespaceId = randomUUID();
  const taskQueue = 'fair-pages';
  const now = Date.now();
  for (let index = 0; index < 300; index += 1) {
    const id = matchingTaskIdInPartition(`alpha-${index}`, 0);
    await store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id, fairnessKey: 'alpha', createdAt: now - 1_000 + index }));
  }
  const other = matchingTaskIdInPartition('zeta', 1);
  await store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id: other, fairnessKey: 'zeta', createdAt: now - 500 }));
  const query = { namespaceId, taskQueue, kind: 'activity' as const, limit: matchingFairnessCandidatePageSize,
    partitionIds: Array.from({ length: matchingTaskQueuePartitionCount }, (_, index) => index) };
  const first = await store.listCandidatePage(query);
  assert.equal(first.hasMore, true);
  assert.ok(!first.candidates.some(task => task.id === other));
  const collected = await matchingFairCandidates(query, first, page => store.listCandidatePage(page));
  assert.ok(collected.page.candidates.some(task => task.id === other));
});

test('task snapshots bind scheduled_event_id as the bigint the driver requires', async t => {
  const { store, fake } = await openCassandraMatchingStore(t, { hostId: 'strict-host' });
  const snapshot = matchingTaskSnapshot(randomUUID(), 'strict', { id: `strict-${randomUUID()}`, scheduledEventId: 42 });
  assert.deepEqual(await store.applySnapshot(snapshot), { changed: true, added: true });
  assert.equal(fake.dump('ts_matching_tasks_by_id').length, 1);
  assert.equal(rowsFor(fake, 'ts_matching_tasks_by_id', snapshot.id)[0]?.scheduled_event_id, 42n);
  assert.deepEqual(rowsFor(fake, 'ts_matching_tasks_by_workflow', snapshot.id).map(row => row.scheduled_event_id), [42n]);
  assert.equal((await store.getTaskStartInfo(snapshot.id))?.scheduledEventId, 42, 'it reads back as a number');
});

test('a leased task is completed by its token exactly once, and stale token index rows are cleaned', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  const { snapshot, leased } = await addAndLease(store, namespaceId, 'by-token', 0);
  assert.deepEqual(rowsFor(fake, 'ts_matching_tasks_by_token', snapshot.id).map(row => row.task_token), [leased.taskToken]);
  assert.equal(await store.completeTaskByToken(''), false);
  assert.equal(await store.completeTaskByToken('unknown-token'), false);
  assert.equal(await store.completeTaskByToken(leased.taskToken), true);
  assert.equal(await store.completeTaskByToken(leased.taskToken), false, 'completion is not repeated');
  assert.equal(rowsFor(fake, 'ts_matching_tasks_by_id', snapshot.id)[0]?.deleted, true);
  assert.deepEqual(rowsFor(fake, 'ts_matching_tasks_by_token', snapshot.id), [], 'the token index is removed');
  assert.deepEqual(rowsFor(fake, 'ts_matching_tasks_by_queue', snapshot.id), [], 'the queue index is removed');

  // A token whose task was released is stale: the lookup fails and the dangling index row is dropped.
  const second = await addAndLease(store, namespaceId, 'by-token', 0);
  await fake.execute('INSERT INTO ts_matching_tasks_by_token(task_token, task_id) VALUES (?, ?)', ['dangling', second.snapshot.id]);
  assert.equal(await store.completeTaskByToken('dangling'), false);
  assert.deepEqual(fake.dump('ts_matching_tasks_by_token').map(row => row.task_token), [second.leased.taskToken]);
});

test('activity heartbeats extend the lease only for the matching token, workflow and event', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  const { snapshot, leased } = await addAndLease(store, namespaceId, 'heartbeat', 1, { scheduledEventId: 7 });
  const key = { namespaceId, workflowId: snapshot.workflowId, runId: snapshot.runId };
  const leaseUntil = () => rowsFor(fake, 'ts_matching_tasks_by_id', snapshot.id)[0]?.lease_until;
  const original = leaseUntil();
  assert.equal(original, BigInt(leased.leaseUntil));

  assert.equal(await store.renewActivityTaskLease(leased.taskToken, key, 7, 0), true, 'a zero extension keeps the lease');
  assert.equal(leaseUntil(), original);
  const now = Date.now();
  const renewalStartedAt = Date.now();
  assert.equal(await store.renewActivityTaskLease(leased.taskToken, key, 7, 120_000, now), true);
  const renewalFinishedAt = Date.now();
  const renewedLeaseUntil = Number(leaseUntil());
  assert.ok(renewedLeaseUntil >= Math.max(now, renewalStartedAt) + 120_000);
  assert.ok(renewedLeaseUntil <= Math.max(now, renewalFinishedAt) + 120_000);
  assert.deepEqual(fake.dump('ts_matching_tasks_by_expiry').filter(row => row.task_id === snapshot.id).map(row => row.lease_until),
    [BigInt(renewedLeaseUntil)], 'the expiry index follows the lease');

  assert.equal(await store.renewActivityTaskLease(leased.taskToken, { ...key, runId: 'other-run' }, 7, 1_000, now), false);
  assert.equal(await store.renewActivityTaskLease(leased.taskToken, key, 8, 1_000, now), false);
  assert.equal(await store.renewActivityTaskLease('unknown-token', key, 7, 1_000, now), false);
  assert.equal(leaseUntil(), BigInt(renewedLeaseUntil), 'rejected heartbeats leave the lease alone');
  await assert.rejects(store.renewActivityTaskLease('', key, 7, 1_000), TypeError);
  await assert.rejects(store.renewActivityTaskLease(leased.taskToken, key, 0, 1_000), TypeError);
  await assert.rejects(store.renewActivityTaskLease(leased.taskToken, key, 7, -1), TypeError);

  await store.releaseTask(snapshot.id, leased.taskToken);
  assert.equal(await store.renewActivityTaskLease(leased.taskToken, key, 7, 1_000, now), false, 'a released task has no lease');
});

test('task start lookups return the leased task and snapshot only for the current token, revision and live lease', async t => {
  const { store } = await openStore(t);
  const namespaceId = randomUUID();
  const { snapshot, leased } = await addAndLease(store, namespaceId, 'starts', 2, { attempt: 2, scheduledEventId: 11 });
  const info = await store.getTaskStartInfo(snapshot.id);
  assert.deepEqual(info, {
    id: snapshot.id, namespaceId, workflowId: snapshot.workflowId, runId: snapshot.runId, kind: 'activity',
    taskQueue: 'starts', scheduledEventId: 11, availableAt: snapshot.availableAt, attempt: 3,
  });
  assert.equal(await store.getTaskStartInfo(''), undefined);
  assert.equal(await store.getTaskStartInfo('missing'), undefined);

  const start = await store.getLeasedTaskSnapshotForStart(snapshot.id, leased.taskToken, 1);
  assert.equal(start?.task.taskToken, leased.taskToken);
  assert.equal(start?.task.leaseUntil, leased.leaseUntil);
  assert.deepEqual(start?.snapshot, {
    ...snapshot, historyShardId: start?.snapshot.historyShardId, state: 'leased', attempt: 3, taskToken: leased.taskToken,
    leaseOwner: 'worker-a', leaseUntil: leased.leaseUntil, versioningRevisionNumber: 0,
  });
  assert.equal((await store.getLeasedTaskForStart(snapshot.id, leased.taskToken, 1))?.id, snapshot.id);
  assert.equal((await store.getLeasedTaskSnapshotForStartByToken(leased.taskToken))?.task.id, snapshot.id);

  assert.equal(await store.getLeasedTaskForStart(snapshot.id, 'wrong-token', 1), undefined);
  assert.equal(await store.getLeasedTaskForStart(snapshot.id, leased.taskToken, 2), undefined, 'a different History revision');
  assert.equal(await store.getLeasedTaskForStart(snapshot.id, leased.taskToken, 1, leased.leaseUntil), undefined,
    'an expired lease cannot start');
  assert.equal(await store.getLeasedTaskForStart(snapshot.id, leased.taskToken, 0), undefined);
  assert.equal(await store.getLeasedTaskSnapshotForStartByToken(''), undefined);
  assert.equal(await store.getLeasedTaskSnapshotForStartByToken('unknown'), undefined);

  await store.applySnapshot({ ...snapshot, revision: 2, state: 'deleted' });
  assert.equal(await store.getLeasedTaskForStart(snapshot.id, leased.taskToken, 1), undefined, 'a deleted task cannot start');
  assert.equal(await store.getTaskStartInfo(snapshot.id), undefined);
});

test('workflow task snapshots are listed per run in event order and exclude removed tasks', async t => {
  const { store } = await openStore(t);
  const namespaceId = randomUUID();
  const key = { namespaceId, workflowId: 'listed-workflow', runId: 'run-1' };
  const make = (id: string, overrides: Partial<MatchingTaskSnapshot>) =>
    matchingTaskSnapshot(namespaceId, 'per-run', { id, workflowId: key.workflowId, runId: key.runId, ...overrides });
  const late = make('task-late', { scheduledEventId: 20 });
  const workflowTask = make('task-wf', { scheduledEventId: 9, kind: 'workflow' });
  const early = make('task-early', { scheduledEventId: 9 });
  const removed = make('task-removed', { scheduledEventId: 1 });
  for (const snapshot of [late, workflowTask, early, removed]) await store.applySnapshot(snapshot);
  await store.applySnapshot(matchingTaskSnapshot(namespaceId, 'per-run', { id: 'other-run', workflowId: key.workflowId, runId: 'run-2' }));
  await store.applySnapshot({ ...removed, revision: 2, state: 'completed' });

  const listed = await store.listWorkflowTaskSnapshots(key);
  assert.deepEqual(listed.map(snapshot => snapshot.id), ['task-early', 'task-wf', 'task-late'],
    'ordered by scheduled event ID, then kind');
  assert.deepEqual(listed[0], { ...early, historyShardId: listed[0]!.historyShardId, versioningRevisionNumber: 0 });
  assert.deepEqual(await store.listWorkflowTaskSnapshots({ ...key, runId: 'run-3' }), []);
});

test('queued counts, backlog statistics and backlog candidates follow queued and lease-expired tasks', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  const now = Date.now();
  const queued = matchingTaskSnapshot(namespaceId, 'stats', { id: matchingTaskIdInPartition('stats-q', 0), createdAt: now - 3_000 });
  const urgent = matchingTaskSnapshot(namespaceId, 'stats', {
    id: matchingTaskIdInPartition('stats-u', 3), priorityKey: 1, createdAt: now - 8_000,
  });
  const future = matchingTaskSnapshot(namespaceId, 'stats', {
    id: matchingTaskIdInPartition('stats-f', 1), createdAt: now - 1_000, availableAt: now + 60_000,
  });
  for (const snapshot of [queued, urgent, future]) await store.applySnapshot(snapshot);
  await store.applySnapshot(matchingTaskSnapshot(namespaceId, 'stats', { id: 'stats-wf', kind: 'workflow' }));

  assert.equal(await store.countQueuedTasks(namespaceId, 'stats', 'activity'), 3, 'future tasks are queued too');
  assert.equal(await store.countQueuedTasks(namespaceId, 'stats', 'workflow'), 1);
  assert.equal(await store.countQueuedTasks(namespaceId, 'stats', 'bogus' as 'activity'), 0);
  assert.deepEqual(await store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [ACTIVITY], now), {
    1: { approximateBacklogCount: 1, approximateBacklogAgeMs: 8_000 },
    3: { approximateBacklogCount: 1, approximateBacklogAgeMs: 3_000 },
  });
  assert.deepEqual(await store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [ACTIVITY], now, 3), {
    1: { approximateBacklogCount: 1, approximateBacklogAgeMs: 8_000 },
  });
  assert.deepEqual(await store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [], now), {});
  await assert.rejects(store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [ACTIVITY], now,
    matchingTaskQueuePartitionCount), RangeError);
  await assert.rejects(store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [ACTIVITY], -1), RangeError);
  assert.ok(fake.aggregateQueries.some(query => /MIN\(created_at\)/.test(query)), 'the oldest task comes from MIN(created_at)');

  const candidates = await store.listTaskQueueBacklogCandidates(namespaceId, 'stats', ['activity'], now);
  assert.deepEqual(candidates.map(candidate => [candidate.task.id, candidate.createdAt]).sort(),
    [[queued.id, now - 3_000], [urgent.id, now - 8_000]].sort());
  assert.deepEqual(await store.listTaskQueueBacklogCandidates(namespaceId, 'stats', [], now), []);

  await store.getTaskQueuePartitionOwners(namespaceId, 'stats', ACTIVITY);
  const leased = await store.leaseTask(lease(namespaceId, 'stats', 3, { leaseMs: 10_000 }));
  assert.equal(leased?.id, urgent.id);
  assert.equal(await store.countQueuedTasks(namespaceId, 'stats', 'activity'), 2, 'a leased task is not queued');
  assert.deepEqual(await store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [ACTIVITY], now + 1), {
    3: { approximateBacklogCount: 1, approximateBacklogAgeMs: 3_001 },
  });
  const expiredAt = leased!.leaseUntil + 1;
  assert.deepEqual(await store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [ACTIVITY], expiredAt), {
    1: { approximateBacklogCount: 1, approximateBacklogAgeMs: expiredAt - (now - 8_000) },
    3: { approximateBacklogCount: 1, approximateBacklogAgeMs: expiredAt - (now - 3_000) },
  }, 'an expired lease is backlog again');
  assert.deepEqual((await store.listTaskQueueBacklogCandidates(namespaceId, 'stats', ['activity'], expiredAt))
    .map(candidate => candidate.task.id).sort(), [queued.id, urgent.id].sort());
  const later = now + 60_000;
  assert.deepEqual(await store.getTaskQueueBacklogStatsByPriority(namespaceId, 'stats', [ACTIVITY], later), {
    1: { approximateBacklogCount: 1, approximateBacklogAgeMs: later - (now - 8_000) },
    3: { approximateBacklogCount: 2, approximateBacklogAgeMs: later - (now - 3_000) },
  }, 'the future task joins the backlog once available');
  assert.deepEqual((await store.listTaskQueueBacklogCandidates(namespaceId, 'stats', ['activity'], later))
    .map(candidate => candidate.task.id).sort(), [queued.id, urgent.id, future.id].sort());

  const metricTask = await store.getTaskForQueueMetrics(urgent.id, now);
  assert.equal(metricTask?.taskToken, leased!.taskToken);
  assert.equal(metricTask?.leaseUntil, leased!.leaseUntil);
  assert.equal((await store.getTaskForQueueMetrics(queued.id, now))?.taskToken, 'queue-stats');
  assert.equal(await store.getTaskForQueueMetrics('missing', now), undefined);
  assert.equal(await store.getTaskForQueueMetrics(queued.id, -1), undefined);
});

test('task queue add and dispatch rates are read from the metric event log', async t => {
  const { store } = await openStore(t);
  const namespaceId = randomUUID();
  await addAndLease(store, namespaceId, 'rates', 0);
  await store.applySnapshot(matchingTaskSnapshot(namespaceId, 'rates', { id: matchingTaskIdInPartition('rates-q', 0) }));
  const now = Date.now();
  assert.deepEqual(await store.getTaskQueueMetricRates(namespaceId, 'rates', [ACTIVITY], now, 30_000), {
    3: { tasksAddRate: 2 / 30, tasksDispatchRate: 1 / 30 },
  });
});

test('task queue metric events list each add and dispatch', async t => {
  const { store } = await openStore(t);
  const namespaceId = randomUUID();
  const { snapshot } = await addAndLease(store, namespaceId, 'events', 0);
  const events = await store.listTaskQueueMetricEvents(namespaceId, 'events', [ACTIVITY], Date.now(), 30_000);
  assert.deepEqual(events.map(event => `${event.eventType}:${event.taskId}`).sort(), [`add:${snapshot.id}`, `dispatch:${snapshot.id}`]);
});

test('metric readers validate their time window and return nothing for no queue types', async t => {
  const { store } = await openStore(t);
  assert.deepEqual(await store.getTaskQueueMetricRates('ns', 'q', [], Date.now(), 30_000), {});
  assert.deepEqual(await store.listTaskQueueMetricEvents('ns', 'q', [], Date.now(), 30_000), []);
  await assert.rejects(store.getTaskQueueMetricRates('ns', 'q', [ACTIVITY], -1, 30_000), RangeError);
  await assert.rejects(store.listTaskQueueMetricEvents('ns', 'q', [ACTIVITY], 1.5, 30_000), RangeError);
  await assert.rejects(store.listTaskQueueBacklogCandidates('ns', 'q', ['activity'], -1), RangeError);
});

test('change versions are durable and shared by every host on the cluster', async t => {
  const fake = await createAggregatingFakeCassandra();
  const { store: first } = await openStore(t, 'host-a', fake);
  const { store: second } = await openStore(t, 'host-b', fake);
  const namespaceId = randomUUID();
  assert.equal(await second.getTaskQueueChangeVersion(namespaceId, 'shared'), 0);
  await first.publishTaskQueueChange(namespaceId, 'shared');
  await first.publishTaskQueueChange(namespaceId, 'shared');
  assert.equal(await second.getTaskQueueChangeVersion(namespaceId, 'shared'), 2);
  assert.deepEqual(fake.dump('ts_matching_task_queue_change_versions')
    .filter(row => row.namespace_id === namespaceId).map(row => row.version), [2n]);

  const started = Date.now();
  const waiting = second.waitForTaskQueueChange(namespaceId, 'shared', 2, 5_000);
  await first.updateTaskQueueUserData(namespaceId, 'shared', 0, 'eA==', 1, false);
  await waiting;
  assert.ok(Date.now() - started < 2_000, 'a remote change wakes the waiter through the durable version');
  assert.equal(await second.getTaskQueueChangeVersion(namespaceId, 'shared'), 3);

  const timedOut = Date.now();
  await second.waitForTaskQueueChange(namespaceId, 'shared', 3, 50);
  assert.ok(Date.now() - timedOut >= 45, 'without a change the wait lasts its timeout');
});

test('partition ownership is split between live hosts and leasing refuses partitions owned elsewhere', async t => {
  const fake = await createAggregatingFakeCassandra();
  const { store: first } = await openStore(t, 'host-a', fake);
  const { store: second } = await openStore(t, 'host-b', fake);
  const namespaceId = randomUUID();
  const owners = await first.getTaskQueuePartitionOwners(namespaceId, 'split', ACTIVITY);
  assert.deepEqual(await second.getTaskQueuePartitionOwners(namespaceId, 'split', ACTIVITY), owners, 'both hosts agree');
  assert.deepEqual(new Set(owners.map(owner => owner.hostId)), new Set(['host-a', 'host-b']), 'four partitions over two hosts');
  for (const owner of owners) {
    assert.equal(owner.address, `${owner.hostId}:7235`);
    assert.equal(owner.hostName, `name-${owner.hostId}`);
  }

  const foreign = owners.find(owner => owner.hostId === 'host-b')!.partitionId;
  const id = matchingTaskIdInPartition('split-task', foreign);
  await first.applySnapshot(matchingTaskSnapshot(namespaceId, 'split', { id }));
  assert.equal(await first.leaseTask(lease(namespaceId, 'split', foreign)), undefined, 'host-a does not own the partition');
  assert.equal((await second.leaseTask(lease(namespaceId, 'split', foreign)))?.id, id);

  // host-b leaves: its membership row goes, and its partitions move to host-a.
  await second.close();
  assert.deepEqual(fake.dump('ts_matching_service_hosts').map(row => row.host_id), ['host-a']);
  const reassigned = await first.getTaskQueuePartitionOwners(namespaceId, 'split', ACTIVITY);
  assert.deepEqual(reassigned.map(owner => owner.hostId), Array.from({ length: matchingTaskQueuePartitionCount }, () => 'host-a'));
  await assert.rejects(second.getTaskQueuePartitionOwners(namespaceId, 'split', ACTIVITY), /closed/);
});

test('health requires bootstrap and a live host lease; a reader shares data but holds no lease', async t => {
  const fake = await createAggregatingFakeCassandra();
  const { store } = await openStore(t, 'healthy-host', fake);
  await assert.rejects(store.healthCheck(), /not ready/);
  await store.completeBootstrap();
  await store.healthCheck();

  const { store: reader } = await openCassandraMatchingStore(t, { fake, reader: true });
  assert.equal(await reader.needsBootstrap(), false, 'the reader sees the shared bootstrap state');
  await store.updateTaskQueueUserData('ns', 'read-me', 0, 'cmVhZA==', 5, false);
  assert.deepEqual(await reader.getTaskQueueUserData('ns', 'read-me'),
    { namespaceId: 'ns', taskQueue: 'read-me', version: 1, dataBase64: 'cmVhZA==', updatedAt: 5 });
  assert.deepEqual(fake.dump('ts_matching_service_hosts').map(row => row.host_id), ['healthy-host'], 'the reader registers no host');
  await reader.close();
  assert.deepEqual(fake.dump('ts_matching_service_hosts').map(row => row.host_id), ['healthy-host'],
    'closing a reader leaves the writer lease alone');

  await fake.execute('UPDATE ts_matching_service_hosts SET lease_until = ? WHERE membership_partition = ? AND host_id = ?',
    [BigInt(Date.now() - 1), 0, 'healthy-host']);
  await assert.rejects(store.healthCheck(), /Cassandra Matching host ownership lease is not active/);
});

test('health reports a host whose membership row expired as an inactive lease', async t => {
  const fake = await createAggregatingFakeCassandra();
  const { store } = await openStore(t, 'expired-host', fake);
  await store.completeBootstrap();
  // Host rows are written with a TTL, so an unrenewed lease disappears rather than going stale.
  await fake.execute('DELETE FROM ts_matching_service_hosts WHERE membership_partition = ? AND host_id = ?', [0, 'expired-host']);
  await assert.rejects(store.healthCheck(), /Cassandra Matching host ownership lease is not active/);
});

test('opening a store with a different History shard count than the cluster is refused', async t => {
  const fake = await createAggregatingFakeCassandra();
  await openStore(t, 'shards-16', fake);
  await assert.rejects(openCassandraMatchingStore(t, { fake, hostId: 'shards-8', historyShardCount: 8 }),
    /shard configuration mismatch: database uses 16 History shards/);
});

test('a crash between the task row and its queue indexes is repaired when History re-sends the snapshot', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  const snapshot = matchingTaskSnapshot(namespaceId, 'repair', { id: matchingTaskIdInPartition('repair', 0) });
  crashOn(fake, /^INSERT INTO ts_matching_tasks_by_queue\(/);
  await assert.rejects(store.applySnapshot(snapshot), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.equal(rowsFor(fake, 'ts_matching_tasks_by_id', snapshot.id).length, 1, 'the task row committed');
  assert.deepEqual(rowsFor(fake, 'ts_matching_tasks_by_queue', snapshot.id), [], 'its queue index did not');
  assert.deepEqual(await store.listCandidates(namespaceId, 'repair', 'activity', 10, 0), [], 'so it cannot be polled yet');
  assert.equal(fake.dump('ts_matching_task_subqueues')[0]?.pending_pass_writes instanceof Set, true,
    'the pass reservation is still held');

  assert.deepEqual(await store.applySnapshot(snapshot), { changed: false, added: false });
  assert.deepEqual((await store.listCandidates(namespaceId, 'repair', 'activity', 10, 0)).map(task => task.id), [snapshot.id]);
  assert.equal(rowsFor(fake, 'ts_matching_tasks_by_queue', snapshot.id).length, 1);
  assert.equal(fake.dump('ts_matching_task_subqueues')[0]?.pending_pass_writes ?? null, null, 'the reservation is released');
});

test('FIFO index backfills existing tasks when a store starts with the new schema', async t => {
  const { store, fake } = await openStore(t, 'fifo-old-host');
  const namespaceId = randomUUID();
  const first = matchingTaskSnapshot(namespaceId, 'fifo-migration', {
    id: matchingTaskIdInPartition('fifo-migration-first', 0), fairnessKey: 'z',
  });
  const second = matchingTaskSnapshot(namespaceId, 'fifo-migration', {
    id: matchingTaskIdInPartition('fifo-migration-second', 0), fairnessKey: 'a',
  });
  await store.applySnapshot(first);
  await store.applySnapshot(second);
  for (const row of fake.dump('ts_matching_tasks_by_queue_fifo')) {
    await fake.execute(`DELETE FROM ts_matching_tasks_by_queue_fifo WHERE namespace_id = ? AND task_queue = ?
      AND task_queue_type = ? AND partition_id = ? AND priority_key = ? AND created_at = ? AND task_id = ?
      AND revision = ?`, [row.namespace_id, row.task_queue, row.task_queue_type, row.partition_id,
      row.priority_key, row.created_at, row.task_id, row.revision]);
  }
  await fake.execute('DELETE FROM ts_matching_schema_migrations WHERE migration_id = ?', ['matching-queue-fifo-index-v1']);
  assert.deepEqual(fake.dump('ts_matching_tasks_by_queue_fifo'), []);

  const restarted = await openCassandraMatchingStore(t, { fake, hostId: 'fifo-new-host' });
  assert.deepEqual(fake.dump('ts_matching_tasks_by_queue_fifo').map(row => row.task_id).sort(),
    [first.id, second.id].sort());
  const page = await restarted.store.listCandidatePage({
    namespaceId, taskQueue: 'fifo-migration', kind: 'activity', partitionId: 0, orderByFifo: true,
  });
  assert.equal(page.candidates.length, 2);
});

test('FIFO index writes and deletes recover after a partial failure', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  const snapshot = matchingTaskSnapshot(namespaceId, 'fifo-repair', { id: matchingTaskIdInPartition('fifo-repair', 0) });
  const query = { namespaceId, taskQueue: 'fifo-repair', kind: 'activity' as const, partitionId: 0, orderByFifo: true };
  crashOn(fake, /^INSERT INTO ts_matching_tasks_by_queue_fifo\(/);
  await assert.rejects(store.applySnapshot(snapshot), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.deepEqual((await store.listCandidatePage(query)).candidates, []);
  await store.applySnapshot(snapshot);
  assert.deepEqual((await store.listCandidatePage(query)).candidates.map(task => task.id), [snapshot.id]);

  crashOn(fake, /^DELETE FROM ts_matching_tasks_by_queue_fifo /);
  await assert.rejects(store.completeTask(snapshot.id), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.equal(rowsFor(fake, 'ts_matching_tasks_by_queue_fifo', snapshot.id).length, 1);
  assert.deepEqual((await store.listCandidatePage(query)).candidates, [], 'the tombstone hides the stale index entry');
  await store.completeTask(snapshot.id);
  assert.deepEqual(rowsFor(fake, 'ts_matching_tasks_by_queue_fifo', snapshot.id), []);
});

test('a crash after a completion tombstone leaves index rows that readers ignore and a later completion keeps', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  const survivor = matchingTaskSnapshot(namespaceId, 'tombstone', { id: matchingTaskIdInPartition('tomb-live', 0) });
  const done = matchingTaskSnapshot(namespaceId, 'tombstone', { id: matchingTaskIdInPartition('tomb-done', 0) });
  await store.applySnapshot(survivor);
  await store.applySnapshot(done);
  crashOn(fake, /^DELETE FROM ts_matching_tasks_by_queue /);
  await assert.rejects(store.completeTask(done.id), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.equal(rowsFor(fake, 'ts_matching_tasks_by_id', done.id)[0]?.deleted, true);
  assert.equal(rowsFor(fake, 'ts_matching_tasks_by_queue', done.id).length, 1, 'the queue index row was left behind');
  assert.deepEqual((await store.listCandidates(namespaceId, 'tombstone', 'activity', 10, 0)).map(task => task.id), [survivor.id]);
  assert.equal(await store.getQueueDepth(Date.now()), 1);
  assert.equal(await store.countQueuedTasks(namespaceId, 'tombstone', 'activity'), 1);
  await store.completeTask(done.id);
  assert.deepEqual(await store.applySnapshot({ ...done, revision: 1 }), { changed: false, added: false },
    'the tombstone still blocks a replay');
});

test('a crash after a lease commits leaves the task recoverable once its lease expires', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  const snapshot = matchingTaskSnapshot(namespaceId, 'lost-lease', { id: matchingTaskIdInPartition('lost', 2) });
  await store.applySnapshot(snapshot);
  await store.getTaskQueuePartitionOwners(namespaceId, 'lost-lease', ACTIVITY);
  crashOn(fake, /^INSERT INTO ts_matching_task_fairness_state_v2\(/);
  await assert.rejects(store.leaseTask(lease(namespaceId, 'lost-lease', 2)), /simulated crash/);
  fake.beforeExecute = undefined;
  const [row] = rowsFor(fake, 'ts_matching_tasks_by_id', snapshot.id);
  assert.equal(row?.state, 'leased', 'the lease committed but the caller never saw its token');
  assert.deepEqual(fake.dump('ts_matching_task_queue_locks'), [], 'the queue lock was released');
  assert.equal(await store.leaseTask(lease(namespaceId, 'lost-lease', 2)), undefined, 'the task is leased until expiry');

  // Time passes: the orphaned lease expires and the next poll requeues and leases the task.
  await fake.execute('UPDATE ts_matching_tasks_by_id SET lease_until = ? WHERE task_id = ?', [BigInt(Date.now() - 1), snapshot.id]);
  const recovered = await store.leaseTask(lease(namespaceId, 'lost-lease', 2, { owner: 'worker-b' }));
  assert.equal(recovered?.id, snapshot.id);
  assert.equal(recovered?.attempt, 3, 'both leases counted an attempt');
  assert.equal(await store.completeTaskByToken(recovered!.taskToken), true);
});

test('a crash after the outbox intent rolls the user data write forward on the next claim', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  await store.updateTaskQueueUserData(namespaceId, 'intent', 0, 'djE=', 1_000);
  crashOn(fake, /^UPDATE ts_matching_task_queue_user_data SET version/);
  await assert.rejects(store.updateTaskQueueUserData(namespaceId, 'intent', 1, 'djI=', 2_000), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.equal((await store.getTaskQueueUserData(namespaceId, 'intent'))?.version, 1, 'the data write did not happen');
  const [outbox] = fake.dump('ts_matching_task_queue_user_data_outbox');
  assert.deepEqual([outbox?.revision, outbox?.prepared, outbox?.user_data_version], [2n, false, 2n], 'an unprepared intent remains');
  assert.equal(await store.getTaskQueueUserDataReplicationOutboxDepth(10_000), 0, 'an unprepared intent is not pending');

  const claimed = await store.claimTaskQueueUserDataReplicationOutbox(10_000, 1_000, 10);
  assert.deepEqual(claimed, [{
    namespaceId, taskQueue: 'intent', revision: 2, version: 2, dataBase64: 'djI=', attempts: 0, leaseUntil: 11_000,
  }]);
  assert.deepEqual(await store.getTaskQueueUserData(namespaceId, 'intent'),
    { namespaceId, taskQueue: 'intent', version: 2, dataBase64: 'djI=', updatedAt: 2_000 }, 'the intent was applied');
  assert.deepEqual(await store.updateTaskQueueUserData(namespaceId, 'intent', 1, 'djI=', 2_000),
    { namespaceId, taskQueue: 'intent', version: 2, dataBase64: 'djI=', updatedAt: 2_000 }, 'the caller retry is idempotent');
  assert.equal(await store.completeTaskQueueUserDataReplicationOutbox(namespaceId, 'intent', 2, 11_000), true);
  assert.deepEqual(fake.dump('ts_matching_task_user_data_outbox_work'), [], 'no outbox work is left');
});

test('a crash before the outbox is marked prepared is settled by the next writer', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  crashOn(fake, /^UPDATE ts_matching_task_queue_user_data_outbox SET prepared = true/);
  await assert.rejects(store.updateTaskQueueUserData(namespaceId, 'prepare', 0, 'djE=', 1_000), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.equal((await store.getTaskQueueUserData(namespaceId, 'prepare'))?.version, 1, 'the data committed');
  assert.equal(fake.dump('ts_matching_task_queue_user_data_outbox')[0]?.prepared, false);

  assert.deepEqual(await store.updateTaskQueueUserData(namespaceId, 'prepare', 1, 'djI=', 2_000),
    { namespaceId, taskQueue: 'prepare', version: 2, dataBase64: 'djI=', updatedAt: 2_000 });
  const [outbox] = fake.dump('ts_matching_task_queue_user_data_outbox');
  assert.deepEqual([outbox?.revision, outbox?.prepared, outbox?.user_data_version], [2n, true, 2n]);
  assert.deepEqual((await store.claimTaskQueueUserDataReplicationOutbox(10_000, 1_000, 10)).map(record => record.version), [2]);
});

test('an outbox intent superseded by a newer user data version is cancelled instead of applied', async t => {
  const { store, fake } = await openStore(t);
  const namespaceId = randomUUID();
  await store.updateTaskQueueUserData(namespaceId, 'superseded', 0, 'djE=', 1_000);
  crashOn(fake, /^UPDATE ts_matching_task_queue_user_data SET version/);
  await assert.rejects(store.updateTaskQueueUserData(namespaceId, 'superseded', 1, 'b2xk', 2_000), /simulated crash/);
  fake.beforeExecute = undefined;
  // A projection moves the user data to version 3 out of band, so the version-2 intent can no longer apply.
  await fake.execute(`UPDATE ts_matching_task_queue_user_data SET version = ?, data_base64 = ?, updated_at = ?
    WHERE namespace_id = ? AND task_queue = ?`, [3n, 'bmV3', 3_000n, namespaceId, 'superseded']);
  assert.deepEqual(await store.claimTaskQueueUserDataReplicationOutbox(10_000, 1_000, 10), []);
  const [outbox] = fake.dump('ts_matching_task_queue_user_data_outbox');
  assert.deepEqual([outbox?.sent_revision, outbox?.prepared, outbox?.last_error],
    [2n, true, 'Superseded before task queue user data was applied']);
  assert.equal((await store.getTaskQueueUserData(namespaceId, 'superseded'))?.dataBase64, 'bmV3');
});

test('workflow task kinds use their own queue type and a closed store rejects calls', async t => {
  const { store } = await openStore(t);
  const namespaceId = randomUUID();
  const workflowTask = matchingTaskSnapshot(namespaceId, 'kinds', { id: matchingTaskIdInPartition('kinds-wf', 0), kind: 'workflow' });
  await store.applySnapshot(workflowTask);
  await store.getTaskQueuePartitionOwners(namespaceId, 'kinds', WORKFLOW);
  assert.equal(await store.leaseTask(lease(namespaceId, 'kinds', 0)), undefined, 'activity polls do not see workflow tasks');
  const leased = await store.leaseTask(lease(namespaceId, 'kinds', 0, { kind: 'workflow', taskQueueType: WORKFLOW }));
  assert.equal(leased?.id, workflowTask.id);
  await store.close();
  await store.close();
  await assert.rejects(store.getQueueDepth(Date.now()), /closed/);
  await assert.rejects(store.applySnapshot(workflowTask), /closed/);
});
