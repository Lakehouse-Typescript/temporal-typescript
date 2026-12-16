/**
 * Worker Versioning persistence contract: Build ID compatibility sets, versioning rules with their
 * conflict version, Build ID pollers, task-queue lookups by Build ID, and the projection outbox that
 * ships every change to Matching. The same assertions run on SQLite, PostgreSQL, MySQL (the
 * relational History store) and the Cassandra Worker Versioning store on the Cassandra fake.
 * Cassandra-only tests race its compare-and-set loops and crash it between the row write and the
 * outbox work-index write.
 */
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import type { WorkerBuildIdPollerRecord, WorkerVersioningProjectionOutboxRecord } from '../src/domain.js';
import { CassandraWorkerVersioningStore } from '../src/persistence/cassandra-worker-versioning.js';
import type { NativeAsyncEventStore, WorkerVersioningRulesRecord } from '../src/persistence/store.js';
import {
  createContractNamespace,
  crashOnce,
  openStoreContractTarget,
  storeContractBackends,
  storeContractSuiteOptions,
  storeContractTest,
  type StoreContractTarget,
} from './support/worker-store-backends.js';

type WorkerVersioningContract = Pick<NativeAsyncEventStore,
  | 'getWorkerBuildIdCompatibility'
  | 'setWorkerBuildIdCompatibility'
  | 'mutateWorkerBuildIdCompatibility'
  | 'getWorkerVersioningRules'
  | 'updateWorkerVersioningRules'
  | 'observeWorkerBuildIdPoller'
  | 'listWorkerBuildIdPollers'
  | 'listWorkerBuildIdVersioningTaskQueues'
  | 'listWorkerBuildIdTaskQueues'
  | 'claimWorkerVersioningProjectionOutbox'
  | 'completeWorkerVersioningProjectionOutbox'
  | 'retryWorkerVersioningProjectionOutbox'
>;

function versioningStore(target: StoreContractTarget): WorkerVersioningContract {
  return target.history ?? new CassandraWorkerVersioningStore(target.fake.connection);
}

function rules(
  namespaceId: string,
  taskQueue: string,
  conflictVersion: number,
  overrides: Partial<WorkerVersioningRulesRecord> = {},
): WorkerVersioningRulesRecord {
  return {
    namespaceId,
    taskQueue,
    assignmentRules: [{ rule: { targetBuildId: `assign-${conflictVersion}` }, createTime: { seconds: conflictVersion } }],
    compatibleRedirectRules: [],
    conflictVersion,
    updatedAt: 1_000 * conflictVersion,
    ...overrides,
  };
}

function buildIdPoller(
  namespaceId: string,
  taskQueue: string,
  buildId: string,
  taskQueueType: number,
  workerInstanceKey: string,
  lastPollTime: number,
): WorkerBuildIdPollerRecord {
  return { namespaceId, taskQueue, buildId, taskQueueType, identity: `identity-${workerInstanceKey}`, workerInstanceKey, lastPollTime };
}

function pollerKeys(pollers: readonly WorkerBuildIdPollerRecord[]): string[] {
  return pollers.map(item => `${item.taskQueue}/${item.buildId}/${item.taskQueueType}/${item.workerInstanceKey}@${item.lastPollTime}`);
}

/** Claimed outbox items with their payload decoded, sorted by task queue (claim order is backend-specific). */
function decodedItems(items: readonly WorkerVersioningProjectionOutboxRecord[]): Array<Record<string, unknown>> {
  return items.map(item => ({
    taskQueue: item.taskQueue,
    namespaceId: item.namespaceId,
    revision: item.revision,
    attempts: item.attempts,
    payload: JSON.parse(item.payloadJson) as unknown,
  })).sort((left, right) => String(left.taskQueue).localeCompare(String(right.taskQueue)));
}

for (const backend of storeContractBackends) {
  describe(`worker versioning store contract on ${backend}`, storeContractSuiteOptions(backend), () => {
    const test = storeContractTest(backend);
    test('Build ID compatibility sets round-trip and a mutation starts from the stored sets', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = versioningStore(target);
      const namespaceId = await createContractNamespace(target);
      assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-1'), []);

      await store.setWorkerBuildIdCompatibility(namespaceId, 'queue-1', [['build-1'], ['build-2', 'build-3']], 1_000);
      assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-1'), [['build-1'], ['build-2', 'build-3']]);
      let seen: string[][] = [];
      const mutated = await store.mutateWorkerBuildIdCompatibility(namespaceId, 'queue-1', sets => {
        seen = sets.map(set => [...set]);
        sets[0]!.push('build-1a');
        return [...sets, ['build-4']];
      }, 2_000);
      assert.deepEqual(seen, [['build-1'], ['build-2', 'build-3']]);
      assert.deepEqual(mutated, [['build-1', 'build-1a'], ['build-2', 'build-3'], ['build-4']]);
      assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-1'), mutated);
      assert.equal((await store.getWorkerVersioningRules(namespaceId, 'queue-1')).workerBuildIdCompatibilityUpdatedAt, 2_000);
      assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-2'), []);

      await store.setWorkerBuildIdCompatibility(namespaceId, 'queue-1', [], 3_000);
      assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-1'), []);
    });

    test('versioning rules change only against the expected conflict version', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = versioningStore(target);
      const namespaceId = await createContractNamespace(target);
      assert.deepEqual(await store.getWorkerVersioningRules(namespaceId, 'queue-1'), {
        namespaceId, taskQueue: 'queue-1', assignmentRules: [], compatibleRedirectRules: [],
        conflictVersion: 0, updatedAt: 0, workerBuildIdCompatibilityUpdatedAt: 0,
      });

      const first = rules(namespaceId, 'queue-1', 1);
      assert.equal(await store.updateWorkerVersioningRules(first, 1), false, 'no rules exist at conflict version 1');
      assert.equal(await store.updateWorkerVersioningRules(first, 0), true);
      assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-1', 7), 0), false,
        'a writer that read the empty rules loses');
      assert.deepEqual(await store.getWorkerVersioningRules(namespaceId, 'queue-1'),
        { ...first, workerBuildIdCompatibilityUpdatedAt: 0 });

      const second = rules(namespaceId, 'queue-1', 2, {
        assignmentRules: [],
        compatibleRedirectRules: [{ rule: { sourceBuildId: 'build-1', targetBuildId: 'build-2' } }],
      });
      assert.equal(await store.updateWorkerVersioningRules(second, 1), true);
      assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-1', 3), 1), false);
      await store.setWorkerBuildIdCompatibility(namespaceId, 'queue-1', [['build-9']], 5_000);
      assert.deepEqual(await store.getWorkerVersioningRules(namespaceId, 'queue-1'),
        { ...second, workerBuildIdCompatibilityUpdatedAt: 5_000 }, 'compatibility changes leave the rules alone');
      assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-1'), [['build-9']]);
      assert.equal((await store.getWorkerVersioningRules(namespaceId, 'queue-2')).conflictVersion, 0);
    });

    test('Build ID pollers are refreshed in place and filtered by task queue and Build ID', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = versioningStore(target);
      const namespaceId = await createContractNamespace(target);
      const otherNamespaceId = await createContractNamespace(target);
      for (const record of [
        buildIdPoller(namespaceId, 'queue-1', 'build-1', 1, 'worker-1', 10),
        buildIdPoller(namespaceId, 'queue-1', 'build-2', 1, 'worker-2', 20),
        buildIdPoller(namespaceId, 'queue-2', 'build-1', 2, 'worker-1', 30),
        buildIdPoller(namespaceId, 'queue-2', 'build-1', 1, 'worker-3', 40),
        buildIdPoller(otherNamespaceId, 'queue-1', 'build-1', 1, 'worker-1', 50),
        { ...buildIdPoller(namespaceId, 'queue-1', 'build-1', 1, 'worker-1', 60), identity: 'renamed' },
      ]) await store.observeWorkerBuildIdPoller(record);

      const all = await store.listWorkerBuildIdPollers(namespaceId);
      assert.deepEqual(pollerKeys(all), [
        'queue-1/build-1/1/worker-1@60',
        'queue-1/build-2/1/worker-2@20',
        'queue-2/build-1/1/worker-3@40',
        'queue-2/build-1/2/worker-1@30',
      ], 'ordered by task queue, Build ID, task queue type and worker');
      assert.equal(all[0]!.identity, 'renamed');
      assert.deepEqual(pollerKeys(await store.listWorkerBuildIdPollers(namespaceId, 'queue-1')),
        ['queue-1/build-1/1/worker-1@60', 'queue-1/build-2/1/worker-2@20']);
      assert.deepEqual(pollerKeys(await store.listWorkerBuildIdPollers(namespaceId, undefined, 'build-1')),
        ['queue-1/build-1/1/worker-1@60', 'queue-2/build-1/1/worker-3@40', 'queue-2/build-1/2/worker-1@30']);
      assert.deepEqual(pollerKeys(await store.listWorkerBuildIdPollers(namespaceId, 'queue-2', 'build-1')),
        ['queue-2/build-1/1/worker-3@40', 'queue-2/build-1/2/worker-1@30']);
      assert.deepEqual(await store.listWorkerBuildIdPollers(namespaceId, 'queue-2', 'build-2'), []);
      assert.deepEqual(pollerKeys(await store.listWorkerBuildIdPollers(otherNamespaceId)), ['queue-1/build-1/1/worker-1@50']);
    });

    test('task queues are found by Build ID through pollers, compatibility sets and rules', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = versioningStore(target);
      const namespaceId = await createContractNamespace(target);
      await store.setWorkerBuildIdCompatibility(namespaceId, 'queue-compat', [['build-0', 'build-1']], 1_000);
      assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-assign', 1, {
        assignmentRules: [{ rule: { targetBuildId: 'build-1' } }],
      }), 0), true);
      assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-redirect', 1, {
        assignmentRules: [],
        compatibleRedirectRules: [{ rule: { sourceBuildId: 'build-1', targetBuildId: 'build-2' } }],
      }), 0), true);
      assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-other', 1, {
        assignmentRules: [{ rule: { targetBuildId: 'build-9' } }],
      }), 0), true);
      await store.observeWorkerBuildIdPoller(buildIdPoller(namespaceId, 'queue-poll', 'build-1', 1, 'worker-1', 10));
      await store.observeWorkerBuildIdPoller(buildIdPoller(namespaceId, 'queue-compat', 'build-1', 1, 'worker-1', 10));

      assert.deepEqual(await store.listWorkerBuildIdVersioningTaskQueues(namespaceId, 'build-1'),
        ['queue-assign', 'queue-compat', 'queue-redirect']);
      assert.deepEqual(await store.listWorkerBuildIdTaskQueues(namespaceId, 'build-1'),
        ['queue-assign', 'queue-compat', 'queue-poll', 'queue-redirect']);
      assert.deepEqual(await store.listWorkerBuildIdVersioningTaskQueues(namespaceId, 'build-2'), ['queue-redirect']);
      assert.deepEqual(await store.listWorkerBuildIdTaskQueues(namespaceId, 'build-9'), ['queue-other']);
      assert.deepEqual(await store.listWorkerBuildIdTaskQueues(namespaceId, 'build-unknown'), []);
    });

    test('task queues found by Build ID are ordered the same way on every backend', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = versioningStore(target);
      const namespaceId = await createContractNamespace(target);
      for (const taskQueue of ['b-queue', 'B-queue', 'a-queue']) {
        await store.observeWorkerBuildIdPoller(buildIdPoller(namespaceId, taskQueue, 'build-1', 1, 'worker-1', 10));
      }
      assert.deepEqual(await store.listWorkerBuildIdTaskQueues(namespaceId, 'build-1'), ['B-queue', 'a-queue', 'b-queue']);
    });

    test('every change is queued for projection and is claimed, retried and completed by revision', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = versioningStore(target);
      const namespaceId = await createContractNamespace(target);
      const now = Date.now() + 60_000;
      await store.setWorkerBuildIdCompatibility(namespaceId, 'queue-1', [['build-1']], 1_000);
      const firstRules = rules(namespaceId, 'queue-1', 1);
      assert.equal(await store.updateWorkerVersioningRules(firstRules, 0), true);
      await store.setWorkerBuildIdCompatibility(namespaceId, 'queue-2', [['build-2']], 3_000);

      const claimed = await store.claimWorkerVersioningProjectionOutbox(now, 30_000, 10);
      assert.deepEqual(decodedItems(claimed), [
        {
          taskQueue: 'queue-1', namespaceId, revision: 2, attempts: 0,
          payload: {
            workerBuildIdCompatibility: [['build-1']], workerBuildIdCompatibilityUpdatedAt: 1_000,
            assignmentRules: firstRules.assignmentRules, compatibleRedirectRules: [], conflictVersion: 1, updatedAt: 1_000,
          },
        },
        {
          taskQueue: 'queue-2', namespaceId, revision: 1, attempts: 0,
          payload: {
            workerBuildIdCompatibility: [['build-2']], workerBuildIdCompatibilityUpdatedAt: 3_000,
            assignmentRules: [], compatibleRedirectRules: [], conflictVersion: 0, updatedAt: 0,
          },
        },
      ], 'one item per task queue carrying the latest revision');
      assert.deepEqual(await store.claimWorkerVersioningProjectionOutbox(now, 30_000, 10), [], 'claimed items are leased');

      assert.equal(await store.completeWorkerVersioningProjectionOutbox(
        namespaceId, 'queue-1', 3, claimed.find(item => item.taskQueue === 'queue-1')!.leaseUntil), false,
        'a revision that was never produced cannot be completed');
      assert.equal(await store.completeWorkerVersioningProjectionOutbox(
        namespaceId, 'queue-1', 2, claimed.find(item => item.taskQueue === 'queue-1')!.leaseUntil), true);
      assert.equal(await store.retryWorkerVersioningProjectionOutbox(
        namespaceId, 'queue-2', 7, claimed.find(item => item.taskQueue === 'queue-2')!.leaseUntil,
        now + 5_000, 'boom'), false,
        'a retry for another revision is ignored');
      assert.equal(await store.retryWorkerVersioningProjectionOutbox(
        namespaceId, 'queue-2', 1, claimed.find(item => item.taskQueue === 'queue-2')!.leaseUntil,
        now + 5_000, 'boom'), true);
      assert.deepEqual(await store.claimWorkerVersioningProjectionOutbox(now + 1_000, 30_000, 10), [],
        'a retried item waits for its retry time; a completed item is not claimed again');
      const retried = await store.claimWorkerVersioningProjectionOutbox(now + 5_000, 30_000, 10);
      assert.deepEqual(decodedItems(retried).map(item => [item.taskQueue, item.revision, item.attempts]), [['queue-2', 1, 1]]);

      await store.mutateWorkerBuildIdCompatibility(namespaceId, 'queue-1', sets => [...sets, ['build-3']], 4_000);
      const next = await store.claimWorkerVersioningProjectionOutbox(now + 6_000, 30_000, 10);
      assert.deepEqual(decodedItems(next).map(item => [item.taskQueue, item.revision, item.attempts]), [['queue-1', 3, 0]],
        'a change after completion queues the next revision');
      assert.deepEqual((JSON.parse(next[0]!.payloadJson) as Record<string, unknown>).workerBuildIdCompatibility,
        [['build-1'], ['build-3']]);

      assert.equal(await store.completeWorkerVersioningProjectionOutbox(namespaceId, 'queue-1', 3, next[0]!.leaseUntil), true);
      assert.equal(await store.completeWorkerVersioningProjectionOutbox(namespaceId, 'queue-2', 1, retried[0]!.leaseUntil), true);
      assert.equal(await store.completeWorkerVersioningProjectionOutbox(namespaceId, 'queue-missing', 1, 0), false);
      assert.deepEqual(await store.claimWorkerVersioningProjectionOutbox(now + 100_000, 30_000, 10), []);
    });

    test('the projection claim honours its limit and hands out the rest on the next claim', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = versioningStore(target);
      const namespaceId = await createContractNamespace(target);
      const now = Date.now() + 60_000;
      for (const taskQueue of ['queue-a', 'queue-b', 'queue-c']) {
        await store.setWorkerBuildIdCompatibility(namespaceId, taskQueue, [[`build-${taskQueue}`]], 1_000);
      }
      const first = await store.claimWorkerVersioningProjectionOutbox(now, 30_000, 2);
      assert.equal(first.length, 2);
      const second = await store.claimWorkerVersioningProjectionOutbox(now, 30_000, 2);
      assert.equal(second.length, 1);
      assert.deepEqual([...first, ...second].map(item => item.taskQueue).sort(), ['queue-a', 'queue-b', 'queue-c'],
        'every queue is handed out exactly once');
      assert.deepEqual(decodedItems(await store.claimWorkerVersioningProjectionOutbox(now + 30_000, 30_000, 10))
        .map(item => item.taskQueue), ['queue-a', 'queue-b', 'queue-c'], 'expired leases are claimable again');
    });
  });
}

describe('Cassandra worker versioning under races and interrupted writes', () => {
  test('a compatibility mutation that loses its compare-and-set is re-applied to the winner\'s sets', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerVersioningStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    await store.setWorkerBuildIdCompatibility(namespaceId, 'queue-1', [['build-1']], 1_000);

    let raced = false;
    fake.beforeExecute = async query => {
      if (raced || !/^UPDATE ts_worker_versioning_by_queue SET\s+sets_json/.test(query.trim())) return;
      raced = true;
      await store.mutateWorkerBuildIdCompatibility(namespaceId, 'queue-1', sets => [...sets, ['build-concurrent']], 2_000);
    };
    let calls = 0;
    const result = await store.mutateWorkerBuildIdCompatibility(namespaceId, 'queue-1', sets => {
      calls++;
      return [...sets, ['build-mine']];
    }, 3_000);
    fake.beforeExecute = undefined;
    assert.equal(raced, true);
    assert.equal(calls, 2, 'the mutation was re-run on the latest sets');
    assert.deepEqual(result, [['build-1'], ['build-concurrent'], ['build-mine']]);
    assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-1'), result);
    assert.deepEqual(fake.dump('ts_worker_versioning_by_queue').map(row => row.revision), [3n]);
  });

  test('a rules update that loses its compare-and-set to a newer conflict version is rejected', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerVersioningStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-1', 1), 0), true);
    let raced = false;
    fake.beforeExecute = async query => {
      if (raced || !/^UPDATE ts_worker_versioning_by_queue SET\s+sets_json/.test(query.trim())) return;
      raced = true;
      assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-1', 2), 1), true);
    };
    assert.equal(await store.updateWorkerVersioningRules(rules(namespaceId, 'queue-1', 5), 1), false);
    fake.beforeExecute = undefined;
    assert.equal(raced, true);
    assert.equal((await store.getWorkerVersioningRules(namespaceId, 'queue-1')).conflictVersion, 2);
  });

  test('a change whose outbox index write crashed is recovered by initializeProjectionOutbox', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerVersioningStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    const now = Date.now() + 60_000;
    crashOnce(fake, /^INSERT INTO ts_worker_versioning_projection_work/);
    await assert.rejects(store.setWorkerBuildIdCompatibility(namespaceId, 'queue-1', [['build-1']], 1_000), /simulated crash/);
    assert.deepEqual(await store.getWorkerBuildIdCompatibility(namespaceId, 'queue-1'), [['build-1']],
      'the change itself committed');
    assert.deepEqual(await store.claimWorkerVersioningProjectionOutbox(now, 30_000, 10), [],
      'without its work index the change is not claimable');

    await store.initializeProjectionOutbox([namespaceId]);
    const claimed = await store.claimWorkerVersioningProjectionOutbox(now, 30_000, 10);
    assert.deepEqual(claimed.map(item => [item.taskQueue, item.revision]), [['queue-1', 1]]);
    assert.equal(await store.completeWorkerVersioningProjectionOutbox(namespaceId, 'queue-1', 1, claimed[0]!.leaseUntil), true);
    await store.initializeProjectionOutbox([namespaceId]);
    assert.deepEqual(await store.claimWorkerVersioningProjectionOutbox(now + 60_000, 30_000, 10), [],
      'a completed revision is not re-queued');
    assert.deepEqual(fake.dump('ts_worker_versioning_projection_work'), [], 'the claim scan removed the stale index rows');
  });
});
