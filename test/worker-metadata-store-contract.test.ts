/**
 * Worker metadata persistence contract: worker heartbeats, heartbeat groups, task queue pollers and
 * worker config layers, through the methods the History service calls. The same assertions run on
 * SQLite, PostgreSQL, MySQL (the relational History store) and the Cassandra Worker Metadata store
 * on the Cassandra fake; Cassandra-only tests inject crashes between its non-atomic writes.
 */
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import {
  workerHeartbeatGroupExpiryScanTime,
  type TaskQueuePollerRecord,
  type WorkerHeartbeatGroupRecord,
  type WorkerHeartbeatRecord,
} from '../src/domain.js';
import { CassandraWorkerMetadataStore } from '../src/persistence/cassandra-worker-metadata.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import {
  createContractNamespace,
  crashOnce,
  openStoreContractTarget,
  storeContractBackends,
  storeContractSuiteOptions,
  storeContractTest,
  type StoreContractTarget,
} from './support/worker-store-backends.js';

type WorkerMetadataContract = Pick<NativeAsyncEventStore,
  | 'recordWorkerHeartbeatIfAbsent'
  | 'updateWorkerHeartbeatIfCurrent'
  | 'getWorkerHeartbeat'
  | 'deleteWorkerHeartbeat'
  | 'deleteWorkerHeartbeatIfCurrent'
  | 'pruneExpiredWorkerHeartbeats'
  | 'listWorkerHeartbeats'
  | 'countWorkerHeartbeats'
  | 'recordWorkerHeartbeatGroupIfAbsent'
  | 'updateWorkerHeartbeatGroupIfCurrent'
  | 'getWorkerHeartbeatGroup'
  | 'listExpiredWorkerHeartbeatGroups'
  | 'observeTaskQueuePoller'
  | 'recordTaskQueuePollerTarget'
  | 'getTaskQueuePollerTargetSummary'
  | 'listTaskQueuePollers'
  | 'deleteTaskQueuePollers'
  | 'getWorkerConfig'
  | 'getWorkerConfigLayer'
  | 'setWorkerConfig'
>;

/** The Cassandra store splits `listWorkerHeartbeats(…, minimumHeartbeatTime)` into its own method. */
function cassandraContract(store: CassandraWorkerMetadataStore): WorkerMetadataContract {
  return {
    recordWorkerHeartbeatIfAbsent: heartbeat => store.recordWorkerHeartbeatIfAbsent(heartbeat),
    updateWorkerHeartbeatIfCurrent: (current, next) => store.updateWorkerHeartbeatIfCurrent(current, next),
    getWorkerHeartbeat: (namespaceId, key) => store.getWorkerHeartbeat(namespaceId, key),
    deleteWorkerHeartbeat: (namespaceId, key) => store.deleteWorkerHeartbeat(namespaceId, key),
    deleteWorkerHeartbeatIfCurrent: heartbeat => store.deleteWorkerHeartbeatIfCurrent(heartbeat),
    pruneExpiredWorkerHeartbeats: (namespaceId, cutoff, limit) => store.pruneExpiredWorkerHeartbeats(namespaceId, cutoff, limit),
    listWorkerHeartbeats: (namespaceId, pageSize, offset, minimumHeartbeatTime) => minimumHeartbeatTime === undefined
      ? store.listWorkerHeartbeats(namespaceId, pageSize, offset)
      : store.listWorkerHeartbeatsWithExpiry(namespaceId, pageSize, offset, minimumHeartbeatTime),
    countWorkerHeartbeats: namespaceId => store.countWorkerHeartbeats(namespaceId),
    recordWorkerHeartbeatGroupIfAbsent: group => store.recordWorkerHeartbeatGroupIfAbsent(group),
    updateWorkerHeartbeatGroupIfCurrent: (current, next) => store.updateWorkerHeartbeatGroupIfCurrent(current, next),
    getWorkerHeartbeatGroup: (namespaceId, key) => store.getWorkerHeartbeatGroup(namespaceId, key),
    listExpiredWorkerHeartbeatGroups: (now, limit) => store.listExpiredWorkerHeartbeatGroups(now, limit),
    observeTaskQueuePoller: poller => store.observeTaskQueuePoller(poller),
    recordTaskQueuePollerTarget: poller => store.recordTaskQueuePollerTarget(poller),
    getTaskQueuePollerTargetSummary: (namespaceId, taskQueue, type, since) =>
      store.getTaskQueuePollerTargetSummary(namespaceId, taskQueue, type, since),
    listTaskQueuePollers: (namespaceId, taskQueue, type, since) => store.listTaskQueuePollers(namespaceId, taskQueue, type, since),
    deleteTaskQueuePollers: (namespaceId, taskQueue, type, key, identity) =>
      store.deleteTaskQueuePollers(namespaceId, taskQueue, type, key, identity),
    getWorkerConfig: (namespaceId, resourceId, key) => store.getWorkerConfig(namespaceId, resourceId, key),
    getWorkerConfigLayer: (namespaceId, resourceId, key) => store.getWorkerConfigLayer(namespaceId, resourceId, key),
    setWorkerConfig: record => store.setWorkerConfig(record),
  };
}

function workerMetadataStore(target: StoreContractTarget): WorkerMetadataContract {
  return target.history ?? cassandraContract(new CassandraWorkerMetadataStore(target.fake.connection));
}

function bytes(text: string): Uint8Array {
  return new Uint8Array(Buffer.from(text));
}

function heartbeat(
  namespaceId: string,
  workerInstanceKey: string,
  heartbeatTime: number,
  overrides: Partial<WorkerHeartbeatRecord> = {},
): WorkerHeartbeatRecord {
  return {
    namespaceId,
    workerInstanceKey,
    workerGroupingKey: `group-of-${workerInstanceKey}`,
    heartbeatData: bytes(`${workerInstanceKey}@${heartbeatTime}`),
    heartbeatTime,
    ...overrides,
  };
}

function heartbeatKeys(records: readonly WorkerHeartbeatRecord[]): string[] {
  return records.map(record => `${record.workerInstanceKey}@${record.heartbeatTime}`);
}

function group(
  namespaceId: string,
  workerGroupingKey: string,
  revision: number,
  overrides: Partial<WorkerHeartbeatGroupRecord> = {},
): WorkerHeartbeatGroupRecord {
  const base: WorkerHeartbeatGroupRecord = {
    namespaceId,
    workerGroupingKey,
    runId: `run-of-${workerGroupingKey}`,
    revision,
    currentVersion: String(revision),
    lastAckToken: `ack-${revision}`,
    lastRequestDigest: `digest-${revision}`,
    heartbeatTime: 1_000 * revision,
    heartbeatTimeoutMs: 5_000,
    leaseExpiresAt: 10_000,
    expiryScanAt: null,
    state: 'active',
    activityTaskTokens: ['activity-token-a'],
    pendingExpiryRuns: [],
    ...overrides,
  };
  return { ...base, expiryScanAt: workerHeartbeatGroupExpiryScanTime(base) };
}

test('the earliest active or pending lease determines the next expiry scan', () => {
  const pendingExpiryRuns = [30_000, 0, 20_000].map(leaseExpiresAt => ({
    runId: String(leaseExpiresAt), heartbeatTimeoutMs: 5_000, leaseExpiresAt, activityTaskTokens: [],
  }));
  assert.equal(group('ns', 'key', 1, { pendingExpiryRuns }).expiryScanAt, 0);
  assert.equal(group('ns', 'key', 1, { pendingExpiryRuns: pendingExpiryRuns.slice(2) }).expiryScanAt, 10_000);
  assert.equal(group('ns', 'key', 1, { state: 'expired' }).expiryScanAt, null);
});

function groupKeys(groups: readonly WorkerHeartbeatGroupRecord[]): string[] {
  return groups.map(item => `${item.workerGroupingKey}#${item.revision}@${item.expiryScanAt}`);
}

for (const backend of storeContractBackends) {
  describe(`worker metadata store contract on ${backend}`, storeContractSuiteOptions(backend), () => {
    const test = storeContractTest(backend);
    test('a heartbeat is recorded once and updated or deleted only while its time and payload are current', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = workerMetadataStore(target);
      const namespaceId = await createContractNamespace(target);

      const first = heartbeat(namespaceId, 'worker-a', 1_000, { isSystemWorker: true });
      assert.equal(await store.recordWorkerHeartbeatIfAbsent(first), true);
      assert.equal(await store.recordWorkerHeartbeatIfAbsent(heartbeat(namespaceId, 'worker-a', 2_000)), false,
        'a second record for the same instance key is not applied');
      assert.deepEqual(await store.getWorkerHeartbeat(namespaceId, 'worker-a'), first);
      assert.equal(await store.getWorkerHeartbeat(namespaceId, 'worker-missing'), undefined);

      const second = heartbeat(namespaceId, 'worker-a', 2_000, { workerGroupingKey: 'moved-group' });
      assert.equal(await store.updateWorkerHeartbeatIfCurrent({ ...first, heartbeatTime: 999 }, second), false,
        'a stale heartbeat time loses the compare-and-set');
      assert.equal(await store.updateWorkerHeartbeatIfCurrent({ ...first, heartbeatData: bytes('other') }, second), false,
        'a stale payload loses the compare-and-set');
      assert.deepEqual(await store.getWorkerHeartbeat(namespaceId, 'worker-a'), first);
      assert.equal(await store.updateWorkerHeartbeatIfCurrent(first, second), true);
      assert.deepEqual(await store.getWorkerHeartbeat(namespaceId, 'worker-a'), second,
        'the update replaces the grouping key and clears the system-worker flag');
      await assert.rejects(store.updateWorkerHeartbeatIfCurrent(second, { ...second, workerInstanceKey: 'worker-b' }),
        /identity changed/);

      assert.equal(await store.deleteWorkerHeartbeatIfCurrent(first), false, 'a stale delete is not applied');
      assert.deepEqual(await store.getWorkerHeartbeat(namespaceId, 'worker-a'), second);
      assert.equal(await store.deleteWorkerHeartbeatIfCurrent(second), true);
      assert.equal(await store.getWorkerHeartbeat(namespaceId, 'worker-a'), undefined);
      assert.equal(await store.deleteWorkerHeartbeatIfCurrent(second), false);

      assert.equal(await store.recordWorkerHeartbeatIfAbsent(heartbeat(namespaceId, 'worker-c', 5)), true);
      await store.deleteWorkerHeartbeat(namespaceId, 'worker-c');
      assert.equal(await store.getWorkerHeartbeat(namespaceId, 'worker-c'), undefined);
      await store.deleteWorkerHeartbeat(namespaceId, 'worker-c');
      assert.equal(await store.recordWorkerHeartbeatIfAbsent(heartbeat(namespaceId, 'worker-c', 6)), true,
        'a deleted instance key can be recorded again');
      assert.equal(await store.countWorkerHeartbeats(namespaceId), 1);
    });

    test('heartbeats page newest first, count per namespace and prune the oldest expired entries first', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = workerMetadataStore(target);
      const namespaceId = await createContractNamespace(target);
      const otherNamespaceId = await createContractNamespace(target);
      for (const [key, time] of [['w-3', 300], ['w-1', 500], ['w-2', 300], ['w-5', 100], ['w-4', 50]] as const) {
        assert.equal(await store.recordWorkerHeartbeatIfAbsent(heartbeat(namespaceId, key, time)), true);
      }
      assert.equal(await store.recordWorkerHeartbeatIfAbsent(heartbeat(otherNamespaceId, 'w-1', 900)), true);

      const pages: string[][] = [];
      for (let offset = 0; offset < 10; offset += 2) {
        const page = await store.listWorkerHeartbeats(namespaceId, 2, offset);
        if (page.length === 0) break;
        pages.push(heartbeatKeys(page));
      }
      assert.deepEqual(pages, [['w-1@500', 'w-2@300'], ['w-3@300', 'w-5@100'], ['w-4@50']],
        'heartbeat time descending, instance key ascending on ties');
      assert.deepEqual(await store.listWorkerHeartbeats(namespaceId, 0, 0), []);
      assert.equal(await store.countWorkerHeartbeats(namespaceId), 5);
      assert.equal(await store.countWorkerHeartbeats(otherNamespaceId), 1);

      assert.equal(await store.pruneExpiredWorkerHeartbeats(namespaceId, 300, 0), 0);
      await assert.rejects(store.pruneExpiredWorkerHeartbeats(namespaceId, -1, 1), RangeError);
      await assert.rejects(store.pruneExpiredWorkerHeartbeats(namespaceId, 300, 1.5), RangeError);
      assert.equal(await store.pruneExpiredWorkerHeartbeats(namespaceId, 300, 1), 1, 'one entry per limit');
      assert.deepEqual(heartbeatKeys(await store.listWorkerHeartbeats(namespaceId, 10, 0)),
        ['w-1@500', 'w-2@300', 'w-3@300', 'w-5@100'], 'the oldest heartbeat (w-4@50) was pruned first');

      assert.deepEqual(heartbeatKeys(await store.listWorkerHeartbeats(namespaceId, 10, 0, 300)),
        ['w-1@500', 'w-2@300', 'w-3@300'], 'a minimum heartbeat time hides older heartbeats');
      assert.equal(await store.countWorkerHeartbeats(namespaceId), 3, 'and prunes them');
      assert.deepEqual(heartbeatKeys(await store.listWorkerHeartbeats(namespaceId, 1, 1, 300)), ['w-2@300']);
      assert.equal(await store.pruneExpiredWorkerHeartbeats(namespaceId, 1_000, 10), 3);
      assert.equal(await store.countWorkerHeartbeats(namespaceId), 0);
      assert.deepEqual(heartbeatKeys(await store.listWorkerHeartbeats(otherNamespaceId, 10, 0)), ['w-1@900'],
        'pruning never crosses namespaces');
    });

    test('heartbeat groups advance one revision at a time and are listed when their expiry scan time is due', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = workerMetadataStore(target);
      const namespaceId = await createContractNamespace(target);
      const otherNamespaceId = await createContractNamespace(target);

      const first = group(namespaceId, 'group-1', 1, { leaseExpiresAt: 10_000 });
      assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(first), true);
      assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(group(namespaceId, 'group-1', 1, { leaseExpiresAt: 99 })),
        false, 'a second group with the same key is not applied');
      assert.deepEqual(await store.getWorkerHeartbeatGroup(namespaceId, 'group-1'), first);
      assert.equal(await store.getWorkerHeartbeatGroup(namespaceId, 'group-missing'), undefined);
      await assert.rejects(store.recordWorkerHeartbeatGroupIfAbsent({ ...group(namespaceId, 'group-bad', 1), expiryScanAt: 1 }),
        TypeError, 'an expiry scan time that disagrees with the lease and pending runs is rejected');
      await assert.rejects(store.recordWorkerHeartbeatGroupIfAbsent(group(namespaceId, 'group-bad', 1, { currentVersion: 'v1' })),
        TypeError, 'the current version must be decimal');

      assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(9_999, 10), []);
      assert.deepEqual(groupKeys(await store.listExpiredWorkerHeartbeatGroups(10_000, 10)), ['group-1#1@10000']);
      assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(10_000, 0), []);

      const second = group(namespaceId, 'group-1', 2, { leaseExpiresAt: 20_000 });
      await assert.rejects(store.updateWorkerHeartbeatGroupIfCurrent(first, group(namespaceId, 'group-1', 3)),
        /revision changed/, 'the next revision must be current + 1');
      assert.equal(await store.updateWorkerHeartbeatGroupIfCurrent(first, second), true);
      assert.equal(await store.updateWorkerHeartbeatGroupIfCurrent(first, { ...second, lastAckToken: 'lost' }), false,
        'a writer holding the old revision loses');
      assert.deepEqual(await store.getWorkerHeartbeatGroup(namespaceId, 'group-1'), second);
      assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(15_000, 10), [],
        'the superseded expiry is no longer due');
      assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(20_000, 10), [second]);

      const expiring = group(namespaceId, 'group-1', 3, {
        state: 'expiring',
        leaseExpiresAt: null,
        activityTaskTokens: [],
        pendingExpiryRuns: [{ runId: 'run-of-group-1', heartbeatTimeoutMs: 5_000, leaseExpiresAt: 20_000,
          activityTaskTokens: ['activity-token-a'] }],
      });
      assert.equal(expiring.expiryScanAt, 20_000);
      assert.equal(await store.updateWorkerHeartbeatGroupIfCurrent(second, expiring), true);
      assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(20_000, 10), [expiring],
        'an expiring group is due at its earliest pending run');

      const expired = group(namespaceId, 'group-1', 4, {
        state: 'expired', leaseExpiresAt: null, activityTaskTokens: [], pendingExpiryRuns: [],
      });
      assert.equal(expired.expiryScanAt, null);
      assert.equal(await store.updateWorkerHeartbeatGroupIfCurrent(expiring, expired), true);
      assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(Number.MAX_SAFE_INTEGER, 10), [],
        'an expired group is never listed again');
      assert.deepEqual(await store.getWorkerHeartbeatGroup(namespaceId, 'group-1'), expired);

      const later = group(namespaceId, 'group-2', 1, { leaseExpiresAt: 12_000 });
      const earliest = group(namespaceId, 'group-3', 1, { leaseExpiresAt: 11_000 });
      const middle = group(otherNamespaceId, 'group-4', 1, { leaseExpiresAt: 11_500 });
      for (const item of [later, earliest, middle]) assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(item), true);
      assert.deepEqual(groupKeys(await store.listExpiredWorkerHeartbeatGroups(30_000, 10)),
        ['group-3#1@11000', 'group-4#1@11500', 'group-2#1@12000'], 'earliest expiry first across namespaces');
      assert.deepEqual(groupKeys(await store.listExpiredWorkerHeartbeatGroups(30_000, 2)), ['group-3#1@11000', 'group-4#1@11500']);
      assert.deepEqual(groupKeys(await store.listExpiredWorkerHeartbeatGroups(11_499, 10)), ['group-3#1@11000']);
    });

    test('task queue pollers upsert, carry target counts, hide and remove stale entries, and delete by key or identity', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = workerMetadataStore(target);
      const namespaceId = await createContractNamespace(target);
      const taskQueue = 'poller-queue';
      const base = 1_700_000_000_000;
      const first: TaskQueuePollerRecord = {
        namespaceId, taskQueue, taskQueueType: 1, identity: 'identity-1', workerInstanceKey: 'instance-1',
        lastPollTime: base, ratePerSecond: 2.5,
        workerVersionCapabilitiesData: bytes('capabilities-1'), deploymentOptionsData: bytes('deployment-1'),
      };
      const second: TaskQueuePollerRecord = {
        namespaceId, taskQueue, taskQueueType: 1, identity: 'identity-2', workerInstanceKey: 'instance-2',
        lastPollTime: base + 100, ratePerSecond: 0, targetPollers: 4,
      };
      const activity: TaskQueuePollerRecord = { ...first, taskQueueType: 2, lastPollTime: base + 50 };
      for (const poller of [{ ...first, lastPollTime: base - 10, ratePerSecond: 1 }, first, second, activity]) {
        await store.observeTaskQueuePoller(poller);
      }

      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 1, base - 1),
        [second, { ...first, targetPollers: 0 }], 'latest poll first; a repeated poll replaced the earlier entry');
      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 2, base), [{ ...activity, targetPollers: 0 }]);
      assert.deepEqual(await store.getTaskQueuePollerTargetSummary(namespaceId, taskQueue, 1, base),
        { totalTargetPollers: 4, activePollerCount: 1 });

      await store.recordTaskQueuePollerTarget({
        namespaceId, taskQueue, taskQueueType: 1, identity: 'identity-1', workerInstanceKey: 'instance-1',
        lastPollTime: base + 200, targetPollers: 3,
      });
      await store.recordTaskQueuePollerTarget({
        namespaceId, taskQueue, taskQueueType: 1, identity: 'identity-3', workerInstanceKey: 'instance-3',
        lastPollTime: base + 300, targetPollers: 2,
      });
      const refreshedFirst = { ...first, lastPollTime: base + 200, targetPollers: 3 };
      const third: TaskQueuePollerRecord = {
        namespaceId, taskQueue, taskQueueType: 1, identity: 'identity-3', workerInstanceKey: 'instance-3',
        lastPollTime: base + 300, targetPollers: 2, ratePerSecond: 0,
      };
      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 1, base), [third, refreshedFirst, second],
        'a target report keeps the observed rate and capabilities, or creates a bare entry');
      assert.deepEqual(await store.getTaskQueuePollerTargetSummary(namespaceId, taskQueue, 1, base),
        { totalTargetPollers: 9, activePollerCount: 3 });
      assert.deepEqual(await store.getTaskQueuePollerTargetSummary(namespaceId, taskQueue, 1, base + 150),
        { totalTargetPollers: 5, activePollerCount: 2 }, 'pollers older than the window are not counted');

      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 1, base + 150), [third, refreshedFirst]);
      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 1, base), [third, refreshedFirst],
        'listing with a newer window removed the stale poller');

      assert.equal(await store.deleteTaskQueuePollers(namespaceId, taskQueue, 1, 'instance-1', ''), 1);
      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 1, base), [third]);
      assert.equal(await store.deleteTaskQueuePollers(namespaceId, taskQueue, 1, 'instance-unknown', 'identity-3'), 1,
        'a poller is also deleted by identity');
      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 1, base), []);
      assert.equal(await store.deleteTaskQueuePollers(namespaceId, taskQueue, 1, '', ''), 0);
      assert.deepEqual(await store.listTaskQueuePollers(namespaceId, taskQueue, 2, base), [{ ...activity, targetPollers: 0 }],
        'deletes are scoped to the task queue type');
    });

    test('worker config layers round-trip and merge an instance layer over the group layer', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = workerMetadataStore(target);
      const namespaceId = await createContractNamespace(target);
      const groupLayer = {
        pollerBehavior: 'simplePollerBehavior',
        simplePollerBehavior: { maximumPollers: 8 },
        taskQueueType: 1,
      };
      await store.setWorkerConfig({ namespaceId, resourceId: 'resource-1', workerInstanceKey: '', config: groupLayer, updatedAt: 1 });
      await store.setWorkerConfig({
        namespaceId, resourceId: 'resource-1', workerInstanceKey: 'instance-1', updatedAt: 2,
        config: { simplePollerBehavior: { minimumPollers: 2 }, autoscalingPollerBehavior: { minimumPollers: 1 } },
      });

      assert.deepEqual(await store.getWorkerConfigLayer(namespaceId, 'resource-1'), groupLayer);
      assert.deepEqual(await store.getWorkerConfigLayer(namespaceId, 'resource-1', 'instance-1'),
        { simplePollerBehavior: { minimumPollers: 2 }, autoscalingPollerBehavior: { minimumPollers: 1 } });
      assert.deepEqual(await store.getWorkerConfigLayer(namespaceId, 'resource-1', 'instance-2'), {});
      assert.deepEqual(await store.getWorkerConfigLayer(namespaceId, 'resource-2'), {});
      assert.deepEqual(await store.getWorkerConfig(namespaceId, 'resource-1'), groupLayer);
      assert.deepEqual(await store.getWorkerConfig(namespaceId, 'resource-1', 'instance-1'), {
        pollerBehavior: 'simplePollerBehavior',
        simplePollerBehavior: { maximumPollers: 8, minimumPollers: 2 },
        autoscalingPollerBehavior: { minimumPollers: 1 },
        taskQueueType: 1,
      }, 'nested poller behaviours merge and the group poller behaviour applies');
      assert.deepEqual(await store.getWorkerConfig(namespaceId, 'resource-1', 'instance-2'), groupLayer);

      await store.setWorkerConfig({
        namespaceId, resourceId: 'resource-1', workerInstanceKey: 'instance-1', updatedAt: 3,
        config: { pollerBehavior: 'autoscalingPollerBehavior', autoscalingPollerBehavior: { maximumPollers: 16 } },
      });
      assert.deepEqual(await store.getWorkerConfig(namespaceId, 'resource-1', 'instance-1'), {
        pollerBehavior: 'autoscalingPollerBehavior',
        autoscalingPollerBehavior: { maximumPollers: 16 },
        taskQueueType: 1,
      }, 'an instance that switches behaviour drops the other behaviour');

      await store.setWorkerConfig({
        namespaceId, resourceId: 'resource-1', workerInstanceKey: '', config: { taskQueueType: 2 }, updatedAt: 4,
      });
      assert.deepEqual(await store.getWorkerConfigLayer(namespaceId, 'resource-1'), { taskQueueType: 2 },
        'a later write replaces the whole layer');
    });

    // Namespace deletion is a History-store operation; the Cassandra sub-stores have no equivalent.
    if (backend !== 'cassandra') {
      test('deleting a namespace\'s resources removes its heartbeats, heartbeat groups and worker config', async t => {
        // The SQL stores only process namespace deletions as the background-processor leader.
        const target = await openStoreContractTarget(t, backend, { backgroundProcessor: true });
        const history = target.history!;
        const store = workerMetadataStore(target);
        const namespaceId = await createContractNamespace(target);
        const keptNamespaceId = await createContractNamespace(target);
        const kept = group(keptNamespaceId, 'group-kept', 1, { leaseExpiresAt: 20_000 });
        for (const id of [namespaceId, keptNamespaceId]) {
          assert.equal(await store.recordWorkerHeartbeatIfAbsent(heartbeat(id, 'worker-a', 100)), true);
          await store.setWorkerConfig({ namespaceId: id, resourceId: 'resource-1', workerInstanceKey: '', config: { a: 1 }, updatedAt: 1 });
        }
        assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(group(namespaceId, 'group-1', 1, { leaseExpiresAt: 10_000 })), true);
        assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(kept), true);

        assert.equal(await history.deleteNamespace(namespaceId, `deleted-${namespaceId}`, 3_600_000), true);
        assert.equal(await history.processDueNamespaceDeletions(Date.now(), 10), 1);

        assert.equal(await store.countWorkerHeartbeats(namespaceId), 0);
        assert.deepEqual(await store.getWorkerConfigLayer(namespaceId, 'resource-1'), {});
        assert.equal(await store.getWorkerHeartbeatGroup(namespaceId, 'group-1'), undefined);
        assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(Number.MAX_SAFE_INTEGER, 10), [kept],
          'a deleted namespace\'s groups no longer come due');
        assert.equal(await store.countWorkerHeartbeats(keptNamespaceId), 1, 'other namespaces are untouched');
        assert.deepEqual(await store.getWorkerConfigLayer(keptNamespaceId, 'resource-1'), { a: 1 });
      });
    }
  });
}

describe('Cassandra worker metadata recovers from interrupted writes', () => {
  test('a group update that crashed after its LWT leaves an old expiry row that the next scan removes', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerMetadataStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    const first = group(namespaceId, 'group-1', 1, { leaseExpiresAt: 10_000 });
    const second = group(namespaceId, 'group-1', 2, { leaseExpiresAt: 20_000 });
    assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(first), true);

    const crashed = crashOnce(fake, /^DELETE FROM ts_worker_heartbeat_groups_by_expiry/);
    await assert.rejects(store.updateWorkerHeartbeatGroupIfCurrent(first, second), /simulated crash/);
    assert.equal(crashed(), true);
    assert.deepEqual(await store.getWorkerHeartbeatGroup(namespaceId, 'group-1'), second, 'the LWT committed');
    const expiryRows = () => fake.dump('ts_worker_heartbeat_groups_by_expiry')
      .map(row => `${String(row.worker_grouping_key)}#${String(row.revision)}@${String(row.lease_expires_at)}`);
    assert.deepEqual(expiryRows(), ['group-1#1@10000', 'group-1#2@20000']);

    assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(15_000, 10), [], 'the stale row is not reported');
    assert.deepEqual(expiryRows(), ['group-1#2@20000'], 'and the scan removed it');
    assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(20_000, 10), [second]);
  });

  test('a group update that crashed before its LWT keeps the group listable and can be retried', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerMetadataStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    const first = group(namespaceId, 'group-1', 1, { leaseExpiresAt: 10_000 });
    const second = group(namespaceId, 'group-1', 2, { leaseExpiresAt: 5_000 });
    assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(first), true);

    crashOnce(fake, /^UPDATE ts_worker_heartbeat_groups_by_namespace_bucket/);
    await assert.rejects(store.updateWorkerHeartbeatGroupIfCurrent(first, second), /simulated crash/);
    assert.deepEqual(await store.getWorkerHeartbeatGroup(namespaceId, 'group-1'), first, 'the LWT never ran');
    const expiryRows = () => fake.dump('ts_worker_heartbeat_groups_by_expiry')
      .map(row => `${String(row.revision)}@${String(row.lease_expires_at)}`);
    assert.deepEqual(expiryRows(), ['2@5000', '1@10000'], 'the next revision was pre-indexed');

    assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(10_000, 10), [first]);
    assert.deepEqual(expiryRows(), ['2@5000', '1@10000'], 'a pre-indexed future revision is kept for the in-flight write');

    assert.equal(await store.updateWorkerHeartbeatGroupIfCurrent(first, second), true, 'the retry commits');
    assert.deepEqual(expiryRows(), ['2@5000']);
    assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(6_000, 10), [second]);
  });

  test('a due group is listed even when a crashed update pre-indexed an earlier future revision', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerMetadataStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    const first = group(namespaceId, 'group-1', 1, { leaseExpiresAt: 10_000 });
    assert.equal(await store.recordWorkerHeartbeatGroupIfAbsent(first), true);
    crashOnce(fake, /^UPDATE ts_worker_heartbeat_groups_by_namespace_bucket/);
    await assert.rejects(store.updateWorkerHeartbeatGroupIfCurrent(first, group(namespaceId, 'group-1', 2, {
      leaseExpiresAt: 5_000,
    })), /simulated crash/);

    assert.deepEqual(await store.listExpiredWorkerHeartbeatGroups(10_000, 1), [first],
      'the only due group must be returned for limit 1');
  });

  test('pruning skips a heartbeat refreshed between the scan and the conditional delete', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerMetadataStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    const stale = heartbeat(namespaceId, 'worker-a', 100);
    const refreshed = heartbeat(namespaceId, 'worker-a', 900);
    const expired = heartbeat(namespaceId, 'worker-b', 50);
    assert.equal(await store.recordWorkerHeartbeatIfAbsent(stale), true);
    assert.equal(await store.recordWorkerHeartbeatIfAbsent(expired), true);

    let raced = false;
    fake.beforeExecute = async (query, parameters) => {
      if (raced || !/^DELETE FROM ts_worker_heartbeats_by_namespace_bucket[\s\S]*IF heartbeat_time/.test(query.trim()) ||
        parameters[2] !== 'worker-a') return;
      raced = true;
      assert.equal(await store.updateWorkerHeartbeatIfCurrent(stale, refreshed), true);
    };
    assert.equal(await store.pruneExpiredWorkerHeartbeats(namespaceId, 500, 10), 1, 'only worker-b was removed');
    fake.beforeExecute = undefined;
    assert.equal(raced, true);
    assert.deepEqual(await store.getWorkerHeartbeat(namespaceId, 'worker-a'), refreshed);
    assert.equal(await store.getWorkerHeartbeat(namespaceId, 'worker-b'), undefined);
  });

  test('stale pollers are deleted only if they were not refreshed meanwhile', async t => {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerMetadataStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    const poller: TaskQueuePollerRecord = {
      namespaceId, taskQueue: 'queue', taskQueueType: 1, identity: 'identity-1', workerInstanceKey: 'instance-1',
      lastPollTime: 1_000, ratePerSecond: 1,
    };
    await store.observeTaskQueuePoller(poller);
    let raced = false;
    fake.beforeExecute = async query => {
      if (raced || !/^DELETE FROM ts_task_queue_pollers_by_namespace_bucket/.test(query.trim())) return;
      raced = true;
      await store.observeTaskQueuePoller({ ...poller, lastPollTime: 5_000 });
    };
    assert.deepEqual(await store.listTaskQueuePollers(namespaceId, 'queue', 1, 2_000), []);
    fake.beforeExecute = undefined;
    assert.equal(raced, true);
    assert.deepEqual(await store.listTaskQueuePollers(namespaceId, 'queue', 1, 2_000),
      [{ ...poller, lastPollTime: 5_000, targetPollers: 0 }], 'the refreshed poller survived the cleanup');
  });
});
