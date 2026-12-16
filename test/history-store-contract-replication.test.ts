/**
 * History store contract: multi-cluster replication between two stores of the same backend. The
 * active store ("contract-test-cluster") queues namespace, workflow and task-queue-user-data
 * snapshots in its replication outbox; the standby store ("contract-standby") applies them with
 * applyReplicationSnapshot and exposes the inbound task-queue-user-data outbox. Runs on SQLite,
 * PostgreSQL and MySQL (both stores on the same backend).
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import type { NamespaceRecord, RemoteClusterRecord, ReplicationOutboxRecord } from '../src/domain.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { HistoryReadCache } from '../src/history/history-read-cache.js';
import {
  eventIds,
  markerEvent,
  newNamespace,
  workflowKey,
  workflowStart,
} from './support/history-contract-fixtures.js';
import {
  HISTORY_STORE_TEST_CLUSTER,
  type HistoryStoreBackend,
  historyStoreBackends,
  historyStoreTestOptions,
  openHistoryStore,
} from './support/history-store-backends.js';

const STANDBY = 'contract-standby';

function remoteCluster(clusterName: string): RemoteClusterRecord {
  return {
    clusterName, clusterId: `${clusterName}-id`, initialFailoverVersion: 1, failoverVersionIncrement: 1, historyShardCount: 16,
    frontendAddress: `${clusterName}:7233`, adminAddress: '', frontendHttpAddress: '', connectionEnabled: true,
    replicationEnabled: true, createdAt: 1, updatedAt: 1,
  };
}

/** Claims every due outbox row of `store`. */
async function drainOutbox(store: NativeAsyncEventStore): Promise<ReplicationOutboxRecord[]> {
  const claimed: ReplicationOutboxRecord[] = [];
  for (let index = 0; index < 50; index++) {
    const record = await store.claimReplicationOutbox(Date.now(), 60_000);
    if (!record) break;
    claimed.push(record);
  }
  return claimed;
}

/** Applies `records` to `standby` in outbox order and completes them on `active`. */
async function deliver(active: NativeAsyncEventStore, standby: NativeAsyncEventStore,
  records: readonly ReplicationOutboxRecord[]): Promise<string[]> {
  const outcomes: string[] = [];
  for (const record of [...records].sort((left, right) => left.snapshotSequence - right.snapshotSequence || left.id - right.id)) {
    const snapshot = JSON.parse(record.snapshotJson) as { kind?: string };
    outcomes.push(`${snapshot.kind}:${await standby.applyReplicationSnapshot(HISTORY_STORE_TEST_CLUSTER, snapshot, record.snapshotSequence)}`);
    assert.equal(await active.completeReplicationOutbox(record.id, record.revision, record.leaseUntil), true);
  }
  return outcomes;
}

/** Opens an active and a standby store that know each other and share one global namespace. */
async function activeAndStandby(t: TestContext, backend: HistoryStoreBackend): Promise<{
  active: NativeAsyncEventStore; standby: NativeAsyncEventStore; namespace: NamespaceRecord;
}> {
  const { store: active } = await openHistoryStore(t, backend, { backgroundProcessor: true });
  const { store: standby } = await openHistoryStore(t, backend, { backgroundProcessor: true, localClusterName: STANDBY });
  await active.upsertRemoteCluster(remoteCluster(STANDBY));
  await standby.upsertRemoteCluster(remoteCluster(HISTORY_STORE_TEST_CLUSTER));
  const namespace = await active.ensureNamespace(newNamespace({
    isGlobalNamespace: true,
    replicationConfig: {
      activeClusterName: HISTORY_STORE_TEST_CLUSTER,
      clusters: [{ clusterName: HISTORY_STORE_TEST_CLUSTER }, { clusterName: STANDBY }],
    },
  }));
  const namespaceRows = await drainOutbox(active);
  assert.deepEqual(namespaceRows.map(record => [record.peerClusterName, record.namespaceId, record.workflowId]),
    [[STANDBY, namespace.id, '']]);
  assert.deepEqual(await deliver(active, standby, namespaceRows), ['namespace:applied']);
  return { active, standby, namespace };
}

for (const backend of historyStoreBackends) {
  test(`${backend}: a global namespace and its task queue user data replicate to the standby store`,
    historyStoreTestOptions(backend), async t => {
      const { active, standby, namespace } = await activeAndStandby(t, backend);
      const replicatedNamespace = await standby.getNamespaceById(namespace.id);
      assert.deepEqual([replicatedNamespace?.name, replicatedNamespace?.isGlobalNamespace,
        replicatedNamespace?.replicationConfig.activeClusterName, replicatedNamespace?.failoverVersion],
      [namespace.name, true, HISTORY_STORE_TEST_CLUSTER, namespace.failoverVersion]);
      assert.equal(await active.claimReplicationOutbox(Date.now(), 60_000), undefined);

      // The standby is not the active cluster for the namespace.
      assert.equal(await standby.queueTaskQueueUserDataReplication(namespace.id, 'tq', 1, 'AAE='), 'deferred');

      // Task queue user data is versioned at the source and lands in the standby's inbound outbox.
      assert.equal(await active.queueTaskQueueUserDataReplication(namespace.id, 'tq', 2, 'AAE='), 'queued');
      assert.equal(await active.queueTaskQueueUserDataReplication(namespace.id, 'tq', 2, 'AAI='), 'stale');
      assert.equal(await active.queueTaskQueueUserDataReplication(namespace.id, 'tq', 1, 'AAI='), 'stale');
      await assert.rejects(Promise.resolve().then(() => active.queueTaskQueueUserDataReplication(namespace.id, 'tq', 3, 'not base64!')),
        /input is invalid/);
      const local = await active.ensureNamespace(newNamespace());
      assert.equal(await active.queueTaskQueueUserDataReplication(local.id, 'tq', 1, 'AAE='), 'ignored');
      assert.equal(await active.queueTaskQueueUserDataReplication(randomUUID(), 'tq', 1, 'AAE='), 'ignored');
      const userData = await drainOutbox(active);
      assert.deepEqual(userData.map(record => [record.workflowId, record.runId]), [['', 'tq']]);
      assert.deepEqual(await deliver(active, standby, userData), ['task-queue-user-data:applied']);

      const now = Date.now();
      const inbound = await standby.claimInboundTaskQueueUserDataReplicationOutbox(now, 30_000, 10);
      assert.deepEqual(inbound.map(item => [item.namespaceId, item.taskQueue, item.dataBase64, item.attempts]),
        [[namespace.id, 'tq', 'AAE=', 0]]);
      assert.deepEqual(await standby.claimInboundTaskQueueUserDataReplicationOutbox(now, 30_000, 10), [], 'leased');
      assert.equal(await standby.retryInboundTaskQueueUserDataReplicationOutbox(namespace.id, 'tq', inbound[0]!.revision + 1,
        inbound[0]!.leaseUntil, now + 1_000, 'stale revision'), false);
      assert.equal(await standby.retryInboundTaskQueueUserDataReplicationOutbox(namespace.id, 'tq', inbound[0]!.revision,
        inbound[0]!.leaseUntil, now + 1_000, 'matching unavailable'), true);
      assert.deepEqual(await standby.claimInboundTaskQueueUserDataReplicationOutbox(now + 999, 30_000, 10), []);
      const retried = await standby.claimInboundTaskQueueUserDataReplicationOutbox(now + 1_000, 30_000, 10);
      assert.deepEqual(retried.map(item => [item.revision, item.attempts]), [[inbound[0]!.revision, 1]]);
      assert.equal(await standby.completeInboundTaskQueueUserDataReplicationOutbox(
        namespace.id, 'tq', retried[0]!.revision, retried[0]!.leaseUntil), true);
      assert.equal(await standby.completeInboundTaskQueueUserDataReplicationOutbox(
        namespace.id, 'tq', retried[0]!.revision, retried[0]!.leaseUntil), false);
      assert.deepEqual(await standby.claimInboundTaskQueueUserDataReplicationOutbox(now + 99_000, 30_000, 10), []);
    });

  test(`${backend}: workflow snapshots of the active store apply on the standby store`,
    historyStoreTestOptions(backend),
    async t => {
      const { active, standby, namespace } = await activeAndStandby(t, backend);
      const key = workflowKey(namespace.id, 'replicated');
      assert.equal(await active.startWorkflow(workflowStart(key)), true);
      await active.appendHistory(key, [markerEvent(2), markerEvent(3)]);
      const rows = await drainOutbox(active);
      assert.deepEqual(rows.map(record => [record.workflowId, record.runId]), [['replicated', key.runId]],
        'snapshots of one run coalesce into one outbox row');
      assert.deepEqual(await deliver(active, standby, rows), ['workflow:applied']);
      const replicated = await standby.getWorkflow(key);
      assert.deepEqual([replicated?.status, replicated?.nextEventId, replicated?.workflowType], ['running', 4, 'contract-workflow']);
      assert.deepEqual(eventIds(await standby.listHistory(key)), [1, 2, 3]);
      assert.equal(await standby.applyReplicationSnapshot(HISTORY_STORE_TEST_CLUSTER, JSON.parse(rows[0]!.snapshotJson),
        rows[0]!.snapshotSequence), 'stale', 'an already-applied snapshot is stale');
      await active.appendHistory(key, [markerEvent(4)]);
      assert.deepEqual(await deliver(active, standby, await drainOutbox(active)), ['workflow:applied']);
      assert.deepEqual(eventIds(await standby.listHistory(key)), [1, 2, 3, 4]);
    });

  test(`${backend}: replacing a replicated History invalidates cached events at the same length`,
    historyStoreTestOptions(backend), async t => {
      const { active, standby, namespace } = await activeAndStandby(t, backend);
      const key = workflowKey(namespace.id, 'replicated-cache');
      assert.equal(await active.startWorkflow(workflowStart(key)), true);
      await active.appendHistory(key, [markerEvent(2), markerEvent(3)]);
      const rows = await drainOutbox(active);
      assert.equal(rows.length, 1);
      assert.deepEqual(await deliver(active, standby, rows), ['workflow:applied']);

      const cache = new HistoryReadCache(standby);
      const original = await cache.listHistory(key);
      const originalVersion = await standby.getWorkflowHistoryReadVersion?.(key);
      const replacement = JSON.parse(rows[0]!.snapshotJson) as {
        events: Array<{ event_data: { __temporalBase64: string } }>;
      };
      const changedEvent = markerEvent(2, 1_700_000_000_000, 'replacement');
      replacement.events[1]!.event_data.__temporalBase64 = Buffer.from(changedEvent).toString('base64');
      assert.equal(await standby.applyReplicationSnapshot(HISTORY_STORE_TEST_CLUSTER, replacement,
        rows[0]!.snapshotSequence + 1), 'applied');

      assert.notEqual(await standby.getWorkflowHistoryReadVersion?.(key), originalVersion);
      const current = await cache.listHistory(key);
      assert.equal(current.length, original.length);
      assert.deepEqual(Buffer.from(current[1]!), Buffer.from(changedEvent));
      assert.deepEqual(current.map(event => Buffer.from(event)), (await standby.listHistory(key)).map(event => Buffer.from(event)));
    });

  test(`${backend}: replication snapshots from an unknown sender or of unknown shape are rejected`,
    historyStoreTestOptions(backend), async t => {
      const { store: standby } = await openHistoryStore(t, backend, { localClusterName: STANDBY });
      const namespace = {
        id: randomUUID(), name: 'remote-ns', isGlobalNamespace: true, failoverVersion: 1,
        replicationConfig: { activeClusterName: 'remote', clusters: [{ clusterName: 'remote' }, { clusterName: STANDBY }] },
      };
      await assert.rejects(Promise.resolve().then(() => standby.applyReplicationSnapshot('remote',
        { schemaVersion: 2, kind: 'namespace', sourceClusterName: 'remote', namespace })), /unsupported shape or sender/);
      await assert.rejects(Promise.resolve().then(() => standby.applyReplicationSnapshot('other',
        { schemaVersion: 1, kind: 'namespace', sourceClusterName: 'remote', namespace })), /unsupported shape or sender/);
      await assert.rejects(Promise.resolve().then(() => standby.applyReplicationSnapshot('remote',
        { schemaVersion: 1, kind: 'namespace', sourceClusterName: 'remote', namespace })),
      /failover version does not match the active cluster lane/, 'the active cluster must be a known remote cluster');
      await assert.rejects(Promise.resolve().then(() => standby.applyReplicationSnapshot('remote',
        { schemaVersion: 1, kind: 'namespace', sourceClusterName: 'remote', namespace }, -1)), /sequence is invalid/);
      assert.equal(await standby.getNamespaceById(namespace.id), undefined);
    });
}
