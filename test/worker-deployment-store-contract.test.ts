/**
 * Worker Deployment persistence contract: deployments, their versions and the pollers observed for
 * each version, through the methods the History service calls. The same assertions run on SQLite,
 * PostgreSQL, MySQL (the relational History store) and the Cassandra Worker Deployment store on the
 * Cassandra fake. Cassandra keeps deployments, versions, pollers and a per-queue poller index in
 * separate tables tied together by a generation (the deployment's create request ID); the
 * Cassandra-only tests crash it between those writes and check that readers and retries converge.
 */
import assert from 'node:assert/strict';
import { describe, test, type TestContext } from 'node:test';
import type {
  NamespaceRecord,
  WorkerDeploymentPollerRecord,
  WorkerDeploymentRecord,
  WorkerDeploymentVersionRecord,
} from '../src/domain.js';
import { CassandraWorkerDeploymentStore } from '../src/persistence/cassandra-worker-deployments.js';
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

type WorkerDeploymentContract = Pick<NativeAsyncEventStore,
  | 'createWorkerDeployment'
  | 'getWorkerDeployment'
  | 'listWorkerDeployments'
  | 'countWorkerDeployments'
  | 'updateWorkerDeployment'
  | 'deleteWorkerDeployment'
  | 'createWorkerDeploymentVersion'
  | 'getWorkerDeploymentVersion'
  | 'listWorkerDeploymentVersions'
  | 'updateWorkerDeploymentVersion'
  | 'deleteWorkerDeploymentVersion'
  | 'observeWorkerDeploymentPoller'
  | 'listWorkerDeploymentPollers'
  | 'listWorkerDeploymentPollersByQueue'
>;

function deploymentStore(target: StoreContractTarget): WorkerDeploymentContract {
  return target.history ?? new CassandraWorkerDeploymentStore(target.fake.connection);
}

function bytes(text: string): Uint8Array {
  return new Uint8Array(Buffer.from(text));
}

function deployment(namespaceId: string, name: string, overrides: Partial<WorkerDeploymentRecord> = {}): WorkerDeploymentRecord {
  return {
    namespaceId,
    name,
    infoData: bytes(`info:${name}`),
    conflictVersion: 1,
    createRequestId: `create-${name}`,
    createdAt: 1_000,
    ...overrides,
  };
}

function version(
  namespaceId: string,
  deploymentName: string,
  buildId: string,
  createdAt: number,
  overrides: Partial<WorkerDeploymentVersionRecord> = {},
): WorkerDeploymentVersionRecord {
  return {
    namespaceId,
    deploymentName,
    buildId,
    infoData: bytes(`version:${deploymentName}/${buildId}`),
    createRequestId: `create-version-${buildId}`,
    createdAt,
    ...overrides,
  };
}

function poller(
  namespaceId: string,
  deploymentName: string,
  buildId: string,
  taskQueue: string,
  workerInstanceKey: string,
  lastPollTime: number,
  overrides: Partial<WorkerDeploymentPollerRecord> = {},
): WorkerDeploymentPollerRecord {
  return {
    namespaceId,
    deploymentName,
    buildId,
    taskQueue,
    taskQueueType: 1,
    identity: `identity-${workerInstanceKey}`,
    workerInstanceKey,
    lastPollTime,
    ...overrides,
  };
}

function pollerKeys(pollers: readonly WorkerDeploymentPollerRecord[]): string[] {
  return pollers.map(item => `${item.deploymentName}/${item.buildId}/${item.taskQueue}/${item.workerInstanceKey}@${item.lastPollTime}`);
}

for (const backend of storeContractBackends) {
  describe(`worker deployment store contract on ${backend}`, storeContractSuiteOptions(backend), () => {
    const test = storeContractTest(backend);
    test('deployments are created once, paged by name, updated against their conflict version and deleted', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = deploymentStore(target);
      const namespaceId = await createContractNamespace(target);
      const otherNamespaceId = await createContractNamespace(target);
      const alpha = deployment(namespaceId, 'alpha', { createdAt: 3_000 });
      const beta = deployment(namespaceId, 'beta', { createdAt: 1_000 });
      const gamma = deployment(namespaceId, 'gamma', { createdAt: 2_000 });
      for (const record of [beta, alpha, gamma]) assert.equal(await store.createWorkerDeployment(record), true);
      assert.equal(await store.createWorkerDeployment(deployment(namespaceId, 'alpha', { infoData: bytes('replacement') })), false,
        'an existing deployment is not replaced');
      assert.deepEqual(await store.getWorkerDeployment(namespaceId, 'alpha'), alpha);
      assert.equal(await store.getWorkerDeployment(namespaceId, 'missing'), undefined);
      assert.equal(await store.getWorkerDeployment(otherNamespaceId, 'alpha'), undefined);

      assert.deepEqual(await store.listWorkerDeployments(namespaceId, 2, 0), [alpha, beta], 'ordered by name');
      assert.deepEqual(await store.listWorkerDeployments(namespaceId, 2, 2), [gamma]);
      assert.deepEqual(await store.listWorkerDeployments(namespaceId, 2, 4), []);
      assert.deepEqual(await store.listWorkerDeployments(namespaceId, 0, 0), []);
      assert.equal(await store.countWorkerDeployments(namespaceId), 3);
      assert.deepEqual(await store.listWorkerDeployments(otherNamespaceId, 10, 0), []);
      assert.equal(await store.countWorkerDeployments(otherNamespaceId), 0);

      const alphaV2 = { ...alpha, infoData: bytes('info:alpha:v2'), conflictVersion: 2 };
      assert.equal(await store.updateWorkerDeployment(alphaV2, 1), true);
      assert.equal(await store.updateWorkerDeployment({ ...alphaV2, infoData: bytes('lost'), conflictVersion: 3 }, 1), false,
        'a stale conflict version loses');
      assert.deepEqual(await store.getWorkerDeployment(namespaceId, 'alpha'), alphaV2);
      assert.equal(await store.updateWorkerDeployment(deployment(namespaceId, 'missing', { conflictVersion: 2 }), 1), false);

      assert.equal(await store.deleteWorkerDeployment(namespaceId, 'beta'), true);
      assert.equal(await store.deleteWorkerDeployment(namespaceId, 'beta'), false);
      assert.equal(await store.getWorkerDeployment(namespaceId, 'beta'), undefined);
      assert.deepEqual(await store.listWorkerDeployments(namespaceId, 10, 0), [alphaV2, gamma]);
      assert.equal(await store.countWorkerDeployments(namespaceId), 2);

      const recreated = deployment(namespaceId, 'beta', { createRequestId: 'create-beta-again', createdAt: 9_000 });
      assert.equal(await store.createWorkerDeployment(recreated), true, 'a deleted name can be reused');
      assert.deepEqual(await store.getWorkerDeployment(namespaceId, 'beta'), recreated);
    });

    test('versions belong to their deployment, list newest first, and do not outlive it', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = deploymentStore(target);
      const namespaceId = await createContractNamespace(target);
      assert.equal(await store.createWorkerDeployment(deployment(namespaceId, 'orders')), true);
      const oldest = version(namespaceId, 'orders', 'build-a', 100);
      const newestC = version(namespaceId, 'orders', 'build-c', 200);
      const newestB = version(namespaceId, 'orders', 'build-b', 200);
      for (const record of [oldest, newestC, newestB]) assert.equal(await store.createWorkerDeploymentVersion(record), true);
      assert.equal(await store.createWorkerDeploymentVersion(version(namespaceId, 'orders', 'build-a', 999)), false,
        'an existing version is not replaced');
      await assert.rejects(store.createWorkerDeploymentVersion(version(namespaceId, 'missing', 'build-a', 1)),
        'a version needs an existing deployment');

      assert.deepEqual(await store.getWorkerDeploymentVersion(namespaceId, 'orders', 'build-a'), oldest);
      assert.equal(await store.getWorkerDeploymentVersion(namespaceId, 'orders', 'build-x'), undefined);
      assert.equal(await store.getWorkerDeploymentVersion(namespaceId, 'missing', 'build-a'), undefined);
      assert.deepEqual(await store.listWorkerDeploymentVersions(namespaceId, 'orders'), [newestB, newestC, oldest],
        'creation time descending, build ID ascending on ties');
      assert.deepEqual(await store.listWorkerDeploymentVersions(namespaceId, 'missing'), []);

      assert.equal(await store.updateWorkerDeploymentVersion({
        ...oldest, infoData: bytes('version:orders/build-a:v2'), createRequestId: 'ignored', createdAt: 5,
      }), true);
      assert.deepEqual(await store.getWorkerDeploymentVersion(namespaceId, 'orders', 'build-a'),
        { ...oldest, infoData: bytes('version:orders/build-a:v2') }, 'only the info is updated');
      assert.equal(await store.updateWorkerDeploymentVersion(version(namespaceId, 'orders', 'build-x', 1)), false);

      assert.equal(await store.deleteWorkerDeploymentVersion(namespaceId, 'orders', 'build-c'), true);
      assert.equal(await store.deleteWorkerDeploymentVersion(namespaceId, 'orders', 'build-c'), false);
      assert.deepEqual((await store.listWorkerDeploymentVersions(namespaceId, 'orders')).map(item => item.buildId),
        ['build-b', 'build-a']);

      assert.equal(await store.deleteWorkerDeployment(namespaceId, 'orders'), true);
      assert.deepEqual(await store.listWorkerDeploymentVersions(namespaceId, 'orders'), []);
      assert.equal(await store.createWorkerDeployment(deployment(namespaceId, 'orders', { createRequestId: 'second-life' })), true);
      assert.deepEqual(await store.listWorkerDeploymentVersions(namespaceId, 'orders'), [],
        'versions of a deleted deployment do not reappear when the name is reused');
      assert.equal(await store.getWorkerDeploymentVersion(namespaceId, 'orders', 'build-b'), undefined);
    });

    test('pollers are recorded per version and per queue, refreshed in place, and removed with their version', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = deploymentStore(target);
      const namespaceId = await createContractNamespace(target);
      for (const name of ['orders', 'billing']) assert.equal(await store.createWorkerDeployment(deployment(namespaceId, name)), true);
      for (const [name, buildId] of [['orders', 'build-1'], ['orders', 'build-2'], ['billing', 'build-1']] as const) {
        assert.equal(await store.createWorkerDeploymentVersion(version(namespaceId, name, buildId, 10)), true);
      }
      const observed = [
        poller(namespaceId, 'orders', 'build-1', 'queue-a', 'worker-2', 10),
        poller(namespaceId, 'orders', 'build-1', 'queue-a', 'worker-1', 20),
        poller(namespaceId, 'orders', 'build-1', 'queue-b', 'worker-1', 30),
        poller(namespaceId, 'orders', 'build-2', 'queue-a', 'worker-3', 40),
        poller(namespaceId, 'billing', 'build-1', 'queue-a', 'worker-4', 50),
        poller(namespaceId, 'orders', 'build-1', 'queue-a', 'worker-1', 60, { taskQueueType: 2 }),
      ];
      for (const record of observed) await store.observeWorkerDeploymentPoller(record);
      await assert.rejects(store.observeWorkerDeploymentPoller(poller(namespaceId, 'orders', 'build-9', 'queue-a', 'worker-1', 1)),
        'a poller needs an existing version');

      assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollers(namespaceId, 'orders', 'build-1')), [
        'orders/build-1/queue-a/worker-1@20',
        'orders/build-1/queue-a/worker-1@60',
        'orders/build-1/queue-a/worker-2@10',
        'orders/build-1/queue-b/worker-1@30',
      ]);
      await store.observeWorkerDeploymentPoller(poller(namespaceId, 'orders', 'build-1', 'queue-a', 'worker-2', 70,
        { identity: 'renamed-identity' }));
      const refreshed = (await store.listWorkerDeploymentPollers(namespaceId, 'orders', 'build-1'))
        .filter(item => item.workerInstanceKey === 'worker-2');
      assert.deepEqual(refreshed, [poller(namespaceId, 'orders', 'build-1', 'queue-a', 'worker-2', 70,
        { identity: 'renamed-identity' })], 'a repeated poll refreshes the same entry');

      assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-a', 1)), [
        'billing/build-1/queue-a/worker-4@50',
        'orders/build-1/queue-a/worker-1@20',
        'orders/build-1/queue-a/worker-2@70',
        'orders/build-2/queue-a/worker-3@40',
      ], 'ordered by deployment, build ID and worker');
      assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-a', 2)),
        ['orders/build-1/queue-a/worker-1@60']);
      assert.deepEqual(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-z', 1), []);

      assert.equal(await store.deleteWorkerDeploymentVersion(namespaceId, 'orders', 'build-1'), true);
      assert.deepEqual(await store.listWorkerDeploymentPollers(namespaceId, 'orders', 'build-1'), []);
      assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-a', 1)), [
        'billing/build-1/queue-a/worker-4@50',
        'orders/build-2/queue-a/worker-3@40',
      ]);
      assert.deepEqual(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-b', 1), []);

      assert.equal(await store.deleteWorkerDeployment(namespaceId, 'orders'), true);
      assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-a', 1)),
        ['billing/build-1/queue-a/worker-4@50'], 'deleting a deployment removes the pollers of all its versions');
      assert.deepEqual(await store.listWorkerDeploymentPollers(namespaceId, 'orders', 'build-2'), []);
    });
  });
}

describe('Cassandra worker deployments recover from interrupted writes', () => {
  async function seeded(t: TestContext) {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const store = new CassandraWorkerDeploymentStore(fake.connection);
    const namespaceId = await createContractNamespace(target);
    assert.equal(await store.createWorkerDeployment(deployment(namespaceId, 'orders')), true);
    for (const buildId of ['build-1', 'build-2']) {
      assert.equal(await store.createWorkerDeploymentVersion(version(namespaceId, 'orders', buildId, 10)), true);
      await store.observeWorkerDeploymentPoller(poller(namespaceId, 'orders', buildId, 'queue-a', `worker-${buildId}`, 10));
    }
    const rows = (table: string) => fake.dump(table).filter(row => String(row.namespace_id) === namespaceId);
    return { fake, store, namespaceId, rows };
  }

  test('an interrupted deployment delete hides the deployment and a retried delete finishes the cleanup', async t => {
    const { fake, store, namespaceId, rows } = await seeded(t);
    crashOnce(fake, /^DELETE FROM ts_worker_deployment_versions_by_deployment/);
    await assert.rejects(store.deleteWorkerDeployment(namespaceId, 'orders'), /simulated crash/);

    assert.equal(await store.getWorkerDeployment(namespaceId, 'orders'), undefined, 'the tombstone hides the deployment');
    assert.deepEqual(await store.listWorkerDeployments(namespaceId, 10, 0), []);
    assert.equal(await store.countWorkerDeployments(namespaceId), 0);
    assert.deepEqual(await store.listWorkerDeploymentVersions(namespaceId, 'orders'), []);
    assert.deepEqual(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-a', 1), [],
      'pollers of a tombstoned deployment are not reported');
    assert.deepEqual(rows('ts_worker_deployments_by_namespace').map(row => row.deleted), [true]);
    assert.equal(rows('ts_worker_deployment_versions_by_deployment').length, 2, 'cleanup stopped part-way');

    assert.equal(await store.deleteWorkerDeployment(namespaceId, 'orders'), true, 'the retry completes the delete');
    for (const table of ['ts_worker_deployments_by_namespace', 'ts_worker_deployment_versions_by_deployment',
      'ts_worker_deployment_pollers_by_version', 'ts_worker_deployment_pollers_by_queue']) {
      assert.deepEqual(rows(table), [], `${table} is empty`);
    }
    assert.equal(await store.createWorkerDeployment(deployment(namespaceId, 'orders', { createRequestId: 'again' })), true);
    assert.deepEqual(await store.listWorkerDeploymentVersions(namespaceId, 'orders'), []);
  });

  test('a deployment name can be reused after its delete was interrupted', async t => {
    const { fake, store, namespaceId } = await seeded(t);
    crashOnce(fake, /^DELETE FROM ts_worker_deployments_by_namespace/);
    await assert.rejects(store.deleteWorkerDeployment(namespaceId, 'orders'), /simulated crash/);
    assert.equal(await store.getWorkerDeployment(namespaceId, 'orders'), undefined);
    assert.equal(await store.createWorkerDeployment(deployment(namespaceId, 'orders', { createRequestId: 'again' })), true,
      'the store reports no deployment of that name, so creating one must succeed');
  });

  test('an interrupted poller observation is completed by the next poll', async t => {
    const { fake, store, namespaceId } = await seeded(t);
    crashOnce(fake, /^INSERT INTO ts_worker_deployment_pollers_by_queue/);
    await assert.rejects(store.observeWorkerDeploymentPoller(poller(namespaceId, 'orders', 'build-1', 'queue-b', 'worker-9', 20)),
      /simulated crash/);
    assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollers(namespaceId, 'orders', 'build-1')),
      ['orders/build-1/queue-a/worker-build-1@10', 'orders/build-1/queue-b/worker-9@20']);
    assert.deepEqual(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-b', 1), [],
      'the queue index was not written');

    await store.observeWorkerDeploymentPoller(poller(namespaceId, 'orders', 'build-1', 'queue-b', 'worker-9', 30));
    assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-b', 1)),
      ['orders/build-1/queue-b/worker-9@30']);
  });

  test('a version created while its deployment is deleted is withdrawn', async t => {
    const { fake, store, namespaceId, rows } = await seeded(t);
    let raced = false;
    fake.beforeExecute = async query => {
      if (raced || !/^INSERT INTO ts_worker_deployment_versions_by_deployment/.test(query.trim())) return;
      raced = true;
      assert.equal(await store.deleteWorkerDeployment(namespaceId, 'orders'), true);
    };
    assert.equal(await store.createWorkerDeploymentVersion(version(namespaceId, 'orders', 'build-3', 20)), false);
    fake.beforeExecute = undefined;
    assert.equal(raced, true);
    assert.deepEqual(rows('ts_worker_deployment_versions_by_deployment'), [], 'the late version row was removed');
    assert.deepEqual(rows('ts_worker_deployments_by_namespace'), []);
  });

  test('a version left by an older generation of the deployment is replaced, with its pollers', async t => {
    const { fake, store, namespaceId, rows } = await seeded(t);
    await fake.execute(`INSERT INTO ts_worker_deployment_versions_by_deployment(namespace_id, deployment_name, build_id,
      info_data, create_request_id, deployment_create_request_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
    [namespaceId, 'orders', 'build-3', Buffer.from('stale'), 'stale-request', 'old-generation', 5n]);
    await fake.execute(`INSERT INTO ts_worker_deployment_pollers_by_version(namespace_id, deployment_name, build_id,
      task_queue, task_queue_type, worker_instance_key, identity, deployment_create_request_id, last_poll_time)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    [namespaceId, 'orders', 'build-3', 'queue-a', 1, 'stale-worker', 'stale', 'old-generation', 5n]);
    assert.equal(await store.getWorkerDeploymentVersion(namespaceId, 'orders', 'build-3'), undefined,
      'a version of another generation is invisible');
    assert.deepEqual(await store.listWorkerDeploymentPollers(namespaceId, 'orders', 'build-3'), []);

    const replacement = version(namespaceId, 'orders', 'build-3', 30);
    assert.equal(await store.createWorkerDeploymentVersion(replacement), true);
    assert.deepEqual(await store.getWorkerDeploymentVersion(namespaceId, 'orders', 'build-3'), replacement);
    assert.deepEqual(rows('ts_worker_deployment_pollers_by_version').map(row => String(row.worker_instance_key)).sort(),
      ['worker-build-1', 'worker-build-2'], 'pollers of the old generation were removed');
  });

  test('the poller queue index backfill rebuilds missing index rows once', async t => {
    const { fake, store, namespaceId, rows } = await seeded(t);
    for (let bucket = 0; bucket < 16; bucket++) {
      await fake.execute(`DELETE FROM ts_worker_deployment_pollers_by_queue
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket = ?`, [namespaceId, 'queue-a', 1, bucket]);
    }
    assert.deepEqual(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-a', 1), []);

    const namespaces = [{ id: namespaceId } as NamespaceRecord];
    await store.backfillPollerQueueIndex(namespaces);
    assert.deepEqual(pollerKeys(await store.listWorkerDeploymentPollersByQueue(namespaceId, 'queue-a', 1)),
      ['orders/build-1/queue-a/worker-build-1@10', 'orders/build-2/queue-a/worker-build-2@10']);
    assert.deepEqual(fake.dump('ts_worker_deployment_poller_queue_index_migrations').map(row => row.migration_id),
      ['worker-deployment-poller-queue-index-v1']);

    for (let bucket = 0; bucket < 16; bucket++) {
      await fake.execute(`DELETE FROM ts_worker_deployment_pollers_by_queue
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket = ?`, [namespaceId, 'queue-a', 1, bucket]);
    }
    await store.backfillPollerQueueIndex(namespaces);
    assert.deepEqual(rows('ts_worker_deployment_pollers_by_queue'), [], 'a completed backfill does not run again');
  });
});
