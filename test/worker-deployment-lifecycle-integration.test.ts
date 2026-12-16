import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import { ChasmEngine } from '../src/chasm/engine.js';
import { ChasmRegistry } from '../src/chasm/registry.js';
import { ChasmTaskWorker } from '../src/chasm/worker.js';
import { WorkerDeploymentVersionLifecycleService } from '../src/history/worker-deployment-version-lifecycle.js';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from './support/in-process-service.js';
import { registerNamespace, WorkflowDriver } from './support/workflow-driver.js';

test('drainage follows running pinned workflows through the public deployment APIs', async t => {
  let store!: ConstructorParameters<typeof ChasmEngine>[0];
  const harness = await startInProcessService(nativeStore => { store = nativeStore; return nativeStore; });
  t.after(() => harness.close());
  const registry = new ChasmRegistry();
  const engine = new ChasmEngine(store, registry);
  const lifecycle = new WorkerDeploymentVersionLifecycleService(
    store, engine, registry,
    (namespaceId, deploymentName, buildId) => harness.service.workerDeploymentVersionHasOutstandingWorkflowExecutions(
      namespaceId, deploymentName, buildId,
    ),
    'test-cluster', () => ({ drainageVisibilityGraceMs: 0, drainageRefreshIntervalMs: 1_000 }),
  );
  harness.service.setWorkerDeploymentVersionLifecycle(lifecycle);
  const worker = new ChasmTaskWorker(store, engine, registry, { workerId: 'drainage-worker' });
  const namespace = 'deployment-drainage';
  await registerNamespace(harness, namespace);
  const driver = new WorkflowDriver(harness, namespace);
  const options = (buildId: string) => ({
    workerVersioningMode: temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED,
    deploymentName: 'orders', buildId,
  });
  for (const buildId of ['v1', 'v2']) {
    await driver.rpc('pollWorkflowTaskQueue', {
      taskQueue: { name: 'orders-queue' }, identity: `worker-${buildId}`, deploymentOptions: options(buildId),
    });
  }
  const setCurrent = (buildId: string, conflictToken?: Uint8Array) => driver.rpc('setWorkerDeploymentCurrentVersion', {
    deploymentName: 'orders', buildId, identity: 'operator', ...(conflictToken ? { conflictToken } : {}),
  });
  const first = await setCurrent('v1');
  await driver.start('pinned-order', { taskQueue: 'orders-queue' });
  const task = await driver.pollWorkflowTask('orders-queue', { deploymentOptions: options('v1') });
  await driver.completeWorkflowTask(task, [], {
    deploymentOptions: options('v1'),
    versioningBehavior: temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED,
  });
  await setCurrent('v2', first.conflictToken);
  const conflict = { code: status.FAILED_PRECONDITION, details: 'conflict token mismatch' };
  await assert.rejects(setCurrent('v1', first.conflictToken), conflict);
  await assert.rejects(driver.rpc('setWorkerDeploymentManager', {
    deploymentName: 'orders', identity: 'operator', self: true, conflictToken: first.conflictToken,
  }), conflict);
  await assert.rejects(driver.rpc('setWorkerDeploymentRampingVersion', {
    deploymentName: 'orders', identity: 'operator', buildId: 'v1', percentage: 10, conflictToken: first.conflictToken,
  }), conflict);
  assert.equal(await worker.runOnce(Date.now() + 1_000), true);
  const describe = () => driver.rpc('describeWorkerDeploymentVersion', {
    deploymentVersion: { deploymentName: 'orders', buildId: 'v1' },
  });
  const statuses = temporal.api.enums.v1.WorkerDeploymentVersionStatus;
  assert.equal(Number((await describe()).workerDeploymentVersionInfo.status), statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING);
  await assert.rejects(driver.rpc('deleteWorkerDeploymentVersion', {
    deploymentVersion: { deploymentName: 'orders', buildId: 'v1' }, identity: 'operator',
  }), { code: status.FAILED_PRECONDITION });
  await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'pinned-order' }, identity: 'operator' });
  assert.equal(await worker.runOnce(Date.now() + 3_000), true);
  const drained = (await describe()).workerDeploymentVersionInfo;
  assert.equal(Number(drained.status), statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED);
  assert.equal(Number(drained.drainageInfo.status), temporal.api.enums.v1.VersionDrainageStatus.VERSION_DRAINAGE_STATUS_DRAINED);
});
