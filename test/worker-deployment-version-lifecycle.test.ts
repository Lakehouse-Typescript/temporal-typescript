import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { ChasmEngine } from '../src/chasm/engine.js';
import { ChasmRegistry } from '../src/chasm/registry.js';
import { ChasmTaskWorker } from '../src/chasm/worker.js';
import type { WorkerDeploymentVersionRecord } from '../src/domain.js';
import { timestamp } from '../src/history/events.js';
import {
  WorkerDeploymentVersionLifecycleService,
  workerDeploymentVersionLifecycleComponentName,
} from '../src/history/worker-deployment-version-lifecycle.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { temporal } from '../src/temporal-proto.js';

const statuses = temporal.api.enums.v1.WorkerDeploymentVersionStatus;
const drainage = temporal.api.enums.v1.VersionDrainageStatus;

function harness(t: TestContext, hasOutstandingWorkflows: () => Promise<boolean>) {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const raw = new SQLiteEventStore(':memory:', 'test-cluster');
  t.after(() => raw.close());
  const namespace = raw.ensureNamespace({
    id: 'namespace-id', name: 'default', description: '', ownerEmail: '',
    retentionSeconds: 86_400, createdAt: now,
  });
  const store = asyncifySQLiteEventStore(raw);
  const registry = new ChasmRegistry();
  const engine = new ChasmEngine(store, registry);
  const intervals = { drainageVisibilityGraceMs: 1_000, drainageRefreshIntervalMs: 2_000 };
  const lifecycle = new WorkerDeploymentVersionLifecycleService(
    store, engine, registry, hasOutstandingWorkflows, 'test-cluster',
    () => intervals,
  );
  const worker = new ChasmTaskWorker(store, engine, registry, { workerId: 'drainage-worker' });
  const record: WorkerDeploymentVersionRecord = {
    namespaceId: namespace.id, deploymentName: 'orders', buildId: 'v1', createRequestId: 'create-v1', createdAt: now,
    infoData: temporal.api.deployment.v1.WorkerDeploymentVersionInfo.encode({
      status: statuses.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE,
    }).finish(),
  };
  const drainingInfo = () => ({
    status: drainage.VERSION_DRAINAGE_STATUS_DRAINING,
    lastChangedTime: timestamp(now),
    lastCheckedTime: timestamp(now),
  });
  return {
    lifecycle, worker, record, drainingInfo, intervals, engine,
    async execution() {
      const archetype = registry.componentByName(workerDeploymentVersionLifecycleComponentName)!.archetypeId;
      const execution = await store.getCurrentChasmExecution(
        record.namespaceId, `worker-deployment-version:${JSON.stringify([record.deploymentName, record.buildId])}`, archetype,
      );
      assert.ok(execution);
      return execution;
    },
    get now() { return now; },
    advance(ms: number) { now += ms; },
    state: () => lifecycle.stateFor(record),
  };
}

test('drainage checks respect the grace period, refresh interval, and completed status', async t => {
  let calls = 0;
  const h = harness(t, async () => ++calls === 1);
  const originalInfo = h.drainingInfo();
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, originalInfo, 1);
  assert.equal(await h.worker.runOnce(), false);
  h.advance(999);
  assert.equal(await h.worker.runOnce(), false);
  h.advance(1);
  assert.equal(await h.worker.runOnce(), true);
  let state = (await h.state())!;
  assert.equal(calls, 1);
  assert.equal(state.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING);
  assert.deepEqual(state.drainageInfo?.lastChangedTime, originalInfo.lastChangedTime);
  assert.deepEqual(state.drainageInfo?.lastCheckedTime, timestamp(h.now));
  h.advance(1_999);
  assert.equal(await h.worker.runOnce(), false);
  h.advance(1);
  assert.equal(await h.worker.runOnce(), true);
  state = (await h.state())!;
  assert.equal(calls, 2);
  assert.equal(state.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED);
  assert.equal(state.drainageInfo?.status, drainage.VERSION_DRAINAGE_STATUS_DRAINED);
  assert.deepEqual(state.drainageInfo?.lastChangedTime, timestamp(h.now));
  assert.deepEqual(state.drainageInfo?.lastCheckedTime, timestamp(h.now));
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, originalInfo, 2);
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED);
  h.advance(5_000);
  assert.equal(await h.worker.runOnce(), false);
});

test('a drainage check from an earlier routing period cannot finish a newer one', { timeout: 5_000 }, async t => {
  let entered!: () => void;
  let release!: (result: boolean) => void;
  const started = new Promise<void>(resolve => { entered = resolve; });
  const result = new Promise<boolean>(resolve => { release = resolve; });
  const h = harness(t, async () => { entered(); return result; });
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, h.drainingInfo(), 1);
  h.advance(1_000);
  const pending = h.worker.runOnce();
  await Promise.race([started, pending.then(() => { throw new Error('Drainage check did not start'); })]);
  try {
    await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, undefined, 2);
    h.advance(1_000);
    const newInfo = h.drainingInfo();
    await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, newInfo, 3);
    release(false);
    assert.equal(await pending, true);
    const state = (await h.state())!;
    assert.equal(state.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING);
    assert.deepEqual(state.drainageInfo?.lastChangedTime, newInfo.lastChangedTime);
    assert.deepEqual(state.drainageInfo?.lastCheckedTime, newInfo.lastCheckedTime);
  } finally {
    release(false);
    await pending;
  }
});

test('reactivation is revisioned and stale tasks cannot change an active version', async t => {
  let calls = 0;
  const h = harness(t, async () => { calls++; return false; });
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, h.drainingInfo(), 1);
  h.advance(1_000);
  await h.worker.runOnce();
  await h.lifecycle.reactivate(h.record, 5);
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING);
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, undefined, 2);
  await h.lifecycle.reactivate(h.record, 6);
  h.advance(1_000);
  await h.worker.runOnce();
  const state = (await h.state())!;
  assert.equal(state.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT);
  assert.equal(state.highestReactivationRevision, 5);
  assert.equal(state.drainageInfo, undefined);
  assert.equal(calls, 1);
});

test('updated intervals replace pending checks and recovery recreates the next check', async t => {
  let calls = 0;
  const h = harness(t, async () => ++calls === 1);
  const info = h.drainingInfo();
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, info, 1);
  h.advance(500);
  h.intervals.drainageVisibilityGraceMs = 3_000;
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, info, 1);
  h.advance(500);
  assert.equal(await h.worker.runOnce(), true);
  assert.equal(calls, 0);
  h.advance(2_000);
  assert.equal(await h.worker.runOnce(), true);
  assert.equal(calls, 1);
  assert.equal(await h.engine.refreshExecutionTasks(await h.execution()), true);
  h.advance(2_000);
  while (await h.worker.runOnce()) { /* Discard superseded checks. */ }
  assert.equal(calls, 2);
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED);
  await h.lifecycle.reactivate(h.record, 7);
  h.advance(3_000);
  assert.equal(await h.worker.runOnce(), true);
  await h.lifecycle.reactivate(h.record, 7);
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED);
  await h.lifecycle.reactivate(h.record, 8);
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING);
});

test('a newer drainage period replaces an unobserved routing transition', async t => {
  let calls = 0;
  const h = harness(t, async () => { calls++; return false; });
  const original = h.drainingInfo();
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, original, 1);
  h.advance(500);
  const newer = h.drainingInfo();
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, newer, 3);
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, undefined, 2);
  h.advance(500);
  assert.equal(await h.worker.runOnce(), true);
  assert.equal(calls, 0);
  h.advance(500);
  assert.equal(await h.worker.runOnce(), true);
  assert.equal(calls, 1);
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED);
});

test('a delayed routing update can reveal a new period after a previous check completed', async t => {
  let calls = 0;
  const h = harness(t, async () => { calls++; return false; });
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, h.drainingInfo(), 1);
  h.advance(500);
  const newer = h.drainingInfo();
  h.advance(500);
  await h.worker.runOnce();
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED);
  h.advance(500);
  await h.lifecycle.reconcileRoutingState(h.record, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, newer, 3);
  assert.equal((await h.state())?.status, statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING);
  assert.equal(await h.worker.runOnce(), true);
  assert.equal(calls, 2);
});
