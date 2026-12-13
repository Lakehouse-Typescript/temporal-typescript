import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SQLiteEventStore, asyncifySQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { ChasmConcurrentUpdateError, ChasmEngine } from '../src/chasm/engine.js';
import { ChasmRegistry } from '../src/chasm/registry.js';
import { ChasmTaskWorker } from '../src/chasm/worker.js';
import { WorkerControllerService } from '../src/worker-controller/service.js';
import {
  WorkerComputeProviderRegistry,
  type WorkerComputeProvider,
  type WorkerControllerRequestContext,
} from '../src/worker-controller/providers.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';
import type { ChasmExecutionKey, NamespaceRecord, WorkerDeploymentVersionRecord } from '../src/domain.js';

const NAMESPACE_ID = 'worker-controller-namespace';
const computeConfig = { scalingGroups: { main: { provider: { type: 'fake-invoke' } } } };

interface Harness {
  service: WorkerControllerService;
  engine: ChasmEngine;
  worker: ChasmTaskWorker;
  key: ChasmExecutionKey;
  businessId: string;
  invocations: WorkerControllerRequestContext[];
  provider: { fail: boolean };
  config: { enabled: boolean };
  namespace: NamespaceRecord;
  startedAt: number;
}

interface ServiceInternals {
  componentArchetypeId: number;
  ensureInstance(
    namespace: NamespaceRecord,
    version: WorkerDeploymentVersionRecord,
    computeConfig: Record<string, unknown>,
    businessId: string,
    now: number,
  ): Promise<void>;
}

async function harness(): Promise<Harness> {
  const raw = new SQLiteEventStore(':memory:', 'worker-controller-cluster');
  const namespace = raw.ensureNamespace({
    id: NAMESPACE_ID,
    name: 'worker-controller',
    description: '',
    ownerEmail: '',
    retentionSeconds: 86_400,
    createdAt: Date.now(),
  });
  const store = asyncifySQLiteEventStore(raw);
  const registry = new ChasmRegistry();
  const engine = new ChasmEngine(store, registry);
  const invocations: WorkerControllerRequestContext[] = [];
  const providerState = { fail: false };
  const provider: WorkerComputeProvider = {
    type: 'fake-invoke',
    launchStrategy: 'invocation',
    validateConfig: async () => undefined,
    invokeWorker: async (_config, context) => {
      invocations.push(context);
      if (providerState.fail) throw new Error('provider rejected the invocation');
    },
  };
  const providers = new WorkerComputeProviderRegistry();
  providers.register(provider);
  const config = { enabled: true };
  const configProvider = {
    workerControllerEnabledForNamespace: () => config.enabled,
    workerControllerEnabledComputeProvidersForNamespace: () => ['fake-invoke'],
    workerControllerEnabledScalingAlgorithms: () => ['no-sync'],
    workerControllerMaxInstancesForNamespace: () => 10,
  } as unknown as WorkflowTaskCompletionPaginationConfigProvider;
  const service = new WorkerControllerService(
    store, engine, registry, providers, configProvider,
    async () => ({ approximateBacklogCount: 5, approximateBacklogAgeMs: 1_000, tasksAddRate: 1, tasksDispatchRate: 0 }),
    'worker-controller-cluster',
  );
  const businessId = 'worker-controller-test';
  const startedAt = Date.now();
  const started = await engine.startExecution({
    namespaceId: NAMESPACE_ID,
    businessId,
    archetype: (service as unknown as ServiceInternals).componentArchetypeId,
    input: {
      namespaceId: NAMESPACE_ID,
      namespaceName: namespace.name,
      deploymentName: 'deployment',
      buildId: 'build',
      computeConfig,
      queues: [{ taskQueue: 'queue', taskQueueType: 2 }],
      lastInvokedAt: {},
      scalerStatus: {},
      lastTaskArrivalAtByQueue: {},
      taskArrivalRevisionByQueue: {},
      lastObservedTaskArrivalRevision: 0,
    },
    now: startedAt,
  });
  const key = {
    namespaceId: NAMESPACE_ID,
    businessId,
    archetypeId: started.execution.archetypeId,
    runId: started.execution.runId,
  };
  const worker = new ChasmTaskWorker(store, engine, registry, { workerId: 'test-worker' });
  return {
    service, engine, worker, key, businessId, invocations, provider: providerState, config, namespace, startedAt,
  };
}

async function quietly<T>(operation: () => Promise<T>): Promise<T> {
  const originalError = console.error;
  const originalWarn = console.warn;
  console.error = () => undefined;
  console.warn = () => undefined;
  try {
    return await operation();
  } finally {
    console.error = originalError;
    console.warn = originalWarn;
  }
}

test('a reconcile retried after invoking a worker does not invoke it again', async () => {
  const h = await harness();
  const updateComponent = h.engine.updateComponent.bind(h.engine);
  let failReconciled = true;
  h.engine.updateComponent = (async (input: Parameters<ChasmEngine['updateComponent']>[0]) => {
    if (failReconciled && (input.event as { type?: string }).type === 'reconciled') {
      failReconciled = false;
      throw new Error('process crashed before recording the reconcile');
    }
    return updateComponent(input);
  }) as ChasmEngine['updateComponent'];

  await assert.rejects(h.worker.runOnce(h.startedAt), /process crashed/);
  assert.equal(h.invocations.length, 1);
  assert.ok(h.invocations[0]!.idempotencyKey, 'providers receive a stable idempotency key');

  assert.equal(await h.worker.runOnce(h.startedAt + 5_000), true);
  assert.equal(h.invocations.length, 1, 'the retry must not launch a second worker');
  const state = await h.engine.readComponent<Record<string, any>>(h.key);
  assert.equal(state.lastInvokedAt.main, h.startedAt);
  assert.deepEqual(state.invocationIntents, {});
});

test('a reconcile retried after the provider rejected the invocation invokes again', async () => {
  const h = await harness();
  h.provider.fail = true;
  await assert.rejects(h.worker.runOnce(h.startedAt), /provider rejected/);
  h.provider.fail = false;
  assert.equal(await h.worker.runOnce(h.startedAt + 5_000), true);
  assert.equal(h.invocations.length, 2);
  assert.equal(h.invocations[0]!.idempotencyKey, h.invocations[1]!.idempotencyKey);
});

test('task-added signals are retried when they race with another instance update', async () => {
  const h = await harness();
  const updateComponent = h.engine.updateComponent.bind(h.engine);
  let conflicts = 2;
  h.engine.updateComponent = (async (input: Parameters<ChasmEngine['updateComponent']>[0]) => {
    if (conflicts > 0) {
      conflicts -= 1;
      throw new ChasmConcurrentUpdateError(h.key);
    }
    return updateComponent(input);
  }) as ChasmEngine['updateComponent'];
  assert.equal(await h.service.signalTaskAddedForInstance(NAMESPACE_ID, h.businessId, 'queue', 2), true);
  const state = await h.engine.readComponent<Record<string, any>>(h.key);
  assert.equal(state.taskArrivalRevision, 1);
});

test('a reconcile is not dropped while the namespace is disabled: the instance is retired instead', async () => {
  const h = await harness();
  h.config.enabled = false;
  assert.equal(await h.worker.runOnce(h.startedAt), true);
  assert.equal(h.invocations.length, 0);
  const execution = await h.engine.getExecution(h.key);
  assert.notEqual(execution.state, 'running', 'the disabled instance is deleted so re-enabling recreates it');
});

async function loseReconcileChain(h: Harness): Promise<number> {
  assert.equal(await h.worker.runOnce(h.startedAt), true);
  assert.equal(h.invocations.length, 1);
  const state = await h.engine.readComponent<Record<string, any>>(h.key);
  // The next reconcile task is dropped without running, as when it exhausted its retries.
  const dropAll = new ChasmTaskWorker(
    (h.worker as unknown as { store: ConstructorParameters<typeof ChasmTaskWorker>[0] }).store,
    { processClaimedTask: async () => { throw new Error('reconcile keeps failing'); } } as unknown as ChasmEngine,
    (h.worker as unknown as { registry: ChasmRegistry }).registry,
    { workerId: 'test-worker', maxAttempts: 1 },
  );
  assert.equal(await quietly(() => dropAll.runOnce(Number(state.nextRunAt))), true);
  const lostAt = Number(state.nextRunAt) + 10 * 60_000;
  assert.equal(await h.worker.runOnce(lostAt), false, 'no reconcile is scheduled any more');
  return lostAt;
}

test('a task arriving for an instance whose reconcile chain was lost schedules a new reconcile', async () => {
  const h = await harness();
  const lostAt = await loseReconcileChain(h);
  assert.equal(await h.service.signalTaskAddedForInstance(NAMESPACE_ID, h.businessId, 'queue', 2, undefined, lostAt), true);
  assert.equal(await h.worker.runOnce(lostAt), true);
  assert.equal(h.invocations.length, 2);
});

test('a lost reconcile chain is restarted by the instance watchdog', async () => {
  const h = await harness();
  const lostAt = await loseReconcileChain(h);
  await quietly(() => (h.service as unknown as ServiceInternals).ensureInstance(
    h.namespace,
    { deploymentName: 'deployment', buildId: 'build' } as WorkerDeploymentVersionRecord,
    computeConfig,
    h.businessId,
    lostAt,
  ));
  assert.equal(await h.worker.runOnce(lostAt), true, 'the watchdog scheduled a fresh reconcile');
  assert.equal(h.invocations.length, 2);
});
