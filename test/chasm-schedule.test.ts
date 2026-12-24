import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { status } from '@grpc/grpc-js';
import { ChasmEngine } from '../src/chasm/engine.js';
import { ChasmRegistry } from '../src/chasm/registry.js';
import {
  createTemporalScheduleChasmLibrary,
  ScheduleChasmCoordinator,
  TEMPORAL_SCHEDULE_CHASM_ARCHETYPE,
} from '../src/chasm/schedule.js';
import { ChasmTaskWorker } from '../src/chasm/worker.js';
import { ScheduleService } from '../src/history/schedules/schedule-service.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';

function harness(t: TestContext, useChasm = true) {
  const raw = new SQLiteEventStore(':memory:', 'schedule-cluster');
  t.after(() => raw.close());
  const namespace = raw.ensureNamespace({
    id: 'schedule-namespace', name: 'default', description: '', ownerEmail: '',
    retentionSeconds: 86_400, createdAt: Date.now(),
  });
  const nativeStore = asyncifySQLiteEventStore(raw);
  const hooks: { beforeDeleteSchedule?: () => Promise<void>; afterDeleteSchedule?: (deleted: boolean) => void } = {};
  const store = new Proxy(nativeStore, {
    get(target, property, receiver) {
      if (property === 'deleteSchedule') return async (namespaceId: string, scheduleId: string, expectedConflictToken?: Uint8Array) => {
        await hooks.beforeDeleteSchedule?.();
        const deleted = await target.deleteSchedule(namespaceId, scheduleId, expectedConflictToken);
        hooks.afterDeleteSchedule?.(deleted);
        return deleted;
      };
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
  const registry = new ChasmRegistry();
  const library = createTemporalScheduleChasmLibrary();
  registry.registerLibrary(library.definition);
  const engine = new ChasmEngine(store, registry);
  const coordinator = new ScheduleChasmCoordinator(store, engine, registry);
  const starts: unknown[] = [];
  const service = new ScheduleService({
    store,
    clusterName: 'schedule-cluster',
    config: {
      scheduleSpecMaxIterations: () => 10_000,
      workflowExecutionLimitsForNamespace: () => ({
        maximumSignalsPerExecution: 10_000,
        blobSizeLimitWarnBytes: 512 * 1024,
        blobSizeLimitErrorBytes: 2 * 1024 * 1024,
        memoSizeLimitWarnBytes: 2 * 1024,
        memoSizeLimitErrorBytes: 2 * 1024 * 1024,
      }),
      chasmSchedulerTimeSkippingEnabledForNamespace: () => false,
      workflowTimeSkippingMaxSessionSkipCountForNamespace: () => 100,
    },
    async getNamespaceAsync(name) {
      if (name !== namespace.name) throw new Error('Unknown namespace');
      return namespace;
    },
    async validateSearchAttributePayloads() {},
    async mapSearchAttributePayloads(_id, value) { return value; },
    async startWorkflowExecutionFromProcessor(request) {
      starts.push(request);
      return { runId: `run-${starts.length}` };
    },
    async requestCancelWorkflowExecution() { throw new Error('Unexpected cancellation'); },
    async workflowCloseActivityWorkerCommandTasks() { return []; },
  });
  if (useChasm) service.setChasmCoordinator(coordinator);
  library.setTaskHandler(context => coordinator.handleTask(
    context, 'schedule-cluster', (record, now) => service.processDueScheduleFromChasm(record, now),
  ));
  const worker = new ChasmTaskWorker(store, engine, registry, { workerId: 'schedule-worker' });
  const create = (scheduleId: string, paused = false) => service.createSchedule({
    namespace: namespace.name,
    scheduleId,
    schedule: {
      spec: {},
      state: { paused },
      action: { startWorkflow: { workflowId: 'report', workflowType: { name: 'Report' }, taskQueue: { name: 'reports' } } },
    },
  });
  return { namespace, store, registry, library, engine, coordinator, service, worker, starts, create, hooks };
}

test('CHASM schedules page, fire, and recreate through their authoritative state', async t => {
  const h = harness(t);
  await h.create('alpha');
  await h.create('bravo', true);
  await h.create('user08');
  const original = (await h.coordinator.get(h.namespace.id, 'alpha'))!;
  assert.ok(original);
  assert.equal(await h.coordinator.count({ namespaceId: h.namespace.id, paused: true }), 1);
  const first = await h.service.listSchedules({ namespace: 'default', maximumPageSize: 2 }) as {
    schedules: Array<{ scheduleId: string }>; nextPageToken: Uint8Array;
  };
  assert.deepEqual(first.schedules.map(item => item.scheduleId), ['alpha', 'bravo']);
  assert.ok(first.nextPageToken.length > 0);
  const second = await h.service.listSchedules({
    namespace: 'default', maximumPageSize: 2, nextPageToken: first.nextPageToken,
  }) as { schedules: Array<{ scheduleId: string }> };
  assert.deepEqual(second.schedules.map(item => item.scheduleId), ['user08']);

  await h.service.patchSchedule({ namespace: 'default', scheduleId: 'alpha', requestId: 'trigger-1', patch: { triggerImmediately: {} } });
  const due = (await h.coordinator.get(h.namespace.id, 'alpha'))!;
  assert.ok(due.nextActionTime !== null);
  assert.equal(await h.coordinator.update(original, original.conflictToken), false, 'stale writes are rejected');
  assert.equal(await h.worker.runOnce(due.nextActionTime + 1), true);
  assert.equal(h.starts.length, 1);
  const advanced = (await h.coordinator.get(h.namespace.id, 'alpha'))!;
  assert.equal(advanced.actionCount, 1);
  assert.equal(advanced.nextActionTime, null);
  const projected = await h.store.getSchedule(h.namespace.id, 'alpha');
  assert.ok(projected);
  assert.deepEqual(Buffer.from(projected.conflictToken), Buffer.from(advanced.conflictToken));

  await h.service.deleteSchedule({ namespace: 'default', scheduleId: 'bravo' });
  assert.equal(await h.coordinator.get(h.namespace.id, 'bravo'), undefined);
  await assert.rejects(h.service.describeSchedule({ namespace: 'default', scheduleId: 'bravo' }),
    (error: { code?: number }) => error.code === status.NOT_FOUND);
  await h.create('bravo');
  assert.equal(await h.worker.runOnce(Date.now() + 1_000), true, 'the old run is deleted');
  assert.ok(await h.coordinator.get(h.namespace.id, 'bravo'), 'deleting an old run keeps its replacement');
  assert.ok(await h.store.getSchedule(h.namespace.id, 'bravo'));
});

test('CHASM schedule migration preserves newer state and repairs missing projections', async t => {
  const h = harness(t, false);
  await h.create('legacy');
  const legacy = (await h.store.getSchedule(h.namespace.id, 'legacy'))!;
  assert.equal(await h.coordinator.get(h.namespace.id, 'legacy'), undefined);

  h.service.setChasmCoordinator(h.coordinator);
  await h.service.migrateSchedulesToChasm();
  assert.ok(await h.coordinator.get(h.namespace.id, 'legacy'));
  await h.service.patchSchedule({ namespace: 'default', scheduleId: 'legacy', patch: { pause: 'maintenance' } });
  const current = (await h.coordinator.get(h.namespace.id, 'legacy'))!;
  assert.notDeepEqual(Buffer.from(current.conflictToken), Buffer.from(legacy.conflictToken));

  await h.coordinator.sync(legacy);
  assert.deepEqual(Buffer.from((await h.coordinator.get(h.namespace.id, 'legacy'))!.conflictToken), Buffer.from(current.conflictToken));
  await h.store.deleteSchedule(h.namespace.id, 'legacy');
  assert.equal(await h.store.getSchedule(h.namespace.id, 'legacy'), undefined);
  assert.equal(await h.service.reconcileSchedulesToChasm(), 1);
  assert.deepEqual(Buffer.from((await h.store.getSchedule(h.namespace.id, 'legacy'))!.conflictToken), Buffer.from(current.conflictToken));
  assert.equal(await h.coordinator.count({ namespaceId: h.namespace.id, paused: true }), 1);
  await h.service.patchSchedule({ namespace: 'default', scheduleId: 'legacy', patch: { unpause: 'ready' } });
  assert.equal(await h.coordinator.count({ namespaceId: h.namespace.id, paused: true }), 0);
  assert.equal((await h.coordinator.get(h.namespace.id, 'legacy'))?.paused, false);
});

test('deleting a CHASM schedule keeps a concurrently recreated projection', async t => {
  const h = harness(t);
  await h.create('alpha');
  h.hooks.beforeDeleteSchedule = async () => {
    delete h.hooks.beforeDeleteSchedule;
    await h.create('alpha');
  };
  h.hooks.afterDeleteSchedule = deleted => assert.equal(deleted, false, 'the replacement projection is protected');

  await h.service.deleteSchedule({ namespace: 'default', scheduleId: 'alpha' });
  assert.ok(await h.coordinator.get(h.namespace.id, 'alpha'));
  assert.ok(await h.store.getSchedule(h.namespace.id, 'alpha'));
});

test('projecting a deleted run repairs a concurrently recreated schedule', async t => {
  const h = harness(t);
  await h.create('alpha');
  const archetype = h.registry.componentByName(TEMPORAL_SCHEDULE_CHASM_ARCHETYPE)!.archetypeId;
  const current = (await h.store.getCurrentChasmExecution(h.namespace.id, 'alpha', archetype))!;
  await h.engine.deleteExecution({ key: current });
  h.hooks.beforeDeleteSchedule = async () => {
    delete h.hooks.beforeDeleteSchedule;
    await h.create('alpha');
  };
  h.hooks.afterDeleteSchedule = deleted => assert.equal(deleted, false, 'the replacement projection is protected');

  await h.coordinator.project(h.namespace.id, 'alpha');
  const replacement = await h.coordinator.get(h.namespace.id, 'alpha');
  assert.ok(replacement);
  const projection = await h.store.getSchedule(h.namespace.id, 'alpha');
  assert.ok(projection);
  assert.deepEqual(Buffer.from(projection.conflictToken), Buffer.from(replacement.conflictToken));
});

test('a retried CHASM start returns its original run after a replacement starts', async t => {
  const h = harness(t);
  await h.create('seed');
  const seed = (await h.coordinator.get(h.namespace.id, 'seed'))!;
  const input = { ...seed, scheduleId: 'retry' };
  const start = (requestId: string) => h.engine.startExecution({
    namespaceId: h.namespace.id, businessId: input.scheduleId,
    archetype: TEMPORAL_SCHEDULE_CHASM_ARCHETYPE, input, requestId,
  });
  const first = await start('first-request');
  await h.engine.deleteExecution({ key: first.execution });
  const second = await start('second-request');
  assert.notEqual(first.execution.runId, second.execution.runId);
  const retried = await start('first-request');
  assert.equal(retried.created, false);
  assert.equal(retried.execution.runId, first.execution.runId);
});

test('CHASM schedule state validates identity, encoding, and task generation', async t => {
  const h = harness(t);
  await h.create('alpha');
  await h.service.patchSchedule({ namespace: 'default', scheduleId: 'alpha', requestId: 'trigger-1', patch: { triggerImmediately: {} } });
  const registered = h.registry.componentByName(TEMPORAL_SCHEDULE_CHASM_ARCHETYPE)!;
  const current = (await h.store.getCurrentChasmExecution(h.namespace.id, 'alpha', registered.archetypeId))!;
  const state = await h.engine.readComponent<Parameters<NonNullable<typeof registered.definition.serializeState>>[0]>(current);
  const component = registered.definition;
  const encoded = component.serializeState!(state);
  assert.deepEqual(component.deserializeState!(encoded.data, encoded.encoding, current), state);
  assert.throws(() => component.deserializeState!(encoded.data, 'unknown', current), /encoding/);
  assert.throws(() => component.deserializeState!(encoded.data, encoded.encoding, { ...current, businessId: 'other' }), /identity/);
  const invalid = JSON.parse(new TextDecoder().decode(encoded.data)) as Record<string, unknown>;
  invalid.scheduledTransitionCount = -1;
  assert.throws(() => component.deserializeState!(new TextEncoder().encode(JSON.stringify(invalid)), encoded.encoding, current),
    /generation/);
  const task = (await h.store.listChasmTasks(current)).find(item => item.kind === 'side-effect')!;
  assert.ok(task);
  const definition = h.registry.taskById(task.taskTypeId)!.definition;
  const context = {
    key: current, componentRef: { key: current, path: [], initialTransitionCount: 1, lastUpdateTransitionCount: current.transitionCount },
    task, state, nodes: [], now: task.scheduledTime!, idempotencyKey: task.id,
  };
  assert.equal(definition.validate!(context), true);
  assert.equal(definition.validate!({ ...context, task: { ...task, transitionCount: task.transitionCount - 1 } }), false);
  assert.equal(definition.validate!({ ...context, task: { ...task, data: new TextEncoder().encode('invalid') } }), false);
});

test('schedule requests accept timestamps finer than a millisecond', async t => {
  const { service, namespace, create, coordinator, worker, starts } = harness(t);
  await create('precise');
  const trigger = { seconds: Date.UTC(2026, 0, 1) / 1000, nanos: 123_456_789 };
  await service.patchSchedule({ namespace: namespace.name, scheduleId: 'precise', requestId: 'trigger', patch: {
    triggerImmediately: { scheduledTime: trigger },
  } });
  await service.patchSchedule({ namespace: namespace.name, scheduleId: 'precise', requestId: 'backfill', patch: {
    backfillRequest: [{ startTime: { seconds: 10, nanos: 1 }, endTime: { seconds: 20, nanos: 999_999_999 } }],
  } });
  const record = (await coordinator.get(namespace.id, 'precise'))!;
  const pending = JSON.parse(record.manualActionsData).pending as Record<string, unknown>[];
  assert.equal(pending[0]!.scheduledTime, trigger.seconds * 1000 + 123);
  assert.deepEqual([pending[1]!.startTime, pending[1]!.endTime], [10_000, 20_999]);
  while (await worker.runOnce(record.nextActionTime!));
  assert.equal(starts.length, 1);

  const schedule = {
    spec: { interval: [{ interval: { seconds: 10 } }] },
    action: { startWorkflow: { workflowId: 'report', workflowType: { name: 'Report' }, taskQueue: { name: 'reports' } } },
  };
  await service.createSchedule({ namespace: namespace.name, scheduleId: 'initial', requestId: 'create', schedule, initialPatch: {
    triggerImmediately: { scheduledTime: trigger },
  } });
  assert.deepEqual(await service.listScheduleMatchingTimes({ namespace: namespace.name, scheduleId: 'initial',
    startTime: { seconds: 9, nanos: 1 }, endTime: { seconds: 20, nanos: 1 },
  }), { startTime: [{ seconds: 10, nanos: 0 }, { seconds: 20, nanos: 0 }] });
});

test('a schedule is created with its initial patch or not at all, once per request ID', async t => {
  const { service, namespace, coordinator, worker, starts } = harness(t);
  const request = (scheduleId: string, requestId?: string, initialPatch?: object) => ({
    namespace: namespace.name, scheduleId, ...(requestId === undefined ? {} : { requestId }), ...(initialPatch ? { initialPatch } : {}),
    schedule: {
      spec: {},
      action: { startWorkflow: { workflowId: 'report', workflowType: { name: 'Report' }, taskQueue: { name: 'reports' } } },
    },
  });
  for (const initialPatch of [
    { backfillRequest: [{ startTime: { seconds: 10 } }] },
    { backfillRequest: [{ startTime: { seconds: 20 }, endTime: { seconds: 10 } }] },
    { triggerImmediately: { scheduledTime: { seconds: 1, nanos: -1 } } },
  ]) {
    await assert.rejects(service.createSchedule(request('invalid', 'create', initialPatch)), { code: status.INVALID_ARGUMENT });
    assert.equal(await coordinator.get(namespace.id, 'invalid'), undefined);
  }

  const first = await service.createSchedule(request('nightly', 'create', { triggerImmediately: {} }));
  assert.deepEqual(await service.createSchedule(request('nightly', 'create', { triggerImmediately: {} })), first);
  while (await worker.runOnce((await coordinator.get(namespace.id, 'nightly'))!.nextActionTime ?? Date.now()));
  assert.equal(starts.length, 1);
  await service.createSchedule(request('nightly', 'create', { triggerImmediately: {} }));
  const record = (await coordinator.get(namespace.id, 'nightly'))!;
  assert.deepEqual([record.nextActionTime, record.actionCount], [null, 1], 'the retried request triggers nothing');
  for (const requestId of ['another', undefined]) {
    await assert.rejects(service.createSchedule(request('nightly', requestId)), { code: status.ALREADY_EXISTS });
  }
  await service.createSchedule(request('anonymous'));
  await assert.rejects(service.createSchedule(request('anonymous')), { code: status.ALREADY_EXISTS });

  await service.createSchedule(request('paused', 'create', { pause: 'later' }));
  const paused = await service.describeSchedule({ namespace: namespace.name, scheduleId: 'paused' }) as {
    schedule: { state: { paused: boolean; notes: string } };
  };
  assert.deepEqual([paused.schedule.state.paused, paused.schedule.state.notes], [true, 'later']);
});
