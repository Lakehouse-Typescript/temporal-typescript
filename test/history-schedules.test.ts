import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import type { NamespaceRecord, ScheduleRecord } from '../src/domain.js';
import type { ScheduleChasmCoordinator } from '../src/chasm/schedule.js';
import {
  ScheduleService,
  type ScheduleServiceDependencies,
  type ScheduleStore,
} from '../src/history/schedules/schedule-service.js';
import type { RpcRequest } from '../src/transport/grpc.js';

const namespace = {
  id: 'namespace-id',
  name: 'default',
  replicationConfig: { activeClusterName: 'active', clusters: ['active'] },
  customSearchAttributeAliases: {},
} as unknown as NamespaceRecord;

const hourly = {
  spec: { interval: [{ interval: { seconds: 3600 } }] },
  action: {
    startWorkflow: { workflowId: 'report', workflowType: { name: 'Report' }, taskQueue: { name: 'reports' } },
  },
};

/** A store fake that implements only what schedules may use and fails loudly on anything else. */
function fakeStore(overrides: Partial<ScheduleStore> = {}) {
  const schedules = new Map<string, ScheduleRecord>();
  const calls: string[] = [];
  const implemented: Partial<ScheduleStore> = {
    async getNamespaceById(id) {
      return id === namespace.id ? namespace : undefined;
    },
    async createSchedule(record) {
      if (schedules.has(record.scheduleId)) return false;
      schedules.set(record.scheduleId, record);
      return true;
    },
    async getSchedule(_namespaceId, scheduleId) {
      return schedules.get(scheduleId);
    },
    async updateSchedule(record, expectedConflictToken) {
      const current = schedules.get(record.scheduleId);
      if (!current || !Buffer.from(current.conflictToken).equals(Buffer.from(expectedConflictToken))) return false;
      schedules.set(record.scheduleId, record);
      return true;
    },
    async getWorkflowByStartRequest() {
      return undefined;
    },
    async getWorkflow() {
      return undefined;
    },
    ...overrides,
  };
  const store = new Proxy(implemented, {
    get(target, property: string) {
      const method = target[property as keyof ScheduleStore];
      if (!method) throw new Error(`unexpected store call: ${property}`);
      return (...args: unknown[]) => {
        calls.push(property);
        return (method as (...values: unknown[]) => unknown)(...args);
      };
    },
  }) as ScheduleStore;
  return { store, schedules, calls };
}

function scheduleService(store: ScheduleStore) {
  const started: RpcRequest[] = [];
  const deps: ScheduleServiceDependencies = {
    store,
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
    clusterName: 'active',
    async getNamespaceAsync(name) {
      if (name !== namespace.name) throw new Error(`unknown namespace ${String(name)}`);
      return namespace;
    },
    async validateSearchAttributePayloads() {},
    async mapSearchAttributePayloads(_namespaceId, value) {
      return value;
    },
    async startWorkflowExecutionFromProcessor(request) {
      started.push(request);
      return { runId: `run-${started.length}` };
    },
    async requestCancelWorkflowExecution() {
      throw new Error('not expected');
    },
    async workflowCloseActivityWorkerCommandTasks() {
      throw new Error('not expected');
    },
  };
  return { service: new ScheduleService(deps), started };
}

test('a created schedule is persisted through the store and described back', async () => {
  const { store, schedules } = fakeStore();
  const { service, started } = scheduleService(store);

  const created = await service.createSchedule({
    namespace: 'default', scheduleId: 'nightly', schedule: structuredClone(hourly),
  }) as { conflictToken: Uint8Array };

  const record = schedules.get('nightly');
  assert.ok(record);
  assert.deepEqual(Buffer.from(created.conflictToken), Buffer.from(record.conflictToken));
  assert.ok(record.nextActionTime !== null && record.nextActionTime > Date.now() - 1000);
  assert.equal(started.length, 0);

  const described = await service.describeSchedule({ namespace: 'default', scheduleId: 'nightly' }) as Record<string, any>;
  assert.equal(described.schedule.action.startWorkflow.workflowId, 'report');
  assert.equal(described.info.futureActionTimes.length, 10);

  await assert.rejects(
    service.createSchedule({ namespace: 'default', scheduleId: 'nightly', schedule: structuredClone(hourly) }),
    (error: { code?: number }) => error.code === status.ALREADY_EXISTS,
  );
});

test('an empty schedule can be triggered without an automatic occurrence', async () => {
  const { store, schedules } = fakeStore();
  const { service, started } = scheduleService(store);
  await service.createSchedule({
    namespace: 'default', scheduleId: 'manual', schedule: { ...structuredClone(hourly), spec: {} },
  });
  assert.equal(schedules.get('manual')!.nextActionTime, null);
  await service.patchSchedule({
    namespace: 'default', scheduleId: 'manual', requestId: 'trigger', patch: { triggerImmediately: {} },
  });
  const due = schedules.get('manual')!;
  assert.ok(due.nextActionTime !== null);
  assert.equal(await service.processDueScheduleFromChasm(due, due.nextActionTime), 1);
  assert.equal(started.length, 1);
  assert.equal(schedules.get('manual')!.nextActionTime, null);
});

test('a due schedule starts its workflow through the processor callback and advances its record', async () => {
  const { store, schedules } = fakeStore();
  const { service, started } = scheduleService(store);
  await service.createSchedule({ namespace: 'default', scheduleId: 'nightly', schedule: structuredClone(hourly) });
  const due = schedules.get('nightly')!;
  const dueAt = due.nextActionTime!;

  assert.equal(await service.processDueScheduleFromChasm(due, dueAt), 1);

  assert.equal(started.length, 1);
  const request = started[0]!;
  assert.equal(request.namespace, 'default');
  assert.equal(request.requestId, `schedule/nightly/scheduled-${due.nextScheduledTime}`);
  assert.match(String(request.workflowId), /^report-\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/);
  const advanced = schedules.get('nightly')!;
  assert.equal(advanced.actionCount, 1);
  assert.notDeepEqual(Buffer.from(advanced.conflictToken), Buffer.from(due.conflictToken));
  assert.equal(advanced.nextScheduledTime, due.nextScheduledTime! + 3_600_000);
});

test('a stale conflict token or a namespace active elsewhere does not fire the schedule', async () => {
  const { store, schedules } = fakeStore();
  const { service, started } = scheduleService(store);
  await service.createSchedule({ namespace: 'default', scheduleId: 'nightly', schedule: structuredClone(hourly) });
  const due = schedules.get('nightly')!;

  const stale = { ...due, conflictToken: new Uint8Array(16) };
  assert.equal(await service.processDueScheduleFromChasm(stale, due.nextActionTime!), 0);

  const passive = scheduleService(fakeStore({
    async getNamespaceById() {
      return { ...namespace, replicationConfig: { ...namespace.replicationConfig, activeClusterName: 'other' } };
    },
    async getSchedule() {
      return due;
    },
  }).store);
  assert.equal(await passive.service.processDueScheduleFromChasm(due, due.nextActionTime!), 0);

  assert.equal(started.length + passive.started.length, 0);
  assert.equal(schedules.get('nightly'), due);
});

test('with a CHASM coordinator installed, schedule records bypass the store', async () => {
  const { store, calls } = fakeStore();
  const { service } = scheduleService(store);
  const coordinated = new Map<string, ScheduleRecord>();
  service.setChasmCoordinator({
    async create(record: ScheduleRecord) {
      coordinated.set(record.scheduleId, record);
      return true;
    },
    async get(_namespaceId: string, scheduleId: string) {
      return coordinated.get(scheduleId);
    },
  } as unknown as ScheduleChasmCoordinator);

  await service.createSchedule({ namespace: 'default', scheduleId: 'nightly', schedule: structuredClone(hourly) });

  assert.ok(coordinated.has('nightly'));
  assert.ok(!calls.includes('createSchedule'));
  assert.ok(!calls.includes('getSchedule'));
});
