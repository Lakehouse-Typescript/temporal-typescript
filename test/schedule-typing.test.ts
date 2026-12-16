import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import type { NamespaceRecord, ScheduleRecord, WorkflowRecord } from '../src/domain.js';
import { temporal } from '../src/temporal-proto.js';
import {
  jitteredScheduleTime,
  matchingScheduleTimes,
  nextScheduleTime,
  normalizeScheduleSpec,
} from '../src/history/schedule-engine.js';
import {
  ScheduleService,
  type ScheduleServiceDependencies,
  type ScheduleStore,
} from '../src/history/schedules/schedule-service.js';
import type {
  ScheduledWorkflowCancelRequest,
  ScheduledWorkflowStartRequest,
  ScheduleSpecMessage,
} from '../src/history/schedules/schedule-types.js';
import { encodeMessage } from '../src/history/workflow-service-helpers.js';
import { startInProcessService } from './support/in-process-service.js';

const namespace = {
  id: 'namespace-id',
  name: 'default',
  replicationConfig: { activeClusterName: 'active', clusters: ['active'] },
  customSearchAttributeAliases: {},
} as unknown as NamespaceRecord;

function scheduleHarness(runningWorkflows: Set<string>) {
  const schedules = new Map<string, ScheduleRecord>();
  const store: Partial<ScheduleStore> = {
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
    async getWorkflow(key) {
      if (!runningWorkflows.has(`${key.workflowId}/${key.runId}`)) return undefined;
      return { ...key, status: 'running' } as WorkflowRecord;
    },
  };
  const started: ScheduledWorkflowStartRequest[] = [];
  const cancelled: ScheduledWorkflowCancelRequest[] = [];
  const deps: ScheduleServiceDependencies = {
    store: store as ScheduleStore,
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
    async getNamespaceAsync() {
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
    async requestCancelWorkflowExecution(request) {
      cancelled.push(request);
      return {};
    },
    async workflowCloseActivityWorkerCommandTasks() {
      throw new Error('not expected');
    },
  };
  return { service: new ScheduleService(deps), schedules, started, cancelled };
}

function hourlySchedule(overlapPolicy?: number) {
  return {
    spec: { interval: [{ interval: { seconds: 3600 } }] },
    action: {
      startWorkflow: { workflowId: 'report', workflowType: { name: 'Report' }, taskQueue: { name: 'reports' } },
    },
    ...(overlapPolicy === undefined ? {} : { policies: { overlapPolicy } }),
  };
}

test('a scheduled start carries TemporalScheduledById and TemporalScheduledStartTime as Payload messages', async () => {
  const { service, schedules, started } = scheduleHarness(new Set());
  await service.createSchedule({ namespace: 'default', scheduleId: 'nightly', schedule: hourlySchedule() });
  const due = schedules.get('nightly')!;

  assert.equal(await service.processDueScheduleFromChasm(due, due.nextActionTime!), 1);

  // The request is encoded before it is persisted or routed to another History host, so the indexed
  // fields must survive a protobuf round trip; encoded Payload bytes in their place came back empty.
  const searchAttributes = started[0]!.searchAttributes;
  const decoded = temporal.api.common.v1.SearchAttributes.decode(
    encodeMessage(temporal.api.common.v1.SearchAttributes, searchAttributes ?? {}),
  );
  const scheduledBy = decoded.indexedFields.TemporalScheduledById;
  const scheduledStart = decoded.indexedFields.TemporalScheduledStartTime;
  assert.equal(Buffer.from(scheduledBy?.metadata?.encoding ?? []).toString(), 'json/plain');
  assert.equal(JSON.parse(Buffer.from(scheduledBy?.data ?? []).toString()), 'nightly');
  const nominalStart = new Date(Math.floor(due.nextScheduledTime! / 1000) * 1000).toISOString().replace('.000Z', 'Z');
  assert.equal(JSON.parse(Buffer.from(scheduledStart?.data ?? []).toString()), nominalStart);
});

test('a workflow started by a schedule is visible with its scheduled-by search attributes', async () => {
  const server = await startInProcessService();
  try {
    await server.rpc('registerNamespace', {
      namespace: 'schedule-typing', workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    await server.rpc('createSchedule', {
      namespace: 'schedule-typing', scheduleId: 'scheduled-by', requestId: 'create', schedule: hourlySchedule(),
    });
    await server.rpc('patchSchedule', {
      namespace: 'schedule-typing', scheduleId: 'scheduled-by', requestId: 'trigger', patch: { triggerImmediately: {} },
    });
    let execution: { workflowId?: string; runId?: string } | undefined;
    for (let attempt = 0; attempt < 50 && !execution; attempt++) {
      await server.service.processDueSchedules();
      const described = await server.rpc('describeSchedule', { namespace: 'schedule-typing', scheduleId: 'scheduled-by' });
      execution = described.info?.recentActions?.[0]?.startWorkflowResult;
      if (!execution) await new Promise(resolve => setTimeout(resolve, 100));
    }
    assert.ok(execution, 'the triggered schedule should start a workflow');

    const workflow = await server.rpc('describeWorkflowExecution', { namespace: 'schedule-typing', execution });
    const fields = workflow.workflowExecutionInfo.searchAttributes?.indexedFields ?? {};
    assert.equal(JSON.parse(Buffer.from(fields.TemporalScheduledById?.data ?? []).toString()), 'scheduled-by');
    assert.match(JSON.parse(Buffer.from(fields.TemporalScheduledStartTime?.data ?? []).toString()),
      /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/);
  } finally {
    await server.close();
  }
});

test('overlap policy CANCEL_OTHER names the running workflow in the proto workflowExecution field', async () => {
  const running = new Set<string>();
  const { service, schedules, started, cancelled } = scheduleHarness(running);
  const cancelOther = temporal.api.enums.v1.ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER;
  await service.createSchedule({ namespace: 'default', scheduleId: 'nightly', schedule: hourlySchedule(cancelOther) });
  const first = schedules.get('nightly')!;
  assert.equal(await service.processDueScheduleFromChasm(first, first.nextActionTime!), 1);
  const workflowId = String(started[0]!.workflowId);
  running.add(`${workflowId}/run-1`);

  const second = schedules.get('nightly')!;
  assert.equal(await service.processDueScheduleFromChasm(second, second.nextActionTime!), 1);

  assert.equal(cancelled.length, 1);
  const request = cancelled[0]!;
  assert.equal(request.namespace, 'default');
  assert.equal(Object.hasOwn(request, 'execution'), false);
  const cancelType = temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest;
  const decoded = cancelType.decode(encodeMessage(cancelType, request));
  assert.deepEqual({ ...decoded.workflowExecution }, { workflowId, runId: 'run-1' });
});

test('schedule spec computation reads int64 fields decoded as Long the same as plain numbers', () => {
  const normalized = normalizeScheduleSpec({
    interval: [{ interval: { seconds: 5400 }, phase: { seconds: 900 } }],
    jitter: { seconds: 30 },
  });
  const specType = temporal.api.schedule.v1.ScheduleSpec;
  const decoded: ScheduleSpecMessage = specType.decode(encodeMessage(specType, normalized));
  assert.equal(typeof decoded.interval?.[0]?.interval?.seconds, 'object', 'protobufjs decodes int64 as Long');

  const after = Date.UTC(2030, 0, 1, 12, 34, 56);
  const next = nextScheduleTime(normalized, after);
  assert.ok(next !== undefined);
  assert.equal(nextScheduleTime(decoded, after), next);
  assert.deepEqual(matchingScheduleTimes(decoded, after, after + 86_400_000),
    matchingScheduleTimes(normalized, after, after + 86_400_000));
  assert.equal(jitteredScheduleTime(decoded, next, undefined, 'seed'),
    jitteredScheduleTime(normalized, next, undefined, 'seed'));
});

test('null calendar fields are treated as unset instead of failing the spec', () => {
  const withNulls = normalizeScheduleSpec({
    calendar: [{ hour: '5', minute: null, second: null, dayOfMonth: null, month: null, year: null, dayOfWeek: null }],
  });
  const withoutNulls = normalizeScheduleSpec({ calendar: [{ hour: '5' }] });
  assert.deepEqual(withNulls.structuredCalendar, withoutNulls.structuredCalendar);
});

test('computing times for a Schedule without a spec is rejected as an invalid argument', () => {
  for (const spec of [null, undefined]) {
    assert.throws(() => nextScheduleTime(spec, Date.now()),
      (error: { code?: number; message?: string }) =>
        error.code === status.INVALID_ARGUMENT && error.message === 'schedule.spec is required');
  }
});
