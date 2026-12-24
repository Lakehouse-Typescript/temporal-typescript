import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ChasmEngine } from '../src/chasm/engine.js';
import { ChasmRegistry } from '../src/chasm/registry.js';
import { createTemporalScheduleChasmLibrary, ScheduleChasmCoordinator } from '../src/chasm/schedule.js';
import { ChasmTaskWorker } from '../src/chasm/worker.js';
import type { ScheduleRecord } from '../src/domain.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from './support/in-process-service.js';
import { command, decodePayloads, registerNamespace, WorkflowDriver } from './support/workflow-driver.js';

const { ScheduleOverlapPolicy } = temporal.api.enums.v1;
const namespace = 'schedule-run-outcomes';

interface DescribedInfo {
  actionCount: unknown;
  overlapSkipped: unknown;
  invalidScheduleError: string;
  runningWorkflows: { workflowId: string; runId: string }[];
  recentActions: { startWorkflowResult: { workflowId: string } }[];
}

interface ScheduleHarness {
  driver: WorkflowDriver;
  /** Runs before the next history read, which is how a schedule pass inspects a closed run. */
  beforeHistoryRead(action: () => Promise<void>): void;
  record(scheduleId: string): Promise<ScheduleRecord>;
  /** Runs the schedule's fire task at the time it is due, or late by the given time. */
  fire(scheduleId: string, lateByMs?: number): Promise<void>;
  recordOutcomes(): Promise<void>;
  create(scheduleId: string, schedule?: Record<string, unknown>, startWorkflow?: Record<string, unknown>): Promise<void>;
  describe(scheduleId: string): Promise<{ paused: boolean; notes: string; info: DescribedInfo }>;
}

/** Production wiring: CHASM tasks fire schedules, and a separate pass records the outcomes of the runs they started. */
async function withSchedules(body: (harness: ScheduleHarness) => Promise<void>): Promise<void> {
  let store!: NativeAsyncEventStore;
  let onHistoryRead: (() => Promise<void>) | undefined;
  const service = await startInProcessService(inner => store = new Proxy(inner, {
    get(target, property, receiver) {
      const value = Reflect.get(target, property, receiver) as unknown;
      if (property !== 'listHistory') return value;
      return async (...args: unknown[]) => {
        const action = onHistoryRead;
        onHistoryRead = undefined;
        await action?.();
        return (value as (...values: unknown[]) => unknown).apply(target, args);
      };
    },
  }));
  try {
    const registry = new ChasmRegistry();
    const library = createTemporalScheduleChasmLibrary();
    registry.registerLibrary(library.definition);
    const engine = new ChasmEngine(store, registry);
    const coordinator = new ScheduleChasmCoordinator(store, engine, registry);
    service.service.setScheduleChasmCoordinator(coordinator);
    library.setTaskHandler(context => coordinator.handleTask(context, 'test-cluster',
      (record, now) => service.service.processDueScheduleFromChasm(record, now)));
    const worker = new ChasmTaskWorker(store, engine, registry, { workerId: 'schedule-worker' });
    await registerNamespace(service, namespace);
    const driver = new WorkflowDriver(service, namespace);
    const namespaceId = String((await driver.rpc('describeNamespace', {})).namespaceInfo.id);
    const record = async (scheduleId: string) => (await coordinator.get(namespaceId, scheduleId))!;
    await body({
      driver,
      record,
      beforeHistoryRead: action => { onHistoryRead = action; },
      async fire(scheduleId, lateByMs = 0) {
        const dueAt = (await record(scheduleId)).nextActionTime;
        assert.ok(dueAt !== null, 'the schedule has a next action');
        for (let task = 0; task < 20 && await worker.runOnce(dueAt + lateByMs); task++);
      },
      recordOutcomes: () => service.service.processScheduleExecutionOutcomes(),
      async create(scheduleId, schedule = {}, startWorkflow = {}) {
        await driver.rpc('createSchedule', { scheduleId, requestId: scheduleId, schedule: {
          spec: { interval: [{ interval: { seconds: 60 } }] },
          action: { startWorkflow: {
            workflowId: scheduleId, workflowType: { name: 'Report' }, taskQueue: { name: `${scheduleId}-queue` }, ...startWorkflow,
          } },
          ...schedule,
        } });
      },
      async describe(scheduleId) {
        const { schedule, info } = await driver.rpc('describeSchedule', { scheduleId });
        return { paused: schedule.state.paused, notes: schedule.state.notes, info };
      },
    });
  } finally {
    await service.close();
  }
}

test('a fire that sees a failed run before the outcome pass pauses the schedule instead of starting again', async () => {
  await withSchedules(async ({ driver, create, fire, describe, recordOutcomes }) => {
    for (const overlapPolicy of [
      ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP, ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
      ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
    ]) {
      const id = `pause-${overlapPolicy}`;
      await create(id, { policies: { overlapPolicy, pauseOnFailure: true } });
      await fire(id);
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(`${id}-queue`), [command.failWorkflow('boom')]);
      await fire(id);
      await recordOutcomes();
      const { paused, notes, info } = await describe(id);
      assert.deepEqual([paused, notes, String(info.actionCount), info.runningWorkflows.length],
        [true, 'Paused after workflow failure', '1', 0], id);
    }
  });
});

test('a fire that sees a completed run before the outcome pass hands its result to the next run', async () => {
  await withSchedules(async ({ driver, create, fire }) => {
    await create('report');
    await fire('report');
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('report-queue'), [command.completeWorkflow('result-1')]);
    await fire('report');
    const second = await driver.pollWorkflowTask('report-queue');
    const started = second.history.events[0].workflowExecutionStartedEventAttributes;
    assert.deepEqual(decodePayloads(started.lastCompletionResult), ['result-1']);
    await driver.completeWorkflowTask(second, [command.failWorkflow('boom')]);
    await fire('report');
    const third = (await driver.pollWorkflowTask('report-queue')).history.events[0].workflowExecutionStartedEventAttributes;
    assert.deepEqual(decodePayloads(third.lastCompletionResult), ['result-1']);
    assert.equal(third.continuedFailure.message, 'boom');
  });
});

test('SKIP does not start beside a run that is being retried', async () => {
  await withSchedules(async ({ driver, create, fire, describe }) => {
    await create('retrying', { policies: { pauseOnFailure: true } },
      { retryPolicy: { initialInterval: { seconds: 30 }, maximumAttempts: 5 } });
    await fire('retrying');
    const [first] = (await describe('retrying')).info.runningWorkflows;
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('retrying-queue'), [command.failWorkflow('try again')]);
    await fire('retrying');
    const { paused, info } = await describe('retrying');
    assert.deepEqual([paused, String(info.actionCount), String(info.overlapSkipped)], [false, '1', '1']);
    assert.equal(info.runningWorkflows.length, 1);
    assert.equal(info.runningWorkflows[0]!.workflowId, first!.workflowId);
    assert.notEqual(info.runningWorkflows[0]!.runId, first!.runId, 'the schedule follows the retry');
  });
});

test('a closed run seen by the outcome pass and the fire task at once is recorded once', async () => {
  await withSchedules(async ({ driver, create, fire, describe, record, recordOutcomes, beforeHistoryRead }) => {
    for (const [outcome, winner] of [
      ['fail', 'outcomes'], ['fail', 'fire'], ['complete', 'outcomes'], ['complete', 'fire'],
    ] as const) {
      const id = `${outcome}-${winner}`;
      await create(id, { policies: { pauseOnFailure: true } });
      await fire(id);
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(`${id}-queue`),
        [outcome === 'fail' ? command.failWorkflow('boom') : command.completeWorkflow('result-1')]);
      // One pass runs completely while the other, having read the same schedule record, inspects the closed run.
      const [first, second] = winner === 'outcomes'
        ? [recordOutcomes, () => fire(id)] : [() => fire(id), recordOutcomes];
      beforeHistoryRead(first);
      await second();
      if ((await record(id)).actionCount === 1 && outcome === 'complete') await fire(id);
      await recordOutcomes();
      const { paused, info } = await describe(id);
      assert.deepEqual([paused, String(info.actionCount), info.runningWorkflows.length],
        outcome === 'fail' ? [true, '1', 0] : [false, '2', 1], id);
      if (outcome === 'complete') {
        const next = await driver.pollWorkflowTask(`${id}-queue`);
        assert.deepEqual(decodePayloads(
          next.history.events[0].workflowExecutionStartedEventAttributes.lastCompletionResult), ['result-1'], id);
        assert.equal(next.workflowExecution.runId, info.runningWorkflows[0]!.runId, id);
      }
    }
  });
});

test('an occurrence whose workflow ID is taken is reported and the schedule moves on', async () => {
  await withSchedules(async ({ driver, create, fire, describe, record }) => {
    await create('taken', { policies: { overlapPolicy: ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL } });
    const workflowIdAt = (time: number) => `taken-${new Date(time).toISOString().replace('.000Z', 'Z')}`;
    const first = (await record('taken')).nextScheduledTime!;
    await driver.start(workflowIdAt(first), { taskQueue: 'other' });
    await fire('taken');
    const refused = await describe('taken');
    assert.match(refused.info.invalidScheduleError, /already/i);
    assert.equal(String(refused.info.actionCount), '0');
    assert.equal((await record('taken')).nextScheduledTime, first + 60_000);
    await fire('taken');
    const { info } = await describe('taken');
    assert.deepEqual([info.invalidScheduleError, String(info.actionCount), info.runningWorkflows[0]!.workflowId],
      ['', '1', workflowIdAt(first + 60_000)]);

    const day = Date.UTC(2026, 0, 1);
    await driver.start(workflowIdAt(day), { taskQueue: 'other' });
    await driver.rpc('patchSchedule', { scheduleId: 'taken', requestId: 'backfill', patch: { backfillRequest: [{
      startTime: { seconds: day / 1000 }, endTime: { seconds: day / 1000 + 120 },
    }] } });
    await fire('taken');
    const started = (await describe('taken')).info.recentActions.map(action => action.startWorkflowResult.workflowId);
    assert.deepEqual(started.slice(1), [workflowIdAt(day + 60_000), workflowIdAt(day + 120_000)]);
    assert.deepEqual(JSON.parse((await record('taken')).manualActionsData).pending, []);
  });
});

test('CANCEL_OTHER and TERMINATE_OTHER start only the latest of the occurrences that became due', async () => {
  await withSchedules(async ({ driver, create, fire, record, describe }) => {
    const minutes = 60_000;
    // The longer backlog takes more than one pass.
    for (const [id, overlapPolicy, overdue] of [
      ['cancel', ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER, 5],
      ['terminate', ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER, 300],
    ] as const) {
      await create(id, { policies: { overlapPolicy } });
      const firstDue = (await record(id)).nextActionTime!;
      await fire(id);
      const first = (await describe(id)).info.runningWorkflows[0]!;
      // More occurrences become due before the schedule is processed again.
      await fire(id, (overdue - 1) * minutes);
      if (id === 'cancel') {
        assert.deepEqual((await describe(id)).info.runningWorkflows, [first], 'the next run waits for the first one to close');
        await driver.completeWorkflowTask(await driver.pollWorkflowTask(`${id}-queue`), [command.cancelWorkflow()]);
        await fire(id);
      }
      const { info } = await describe(id);
      assert.equal(Number(info.actionCount), 2, id);
      assert.equal(info.runningWorkflows.length, 1, id);
      assert.notEqual(info.runningWorkflows[0]!.runId, first.runId);
      assert.equal(info.runningWorkflows[0]!.workflowId, `${id}-${new Date(firstDue + overdue * minutes).toISOString().replace('.000Z', 'Z')}`);
      const running = await driver.describe(info.runningWorkflows[0]!.workflowId);
      assert.equal(running.workflowExtendedInfo.cancelRequested, false, id);
      assert.equal((await record(id)).nextScheduledTime, firstDue + (overdue + 1) * minutes);
    }
  });
});
