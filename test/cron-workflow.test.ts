import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  nextWorkflowCronTime,
  validateWorkflowCronSchedule,
  workflowCronBackoff,
} from '../src/history/cron-workflow.js';
import {
  command,
  decodePayloads,
  durationMs,
  enums,
  eventNames,
  seconds,
  status,
  timestampMs,
  withDriver,
} from './support/workflow-driver.js';

const instant = (value: string): number => Date.parse(value);
const sleep = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms));

test('Cron Workflows use the Temporal cron grammar and day matching', () => {
  const after = instant('2026-12-16T13:20:15.123Z');
  const cases: Array<[string, string]> = [
    ['* * * * *', '2026-12-16T13:21:00Z'],
    ['0 0 1 * MON', '2026-12-21T00:00:00Z'],
    ['0 0 */2 * MON', '2026-12-17T00:00:00Z'],
    ['0 0 ? * MON', '2026-12-21T00:00:00Z'],
    ['0 0 * JAN MON-FRI', '2027-01-01T00:00:00Z'],
    ['@daily', '2026-12-17T00:00:00Z'],
    ['@weekly', '2026-12-20T00:00:00Z'],
    ['@yearly', '2027-01-01T00:00:00Z'],
    ['@every 1.9s', '2026-12-16T13:20:16Z'],
    ['@every -3s', '2026-12-16T13:20:16Z'],
    ['TZ=Factory 0 0 * * *', '2026-12-17T00:00:00Z'],
    ['TZ=America/New_York 30 1 * * *', '2026-12-17T06:30:00Z'],
  ];
  for (const [schedule, expected] of cases) {
    assert.equal(nextWorkflowCronTime(schedule, after), instant(expected), schedule);
  }
  for (const schedule of ['* * * * * *', '0 0 * * 7', '@every 1d', '@every 2s/1s', '0 0 * * monday']) {
    assert.throws(() => validateWorkflowCronSchedule(schedule, after), /invalid CronSchedule\./, schedule);
  }
  assert.throws(() => validateWorkflowCronSchedule('0 0 31 2 *', after), /no time can be found/);
  assert.doesNotThrow(() => validateWorkflowCronSchedule('0 0 31 2 MON', after));
});

test('Cron backoff follows the previous execution time and rounds up to seconds', () => {
  const start = instant('2026-12-16T13:20:15.123Z');
  assert.equal(workflowCronBackoff('@every 5s', start, start), 5_000);
  assert.equal(workflowCronBackoff('@every 5s', start, start + 12_000), 3_000);
  assert.equal(workflowCronBackoff('* * * * *', start, start), 45_000);
  assert.equal(workflowCronBackoff('* * * * *', start, instant('2026-12-16T13:23:00Z')), 0);
});

test('Cron Workflows follow Temporal through daylight-saving transitions', () => {
  const cases: Array<[string, string, string]> = [
    ['TZ=Australia/Lord_Howe 0 2 * * *', '2026-04-04T12:00:00Z', '2026-04-05T15:30:00Z'],
    ['TZ=America/New_York 30 1 * * *', '2026-11-01T05:30:00Z', '2026-11-01T06:30:00Z'],
    ['TZ=America/New_York 30 2 * * *', '2026-03-08T06:59:59Z', '2026-03-09T06:30:00Z'],
    ['TZ=Europe/Berlin 30 2 * * *', '2026-10-25T00:30:00Z', '2026-10-25T01:30:00Z'],
    ['TZ=Pacific/Apia 0 0 * * *', '2011-12-29T11:00:00Z', '2011-12-30T10:00:00Z'],
  ];
  for (const [schedule, after, expected] of cases) {
    assert.equal(nextWorkflowCronTime(schedule, instant(after)), instant(expected), schedule);
  }
});

test('Cron runs wait for their first task and create a delayed successor', async () => {
  await withDriver('cron-workflow', async driver => {
    const runId = await driver.start('cron', { cronSchedule: '@every 1s' });
    const initial = await driver.history('cron', runId);
    assert.deepEqual(eventNames(initial), ['WORKFLOW_EXECUTION_STARTED']);
    assert.equal(durationMs(initial[0]!.workflowExecutionStartedEventAttributes.firstWorkflowTaskBackoff), 1_000);
    assert.equal(initial[0]!.workflowExecutionStartedEventAttributes.initiator,
      enums.ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE);
    const info = (await driver.describe('cron')).workflowExecutionInfo;
    assert.equal(timestampMs(info.executionTime) - timestampMs(info.startTime), 1_000);
    assert.equal(await driver.pollWorkflowTaskOrNone('cron-queue'), undefined);
    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    const task = await driver.pollWorkflowTask('cron-queue');
    await driver.completeWorkflowTask(task, [command.completeWorkflow('done')]);
    const closed = await driver.history('cron', runId);
    const successorId = String(closed.at(-1)!.workflowExecutionCompletedEventAttributes.newExecutionRunId);
    assert.ok(successorId);
    const successor = await driver.history('cron', successorId);
    assert.deepEqual(eventNames(successor), ['WORKFLOW_EXECUTION_STARTED']);
    const started = successor[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(started.continuedExecutionRunId, runId);
    assert.ok(durationMs(started.firstWorkflowTaskBackoff) >= 0);
    assert.equal(started.cronSchedule, '@every 1s');
    assert.deepEqual(decodePayloads(started.lastCompletionResult), ['done']);
    assert.equal(await driver.pollWorkflowTaskOrNone('cron-queue'), undefined);
    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    const nextTask = await driver.pollWorkflowTask('cron-queue');
    await driver.completeWorkflowTask(nextTask, [command.failWorkflow('failed')]);
    const failed = await driver.history('cron', successorId);
    const afterFailureId = String(failed.at(-1)!.workflowExecutionFailedEventAttributes.newExecutionRunId);
    const afterFailure = (await driver.history('cron', afterFailureId))[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(afterFailure.continuedFailure.message, 'failed');
    assert.deepEqual(decodePayloads(afterFailure.lastCompletionResult), ['done']);
  });
});

test('Signal-With-Start records the signal while a Cron Workflow waits', async () => {
  await withDriver('cron-signal', async driver => {
    const response = await driver.rpc('signalWithStartWorkflowExecution', {
      workflowId: 'cron-signal', workflowType: { name: 'test-workflow' },
      taskQueue: { name: 'cron-signal-queue' }, requestId: 'cron-signal-request',
      cronSchedule: '@every 1h', signalName: 'notify',
    });
    const events = await driver.history('cron-signal', String(response.runId));
    assert.deepEqual(eventNames(events), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_EXECUTION_SIGNALED']);
    assert.equal(durationMs(events[0]!.workflowExecutionStartedEventAttributes.firstWorkflowTaskBackoff), 3_600_000);
    assert.equal(await driver.pollWorkflowTaskOrNone('cron-signal-queue'), undefined);
  });
});

test('Execution timeout can close a Cron Workflow before its first task', async () => {
  await withDriver('cron-timeout', async driver => {
    const runId = await driver.start('cron-timeout', {
      cronSchedule: '@every 1h', workflowExecutionTimeout: seconds(1),
    });
    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    const events = await driver.history('cron-timeout', runId);
    assert.deepEqual(eventNames(events), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_EXECUTION_TIMED_OUT']);
    assert.equal(events[1]!.workflowExecutionTimedOutEventAttributes.newExecutionRunId, '');
  });
});

test('A run timeout continues the Cron Workflow with the timeout failure', async () => {
  await withDriver('cron-run-timeout', async driver => {
    const runId = await driver.start('cron-run-timeout', {
      cronSchedule: '@every 1s', workflowRunTimeout: seconds(2),
    });
    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    await sleep(2_100);
    await driver.harness.service.processDueTimers();
    const events = await driver.history('cron-run-timeout', runId);
    const timedOut = events.at(-1)!.workflowExecutionTimedOutEventAttributes;
    assert.ok(timedOut.newExecutionRunId);
    const next = (await driver.history('cron-run-timeout', String(timedOut.newExecutionRunId)))[0]!
      .workflowExecutionStartedEventAttributes;
    assert.equal(next.continuedExecutionRunId, runId);
    assert.equal(next.continuedFailure.message, 'workflow timeout');
    assert.equal(next.continuedFailure.timeoutFailureInfo.timeoutType,
      enums.TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE);
  });
});

test('Retries retain completion callbacks before the cron chain resumes', async t => {
  const previous = process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES;
  process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES = 'example.com';
  t.after(() => {
    if (previous === undefined) delete process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES;
    else process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES = previous;
  });
  await withDriver('cron-retry-callback', async driver => {
    const callback = { nexus: { url: 'https://example.com/completion' } };
    const runId = await driver.start('cron-retry', {
      cronSchedule: '@every 1s', completionCallbacks: [callback],
      retryPolicy: { initialInterval: seconds(1), maximumAttempts: 2 },
    });
    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    const task = await driver.pollWorkflowTask('cron-retry-queue');
    await driver.completeWorkflowTask(task, [command.failWorkflow('retry')]);
    const failed = await driver.history('cron-retry', runId);
    const retryId = String(failed.at(-1)!.workflowExecutionFailedEventAttributes.newExecutionRunId);
    const retry = (await driver.history('cron-retry', retryId))[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(retry.initiator, enums.ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_RETRY);
    assert.equal(retry.completionCallbacks[0].nexus.url, callback.nexus.url);
    const namespaceId = driver.harness.store.getNamespaceByName('cron-retry-callback')!.id;
    const deliveries = driver.harness.store.listCallbackDeliveries({ namespaceId, workflowId: 'cron-retry', runId: retryId },
      'workflow-closed');
    assert.equal(deliveries.length, 1);
    assert.equal(deliveries[0]!.state, 'standby');
    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    const retryTask = await driver.pollWorkflowTask('cron-retry-queue');
    await driver.completeWorkflowTask(retryTask, [command.failWorkflow('resume cron')]);
    const retried = await driver.history('cron-retry', retryId);
    const cronId = String(retried.at(-1)!.workflowExecutionFailedEventAttributes.newExecutionRunId);
    const cron = (await driver.history('cron-retry', cronId))[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(cron.initiator, enums.ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE);
    assert.equal(cron.completionCallbacks?.length ?? 0, 0);
  });
});

test('An invalid child cron fails the Workflow Task with Temporal details', async () => {
  await withDriver('child-cron-validation', async driver => {
    await driver.start('parent');
    const task = await driver.pollWorkflowTask('parent-queue');
    await assert.rejects(driver.completeWorkflowTask(task, [
      command.startChild('child', { namespace: 'child-cron-validation', cronSchedule: '* * * * * *' }),
    ]), error => {
      const rpc = error as { code: number; details: string };
      assert.equal(rpc.code, status.INVALID_ARGUMENT);
      assert.match(rpc.details, /^BadStartChildExecutionAttributes: invalid CronSchedule on StartChildWorkflowExecutionCommand:/);
      assert.match(rpc.details, /WorkflowId=child WorkflowType=child-workflow Namespace=child-cron-validation/);
      return true;
    });
  });
});

test('invalid Cron Workflows return Temporal validation errors', async () => {
  await withDriver('cron-validation', async driver => {
    for (const schedule of ['* * * * * *', '0 0 31 2 *']) {
      await assert.rejects(driver.startRaw(`invalid-${schedule}`, { cronSchedule: schedule }), error => {
        const rpc = error as { code: number; details: string };
        assert.equal(rpc.code, status.INVALID_ARGUMENT);
        assert.match(rpc.details, /invalid CronSchedule/);
        return true;
      });
    }
    await assert.rejects(driver.startRaw('conflict', { cronSchedule: '@daily', workflowStartDelay: seconds(1) }), error => {
      const rpc = error as { code: number; details: string };
      assert.equal(rpc.code, status.INVALID_ARGUMENT);
      assert.match(rpc.details, /CronSchedule and WorkflowStartDelay may not be used together/);
      return true;
    });
  });
});

test('retried and cron runs keep the priority, links and last completion result of the run before', async () => {
  await withDriver('cron-retry-fields', async driver => {
    const poll = async (taskQueue: string) => {
      const deadline = Date.now() + 15_000;
      while (Date.now() < deadline) {
        await driver.harness.service.processDueTimers();
        const task = await driver.pollWorkflowTaskOrNone(taskQueue);
        if (task) return task;
      }
      return assert.fail(`no workflow task on ${taskQueue}`);
    };
    const started = async (workflowId: string) =>
      (await driver.history(workflowId))[0]!.workflowExecutionStartedEventAttributes;
    const retryPolicy = { initialInterval: seconds(0.001), maximumAttempts: 2 };

    const priority = { priorityKey: 1, fairnessKey: 'k' };
    const links = [{ workflowEvent: { namespace: 'n', workflowId: 'caller', runId: 'r' } }];
    // An options update that sets no priority must not clear it.
    const attach = (workflowId: string) => driver.startRaw(workflowId, {
      workflowIdConflictPolicy: enums.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
      onConflictOptions: { attachRequestId: true },
    });
    await driver.start('prioritized', { retryPolicy, priority, links });
    await attach('prioritized');
    await driver.completeWorkflowTask(await poll('prioritized-queue'), [command.failWorkflow('boom')]);
    const retried = await started('prioritized');
    assert.equal(retried.attempt, 2);
    assert.deepEqual([retried.priority.priorityKey, retried.priority.fairnessKey], [1, 'k']);
    assert.equal((await driver.history('prioritized'))[0]!.links[0].workflowEvent.workflowId, 'caller');

    await driver.start('cron', { retryPolicy, cronSchedule: '@every 1s', priority });
    await attach('cron');
    await driver.completeWorkflowTask(await poll('cron-queue'), [command.completeWorkflow('R1')]);
    for (const expectedAttempt of [1, 2, 1]) {
      const task = await poll('cron-queue');
      const attributes = await started('cron');
      assert.equal(attributes.attempt, expectedAttempt);
      assert.equal(attributes.priority.fairnessKey, 'k');
      assert.deepEqual(decodePayloads(attributes.lastCompletionResult), ['R1']);
      await driver.completeWorkflowTask(task, [command.failWorkflow('boom')]);
    }
  });
});
