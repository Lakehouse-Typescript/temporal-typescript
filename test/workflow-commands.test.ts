import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { ServiceError } from '@grpc/grpc-js';
import {
  command,
  CommandType,
  decodePayload,
  decodePayloads,
  durationMs,
  enums,
  eventNames,
  expectRpcError,
  jsonPayload,
  jsonPayloads,
  status,
  timestampMs,
  withDriver,
  type RpcResponse,
  type WorkflowDriver,
} from './support/workflow-driver.js';

// Behavior of RespondWorkflowTaskCompleted commands, asserted against the Go Temporal server's
// semantics (service/history/api/respondworkflowtaskcompleted).

const {
  CancelExternalWorkflowExecutionFailedCause,
  ContinueAsNewInitiator,
  IndexedValueType,
  RetryState,
  SignalExternalWorkflowExecutionFailedCause,
  WorkflowExecutionStatus,
  WorkflowTaskFailedCause,
} = enums;
const causeNames = WorkflowTaskFailedCause as unknown as Record<number, string>;

const FIRST_TASK = ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED'];

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function eventById(events: readonly RpcResponse[], eventId: number): RpcResponse {
  const found = events.find(event => Number(event.eventId) === eventId);
  assert.ok(found, `event ${eventId} exists`);
  return found;
}

async function signal(driver: WorkflowDriver, workflowId: string, signalName = 'wake'): Promise<void> {
  await driver.rpc('signalWorkflowExecution', {
    workflowExecution: { workflowId }, signalName, identity: 'test-client',
    requestId: `signal-${workflowId}-${signalName}`,
  });
}

async function startAndPoll(driver: WorkflowDriver, workflowId: string): Promise<{ runId: string; task: RpcResponse }> {
  const runId = await driver.start(workflowId);
  return { runId, task: await driver.pollWorkflowTask(`${workflowId}-queue`) };
}

/**
 * Completes a task with commands the server must reject. Go Temporal fails the workflow task and
 * answers the worker with INVALID_ARGUMENT; that answer is pinned by its own todo test below, so
 * this helper accepts either answer and lets the caller assert the recorded history.
 */
async function completeRejected(
  driver: WorkflowDriver,
  task: RpcResponse,
  commands: Array<Record<string, unknown>>,
): Promise<void> {
  try {
    await driver.completeWorkflowTask(task, commands);
  } catch (error) {
    if ((error as ServiceError).code !== status.INVALID_ARGUMENT) throw error;
  }
}

/** Asserts that the first workflow task failed with `cause` and a retry was scheduled. */
async function assertFirstTaskFailed(
  driver: WorkflowDriver,
  workflowId: string,
  cause: number,
  message?: RegExp,
): Promise<void> {
  const events = await driver.history(workflowId);
  assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED'],
    'the rejected commands are dropped and a retry is scheduled');
  assert.equal(Number(events[4]!.workflowTaskScheduledEventAttributes.attempt), 2);
  const failed = events[3]!.workflowTaskFailedEventAttributes;
  assert.equal(causeNames[failed.cause], causeNames[cause]);
  assert.equal(Number(failed.scheduledEventId), 2);
  assert.equal(Number(failed.startedEventId), 3);
  assert.equal(failed.identity, 'workflow-worker');
  assert.ok(failed.failure?.serverFailureInfo, 'the failure is a server failure');
  if (message) assert.match(String(failed.failure.message), message);
  const described = await driver.describe(workflowId);
  assert.equal(described.workflowExecutionInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
}

test('START_TIMER records TIMER_STARTED, and the due timer fires TIMER_FIRED and a new workflow task', async () => {
  await withDriver('timers', async driver => {
    const { task } = await startAndPoll(driver, 'timer-fire');
    const armedAt = Date.now();
    await driver.completeWorkflowTask(task, [command.startTimer('nap', 1)]);

    let events = await driver.history('timer-fire');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED']);
    const started = events[4]!.timerStartedEventAttributes;
    assert.equal(started.timerId, 'nap');
    assert.equal(durationMs(started.startToFireTimeout), 1_000);
    assert.equal(Number(started.workflowTaskCompletedEventId), 4);
    assert.equal(await driver.pollWorkflowTaskOrNone('timer-fire-queue'), undefined, 'a pending timer schedules no task');

    await driver.harness.service.processDueTimers();
    // Only meaningful if the pass finished before the timer could have become due (slow machines skip it).
    if (Date.now() < armedAt + 1_000) {
      assert.equal((await driver.history('timer-fire')).length, 5, 'the timer does not fire before it is due');
    }

    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    events = await driver.history('timer-fire');
    assert.deepEqual(eventNames(events).slice(5), ['TIMER_FIRED', 'WORKFLOW_TASK_SCHEDULED']);
    const fired = events[5]!.timerFiredEventAttributes;
    assert.equal(fired.timerId, 'nap');
    assert.equal(Number(fired.startedEventId), 5);

    const next = await driver.pollWorkflowTask('timer-fire-queue');
    assert.equal(Number(next.previousStartedEventId), 3);
    assert.equal(Number(next.startedEventId), 8);
    assert.deepEqual(eventNames(next.history.events).slice(-3),
      ['TIMER_FIRED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
  });
});

test('CANCEL_TIMER records TIMER_CANCELED and the canceled timer never fires', async () => {
  await withDriver('timers', async driver => {
    const { task } = await startAndPoll(driver, 'timer-cancel');
    await driver.completeWorkflowTask(task, [command.startTimer('nap', 1)]);
    await signal(driver, 'timer-cancel');
    const second = await driver.pollWorkflowTask('timer-cancel-queue');
    await driver.completeWorkflowTask(second, [command.cancelTimer('nap')]);

    const expected = [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED', 'WORKFLOW_EXECUTION_SIGNALED',
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED', 'TIMER_CANCELED'];
    const events = await driver.history('timer-cancel');
    assert.deepEqual(eventNames(events), expected);
    const canceled = events[9]!.timerCanceledEventAttributes;
    assert.equal(canceled.timerId, 'nap');
    assert.equal(Number(canceled.startedEventId), 5);
    assert.equal(Number(canceled.workflowTaskCompletedEventId), 9);

    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    assert.deepEqual(await driver.historyNames('timer-cancel'), expected, 'the canceled timer never fires');
    assert.equal(await driver.pollWorkflowTaskOrNone('timer-cancel-queue'), undefined);
  });
});

test('invalid timer commands fail the workflow task: duplicate ID and canceling a timer that is not pending', async () => {
  await withDriver('timers', async driver => {
    const { task } = await startAndPoll(driver, 'timer-dup');
    await completeRejected(driver, task, [command.startTimer('nap', 60), command.startTimer('nap', 60)]);
    await assertFirstTaskFailed(driver, 'timer-dup',
      WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_START_TIMER_DUPLICATE_ID, /nap/);

    const { task: cancelTask } = await startAndPoll(driver, 'timer-unknown');
    await completeRejected(driver, cancelTask, [command.cancelTimer('never-started')]);
    await assertFirstTaskFailed(driver, 'timer-unknown',
      WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CANCEL_TIMER_ATTRIBUTES, /never-started/);
  });
});

test('TIMER_CANCELED records the identity of the worker that canceled the timer', async () => {
  await withDriver('timers', async driver => {
    const { task } = await startAndPoll(driver, 'timer-cancel-identity');
    await driver.completeWorkflowTask(task, [command.startTimer('nap', 60)], { forceCreateNewWorkflowTask: true });
    const second = await driver.pollWorkflowTask('timer-cancel-identity-queue');
    await driver.completeWorkflowTask(second, [command.cancelTimer('nap')], { identity: 'canceling-worker' });
    const events = await driver.history('timer-cancel-identity');
    assert.equal(eventNames(events).at(-1), 'TIMER_CANCELED');
    assert.equal(events.at(-1)!.timerCanceledEventAttributes.identity, 'canceling-worker');
  });
});

test('a command that fails validation is answered with INVALID_ARGUMENT after the task is failed', async () => {
  await withDriver('timers', async driver => {
    const { task } = await startAndPoll(driver, 'timer-dup-rpc');
    await expectRpcError(driver.completeWorkflowTask(task, [command.startTimer('nap', 60), command.startTimer('nap', 60)]),
      status.INVALID_ARGUMENT);
    await assertFirstTaskFailed(driver, 'timer-dup-rpc',
      WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_START_TIMER_DUPLICATE_ID);
  });
});

test('a workflow task failed by a bad command is retried as a transient attempt 2 that is written on completion', async () => {
  await withDriver('timers', async driver => {
    const { task } = await startAndPoll(driver, 'retry');
    await completeRejected(driver, task, [command.cancelTimer('never-started')]);

    const retry = await driver.pollWorkflowTask('retry-queue');
    assert.equal(retry.attempt, 2);
    assert.equal(Number(retry.startedEventId), 6);
    assert.deepEqual(eventNames(retry.history.events),
      [...FIRST_TASK, 'WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);

    await driver.completeWorkflowTask(retry, [command.completeWorkflow('recovered')]);
    assert.deepEqual(await driver.historyNames('retry'), [...FIRST_TASK, 'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_COMPLETED']);
  });
});

test('RECORD_MARKER records MARKER_RECORDED with its name, details and header', async () => {
  await withDriver('markers', async driver => {
    const { task } = await startAndPoll(driver, 'marker');
    await driver.completeWorkflowTask(task, [{
      commandType: CommandType.COMMAND_TYPE_RECORD_MARKER,
      recordMarkerCommandAttributes: {
        markerName: 'Version',
        details: { 'change-id': jsonPayloads('payments-v2'), version: jsonPayloads(3) },
        header: { fields: { trace: jsonPayload('abc') } },
      },
    }]);

    const events = await driver.history('marker');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'MARKER_RECORDED']);
    const marker = events[4]!.markerRecordedEventAttributes;
    assert.equal(marker.markerName, 'Version');
    assert.equal(Number(marker.workflowTaskCompletedEventId), 4);
    assert.deepEqual(Object.keys(marker.details).sort(), ['change-id', 'version']);
    assert.deepEqual(decodePayloads(marker.details['change-id']), ['payments-v2']);
    assert.deepEqual(decodePayloads(marker.details.version), [3]);
    assert.equal(decodePayload(marker.header.fields.trace), 'abc');
    assert.equal(await driver.pollWorkflowTaskOrNone('marker-queue'), undefined, 'a marker alone schedules no task');
  });
});

test('COMPLETE_WORKFLOW_EXECUTION closes the run as COMPLETED with the result', async () => {
  await withDriver('terminal', async driver => {
    const { runId, task } = await startAndPoll(driver, 'complete');
    const response = await driver.completeWorkflowTask(task, [command.completeWorkflow({ total: 42 })]);
    assert.equal(response.workflowTask, null, 'a closed run returns no next workflow task');

    const events = await driver.history('complete');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_COMPLETED']);
    const completed = events[4]!.workflowExecutionCompletedEventAttributes;
    assert.deepEqual(decodePayloads(completed.result), [{ total: 42 }]);
    assert.equal(Number(completed.workflowTaskCompletedEventId), 4);
    assert.equal(completed.newExecutionRunId, '');

    const info = (await driver.describe('complete')).workflowExecutionInfo;
    assert.equal(info.execution.runId, runId);
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.ok(timestampMs(info.closeTime) >= timestampMs(info.startTime), 'closeTime is set');
    assert.equal(Number(info.historyLength), 5);
    assert.equal(await driver.pollWorkflowTaskOrNone('complete-queue'), undefined);
  });
});

test('FAIL_WORKFLOW_EXECUTION closes the run as FAILED with the failure and no retry', async () => {
  await withDriver('terminal', async driver => {
    const { task } = await startAndPoll(driver, 'fail');
    await driver.completeWorkflowTask(task, [command.failWorkflow('card declined')]);

    const events = await driver.history('fail');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_FAILED']);
    const failed = events[4]!.workflowExecutionFailedEventAttributes;
    assert.equal(failed.failure.message, 'card declined');
    assert.equal(failed.failure.applicationFailureInfo.type, 'TestFailure');
    assert.equal(failed.retryState, RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET);
    assert.equal(Number(failed.workflowTaskCompletedEventId), 4);
    assert.equal(failed.newExecutionRunId, '');

    const info = (await driver.describe('fail')).workflowExecutionInfo;
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED);
    assert.ok(timestampMs(info.closeTime) > 0, 'closeTime is set');
  });
});

test('CANCEL_WORKFLOW_EXECUTION closes the run as CANCELED even without a cancel request', async () => {
  await withDriver('terminal', async driver => {
    const { task } = await startAndPoll(driver, 'cancel');
    await driver.completeWorkflowTask(task, [{
      commandType: CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
      cancelWorkflowExecutionCommandAttributes: { details: jsonPayloads('cleaned up') },
    }]);

    const events = await driver.history('cancel');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_CANCELED']);
    const canceled = events[4]!.workflowExecutionCanceledEventAttributes;
    assert.deepEqual(decodePayloads(canceled.details), ['cleaned up']);
    assert.equal(Number(canceled.workflowTaskCompletedEventId), 4);
    const info = (await driver.describe('cancel')).workflowExecutionInfo;
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED);
  });
});

test('a command after a close command is rejected with INVALID_ARGUMENT and nothing is recorded', async () => {
  await withDriver('terminal', async driver => {
    const cases: Array<[string, Array<Record<string, unknown>>]> = [
      ['timer-after-complete', [command.completeWorkflow('done'), command.startTimer('late', 5)]],
      ['fail-after-complete', [command.completeWorkflow('done'), command.failWorkflow('second close')]],
    ];
    for (const [workflowId, commands] of cases) {
      const { task } = await startAndPoll(driver, workflowId);
      await expectRpcError(driver.completeWorkflowTask(task, commands), status.INVALID_ARGUMENT,
        /must be the last command/);
      assert.deepEqual(await driver.historyNames(workflowId), FIRST_TASK, `${workflowId}: no events are recorded`);
      const info = (await driver.describe(workflowId)).workflowExecutionInfo;
      assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING, `${workflowId} stays running`);
    }
  });
});

test('closing while a signal arrived after the task started fails the task with UNHANDLED_COMMAND', async () => {
  await withDriver('terminal', async driver => {
    const { task } = await startAndPoll(driver, 'unhandled');
    await signal(driver, 'unhandled', 'late-signal');
    await completeRejected(driver, task, [command.completeWorkflow('too early')]);

    // The signal is buffered while the task runs and appended after WORKFLOW_TASK_FAILED when this close is rejected.
    // Assert the task failure and signal event references here.
    const events = await driver.history('unhandled');
    const names = eventNames(events);
    assert.deepEqual(names.slice(0, 3), FIRST_TASK);
    assert.equal(names.filter(name => name === 'WORKFLOW_TASK_FAILED').length, 1);
    assert.equal(names.filter(name => name === 'WORKFLOW_EXECUTION_SIGNALED').length, 1);
    assert.ok(!names.includes('WORKFLOW_TASK_COMPLETED') && !names.includes('WORKFLOW_EXECUTION_COMPLETED'),
      'the close command is not applied');
    const failed = events.find(event => event.workflowTaskFailedEventAttributes)!.workflowTaskFailedEventAttributes;
    assert.equal(causeNames[failed.cause], 'WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND');
    assert.equal(Number(failed.scheduledEventId), 2);
    assert.equal(Number(failed.startedEventId), 3);
    const info = (await driver.describe('unhandled')).workflowExecutionInfo;
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
  });
});

test('after UNHANDLED_COMMAND the worker gets INVALID_ARGUMENT and a fresh attempt-1 task carrying the signal', async () => {
  await withDriver('terminal', async driver => {
    const { task } = await startAndPoll(driver, 'unhandled-retry');
    await signal(driver, 'unhandled-retry', 'late-signal');
    await expectRpcError(driver.completeWorkflowTask(task, [command.completeWorkflow('too early')]),
      status.INVALID_ARGUMENT, /UnhandledCommand|UNHANDLED_COMMAND/i);

    // The signal is new input, so the next task is a normal attempt-1 task, not a transient retry.
    assert.equal((await driver.historyNames('unhandled-retry')).at(-1), 'WORKFLOW_TASK_SCHEDULED');
    const retry = await driver.pollWorkflowTask('unhandled-retry-queue');
    assert.equal(retry.attempt, 1);
    assert.ok(eventNames(retry.history.events).includes('WORKFLOW_EXECUTION_SIGNALED'));
    await driver.completeWorkflowTask(retry, [command.completeWorkflow('done')]);
    const info = (await driver.describe('unhandled-retry')).workflowExecutionInfo;
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
  });
});

test('invalid SCHEDULE_ACTIVITY_TASK attributes and duplicate activity IDs fail the workflow task', async () => {
  await withDriver('activities', async driver => {
    const badAttributes = WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES;
    const cases: Array<[string, Array<Record<string, unknown>>, number, RegExp]> = [
      ['no-activity-id', [command.recordMarker('before'), command.scheduleActivity('')], badAttributes, /activityId/i],
      ['no-activity-type', [command.scheduleActivity('a1', { activityType: { name: '' } })], badAttributes,
        /activityType/i],
      ['no-timeouts', [command.scheduleActivity('a1', { scheduleToCloseTimeout: null, startToCloseTimeout: null })],
        badAttributes, /timeout/i],
      ['duplicate-id', [command.scheduleActivity('charge'), command.scheduleActivity('charge')],
        WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_SCHEDULE_ACTIVITY_DUPLICATE_ID, /charge/],
    ];
    for (const [workflowId, commands, cause, message] of cases) {
      const { task } = await startAndPoll(driver, workflowId);
      await completeRejected(driver, task, commands);
      await assertFirstTaskFailed(driver, workflowId, cause, message);
    }
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined, 'no activity was dispatched');
  });
});

test('an activity without a task queue runs on the workflow task queue with normalized timeouts', async () => {
  await withDriver('activities', async driver => {
    const { task } = await startAndPoll(driver, 'activity-default-queue');
    await driver.completeWorkflowTask(task, [command.scheduleActivity('ship', {
      taskQueue: null, scheduleToCloseTimeout: { seconds: 60 }, startToCloseTimeout: { seconds: 90 },
    })]);

    const events = await driver.history('activity-default-queue');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'ACTIVITY_TASK_SCHEDULED']);
    const scheduled = events[4]!.activityTaskScheduledEventAttributes;
    assert.equal(scheduled.activityId, 'ship');
    assert.equal(scheduled.taskQueue.name, 'activity-default-queue-queue');
    assert.equal(Number(scheduled.workflowTaskCompletedEventId), 4);
    assert.equal(durationMs(scheduled.scheduleToCloseTimeout), 60_000);
    assert.equal(durationMs(scheduled.startToCloseTimeout), 60_000, 'start-to-close is capped by schedule-to-close');
    assert.equal(durationMs(scheduled.scheduleToStartTimeout), 60_000, 'schedule-to-start defaults to schedule-to-close');

    const activity = await driver.pollActivityTask('activity-default-queue-queue');
    assert.equal(activity.activityId, 'ship');
    assert.equal(Number(activity.scheduledEventId), 5);
  });
});

test('UPSERT_WORKFLOW_SEARCH_ATTRIBUTES records the event and describe and visibility reflect the value', async () => {
  await withDriver('search', async driver => {
    const namespace = await driver.rpc('describeNamespace', {});
    driver.harness.store.addCustomSearchAttributes(String(namespace.namespaceInfo.id), {
      CustomKeywordField: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
    });
    const { task } = await startAndPoll(driver, 'upsert');
    await driver.completeWorkflowTask(task, [command.upsertSearchAttributes({ CustomKeywordField: jsonPayload('gold') })]);

    const events = await driver.history('upsert');
    assert.deepEqual(eventNames(events),
      [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'UPSERT_WORKFLOW_SEARCH_ATTRIBUTES']);
    const upserted = events[4]!.upsertWorkflowSearchAttributesEventAttributes;
    assert.equal(Number(upserted.workflowTaskCompletedEventId), 4);
    assert.equal(decodePayload(upserted.searchAttributes.indexedFields.CustomKeywordField), 'gold');

    const info = (await driver.describe('upsert')).workflowExecutionInfo;
    assert.equal(decodePayload(info.searchAttributes.indexedFields.CustomKeywordField), 'gold');
    const matching = await driver.rpc('listWorkflowExecutions', { query: `CustomKeywordField = 'gold'` });
    assert.deepEqual(matching.executions.map((execution: RpcResponse) => execution.execution.workflowId), ['upsert']);
    const other = await driver.rpc('listWorkflowExecutions', { query: `CustomKeywordField = 'silver'` });
    assert.deepEqual(other.executions, []);
  });
});

test('upserting an unregistered or mistyped search attribute fails the task with BAD_SEARCH_ATTRIBUTES', async () => {
  await withDriver('search', async driver => {
    const namespace = await driver.rpc('describeNamespace', {});
    driver.harness.store.addCustomSearchAttributes(String(namespace.namespaceInfo.id), {
      CustomIntField: IndexedValueType.INDEXED_VALUE_TYPE_INT,
    });
    const cases: Array<[string, Record<string, unknown>, RegExp]> = [
      ['upsert-unknown', { NoSuchAttribute: jsonPayload('x') }, /NoSuchAttribute/],
      ['upsert-mistyped', { CustomIntField: jsonPayload('not a number') }, /CustomIntField/],
    ];
    for (const [workflowId, fields, message] of cases) {
      const { task } = await startAndPoll(driver, workflowId);
      await completeRejected(driver, task, [command.upsertSearchAttributes(fields)]);
      await assertFirstTaskFailed(driver, workflowId,
        WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_SEARCH_ATTRIBUTES, message);
    }
  });
});

test('MODIFY_WORKFLOW_PROPERTIES records WORKFLOW_PROPERTIES_MODIFIED and merges the memo', async () => {
  await withDriver('memo', async driver => {
    await driver.start('memo', { memo: { fields: { region: jsonPayload('eu'), tier: jsonPayload('silver') } } });
    const task = await driver.pollWorkflowTask('memo-queue');
    await driver.completeWorkflowTask(task, [command.modifyMemo({ tier: jsonPayload('gold'), owner: jsonPayload('ops') })]);

    const events = await driver.history('memo');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_PROPERTIES_MODIFIED']);
    const modified = events[4]!.workflowPropertiesModifiedEventAttributes;
    assert.equal(Number(modified.workflowTaskCompletedEventId), 4);
    assert.deepEqual(Object.keys(modified.upsertedMemo.fields).sort(), ['owner', 'tier']);

    const memo = (await driver.describe('memo')).workflowExecutionInfo.memo.fields as Record<string, RpcResponse>;
    assert.deepEqual(Object.fromEntries(Object.entries(memo).map(([key, value]) => [key, decodePayload(value)])),
      { region: 'eu', tier: 'gold', owner: 'ops' });
  });
});

test('CONTINUE_AS_NEW closes the run and starts a linked successor on the same task queue', async () => {
  await withDriver('continue', async driver => {
    const { runId, task } = await startAndPoll(driver, 'chain');
    await driver.completeWorkflowTask(task, [command.continueAsNew({
      input: jsonPayloads({ page: 2 }),
      initiator: ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_WORKFLOW,
    })]);

    const oldEvents = await driver.history('chain', runId);
    assert.deepEqual(eventNames(oldEvents),
      [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_CONTINUED_AS_NEW']);
    const continued = oldEvents[4]!.workflowExecutionContinuedAsNewEventAttributes;
    const newRunId = String(continued.newExecutionRunId);
    assert.ok(newRunId && newRunId !== runId, 'a new run ID is assigned');
    assert.equal(continued.workflowType.name, 'test-workflow');
    assert.equal(continued.taskQueue.name, 'chain-queue');
    assert.deepEqual(decodePayloads(continued.input), [{ page: 2 }]);
    assert.equal(Number(continued.workflowTaskCompletedEventId), 4);
    assert.equal(continued.initiator, ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_WORKFLOW);

    const oldInfo = (await driver.describe('chain', runId)).workflowExecutionInfo;
    assert.equal(oldInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW);

    const newEvents = await driver.history('chain');
    assert.deepEqual(eventNames(newEvents), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED'],
      'the current run is the successor');
    const started = newEvents[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(started.continuedExecutionRunId, runId);
    assert.equal(started.firstExecutionRunId, runId);
    assert.equal(started.originalExecutionRunId, newRunId);
    assert.equal(started.initiator, ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_WORKFLOW);
    assert.equal(started.workflowType.name, 'test-workflow');
    assert.equal(started.taskQueue.name, 'chain-queue');
    assert.deepEqual(decodePayloads(started.input), [{ page: 2 }]);

    const currentInfo = (await driver.describe('chain')).workflowExecutionInfo;
    assert.equal(currentInfo.execution.runId, newRunId);
    assert.equal(currentInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    const next = await driver.pollWorkflowTask('chain-queue');
    assert.equal(next.workflowExecution.runId, newRunId);
  });
});

test('continue-as-new preserves the requested initiator and defaults the successor initiator', async () => {
  await withDriver('continue', async driver => {
    for (const [index, initiator] of [undefined, ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED].entries()) {
      const workflowId = `default-initiator-${index}`;
      const { runId, task } = await startAndPoll(driver, workflowId);
      await driver.completeWorkflowTask(task, [command.continueAsNew(
        initiator === undefined ? {} : { initiator },
      )]);
      const oldEvents = await driver.history(workflowId, runId);
      const continued = oldEvents.at(-1)!.workflowExecutionContinuedAsNewEventAttributes;
      const started = (await driver.history(workflowId))[0]!.workflowExecutionStartedEventAttributes;
      assert.equal(continued.initiator, ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED);
      assert.equal(started.initiator, ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_WORKFLOW);
      assert.equal(started.taskQueue.kind, enums.TaskQueueKind.TASK_QUEUE_KIND_NORMAL);
    }
  });
});

test('continue-as-new records the requested queue and starts the successor on a normal queue', async () => {
  await withDriver('continue', async driver => {
    const { runId, task } = await startAndPoll(driver, 'sticky-chain');
    await driver.completeWorkflowTask(task, [command.continueAsNew({
      taskQueue: { name: 'worker-sticky', kind: enums.TaskQueueKind.TASK_QUEUE_KIND_STICKY, normalName: 'normal' },
    })]);
    const continued = (await driver.history('sticky-chain', runId)).at(-1)!.workflowExecutionContinuedAsNewEventAttributes;
    const started = (await driver.history('sticky-chain'))[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(continued.taskQueue.kind, enums.TaskQueueKind.TASK_QUEUE_KIND_STICKY);
    assert.equal(continued.taskQueue.normalName, 'normal');
    assert.equal(started.taskQueue.name, 'worker-sticky');
    assert.equal(started.taskQueue.kind, enums.TaskQueueKind.TASK_QUEUE_KIND_NORMAL);
  });
});

test('CONTINUE_AS_NEW with a task queue starts the successor on that queue', async () => {
  await withDriver('continue', async driver => {
    const { runId, task } = await startAndPoll(driver, 'move');
    await driver.completeWorkflowTask(task, [command.continueAsNew({ taskQueue: { name: 'move-v2' } })]);

    const started = (await driver.history('move'))[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(started.taskQueue.name, 'move-v2');
    assert.equal(started.continuedExecutionRunId, runId);
    assert.equal(await driver.pollWorkflowTaskOrNone('move-queue'), undefined, 'the old queue gets no task');
    const next = await driver.pollWorkflowTask('move-v2');
    assert.notEqual(next.workflowExecution.runId, runId);
    assert.equal((await driver.describe('move')).workflowExecutionInfo.taskQueue, 'move-v2');
  });
});

/** Source `sender` signals the running `receiver`; returns both run IDs after the transfer work ran. */
async function signalRunningTarget(driver: WorkflowDriver): Promise<{ sourceRunId: string; targetRunId: string }> {
  const targetRunId = await driver.start('receiver');
  const { runId: sourceRunId, task } = await startAndPoll(driver, 'sender');
  await driver.completeWorkflowTask(task, [command.signalExternal('receiver', 'ping', {
    execution: { workflowId: 'receiver', runId: targetRunId },
    input: jsonPayloads({ hello: 'world' }),
    header: { fields: { trace: jsonPayload('t-1') } },
  })]);
  await driver.harness.service.processDueTimers();
  return { sourceRunId, targetRunId };
}

test('SIGNAL_EXTERNAL_WORKFLOW_EXECUTION signals a running workflow and records EXTERNAL_WORKFLOW_EXECUTION_SIGNALED', async () => {
  await withDriver('external', async driver => {
    const { targetRunId } = await signalRunningTarget(driver);

    const events = await driver.history('sender');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED',
      'SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED', 'EXTERNAL_WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED']);
    const initiated = events[4]!.signalExternalWorkflowExecutionInitiatedEventAttributes;
    assert.equal(initiated.workflowExecution.workflowId, 'receiver');
    assert.equal(initiated.signalName, 'ping');
    assert.deepEqual(decodePayloads(initiated.input), [{ hello: 'world' }]);
    assert.equal(Number(initiated.workflowTaskCompletedEventId), 4);
    const signaled = events[5]!.externalWorkflowExecutionSignaledEventAttributes;
    assert.equal(Number(signaled.initiatedEventId), 5);
    assert.equal(signaled.namespace, 'external');
    assert.equal(signaled.workflowExecution.workflowId, 'receiver');
    assert.equal(signaled.workflowExecution.runId, targetRunId);

    const targetEvents = await driver.history('receiver');
    assert.deepEqual(eventNames(targetEvents),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED']);
    const received = targetEvents[2]!.workflowExecutionSignaledEventAttributes;
    assert.equal(received.signalName, 'ping');
    assert.deepEqual(decodePayloads(received.input), [{ hello: 'world' }]);
  });
});

test('the signaled workflow\'s WORKFLOW_EXECUTION_SIGNALED names the sender and carries the header', async () => {
  await withDriver('external', async driver => {
    const { sourceRunId } = await signalRunningTarget(driver);
    const received = eventById(await driver.history('receiver'), 3).workflowExecutionSignaledEventAttributes;
    assert.equal(received.externalWorkflowExecution?.workflowId, 'sender');
    assert.equal(received.externalWorkflowExecution?.runId, sourceRunId);
    assert.equal(decodePayload(received.header?.fields?.trace), 't-1');
  });
});

/** Source `canceller` requests cancellation of the running `victim`; returns the source run ID. */
async function cancelRunningTarget(driver: WorkflowDriver): Promise<string> {
  await driver.start('victim');
  const { runId, task } = await startAndPoll(driver, 'canceller');
  await driver.completeWorkflowTask(task, [command.cancelExternal('victim', { reason: 'order withdrawn' })]);
  await driver.harness.service.processDueTimers();
  return runId;
}

test('REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION records the request in both workflows', async () => {
  await withDriver('external', async driver => {
    await cancelRunningTarget(driver);

    const events = await driver.history('canceller');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED',
      'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED', 'EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED',
      'WORKFLOW_TASK_SCHEDULED']);
    const initiated = events[4]!.requestCancelExternalWorkflowExecutionInitiatedEventAttributes;
    assert.equal(initiated.workflowExecution.workflowId, 'victim');
    assert.equal(initiated.reason, 'order withdrawn');
    assert.equal(Number(initiated.workflowTaskCompletedEventId), 4);
    const requested = events[5]!.externalWorkflowExecutionCancelRequestedEventAttributes;
    assert.equal(Number(requested.initiatedEventId), 5);
    assert.equal(requested.workflowExecution.workflowId, 'victim');

    assert.deepEqual(await driver.historyNames('victim'),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_CANCEL_REQUESTED']);
    const victimInfo = (await driver.describe('victim')).workflowExecutionInfo;
    assert.equal(victimInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING,
      'a cancel request does not close the target');
  });
});

test('the target\'s WORKFLOW_EXECUTION_CANCEL_REQUESTED records the requesting workflow and reason', async () => {
  await withDriver('external', async driver => {
    const sourceRunId = await cancelRunningTarget(driver);
    const requested = eventById(await driver.history('victim'), 3).workflowExecutionCancelRequestedEventAttributes;
    assert.equal(Number(requested.externalInitiatedEventId), 5);
    assert.equal(requested.externalWorkflowExecution?.workflowId, 'canceller');
    assert.equal(requested.externalWorkflowExecution?.runId, sourceRunId);
    assert.equal(requested.cause, 'order withdrawn');
  });
});

test('signaling or canceling a workflow that does not exist records the *_FAILED event with NOT_FOUND', async () => {
  await withDriver('external', async driver => {
    const { task } = await startAndPoll(driver, 'signal-nobody');
    await driver.completeWorkflowTask(task, [command.signalExternal('nobody', 'ping')]);
    const { task: cancelTask } = await startAndPoll(driver, 'cancel-nobody');
    await driver.completeWorkflowTask(cancelTask, [command.cancelExternal('nobody')]);
    await driver.harness.service.processDueTimers();

    const signalEvents = await driver.history('signal-nobody');
    assert.deepEqual(eventNames(signalEvents), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED',
      'SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED', 'SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    const signalFailed = signalEvents[5]!.signalExternalWorkflowExecutionFailedEventAttributes;
    assert.equal(signalFailed.cause,
      SignalExternalWorkflowExecutionFailedCause.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND);
    assert.equal(Number(signalFailed.initiatedEventId), 5);
    assert.equal(signalFailed.namespace, 'external');
    assert.equal(signalFailed.workflowExecution.workflowId, 'nobody');
    const next = await driver.pollWorkflowTask('signal-nobody-queue');
    assert.equal(Number(next.startedEventId), 8, 'the failure wakes the workflow');

    const cancelEvents = await driver.history('cancel-nobody');
    assert.deepEqual(eventNames(cancelEvents), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED',
      'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED', 'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED',
      'WORKFLOW_TASK_SCHEDULED']);
    const cancelFailed = cancelEvents[5]!.requestCancelExternalWorkflowExecutionFailedEventAttributes;
    assert.equal(cancelFailed.cause,
      CancelExternalWorkflowExecutionFailedCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND);
    assert.equal(Number(cancelFailed.initiatedEventId), 5);
    assert.equal(cancelFailed.namespace, 'external');
    assert.equal(cancelFailed.workflowExecution.workflowId, 'nobody');
  });
});

test('external INITIATED events record the target namespace ID when the command names no namespace', async () => {
  await withDriver('external', async driver => {
    const namespaceId = String((await driver.rpc('describeNamespace', {})).namespaceInfo.id);
    const { task } = await startAndPoll(driver, 'initiator');
    await driver.completeWorkflowTask(task, [command.signalExternal('nobody', 'ping'), command.cancelExternal('nobody')]);
    const events = await driver.history('initiator');
    assert.deepEqual(eventNames(events).slice(4), ['SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED',
      'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED']);
    assert.equal(events[4]!.signalExternalWorkflowExecutionInitiatedEventAttributes.namespaceId, namespaceId);
    assert.equal(events[5]!.requestCancelExternalWorkflowExecutionInitiatedEventAttributes.namespaceId, namespaceId);
  });
});

test('forceCreateNewWorkflowTask schedules a new workflow task when nothing else would', async () => {
  await withDriver('tasks', async driver => {
    const { task } = await startAndPoll(driver, 'heartbeat');
    await driver.completeWorkflowTask(task, [], { forceCreateNewWorkflowTask: true });

    assert.deepEqual(await driver.historyNames('heartbeat'),
      [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED']);
    const next = await driver.pollWorkflowTask('heartbeat-queue');
    assert.equal(next.attempt, 1);
    assert.equal(Number(next.previousStartedEventId), 3);
    assert.equal(Number(next.startedEventId), 6);
  });
});

test('returnNewWorkflowTask hands the forced next task back in the completion response', async () => {
  await withDriver('tasks', async driver => {
    const { task } = await startAndPoll(driver, 'inline');
    const response = await driver.completeWorkflowTask(task, [command.recordMarker('checkpoint')],
      { forceCreateNewWorkflowTask: true, returnNewWorkflowTask: true });

    const inline = response.workflowTask;
    assert.ok(inline?.taskToken?.length > 0, 'the response carries the next task');
    assert.equal(inline.attempt, 1);
    assert.equal(Number(inline.previousStartedEventId), 3);
    assert.equal(Number(inline.startedEventId), 7);
    assert.deepEqual(eventNames(inline.history.events).slice(3), ['WORKFLOW_TASK_COMPLETED', 'MARKER_RECORDED',
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
    assert.equal(await driver.pollWorkflowTaskOrNone('inline-queue'), undefined, 'the task is already started');

    await driver.completeWorkflowTask(inline, [command.completeWorkflow('done')]);
    assert.equal((await driver.historyNames('inline')).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

test('a used workflow task token, or one whose workflow has closed, is NOT_FOUND', async () => {
  await withDriver('tasks', async driver => {
    const { task } = await startAndPoll(driver, 'stale');
    await driver.completeWorkflowTask(task, [command.startTimer('nap', 60)]);
    await expectRpcError(driver.completeWorkflowTask(task, [command.completeWorkflow('again')]), status.NOT_FOUND);
    await expectRpcError(driver.rpc('respondWorkflowTaskFailed', {
      taskToken: task.taskToken, cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
      identity: 'workflow-worker',
    }), status.NOT_FOUND);
    assert.deepEqual(await driver.historyNames('stale'), [...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED']);

    const { task: orphan } = await startAndPoll(driver, 'terminated');
    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'terminated' }, reason: 'operator', identity: 'test-client',
    });
    await expectRpcError(driver.completeWorkflowTask(orphan, [command.completeWorkflow('late')]), status.NOT_FOUND);
    assert.equal((await driver.historyNames('terminated')).at(-1), 'WORKFLOW_EXECUTION_TERMINATED');
  });
});

test('a child started in a workflow task cannot be canceled later in the same task', async () => {
  await withDriver('child-cancel-order', async driver => {
    const { task } = await startAndPoll(driver, 'parent');
    await completeRejected(driver, task, [command.startChild('child'), command.cancelExternal('child')]);
    await assertFirstTaskFailed(driver, 'parent',
      WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_ATTRIBUTES,
      /Start and RequestCancel for child workflow is not allowed in same workflow task/);
  });
});

test('a cancel command before a child start in the same task is accepted', async () => {
  await withDriver('child-cancel-order', async driver => {
    const { task } = await startAndPoll(driver, 'parent');
    await driver.completeWorkflowTask(task, [command.cancelExternal('child'), command.startChild('child')]);
    assert.deepEqual(eventNames(await driver.history('parent')), [
      ...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED',
      'START_CHILD_WORKFLOW_EXECUTION_INITIATED',
    ]);
  });
});
