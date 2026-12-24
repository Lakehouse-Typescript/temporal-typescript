import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  command,
  decodePayloads,
  enums,
  eventNames,
  expectRpcError,
  jsonPayloads,
  status,
  timestampMs,
  withDriver,
  type RpcResponse,
  type WorkflowDriver,
} from './support/workflow-driver.js';

const { ResetReapplyExcludeType, ResetReapplyType, WorkflowExecutionStatus, WorkflowTaskFailedCause } = enums;
const NAMESPACE = 'terminate-reset';
const UNKNOWN_RUN_ID = '00000000-0000-4000-8000-000000000000';

/** Runs background passes (timers, timeouts, transfer and deletion work) until nothing is due. */
async function drain(driver: WorkflowDriver): Promise<void> {
  for (let pass = 0; pass < 10; pass++) {
    if (await driver.harness.service.processDueTimers() === 0) return;
  }
  assert.fail('background work kept producing due tasks');
}

function eventAt(events: readonly RpcResponse[], eventId: number, expectedName: string): RpcResponse {
  const event = events.find(candidate => Number(candidate.eventId) === eventId);
  assert.ok(event, `event ${eventId} exists`);
  assert.equal(eventNames([event])[0], expectedName, `event ${eventId} type`);
  return event;
}

async function statusOf(driver: WorkflowDriver, workflowId: string, runId = ''): Promise<number> {
  return Number((await driver.describe(workflowId, runId)).workflowExecutionInfo.status);
}

async function currentRunId(driver: WorkflowDriver, workflowId: string): Promise<string> {
  return String((await driver.describe(workflowId)).workflowExecutionInfo.execution.runId);
}

function signal(driver: WorkflowDriver, workflowId: string, signalName: string, ...input: unknown[]): Promise<RpcResponse> {
  return driver.rpc('signalWorkflowExecution', {
    workflowExecution: { workflowId }, signalName, input: jsonPayloads(...input),
    identity: 'signaler', requestId: `${workflowId}-${signalName}`,
  });
}

/**
 * A run with two completed workflow tasks and a signal between them:
 * 1 STARTED, 2 WFT_SCHEDULED, 3 WFT_STARTED, 4 WFT_COMPLETED, 5 TIMER_STARTED, 6 SIGNALED,
 * 7 WFT_SCHEDULED, 8 WFT_STARTED, 9 WFT_COMPLETED.
 */
async function startResettable(driver: WorkflowDriver, workflowId: string): Promise<string> {
  const { runId, taskQueue } = await driver.startAndComplete(workflowId, [command.startTimer('nap', 600)]);
  await signal(driver, workflowId, 'after-first-task', 'payload');
  const task = await driver.pollWorkflowTask(taskQueue);
  await driver.completeWorkflowTask(task, []);
  assert.deepEqual(await driver.historyNames(workflowId, runId), [
    'WORKFLOW_EXECUTION_STARTED',
    'WORKFLOW_TASK_SCHEDULED',
    'WORKFLOW_TASK_STARTED',
    'WORKFLOW_TASK_COMPLETED',
    'TIMER_STARTED',
    'WORKFLOW_EXECUTION_SIGNALED',
    'WORKFLOW_TASK_SCHEDULED',
    'WORKFLOW_TASK_STARTED',
    'WORKFLOW_TASK_COMPLETED',
  ]);
  return runId;
}

function reset(
  driver: WorkflowDriver,
  workflowId: string,
  runId: string,
  workflowTaskFinishEventId: number,
  extra: Record<string, unknown> = {},
): Promise<RpcResponse> {
  return driver.rpc('resetWorkflowExecution', {
    workflowExecution: { workflowId, runId }, workflowTaskFinishEventId, reason: 'bad deploy',
    requestId: `reset-${workflowId}-${Math.random().toString(36).slice(2)}`, identity: 'operator', ...extra,
  });
}

// ---------------------------------------------------------------------------------------------
// TerminateWorkflowExecution
// ---------------------------------------------------------------------------------------------

test('terminate appends WORKFLOW_EXECUTION_TERMINATED with reason, details and identity and closes the run', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('wf');
    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf', runId },
      reason: 'stuck', details: jsonPayloads({ ticket: 42 }), identity: 'ops-console',
    });

    const history = await driver.history('wf', runId);
    assert.deepEqual(eventNames(history), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_EXECUTION_TERMINATED',
    ]);
    const terminated = eventAt(history, 3, 'WORKFLOW_EXECUTION_TERMINATED').workflowExecutionTerminatedEventAttributes;
    assert.equal(terminated.reason, 'stuck');
    assert.deepEqual(decodePayloads(terminated.details), [{ ticket: 42 }]);
    assert.equal(terminated.identity, 'ops-console');

    const described = await driver.describe('wf', runId);
    const info = described.workflowExecutionInfo;
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.ok(timestampMs(info.closeTime) >= timestampMs(info.startTime), 'close time is set');
    assert.equal(timestampMs(info.closeTime), timestampMs(history[2]!.eventTime));
    assert.equal(Number(info.historyLength), 3);
    // The scheduled workflow task is never delivered.
    assert.equal(await driver.pollWorkflowTaskOrNone('wf-queue'), undefined);
  });
});

test('a started workflow task is abandoned by terminate: completing it fails NOT_FOUND', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('wf');
    const task = await driver.pollWorkflowTask('wf-queue');
    await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'wf', runId }, reason: 'stop' });

    await expectRpcError(driver.completeWorkflowTask(task, [command.completeWorkflow('late')]), status.NOT_FOUND);
    const names = await driver.historyNames('wf', runId);
    assert.equal(names.at(-1), 'WORKFLOW_EXECUTION_TERMINATED');
    assert.ok(!names.includes('WORKFLOW_EXECUTION_COMPLETED'));
    assert.equal(await statusOf(driver, 'wf', runId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
  });
});

test('terminate fails a started workflow task with FORCE_CLOSE_COMMAND before terminating', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('wf');
    await driver.pollWorkflowTask('wf-queue');
    await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'wf', runId }, reason: 'stop' });

    const history = await driver.history('wf', runId);
    assert.deepEqual(eventNames(history), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_FAILED',
      'WORKFLOW_EXECUTION_TERMINATED',
    ]);
    const failed = eventAt(history, 4, 'WORKFLOW_TASK_FAILED').workflowTaskFailedEventAttributes;
    assert.equal(failed.cause, WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND);
    assert.equal(Number(failed.scheduledEventId), 2);
    assert.equal(Number(failed.startedEventId), 3);
  });
});

test('terminate abandons activities: a started activity token fails NOT_FOUND and scheduled ones are not delivered', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await driver.startAndComplete('wf', [
      command.scheduleActivity('started-activity'),
      command.scheduleActivity('queued-activity', { taskQueue: { name: 'other-activity-queue' } }),
    ]);
    const activity = await driver.pollActivityTask('activity-queue');
    assert.equal(activity.activityId, 'started-activity');

    await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'wf', runId }, reason: 'stop' });

    await expectRpcError(driver.rpc('recordActivityTaskHeartbeat', { taskToken: activity.taskToken }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('respondActivityTaskCompleted', {
      taskToken: activity.taskToken, result: jsonPayloads('late'), identity: 'activity-worker',
    }), status.NOT_FOUND);
    assert.equal(await driver.pollActivityTaskOrNone('other-activity-queue'), undefined);
    const names = await driver.historyNames('wf', runId);
    assert.equal(names.at(-1), 'WORKFLOW_EXECUTION_TERMINATED');
    assert.ok(!names.includes('ACTIVITY_TASK_STARTED'), 'no activity event is written after termination');
    assert.ok(!names.includes('ACTIVITY_TASK_COMPLETED'));
  });
});

test('terminating an already closed workflow fails NOT_FOUND and appends nothing', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await driver.startAndComplete('wf', [command.completeWorkflow('done')]);
    await expectRpcError(driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf', runId }, reason: 'too late',
    }), status.NOT_FOUND, /already completed/);
    await expectRpcError(driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf' }, reason: 'too late',
    }), status.NOT_FOUND, /already completed/);
    assert.equal((await driver.historyNames('wf', runId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

test('terminate with a mismatched firstExecutionRunId fails NOT_FOUND and leaves the run open', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('wf');
    await expectRpcError(driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf' }, firstExecutionRunId: UNKNOWN_RUN_ID, reason: 'wrong chain',
    }), status.NOT_FOUND);
    assert.equal(await statusOf(driver, 'wf', runId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert.deepEqual(await driver.historyNames('wf', runId), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

test('terminate with the chain firstExecutionRunId terminates the current run after continue-as-new', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId: firstRunId } = await driver.startAndComplete('wf', [command.continueAsNew({ taskQueue: { name: 'wf-queue' } })]);
    const secondRunId = await currentRunId(driver, 'wf');
    assert.notEqual(secondRunId, firstRunId);

    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf' }, firstExecutionRunId: firstRunId, reason: 'whole chain',
    });

    assert.equal(await statusOf(driver, 'wf', secondRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    const terminated = (await driver.history('wf', secondRunId)).at(-1)!;
    assert.equal(eventNames([terminated])[0], 'WORKFLOW_EXECUTION_TERMINATED');
    assert.equal(terminated.workflowExecutionTerminatedEventAttributes.reason, 'whole chain');
    assert.equal(await statusOf(driver, 'wf', firstRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW);
  });
});

test('terminate of an unknown workflow or run fails NOT_FOUND', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('wf');
    await expectRpcError(driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'missing' }, reason: 'x',
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf', runId: UNKNOWN_RUN_ID }, reason: 'x',
    }), status.NOT_FOUND);
    assert.equal(await statusOf(driver, 'wf', runId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
  });
});

test('terminate by workflow ID only targets the current run', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId: oldRunId } = await driver.startAndComplete('wf', [command.completeWorkflow()]);
    const newRunId = await driver.start('wf');
    assert.notEqual(newRunId, oldRunId);

    await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'wf' }, reason: 'current only' });

    assert.equal(await statusOf(driver, 'wf', newRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.equal(await statusOf(driver, 'wf', oldRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.equal((await driver.historyNames('wf', oldRunId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

// ---------------------------------------------------------------------------------------------
// ResetWorkflowExecution
// ---------------------------------------------------------------------------------------------

test('reset to a WORKFLOW_TASK_COMPLETED event creates a new run that fails the task with RESET_WORKFLOW', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId: baseRunId } = await driver.startAndComplete('wf', [command.startTimer('nap', 600)]);
    const response = await reset(driver, 'wf', baseRunId, 4, { resetReapplyType: ResetReapplyType.RESET_REAPPLY_TYPE_NONE });
    const newRunId = String(response.runId);
    assert.match(newRunId, /^[0-9a-f-]{36}$/);
    assert.notEqual(newRunId, baseRunId);

    const base = await driver.history('wf', baseRunId);
    const history = await driver.history('wf', newRunId);
    assert.deepEqual(eventNames(history), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    history.forEach((event, index) => assert.equal(Number(event.eventId), index + 1));
    // The prefix up to the reset point's WORKFLOW_TASK_STARTED is copied from the base run.
    assert.equal(history[0]!.workflowExecutionStartedEventAttributes.workflowType.name,
      base[0]!.workflowExecutionStartedEventAttributes.workflowType.name);
    assert.equal(history[0]!.workflowExecutionStartedEventAttributes.taskQueue.name, 'wf-queue');
    const failed = eventAt(history, 4, 'WORKFLOW_TASK_FAILED').workflowTaskFailedEventAttributes;
    assert.equal(failed.cause, WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW);
    assert.equal(Number(failed.scheduledEventId), 2);
    assert.equal(Number(failed.startedEventId), 3);
    assert.equal(failed.baseRunId, baseRunId);
    assert.equal(failed.newRunId, newRunId);

    // The base run (the current run) is terminated; the new run is current and running.
    assert.equal(await statusOf(driver, 'wf', baseRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    const baseTerminated = (await driver.history('wf', baseRunId)).at(-1)!;
    assert.equal(eventNames([baseTerminated])[0], 'WORKFLOW_EXECUTION_TERMINATED');
    assert.equal(Number(baseTerminated.eventId), 6);
    assert.equal(await currentRunId(driver, 'wf'), newRunId);
    assert.equal(await statusOf(driver, 'wf'), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);

    // A worker replays the new run from its first task.
    const task = await driver.pollWorkflowTask('wf-queue');
    assert.equal(task.workflowExecution.runId, newRunId);
    assert.equal(Number(task.startedEventId), 6);
    assert.deepEqual(eventNames(task.history.events).slice(3), [
      'WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
    ]);
  });
});

test('the reset task failure carries the reset reason as a ResetWorkflowFailure', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await driver.startAndComplete('wf', [command.startTimer('nap', 600)]);
    const { runId: newRunId } = await reset(driver, 'wf', runId, 4, { reason: 'rollback v2' });
    const failed = eventAt(await driver.history('wf', newRunId), 4, 'WORKFLOW_TASK_FAILED').workflowTaskFailedEventAttributes;
    assert.equal(failed.identity, 'history-service');
    assert.equal(failed.failure.message, 'rollback v2');
    assert.ok(failed.failure.resetWorkflowFailureInfo, 'the failure is a ResetWorkflowFailure');
  });
});

test('reset reapplies signals received after the reset point and keeps earlier ones in the copied prefix', async () => {
  await withDriver(NAMESPACE, async driver => {
    const baseRunId = await startResettable(driver, 'wf');

    // Reset to the first task: the signal (event 6) came later and is reapplied.
    const { runId: earlyRunId } = await reset(driver, 'wf', baseRunId, 4);
    const early = await driver.history('wf', earlyRunId);
    assert.deepEqual(eventNames(early), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_FAILED',
      'WORKFLOW_EXECUTION_SIGNALED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const reapplied = eventAt(early, 5, 'WORKFLOW_EXECUTION_SIGNALED').workflowExecutionSignaledEventAttributes;
    assert.equal(reapplied.signalName, 'after-first-task');
    assert.deepEqual(decodePayloads(reapplied.input), ['payload']);

    // Reset to the second task: the signal is part of the copied prefix and is not duplicated.
    const { runId: lateRunId } = await reset(driver, 'wf', baseRunId, 9);
    const late = await driver.history('wf', lateRunId);
    assert.deepEqual(eventNames(late), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_COMPLETED',
      'TIMER_STARTED',
      'WORKFLOW_EXECUTION_SIGNALED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const failed = eventAt(late, 9, 'WORKFLOW_TASK_FAILED').workflowTaskFailedEventAttributes;
    assert.equal(Number(failed.scheduledEventId), 7);
    assert.equal(Number(failed.startedEventId), 8);
    // The second reset terminated the run created by the first one.
    assert.equal(await statusOf(driver, 'wf', earlyRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.equal(await currentRunId(driver, 'wf'), lateRunId);
  });
});

test('reset with resetReapplyType NONE or an excluded SIGNAL type drops later signals', async () => {
  await withDriver(NAMESPACE, async driver => {
    const expected = [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED',
    ];
    const noneBase = await startResettable(driver, 'none');
    const { runId: noneRunId } = await reset(driver, 'none', noneBase, 4, {
      resetReapplyType: ResetReapplyType.RESET_REAPPLY_TYPE_NONE,
    });
    assert.deepEqual(await driver.historyNames('none', noneRunId), expected);

    const excludedBase = await startResettable(driver, 'excluded');
    const { runId: excludedRunId } = await reset(driver, 'excluded', excludedBase, 4, {
      resetReapplyExcludeTypes: [ResetReapplyExcludeType.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL],
    });
    assert.deepEqual(await driver.historyNames('excluded', excludedRunId), expected);
  });
});

test('reset rejects a workflowTaskFinishEventId that is not a workflow task finish event with INVALID_ARGUMENT', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await startResettable(driver, 'wf');
    // 0 and 1 are not after the start, 10 and 999 are beyond the history, 2 is WORKFLOW_TASK_SCHEDULED,
    // 5 is TIMER_STARTED and 6 is WORKFLOW_EXECUTION_SIGNALED.
    for (const eventId of [0, 1, 10, 999, 2, 5, 6]) {
      await expectRpcError(reset(driver, 'wf', runId, eventId), status.INVALID_ARGUMENT);
    }
    assert.equal(await currentRunId(driver, 'wf'), runId);
    assert.equal(await statusOf(driver, 'wf', runId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert.equal((await driver.historyNames('wf', runId)).length, 9);
  });
});

test('reset of an unknown workflow or run fails NOT_FOUND', async () => {
  await withDriver(NAMESPACE, async driver => {
    await driver.start('wf');
    await expectRpcError(reset(driver, 'missing', '', 4), status.NOT_FOUND);
    await expectRpcError(reset(driver, 'wf', UNKNOWN_RUN_ID, 4), status.NOT_FOUND);
  });
});

test('a repeated reset request ID returns the same new run without resetting again', async () => {
  await withDriver(NAMESPACE, async driver => {
    const baseRunId = await startResettable(driver, 'wf');
    const first = await reset(driver, 'wf', baseRunId, 4, { requestId: 'reset-once' });
    const second = await reset(driver, 'wf', baseRunId, 4, { requestId: 'reset-once' });

    assert.equal(second.runId, first.runId);
    assert.equal(await currentRunId(driver, 'wf'), first.runId);
    assert.equal(await statusOf(driver, 'wf', String(first.runId)), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    const baseNames = await driver.historyNames('wf', baseRunId);
    assert.equal(baseNames.filter(name => name === 'WORKFLOW_EXECUTION_TERMINATED').length, 1);
  });
});

test('reset of a completed workflow starts a new running run and leaves the base run completed', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId: baseRunId } = await driver.startAndComplete('wf', [command.completeWorkflow('first result')]);
    const { runId: newRunId } = await reset(driver, 'wf', baseRunId, 4);

    assert.equal(await statusOf(driver, 'wf', baseRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.equal((await driver.historyNames('wf', baseRunId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
    assert.equal(await currentRunId(driver, 'wf'), newRunId);
    assert.equal(await statusOf(driver, 'wf'), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert.deepEqual(await driver.historyNames('wf', newRunId), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);

    // The new run can complete with a different result.
    const task = await driver.pollWorkflowTask('wf-queue');
    assert.equal(task.workflowExecution.runId, newRunId);
    await driver.completeWorkflowTask(task, [command.completeWorkflow('second result')]);
    assert.equal(await statusOf(driver, 'wf', newRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
  });
});

test('the reset run resumes the timers and activities pending at the reset point', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId: baseRunId, taskQueue } = await driver.startAndComplete('wf', [
      command.startTimer('short', 1),
      command.scheduleActivity('charge'),
    ]); // 5 TIMER_STARTED, 6 ACTIVITY_TASK_SCHEDULED
    await signal(driver, 'wf', 'poke');
    const task = await driver.pollWorkflowTask(taskQueue);
    await driver.completeWorkflowTask(task, []); // 7 SIGNALED, 8 WFT_SCHEDULED, 9 WFT_STARTED, 10 WFT_COMPLETED

    const { runId: newRunId } = await reset(driver, 'wf', baseRunId, 10);
    assert.deepEqual((await driver.historyNames('wf', newRunId)).slice(9), ['WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);

    // The activity scheduled at event 6 is dispatched for the new run only.
    const activity = await driver.pollActivityTask('activity-queue');
    assert.equal(activity.activityId, 'charge');
    assert.equal(activity.workflowExecution.runId, newRunId);
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined);

    // The timer started at event 5 fires in the new run, not in the terminated base run.
    await new Promise(resolve => setTimeout(resolve, 1_100));
    await drain(driver);
    const history = await driver.history('wf', newRunId);
    const fired = history.find(event => eventNames([event])[0] === 'TIMER_FIRED');
    assert.ok(fired, 'the timer fired in the reset run');
    assert.equal(fired.timerFiredEventAttributes.timerId, 'short');
    assert.equal(Number(fired.timerFiredEventAttributes.startedEventId), 5);
    assert.ok(!(await driver.historyNames('wf', baseRunId)).includes('TIMER_FIRED'));
  });
});

test('describe reports one auto-reset point per binary checksum that reset accepts', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('wf');
    const first = await driver.pollWorkflowTask('wf-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('nap', 600)], { binaryChecksum: 'build-a' }); // 4
    await signal(driver, 'wf', 'one');
    const second = await driver.pollWorkflowTask('wf-queue');
    await driver.completeWorkflowTask(second, [], { binaryChecksum: 'build-a' }); // 9: same checksum, no new point
    await signal(driver, 'wf', 'two');
    const third = await driver.pollWorkflowTask('wf-queue');
    await driver.completeWorkflowTask(third, [], { binaryChecksum: 'build-b' }); // 13

    const points = ((await driver.describe('wf', runId)).workflowExecutionInfo.autoResetPoints?.points ?? []) as RpcResponse[];
    assert.deepEqual(points.map(point => ({
      binaryChecksum: point.binaryChecksum,
      runId: point.runId,
      firstWorkflowTaskCompletedId: Number(point.firstWorkflowTaskCompletedId),
      resettable: point.resettable,
    })), [
      { binaryChecksum: 'build-a', runId, firstWorkflowTaskCompletedId: 4, resettable: true },
      { binaryChecksum: 'build-b', runId, firstWorkflowTaskCompletedId: 13, resettable: true },
    ]);
    const history = await driver.history('wf', runId);
    const completedAt = timestampMs(eventAt(history, 13, 'WORKFLOW_TASK_COMPLETED').eventTime);
    assert.ok(Math.abs(timestampMs(points[1]!.createTime) - completedAt) < 1_000, 'the point is created at task completion');

    // The reset point is a valid reset target.
    const { runId: newRunId } = await reset(driver, 'wf', runId, Number(points[1]!.firstWorkflowTaskCompletedId));
    assert.deepEqual((await driver.historyNames('wf', newRunId)).slice(12), ['WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

// ---------------------------------------------------------------------------------------------
// DeleteWorkflowExecution
// ---------------------------------------------------------------------------------------------

test('deleting a closed run removes it: describe and history then fail NOT_FOUND', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId: oldRunId } = await driver.startAndComplete('wf', [command.completeWorkflow()]);
    const newRunId = await driver.start('wf');

    await driver.rpc('deleteWorkflowExecution', { workflowExecution: { workflowId: 'wf', runId: oldRunId } });
    await drain(driver);

    await expectRpcError(driver.describe('wf', oldRunId), status.NOT_FOUND);
    await expectRpcError(driver.history('wf', oldRunId), status.NOT_FOUND);
    // Other runs of the same workflow ID are untouched.
    assert.equal(await currentRunId(driver, 'wf'), newRunId);
    assert.equal(await statusOf(driver, 'wf', newRunId), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    await expectRpcError(driver.rpc('deleteWorkflowExecution', {
      workflowExecution: { workflowId: 'missing' },
    }), status.NOT_FOUND);
  });
});

test('deleting a running workflow terminates it and then deletes it', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('wf');
    await driver.rpc('deleteWorkflowExecution', { workflowExecution: { workflowId: 'wf', runId } });
    await drain(driver);

    await expectRpcError(driver.describe('wf', runId), status.NOT_FOUND);
    await expectRpcError(driver.history('wf', runId), status.NOT_FOUND);
    assert.equal(await driver.pollWorkflowTaskOrNone('wf-queue'), undefined);
  });
});

test('an activity carried into a reset run gets its whole schedule-to-close timeout again', async () => {
  await withDriver(NAMESPACE, async driver => {
    const timeout = { seconds: 2 };
    const { runId } = await driver.startAndComplete('deadline', [
      command.scheduleActivity('a', { scheduleToCloseTimeout: timeout, startToCloseTimeout: timeout }),
    ]);
    await driver.rpc('signalWorkflowExecution', { workflowExecution: { workflowId: 'deadline' }, signalName: 'S', requestId: 's' });
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('deadline-queue'), []);
    const completed = (await driver.history('deadline', runId))
      .filter(event => eventNames([event])[0] === 'WORKFLOW_TASK_COMPLETED').at(-1);
    const activity = await driver.pollActivityTask('activity-queue');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: activity.taskToken, result: jsonPayloads('ok'), identity: 'a' });

    await new Promise(resolve => setTimeout(resolve, 2_200));
    const beforeReset = Date.now();
    const reset = await driver.rpc('resetWorkflowExecution', {
      workflowExecution: { workflowId: 'deadline', runId }, reason: 'test', requestId: 'reset-deadline',
      workflowTaskFinishEventId: Number(completed!.eventId),
    });
    const [pending] = (await driver.describe('deadline', String(reset.runId))).pendingActivities;
    assert.ok(timestampMs(pending.expirationTime) >= beforeReset + 1_900, 'the deadline counts from the reset');
    await drain(driver);
    const timedOut = (await driver.history('deadline', String(reset.runId)))
      .find(event => eventNames([event])[0] === 'ACTIVITY_TASK_TIMED_OUT');
    assert.ok(!timedOut || timestampMs(timedOut.eventTime) >= beforeReset + 1_900, 'nor does it time out before then');
  });
});
