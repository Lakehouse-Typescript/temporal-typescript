import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import {
  command,
  decodePayloads,
  durationMs,
  enums,
  EventType,
  eventNames,
  expectRpcError,
  jsonPayload,
  jsonPayloads,
  seconds,
  status,
  timestampMs,
  withDriver,
  type RpcResponse,
  type WorkflowDriver,
} from './support/workflow-driver.js';

const { PendingActivityState, RetryState, TimeoutType, WorkflowTaskFailedCause } = enums;
const NAMESPACE = 'activities';
const ACTIVITY_QUEUE = 'activity-queue';

/** Events 1-4 are the first workflow task; the activity it schedules is event 5. */
const FIRST_WORKFLOW_TASK_EVENTS = [
  'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED',
];

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

/** Lets `ms` pass, then runs one background pass of due timers, timeouts, and retries. */
async function elapse(driver: WorkflowDriver, ms: number): Promise<void> {
  await sleep(ms);
  await driver.harness.service.processDueTimers();
}

/** Starts `workflowId` and completes its first workflow task by scheduling one activity `a1`. */
async function scheduleActivity(
  driver: WorkflowDriver,
  workflowId: string,
  attributes: Record<string, unknown> = {},
): Promise<{ runId: string; taskQueue: string; scheduledEventId: number }> {
  const { runId, taskQueue } = await driver.startAndComplete(workflowId, [command.scheduleActivity('a1', attributes)]);
  const scheduled = (await driver.history(workflowId)).find(event =>
    Number(event.eventType) === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED);
  assert.ok(scheduled, 'the activity was scheduled');
  return { runId, taskQueue, scheduledEventId: Number(scheduled.eventId) };
}

/** Signals the workflow so that a new workflow task is delivered, and polls it. */
async function wakeWorkflow(driver: WorkflowDriver, workflowId: string, taskQueue: string): Promise<RpcResponse> {
  await driver.rpc('signalWorkflowExecution', {
    workflowExecution: { workflowId }, signalName: 'wake', identity: 'test-client',
  });
  return driver.pollWorkflowTask(taskQueue);
}

function eventOfType(history: RpcResponse[], type: number): RpcResponse {
  const event = history.find(candidate => Number(candidate.eventType) === type);
  assert.ok(event, `history has an ${EventType[type]} event`);
  return event;
}

async function pendingActivity(driver: WorkflowDriver, workflowId: string): Promise<RpcResponse> {
  const pending = (await driver.describe(workflowId)).pendingActivities as RpcResponse[];
  assert.equal(pending.length, 1, 'exactly one activity is pending');
  return pending[0]!;
}

function failWith(driver: WorkflowDriver, task: RpcResponse, failure: Record<string, unknown>, identity = 'activity-worker'): Promise<RpcResponse> {
  return driver.rpc('respondActivityTaskFailed', { taskToken: task.taskToken, identity, failure });
}

test('the poll response describes the activity and its completion result reaches the next workflow task', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId, taskQueue, scheduledEventId } = await scheduleActivity(driver, 'complete', {
      activityType: { name: 'charge-card' },
      input: jsonPayloads({ amount: 42 }),
      header: { fields: { tenant: jsonPayload('acme') } },
      scheduleToCloseTimeout: { seconds: 60 },
      startToCloseTimeout: { seconds: 20 },
      heartbeatTimeout: { seconds: 5 },
    });

    const task = await driver.pollActivityTask(ACTIVITY_QUEUE);
    assert.equal(task.workflowNamespace, NAMESPACE);
    assert.equal(task.workflowType.name, 'test-workflow');
    assert.equal(task.workflowExecution.workflowId, 'complete');
    assert.equal(task.workflowExecution.runId, runId);
    assert.equal(task.activityId, 'a1');
    assert.equal(task.activityType.name, 'charge-card');
    assert.deepEqual(decodePayloads(task.input), [{ amount: 42 }]);
    assert.deepEqual(Object.keys(task.header.fields), ['tenant']);
    assert.equal(Buffer.from(task.header.fields.tenant.data).toString(), '"acme"');
    assert.equal(task.attempt, 1);
    assert.equal(durationMs(task.scheduleToCloseTimeout), 60_000);
    assert.equal(durationMs(task.startToCloseTimeout), 20_000);
    assert.equal(durationMs(task.heartbeatTimeout), 5_000);
    // The default activity retry policy is filled in by the server.
    assert.equal(durationMs(task.retryPolicy.initialInterval), 1_000);
    assert.equal(task.retryPolicy.backoffCoefficient, 2);
    assert.equal(durationMs(task.retryPolicy.maximumInterval), 100_000);
    assert.equal(task.retryPolicy.maximumAttempts, 0);
    assert.equal(task.heartbeatDetails, null, 'a first attempt carries no heartbeat details');
    const scheduledEvent = (await driver.history('complete'))[scheduledEventId - 1]!;
    assert.equal(timestampMs(task.scheduledTime), timestampMs(scheduledEvent.eventTime));
    assert.equal(timestampMs(task.currentAttemptScheduledTime), timestampMs(scheduledEvent.eventTime));
    assert.ok(timestampMs(task.startedTime) >= timestampMs(task.scheduledTime));

    await driver.rpc('respondActivityTaskCompleted', {
      taskToken: task.taskToken, identity: 'card-worker', result: jsonPayloads({ charged: true }),
    });

    const history = await driver.history('complete');
    assert.deepEqual(eventNames(history), [
      ...FIRST_WORKFLOW_TASK_EVENTS,
      'ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    const started = history[5]!.activityTaskStartedEventAttributes;
    assert.equal(Number(started.scheduledEventId), scheduledEventId);
    assert.equal(started.identity, 'activity-worker', 'the started event records the polling worker');
    assert.equal(started.attempt, 1);
    assert.ok(started.requestId, 'the started event has a request ID');
    assert.equal(timestampMs(history[5]!.eventTime), timestampMs(task.startedTime));
    const completed = history[6]!.activityTaskCompletedEventAttributes;
    assert.deepEqual(decodePayloads(completed.result), [{ charged: true }]);
    assert.equal(Number(completed.scheduledEventId), scheduledEventId);
    assert.equal(Number(completed.startedEventId), 6);
    assert.equal(completed.identity, 'card-worker');

    const workflowTask = await driver.pollWorkflowTask(taskQueue);
    const delivered = eventOfType(workflowTask.history.events, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED);
    assert.deepEqual(decodePayloads(delivered.activityTaskCompletedEventAttributes.result), [{ charged: true }]);
    assert.deepEqual((await driver.describe('complete')).pendingActivities, []);
  });
});

test('a failed attempt is retried after the initial interval; only the final attempt is written to history', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { scheduledEventId } = await scheduleActivity(driver, 'retry', {
      retryPolicy: { initialInterval: { seconds: 1 }, maximumAttempts: 3 },
    });
    const first = await driver.pollActivityTask(ACTIVITY_QUEUE);
    const failedAt = Date.now();
    await failWith(driver, first, { message: 'first attempt failed' });

    const pending = await pendingActivity(driver, 'retry');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
    assert.equal(pending.attempt, 2);
    assert.equal(pending.maximumAttempts, 3);
    assert.equal(pending.lastFailure.message, 'first attempt failed');
    assert.equal(pending.lastWorkerIdentity, 'activity-worker');
    const retryAt = timestampMs(pending.scheduledTime);
    assert.ok(Math.abs(retryAt - (timestampMs(pending.lastAttemptCompleteTime) + 1_000)) <= 5,
      'the next attempt is scheduled one initial interval after the failure');
    assert.ok(retryAt >= failedAt + 950 && retryAt <= Date.now() + 1_000);
    assert.deepEqual(await driver.historyNames('retry'), [...FIRST_WORKFLOW_TASK_EVENTS, 'ACTIVITY_TASK_SCHEDULED'],
      'an attempt that will be retried writes no history');
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined, 'the retry is not available during the backoff');

    await elapse(driver, 1_100);
    const second = await driver.pollActivityTask(ACTIVITY_QUEUE, { identity: 'second-worker' });
    assert.equal(second.attempt, 2);
    assert.equal(timestampMs(second.scheduledTime), timestampMs((await driver.history('retry'))[4]!.eventTime),
      'scheduledTime stays the time of the original schedule');
    assert.ok(timestampMs(second.currentAttemptScheduledTime) >= retryAt - 5,
      'currentAttemptScheduledTime is the time of the retry');
    await driver.rpc('respondActivityTaskCompleted', { taskToken: second.taskToken, identity: 'second-worker', result: jsonPayloads('ok') });

    const history = await driver.history('retry');
    assert.deepEqual(eventNames(history), [
      ...FIRST_WORKFLOW_TASK_EVENTS,
      'ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    const started = history[5]!.activityTaskStartedEventAttributes;
    assert.equal(Number(started.scheduledEventId), scheduledEventId);
    assert.equal(started.attempt, 2);
    assert.equal(started.identity, 'second-worker');
    assert.equal(started.lastFailure.message, 'first attempt failed', 'the final attempt records the previous failure');
    assert.equal(Number(history[6]!.activityTaskCompletedEventAttributes.startedEventId), 6);
  });
});

test('exhausting maximumAttempts fails the activity with MAXIMUM_ATTEMPTS_REACHED', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { scheduledEventId } = await scheduleActivity(driver, 'exhaust', {
      retryPolicy: { initialInterval: seconds(0.1), maximumAttempts: 2 },
    });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE), { message: 'boom 1' });
    await elapse(driver, 150);
    const second = await driver.pollActivityTask(ACTIVITY_QUEUE, { identity: 'worker-2' });
    assert.equal(second.attempt, 2);
    await failWith(driver, second, { message: 'boom 2', applicationFailureInfo: { type: 'Boom', nextRetryDelay: seconds(0.1) } }, 'worker-2');

    const history = await driver.history('exhaust');
    assert.deepEqual(eventNames(history), [
      ...FIRST_WORKFLOW_TASK_EVENTS,
      'ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    const started = history[5]!.activityTaskStartedEventAttributes;
    assert.equal(started.attempt, 2);
    assert.equal(started.lastFailure.message, 'boom 1');
    const failed = history[6]!.activityTaskFailedEventAttributes;
    assert.equal(failed.retryState, RetryState.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED);
    assert.equal(Number(failed.scheduledEventId), scheduledEventId);
    assert.equal(Number(failed.startedEventId), 6);
    assert.equal(failed.identity, 'worker-2');
    assert.equal(failed.failure.message, 'boom 2');
    assert.equal(failed.failure.applicationFailureInfo.type, 'Boom');
    assert.deepEqual((await driver.describe('exhaust')).pendingActivities, []);
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined);
  });
});

test('a failure whose type is in nonRetryableErrorTypes fails the activity immediately', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'non-retryable-type', {
      retryPolicy: { initialInterval: seconds(0.1), maximumAttempts: 5, nonRetryableErrorTypes: ['Fatal'] },
    });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE),
      { message: 'fatal', applicationFailureInfo: { type: 'Fatal' } });

    const history = await driver.history('non-retryable-type');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    const failed = history[6]!.activityTaskFailedEventAttributes;
    assert.equal(failed.retryState, RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE);
    assert.equal(failed.failure.applicationFailureInfo.type, 'Fatal');
    assert.equal(history[5]!.activityTaskStartedEventAttributes.attempt, 1);
  });
});

test('an application failure marked nonRetryable fails the activity immediately', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'non-retryable-flag', {
      retryPolicy: { initialInterval: seconds(0.1), maximumAttempts: 5 },
    });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE),
      { message: 'do not retry', applicationFailureInfo: { type: 'Transient', nonRetryable: true } });

    const history = await driver.history('non-retryable-flag');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    const failed = history[6]!.activityTaskFailedEventAttributes;
    assert.equal(failed.retryState, RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE);
    assert.equal(failed.failure.applicationFailureInfo.nonRetryable, true);
  });
});

test('applicationFailureInfo.nextRetryDelay overrides the retry policy interval', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'next-retry-delay', {
      retryPolicy: { initialInterval: { seconds: 30 }, maximumAttempts: 5 },
    });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE),
      { message: 'come back soon', applicationFailureInfo: { type: 'RateLimited', nextRetryDelay: { seconds: 1 } } });
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined, 'the retry waits for nextRetryDelay');

    const pending = await pendingActivity(driver, 'next-retry-delay');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
    assert.equal(pending.attempt, 2);
    assert.equal(timestampMs(pending.scheduledTime) - timestampMs(pending.lastAttemptCompleteTime), 1_000);

    await elapse(driver, 1_100);
    const retry = await driver.pollActivityTask(ACTIVITY_QUEUE);
    assert.equal(retry.attempt, 2, 'the retry ran after 1s instead of the 30s initial interval');
  });
});

test('zero and negative activity retry overrides follow the server retry state', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'zero-retry-override', { retryPolicy: { maximumAttempts: 3 } });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE), {
      message: 'boom', applicationFailureInfo: { type: 'Boom', nextRetryDelay: { seconds: 0 } },
    });
    const history = await driver.history('zero-retry-override');
    assert.equal(eventOfType(history, EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED).activityTaskFailedEventAttributes.retryState,
      RetryState.RETRY_STATE_TIMEOUT);
    assert.deepEqual((await driver.describe('zero-retry-override')).pendingActivities, []);

    await scheduleActivity(driver, 'negative-retry-override', { retryPolicy: { maximumAttempts: 3 } });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE), {
      message: 'boom', applicationFailureInfo: { type: 'Boom', nextRetryDelay: { seconds: -1 } },
    });
    const pending = await pendingActivity(driver, 'negative-retry-override');
    assert.equal(pending.attempt, 2);
    assert.equal(timestampMs(pending.scheduledTime) - timestampMs(pending.lastAttemptCompleteTime), -1000);
    assert.equal((await driver.pollActivityTask(ACTIVITY_QUEUE)).attempt, 2);
  });
});

test('retry intervals grow by backoffCoefficient and are capped at maximumInterval', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'backoff', {
      retryPolicy: { initialInterval: seconds(0.1), backoffCoefficient: 2, maximumInterval: seconds(0.35) },
    });
    const intervals: number[] = [];
    let task = await driver.pollActivityTask(ACTIVITY_QUEUE);
    for (let attempt = 1; attempt <= 3; attempt++) {
      assert.equal(task.attempt, attempt);
      await failWith(driver, task, { message: `attempt ${attempt} failed` });
      const pending = await pendingActivity(driver, 'backoff');
      assert.equal(pending.attempt, attempt + 1);
      assert.equal(pending.lastFailure.message, `attempt ${attempt} failed`);
      const interval = timestampMs(pending.scheduledTime) - timestampMs(pending.lastAttemptCompleteTime);
      intervals.push(interval);
      if (attempt < 3) {
        await elapse(driver, interval + 50);
        task = await driver.pollActivityTask(ACTIVITY_QUEUE);
      }
    }
    assert.deepEqual(intervals, [100, 200, 350]);
  });
});

test('describe reports nextAttemptScheduleTime and currentRetryInterval while a retry waits out its backoff', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'next-attempt-time', {
      retryPolicy: { initialInterval: { seconds: 5 }, maximumAttempts: 3 },
    });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE), { message: 'boom' });

    const pending = await pendingActivity(driver, 'next-attempt-time');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
    assert.ok(pending.nextAttemptScheduleTime, 'nextAttemptScheduleTime is set');
    assert.equal(timestampMs(pending.nextAttemptScheduleTime) - timestampMs(pending.lastAttemptCompleteTime), 5_000);
    assert.equal(durationMs(pending.currentRetryInterval), 5_000);
  });
});

test('an application failure without nextRetryDelay is retried after the policy backoff', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'app-failure-backoff', {
      retryPolicy: { initialInterval: { seconds: 5 }, maximumAttempts: 3 },
    });
    await failWith(driver, await driver.pollActivityTask(ACTIVITY_QUEUE),
      { message: 'boom', applicationFailureInfo: { type: 'MyError' } });

    const pending = await pendingActivity(driver, 'app-failure-backoff');
    assert.equal(pending.attempt, 2);
    assert.equal(timestampMs(pending.scheduledTime) - timestampMs(pending.lastAttemptCompleteTime), 5_000,
      'the retry waits one initial interval');
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined, 'the retry is not available yet');
  });
});

test('heartbeats store their details for describe and report no cancel, pause, or reset', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await scheduleActivity(driver, 'heartbeat', { heartbeatTimeout: { seconds: 30 } });
    const task = await driver.pollActivityTask(ACTIVITY_QUEUE);

    const before = Date.now();
    const response = await driver.rpc('recordActivityTaskHeartbeat', {
      taskToken: task.taskToken, identity: 'activity-worker', details: jsonPayloads({ progress: 1 }),
    });
    const after = Date.now();
    assert.equal(response.cancelRequested, false);
    assert.equal(response.activityPaused, false);
    assert.equal(response.activityReset, false);

    let pending = await pendingActivity(driver, 'heartbeat');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_STARTED);
    assert.equal(pending.attempt, 1);
    assert.equal(pending.lastWorkerIdentity, 'activity-worker');
    assert.equal(timestampMs(pending.lastStartedTime), timestampMs(task.startedTime));
    assert.deepEqual(decodePayloads(pending.heartbeatDetails), [{ progress: 1 }]);
    const heartbeatTime = timestampMs(pending.lastHeartbeatTime);
    assert.ok(heartbeatTime >= before - 1 && heartbeatTime <= after + 1, 'lastHeartbeatTime is the time of the heartbeat');

    // A heartbeat addressed by activity ID replaces the details.
    const byId = await driver.rpc('recordActivityTaskHeartbeatById', {
      workflowId: 'heartbeat', runId, activityId: 'a1', identity: 'activity-worker', details: jsonPayloads({ progress: 2 }),
    });
    assert.equal(byId.cancelRequested, false);
    pending = await pendingActivity(driver, 'heartbeat');
    assert.deepEqual(decodePayloads(pending.heartbeatDetails), [{ progress: 2 }]);

    await driver.rpc('respondActivityTaskCompleted', { taskToken: task.taskToken, result: jsonPayloads('done') });
    await expectRpcError(driver.rpc('recordActivityTaskHeartbeat', {
      taskToken: task.taskToken, details: jsonPayloads({ progress: 3 }),
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('recordActivityTaskHeartbeatById', {
      workflowId: 'heartbeat', runId, activityId: 'a1', details: jsonPayloads({ progress: 3 }),
    }), status.NOT_FOUND);
  });
});

test('task-token heartbeats skip unrelated activity payloads and observe new cancellations by schedule', async t => {
  await withDriver(NAMESPACE, async driver => {
    const workflowId = 'heartbeat-schedules';
    const { taskQueue } = await driver.startAndComplete(workflowId, [
      command.scheduleActivity('running'),
      command.scheduleActivity('other', { taskQueue: { name: 'other-queue' } }),
    ]);
    const running = await driver.pollActivityTask(ACTIVITY_QUEUE);
    const other = await driver.pollActivityTask('other-queue');
    const heartbeat = (task: RpcResponse) => driver.rpc('recordActivityTaskHeartbeat', { taskToken: task.taskToken });
    assert.equal((await heartbeat(running)).cancelRequested, false);

    const task = await wakeWorkflow(driver, workflowId, taskQueue);
    await driver.completeWorkflowTask(task, [command.requestCancelActivity(Number(other.scheduledEventId))]);
    assert.equal((await heartbeat(other)).cancelRequested, true);
    const decode = t.mock.method(temporal.api.history.v1.HistoryEvent, 'decode');
    assert.equal((await heartbeat(running)).cancelRequested, false);
    const decodedSchedules = decode.mock.calls.flatMap(({ result }) =>
      result?.activityTaskScheduledEventAttributes ? [result.activityTaskScheduledEventAttributes.activityId] : []);
    assert.deepEqual(decodedSchedules, ['running']);
    assert.ok(!decode.mock.calls.some(({ result }) => result?.workflowExecutionStartedEventAttributes));
    decode.mock.restore();

    const next = await wakeWorkflow(driver, workflowId, taskQueue);
    await driver.completeWorkflowTask(next, [command.requestCancelActivity(Number(running.scheduledEventId))]);
    assert.equal((await heartbeat(running)).cancelRequested, true);
  });
});

test('the heartbeat timeout counts from the last heartbeat and times out with the last details', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { scheduledEventId } = await scheduleActivity(driver, 'heartbeat-timeout', {
      heartbeatTimeout: { seconds: 2 }, retryPolicy: { maximumAttempts: 1 },
    });
    const task = await driver.pollActivityTask(ACTIVITY_QUEUE);
    const startedAt = timestampMs(task.startedTime);
    await sleep(1_200);
    await driver.rpc('recordActivityTaskHeartbeat', { taskToken: task.taskToken, details: jsonPayloads('checkpoint') });
    const heartbeatAt = Date.now();

    // Past the start's heartbeat deadline, but within one heartbeat timeout of the heartbeat.
    await sleep(Math.max(startedAt + 2_150, heartbeatAt + 500) - Date.now());
    const passStartedAt = Date.now();
    await driver.harness.service.processDueTimers();
    // The check needs the pass to run between the two deadlines; on a badly overloaded machine it is skipped.
    if (passStartedAt >= startedAt + 2_000 && Date.now() < heartbeatAt + 2_000) {
      assert.deepEqual(await driver.historyNames('heartbeat-timeout'),
        [...FIRST_WORKFLOW_TASK_EVENTS, 'ACTIVITY_TASK_SCHEDULED'],
        'the heartbeat moved the deadline, so the activity is still running');
    }

    await elapse(driver, heartbeatAt + 2_100 - Date.now());
    const history = await driver.history('heartbeat-timeout');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_TIMED_OUT', 'WORKFLOW_TASK_SCHEDULED']);
    assert.equal(history[5]!.activityTaskStartedEventAttributes.attempt, 1);
    const timedOut = history[6]!.activityTaskTimedOutEventAttributes;
    assert.equal(Number(timedOut.scheduledEventId), scheduledEventId);
    assert.equal(Number(timedOut.startedEventId), 6);
    assert.equal(timedOut.retryState, RetryState.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED);
    assert.equal(timedOut.failure.message, 'activity Heartbeat timeout');
    assert.equal(timedOut.failure.timeoutFailureInfo.timeoutType, TimeoutType.TIMEOUT_TYPE_HEARTBEAT);
    assert.deepEqual(decodePayloads(timedOut.failure.timeoutFailureInfo.lastHeartbeatDetails), ['checkpoint']);

    await expectRpcError(driver.rpc('recordActivityTaskHeartbeat', {
      taskToken: task.taskToken, details: jsonPayloads('too late'),
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('respondActivityTaskCompleted', {
      taskToken: task.taskToken, result: jsonPayloads('too late'),
    }), status.NOT_FOUND);
  });
});

test('a heartbeat timeout is retried and the next attempt receives the last heartbeat details', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'heartbeat-retry', {
      heartbeatTimeout: { seconds: 1 }, retryPolicy: { initialInterval: seconds(0.1), maximumAttempts: 3 },
    });
    const first = await driver.pollActivityTask(ACTIVITY_QUEUE);
    await driver.rpc('recordActivityTaskHeartbeat', { taskToken: first.taskToken, details: jsonPayloads({ offset: 7 }) });

    await elapse(driver, 1_100);
    const pending = await pendingActivity(driver, 'heartbeat-retry');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
    assert.equal(pending.attempt, 2);
    assert.equal(pending.lastFailure.timeoutFailureInfo.timeoutType, TimeoutType.TIMEOUT_TYPE_HEARTBEAT);
    assert.deepEqual(decodePayloads(pending.heartbeatDetails), [{ offset: 7 }], 'heartbeat details survive the retry');
    assert.deepEqual(await driver.historyNames('heartbeat-retry'), [...FIRST_WORKFLOW_TASK_EVENTS, 'ACTIVITY_TASK_SCHEDULED']);

    await elapse(driver, 150);
    const second = await driver.pollActivityTask(ACTIVITY_QUEUE);
    assert.equal(second.attempt, 2);
    assert.deepEqual(decodePayloads(second.heartbeatDetails), [{ offset: 7 }]);
    await expectRpcError(driver.rpc('recordActivityTaskHeartbeat', { taskToken: first.taskToken }), status.NOT_FOUND);
    await driver.rpc('respondActivityTaskCompleted', { taskToken: second.taskToken, result: jsonPayloads('resumed') });

    const history = await driver.history('heartbeat-retry');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED']);
    const started = history[5]!.activityTaskStartedEventAttributes;
    assert.equal(started.attempt, 2);
    assert.equal(started.lastFailure.message, 'activity Heartbeat timeout');
    assert.equal(started.lastFailure.timeoutFailureInfo.timeoutType, TimeoutType.TIMEOUT_TYPE_HEARTBEAT);
  });
});

test('an activity nobody polls times out schedule-to-start without a started event', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { scheduledEventId } = await scheduleActivity(driver, 'schedule-to-start', {
      scheduleToStartTimeout: { seconds: 1 }, retryPolicy: { initialInterval: seconds(0.1), maximumAttempts: 5 },
    });
    await elapse(driver, 1_100);

    const history = await driver.history('schedule-to-start');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_TIMED_OUT', 'WORKFLOW_TASK_SCHEDULED']);
    const timedOut = history[5]!.activityTaskTimedOutEventAttributes;
    assert.equal(Number(timedOut.scheduledEventId), scheduledEventId);
    assert.equal(Number(timedOut.startedEventId), 0);
    assert.equal(timedOut.retryState, RetryState.RETRY_STATE_TIMEOUT, 'schedule-to-start timeouts are never retried');
    assert.equal(timedOut.failure.message, 'activity ScheduleToStart timeout');
    assert.equal(timedOut.failure.timeoutFailureInfo.timeoutType, TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START);
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined, 'the timed-out task is no longer dispatched');
    assert.deepEqual((await driver.describe('schedule-to-start')).pendingActivities, []);
  });
});

test('a started activity times out schedule-to-close and gives up retrying', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { scheduledEventId } = await scheduleActivity(driver, 'schedule-to-close', {
      scheduleToCloseTimeout: { seconds: 1 }, startToCloseTimeout: { seconds: 10 },
      retryPolicy: { initialInterval: seconds(0.1), maximumAttempts: 5 },
    });
    const scheduled = (await driver.history('schedule-to-close'))[4]!.activityTaskScheduledEventAttributes;
    assert.equal(durationMs(scheduled.startToCloseTimeout), 1_000, 'startToClose is capped at scheduleToClose');
    assert.equal(durationMs(scheduled.scheduleToStartTimeout), 1_000, 'scheduleToStart defaults to scheduleToClose');

    const task = await driver.pollActivityTask(ACTIVITY_QUEUE);
    assert.equal(durationMs(task.startToCloseTimeout), 1_000);
    await elapse(driver, 1_100);

    const history = await driver.history('schedule-to-close');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_TIMED_OUT', 'WORKFLOW_TASK_SCHEDULED']);
    const timedOut = history[6]!.activityTaskTimedOutEventAttributes;
    assert.equal(Number(timedOut.scheduledEventId), scheduledEventId);
    assert.equal(Number(timedOut.startedEventId), 6);
    assert.equal(timedOut.retryState, RetryState.RETRY_STATE_TIMEOUT);
    assert.equal(timedOut.failure.timeoutFailureInfo.timeoutType, TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE);
    assert.equal(timedOut.failure.message,
      'Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying');
    await expectRpcError(driver.rpc('respondActivityTaskCompleted', {
      taskToken: task.taskToken, result: jsonPayloads('too late'),
    }), status.NOT_FOUND);
  });
});

test('a never-started activity whose schedule-to-start and schedule-to-close deadlines pass together times out once', async () => {
  await withDriver(NAMESPACE, async driver => {
    await scheduleActivity(driver, 'double-timeout', {
      scheduleToCloseTimeout: { seconds: 1 }, startToCloseTimeout: { seconds: 1 },
    });
    await elapse(driver, 1_100);
    await driver.harness.service.processDueTimers();

    const history = await driver.history('double-timeout');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_TIMED_OUT', 'WORKFLOW_TASK_SCHEDULED']);
    const timedOut = history[5]!.activityTaskTimedOutEventAttributes;
    assert.equal(Number(timedOut.startedEventId), 0);
    assert.equal(timedOut.retryState, RetryState.RETRY_STATE_TIMEOUT);
  });
});

test('cancelling a started activity records the request, tells the heartbeat, and completes as canceled', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { taskQueue, scheduledEventId } = await scheduleActivity(driver, 'cancel-started');
    const activityTask = await driver.pollActivityTask(ACTIVITY_QUEUE);
    const workflowTask = await wakeWorkflow(driver, 'cancel-started', taskQueue);
    await driver.completeWorkflowTask(workflowTask, [command.requestCancelActivity(scheduledEventId)]);

    let history = await driver.history('cancel-started');
    assert.deepEqual(eventNames(history).slice(4), [
      'ACTIVITY_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_COMPLETED', 'ACTIVITY_TASK_CANCEL_REQUESTED',
    ], 'the cancel request of a running activity waits for the worker');
    const cancelRequested = history[9]!;
    assert.equal(Number(cancelRequested.activityTaskCancelRequestedEventAttributes.scheduledEventId), scheduledEventId);
    assert.equal(Number(cancelRequested.activityTaskCancelRequestedEventAttributes.workflowTaskCompletedEventId), 9);
    assert.equal((await pendingActivity(driver, 'cancel-started')).state,
      PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED);

    const heartbeat = await driver.rpc('recordActivityTaskHeartbeat', { taskToken: activityTask.taskToken });
    assert.equal(heartbeat.cancelRequested, true);

    await driver.rpc('respondActivityTaskCanceled', {
      taskToken: activityTask.taskToken, identity: 'activity-worker', details: jsonPayloads('cleaned up'),
    });
    history = await driver.history('cancel-started');
    assert.deepEqual(eventNames(history).slice(10),
      ['ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_CANCELED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.equal(history[10]!.activityTaskStartedEventAttributes.attempt, 1);
    const canceled = history[11]!.activityTaskCanceledEventAttributes;
    assert.equal(Number(canceled.scheduledEventId), scheduledEventId);
    assert.equal(Number(canceled.startedEventId), 11);
    assert.equal(canceled.identity, 'activity-worker');
    assert.deepEqual(decodePayloads(canceled.details), ['cleaned up']);
    assert.deepEqual((await driver.describe('cancel-started')).pendingActivities, []);
    const next = await driver.pollWorkflowTask(taskQueue);
    eventOfType(next.history.events, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED);
  });
});

test('the canceled event of a started activity references the cancel request', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { taskQueue, scheduledEventId } = await scheduleActivity(driver, 'cancel-reference');
    const activityTask = await driver.pollActivityTask(ACTIVITY_QUEUE);
    await driver.completeWorkflowTask(await wakeWorkflow(driver, 'cancel-reference', taskQueue),
      [command.requestCancelActivity(scheduledEventId)]);
    await driver.rpc('respondActivityTaskCanceled', { taskToken: activityTask.taskToken, details: jsonPayloads('bye') });

    const history = await driver.history('cancel-reference');
    const cancelRequestedId = Number(eventOfType(history, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED).eventId);
    const canceled = eventOfType(history, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED).activityTaskCanceledEventAttributes;
    assert.equal(Number(canceled.latestCancelRequestedEventId), cancelRequestedId);
  });
});

test('cancelling an activity that has not started cancels it immediately without a started event', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { taskQueue, scheduledEventId } = await scheduleActivity(driver, 'cancel-scheduled');
    await driver.completeWorkflowTask(await wakeWorkflow(driver, 'cancel-scheduled', taskQueue),
      [command.requestCancelActivity(scheduledEventId)]);

    const history = await driver.history('cancel-scheduled');
    assert.deepEqual(eventNames(history).slice(4), [
      'ACTIVITY_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_COMPLETED', 'ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_CANCELED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    const canceled = history[10]!.activityTaskCanceledEventAttributes;
    assert.equal(Number(canceled.scheduledEventId), scheduledEventId);
    assert.equal(Number(canceled.startedEventId), 0);
    assert.equal(Number(canceled.latestCancelRequestedEventId), 10);
    assert.equal(canceled.identity, 'workflow-worker');
    assert.deepEqual(decodePayloads(canceled.details), ['ACTIVITY_ID_NOT_STARTED']);
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined, 'the canceled activity is not dispatched');
    assert.deepEqual((await driver.describe('cancel-scheduled')).pendingActivities, []);
  });
});

test('a failure of a cancel-requested activity is not retried', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { taskQueue, scheduledEventId } = await scheduleActivity(driver, 'cancel-then-fail', {
      retryPolicy: { initialInterval: seconds(0.1), maximumAttempts: 5 },
    });
    const activityTask = await driver.pollActivityTask(ACTIVITY_QUEUE);
    await driver.completeWorkflowTask(await wakeWorkflow(driver, 'cancel-then-fail', taskQueue),
      [command.requestCancelActivity(scheduledEventId)]);
    await failWith(driver, activityTask, { message: 'failed while cancelling' });

    const history = await driver.history('cancel-then-fail');
    assert.deepEqual(eventNames(history).slice(9),
      ['ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    const failed = history[11]!.activityTaskFailedEventAttributes;
    assert.equal(failed.retryState, RetryState.RETRY_STATE_CANCEL_REQUESTED);
    assert.equal(Number(failed.startedEventId), 11);
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined);
  });
});

test('cancelling an unknown scheduled event fails the workflow task with BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { taskQueue } = await scheduleActivity(driver, 'cancel-unknown');
    const workflowTask = await wakeWorkflow(driver, 'cancel-unknown', taskQueue);
    // Temporal also answers INVALID_ARGUMENT here; that part is covered by the todo test below.
    await driver.completeWorkflowTask(workflowTask, [command.requestCancelActivity(99)]).catch(() => undefined);

    const history = await driver.history('cancel-unknown');
    assert.deepEqual(eventNames(history).slice(4), [
      'ACTIVITY_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED',
    ], 'the command batch is dropped and no cancel request is recorded');
    const failed = history[8]!.workflowTaskFailedEventAttributes;
    assert.equal(failed.cause, WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES);
    assert.equal(Number(failed.scheduledEventId), 7);
    assert.equal(Number(failed.startedEventId), 8);
    assert.equal(failed.identity, 'workflow-worker');
    assert.equal((await pendingActivity(driver, 'cancel-unknown')).state,
      PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED, 'the activity is untouched');
  });
});

test('RespondWorkflowTaskCompleted rejects a cancel of an unknown scheduled event with INVALID_ARGUMENT', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { taskQueue } = await scheduleActivity(driver, 'cancel-unknown-rpc');
    const workflowTask = await wakeWorkflow(driver, 'cancel-unknown-rpc', taskQueue);
    await expectRpcError(driver.completeWorkflowTask(workflowTask, [command.requestCancelActivity(99)]),
      status.INVALID_ARGUMENT);
  });
});

test('ById completion and failure address a running activity by workflow, run, and activity ID', async () => {
  await withDriver(NAMESPACE, async driver => {
    const completed = await scheduleActivity(driver, 'by-id-complete');
    await driver.pollActivityTask(ACTIVITY_QUEUE);
    await driver.rpc('respondActivityTaskCompletedById', {
      workflowId: 'by-id-complete', runId: completed.runId, activityId: 'a1', identity: 'async-completer',
      result: jsonPayloads('async result'),
    });
    let history = await driver.history('by-id-complete');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED']);
    const completedAttributes = history[6]!.activityTaskCompletedEventAttributes;
    assert.equal(Number(completedAttributes.scheduledEventId), completed.scheduledEventId);
    assert.equal(Number(completedAttributes.startedEventId), 6);
    assert.equal(completedAttributes.identity, 'async-completer');
    assert.deepEqual(decodePayloads(completedAttributes.result), ['async result']);
    await expectRpcError(driver.rpc('respondActivityTaskCompletedById', {
      workflowId: 'by-id-complete', runId: completed.runId, activityId: 'a1', result: jsonPayloads('again'),
    }), status.NOT_FOUND);

    const failed = await scheduleActivity(driver, 'by-id-fail', { retryPolicy: { maximumAttempts: 1 } });
    await driver.pollActivityTask(ACTIVITY_QUEUE);
    await driver.rpc('respondActivityTaskFailedById', {
      workflowId: 'by-id-fail', runId: failed.runId, activityId: 'a1', identity: 'async-completer',
      failure: { message: 'async failure' },
    });
    history = await driver.history('by-id-fail');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    const failedAttributes = history[6]!.activityTaskFailedEventAttributes;
    assert.equal(failedAttributes.failure.message, 'async failure');
    assert.equal(failedAttributes.identity, 'async-completer');
    assert.equal(failedAttributes.retryState, RetryState.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED);
    assert.equal(Number(failedAttributes.startedEventId), 6);
  });
});

test('ById cancellation completes a cancel-requested activity, and every ById call on an unknown activity is NOT_FOUND', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId, taskQueue, scheduledEventId } = await scheduleActivity(driver, 'by-id-cancel');
    await driver.pollActivityTask(ACTIVITY_QUEUE);
    const execution = { workflowId: 'by-id-cancel', runId };

    await expectRpcError(driver.rpc('respondActivityTaskCompletedById', {
      ...execution, activityId: 'missing', result: jsonPayloads(1),
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('respondActivityTaskFailedById', {
      ...execution, activityId: 'missing', failure: { message: 'x' },
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('respondActivityTaskCanceledById', {
      ...execution, activityId: 'missing',
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('recordActivityTaskHeartbeatById', {
      ...execution, activityId: 'missing', details: jsonPayloads(1),
    }), status.NOT_FOUND);
    assert.deepEqual(await driver.historyNames('by-id-cancel'), [...FIRST_WORKFLOW_TASK_EVENTS, 'ACTIVITY_TASK_SCHEDULED'],
      'the rejected calls changed nothing');

    await driver.completeWorkflowTask(await wakeWorkflow(driver, 'by-id-cancel', taskQueue),
      [command.requestCancelActivity(scheduledEventId)]);
    const heartbeat = await driver.rpc('recordActivityTaskHeartbeatById', { ...execution, activityId: 'a1' });
    assert.equal(heartbeat.cancelRequested, true);
    await driver.rpc('respondActivityTaskCanceledById', {
      ...execution, activityId: 'a1', identity: 'async-completer', details: jsonPayloads('stopped'),
    });

    const history = await driver.history('by-id-cancel');
    assert.deepEqual(eventNames(history).slice(9),
      ['ACTIVITY_TASK_CANCEL_REQUESTED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_CANCELED', 'WORKFLOW_TASK_SCHEDULED']);
    const canceled = history[11]!.activityTaskCanceledEventAttributes;
    assert.equal(Number(canceled.scheduledEventId), scheduledEventId);
    assert.equal(Number(canceled.startedEventId), 11);
    assert.equal(canceled.identity, 'async-completer');
    assert.deepEqual(decodePayloads(canceled.details), ['stopped']);
  });
});

test('completing a never-started activity by ID records a started event first', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId, scheduledEventId } = await scheduleActivity(driver, 'by-id-unstarted');
    await driver.rpc('respondActivityTaskCompletedById', {
      workflowId: 'by-id-unstarted', runId, activityId: 'a1', identity: 'force-completer', result: jsonPayloads('forced'),
    });

    const history = await driver.history('by-id-unstarted');
    assert.deepEqual(eventNames(history).slice(4),
      ['ACTIVITY_TASK_SCHEDULED', 'ACTIVITY_TASK_STARTED', 'ACTIVITY_TASK_COMPLETED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.equal(history[5]!.activityTaskStartedEventAttributes.identity, 'force-completer');
    const completed = history[6]!.activityTaskCompletedEventAttributes;
    assert.equal(Number(completed.scheduledEventId), scheduledEventId);
    assert.equal(Number(completed.startedEventId), 6);
  });
});

test('pauseActivity stops dispatch until unpauseActivity, and a running attempt learns of the pause by heartbeat', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await scheduleActivity(driver, 'pause');
    const execution = { workflowId: 'pause', runId };
    await driver.rpc('pauseActivity', { execution, id: 'a1', identity: 'operator', reason: 'maintenance' });

    let pending = await pendingActivity(driver, 'pause');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_PAUSED);
    assert.equal(pending.paused, true);
    assert.equal(pending.pauseInfo.manual.identity, 'operator');
    assert.equal(pending.pauseInfo.manual.reason, 'maintenance');
    assert.ok(timestampMs(pending.pauseInfo.pauseTime) > 0);
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined, 'a paused activity is not dispatched');

    await driver.rpc('unpauseActivity', { execution, id: 'a1', identity: 'operator' });
    pending = await pendingActivity(driver, 'pause');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
    assert.equal(pending.paused, false);
    assert.equal(pending.pauseInfo, null);
    const task = await driver.pollActivityTask(ACTIVITY_QUEUE);
    assert.equal(task.attempt, 1);

    await driver.rpc('pauseActivity', { execution, type: 'test-activity', identity: 'operator', reason: 'again' });
    pending = await pendingActivity(driver, 'pause');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED);
    assert.equal(pending.paused, true);
    const heartbeat = await driver.rpc('recordActivityTaskHeartbeat', { taskToken: task.taskToken });
    assert.equal(heartbeat.activityPaused, true);
    assert.equal(heartbeat.cancelRequested, false);

    await expectRpcError(driver.rpc('pauseActivity', { execution, id: 'missing', identity: 'operator' }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('unpauseActivity', { execution, id: 'missing', identity: 'operator' }), status.NOT_FOUND);
    assert.deepEqual(await driver.historyNames('pause'), [...FIRST_WORKFLOW_TASK_EVENTS, 'ACTIVITY_TASK_SCHEDULED'],
      'pausing writes no history');
  });
});

test('updateActivityOptions changes the options that describe and the next poll report', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await scheduleActivity(driver, 'update-options', {
      retryPolicy: { initialInterval: { seconds: 1 }, maximumAttempts: 2 },
    });
    const response = await driver.rpc('updateActivityOptions', {
      execution: { workflowId: 'update-options', runId }, id: 'a1', identity: 'operator',
      activityOptions: {
        startToCloseTimeout: { seconds: 7 },
        retryPolicy: { initialInterval: { seconds: 9 }, maximumAttempts: 9 },
      },
      updateMask: { paths: ['start_to_close_timeout', 'retry_policy.maximum_attempts'] },
    });
    assert.equal(durationMs(response.activityOptions.startToCloseTimeout), 7_000);
    assert.equal(response.activityOptions.retryPolicy.maximumAttempts, 9);
    assert.equal(durationMs(response.activityOptions.retryPolicy.initialInterval), 1_000,
      'fields outside the update mask keep their values');
    assert.equal(durationMs(response.activityOptions.scheduleToCloseTimeout), 60_000);

    const pending = await pendingActivity(driver, 'update-options');
    assert.equal(durationMs(pending.activityOptions.startToCloseTimeout), 7_000);
    assert.equal(pending.activityOptions.retryPolicy.maximumAttempts, 9);
    assert.equal(pending.maximumAttempts, 9);

    const task = await driver.pollActivityTask(ACTIVITY_QUEUE);
    assert.equal(durationMs(task.startToCloseTimeout), 7_000);
    assert.equal(task.retryPolicy.maximumAttempts, 9);
    assert.equal(durationMs(task.retryPolicy.initialInterval), 1_000);

    await expectRpcError(driver.rpc('updateActivityOptions', {
      execution: { workflowId: 'update-options', runId }, id: 'missing', identity: 'operator',
      activityOptions: { startToCloseTimeout: { seconds: 3 } }, updateMask: { paths: ['start_to_close_timeout'] },
    }), status.NOT_FOUND);
  });
});

test('updateActivityOptions rejects mask paths that are not activity option fields', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await scheduleActivity(driver, 'update-options-paths');
    const builtins = Object.getOwnPropertyNames(Object.prototype).sort();
    for (const path of [
      'retry_policy.constructor.prototype.name', 'priority.constructor.prototype.has_own_property',
      'task_queue.constructor.name', 'priority.to_string', 'retry_policy.unknown_field', 'retry_policy.', 'constructor',
    ]) {
      for (const activityOptions of [{ retryPolicy: { maximumAttempts: 3 } }, { priority: { priorityKey: 2 } }]) {
        await expectRpcError(driver.rpc('updateActivityOptions', {
          execution: { workflowId: 'update-options-paths', runId }, id: 'a1', identity: 'operator',
          activityOptions, updateMask: { paths: [path] },
        }), status.INVALID_ARGUMENT);
      }
      assert.deepEqual(Object.getOwnPropertyNames(Object.prototype).sort(), builtins, `${path} changed Object.prototype`);
    }
  });
});

test('updateActivityOptions of the retry policy does not append history events', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await scheduleActivity(driver, 'update-options-history');
    await driver.rpc('updateActivityOptions', {
      execution: { workflowId: 'update-options-history', runId }, id: 'a1', identity: 'operator',
      activityOptions: { startToCloseTimeout: { seconds: 7 }, retryPolicy: { maximumAttempts: 4 } },
      updateMask: { paths: ['start_to_close_timeout', 'retry_policy.maximum_attempts'] },
    });
    assert.equal((await pendingActivity(driver, 'update-options-history')).maximumAttempts, 4);
    assert.deepEqual(await driver.historyNames('update-options-history'),
      [...FIRST_WORKFLOW_TASK_EVENTS, 'ACTIVITY_TASK_SCHEDULED']);
  });
});

test('resetActivity restarts a backing-off activity at attempt 1 and clears its heartbeat details', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await scheduleActivity(driver, 'reset', {
      heartbeatTimeout: { seconds: 30 }, retryPolicy: { initialInterval: { seconds: 30 }, maximumAttempts: 5 },
    });
    const first = await driver.pollActivityTask(ACTIVITY_QUEUE);
    await driver.rpc('recordActivityTaskHeartbeat', { taskToken: first.taskToken, details: jsonPayloads('stale') });
    await failWith(driver, first, { message: 'boom' });
    let pending = await pendingActivity(driver, 'reset');
    assert.equal(pending.attempt, 2);
    assert.equal(await driver.pollActivityTaskOrNone(ACTIVITY_QUEUE), undefined, 'the retry waits 30s');

    await driver.rpc('resetActivity', {
      execution: { workflowId: 'reset', runId }, id: 'a1', identity: 'operator', resetHeartbeat: true,
    });
    pending = await pendingActivity(driver, 'reset');
    assert.equal(pending.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
    assert.equal(pending.attempt, 1);
    assert.equal(pending.heartbeatDetails, null);

    const task = await driver.pollActivityTask(ACTIVITY_QUEUE);
    assert.equal(task.attempt, 1, 'the reset activity is dispatched at once as attempt 1');
    assert.equal(task.heartbeatDetails, null);
    await expectRpcError(driver.rpc('resetActivity', {
      execution: { workflowId: 'reset', runId }, id: 'missing', identity: 'operator',
    }), status.NOT_FOUND);
  });
});
