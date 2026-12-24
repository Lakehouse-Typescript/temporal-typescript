import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  command,
  durationMs,
  enums,
  eventNames,
  expectRpcError,
  jsonPayloads,
  seconds,
  status,
  timestampMs,
  withDriver,
  type RpcResponse,
  type WorkflowDriver,
} from './support/workflow-driver.js';

const { TaskQueueKind, TimeoutType, WorkflowTaskFailedCause } = enums;

function stickyAttributes(stickyQueue: string, normalQueue: string, scheduleToStartSeconds = 5): Record<string, unknown> {
  return {
    stickyAttributes: {
      workerTaskQueue: { name: stickyQueue, kind: TaskQueueKind.TASK_QUEUE_KIND_STICKY, normalName: normalQueue },
      scheduleToStartTimeout: seconds(scheduleToStartSeconds),
    },
  };
}

function pollSticky(driver: WorkflowDriver, stickyQueue: string, normalQueue: string): Promise<RpcResponse | undefined> {
  return driver.pollWorkflowTaskOrNone(stickyQueue, {
    taskQueue: { name: stickyQueue, kind: TaskQueueKind.TASK_QUEUE_KIND_STICKY, normalName: normalQueue },
  });
}

function eventIds(events: readonly RpcResponse[]): number[] {
  return events.map(event => Number(event.eventId));
}

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

test('a polled workflow task carries the execution, the event IDs, and the full history so far', async () => {
  await withDriver('wft-poll', async driver => {
    const runId = await driver.start('poll-fields', {
      taskQueue: 'poll-queue', workflowType: 'poll-type', input: jsonPayloads('hello'),
    });
    const before = Date.now();
    const task = await driver.pollWorkflowTask('poll-queue');
    assert.equal(task.workflowExecution.workflowId, 'poll-fields');
    assert.equal(task.workflowExecution.runId, runId);
    assert.equal(task.workflowType.name, 'poll-type');
    assert.equal(Number(task.previousStartedEventId), 0, 'the first task has no previous started event');
    assert.equal(Number(task.startedEventId), 3);
    assert.equal(Number(task.attempt), 1);
    assert.equal(task.workflowExecutionTaskQueue.name, 'poll-queue');
    assert.equal(task.nextPageToken.length, 0);
    assert.deepEqual(eventNames(task.history.events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
    ]);
    assert.deepEqual(eventIds(task.history.events), [1, 2, 3]);
    const started = task.history.events[2].workflowTaskStartedEventAttributes;
    assert.equal(Number(started.scheduledEventId), 2);
    assert.equal(started.identity, 'workflow-worker');
    assert.ok(timestampMs(task.scheduledTime) <= timestampMs(task.startedTime));
    assert.ok(timestampMs(task.startedTime) >= before - 1_000);

    assert.equal(await driver.pollWorkflowTaskOrNone('poll-queue'), undefined,
      'a started workflow task is not delivered to a second poller');
  });
});

test('RespondWorkflowTaskFailed records the cause, failure and identity and keeps the workflow running', async () => {
  await withDriver('wft-fail', async driver => {
    await driver.start('fails', { taskQueue: 'fail-queue' });
    const task = await driver.pollWorkflowTask('fail-queue');
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: task.taskToken,
      cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
      failure: { message: 'nondeterminism detected', applicationFailureInfo: { type: 'PanicError' } },
      identity: 'crashing-worker',
      binaryChecksum: 'build-7',
    });

    const events = await driver.history('fails');
    // History reads include the transient schedule before the retry starts.
    assert.deepEqual(eventNames(events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const failed = events[3]!.workflowTaskFailedEventAttributes;
    assert.equal(Number(failed.scheduledEventId), 2);
    assert.equal(Number(failed.startedEventId), 3);
    assert.equal(failed.cause, WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE);
    assert.equal(failed.failure.message, 'nondeterminism detected');
    assert.equal(failed.failure.applicationFailureInfo.type, 'PanicError');
    assert.equal(failed.identity, 'crashing-worker');
    assert.equal(failed.binaryChecksum, 'build-7');

    const described = await driver.describe('fails');
    assert.equal(described.workflowExecutionInfo.status, enums.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);

    await expectRpcError(driver.rpc('respondWorkflowTaskFailed', {
      taskToken: task.taskToken, cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNSPECIFIED,
    }), status.NOT_FOUND);
    await expectRpcError(driver.completeWorkflowTask(task, [command.completeWorkflow()]), status.NOT_FOUND);
    assert.equal((await driver.history('fails')).length, 5, 'the used token changed nothing');
  });
});

test('the retry after a workflow task failure is attempt 2 and carries its transient events', async () => {
  await withDriver('wft-retry', async driver => {
    await driver.start('retries', { taskQueue: 'retry-queue' });
    const first = await driver.pollWorkflowTask('retry-queue');
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: first.taskToken,
      cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
      failure: { message: 'boom' },
    });

    const retry = await driver.pollWorkflowTask('retry-queue');
    assert.equal(Number(retry.attempt), 2);
    assert.equal(Number(retry.startedEventId), 6);
    assert.deepEqual(eventNames(retry.history.events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
    ]);
    assert.equal(Number(retry.history.events[4].workflowTaskScheduledEventAttributes.attempt), 2);

    await driver.completeWorkflowTask(retry, [command.completeWorkflow('done')]);
    const events = await driver.history('retries');
    assert.deepEqual(eventNames(events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_COMPLETED',
    ]);
    const completed = events[6]!.workflowTaskCompletedEventAttributes;
    assert.equal(Number(completed.scheduledEventId), 5);
    assert.equal(Number(completed.startedEventId), 6);
  });
});

test('a workflow task that is not completed within its start-to-close timeout times out', async () => {
  await withDriver('wft-timeout', async driver => {
    await driver.start('slow-worker', { taskQueue: 'slow-queue', workflowTaskTimeout: seconds(1) });
    const task = await driver.pollWorkflowTask('slow-queue');
    await sleep(1_100);
    await driver.harness.service.processDueTimers();

    const events = await driver.history('slow-worker');
    assert.deepEqual(eventNames(events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_TIMED_OUT',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const timedOut = events[3]!.workflowTaskTimedOutEventAttributes;
    assert.equal(Number(timedOut.scheduledEventId), 2);
    assert.equal(Number(timedOut.startedEventId), 3);
    assert.equal(timedOut.timeoutType, TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE);

    await expectRpcError(driver.completeWorkflowTask(task, [command.completeWorkflow()]), status.NOT_FOUND);
    assert.equal((await driver.history('slow-worker')).length, 5, 'the late completion was not recorded');
  });
});

test('a transient workflow task timeout hands its buffered signals to the next workflow task', async () => {
  await withDriver('wft-retry-timeout', async driver => {
    await driver.start('retried', { taskQueue: 'retry-queue', workflowTaskTimeout: seconds(1) });
    const first = await driver.pollWorkflowTask('retry-queue');
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: first.taskToken, identity: 'worker', failure: { message: 'boom' },
      cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
    });
    await driver.pollWorkflowTask('retry-queue');
    // Attempt 2 is transient, so its scheduled/started events stay out of persisted history.
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'retried' }, signalName: 'nudge', identity: 'client', requestId: 'nudge-1',
    });
    await sleep(1_100);
    await driver.harness.service.processDueTimers();

    // As in Temporal, the signal is written and a new, normal task follows it.
    const flushed = [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_FAILED',
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_TIMED_OUT',
      'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED',
    ];
    assert.deepEqual(eventNames(await driver.history('retried')), flushed);
    const next = await driver.pollWorkflowTaskOrNone('retry-queue');
    assert.ok(next, 'the workflow is not left without a workflow task');
    assert.equal(Number(next.attempt), 1);
    assert.deepEqual(eventNames(next.history.events), [...flushed, 'WORKFLOW_TASK_STARTED']);
    await driver.completeWorkflowTask(next, [command.startTimer('retry-complete', 3_600)]);

    const eventsAfterRetry = await driver.history('retried');
    assert.deepEqual(eventNames(eventsAfterRetry), [
      ...flushed, 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED',
    ]);
    assert.deepEqual(eventsAfterRetry.map(event => Number(event.eventId)), eventsAfterRetry.map((_, index) => index + 1));
    assert.equal(eventsAfterRetry[7]!.workflowExecutionSignaledEventAttributes.signalName, 'nudge');
  });
});

test('a workflow task scheduled with a 1s task timeout records that timeout on its scheduled event', async () => {
  await withDriver('wft-timeout-attr', async driver => {
    await driver.start('task-timeout', { taskQueue: 'tt-queue', workflowTaskTimeout: seconds(1) });
    const events = await driver.history('task-timeout');
    const scheduled = events[1]!.workflowTaskScheduledEventAttributes;
    assert.equal(scheduled.taskQueue.name, 'tt-queue');
    assert.equal(durationMs(scheduled.startToCloseTimeout), 1_000);
    assert.equal(Number(scheduled.attempt), 1);
    assert.equal(durationMs(events[0]!.workflowExecutionStartedEventAttributes.workflowTaskTimeout), 1_000);
  });
});

test('after a sticky completion the next workflow task goes to the sticky queue with only the new events', async () => {
  await withDriver('sticky', async driver => {
    await driver.start('sticky-wf', { taskQueue: 'normal-queue' });
    const first = await driver.pollWorkflowTask('normal-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('wait', 3_600)],
      stickyAttributes('worker-1-sticky', 'normal-queue'));

    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'sticky-wf' }, signalName: 'wake', identity: 'signaler', requestId: 'wake-1',
    });
    assert.equal(await driver.pollWorkflowTaskOrNone('normal-queue'), undefined,
      'the task is not dispatched to the normal queue while the workflow is sticky');

    const stickyTask = await pollSticky(driver, 'worker-1-sticky', 'normal-queue');
    assert.ok(stickyTask, 'the sticky worker receives the task');
    assert.equal(Number(stickyTask.previousStartedEventId), 3);
    assert.equal(Number(stickyTask.startedEventId), 8);
    assert.equal(stickyTask.workflowExecutionTaskQueue.name, 'normal-queue');
    // Sticky workers keep the workflow cached, so only events after the previous started event are sent.
    assert.deepEqual(eventIds(stickyTask.history.events), [4, 5, 6, 7, 8]);
    assert.deepEqual(eventNames(stickyTask.history.events), [
      'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
    ]);

    await driver.completeWorkflowTask(stickyTask, [command.completeWorkflow()]);
    assert.equal((await driver.describe('sticky-wf')).workflowExecutionInfo.status,
      enums.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
  });
});

test('a workflow task scheduled on a sticky queue records the sticky queue in its scheduled event', async () => {
  await withDriver('sticky-event', async driver => {
    await driver.start('sticky-event-wf', { taskQueue: 'normal-queue' });
    const first = await driver.pollWorkflowTask('normal-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('wait', 3_600)],
      stickyAttributes('worker-3-sticky', 'normal-queue'));
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'sticky-event-wf' }, signalName: 'wake', requestId: 'wake-6',
    });
    const events = await driver.history('sticky-event-wf');
    assert.equal(eventNames(events).at(-1), 'WORKFLOW_TASK_SCHEDULED');
    const scheduled = events.at(-1)!.workflowTaskScheduledEventAttributes;
    assert.equal(scheduled.taskQueue.name, 'worker-3-sticky');
    assert.equal(scheduled.taskQueue.kind, TaskQueueKind.TASK_QUEUE_KIND_STICKY);
    assert.equal(scheduled.taskQueue.normalName, 'normal-queue');
  });
});

test('ResetStickyTaskQueue sends the next workflow task, with full history, to the normal queue', async () => {
  await withDriver('sticky-reset', async driver => {
    const runId = await driver.start('reset-sticky', { taskQueue: 'normal-queue' });
    const first = await driver.pollWorkflowTask('normal-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('wait', 3_600)],
      stickyAttributes('worker-2-sticky', 'normal-queue'));

    await driver.rpc('resetStickyTaskQueue', { execution: { workflowId: 'reset-sticky', runId } });
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'reset-sticky' }, signalName: 'wake', requestId: 'wake-2',
    });
    assert.equal(await pollSticky(driver, 'worker-2-sticky', 'normal-queue'), undefined);
    const task = await driver.pollWorkflowTask('normal-queue');
    assert.deepEqual(eventIds(task.history.events), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert.equal(task.history.events[6].workflowTaskScheduledEventAttributes.taskQueue.name, 'normal-queue');

    await expectRpcError(driver.rpc('resetStickyTaskQueue', { execution: { workflowId: 'missing' } }), status.NOT_FOUND);
  });
});

test('a sticky task that no sticky worker picks up times out schedule-to-start and moves to the normal queue', async () => {
  await withDriver('sticky-timeout', async driver => {
    await driver.start('sticky-expire', { taskQueue: 'normal-queue' });
    const first = await driver.pollWorkflowTask('normal-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('wait', 3_600)],
      stickyAttributes('dead-worker-sticky', 'normal-queue', 1));
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'sticky-expire' }, signalName: 'wake', requestId: 'wake-3',
    });
    await sleep(1_100);
    await driver.harness.service.processDueTimers();

    const events = await driver.history('sticky-expire');
    assert.deepEqual(eventNames(events).slice(6), [
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_TIMED_OUT', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    const timedOut = events[7]!.workflowTaskTimedOutEventAttributes;
    assert.equal(Number(timedOut.scheduledEventId), 7);
    assert.equal(Number(timedOut.startedEventId), 0, 'the sticky task was never started');
    assert.equal(timedOut.timeoutType, TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START);
    const rescheduled = events[8]!.workflowTaskScheduledEventAttributes;
    assert.equal(rescheduled.taskQueue.name, 'normal-queue');
    assert.equal(Number(rescheduled.attempt), 1);

    assert.equal(await pollSticky(driver, 'dead-worker-sticky', 'normal-queue'), undefined);
    const task = await driver.pollWorkflowTask('normal-queue');
    assert.equal(Number(task.startedEventId), 10);
    assert.deepEqual(eventIds(task.history.events), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  });
});

test('failing a sticky workflow task clears stickiness so the retry runs on the normal queue', async () => {
  await withDriver('sticky-fail', async driver => {
    await driver.start('sticky-fails', { taskQueue: 'normal-queue' });
    const first = await driver.pollWorkflowTask('normal-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('wait', 3_600)],
      stickyAttributes('flaky-sticky', 'normal-queue'));
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'sticky-fails' }, signalName: 'wake', requestId: 'wake-4',
    });
    const stickyTask = await pollSticky(driver, 'flaky-sticky', 'normal-queue');
    assert.ok(stickyTask);
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: stickyTask.taskToken,
      cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_STICKY_TASK_QUEUE,
      failure: { message: 'cache evicted' },
    });
    const events = await driver.history('sticky-fails');
    assert.deepEqual(eventNames(events).slice(-2), ['WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.equal(events.at(-2)!.workflowTaskFailedEventAttributes.cause,
      WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_STICKY_TASK_QUEUE);

    assert.equal(await pollSticky(driver, 'flaky-sticky', 'normal-queue'), undefined,
      'the failed task is not retried on the sticky queue');
  });
});

test('the retry of a failed sticky workflow task is delivered on the normal queue with full history', async () => {
  await withDriver('sticky-fail-retry', async driver => {
    await driver.start('sticky-retry', { taskQueue: 'normal-queue' });
    const first = await driver.pollWorkflowTask('normal-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('wait', 3_600)],
      stickyAttributes('flaky-sticky-2', 'normal-queue'));
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'sticky-retry' }, signalName: 'wake', requestId: 'wake-7',
    });
    const stickyTask = await pollSticky(driver, 'flaky-sticky-2', 'normal-queue');
    assert.ok(stickyTask);
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: stickyTask.taskToken,
      cause: WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_STICKY_TASK_QUEUE,
    });
    const retry = await driver.pollWorkflowTask('normal-queue');
    assert.equal(Number(retry.previousStartedEventId), 3);
    assert.equal(Number(retry.history.events[0].eventId), 1, 'the normal-queue retry carries the full history');
    assert.equal(eventNames(retry.history.events).at(-1), 'WORKFLOW_TASK_STARTED');
  });
});

test('sticky attributes without a worker task queue name are rejected', async () => {
  await withDriver('sticky-invalid', async driver => {
    await driver.start('bad-sticky', { taskQueue: 'normal-queue' });
    const task = await driver.pollWorkflowTask('normal-queue');
    await expectRpcError(driver.completeWorkflowTask(task, [command.startTimer('wait', 3_600)], {
      stickyAttributes: { workerTaskQueue: { name: '' }, scheduleToStartTimeout: seconds(5) },
    }), status.INVALID_ARGUMENT, /stickyAttributes\.workerTaskQueue\.name/);
    const events = await driver.history('bad-sticky');
    assert.deepEqual(eventNames(events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
    ], 'the rejected completion recorded nothing');
  });
});

test('ShutdownWorker with a sticky queue moves that workflow\'s pending task back to the normal queue', async () => {
  await withDriver('sticky-shutdown', async driver => {
    await driver.start('shutdown-sticky', { taskQueue: 'normal-queue' });
    const first = await driver.pollWorkflowTask('normal-queue');
    await driver.completeWorkflowTask(first, [command.startTimer('wait', 3_600)],
      stickyAttributes('leaving-sticky', 'normal-queue'));
    await driver.rpc('shutdownWorker', { stickyTaskQueue: 'leaving-sticky', identity: 'workflow-worker', reason: 'bye' });
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'shutdown-sticky' }, signalName: 'wake', requestId: 'wake-5',
    });
    const task = await driver.pollWorkflowTask('normal-queue');
    assert.equal(Number(task.history.events[0].eventId), 1, 'the normal-queue task carries the full history');
  });
});
