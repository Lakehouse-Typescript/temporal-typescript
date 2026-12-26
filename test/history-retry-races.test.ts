import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import type { LeasedTask } from '../src/domain.js';
import { historyEventType } from '../src/history/workflow-service-helpers.js';
import { command, registerNamespace, WorkflowDriver } from './support/workflow-driver.js';
import {
  interposeOnce, startInProcessService, startPeerService, type InProcessService, type RpcResponse,
} from './support/in-process-service.js';

const { CommandType, EventType } = temporal.api.enums.v1;

// Each race is made deterministic with interposeOnce: the competing request runs to completion at the exact moment
// the first handler commits, after that handler has read the workflow.

type TimeoutProcessor = { processTimeoutTask(task: LeasedTask): Promise<void> };
type TaskRow = { task_kind: string; state: string; timeout_type: string | null; available_at: number };

const workflowId = 'workflow';
const activityScheduledEventId = 5;
const fastRetry = { initialInterval: { seconds: 0, nanos: 100_000_000 }, backoffCoefficient: 1, maximumAttempts: 10 };

async function registerAndStart(
  harness: InProcessService,
  namespace: string,
  workflow: Record<string, unknown> = {},
): Promise<{ runId: string; namespaceId: string }> {
  await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
  const started = await harness.rpc('startWorkflowExecution', {
    namespace, workflowId, workflowType: { name: 'workflow' },
    taskQueue: { name: 'workflow-queue' }, requestId: `start-${namespace}`, identity: 'test', ...workflow,
  });
  return { runId: String(started.runId), namespaceId: harness.store.getNamespaceByName(namespace)!.id };
}

function pollWorkflowTask(harness: InProcessService, namespace: string): Promise<RpcResponse> {
  return harness.rpc('pollWorkflowTaskQueue', { namespace, taskQueue: { name: 'workflow-queue' }, identity: 'workflow-worker' });
}

async function startWorkflowWithActivity(
  harness: InProcessService,
  namespace: string,
  activity: Record<string, unknown>,
): Promise<{ runId: string; namespaceId: string }> {
  const started = await registerAndStart(harness, namespace);
  const workflowTask = await pollWorkflowTask(harness, namespace);
  await harness.rpc('respondWorkflowTaskCompleted', {
    namespace, taskToken: workflowTask.taskToken, identity: 'workflow-worker',
    commands: [{
      commandType: CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      scheduleActivityTaskCommandAttributes: {
        activityId: 'activity-1', activityType: { name: 'activity' }, taskQueue: { name: 'activity-queue' },
        scheduleToCloseTimeout: { seconds: 600 }, ...activity,
      },
    }],
  });
  return started;
}

function pollActivity(harness: InProcessService, namespace: string, identity: string): Promise<RpcResponse> {
  return harness.rpc('pollActivityTaskQueue', { namespace, taskQueue: { name: 'activity-queue' }, identity });
}

function failActivity(harness: InProcessService, namespace: string, taskToken: unknown): Promise<RpcResponse> {
  return harness.rpc('respondActivityTaskFailed', {
    namespace, taskToken, identity: 'activity-worker',
    failure: { message: 'worker failure', applicationFailureInfo: { type: 'WorkerError' } },
  });
}

function signal(harness: Pick<InProcessService, 'rpc'>, namespace: string, runId: string): Promise<RpcResponse> {
  return harness.rpc('signalWorkflowExecution', {
    namespace, workflowExecution: { workflowId, runId }, signalName: 'racing-signal', identity: 'signaler',
  });
}

/** The activity's open tasks: its queued or leased activity and timeout tasks. */
function openActivityTasks(harness: InProcessService, runId: string): TaskRow[] {
  const db = (harness.store as unknown as { db: { prepare(sql: string): { all(...values: unknown[]): unknown[] } } }).db;
  return db.prepare(`SELECT task_kind, state, timeout_type, available_at FROM tasks
    WHERE run_id = ? AND scheduled_event_id = ? AND task_kind IN ('activity', 'timeout')
      AND state IN ('queued', 'leased') ORDER BY created_at`).all(runId, activityScheduledEventId) as TaskRow[];
}

function timeoutTypes(rows: TaskRow[]): string[] {
  return rows.filter(row => row.task_kind === 'timeout').map(row => String(row.timeout_type)).sort();
}

function activityTaskCount(rows: TaskRow[]): number {
  return rows.filter(row => row.task_kind === 'activity').length;
}

function leaseDueTimeouts(harness: InProcessService, namespaceId: string): LeasedTask[] {
  const tasks: LeasedTask[] = [];
  for (;;) {
    const task = harness.store.leaseTask(namespaceId, '', 'timeout', 'temporal-timeout-processor', 30_000);
    if (!task) return tasks;
    tasks.push(task);
  }
}

async function historyEventTypes(harness: InProcessService, namespace: string, runId: string): Promise<number[]> {
  const history = await harness.rpc('getWorkflowExecutionHistory', { namespace, execution: { workflowId, runId } });
  return (history.history?.events ?? []).map((event: RpcResponse) => Number(event.eventType));
}

function activityState(harness: InProcessService, namespaceId: string, runId: string) {
  return harness.store.getActivityExecutionState({ namespaceId, workflowId, runId }, activityScheduledEventId);
}

/** Captures console.error, console.warn and console.debug while `run` runs. */
async function captureConsole(run: () => Promise<unknown>): Promise<{ errors: string[]; warnings: string[]; debug: string[] }> {
  const original = { error: console.error, warn: console.warn, debug: console.debug };
  const errors: string[] = [];
  const warnings: string[] = [];
  const debug: string[] = [];
  console.error = (...args: unknown[]) => { errors.push(args.map(String).join(' ')); };
  console.warn = (...args: unknown[]) => { warnings.push(args.map(String).join(' ')); };
  console.debug = (...args: unknown[]) => { debug.push(args.map(String).join(' ')); };
  try {
    await run();
    return { errors, warnings, debug };
  } finally {
    Object.assign(console, original);
  }
}

const waitPastOneSecondTimeout = () => new Promise(resolve => setTimeout(resolve, 1_200));

interface ActivityRace {
  harness: InProcessService;
  namespace: string;
  runId: string;
  namespaceId: string;
  /** The first attempt's activity task, when the race polled it. */
  activityTask: RpcResponse;
  /** The other timeout tasks that were due and are now leased by the test. */
  otherDueTimeouts: LeasedTask[];
}

/**
 * Processes the due `timeoutType` timeout of the activity's first attempt while `compete` commits a competing
 * transition at the moment the timeout commits. Returns what was logged while the timeout was processed.
 */
async function withActivityTimeoutRace(
  namespace: string,
  activity: Record<string, unknown>,
  timeoutType: NonNullable<LeasedTask['timeoutType']>,
  compete: (race: ActivityRace) => Promise<unknown>,
  check: (race: ActivityRace, logged: { errors: string[]; debug: string[] }) => Promise<void>,
  options: { pollFirst?: boolean } = {},
): Promise<void> {
  let timeoutToken: string | undefined;
  let competing: (() => Promise<unknown>) | undefined;
  const harness = await startInProcessService(interposeOnce(
    'completeTaskAndAppendHistory', args => args[0] === timeoutToken, () => competing!()));
  const now = Date.now;
  try {
    const { runId, namespaceId } = await startWorkflowWithActivity(harness, namespace, activity);
    const activityTask = options.pollFirst === false ? {} : await pollActivity(harness, namespace, 'activity-worker');
    // Advance past the first deadline without sleeping through every race.
    Date.now = () => now() + 1_200;
    const dueTimeouts = leaseDueTimeouts(harness, namespaceId);
    const timeout = dueTimeouts.find(task => task.timeoutType === timeoutType);
    assert.ok(timeout, `the ${timeoutType} timeout is due`);
    timeoutToken = timeout.taskToken;
    const race: ActivityRace = {
      harness, namespace, runId, namespaceId, activityTask,
      otherDueTimeouts: dueTimeouts.filter(task => task !== timeout),
    };
    let competed = false;
    competing = async () => {
      await compete(race);
      competed = true;
    };
    const logged = await captureConsole(() => (harness.service as unknown as TimeoutProcessor).processTimeoutTask(timeout));
    assert.ok(competed, 'the competing transition committed inside the timeout commit');
    assert.deepEqual(logged.errors, [], 'the lost race is not logged as an error');
    await check(race, logged);
  } finally {
    Date.now = now;
    await harness.close();
  }
}

test('a worker failure committed while a start-to-close timeout is processed dispatches the retry once', async () => {
  let scheduleToCloseDeadline: number | undefined;
  await withActivityTimeoutRace('fail-vs-start-to-close', {
    startToCloseTimeout: { seconds: 1 }, retryPolicy: fastRetry,
  }, 'activity-start-to-close', async ({ harness, namespace, runId, activityTask }) => {
    scheduleToCloseDeadline = openActivityTasks(harness, runId)
      .find(row => row.timeout_type === 'activity-schedule-to-close')?.available_at;
    await failActivity(harness, namespace, activityTask.taskToken);
  }, async ({ harness, namespace, runId, namespaceId }, logged) => {
    assert.ok(logged.debug.some(line => line.includes('lost a race')), 'the timeout reports its lost race at debug level');
    const open = openActivityTasks(harness, runId);
    assert.equal(activityTaskCount(open), 1, 'one activity task for attempt 2');
    assert.deepEqual(timeoutTypes(open), ['activity-schedule-to-close', 'activity-schedule-to-start'],
      'one schedule-to-start timeout for attempt 2, and the schedule-to-close timeout is kept');
    assert.ok(scheduleToCloseDeadline);
    assert.equal(open.find(row => row.timeout_type === 'activity-schedule-to-close')?.available_at, scheduleToCloseDeadline,
      'the schedule-to-close timeout keeps its deadline');
    const state = activityState(harness, namespaceId, runId);
    assert.equal(state?.attempt, 2);
    assert.equal(state?.lastFailure?.message, 'worker failure', 'the worker failure is not overwritten by the timeout');
    assert.ok(!(await historyEventTypes(harness, namespace, runId)).includes(EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT));

    await new Promise(resolve => setTimeout(resolve, 200));
    const first = await pollActivity(harness, namespace, 'activity-worker-1');
    const second = await pollActivity(harness, namespace, 'activity-worker-2');
    assert.equal(first.attempt, 2);
    assert.equal(second.taskToken?.length ?? 0, 0, 'attempt 2 is not handed to a second worker');
  });
});

test('a worker failure committed while a heartbeat timeout is processed dispatches the retry once', async () => {
  await withActivityTimeoutRace('fail-vs-heartbeat', {
    startToCloseTimeout: { seconds: 60 }, heartbeatTimeout: { seconds: 1 }, retryPolicy: fastRetry,
  }, 'activity-heartbeat', ({ harness, namespace, activityTask }) =>
    failActivity(harness, namespace, activityTask.taskToken),
  async ({ harness, runId, namespaceId }) => {
    const open = openActivityTasks(harness, runId);
    assert.equal(activityTaskCount(open), 1, 'one activity task for attempt 2');
    assert.deepEqual(timeoutTypes(open), ['activity-schedule-to-close', 'activity-schedule-to-start']);
    const state = activityState(harness, namespaceId, runId);
    assert.equal(state?.attempt, 2);
    assert.equal(state?.lastFailure?.message, 'worker failure');
  });
});

test('two timeouts of the same attempt processed concurrently schedule the next attempt once', async () => {
  await withActivityTimeoutRace('heartbeat-vs-start-to-close', {
    startToCloseTimeout: { seconds: 1 }, heartbeatTimeout: { seconds: 1 }, retryPolicy: fastRetry,
  }, 'activity-heartbeat', async ({ harness, otherDueTimeouts }) => {
    // The start-to-close timeout of the same attempt is handled to completion first.
    const startToClose = otherDueTimeouts.find(task => task.timeoutType === 'activity-start-to-close');
    assert.ok(startToClose, 'the start-to-close timeout is due too');
    await (harness.service as unknown as TimeoutProcessor).processTimeoutTask(startToClose);
  }, async ({ harness, runId, namespaceId }) => {
    const open = openActivityTasks(harness, runId);
    assert.equal(activityTaskCount(open), 1, 'one activity task for attempt 2');
    assert.deepEqual(timeoutTypes(open), ['activity-schedule-to-close', 'activity-schedule-to-start']);
    const state = activityState(harness, namespaceId, runId);
    assert.equal(state?.attempt, 2);
    assert.equal(state?.lastFailure?.message, 'activity StartToClose timeout', 'the first timeout to commit wins');
  });
});

test('a worker start committed before the schedule-to-start timeout keeps its token', async () => {
  await withActivityTimeoutRace('start-vs-schedule-to-start', {
    scheduleToStartTimeout: { seconds: 1 }, startToCloseTimeout: { seconds: 60 },
  }, 'activity-schedule-to-start', async race => {
    race.activityTask = await pollActivity(race.harness, race.namespace, 'late-worker');
    assert.equal(race.activityTask.attempt, 1);
  }, async ({ harness, namespace, runId, activityTask }) => {
    assert.deepEqual(timeoutTypes(openActivityTasks(harness, runId)), ['activity-schedule-to-close', 'activity-start-to-close']);
    await harness.rpc('respondActivityTaskCompleted', { namespace, taskToken: activityTask.taskToken });
    assert.deepEqual((await historyEventTypes(harness, namespace, runId)).slice(-3), [
      EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
    ]);
  }, { pollFirst: false });
});

test('a schedule-to-close timeout includes the worker start that committed first', async () => {
  await withActivityTimeoutRace('start-vs-schedule-to-close', {
    scheduleToCloseTimeout: { seconds: 1 },
  }, 'activity-schedule-to-close', async ({ harness, namespace }) => {
    const activityTask = await pollActivity(harness, namespace, 'late-worker');
    assert.equal(activityTask.attempt, 1);
  }, async ({ harness, namespace, runId }) => {
    const result = await harness.rpc('getWorkflowExecutionHistory', { namespace, execution: { workflowId, runId } });
    const events = result.history.events as RpcResponse[];
    assert.equal(events[5]!.activityTaskStartedEventAttributes?.identity, 'late-worker');
    assert.equal(Number(events[6]!.activityTaskTimedOutEventAttributes.startedEventId), 6);
    assert.deepEqual(openActivityTasks(harness, runId), []);
  }, { pollFirst: false });
});

for (const maximumAttempts of [1, 2]) {
  test(`a heartbeat committed before timeout moves the deadline with maximumAttempts=${maximumAttempts}`, async () => {
    await withActivityTimeoutRace(`renew-vs-heartbeat-${maximumAttempts}`, {
      startToCloseTimeout: { seconds: 60 }, heartbeatTimeout: { seconds: 1 }, retryPolicy: { maximumAttempts },
    }, 'activity-heartbeat', ({ harness, namespace, activityTask }) =>
      harness.rpc('recordActivityTaskHeartbeat', { namespace, taskToken: activityTask.taskToken }),
    async ({ harness, namespace, runId, namespaceId, activityTask }) => {
      const key = { namespaceId, workflowId, runId };
      const heartbeat = harness.store.getActivityHeartbeat(key, activityScheduledEventId)!;
      const deadlines = openActivityTasks(harness, runId).filter(task => task.timeout_type === 'activity-heartbeat');
      assert.deepEqual(deadlines.map(task => task.available_at), [heartbeat.updatedAt + 1_000]);
      assert.equal(activityState(harness, namespaceId, runId)?.attempt, 1);
      await harness.rpc('respondActivityTaskCompleted', { namespace, taskToken: activityTask.taskToken });
      assert.deepEqual(openActivityTasks(harness, runId), []);
    });
  });
}

test('a schedule-to-start timeout processed while the attempt starts and fails does not time the activity out', async () => {
  await withActivityTimeoutRace('start-and-fail-vs-schedule-to-start', {
    scheduleToStartTimeout: { seconds: 1 }, startToCloseTimeout: { seconds: 60 }, retryPolicy: fastRetry,
  }, 'activity-schedule-to-start', async ({ harness, namespace }) => {
    const activityTask = await pollActivity(harness, namespace, 'late-worker');
    assert.equal(activityTask.attempt, 1);
    await failActivity(harness, namespace, activityTask.taskToken);
  }, async ({ harness, namespace, runId, namespaceId }) => {
    assert.ok(!(await historyEventTypes(harness, namespace, runId)).includes(EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT),
      'the activity is not timed out after its attempt started');
    const state = activityState(harness, namespaceId, runId);
    assert.equal(state?.attempt, 2);
    assert.equal(state?.lastFailure?.message, 'worker failure');
    assert.equal(activityTaskCount(openActivityTasks(harness, runId)), 1, 'one activity task for attempt 2');
  }, { pollFirst: false });
});

test('a start-to-close timeout committed between a pause requeue and its timeout refresh does not retry the attempt', async () => {
  // After a pause and an unpause, the worker (which saw the pause) cancels the attempt: the service requeues it and
  // then refreshes the activity's timeout tasks in a separate write. A start-to-close timeout that read the running
  // attempt before the requeue and commits before that refresh must not schedule a second attempt.
  const namespace = 'pause-requeue-vs-start-to-close';
  let timeoutToken: string | undefined;
  let cancel: (() => Promise<unknown>) | undefined;
  let canceling: Promise<unknown> | undefined;
  let cancelCommitted!: () => void;
  const cancelCommit = new Promise<void>(resolve => { cancelCommitted = resolve; });
  let releaseRefresh!: () => void;
  const refreshReleased = new Promise<void>(resolve => { releaseRefresh = resolve; });
  const harness = await startInProcessService(store => new Proxy(store, {
    get(target, property, receiver) {
      const value = Reflect.get(target, property, receiver) as unknown;
      if (typeof value !== 'function') return value;
      const call = (args: unknown[]) => (value as (...callArgs: unknown[]) => Promise<unknown>).apply(target, args);
      if (property === 'completeTaskAndAppendHistory') return async (...args: unknown[]) => {
        if (args[0] !== timeoutToken || canceling) {
          const result = await call(args);
          if (canceling) cancelCommitted();
          return result;
        }
        // The timeout read the running attempt; the cancel commits its requeue before the timeout commits.
        canceling = cancel!().finally(cancelCommitted);
        await cancelCommit;
        try {
          return await call(args);
        } finally {
          releaseRefresh();
        }
      };
      if (property === 'refreshActivityTimeoutTasks') return async (...args: unknown[]) => {
        if (canceling) await refreshReleased;
        return call(args);
      };
      return value;
    },
  }));
  try {
    const { runId, namespaceId } = await startWorkflowWithActivity(harness, namespace, {
      startToCloseTimeout: { seconds: 1 }, retryPolicy: fastRetry,
    });
    const activityTask = await pollActivity(harness, namespace, 'activity-worker');
    const execution = { workflowId, runId };
    await harness.rpc('pauseActivity', { namespace, execution, id: 'activity-1', identity: 'operator', reason: 'race' });
    await harness.rpc('unpauseActivity', { namespace, execution, id: 'activity-1', identity: 'operator' });
    await waitPastOneSecondTimeout();
    const timeout = leaseDueTimeouts(harness, namespaceId).find(task => task.timeoutType === 'activity-start-to-close');
    assert.ok(timeout, 'the refreshed start-to-close timeout is due');
    timeoutToken = timeout.taskToken;
    cancel = () => harness.rpc('respondActivityTaskCanceled', {
      namespace, taskToken: activityTask.taskToken, identity: 'activity-worker', details: { payloads: [] },
    });

    const logged = await captureConsole(() => (harness.service as unknown as TimeoutProcessor).processTimeoutTask(timeout));
    assert.ok(canceling, 'the cancel ran inside the timeout commit');
    await canceling;
    assert.deepEqual(logged.errors, []);
    assert.ok(logged.debug.some(line => line.includes('lost a race')), 'the timeout reports its lost race at debug level');
    assert.equal(activityTaskCount(openActivityTasks(harness, runId)), 1, 'only the requeued attempt is queued');
    const state = activityState(harness, namespaceId, runId);
    assert.equal(state?.attempt, 1, 'the attempt is requeued, not retried by the timeout');
    assert.equal(state?.state, 'scheduled');
  } finally {
    await harness.close();
  }
});

/**
 * Runs one background pass in which `matches` picks the handler commit that a signal races with. Returns the
 * history event types after that single pass and what the pass logged.
 */
async function passWithRacingSignal(
  namespace: string,
  matches: (events: Uint8Array[]) => boolean,
  setUp: (harness: InProcessService) => Promise<{ runId: string }>,
): Promise<{ types: number[]; errors: string[]; warnings: string[] }> {
  let racingSignal: (() => Promise<unknown>) | undefined;
  const harness = await startInProcessService(interposeOnce(
    'completeTaskAndAppendHistory',
    args => Array.isArray(args[2]) && matches(args[2] as Uint8Array[]),
    () => racingSignal!(),
  ));
  // The signal comes from another History process (a peer service over the same store): in this process it would
  // wait for the workflow's turn (WorkflowWriteSerializer) instead of committing first.
  const peer = await startPeerService(harness.store);
  try {
    const { runId } = await setUp(harness);
    let signaled = false;
    racingSignal = async () => {
      await signal(peer, namespace, runId);
      signaled = true;
    };
    await waitPastOneSecondTimeout();
    const { errors, warnings } = await captureConsole(() => harness.service.processDueTimers());
    assert.ok(signaled, 'the signal was appended between the handler read and its commit');
    const types = await historyEventTypes(harness, namespace, runId);
    assert.ok(types.includes(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED));
    return { types, errors, warnings };
  } finally {
    await peer.close();
    await harness.close();
  }
}

const containsEvent = (eventType: number) => (events: Uint8Array[]) =>
  events.some(event => historyEventType(event) === eventType);

test('a timer is buffered once when a peer starts a retry during the timer commit', async t => {
  const namespace = 'timer-vs-retry';
  const queue = 'workflow-queue';
  let retry: RpcResponse | undefined;
  const firing = containsEvent(EventType.EVENT_TYPE_TIMER_FIRED);
  const harness = await startInProcessService(interposeOnce('completeTaskAndAppendHistory',
    args => Array.isArray(args[2]) && firing(args[2] as Uint8Array[]),
    async () => {
      retry = await peer.rpc('pollWorkflowTaskQueue', { namespace, taskQueue: { name: queue }, identity: 'peer' });
    }));
  const peer = await startPeerService(harness.store);
  try {
    await registerNamespace(harness, namespace);
    t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
    const driver = new WorkflowDriver(harness, namespace);
    const runId = await driver.start(workflowId);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [command.startTimer('t', 1)],
      { forceCreateNewWorkflowTask: true });
    const task = await driver.pollWorkflowTask(queue);
    await driver.rpc('respondWorkflowTaskFailed', { taskToken: task.taskToken, failure: { message: 'retry' } });
    t.mock.timers.tick(2_000);
    await harness.service.processDueTimers();
    assert.ok(retry);
    assert.equal(retry.attempt, 2);
    const key = { namespaceId: harness.store.getNamespaceByName(namespace)!.id, workflowId, runId };
    assert.deepEqual(harness.store.listBufferedWorkflowEvents(key).map(historyEventType), [EventType.EVENT_TYPE_TIMER_FIRED]);
    assert.equal(harness.store.hasQueuedWorkflowTask(key), false);
    await driver.completeWorkflowTask(retry);
    assert.deepEqual((await driver.historyNames(workflowId)).slice(-3),
      ['WORKFLOW_TASK_COMPLETED', 'TIMER_FIRED', 'WORKFLOW_TASK_SCHEDULED']);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(queue), [command.completeWorkflow()]);
  } finally {
    await peer.close();
    await harness.close();
  }
});

test('a timer whose commit conflicts with a signal fires in the same pass', async () => {
  const namespace = 'timer-conflict';
  const { types, errors, warnings } = await passWithRacingSignal(namespace,
    containsEvent(EventType.EVENT_TYPE_TIMER_FIRED), async harness => {
      const started = await registerAndStart(harness, namespace);
      const workflowTask = await pollWorkflowTask(harness, namespace);
      await harness.rpc('respondWorkflowTaskCompleted', {
        namespace, taskToken: workflowTask.taskToken, identity: 'workflow-worker',
        commands: [{
          commandType: CommandType.COMMAND_TYPE_START_TIMER,
          startTimerCommandAttributes: { timerId: 'timer', startToFireTimeout: { seconds: 1 } },
        }],
      });
      return started;
    });
  assert.equal(types.filter(type => type === EventType.EVENT_TYPE_TIMER_FIRED).length, 1, 'the timer fired once, without waiting for its lease');
  assert.deepEqual(errors, []);
  assert.deepEqual(warnings, []);
});

test('a workflow task timeout whose commit conflicts with a signal is applied in the same pass', async () => {
  const namespace = 'workflow-task-timeout-conflict';
  const { types, errors, warnings } = await passWithRacingSignal(namespace,
    containsEvent(EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT), async harness => {
      const started = await registerAndStart(harness, namespace, { workflowTaskTimeout: { seconds: 1 } });
      await pollWorkflowTask(harness, namespace);
      return started;
    });
  assert.equal(types.filter(type => type === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT).length, 1,
    'the workflow task timed out without waiting for its lease');
  assert.deepEqual(errors, []);
  assert.deepEqual(warnings, []);
});

test('an activity timeout whose commit conflicts with a signal is applied in the same pass', async () => {
  const namespace = 'activity-timeout-conflict';
  const { types, errors, warnings } = await passWithRacingSignal(namespace,
    containsEvent(EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT), async harness => {
      const started = await startWorkflowWithActivity(harness, namespace, {
        startToCloseTimeout: { seconds: 1 }, retryPolicy: { maximumAttempts: 1 },
      });
      await pollActivity(harness, namespace, 'activity-worker');
      return started;
    });
  assert.equal(types.filter(type => type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT).length, 1);
  assert.deepEqual(errors, []);
  assert.deepEqual(warnings, []);
});

test('an activity completion whose commit loses to another History process is rebuilt and succeeds', async () => {
  const namespace = 'activity-completion-conflict';
  let activityToken: string | undefined;
  let runId = '';
  // A peer service over the same store stands in for another History process, which the per-workflow serializer
  // does not order: its signal commits between the completion's read and its commit.
  const peers: Array<Pick<InProcessService, 'rpc'>> = [];
  const harness = await startInProcessService(interposeOnce(
    'completeTaskAndAppendHistory',
    args => args[0] === activityToken,
    () => signal(peers[0]!, namespace, runId),
  ));
  const peer = await startPeerService(harness.store);
  peers.push(peer);
  try {
    ({ runId } = await startWorkflowWithActivity(harness, namespace, {}));
    const activity = await pollActivity(harness, namespace, 'activity-worker');
    activityToken = Buffer.from(activity.taskToken).toString('base64url');
    await harness.rpc('respondActivityTaskCompleted', {
      namespace, taskToken: activity.taskToken, identity: 'activity-worker', result: { payloads: [] },
    });
    const types = await historyEventTypes(harness, namespace, runId);
    const signaledAt = types.indexOf(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED);
    const completedAt = types.indexOf(EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED);
    assert.ok(signaledAt >= 0 && completedAt > signaledAt, `the signal committed first, then the completion: ${types.join(',')}`);
    assert.equal(types.filter(type => type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).length, 1);
  } finally {
    await peer.close();
    await harness.close();
  }
});
