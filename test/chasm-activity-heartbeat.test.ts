import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createTemporalActivityChasmLibrary,
  TEMPORAL_ACTIVITY_CHASM_TIMEOUT_TASK,
} from '../src/chasm/activity.js';
import type {
  ChasmComponentDefinition,
  ChasmComponentResult,
  ChasmScheduledTask,
  ChasmTaskContext,
  ChasmTransitionContext,
} from '../src/chasm/registry.js';
import type { ChasmTaskRecord } from '../src/domain.js';

type State = Record<string, any>;

const library = createTemporalActivityChasmLibrary().definition;
const component = library.components[0] as ChasmComponentDefinition<State, Record<string, unknown>, Record<string, unknown>>;
const timeoutTask = library.tasks!.find(task => task.name === TEMPORAL_ACTIVITY_CHASM_TIMEOUT_TASK)!;

function context(now: number): ChasmTransitionContext {
  return { namespaceId: 'namespace', businessId: 'activity', runId: 'run', archetypeId: 1, transitionCount: now, now };
}

function heartbeatTimers(tasks: ChasmScheduledTask[] | undefined): ChasmScheduledTask[] {
  return (tasks ?? []).filter(task => task.type === TEMPORAL_ACTIVITY_CHASM_TIMEOUT_TASK &&
    JSON.parse(new TextDecoder().decode(task.data)).kind === 'heartbeat');
}

function timerContext(state: State, task: ChasmScheduledTask, now: number): ChasmTaskContext {
  const key = { namespaceId: 'namespace', businessId: 'activity', runId: 'run', archetypeId: 1 };
  return {
    key,
    componentRef: { key, path: [], initialTransitionCount: 1, lastUpdateTransitionCount: 1 },
    task: { id: `timer-${now}`, data: task.data, attempt: 1 } as unknown as ChasmTaskRecord,
    state,
    nodes: [],
    now,
    idempotencyKey: `timer-${now}`,
  };
}

function startedActivity(): { state: State; timer: ChasmScheduledTask } {
  const initialized = component.initialize({
    activityId: 'activity',
    activityType: { name: 'type' },
    taskQueue: { name: 'queue' },
    request: { taskQueue: { name: 'queue' }, startToCloseTimeout: { seconds: 600 }, heartbeatTimeout: { seconds: 10 } },
    now: 0,
  }, context(0));
  const started = component.transition(initialized.state, { type: 'started', now: 1_000, identity: 'worker' }, context(1_000));
  const timers = heartbeatTimers(started.tasks);
  assert.equal(timers.length, 1);
  return { state: started.state, timer: timers[0]! };
}

test('heartbeats reuse the armed heartbeat timer instead of scheduling one per heartbeat', () => {
  let { state } = startedActivity();
  const { timer } = startedActivity();
  let scheduled = 0;
  for (let now = 2_000; now <= 100_000; now += 1_000) {
    const result: ChasmComponentResult<State> = component.transition(state, { type: 'heartbeat', now }, context(now));
    scheduled += heartbeatTimers(result.tasks).length;
    state = result.state;
  }
  assert.equal(scheduled, 0, '99 heartbeats must not schedule 99 timer tasks');
  assert.equal(state.heartbeatDeadline, 110_000);

  // The original timer fires before the latest deadline: it re-arms once, at the latest deadline.
  const firing = timerContext(state, timer, 11_000);
  assert.equal(timeoutTask.validate!(firing), true);
  const rearmed = timeoutTask.executePure!(firing) as ChasmComponentResult<State>;
  assert.equal(rearmed.state.status, 'started');
  const next = heartbeatTimers(rearmed.tasks);
  assert.equal(next.length, 1);
  assert.equal(next[0]!.scheduledTime, 110_000);

  // An older timer task no longer validates once the timer was re-armed.
  assert.equal(timeoutTask.validate!(timerContext(rearmed.state, timer, 11_000)), false);
  // Without further heartbeats the re-armed timer times the attempt out.
  const fired = timerContext(rearmed.state, next[0]!, 110_000);
  assert.equal(timeoutTask.validate!(fired), true);
  const timedOut = timeoutTask.executePure!(fired) as ChasmComponentResult<State>;
  assert.notEqual(timedOut.state.status, 'started');
});

test('a missed heartbeat still times out at the original deadline', () => {
  const { state, timer } = startedActivity();
  const firing = timerContext(state, timer, 11_000);
  assert.equal(timeoutTask.validate!(firing), true);
  const result = timeoutTask.executePure!(firing) as ChasmComponentResult<State>;
  assert.notEqual(result.state.status, 'started');
});

test('the heartbeat timer is dropped when the attempt ends', () => {
  const { state } = startedActivity();
  const failed = component.transition(state, {
    type: 'failed', now: 2_000, failure: { message: 'boom' }, retryAt: 5_000,
  }, context(2_000));
  assert.equal(failed.state.heartbeatTimerDeadline, undefined);
  assert.equal(failed.state.heartbeatDeadline, undefined);
});

test('activity retry overrides preserve zero and signed delay semantics', () => {
  const { state } = startedActivity();
  const withPolicy = { ...state, request: { ...state.request, retryPolicy: {
    initialInterval: { seconds: 1 }, maximumInterval: { seconds: 2 }, maximumAttempts: 3,
  } } };
  const fail = (seconds: number) => component.transition(withPolicy, {
    type: 'failed', now: 2_000, failure: { applicationFailureInfo: { type: 'Boom', nextRetryDelay: { seconds } } },
  }, context(2_000)).state;
  assert.equal(fail(0).status, 'failed');
  const negative = fail(-1);
  assert.equal(negative.status, 'scheduled');
  assert.equal(negative.currentAttemptScheduledTime, 1_000);
  assert.equal(fail(10).currentAttemptScheduledTime, 12_000);
});
