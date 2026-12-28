import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { ActivityPauseRecord, WorkflowKey } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { ActivityState, type ActivityStateHost } from '../src/history/workflows/activity-state.js';
import { temporal } from '../src/temporal-proto.js';

const { PendingActivityState, RetryState } = temporal.api.enums.v1;
const key = { namespaceId: 'ns', workflowId: 'wf', runId: 'run' };
const schedule = (id: number, activityId: string) => historyEvent(id, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
  'activityTaskScheduledEventAttributes', { activityId, activityType: { name: 'work' } }, 1_000);
const start = (id: number, scheduledEventId: number) => historyEvent(id, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED,
  'activityTaskStartedEventAttributes', { scheduledEventId, attempt: 1, identity: 'worker' }, 2_000);
const complete = (id: number, scheduledEventId: number) => historyEvent(id, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
  'activityTaskCompletedEventAttributes', { scheduledEventId }, 3_000);

function fixture() {
  const pauses = new Map<number, ActivityPauseRecord>();
  const buffered: Uint8Array[] = [];
  const store = {
    async getActivityPause(_key: WorkflowKey, id: number) { return pauses.get(id); },
    async getActivityExecutionState() { return undefined; },
    async listBufferedWorkflowEvents() { return buffered; },
  };
  const state = new ActivityState({ asyncStore: store } as unknown as ActivityStateHost);
  return { state, pauses, buffered };
}

test('rereading a frozen History skips finished activities and refreshes buffered outcomes', async t => {
  const { state, buffered } = fixture();
  const closed = [schedule(1, 'reused'), start(2, 1), complete(3, 1)];
  const history = [...closed, schedule(4, 'reused'), start(5, 4)];
  Object.freeze(history);
  const first = await state.pendingActivitiesAsync(history, key);
  assert.deepEqual(first.map(activity => activity.scheduledEventId), [4]);
  first[0]!.activityId = 'mutated';
  const decode = t.mock.method(temporal.api.history.v1.HistoryEvent, 'decode');
  const second = await state.pendingActivitiesAsync(history, key);
  assert.equal(second[0]!.activityId, 'reused');
  assert.ok(decode.mock.calls.every(call => !closed.includes(call.arguments[0] as Uint8Array)),
    'finished schedules, starts and results should not be decoded again');
  buffered.push(complete(0, 4));
  assert.deepEqual(await state.pendingActivitiesAsync(history, key), []);
  buffered.length = 0;
  assert.deepEqual(await state.pendingActivitiesAsync(Object.freeze([...history, complete(6, 4)]), key), []);
});

test('pending activity replay keeps schedule order, retry attempts and pause-dependent cancellations', async () => {
  const { state, pauses } = fixture();
  const history = [
    schedule(1, 'retry'), schedule(2, 'paused'), schedule(3, 'closing'), start(4, 2), start(5, 1),
    historyEvent(6, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
      'activityTaskCanceledEventAttributes', { scheduledEventId: 2, startedEventId: 4 }, 3_000),
    historyEvent(7, EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED, 'activityTaskFailedEventAttributes', {
      scheduledEventId: 1, startedEventId: 5, retryState: RetryState.RETRY_STATE_IN_PROGRESS, failure: { message: 'retry' },
    }, 3_000),
    historyEvent(8, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
      'activityTaskCancelRequestedEventAttributes', { scheduledEventId: 3 }, 3_000),
    schedule(9, 'timeout'), historyEvent(10, EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
      'activityTaskTimedOutEventAttributes', { scheduledEventId: 9, retryState: RetryState.RETRY_STATE_TIMEOUT }, 3_000),
  ];
  Object.freeze(history);
  const read = () => state.pendingActivitiesAsync(history, key);
  assert.deepEqual((await read()).map(activity => activity.scheduledEventId), [1, 3]);
  pauses.set(2, { ...key, scheduledEventId: 2, paused: true, pausedAt: 2_500, updatedAt: 2_500,
    identity: 'operator', reason: 'maintenance', resetAttempts: false });
  const pending = await read();
  assert.deepEqual(pending.map(activity => activity.scheduledEventId), [1, 2, 3]);
  assert.equal(pending[0]!.attempt, 2);
  assert.equal(pending[0]!.lastWorkerIdentity, 'worker');
  assert.equal(pending[1]!.state, PendingActivityState.PENDING_ACTIVITY_STATE_PAUSED);
  assert.equal(pending[2]!.state, PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED);
  pauses.clear();
  assert.deepEqual((await read()).map(activity => activity.scheduledEventId), [1, 3]);
});

test('a mutable History can change in place without changing its length', async () => {
  const { state } = fixture();
  const history = [schedule(7, 'a'), start(8, 7)];
  assert.equal((await state.pendingActivitiesAsync(history, key)).length, 1);
  history[1] = complete(8, 7);
  assert.deepEqual(await state.pendingActivitiesAsync(history, key), []);
});
