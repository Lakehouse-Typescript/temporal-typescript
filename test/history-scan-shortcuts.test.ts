/**
 * History scans that workflow task processing runs on every operation and that now stop early or skip events:
 * each must give the result of the full forward scan it replaced. Also covers the History read shared by the
 * callbacks of one task-start transaction, and remembered event headers.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { WorkflowKey, WorkflowRecord } from '../src/domain.js';
import {
  EventType,
  historyEvent,
  historyEventHeader,
  rememberHistoryEventHeader,
} from '../src/history/events.js';
import { taskStartTransactionHistory } from '../src/history/workflows/task-start-history.js';
import { WorkerRegistry, type WorkerRegistryHost } from '../src/history/workflows/workers.js';
import {
  activityScheduledEvent, historyState, latestActivityCancelRequest, PendingActivityIndex,
} from '../src/history/workflows/workflow-service-support.js';
import { type WorkflowUpdateState, workflowUpdateStateFromHistory } from '../src/history/workflow-update-state.js';
import { indexWorkflowUpdateHistory } from '../src/history/workflow-update-protocol.js';
import { WorkflowUpdates, type WorkflowUpdatesHost } from '../src/history/workflows/workflow-updates.js';
import type { AsyncTaskStartTransactionContext } from '../src/persistence/store.js';
import { temporal } from '../src/temporal-proto.js';

const workflowTaskEventTypes = [
  EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
  EventType.EVENT_TYPE_MARKER_RECORDED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
];

/** Events carrying only an ID and a type: enough for header scans. */
function bareEvent(eventId: number, eventType: number): Uint8Array {
  return historyEvent(eventId, eventType, 'markerRecordedEventAttributes', {}, 1_700_000_000_000);
}

/** The forward scan historyState used to run. */
function historyStateForward(events: Uint8Array[]): 'none' | 'scheduled' | 'started' {
  let state: 'none' | 'scheduled' | 'started' = 'none';
  for (const data of events) {
    const { eventType } = historyEventHeader(data);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) state = 'scheduled';
    else if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) state = 'started';
    else if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) state = 'none';
  }
  return state;
}

test('historyState scanning backward agrees with the forward scan', () => {
  let seed = 7;
  const random = (bound: number): number => {
    seed = (seed * 1_103_515_245 + 12_345) % 2 ** 31;
    return seed % bound;
  };
  assert.equal(historyState([]), 'none');
  for (let sample = 0; sample < 500; sample++) {
    const events = Array.from({ length: random(12) }, (_, index) =>
      bareEvent(index + 1, workflowTaskEventTypes[random(workflowTaskEventTypes.length)]!));
    assert.equal(historyState(events), historyStateForward(events));
  }
});

test('activity lookups check schedule IDs and types across full, partial and growing History', () => {
  const schedule = (eventId: number) => historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
    'activityTaskScheduledEventAttributes', { activityId: 'reused' });
  const cancel = (eventId: number, scheduledEventId: number) => historyEvent(eventId,
    EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED, 'activityTaskCancelRequestedEventAttributes', { scheduledEventId });
  const first = schedule(2);
  const second = schedule(4);
  const request = cancel(3, 2);
  const history = [bareEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED), first, request, second];
  const partial = [first, request, second, bareEvent(8, EventType.EVENT_TYPE_MARKER_RECORDED)];
  for (const events of [history, history.slice(1), partial]) {
    assert.equal(activityScheduledEvent(events, 2), first);
    assert.equal(activityScheduledEvent(events, 4), second);
    assert.equal(activityScheduledEvent(events, 3), undefined);
    assert.equal(activityScheduledEvent(events, 9), undefined);
    assert.equal(latestActivityCancelRequest(events, 2), request);
    assert.equal(latestActivityCancelRequest(events, 4), undefined);
  }
  const latest = cancel(6, 4);
  history.push(cancel(5, 4), latest);
  assert.equal(latestActivityCancelRequest(history, 4), latest);
  assert.equal(latestActivityCancelRequest(history.slice(2), 2), request);
});

test('session info comes from the last workflow task started, else from the inherited session', () => {
  const workers = new WorkerRegistry({} as WorkerRegistryHost);
  const started = (attributes: Record<string, unknown>) =>
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: 'session-workflow' }, taskQueue: { name: 'queue' }, ...attributes,
    });
  const taskStarted = (eventId: number, sessionInfo?: Record<string, unknown>) =>
    historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
      scheduledEventId: eventId - 1, identity: 'worker', ...(sessionInfo ? { sessionInfo } : {}),
    });
  const scheduled = (eventId: number) => bareEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED);
  const inherited = { workerQueue: 'inherited-queue', exclusiveWorker: true };
  const session = { workerQueue: 'session-queue' };
  const workerQueue = (history: Uint8Array[]): unknown => workers.workflowSessionInfoAtHistoryPoint(history)?.workerQueue;

  assert.equal(workerQueue([]), undefined);
  assert.equal(workerQueue([started({})]), undefined);
  assert.equal(workerQueue([started({ inheritedSessionInfo: inherited }), scheduled(2)]), 'inherited-queue');
  assert.equal(workers.workflowSessionInfoAtHistoryPoint([started({ inheritedSessionInfo: inherited })])?.exclusiveWorker, true);
  // A started workflow task replaces the inherited session, even without session info of its own.
  assert.equal(workerQueue([started({ inheritedSessionInfo: inherited }), scheduled(2), taskStarted(3)]), undefined);
  assert.equal(workerQueue([started({ inheritedSessionInfo: inherited }), scheduled(2), taskStarted(3, session)]),
    'session-queue');
  // The last started task decides.
  assert.equal(workerQueue([started({}), scheduled(2), taskStarted(3, session), scheduled(4), taskStarted(5)]), undefined);
  assert.equal(workerQueue([started({}), scheduled(2), taskStarted(3), scheduled(4), taskStarted(5, session), scheduled(6)]),
    'session-queue');
  // Event 1 only counts when it is the workflow's started event.
  assert.equal(workerQueue([bareEvent(1, EventType.EVENT_TYPE_MARKER_RECORDED)]), undefined);
});

test('task session lookup verifies the indexed event and falls back for partial history', () => {
  const workers = new WorkerRegistry({} as WorkerRegistryHost);
  const started = (eventId: number) => historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
    'workflowTaskStartedEventAttributes', { scheduledEventId: eventId - 1, sessionInfo: { workerQueue: 'q' + eventId } });
  const history = [bareEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED),
    bareEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED), started(3), started(7)];
  assert.equal(workers.workflowTaskSessionInfo(history, 3)?.workerQueue, 'q3');
  assert.equal(workers.workflowTaskSessionInfo(history.slice(1), 3)?.workerQueue, 'q3');
  assert.equal(workers.workflowTaskSessionInfo(history, 7)?.workerQueue, 'q7');
  assert.equal(workers.workflowTaskSessionInfo(history, 2), undefined);
});

test('Continue-As-New counts distinct non-rejected Updates across History and the local registry', () => {
  const key: WorkflowKey = { namespaceId: 'namespace', workflowId: 'workflow', runId: 'run' };
  const workflowUpdates = new Map<string, WorkflowUpdateState>();
  const suggests = (history: Uint8Array[], threshold: number): boolean => {
    const host = {
      workflowUpdates,
      workflowUpdateLimitProvider: () => ({
        maxTotalUpdates: threshold, maxTotalUpdatesSuggestContinueAsNewThreshold: 1,
      }),
      workflowTaskCompletionPaginationConfigProvider: {
        historyLimitsForNamespace: () => ({ sizeSuggestContinueAsNewBytes: 1_000_000, countSuggestContinueAsNew: 10_000 }),
      },
    } as unknown as WorkflowUpdatesHost;
    return new WorkflowUpdates(host).workflowTaskContinueAsNewReasons(
      key, key as WorkflowRecord, history.length + 1, history, 'test',
    ).includes(temporal.api.enums.v1.SuggestContinueAsNewReason.SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES);
  };
  const { UpdateAdmittedEventOrigin } = temporal.api.enums.v1;
  const updateEvents: Array<(eventId: number) => Uint8Array> = [
    eventId => historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'u1' }, input: { name: 'go' } } }),
    eventId => historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'u2' }, input: { name: 'go' } } }),
    eventId => historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
      'workflowExecutionUpdateAcceptedEventAttributes', { protocolInstanceId: 'u1' }),
    eventId => historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
      'workflowExecutionUpdateCompletedEventAttributes', { meta: { updateId: 'u1' }, outcome: { success: {} } }),
    eventId => historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED,
      'workflowExecutionUpdateRejectedEventAttributes', { protocolInstanceId: 'u3', failure: { message: 'no' } }),
    eventId => historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      'workflowExecutionUpdateAdmittedEventAttributes', {
        request: { meta: { updateId: 'u4' }, input: { name: 'go' } },
        origin: UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY,
      }),
  ];
  const updatesOnly = updateEvents.map((event, index) => event(index + 1));
  const interleaved: Uint8Array[] = [];
  for (const event of updateEvents) {
    for (const eventType of workflowTaskEventTypes) interleaved.push(bareEvent(interleaved.length + 1, eventType));
    interleaved.push(event(interleaved.length + 1));
  }
  for (const history of [updatesOnly, interleaved]) {
    assert.equal(suggests(history, 3), true, 'completed u1, admitted u2 and reapplied u4');
    assert.equal(suggests(history, 4), false, 'rejected u3 is excluded');
  }
  workflowUpdates.set('u1', { key, updateId: 'u1', stage: 1, rejection: { message: 'stale' } });
  workflowUpdates.set('u3', { key, updateId: 'u3', stage: 3 });
  workflowUpdates.set('u5', { key, updateId: 'u5', stage: 1 });
  workflowUpdates.set('other', { key: { ...key, runId: 'other' }, updateId: 'other', stage: 1 });
  assert.equal(suggests(interleaved, 4), true, 'only the local admission adds to the count');
  assert.equal(suggests(interleaved, 5), false);
  workflowUpdates.set('u2', { key, updateId: 'u2', stage: 3, rejection: { message: 'rejected' } });
  assert.equal(suggests(interleaved, 4), false);
  assert.equal(suggests([], 1), true);
  assert.equal(suggests([], 6), false);
});

test('cached Update lookups decode only matches and never share decoded outcomes', t => {
  const key = { namespaceId: 'namespace', workflowId: 'workflow', runId: 'run' };
  const completed = (updateId: string) => historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
    'workflowExecutionUpdateCompletedEventAttributes', { meta: { updateId }, outcome: { success: {} } });
  const history = [
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
      'workflowExecutionUpdateAcceptedEventAttributes', { protocolInstanceId: 'a' }),
    completed('a'),
    historyEvent(3, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'b' } } }),
    historyEvent(4, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED,
      'workflowExecutionUpdateRejectedEventAttributes', { protocolInstanceId: 'b', failure: { message: 'no' } }),
    bareEvent(5, EventType.EVENT_TYPE_MARKER_RECORDED),
  ];
  for (const data of history) rememberHistoryEventHeader(data, historyEventHeader(data));
  const decode = t.mock.method(temporal.api.history.v1.HistoryEvent, 'decode');
  const first = workflowUpdateStateFromHistory(history, 'a', key);
  assert.ok(first?.outcome?.success);
  assert.equal(decode.mock.callCount(), 4);
  const index = indexWorkflowUpdateHistory(history);
  assert.deepEqual([...index.admittedUpdateIds], ['b']);
  assert.deepEqual(index.eventsByUpdateId.get('a'), history.slice(0, 2));
  assert.equal(workflowUpdateStateFromHistory(history, 'missing', key), undefined);
  assert.equal(decode.mock.callCount(), 4, 'indexing and misses reuse IDs');
  const next = workflowUpdateStateFromHistory(history, 'a', key);
  assert.notEqual(next?.outcome, first.outcome);
  assert.ok(next?.outcome?.success);
  assert.equal(decode.mock.callCount(), 6);
  assert.equal(workflowUpdateStateFromHistory(history, 'b', key)?.rejection?.message, 'no');

  const mutable = completed('a');
  assert.ok(workflowUpdateStateFromHistory([mutable], 'a', key));
  mutable.set(completed('b'));
  assert.ok(workflowUpdateStateFromHistory([mutable], 'b', key), 'uncached bytes can change');
});

test('the callbacks of one task-start transaction share one History read of an unchanged record', async () => {
  let reads = 0;
  let failNext = false;
  const transaction = {
    async listHistory(): Promise<Uint8Array[]> {
      reads++;
      if (failNext) {
        failNext = false;
        throw new Error('read failed');
      }
      return [bareEvent(1, EventType.EVENT_TYPE_MARKER_RECORDED)];
    },
  } as unknown as AsyncTaskStartTransactionContext;
  const record = { namespaceId: 'namespace', workflowId: 'workflow', runId: 'run', nextEventId: 2 } as WorkflowRecord;

  const first = await taskStartTransactionHistory(transaction, record);
  const second = await taskStartTransactionHistory(transaction, record);
  assert.equal(reads, 1);
  assert.notEqual(first, second, 'each caller gets its own array');
  first.length = 0;
  assert.equal((await taskStartTransactionHistory(transaction, record)).length, 1);
  assert.equal(reads, 1);

  // Another record object, a record whose next event ID moved, or another transaction reads again.
  await taskStartTransactionHistory(transaction, { ...record });
  assert.equal(reads, 2);
  record.nextEventId = 3;
  await taskStartTransactionHistory(transaction, record);
  assert.equal(reads, 3);
  const otherTransaction = { listHistory: transaction.listHistory } as unknown as AsyncTaskStartTransactionContext;
  await taskStartTransactionHistory(otherTransaction, record);
  assert.equal(reads, 4);

  // A failed read is not shared: the next caller reads again.
  const fresh = { ...record };
  failNext = true;
  await assert.rejects(taskStartTransactionHistory(transaction, fresh), /read failed/);
  assert.equal((await taskStartTransactionHistory(transaction, fresh)).length, 1);
  assert.equal(reads, 6);
});

test('a remembered header is returned for its event bytes without parsing', () => {
  const event = bareEvent(4, EventType.EVENT_TYPE_TIMER_FIRED);
  const parsed = historyEventHeader(event);
  assert.deepEqual({ ...parsed }, { eventId: 4, eventType: EventType.EVENT_TYPE_TIMER_FIRED });
  rememberHistoryEventHeader(event, parsed);
  const remembered = historyEventHeader(event);
  assert.deepEqual({ ...remembered }, { ...parsed });
  assert.ok(Object.isFrozen(remembered), 'a shared header cannot be changed by a caller');
  // Other arrays, even with the same bytes, are parsed.
  assert.notEqual(historyEventHeader(event.slice()), remembered);
});

const scheduleActivity = (eventId: number, activityId: string, session = false) =>
  historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, 'activityTaskScheduledEventAttributes', {
    activityId, ...(session ? { sessionOptions: { workflowSession: {} } } : {}),
  }, 1_000);
const completeActivity = (eventId: number, scheduledEventId: number) =>
  historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, 'activityTaskCompletedEventAttributes',
    { scheduledEventId }, 1_000);

test('polling and scheduling skip closed activity payloads across cached History appends', t => {
  const workers = new WorkerRegistry({} as WorkerRegistryHost);
  const record = {} as WorkflowRecord;
  const scheduled = scheduleActivity(1, 'reusable', true);
  const started = historyEvent(2, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED,
    'activityTaskStartedEventAttributes', { scheduledEventId: 1 });
  const outcome = completeActivity(3, 1);
  const history = [scheduled, started, outcome];
  for (const event of history) {
    rememberHistoryEventHeader(event, historyEventHeader(event));
  }
  const decode = t.mock.method(temporal.api.history.v1.HistoryEvent, 'decode');
  assert.ok(workers.workerCanStartWorkflowSessionTask(record, Object.freeze(history)));
  assert.deepEqual(decode.mock.calls.map(call => call.arguments[0]), [outcome]);
  decode.mock.resetCalls();
  const extended = [...history, scheduleActivity(4, 'running')];
  const index = new PendingActivityIndex(extended);
  assert.equal(index.has('reusable'), false);
  assert.equal(index.has('running'), true);
  assert.ok(workers.workerCanStartWorkflowSessionTask(record, extended));
  assert.ok(decode.mock.calls.every(call => !history.includes(call.arguments[0] as Uint8Array)));
});

test('session ownership and duplicate IDs follow the schedule through retries, cancellation and reuse', () => {
  const { RetryState } = temporal.api.enums.v1;
  const workers = new WorkerRegistry({} as WorkerRegistryHost);
  const record = { stickyTaskQueue: 'owner' } as WorkflowRecord;
  const history = [scheduleActivity(2, 'a', true), scheduleActivity(3, 'b', true), scheduleActivity(4, 'ordinary')];
  const index = new PendingActivityIndex(history);
  const check = (active: number[], a: boolean, b: boolean) => {
    assert.equal(index.has('a'), a);
    assert.equal(index.has('b'), b);
    assert.equal(index.has('ordinary'), true);
    assert.deepEqual(workers.workflowSessionActivityScheduledEventIds(history), active);
    assert.equal(workers.workerCanStartWorkflowSessionTask(record, history), active.length === 0);
    assert.equal(workers.workerCanStartWorkflowSessionTask(record, history, { workerQueue: 'other' }), active.length === 0);
    assert.equal(workers.workerCanStartWorkflowSessionTask(record, history, { workerQueue: 'owner' }), true);
  };
  check([2, 3], true, true);
  history.push(
    historyEvent(5, EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED, 'activityTaskFailedEventAttributes',
      { scheduledEventId: 2, retryState: RetryState.RETRY_STATE_IN_PROGRESS }),
    historyEvent(6, EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, 'activityTaskTimedOutEventAttributes',
      { scheduledEventId: 3, retryState: RetryState.RETRY_STATE_IN_PROGRESS }),
    historyEvent(7, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
      'activityTaskCancelRequestedEventAttributes', { scheduledEventId: 2 }),
  );
  check([2, 3], true, true);
  history.push(historyEvent(8, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
    'activityTaskCanceledEventAttributes', { scheduledEventId: 2 }));
  check([3], false, true);
  history.push(scheduleActivity(9, 'a', true), historyEvent(10, EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
    'activityTaskTimedOutEventAttributes', { scheduledEventId: 3, retryState: RetryState.RETRY_STATE_TIMEOUT }));
  check([9], true, false);
  history.push(historyEvent(11, EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED, 'activityTaskFailedEventAttributes',
    { scheduledEventId: 9, retryState: RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE }));
  check([], false, false);
});

test('uncached activity outcome bytes can change between reads', () => {
  const workers = new WorkerRegistry({} as WorkerRegistryHost);
  const outcome = completeActivity(3, 1);
  const history = [scheduleActivity(1, 'session', true), scheduleActivity(2, 'other'), outcome];
  assert.deepEqual(workers.workflowSessionActivityScheduledEventIds(history), []);
  outcome.set(completeActivity(3, 2));
  assert.deepEqual(workers.workflowSessionActivityScheduledEventIds(history), [1]);
});

test('cached pending schedules share only the activity ID and session placement across reads', t => {
  const pending = scheduleActivity(1, 'charge', true);
  rememberHistoryEventHeader(pending, historyEventHeader(pending));
  const decode = t.mock.method(temporal.api.history.v1.HistoryEvent, 'decode');
  assert.equal(new PendingActivityIndex([pending]).has('charge'), true);
  assert.deepEqual(new PendingActivityIndex([pending, scheduleActivity(2, 'ship')]).sessionScheduledEventIds(), [1]);
  assert.equal(decode.mock.calls.filter(call => call.arguments[0] === pending).length, 1);
  const mutable = scheduleActivity(1, 'a');
  assert.equal(new PendingActivityIndex([mutable]).has('a'), true);
  mutable.set(scheduleActivity(1, 'b'));
  assert.equal(new PendingActivityIndex([mutable]).has('b'), true);
});

test('a matching queue still requires the session binding to agree on exclusive ownership', () => {
  const workers = new WorkerRegistry({} as WorkerRegistryHost);
  const record = { stickyTaskQueue: 'owner' } as WorkflowRecord;
  const sessionInfo = { workerQueue: 'owner', exclusiveWorker: true };
  const history = [historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
    'workflowExecutionStartedEventAttributes', { inheritedSessionInfo: sessionInfo })];
  assert.equal(workers.workerCanStartWorkflowSessionTask(record, history, { workerQueue: 'owner' }), false);
  assert.equal(workers.workerCanStartWorkflowSessionTask(record, history, sessionInfo), true);
  history.push(historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {}));
  assert.equal(workers.workerCanStartWorkflowSessionTask(record, history), true);
});
