/**
 * History store contract: workflow executions and their History. Covers start / current run /
 * start-request lookups, conditional appends, forward and reverse History paging, signal appends with
 * request de-duplication, terminate-and-start-successor, reset, history limits, shard listings with
 * page tokens, Update admissions, deletion / archival / force deletion and retention cleanup. Runs on
 * SQLite, PostgreSQL and MySQL.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { WorkflowHistoryConflictError, WorkflowHistoryLimitExceededError, type WorkflowKey } from '../src/domain.js';
import { workflowHistoryShardId } from '../src/history/history-shards.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { temporal } from '../src/temporal-proto.js';
import {
  collectPages,
  completedEvent,
  eventIds,
  eventTypes,
  historyContract,
  markerEvent,
  newNamespace,
  signalEvent,
  workflowKey,
  workflowStart,
  workflowTaskScheduledEvent,
  workflowTaskStartedEvent,
} from './support/history-contract-fixtures.js';
import { HISTORY_STORE_TEST_SHARD_COUNT } from './support/history-store-backends.js';

const BASE = 1_700_000_000_000;

function workflowTaskCompletedEvent(eventId: number, scheduledEventId: number, startedEventId: number): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 'workflowTaskCompletedEventAttributes', {
    scheduledEventId, startedEventId, identity: 'contract-worker',
  }, BASE);
}

function workflowTaskFailedEvent(eventId: number, scheduledEventId: number, startedEventId: number): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED, 'workflowTaskFailedEventAttributes', {
    scheduledEventId,
    startedEventId,
    cause: temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND,
    identity: 'contract-worker',
  }, BASE);
}

function workflowTaskTimedOutEvent(eventId: number, scheduledEventId: number, startedEventId: number): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, 'workflowTaskTimedOutEventAttributes', {
    scheduledEventId, startedEventId, timeoutType: temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
  }, BASE);
}

function terminatedEvent(eventId: number, time = BASE): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
    'workflowExecutionTerminatedEventAttributes', { reason: 'contract', identity: 'contract' }, time);
}

/** Workflow IDs (prefix-N) whose History shard is `shardId`. */
function workflowIdsOnShard(namespaceId: string, shardId: number, prefix: string, count: number): string[] {
  const found: string[] = [];
  for (let index = 0; found.length < count; index++) {
    const workflowId = `${prefix}-${index}`;
    if (workflowHistoryShardId(namespaceId, workflowId, HISTORY_STORE_TEST_SHARD_COUNT) === shardId) found.push(workflowId);
  }
  return found;
}

historyContract('startWorkflow creates one current run per workflow ID and resolves start request IDs', async ({ store, namespace }) => {
  const first = workflowKey(namespace.id, 'order-1');
  assert.equal(await store.startWorkflow(workflowStart(first, { requestId: 'req-1', startedAt: BASE })), true);
  const record = await store.getWorkflow(first);
  assert.deepEqual({
    workflowType: record?.workflowType, taskQueue: record?.taskQueue, status: record?.status,
    nextEventId: record?.nextEventId, startTime: record?.startTime, closeTime: record?.closeTime,
    stickyTaskQueue: record?.stickyTaskQueue,
  }, {
    workflowType: 'contract-workflow', taskQueue: 'contract-queue', status: 'running', nextEventId: 2,
    startTime: BASE, closeTime: null, stickyTaskQueue: '',
  });
  assert.equal((await store.getCurrentWorkflow(namespace.id, 'order-1'))?.runId, first.runId);
  assert.equal((await store.getWorkflowByStartRequest(namespace.id, 'order-1', 'req-1'))?.runId, first.runId);
  assert.equal(await store.getWorkflowByStartRequest(namespace.id, 'order-1', 'req-other'), undefined);

  const second = workflowKey(namespace.id, 'order-1');
  assert.equal(await store.startWorkflow(workflowStart(second, { requestId: 'req-2' })), false,
    'a running workflow ID cannot start another run');
  assert.equal(await store.getWorkflow(second), undefined);

  await store.appendHistory(first, [completedEvent(2, BASE + 5_000)], [], 'completed');
  const closed = await store.getWorkflow(first);
  assert.deepEqual([closed?.status, closed?.nextEventId, closed?.closeTime], ['completed', 3, BASE + 5_000]);

  assert.equal(await store.startWorkflow(workflowStart(second, { requestId: 'req-2', startedAt: BASE + 6_000 })), true);
  assert.equal((await store.getCurrentWorkflow(namespace.id, 'order-1'))?.runId, second.runId);
  assert.equal((await store.getWorkflowByStartRequest(namespace.id, 'order-1', 'req-1'))?.runId, first.runId);
  assert.equal((await store.getWorkflowByStartRequest(namespace.id, 'order-1', 'req-2'))?.runId, second.runId);
  assert.equal(await store.getCurrentWorkflow(namespace.id, 'order-2'), undefined);

  // Workflow IDs are case-sensitive.
  const upper = workflowKey(namespace.id, 'ORDER-1');
  assert.equal(await store.startWorkflow(workflowStart(upper)), true);
  assert.equal((await store.getCurrentWorkflow(namespace.id, 'ORDER-1'))?.runId, upper.runId);
  assert.equal((await store.getCurrentWorkflow(namespace.id, 'order-1'))?.runId, second.runId);
});

historyContract('History pages forward and backward over every event exactly once', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'paged');
  await store.startWorkflow(workflowStart(key, { startedAt: BASE }));
  const markers = Array.from({ length: 25 }, (_, index) => markerEvent(index + 2, BASE + index));
  await store.appendHistory(key, markers.slice(0, 10));
  await store.appendHistory(key, markers.slice(10));
  const all = Array.from({ length: 26 }, (_, index) => index + 1);
  assert.deepEqual(eventIds(await store.listHistory(key)), all);
  assert.equal((await store.getWorkflow(key))?.nextEventId, 27);

  const forward = await collectPages<Uint8Array, number>(async after => {
    const page = await store.listHistoryPage(key, after ?? 0, 10);
    return { records: page, next: page.length ? eventIds(page).at(-1) : undefined };
  });
  assert.deepEqual(forward.pages.map(eventIds), [all.slice(0, 10), all.slice(10, 20), all.slice(20)]);

  const backward = await collectPages<Uint8Array, number>(async before => {
    const page = await store.listHistoryPageReverse(key, before ?? 27, 10);
    return { records: page, next: page.length ? eventIds(page).at(-1) : undefined };
  });
  assert.deepEqual(backward.pages.map(eventIds), [
    all.slice(16).reverse(), all.slice(6, 16).reverse(), all.slice(0, 6).reverse(),
  ]);
  await assert.rejects(store.listHistoryPageReverse(key, 0, 10), RangeError);
  await assert.rejects(store.listHistoryPageReverse(key, 5, 0), RangeError);

  assert.deepEqual(eventIds([(await store.getHistoryEvent(key, 13))!]), [13]);
  assert.equal(await store.getHistoryEvent(key, 27), undefined);
  assert.deepEqual(await store.listHistoryPage(workflowKey(namespace.id, 'missing'), 0, 10), []);
});

historyContract('appends must continue from the next event ID and leave History unchanged on conflict', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'conflict');
  await store.startWorkflow(workflowStart(key));
  await assert.rejects(store.appendHistory(key, [markerEvent(5)]), WorkflowHistoryConflictError);
  await assert.rejects(store.appendHistory(key, [markerEvent(1)]), WorkflowHistoryConflictError);
  assert.deepEqual(eventIds(await store.listHistory(key)), [1]);
  assert.equal((await store.getWorkflow(key))?.nextEventId, 2);
  await assert.rejects(store.appendHistory(workflowKey(namespace.id, 'unknown'), [markerEvent(2)]), /Unknown workflow execution/);
});

historyContract('the previous started event ID is that of the last completed workflow task, not of a failed or timed-out one',
  async ({ store, namespace }) => {
    const key = workflowKey(namespace.id, 'tasks');
    await store.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true }));
    await store.appendHistory(key, [
      workflowTaskStartedEvent(3, 2),
      workflowTaskCompletedEvent(4, 2, 3),
      workflowTaskScheduledEvent(5, 'contract-queue'),
      workflowTaskStartedEvent(6, 5),
      workflowTaskFailedEvent(7, 5, 6),
      workflowTaskScheduledEvent(8, 'contract-queue'),
      workflowTaskStartedEvent(9, 8),
    ]);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 9), 3,
      'the failed task started at 6 does not count; the completed task started at 3 does');
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 10), 3);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 5), 3);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 4), 0, 'no task completed before event 4');
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 3), 0);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 1), 0);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 0), 0);

    // A timed-out task does not count either; the next completion moves the answer forward.
    await store.appendHistory(key, [
      workflowTaskTimedOutEvent(10, 8, 9),
      workflowTaskScheduledEvent(11, 'contract-queue'),
      workflowTaskStartedEvent(12, 11),
    ]);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 12), 3);
    await store.appendHistory(key, [workflowTaskCompletedEvent(13, 11, 12)]);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 14), 12);
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 13), 3);

    // The backwards scan reads History in pages; a completion more than a page back is still found.
    await store.appendHistory(key, Array.from({ length: 300 }, (_, index) => markerEvent(14 + index)));
    assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 314), 12);
  });

historyContract('the previous started event ID is 0 while no workflow task has completed', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'never-completed');
  await store.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true }));
  await store.appendHistory(key, [
    workflowTaskStartedEvent(3, 2),
    workflowTaskFailedEvent(4, 2, 3),
    workflowTaskScheduledEvent(5, 'contract-queue'),
    workflowTaskStartedEvent(6, 5),
  ]);
  assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 6), 0);
  assert.equal(await store.getPreviousWorkflowTaskStartedEventId(key, 7), 0);
  assert.equal(await store.getPreviousWorkflowTaskStartedEventId(workflowKey(namespace.id, 'missing'), 7), 0,
    'an unknown run has no completed task');
});

historyContract('appendSignalHistory is conditional on the next event ID and de-duplicates request IDs', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'signals');
  await store.startWorkflow(workflowStart(key));
  const dedupe = { requestType: 'signal', requestId: 'signal-request-1' };
  assert.equal(await store.appendSignalHistory(key, 3, [signalEvent(3, 'early')]), 'retry', 'stale expectation');
  assert.equal(await store.appendSignalHistory(key, 2, [signalEvent(2, 'first')], [], undefined, dedupe), 'appended');
  assert.equal(await store.appendSignalHistory(key, 3, [signalEvent(3, 'again')], [], undefined, dedupe), 'duplicate');
  assert.equal(await store.appendSignalHistory(key, 2, [signalEvent(2, 'again')], [], undefined, dedupe), 'duplicate',
    'a duplicate wins over a stale next event ID');
  assert.equal(await store.hasActivityExecutionRequest(key, 'signal', 'signal-request-1'), true);
  assert.equal(await store.appendSignalHistory(key, 3, [signalEvent(3, 'second')]), 'appended');
  assert.deepEqual(eventTypes(await store.listHistory(key)), [
    EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
    EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
  ]);
  await assert.rejects(store.appendSignalHistory(workflowKey(namespace.id, 'nope'), 2, [signalEvent(2, 'x')]),
    /Unknown workflow execution/);
});

historyContract('an empty history append can claim a durable request target once', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'target-claim');
  await store.startWorkflow(workflowStart(key));
  const claim = { requestType: 'external-workflow-target-claim', requestId: '5' };
  const results = await Promise.all(['run-a', 'run-b'].map(runId => store.appendSignalHistory(
    key, 2, [], [], undefined, claim, undefined, {
      activityExecutionRequestDataUpdates: [{ requestType: 'external-workflow-target', requestId: '5', requestData: Buffer.from(runId) }],
    },
  )));
  assert.deepEqual([...results].sort(), ['appended', 'duplicate']);
  const target = await store.getActivityExecutionRequestData(key, 'external-workflow-target', '5');
  assert.equal(Buffer.from(target ?? []).toString(), results[0] === 'appended' ? 'run-a' : 'run-b');
  assert.equal((await store.getWorkflow(key))?.nextEventId, 2);
  assert.deepEqual(eventIds(await store.listHistory(key)), [1]);
});

historyContract('buffered signals retain their request records until the workflow task completes', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'buffered-signal-request');
  await store.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true }));
  const task = await store.leaseTaskAndAppendHistory(namespace.id, 'contract-queue', 'workflow', 'worker', 30_000,
    (_task, _workflow, eventId) => workflowTaskStartedEvent(eventId, 2));
  assert.ok(task);
  const request = { requestType: 'workflow-signal', requestId: 'signal-1' };
  assert.equal(await store.appendSignalHistory(key, 4, [signalEvent(4, 'first')], [], undefined, request), 'appended');
  assert.equal(await store.hasActivityExecutionRequest(key, request.requestType, request.requestId), true);
  assert.equal(await store.appendSignalHistory(key, 4, [signalEvent(4, 'retry')], [], undefined, request), 'duplicate');
  assert.deepEqual(eventTypes(await store.listBufferedWorkflowEvents(key)), [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED]);
  if (store.listBufferedWorkflowEventsPage) {
    const page = await store.listBufferedWorkflowEventsPage(key, 0, 1);
    assert.deepEqual(page.map(row => row.sequenceId), [1]);
    assert.deepEqual(eventTypes(page.map(row => row.eventData)), [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED]);
    assert.deepEqual(await store.listBufferedWorkflowEventsPage(key, 1, 1), []);
    await assert.rejects(store.listBufferedWorkflowEventsPage(key, -1, 1), RangeError);
    await assert.rejects(store.listBufferedWorkflowEventsPage(key, 0, 0), RangeError);
  }
});

historyContract('terminateWorkflowAndStartSuccessor replaces the current run atomically and only once', async ({ store, namespace }) => {
  const current = workflowKey(namespace.id, 'replace');
  await store.startWorkflow(workflowStart(current, { requestId: 'start-1' }));
  const successor = workflowKey(namespace.id, 'replace');
  const successorStart = workflowStart(successor, { requestId: 'start-2', startedAt: BASE + 1_000 });

  await assert.rejects(store.terminateWorkflowAndStartSuccessor(current, 2, [terminatedEvent(2)], [],
    workflowStart(current)), TypeError, 'the successor must be a new run');
  await assert.rejects(store.terminateWorkflowAndStartSuccessor(current, 2, [terminatedEvent(3)], [], successorStart),
    RangeError, 'the termination event must be the next event');
  assert.equal(await store.terminateWorkflowAndStartSuccessor(current, 3, [terminatedEvent(3)], [], successorStart), false,
    'stale next event ID');
  assert.equal(await store.terminateWorkflowAndStartSuccessor(current, 2, [terminatedEvent(2)], [],
    workflowStart(successor, { requestId: 'start-1' })), false, 'the successor request ID was already used');
  assert.equal((await store.getWorkflow(current))?.status, 'running');

  assert.equal(await store.terminateWorkflowAndStartSuccessor(current, 2, [terminatedEvent(2)], [], successorStart), true);
  assert.equal((await store.getWorkflow(current))?.status, 'terminated');
  assert.deepEqual(eventIds(await store.listHistory(current)), [1, 2]);
  assert.equal((await store.getCurrentWorkflow(namespace.id, 'replace'))?.runId, successor.runId);
  assert.equal((await store.getWorkflow(successor))?.status, 'running');
  assert.equal(await store.terminateWorkflowAndStartSuccessor(current, 3, [terminatedEvent(3)], [],
    workflowStart(workflowKey(namespace.id, 'replace'))), false, 'the old run is no longer current');
});

historyContract('resetWorkflowExecution terminates the current run and starts the reset run', async ({ store, namespace }) => {
  const current = workflowKey(namespace.id, 'reset');
  await store.startWorkflow(workflowStart(current));
  await store.appendHistory(current, [markerEvent(2)]);
  const reset = workflowKey(namespace.id, 'reset');
  const stranger = workflowKey(namespace.id, 'reset');
  assert.equal(await store.resetWorkflowExecution(stranger, [terminatedEvent(3)], workflowStart(reset)), false,
    'a reset naming another run than the running one is rejected');
  assert.equal(await store.resetWorkflowExecution(undefined, [], workflowStart(reset)), false);
  assert.equal(await store.resetWorkflowExecution(current, [terminatedEvent(3)], workflowStart(reset, { startedAt: BASE + 9 })), true);
  assert.equal((await store.getWorkflow(current))?.status, 'terminated');
  assert.deepEqual(eventIds(await store.listHistory(current)), [1, 2, 3]);
  assert.equal((await store.getCurrentWorkflow(namespace.id, 'reset'))?.runId, reset.runId);
  assert.equal((await store.getWorkflow(reset))?.startTime, BASE + 9);

  // Resetting a closed run only starts the new run.
  await store.appendHistory(reset, [completedEvent(2, BASE + 10)], [], 'completed');
  const again = workflowKey(namespace.id, 'reset');
  assert.equal(await store.resetWorkflowExecution(reset, [], workflowStart(again)), true);
  assert.equal((await store.getWorkflow(reset))?.status, 'completed');
  assert.deepEqual(eventIds(await store.listHistory(reset)), [1, 2]);
  assert.equal((await store.getCurrentWorkflow(namespace.id, 'reset'))?.runId, again.runId);
});

historyContract('exceeding the History count limit terminates the workflow and reports the limit', async ({ store, namespace }) => {
  await store.setWorkflowHistoryLimitsProvider?.(() => ({
    sizeWarnBytes: 1_000_000, sizeErrorBytes: 2_000_000, sizeSuggestContinueAsNewBytes: 1_000_000,
    countWarn: 3, countError: 4, countSuggestContinueAsNew: 3,
  }));
  const key = workflowKey(namespace.id, 'limited');
  await store.startWorkflow(workflowStart(key));
  await store.appendHistory(key, [markerEvent(2), markerEvent(3), markerEvent(4)]);
  const error = await store.appendHistory(key, [markerEvent(5)]).then(() => undefined, (caught: unknown) => caught);
  assert.ok(error instanceof WorkflowHistoryLimitExceededError);
  assert.equal(error.limitKind, 'count');
  const workflow = await store.getWorkflow(key);
  assert.deepEqual([workflow?.status, workflow?.nextEventId], ['terminated', 6]);
  assert.deepEqual(eventTypes(await store.listHistory(key)).slice(-1), [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED]);
});

historyContract('open workflows of a History shard are listed in key order across page tokens', async ({ store, namespace }) => {
  const shardId: number = 3;
  const workflowIds = workflowIdsOnShard(namespace.id, shardId, 'shard', 5);
  const keys = new Map<string, WorkflowKey>();
  for (const workflowId of workflowIds) {
    const key = workflowKey(namespace.id, workflowId);
    keys.set(workflowId, key);
    await store.startWorkflow(workflowStart(key));
  }
  const closedId = workflowIds[2]!;
  await store.appendHistory(keys.get(closedId)!, [completedEvent(2, BASE)], [], 'completed');
  const offShard = workflowIdsOnShard(namespace.id, shardId === 1 ? 2 : 1, 'other', 1)[0]!;
  await store.startWorkflow(workflowStart(workflowKey(namespace.id, offShard)));

  const { pages, all } = await collectPages<string, string>(async token => {
    const page = await store.listOpenWorkflowsByHistoryShard(shardId, 2, token);
    return { records: page.records.map(record => record.workflowId), next: page.nextPageToken };
  });
  const expected = workflowIds.filter(id => id !== closedId).sort();
  assert.deepEqual([...all].sort(), expected);
  assert.deepEqual(pages.map(page => page.length), [2, 2]);
  assert.deepEqual(all, [...all].sort((left, right) => (left < right ? -1 : left > right ? 1 : 0)),
    'pages are ordered by workflow ID within a namespace');
  const last = await store.listOpenWorkflowsByHistoryShard(shardId, 4);
  assert.equal(last.nextPageToken, undefined, 'an exactly full page has no token');
  await assert.rejects(store.listOpenWorkflowsByHistoryShard(shardId, 0), RangeError);
  await assert.rejects(store.listOpenWorkflowsByHistoryShard(shardId, 1_001), RangeError);
});

historyContract('Update admissions are reconciled per run and paged per shard with cursors', async ({ store, namespace }) => {
  const shardId = 5;
  const [a, b] = workflowIdsOnShard(namespace.id, shardId, 'update', 2).map(id => workflowKey(namespace.id, id));
  for (const key of [a!, b!]) await store.startWorkflow(workflowStart(key));
  const admission = (key: WorkflowKey, updateId: string, eventId: number) => ({ ...key, updateId, admittedEventId: eventId, admittedAt: BASE + eventId });
  assert.equal(await store.reconcileWorkflowUpdateAdmissions(a!, 3, [admission(a!, 'u1', 2)]), false, 'stale next event ID');
  assert.equal(await store.reconcileWorkflowUpdateAdmissions(a!, 2, [admission(a!, 'u2', 2), admission(a!, 'u1', 2)]), true);
  assert.equal(await store.reconcileWorkflowUpdateAdmissions(b!, 2, [admission(b!, 'u3', 2)]), true);
  await assert.rejects(store.reconcileWorkflowUpdateAdmissions(a!, 2, [admission(b!, 'u9', 2)]), TypeError);

  const { pages, all } = await collectPages(async (cursor: Parameters<typeof store.listWorkflowUpdateAdmissions>[2]) => {
    const page = await store.listWorkflowUpdateAdmissions(shardId, 2, cursor);
    return { records: page.records, next: page.nextCursor };
  });
  assert.equal(pages.length, 2);
  const sortedKeys = [a!, b!].sort((left, right) => (left.workflowId < right.workflowId ? -1 : 1));
  const expectedOrder = sortedKeys.flatMap(key => (key === a ? ['u1', 'u2'] : ['u3']).map(updateId => `${key.workflowId}/${updateId}`));
  assert.deepEqual(all.map(item => `${item.workflowId}/${item.updateId}`), expectedOrder);
  assert.deepEqual(all.find(item => item.updateId === 'u3'), admission(b!, 'u3', 2));

  // Reconciling again replaces the run's admissions.
  assert.equal(await store.reconcileWorkflowUpdateAdmissions(a!, 2, [admission(a!, 'u4', 2)]), true);
  const replaced = await store.listWorkflowUpdateAdmissions(shardId, 10);
  assert.deepEqual(replaced.records.map(item => item.updateId).sort(), ['u3', 'u4']);
  assert.equal(replaced.nextCursor, undefined);

  assert.equal(await store.getWorkflowUpdateAdmissionIndexVersion(shardId), 0);
  await store.setWorkflowUpdateAdmissionIndexVersion(shardId, 3);
  await store.setWorkflowUpdateAdmissionIndexVersion(shardId, 2);
  assert.equal(await store.getWorkflowUpdateAdmissionIndexVersion(shardId), 3, 'the index version never decreases');
  await assert.rejects(store.setWorkflowUpdateAdmissionIndexVersion(shardId, 0), RangeError);
});

historyContract('closed workflows are archived on delete, readable from the archive, and force-deleted', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'archive-me');
  await store.startWorkflow(workflowStart(key, { startedAt: BASE }));
  assert.equal(await store.deleteWorkflow(key), false, 'a running workflow is not deleted');
  await store.appendHistory(key, [markerEvent(2, BASE + 1), completedEvent(3, BASE + 2)], [], 'completed');

  assert.equal(await store.deleteWorkflow(key), true);
  assert.equal(await store.getWorkflow(key), undefined);
  assert.equal(await store.deleteWorkflow(key), false);
  const archived = await store.getArchivedWorkflow(key);
  assert.deepEqual([archived?.workflow.workflowId, archived?.workflow.status, eventIds(archived?.history ?? [])],
    ['archive-me', 'completed', [1, 2, 3]], 'History is included by default');
  assert.deepEqual((await store.getArchivedWorkflow(key, false))?.history, []);
  assert.deepEqual(eventIds(await store.listHistoryPage(key, 1, 5, true)), [2, 3]);
  assert.deepEqual(eventIds(await store.listHistoryPageReverse(key, 4, 2, true)), [3, 2]);
  assert.equal(await store.countArchivedWorkflows(namespace.id, {}), 1);

  assert.equal(await store.forceDeleteWorkflow(key), true);
  assert.equal(await store.getArchivedWorkflow(key), undefined);
  assert.equal(await store.countArchivedWorkflows(namespace.id, {}), 0);
  assert.equal(await store.forceDeleteWorkflow(key), false);

  const running = workflowKey(namespace.id, 'force-running');
  await store.startWorkflow(workflowStart(running));
  assert.equal(await store.forceDeleteWorkflow(running), true, 'force delete also removes running workflows');
  assert.equal(await store.getWorkflow(running), undefined);
  assert.equal(await store.getCurrentWorkflow(namespace.id, 'force-running'), undefined);
});

historyContract('a run is archived when it closes, before it is deleted', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'archived-at-close');
  await store.startWorkflow(workflowStart(key, { startedAt: BASE }));
  assert.equal(await store.getArchivedWorkflow(key), undefined, 'a running run is not archived');
  await store.appendHistory(key, [completedEvent(2, BASE + 2)], [], 'completed');
  const closed = await store.getArchivedWorkflow(key, false);
  assert.deepEqual([closed?.workflow.status, closed?.archivedAt], ['completed', BASE + 2]);
  assert.equal(await store.countArchivedWorkflows(namespace.id, {}), 1);
  assert.equal((await store.getWorkflow(key))?.status, 'completed', 'the live row is kept until deletion');
});

historyContract('retention lists expired closed workflows in key order and deletes them', async ({ store }) => {
  const namespace = await store.ensureNamespace(newNamespace({ retentionSeconds: 60 }));
  const closeAt = BASE;
  const keys: WorkflowKey[] = [];
  for (const workflowId of ['r-c', 'r-a', 'r-b']) {
    const key = workflowKey(namespace.id, workflowId);
    keys.push(key);
    await store.startWorkflow(workflowStart(key, { startedAt: closeAt - 1_000 }));
    await store.appendHistory(key, [completedEvent(2, closeAt)], [], 'completed');
  }
  const open = workflowKey(namespace.id, 'r-open');
  await store.startWorkflow(workflowStart(open));
  // r-b is deleted (archived): its retention also expires from the archive.
  assert.equal(await store.deleteWorkflow(keys[2]!), true);

  const due = (await store.listDueWorkflowRetention(closeAt + 60_000, 10)).filter(key => key.namespaceId === namespace.id);
  assert.deepEqual(due.map(key => key.workflowId), ['r-a', 'r-b', 'r-c']);
  assert.deepEqual((await store.listDueWorkflowRetention(closeAt + 59_999, 10)).filter(key => key.namespaceId === namespace.id), []);
  const firstPage = (await store.listDueWorkflowRetention(closeAt + 60_000, 2));
  assert.deepEqual(firstPage.map(key => key.workflowId), ['r-a', 'r-b']);
  const secondPage = await store.listDueWorkflowRetention(closeAt + 60_000, 2, firstPage.at(-1));
  assert.deepEqual(secondPage.map(key => key.workflowId), ['r-c']);

  const partial = await store.processDueWorkflowRetention(closeAt + 60_000, 10, [due[0]!]);
  assert.equal(partial.deletedExecutionCount, 1);
  assert.equal(await store.getWorkflow(due[0]!), undefined);
  assert.equal(await store.getArchivedWorkflow(due[0]!), undefined);
  const rest = await store.processDueWorkflowRetention(closeAt + 60_000, 10);
  assert.equal(rest.deletedExecutionCount, 2);
  assert.equal(await store.getArchivedWorkflow(keys[2]!), undefined);
  assert.equal(await store.getWorkflow(keys[0]!), undefined);
  assert.equal((await store.getWorkflow(open))?.status, 'running', 'open workflows are kept');
  assert.deepEqual(await store.listDueWorkflowRetention(closeAt + 60_000, 10), []);
});

historyContract('workflow queries are queued per run, counted, expired and reported', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'queries');
  await store.startWorkflow(workflowStart(key));
  const now = Date.now();
  await store.enqueueWorkflowQuery(key, 'contract-queue', 'q-2', new Uint8Array([2]), now + 60_000);
  await store.enqueueWorkflowQuery(key, 'contract-queue', 'q-1', new Uint8Array([1]), now + 60_000);
  assert.equal(await store.countPendingWorkflowQueries(key), 2);
  const pending = await store.listPendingWorkflowQueries(key);
  assert.deepEqual(pending.map(query => query.queryId).sort(), ['q-1', 'q-2']);
  const q1 = await store.getWorkflowQuery('q-1');
  assert.deepEqual(q1 && { ...q1, queryData: [...q1.queryData] },
    { queryId: 'q-1', queryData: [1], state: 'pending', expiresAt: now + 60_000 });
  await store.expireWorkflowQuery('q-1');
  assert.equal((await store.getWorkflowQuery('q-1'))?.state, 'expired');
  assert.deepEqual((await store.listPendingWorkflowQueries(key)).map(query => query.queryId), ['q-2']);
  assert.equal(await store.countPendingWorkflowQueries(key), 1);
  assert.equal(await store.getWorkflowQuery(randomUUID()), undefined);
  assert.equal(await store.requeueWorkflowQuery('no-such-token'), false);
});

historyContract('workflow queries ignore a stale History summary at the same event count', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'stale-query-summary');
  await store.startWorkflow(workflowStart(key));
  const version = await store.getWorkflowHistoryReadVersion?.(key);
  assert.ok(version);
  await store.enqueueWorkflowQuery(key, 'contract-queue', 'stale-summary', new Uint8Array([1]), Date.now() + 60_000,
    'when-needed', {
      throughEventId: 1,
      workflowTaskState: 'scheduled',
      pendingFirstWorkflowTaskBackoff: false,
      historyReadVersion: `deadbeef:1`,
    });
  const task = await store.leaseTask(namespace.id, 'contract-queue', 'workflow-query', 'worker', 30_000);
  assert.equal(task?.queryId, 'stale-summary');
});

historyContract('a buffered workflow query can be dispatched once when its workflow closes', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'buffered-query');
  await store.startWorkflow(workflowStart(key));
  const data = new Uint8Array([1, 2, 3]);
  const expiresAt = Date.now() + 60_000;
  await store.enqueueWorkflowQuery(key, 'contract-queue', 'buffered', data, expiresAt, false);
  await store.appendHistory(key, [], [], 'terminated');
  assert.equal(await store.enqueueWorkflowQuery(key, 'contract-queue', 'buffered', data, expiresAt, true, undefined, true), 'enqueued');
  assert.equal(await store.enqueueWorkflowQuery(key, 'contract-queue', 'buffered', data, expiresAt, true, undefined, true), 'enqueued');
  const task = await store.leaseTask(namespace.id, 'contract-queue', 'workflow-query', 'worker', 30_000);
  assert.equal(task?.queryId, 'buffered');
  assert.equal(await store.leaseTask(namespace.id, 'contract-queue', 'workflow-query', 'other', 30_000), undefined);
});
