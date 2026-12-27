/**
 * History store contract: transfer / timer task queues and the queues around them. Covers History
 * task listings per shard (fire-time and task-ID order, `after` paging, range bounds) and removal,
 * leasing / completing / requeueing tasks, queued activity updates, task refreshes, task queue stats
 * and configs, sticky queues, callback deliveries and background queue depths. Runs on SQLite,
 * PostgreSQL and MySQL.
 */
import assert from 'node:assert/strict';
import { WorkflowHistoryConflictError, type MatchingTaskSnapshot, type NewTask, type WorkflowKey } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { workflowHistoryShardId } from '../src/history/history-shards.js';
import type { HistoryTaskRecord, NativeAsyncEventStore } from '../src/persistence/store.js';
import {
  collectPages,
  completedEvent,
  historyContract,
  markerEvent,
  workflowKey,
  workflowStart,
  workflowTaskStartedEvent,
} from './support/history-contract-fixtures.js';
import { HISTORY_STORE_TEST_SHARD_COUNT } from './support/history-store-backends.js';

const BASE = 1_700_000_000_000;
const FUTURE = Date.now() + 3_600_000;

function timer(key: WorkflowKey, scheduledEventId: number, availableAt: number): NewTask {
  return { ...key, kind: 'timer', taskQueue: 'contract-queue', scheduledEventId, availableAt };
}

function activity(key: WorkflowKey, scheduledEventId: number, overrides: Partial<NewTask> = {}): NewTask {
  return { ...key, kind: 'activity', taskQueue: 'activity-queue', scheduledEventId, availableAt: Date.now() - 1_000, ...overrides };
}

const shardOf = (key: WorkflowKey): number => workflowHistoryShardId(key.namespaceId, key.workflowId, HISTORY_STORE_TEST_SHARD_COUNT);

historyContract('timer tasks are listed per shard by fire time or task ID, paged with `after`, bounded and removed',
  async ({ store, namespace }) => {
    const key = workflowKey(namespace.id, 'timers');
    const shardId = shardOf(key);
    await store.startWorkflow(workflowStart(key));
    // Fire times descend while task IDs ascend, so the two orders differ.
    const fireTimes = [FUTURE + 5_000, FUTURE + 4_000, FUTURE + 3_000, FUTURE + 2_000, FUTURE + 1_000];
    await store.appendHistory(key, fireTimes.map((_, index) => markerEvent(index + 2)),
      fireTimes.map((fireTime, index) => timer(key, index + 2, fireTime)));

    const byFireTime = await store.listHistoryTasks({ shardId, taskKinds: ['timer'], useFireTime: true, limit: 10 });
    assert.deepEqual(byFireTime.map(task => task.fireTime), [...fireTimes].reverse());
    assert.ok(byFireTime.every(task => task.kind === 'timer' && task.workflowId === 'timers' && task.runId === key.runId));
    const byTaskId = await store.listHistoryTasks({ shardId, taskKinds: ['timer'], useFireTime: false, limit: 10 });
    assert.deepEqual(byTaskId.map(task => task.fireTime), fireTimes, 'task IDs follow insertion order');
    const taskIds = byTaskId.map(task => BigInt(task.taskId));
    assert.deepEqual(taskIds, [...taskIds].sort((left, right) => (left < right ? -1 : 1)));
    assert.equal(new Set(taskIds).size, 5);

    const paged = await collectPages<HistoryTaskRecord, HistoryTaskRecord>(async after => {
      const records = await store.listHistoryTasks({
        shardId, taskKinds: ['timer'], useFireTime: true, limit: 2,
        ...(after ? { after: { taskId: after.taskId, fireTime: after.fireTime } } : {}),
      });
      return { records, next: records.at(-1) };
    });
    assert.deepEqual(paged.pages.map(page => page.map(task => task.fireTime)),
      [[FUTURE + 1_000, FUTURE + 2_000], [FUTURE + 3_000, FUTURE + 4_000], [FUTURE + 5_000]]);

    const ranged = await store.listHistoryTasks({
      shardId, taskKinds: ['timer'], useFireTime: false, limit: 10,
      inclusiveMin: { taskId: byTaskId[1]!.taskId }, exclusiveMax: { taskId: byTaskId[4]!.taskId },
    });
    assert.deepEqual(ranged.map(task => task.taskId), byTaskId.slice(1, 4).map(task => task.taskId));
    const fireRange = await store.listHistoryTasks({
      shardId, taskKinds: ['timer'], useFireTime: true, limit: 10,
      inclusiveMin: { taskId: '0', fireTime: FUTURE + 2_000 }, exclusiveMax: { taskId: '0', fireTime: FUTURE + 4_000 },
    });
    assert.deepEqual(fireRange.map(task => task.fireTime), [FUTURE + 2_000, FUTURE + 3_000]);
    assert.deepEqual(await store.listHistoryTasks({ shardId, taskKinds: [], useFireTime: true, limit: 10 }), []);
    assert.deepEqual(await store.listHistoryTasks({ shardId, taskKinds: ['activity'], useFireTime: true, limit: 10 }), []);

    const first = byFireTime[0]!;
    assert.equal(await store.removeHistoryTask({ shardId, taskKinds: ['timer'], taskId: first.taskId, fireTime: first.fireTime + 1 }),
      false, 'the fire time must match');
    assert.equal(await store.removeHistoryTask({ shardId, taskKinds: ['activity'], taskId: first.taskId }), false);
    assert.equal(await store.removeHistoryTask({ shardId, taskKinds: ['timer'], taskId: first.taskId, fireTime: first.fireTime }), true);
    assert.equal(await store.removeHistoryTask({ shardId, taskKinds: ['timer'], taskId: first.taskId }), false, 'already removed');
    assert.deepEqual((await store.listHistoryTasks({ shardId, taskKinds: ['timer'], useFireTime: true, limit: 10 }))
      .map(task => task.fireTime), [FUTURE + 2_000, FUTURE + 3_000, FUTURE + 4_000, FUTURE + 5_000]);

    const info = await store.getHistoryShardInfo(shardId);
    assert.equal(info?.shardId, shardId);
    assert.ok(Number(info?.rangeId) >= 1);
    assert.ok(Number(info?.leaseUntil) > Date.now());
  });

historyContract('refreshHistoryTasks replaces the active tasks of the given kinds when History has not moved',
  async ({ store, namespace }) => {
    const key = workflowKey(namespace.id, 'refresh');
    const shardId = shardOf(key);
    await store.startWorkflow(workflowStart(key));
    await store.appendHistory(key, [markerEvent(2)], [timer(key, 2, FUTURE + 1_000), timer(key, 2, FUTURE + 2_000)]);
    assert.equal(await store.refreshHistoryTasks(key, [timer(key, 2, FUTURE + 9_000)], 2, ['timer']), false,
      'stale next event ID');
    assert.equal(await store.refreshHistoryTasks(key, [timer(key, 2, FUTURE + 9_000)], 3, ['timer']), true);
    assert.deepEqual((await store.listHistoryTasks({ shardId, taskKinds: ['timer'], useFireTime: true, limit: 10 }))
      .filter(task => task.workflowId === 'refresh').map(task => task.fireTime), [FUTURE + 9_000]);
    await assert.rejects(store.refreshHistoryTasks(workflowKey(namespace.id, 'none'), [], 2, ['timer']), /Unknown workflow execution/);
  });

historyContract('refreshHistoryTasks rejects stale state and preserves only running activities',
  async ({ store, namespace }) => {
    const key = workflowKey(namespace.id, 'refresh-activity');
    await store.startWorkflow(workflowStart(key));
    await store.appendHistory(key, [markerEvent(2), markerEvent(3)], [activity(key, 2), activity(key, 3)]);
    const leased = await store.leaseTask(namespace.id, 'activity-queue', 'activity', 'worker', 60_000);
    assert.ok(leased);
    const workflow = await store.getWorkflow(key);
    assert.ok(workflow?.stateTransitionCount);
    const refresh = (expectedStateTransitionCount: number) => store.refreshHistoryTasks(key, [], workflow.nextEventId,
      ['activity'], { expectedStateTransitionCount, runningActivityIds: new Set([leased.scheduledEventId]) });
    assert.equal(await refresh(workflow.stateTransitionCount - 1), false);
    assert.equal(await store.countQueuedTasks(namespace.id, 'activity-queue', 'activity'), 1);
    assert.equal(await refresh(workflow.stateTransitionCount), true);
    assert.equal(await store.countQueuedTasks(namespace.id, 'activity-queue', 'activity'), 0);
    assert.equal((await store.getTaskByToken(leased.taskToken))?.id, leased.id);
  });

historyContract('a stale activity decision leaves the lease and History intact', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'activity-condition');
  await store.startWorkflow(workflowStart(key));
  await store.appendHistory(key, [markerEvent(2)], [activity(key, 2)]);
  const lease = await store.leaseTask(namespace.id, 'activity-queue', 'activity', 'worker', 60_000);
  assert.ok(lease);
  const before = await store.getWorkflow(key);
  assert.ok(before);
  const started = { ...key, scheduledEventId: 2, state: 'started' as const, attempt: 1, requestId: 'worker-start' };
  await store.setActivityExecutionState(started);
  const stale = {
    nextEventId: before.nextEventId, stateTransitionCount: before.stateTransitionCount,
    attempts: new Map([[2, undefined]]),
  };
  await assert.rejects(store.completeSpeculativeWorkflowTaskAndAppendHistory(key, [markerEvent(3)], {
    activityCondition: stale,
  }), WorkflowHistoryConflictError);
  await assert.rejects(store.completeTaskAndAppendHistory(lease.taskToken, key, [], {
    activityCondition: stale, activityExecutionStateUpdate: null,
  }), WorkflowHistoryConflictError);
  await store.appendHistory(key, [markerEvent(3)]);
  await assert.rejects(store.completeTaskAndAppendHistory(lease.taskToken, key, [], {
    activityCondition: { nextEventId: before.nextEventId }, newTasks: [activity(key, 2)],
  }), WorkflowHistoryConflictError);
  assert.equal((await store.getTaskByToken(lease.taskToken))?.id, lease.id);
  assert.equal((await store.getActivityExecutionState(key, 2))?.state, 'started');
  assert.equal(await store.countQueuedTasks(namespace.id, 'activity-queue', 'activity'), 0);
  assert.equal((await store.listHistory(key)).length, 3);
  // An unrelated transition alone must not invalidate the attempt we actually checked.
  assert.equal(await store.completeTaskAndAppendHistory(lease.taskToken, key, [markerEvent(4)], {
    activityCondition: { ...stale, nextEventId: 4, attempts: new Map([[2, started]]) },
  }), true);
});

historyContract('tasks are leased once, completed by token, and expired leases are requeued', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'activities');
  await store.startWorkflow(workflowStart(key));
  await store.appendHistory(key, [markerEvent(2), markerEvent(3)], [activity(key, 2), activity(key, 3)]);
  assert.equal(await store.countQueuedTasks(namespace.id, 'activity-queue', 'activity'), 2);
  assert.equal(await store.countQueuedTasks(namespace.id, 'other-queue', 'activity'), 0);

  const leased = await store.leaseTask(namespace.id, 'activity-queue', 'activity', 'owner-a', 60_000);
  assert.ok(leased);
  assert.equal(leased.leaseOwner, 'owner-a');
  assert.ok(leased.leaseUntil > Date.now() + 50_000);
  assert.equal(await store.countQueuedTasks(namespace.id, 'activity-queue', 'activity'), 1);
  assert.equal((await store.getTaskByToken(leased.taskToken))?.id, leased.id);
  assert.equal((await store.getTaskState(key, leased.scheduledEventId, 'activity'))?.state, 'leased');
  assert.equal((await store.getLeasedActivityTask(key, leased.scheduledEventId))?.taskToken, leased.taskToken);

  await store.completeTask(leased.taskToken);
  assert.equal(await store.getTaskByToken(leased.taskToken), undefined);
  assert.equal((await store.getTaskState(key, leased.scheduledEventId, 'activity'))?.state, 'completed');
  assert.equal(await store.getLeasedActivityTask(key, leased.scheduledEventId), undefined);

  const second = await store.leaseTask(namespace.id, 'activity-queue', 'activity', 'owner-b', 60_000);
  assert.ok(second);
  assert.notEqual(second.scheduledEventId, leased.scheduledEventId);
  assert.equal(await store.leaseTask(namespace.id, 'activity-queue', 'activity', 'owner-c', 60_000), undefined,
    'nothing else is queued');
  assert.equal(await store.requeueExpiredTasks(Date.now()), 0, 'the lease has not expired');
  assert.equal(await store.requeueExpiredTasks(second.leaseUntil + 1), 1);
  const requeued = await store.getTaskState(key, second.scheduledEventId, 'activity');
  assert.deepEqual([requeued?.state, requeued?.attempt], ['queued', second.attempt]);
  assert.equal(await store.getTaskByToken(second.taskToken), undefined, 'the old token is revoked');
  const third = await store.leaseTask(namespace.id, 'activity-queue', 'activity', 'owner-c', 60_000);
  assert.equal(third?.scheduledEventId, second.scheduledEventId);
  assert.equal(third?.attempt, second.attempt + 1, 'every lease is a new attempt');
  assert.notEqual(third?.taskToken, second.taskToken);
});

historyContract('a queued activity can be moved to another queue, time and attempt', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'moved');
  await store.startWorkflow(workflowStart(key));
  await store.appendHistory(key, [markerEvent(2)], [activity(key, 2)]);
  await store.updateQueuedActivityTask(key, 2, 'moved-queue', FUTURE, 4);
  assert.deepEqual(await store.getTaskState(key, 2, 'activity'), { state: 'queued', attempt: 4, availableAt: FUTURE });
  assert.equal(await store.countQueuedTasks(namespace.id, 'activity-queue', 'activity'), 0);
  assert.equal(await store.countQueuedTasks(namespace.id, 'moved-queue', 'activity'), 1);
  assert.equal(await store.leaseTask(namespace.id, 'moved-queue', 'activity', 'owner', 60_000), undefined,
    'a task is not leased before it is available');
  await store.updateQueuedActivityTask(key, 2, undefined, Date.now() - 1);
  const leased = await store.leaseTask(namespace.id, 'moved-queue', 'activity', 'owner', 60_000);
  assert.deepEqual([leased?.scheduledEventId, leased?.attempt], [2, 5], 'leasing starts the next attempt');
});

historyContract('task queue stats report the queued backlog and task queue configs round-trip', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'stats');
  await store.startWorkflow(workflowStart(key));
  const now = Date.now();
  await store.appendHistory(key, [markerEvent(2), markerEvent(3), markerEvent(4)], [
    activity(key, 2, { availableAt: now - 10_000 }),
    activity(key, 3, { availableAt: now - 5_000 }),
    activity(key, 4, { availableAt: now + 60_000 }),
  ]);
  const stats = await store.getTaskQueueStats(namespace.id, 'activity-queue', ['activity'], now, 60_000);
  assert.equal(stats.approximateBacklogCount, 2, 'tasks that are not yet available are not backlog');
  assert.ok(stats.approximateBacklogAgeMs >= 0);
  const empty = await store.getTaskQueueStats(namespace.id, 'empty-queue', ['activity'], now, 60_000);
  assert.deepEqual([empty.approximateBacklogCount, empty.approximateBacklogAgeMs], [0, 0]);

  assert.equal(await store.getTaskQueueConfig(namespace.id, 'activity-queue', 2), undefined);
  const config = { namespaceId: namespace.id, taskQueue: 'activity-queue', taskQueueType: 2,
    config: { queueRateLimit: { rateLimit: { requestsPerSecond: 5 } } }, updatedAt: 1_000 };
  await store.setTaskQueueConfig(config);
  assert.deepEqual(await store.getTaskQueueConfig(namespace.id, 'activity-queue', 2), config);
  const replaced = { ...config, config: { fairnessKeysRateLimitDefault: { rateLimit: { requestsPerSecond: 1 } } }, updatedAt: 2_000 };
  await store.setTaskQueueConfig(replaced);
  assert.deepEqual(await store.getTaskQueueConfig(namespace.id, 'activity-queue', 2), replaced);
  assert.equal(await store.getTaskQueueConfig(namespace.id, 'activity-queue', 1), undefined, 'configs are per queue type');
});

historyContract('a fairness key that returns after others were served gets its share, not a catch-up burst', async ({ store, namespace }) => {
  let started = 0;
  const add = async (fairnessKey: string, count: number) => {
    for (let index = 0; index < count; index += 1) {
      await store.startWorkflow(workflowStart(workflowKey(namespace.id, `${fairnessKey}-${started += 1}`),
        { startedAt: BASE + started, scheduleWorkflowTask: true, startAttributes: { priority: { fairnessKey } } }));
    }
  };
  const serve = async (count: number) => {
    const served: string[] = [];
    for (let index = 0; index < count; index += 1) {
      const leased = await store.leaseTaskAndAppendHistory(namespace.id, 'contract-queue', 'workflow', 'worker', 600_000,
        (_task, _workflow, eventId) => workflowTaskStartedEvent(eventId, 2), undefined, undefined, { fairnessEnabled: true });
      served.push(leased!.task.workflowId.split('-')[0]!);
    }
    return served;
  };
  await add('busy', 1);
  await add('idle', 1);
  assert.deepEqual(await serve(2), ['busy', 'idle']);
  await add('busy', 16);
  await serve(10);
  await add('idle', 8);
  const served = await serve(8);
  const share = served.filter(key => key === 'idle').length;
  assert.ok(share >= 4 && share <= 5, `the returning key took ${share} of 8 turns: ${served.join(' ')}`);
});

/** Takes the task snapshots waiting for Matching off the outbox. */
async function drainMatchingOutbox(store: NativeAsyncEventStore): Promise<MatchingTaskSnapshot[]> {
  const records = await store.claimMatchingTaskOutbox!(Date.now() + 1_000, 10_000, 50);
  for (const { snapshot, leaseUntil } of records) {
    assert.equal(await store.completeMatchingTaskOutbox!(snapshot.id, snapshot.revision, leaseUntil), true);
  }
  return records.map(record => record.snapshot);
}

historyContract('skipping time makes delayed tasks due and tells Matching', async ({ store, namespace }) => {
  const now = Date.now();
  const due = now + 3_600_000;
  const delayed = workflowKey(namespace.id, 'delayed-start');
  await store.startWorkflow(workflowStart(delayed, { startedAt: now,
    additionalTasks: [{ ...delayed, kind: 'workflow', taskQueue: 'contract-queue', scheduledEventId: 2, availableAt: due }] }));
  const retrying = workflowKey(namespace.id, 'activity-retry');
  await store.startWorkflow(workflowStart(retrying, { startedAt: now }));
  await store.appendHistory(retrying, [markerEvent(2)], [activity(retrying, 2, { availableAt: due, attempt: 1 })]);
  const retryState = { ...retrying, scheduledEventId: 2, state: 'scheduled' as const, currentAttemptScheduledTime: due };
  await store.setActivityExecutionState({ ...retryState, attempt: 1 });
  assert.deepEqual((await drainMatchingOutbox(store)).map(task => task.availableAt), [due, due]);

  assert.equal(await store.hasWorkflowInFlightTasks(delayed, now, true), false);
  assert.equal(await store.hasWorkflowInFlightTasks(retrying, now), true, 'a first attempt is in flight');
  assert.deepEqual(await store.advanceWorkflowTimeSkippingTasks(retrying, due, now), { taskCount: 0 });
  await store.setActivityExecutionState({ ...retryState, attempt: 2 });
  assert.equal(await store.hasWorkflowInFlightTasks(retrying, now), false, 'a retry backoff is not');

  assert.deepEqual(await store.advanceWorkflowTimeSkippingTasks(delayed, due, now, false, true), { taskCount: 1, targetTime: due });
  assert.equal((await store.getTaskState(delayed, 2, 'workflow'))?.availableAt, now);
  assert.deepEqual((await drainMatchingOutbox(store)).map(task => [task.workflowId, task.availableAt]), [['delayed-start', now]]);
  assert.deepEqual(await store.advanceWorkflowTimeSkippingTasks(retrying, due, now), { taskCount: 1, targetTime: due });
  assert.deepEqual((await drainMatchingOutbox(store)).map(task => [task.workflowId, task.availableAt]), [['activity-retry', now]]);
});

historyContract('removing a History task removes it from Matching', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'removed-task');
  await store.startWorkflow(workflowStart(key, { startedAt: Date.now(), scheduleWorkflowTask: true }));
  const [queued] = await drainMatchingOutbox(store);
  const query = { shardId: shardOf(key), taskKinds: ['workflow' as const], taskId: queued!.temporalTaskId! };
  assert.equal(await store.removeHistoryTask(query), true);
  assert.deepEqual((await drainMatchingOutbox(store)).map(task => [task.id, task.state]), [[queued!.id, 'completed']]);
  assert.equal(await store.removeHistoryTask(query), false, 'already removed');
  assert.deepEqual(await drainMatchingOutbox(store), []);
});

historyContract('an expired query of one run does not keep the next workflow task from being leased', async ({ store, namespace }) => {
  const queried = workflowKey(namespace.id, 'queried');
  await store.startWorkflow(workflowStart(queried));
  await store.enqueueWorkflowQuery(queried, 'query-queue', 'expired-query', new Uint8Array([1]), Date.now() + 100, true);
  assert.equal((await drainMatchingOutbox(store)).length, 1);
  await new Promise(resolve => setTimeout(resolve, 150));
  await store.startWorkflow(workflowStart(workflowKey(namespace.id, 'next'), { startedAt: Date.now(), scheduleWorkflowTask: true }));
  await drainMatchingOutbox(store);
  const leased = await store.leaseTaskAndAppendHistory(namespace.id, 'contract-queue', 'workflow', 'worker', 60_000,
    (_task, _workflow, eventId) => workflowTaskStartedEvent(eventId, 2));
  assert.equal(leased?.task.workflowId, 'next');
  assert.equal(await store.countQueuedTasks(namespace.id, 'query-queue', 'workflow-query'), 0);
  assert.ok((await drainMatchingOutbox(store)).some(task => task.kind === 'workflow-query' && task.state === 'completed'),
    'Matching drops the expired query');
});

historyContract('startWorkflow stores the sticky task queue of the start request', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'sticky-start');
  await store.startWorkflow({ ...workflowStart(key), stickyTaskQueue: 'worker-1-sticky' });
  assert.equal((await store.getWorkflow(key))?.stickyTaskQueue, 'worker-1-sticky');
});

/** Starts a run whose sticky task queue is `stickyTaskQueue`, as the successor of a terminated placeholder run. */
async function stickyRun(store: NativeAsyncEventStore, namespaceId: string, workflowId: string, stickyTaskQueue: string): Promise<WorkflowKey> {
  const placeholder = workflowKey(namespaceId, workflowId);
  await store.startWorkflow(workflowStart(placeholder));
  const key = workflowKey(namespaceId, workflowId);
  const terminated = historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
    'workflowExecutionTerminatedEventAttributes', { reason: 'contract', identity: 'contract' }, BASE);
  assert.equal(await store.terminateWorkflowAndStartSuccessor(placeholder, 2, [terminated], [],
    { ...workflowStart(key), stickyTaskQueue }), true);
  return key;
}

historyContract('sticky task queues are cleared per workflow and per shut-down worker queue', async ({ store, namespace }) => {
  const a = await stickyRun(store, namespace.id, 'sticky-a', 'worker-1-sticky');
  const b = await stickyRun(store, namespace.id, 'sticky-b', 'worker-1-sticky');
  const c = await stickyRun(store, namespace.id, 'sticky-c', 'worker-2-sticky');
  assert.equal((await store.getWorkflow(a))?.stickyTaskQueue, 'worker-1-sticky');
  assert.equal(await store.clearWorkflowStickyTaskQueue(a), true);
  assert.equal((await store.getWorkflow(a))?.stickyTaskQueue, '');
  assert.equal(await store.clearWorkflowStickyTaskQueue(a), false, 'already cleared');
  assert.equal(await store.shutdownWorkerStickyTaskQueue(namespace.id, 'worker-1-sticky'), 1);
  assert.equal((await store.getWorkflow(b))?.stickyTaskQueue, '');
  assert.equal((await store.getWorkflow(c))?.stickyTaskQueue, 'worker-2-sticky');
  assert.equal(await store.shutdownWorkerStickyTaskQueue(namespace.id, 'worker-1-sticky'), 0);
  assert.equal(await store.shutdownWorkerStickyTaskQueue(namespace.id, ''), 0);
  assert.equal(await store.clearStaleStickyWorkflowTask(c, 'worker-9-sticky'), false, 'the expected sticky queue must match');
  assert.equal((await store.getWorkflow(c))?.stickyTaskQueue, 'worker-2-sticky');
});

historyContract('completion callbacks are registered at start, scheduled at close, leased and finished once', async ({ store, namespace }) => {
  const key = workflowKey(namespace.id, 'callbacks');
  const callbacks = [
    { nexus: { url: 'http://127.0.0.1:1/first', header: { a: '1' } } },
    { nexus: { url: 'http://127.0.0.1:1/second', header: {} } },
  ];
  await store.startWorkflow(workflowStart(key, { startAttributes: { completionCallbacks: callbacks } }));
  const registered = await store.listCallbackDeliveries(key);
  assert.deepEqual(registered.map(item => [item.callbackIndex, item.state, item.trigger, item.registrationEventId, item.attempt]),
    [[0, 'standby', 'workflow-closed', 1, 0], [1, 'standby', 'workflow-closed', 1, 0]]);
  assert.deepEqual((registered[0]!.callback as { nexus?: { url?: string } }).nexus?.url, 'http://127.0.0.1:1/first');
  assert.equal(await store.leaseCallbackDelivery(namespace.id, Date.now(), 30_000), undefined, 'standby callbacks are not leased');
  assert.deepEqual(await store.listCallbackDeliveries(key, 'workflow-update-completed'), []);

  await store.appendHistory(key, [completedEvent(2, BASE)], [], 'completed');
  const scheduled = await store.listCallbackDeliveries(key, 'workflow-closed');
  assert.deepEqual(scheduled.map(item => [item.state, item.triggerEventId]), [['scheduled', 2], ['scheduled', 2]]);

  const now = Date.now();
  const first = await store.leaseCallbackDelivery(namespace.id, now, 30_000);
  const second = await store.leaseCallbackDelivery(namespace.id, now, 30_000);
  assert.ok(first?.leaseOwner && second?.leaseOwner);
  assert.notEqual(first.id, second.id);
  assert.equal(await store.leaseCallbackDelivery(namespace.id, now, 30_000), undefined, 'both are leased');
  assert.equal(first.leaseUntil, now + 30_000);

  assert.equal(await store.finishCallbackDelivery(first.id, 'not-the-owner', now, { success: true }), false);
  assert.equal(await store.finishCallbackDelivery(first.id, first.leaseOwner, now + 1, { success: true }), true);
  assert.equal(await store.finishCallbackDelivery(first.id, first.leaseOwner, now + 1, { success: true }), false, 'lease released');
  const succeeded = await store.getCallbackDelivery(first.id);
  assert.deepEqual([succeeded?.state, succeeded?.attempt, succeeded?.lastAttemptCompleteTime, succeeded?.leaseOwner],
    ['succeeded', 1, now + 1, undefined]);

  assert.equal(await store.finishCallbackDelivery(second.id, second.leaseOwner!, now + 2,
    { success: false, retryAt: now + 10_000, failure: { message: 'boom' } }), true);
  const backingOff = await store.getCallbackDelivery(second.id);
  assert.deepEqual([backingOff?.state, backingOff?.attempt, backingOff?.nextAttemptScheduleTime, backingOff?.lastAttemptFailure],
    ['backing-off', 1, now + 10_000, { message: 'boom' }]);
  assert.equal(await store.leaseCallbackDelivery(namespace.id, now + 9_999, 30_000), undefined, 'waits for the retry time');
  const retry = await store.leaseCallbackDelivery(namespace.id, now + 10_000, 30_000);
  assert.equal(retry?.id, second.id);
  assert.equal(await store.finishCallbackDelivery(second.id, retry!.leaseOwner!, now + 10_001,
    { success: false, permanentFailure: true, failure: { message: 'fatal' } }), true);
  assert.equal((await store.getCallbackDelivery(second.id))?.state, 'failed');
  assert.equal(await store.leaseCallbackDelivery(namespace.id, now + 99_999, 30_000), undefined);
});

historyContract('background queue depths count due timers, schedules and batch operations', async ({ store, namespace }) => {
  const now = Date.now();
  const before = await store.getBackgroundQueueDepths(now);
  const key = workflowKey(namespace.id, 'depths');
  await store.startWorkflow(workflowStart(key));
  await store.appendHistory(key, [markerEvent(2), markerEvent(3)], [timer(key, 2, now - 1_000), timer(key, 3, now + 3_600_000)]);
  await store.createBatchOperation({
    namespaceId: namespace.id, jobId: 'depth-job', requestData: new Uint8Array(), executionsData: new Uint8Array(),
    progressData: new Uint8Array(), operationType: 1, state: 1, startTime: 1, closeTime: null, nextActionTime: now - 1,
    reason: '',
  });
  const after = await store.getBackgroundQueueDepths(now);
  assert.equal((after.history_timers ?? 0) - (before.history_timers ?? 0), 1, 'only the due timer counts');
  assert.equal((after.batch_operations ?? 0) - (before.batch_operations ?? 0), 1);
});
