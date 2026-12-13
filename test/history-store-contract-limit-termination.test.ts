/**
 * History store contract: when an append pushes a run past its History count or size limit, the store terminates the
 * run in place of the append. That termination must queue the close-time tasks every other termination carries: the
 * child-close task that reports the close to the run's parent, and a parent-close task for each started child whose
 * parent close policy is not ABANDON. The append's own tasks are dropped; completion callbacks fire as on any close. Runs on SQLite, PostgreSQL and MySQL, and on
 * the Cassandra primary History runtime over the in-memory Cassandra fake.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { WorkflowHistoryLimitExceededError, type WorkflowKey } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import {
  defaultWorkflowHistoryLimits,
  type WorkflowHistoryLimitsProvider,
} from '../src/history/workflow-history-limits.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { temporal } from '../src/temporal-proto.js';
import { createFakeHistoryRuntime } from './support/cassandra-fake.js';
import {
  eventTypes,
  historyContract,
  markerEvent,
  newNamespace,
  signalEvent,
  workflowKey,
  workflowStart,
} from './support/history-contract-fixtures.js';

const BASE = 1_700_000_000_000;
const { ParentClosePolicy } = temporal.api.enums.v1;
/** The parent's START_CHILD_WORKFLOW_EXECUTION_INITIATED event ID for the run under test. */
const PARENT_INITIATED_EVENT_ID = 42;

type LimitStore = Pick<NativeAsyncEventStore,
  'startWorkflow' | 'appendHistory' | 'getWorkflow' | 'getTaskState' | 'listHistory' | 'listCallbackDeliveries'> & {
  setWorkflowHistoryLimitsProvider?(provider: WorkflowHistoryLimitsProvider): unknown;
};

function childInitiatedEvent(eventId: number, workflowId: string, parentClosePolicy?: number): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
    'startChildWorkflowExecutionInitiatedEventAttributes', {
      namespace: 'children',
      workflowId,
      workflowType: { name: 'child-workflow' },
      taskQueue: { name: `${workflowId}-queue` },
      ...(parentClosePolicy === undefined ? {} : { parentClosePolicy }),
    }, BASE);
}

function childStartedEvent(eventId: number, initiatedEventId: number, workflowId: string): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
    'childWorkflowExecutionStartedEventAttributes', {
      namespace: 'children',
      namespaceId: randomUUID(),
      initiatedEventId,
      workflowExecution: { workflowId, runId: randomUUID() },
      workflowType: { name: 'child-workflow' },
    }, BASE);
}

async function pendingTask(store: LimitStore, key: WorkflowKey, scheduledEventId: number,
  kind: 'child-close' | 'parent-close' | 'timer'): Promise<boolean> {
  const state = (await store.getTaskState(key, scheduledEventId, kind))?.state;
  return state === 'queued' || state === 'leased';
}

/**
 * Starts a run that is both a child (of a parent that initiated it at event 42) and a parent of four children, then
 * pushes it past its `limitKind` limit with an append that carries a timer task of its own.
 */
async function assertLimitTerminationQueuesCloseTasks(
  store: LimitStore,
  namespaceId: string,
  limitKind: 'count' | 'size',
): Promise<void> {
  const key = workflowKey(namespaceId, `limited-${limitKind}`);
  await store.startWorkflow(workflowStart(key, {
    startAttributes: {
      parentWorkflowNamespace: 'parents',
      parentWorkflowNamespaceId: randomUUID(),
      parentWorkflowExecution: { workflowId: 'parent', runId: randomUUID() },
      parentInitiatedEventId: PARENT_INITIATED_EVENT_ID,
      completionCallbacks: [{ nexus: { url: 'http://127.0.0.1:1/complete', header: {} } }],
    },
  }));
  await store.appendHistory(key, [
    childInitiatedEvent(2, 'child-default'),
    childInitiatedEvent(3, 'child-abandon', ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON),
    childInitiatedEvent(4, 'child-cancel', ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL),
    childInitiatedEvent(5, 'child-never-started', ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE),
    childStartedEvent(6, 2, 'child-default'),
    childStartedEvent(7, 3, 'child-abandon'),
    childStartedEvent(8, 4, 'child-cancel'),
    markerEvent(9),
  ]);
  const before = await store.getWorkflow(key);
  assert.equal(before?.nextEventId, 10);
  await store.setWorkflowHistoryLimitsProvider?.(() => limitKind === 'count'
    ? { ...defaultWorkflowHistoryLimits, countWarn: 8, countError: 9 }
    : { ...defaultWorkflowHistoryLimits, sizeWarnBytes: 1, sizeErrorBytes: (before?.historySizeBytes ?? 0) + 1 });

  const error = await store.appendHistory(key, [signalEvent(10, 'over-the-limit')], [
    { ...key, kind: 'timer', taskQueue: '', scheduledEventId: 10, availableAt: BASE + 60_000 },
  ]).then(() => undefined, (caught: unknown) => caught);
  assert.ok(error instanceof WorkflowHistoryLimitExceededError, `expected a History limit error, got ${String(error)}`);
  assert.equal(error.limitKind, limitKind);
  const closed = await store.getWorkflow(key);
  assert.equal(closed?.status, 'terminated');
  assert.ok(closed?.closeTime, 'the run has a close time, which visibility and retention read');
  assert.deepEqual(eventTypes(await store.listHistory(key)).slice(-1), [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED]);
  assert.deepEqual((await store.listCallbackDeliveries(key, 'workflow-closed')).map(item => [item.state, item.triggerEventId]),
    [['scheduled', 10]], 'the completion (Nexus) callback is scheduled by the termination event');

  assert.equal(await pendingTask(store, key, PARENT_INITIATED_EVENT_ID, 'child-close'), true,
    'the termination queues the child-close task that reports it to the parent');
  assert.equal(await pendingTask(store, key, 2, 'parent-close'), true,
    'a started child with the default (TERMINATE) policy gets a parent-close task');
  assert.equal(await pendingTask(store, key, 4, 'parent-close'), true,
    'a started child with REQUEST_CANCEL gets a parent-close task');
  assert.equal(await pendingTask(store, key, 3, 'parent-close'), false, 'an ABANDON child gets none');
  assert.equal(await pendingTask(store, key, 5, 'parent-close'), false, 'a child that never started gets none');
  assert.equal(await pendingTask(store, key, 10, 'timer'), false, 'the replaced append\'s own tasks are dropped');
}

for (const limitKind of ['count', 'size'] as const) {
  const name = `a History ${limitKind} limit termination queues the child-close and parent-close tasks of a termination`;
  historyContract(name, ({ store, namespace }) => assertLimitTerminationQueuesCloseTasks(store, namespace.id, limitKind));

  test(`cassandra: ${name}`, async () => {
    const { runtime } = await createFakeHistoryRuntime();
    try {
      const namespace = await runtime.ensureNamespace(newNamespace());
      await assertLimitTerminationQueuesCloseTasks(runtime, namespace.id, limitKind);
    } finally {
      await runtime.close();
    }
  });
}
