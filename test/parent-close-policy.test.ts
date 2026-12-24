import assert from 'node:assert/strict';
import { test } from 'node:test';
import { HistoryShardOwnershipLostError, type NewTask, type WorkflowKey, type WorkflowRecord, type WorkflowStatus } from '../src/domain.js';
import { decodeHistoryEvent, EventType, historyEvent } from '../src/history/events.js';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';

const parentKey: WorkflowKey = {
  namespaceId: 'parent-namespace',
  workflowId: 'parent-workflow',
  runId: 'parent-run',
};

const childKey: WorkflowKey = {
  namespaceId: 'child-namespace',
  workflowId: 'child-workflow',
  runId: 'child-run',
};

function openChild(): WorkflowRecord {
  return {
    ...childKey,
    workflowType: 'child-type',
    taskQueue: 'child-queue',
    stickyTaskQueue: '',
    stickyScheduleToStartTimeoutMs: 0,
    status: 'running',
    nextEventId: 2,
    startTime: 1,
    closeTime: null,
  };
}

function childStartEvent(): Uint8Array {
  return historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
    'workflowExecutionStartedEventAttributes', {
      parentWorkflowExecution: { workflowId: parentKey.workflowId, runId: parentKey.runId },
      parentWorkflowNamespaceId: parentKey.namespaceId,
      parentInitiatedEventId: 7,
    });
}

function applyParentClosePolicy(service: TemporalWorkflowService) {
  return (service as unknown as {
    applyChildParentClosePolicy(taskToken: string, child: WorkflowRecord, policy: number): Promise<void>;
  }).applyChildParentClosePolicy;
}

test('parent close terminates a cross-namespace child and completes the parent task', async () => {
  const child = openChild();
  const history = [childStartEvent()];
  const appended: Array<{
    key: WorkflowKey;
    expectedNextEventId: number;
    events: Uint8Array[];
    tasks: NewTask[];
    status?: WorkflowStatus;
  }> = [];
  const completedTokens: string[] = [];
  const store = {
    async getWorkflow(key: WorkflowKey) {
      return key.namespaceId === childKey.namespaceId && key.workflowId === childKey.workflowId
        ? child : undefined;
    },
    async getNamespaceById() {
      return undefined;
    },
    async listHistory() {
      return history;
    },
    async listBufferedWorkflowEvents() {
      return [];
    },
    async appendSignalHistory(
      key: WorkflowKey,
      expectedNextEventId: number,
      events: Uint8Array[],
      tasks: NewTask[] = [],
      status?: WorkflowStatus,
    ) {
      appended.push({ key, expectedNextEventId, events, tasks,
        ...(status === undefined ? {} : { status }) });
      return 'appended' as const;
    },
    async completeTask(taskToken: string) {
      completedTokens.push(taskToken);
    },
    async completeTaskAndAppendHistory() {
      throw new Error('A parent-owned task cannot be completed against the child key');
    },
  } as unknown as NativeAsyncEventStore;
  const service = new TemporalWorkflowService(store);

  await applyParentClosePolicy(service).call(service, 'parent-task-token', child, 1);

  assert.equal(appended.length, 1);
  assert.deepEqual(appended[0]?.key, childKey);
  assert.equal(appended[0]?.expectedNextEventId, child.nextEventId);
  assert.equal(decodeHistoryEvent(appended[0]!.events[0]!).eventType,
    EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED);
  assert.equal(appended[0]?.status, 'terminated');
  assert.ok(appended[0]?.tasks.some(task => task.kind === 'child-close'));
  assert.deepEqual(completedTokens, ['parent-task-token']);
});

test('parent close cancellation retries after a concurrent child update', async () => {
  const child = openChild();
  const history = [childStartEvent()];
  const appendedEvents: Uint8Array[][] = [];
  const completedTokens: string[] = [];
  const store = {
    async getWorkflow(key: WorkflowKey) {
      return key.namespaceId === childKey.namespaceId && key.workflowId === childKey.workflowId
        ? child : undefined;
    },
    async getNamespaceById() {
      return undefined;
    },
    async listHistory() {
      return history;
    },
    async listBufferedWorkflowEvents() {
      return [];
    },
    async appendSignalHistory(_key: WorkflowKey, _expectedNextEventId: number, events: Uint8Array[]) {
      appendedEvents.push(events);
      child.status = 'terminated';
      return 'retry' as const;
    },
    async completeTask(taskToken: string) {
      completedTokens.push(taskToken);
    },
  } as unknown as NativeAsyncEventStore;
  const service = new TemporalWorkflowService(store);

  await applyParentClosePolicy(service).call(service, 'parent-task-token', child, 3);

  assert.equal(appendedEvents.length, 1);
  assert.equal(decodeHistoryEvent(appendedEvents[0]![0]!).eventType,
    EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED);
  assert.deepEqual(completedTokens, ['parent-task-token']);
});

for (const policy of [1, 3]) {
  test(`parent close routes policy ${policy} to the child shard owner`, async () => {
    const child = openChild();
    const completed: string[] = [];
    const store = {
      async getWorkflow() { return child; },
      async getNamespaceById() { return { name: 'child-namespace' }; },
      async listHistory() { return [childStartEvent()]; },
      async listBufferedWorkflowEvents() { return []; },
      async appendSignalHistory() { throw new HistoryShardOwnershipLostError(2); },
      async completeTask(token: string) { completed.push(token); },
    } as unknown as NativeAsyncEventStore;
    const service = new TemporalWorkflowService(store);
    const calls: unknown[][] = [];
    const routing = service as unknown as {
      terminateWorkflowFromProcessor(request: unknown): Promise<void>;
      externalWorkflowFromProcessor(method: string, request: unknown, context: unknown): Promise<void>;
    };
    routing.terminateWorkflowFromProcessor = async (...args) => { calls.push(args); };
    routing.externalWorkflowFromProcessor = async (...args) => { calls.push(args); };

    await applyParentClosePolicy(service).call(service, 'parent-task-token', child, policy);

    assert.equal(calls.length, 1);
    if (policy === 1) {
      assert.deepEqual(calls[0], [{
        namespace: 'child-namespace',
        workflowExecution: { workflowId: child.workflowId, runId: child.runId },
        identity: 'parent-close',
        reason: 'Parent workflow closed',
      }]);
    } else {
      assert.equal(calls[0]?.[0], 'requestCancelWorkflowExecution');
      assert.deepEqual(calls[0]?.[2], {
        externalWorkflowExecution: { workflowId: parentKey.workflowId, runId: parentKey.runId },
      });
    }
    assert.deepEqual(completed, ['parent-task-token']);
  });
}

test('compare-and-append can commit a terminal status with history', () => {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  try {
    store.ensureNamespace({
      id: childKey.namespaceId,
      name: 'child-namespace',
      description: '',
      ownerEmail: '',
      retentionSeconds: 86_400,
      createdAt: 1,
    });
    const start = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      'workflowExecutionStartedEventAttributes', {});
    const scheduled = historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
      'workflowTaskScheduledEventAttributes', { taskQueue: { name: 'child-queue' } });
    assert.equal(store.startWorkflow({
      ...childKey,
      requestId: 'start-child',
      workflowType: 'child-type',
      taskQueue: 'child-queue',
      startedAt: 1,
      events: [start, scheduled],
      taskScheduledEventId: 2,
    }), true);

    assert.equal(store.appendSignalHistory(childKey, 3, [historyEvent(3,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
      'workflowExecutionTerminatedEventAttributes', { reason: 'parent closed' })], [], 'terminated'), 'appended');
    assert.equal(store.getWorkflow(childKey)?.status, 'terminated');
  } finally {
    store.close();
  }
});
