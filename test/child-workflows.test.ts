import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowHistoryConflictError } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { interposeOnce, startInProcessService } from './support/in-process-service.js';
import {
  command,
  decodePayloads,
  enums,
  eventNames,
  jsonPayloads,
  registerNamespace,
  seconds,
  withDriver,
  type RpcResponse,
  WorkflowDriver,
} from './support/workflow-driver.js';

const { ParentClosePolicy, RetryState, StartChildWorkflowExecutionFailedCause, WorkflowExecutionStatus } = enums;
const CancelExternalFailedCause = enums.CancelExternalWorkflowExecutionFailedCause;
const NAMESPACE = 'children';

/**
 * Runs background passes (child starts, child/parent close notifications, timeouts, external
 * cancels) until a pass finds nothing due.
 */
async function drain(driver: WorkflowDriver): Promise<void> {
  for (let pass = 0; pass < 10; pass++) {
    if (await driver.harness.service.processDueTimers() === 0) return;
  }
  assert.fail('background work kept producing due tasks');
}

/** The event with `eventId`, asserting that it has the expected type. */
function eventAt(events: readonly RpcResponse[], eventId: number, expectedName: string): RpcResponse {
  const event = events.find(candidate => Number(candidate.eventId) === eventId);
  assert.ok(event, `event ${eventId} exists`);
  assert.equal(eventNames([event])[0], expectedName, `event ${eventId} type`);
  return event;
}

function execution(value: RpcResponse | null | undefined): { workflowId: string; runId: string } {
  return { workflowId: String(value?.workflowId ?? ''), runId: String(value?.runId ?? '') };
}

async function namespaceId(driver: WorkflowDriver): Promise<string> {
  const described = await driver.harness.rpc('describeNamespace', { namespace: NAMESPACE });
  return String(described.namespaceInfo.id);
}

/**
 * Starts `parentId`, completes its first workflow task with a start-child command for `childId`,
 * and runs the transfer pass that starts the child. Parent history afterwards:
 * 1 STARTED, 2 WFT_SCHEDULED, 3 WFT_STARTED, 4 WFT_COMPLETED, 5 START_CHILD_INITIATED,
 * 6 CHILD_STARTED, 7 WFT_SCHEDULED.
 */
async function startParentWithChild(
  driver: WorkflowDriver,
  parentId: string,
  childId: string,
  childAttributes: Record<string, unknown> = {},
): Promise<{ parentRunId: string; childRunId: string }> {
  const { runId: parentRunId } = await driver.startAndComplete(parentId, [command.startChild(childId, childAttributes)]);
  await drain(driver);
  const started = eventAt(await driver.history(parentId, parentRunId), 6, 'CHILD_WORKFLOW_EXECUTION_STARTED');
  const childRunId = String(started.childWorkflowExecutionStartedEventAttributes.workflowExecution.runId);
  assert.ok(childRunId, 'the child was started with a run ID');
  return { parentRunId, childRunId };
}

/** Takes the parent's pending workflow task (event 7) and completes it without commands. */
async function settleParentTask(driver: WorkflowDriver, parentId: string): Promise<void> {
  const task = await driver.pollWorkflowTask(`${parentId}-queue`);
  await driver.completeWorkflowTask(task, []);
}

test('a start-child command records INITIATED; the transfer pass starts the child and schedules a parent task', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId: parentRunId } = await driver.startAndComplete('parent', [command.startChild('child', {
      input: jsonPayloads({ order: 7 }),
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON,
    })]);

    const beforeTransfer = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(beforeTransfer), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_COMPLETED',
      'START_CHILD_WORKFLOW_EXECUTION_INITIATED',
    ]);
    const initiated = eventAt(beforeTransfer, 5, 'START_CHILD_WORKFLOW_EXECUTION_INITIATED')
      .startChildWorkflowExecutionInitiatedEventAttributes;
    assert.equal(initiated.namespace, NAMESPACE);
    assert.equal(initiated.namespaceId, await namespaceId(driver));
    assert.equal(initiated.workflowId, 'child');
    assert.equal(initiated.workflowType.name, 'child-workflow');
    assert.equal(initiated.taskQueue.name, 'child-queue');
    assert.deepEqual(decodePayloads(initiated.input), [{ order: 7 }]);
    assert.equal(initiated.parentClosePolicy, ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON);
    assert.equal(Number(initiated.workflowTaskCompletedEventId), 4);
    // Nothing for the parent to do until the child is started.
    assert.equal(await driver.pollWorkflowTaskOrNone('parent-queue'), undefined);

    await drain(driver);

    const afterTransfer = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(afterTransfer).slice(5), ['CHILD_WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    const started = eventAt(afterTransfer, 6, 'CHILD_WORKFLOW_EXECUTION_STARTED').childWorkflowExecutionStartedEventAttributes;
    assert.equal(Number(started.initiatedEventId), 5);
    assert.equal(started.namespace, NAMESPACE);
    assert.equal(started.workflowType.name, 'child-workflow');
    const child = await driver.describe('child');
    assert.deepEqual(execution(started.workflowExecution), {
      workflowId: 'child', runId: String(child.workflowExecutionInfo.execution.runId),
    });
    assert.equal(child.workflowExecutionInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);

    // The new parent task (scheduled as event 7, started as event 8) delivers the child-started event.
    const parentTask = await driver.pollWorkflowTask('parent-queue');
    assert.equal(Number(parentTask.startedEventId), 8);
    assert.ok(eventNames(parentTask.history.events).includes('CHILD_WORKFLOW_EXECUTION_STARTED'));
  });
});

test('child initiation records a normal queue and resolves the unspecified close policy', async () => {
  await withDriver(NAMESPACE, async driver => {
    const policies = [
      undefined,
      ParentClosePolicy.PARENT_CLOSE_POLICY_UNSPECIFIED,
      ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON,
      ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
    ];
    for (const [index, policy] of policies.entries()) {
      const parent = `policy-parent-${index}`;
      const { runId } = await driver.startAndComplete(parent, [command.startChild(`child-${index}`, {
        taskQueue: { name: 'children', kind: 0 },
        ...(policy === undefined ? {} : { parentClosePolicy: policy }),
      })]);
      const event = eventAt(await driver.history(parent, runId), 5, 'START_CHILD_WORKFLOW_EXECUTION_INITIATED');
      const attrs = event.startChildWorkflowExecutionInitiatedEventAttributes;
      assert.equal(attrs.taskQueue.kind, enums.TaskQueueKind.TASK_QUEUE_KIND_NORMAL);
      assert.equal(attrs.parentClosePolicy, policy || ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE);
    }
  });
});

test('child initiation preserves an explicitly named sticky queue', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await driver.startAndComplete('sticky-parent', [command.startChild('sticky-child', {
      taskQueue: { name: 'worker-sticky', kind: enums.TaskQueueKind.TASK_QUEUE_KIND_STICKY, normalName: 'children' },
    })]);
    const event = eventAt(await driver.history('sticky-parent', runId), 5, 'START_CHILD_WORKFLOW_EXECUTION_INITIATED');
    const queue = event.startChildWorkflowExecutionInitiatedEventAttributes.taskQueue;
    assert.equal(queue.name, 'worker-sticky');
    assert.equal(queue.kind, enums.TaskQueueKind.TASK_QUEUE_KIND_STICKY);
    assert.equal(queue.normalName, 'children');
  });
});

test('the child run starts with its parent links, its own task queue, type, input and timeouts', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child', {
      workflowType: { name: 'shipping' },
      taskQueue: { name: 'shipping-queue' },
      input: jsonPayloads('box', 3),
      workflowRunTimeout: seconds(120),
    });

    const childHistory = await driver.history('child', childRunId);
    assert.deepEqual(eventNames(childHistory), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    const attributes = childHistory[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(attributes.parentWorkflowNamespace, NAMESPACE);
    assert.equal(attributes.parentWorkflowNamespaceId, await namespaceId(driver));
    assert.deepEqual(execution(attributes.parentWorkflowExecution), { workflowId: 'parent', runId: parentRunId });
    assert.equal(Number(attributes.parentInitiatedEventId), 5);
    assert.equal(attributes.workflowType.name, 'shipping');
    assert.equal(attributes.taskQueue.name, 'shipping-queue');
    assert.deepEqual(decodePayloads(attributes.input), ['box', 3]);
    assert.equal(Number(attributes.workflowRunTimeout.seconds), 120);
    assert.equal(attributes.firstExecutionRunId, childRunId);
    assert.equal(attributes.originalExecutionRunId, childRunId);

    // The child's first workflow task is delivered on its own task queue.
    const childTask = await driver.pollWorkflowTask('shipping-queue');
    assert.deepEqual(execution(childTask.workflowExecution), { workflowId: 'child', runId: childRunId });
    assert.equal(childTask.workflowType.name, 'shipping');
  });
});

test('a child started without a task queue inherits the parent task queue', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { childRunId } = await startParentWithChild(driver, 'parent', 'child', { taskQueue: undefined });
    const initiated = eventAt(await driver.history('parent'), 5, 'START_CHILD_WORKFLOW_EXECUTION_INITIATED')
      .startChildWorkflowExecutionInitiatedEventAttributes;
    assert.equal(initiated.taskQueue.name, 'parent-queue');
    const started = (await driver.history('child', childRunId))[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(started.taskQueue.name, 'parent-queue');
    assert.equal((await driver.describe('child', childRunId)).executionConfig.taskQueue.name, 'parent-queue');
  });
});

test('child completion records CHILD_WORKFLOW_EXECUTION_COMPLETED with the result and schedules a parent task', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child');
    await settleParentTask(driver, 'parent'); // 8 WFT_STARTED, 9 WFT_COMPLETED

    const childTask = await driver.pollWorkflowTask('child-queue');
    await driver.completeWorkflowTask(childTask, [command.completeWorkflow({ shipped: true })]);
    await drain(driver);

    const history = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(history).slice(7), [
      'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_COMPLETED',
      'CHILD_WORKFLOW_EXECUTION_COMPLETED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const completed = eventAt(history, 10, 'CHILD_WORKFLOW_EXECUTION_COMPLETED').childWorkflowExecutionCompletedEventAttributes;
    assert.deepEqual(decodePayloads(completed.result), [{ shipped: true }]);
    assert.equal(Number(completed.initiatedEventId), 5);
    assert.equal(Number(completed.startedEventId), 6);
    assert.equal(completed.namespace, NAMESPACE);
    assert.deepEqual(execution(completed.workflowExecution), { workflowId: 'child', runId: childRunId });
    assert.equal(completed.workflowType.name, 'child-workflow');

    const parentTask = await driver.pollWorkflowTask('parent-queue');
    assert.equal(Number(parentTask.startedEventId), 12);
  });
});

for (const outcome of ['COMPLETED', 'FAILED', 'CANCELED', 'TERMINATED', 'TIMED_OUT'] as const) {
  test(`retrying a child-close task delivers one buffered ${outcome} event to the parent`, async t => {
    let closing = false;
    let interrupted = false;
    // The parent accepted the result, but the processor lost the acknowledgment of its child-close task.
    const harness = await startInProcessService(interposeOnce('completeTask', () => closing, async () => {
      interrupted = true;
      throw new WorkflowHistoryConflictError(1, 2);
    }));
    try {
      await registerNamespace(harness, NAMESPACE);
      const driver = new WorkflowDriver(harness, NAMESPACE);
      const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child',
        outcome === 'TIMED_OUT' ? { workflowRunTimeout: seconds(5) } : {});
      const parentTask = await driver.pollWorkflowTask('parent-queue');
      if (outcome === 'TERMINATED') {
        await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'child' } });
      } else if (outcome === 'TIMED_OUT') {
        const afterDeadline = Date.now() + 6_000;
        t.mock.method(Date, 'now', () => afterDeadline);
      } else {
        const close = outcome === 'COMPLETED' ? command.completeWorkflow('result')
          : outcome === 'FAILED' ? command.failWorkflow('failure') : command.cancelWorkflow();
        await driver.completeWorkflowTask(await driver.pollWorkflowTask('child-queue'), [close]);
      }
      closing = true;
      await drain(driver);
      t.mock.restoreAll();
      assert.ok(interrupted);
      const childKey = { namespaceId: await namespaceId(driver), workflowId: 'child', runId: childRunId };
      assert.equal(harness.store.getTaskState(childKey, 5, 'child-close')?.state, 'completed');
      assert.equal((await driver.historyNames('parent', parentRunId)).at(-1), 'WORKFLOW_TASK_STARTED');
      await driver.completeWorkflowTask(parentTask);
      assert.deepEqual((await driver.historyNames('parent', parentRunId)).slice(8), [
        'WORKFLOW_TASK_COMPLETED', `CHILD_WORKFLOW_EXECUTION_${outcome}`, 'WORKFLOW_TASK_SCHEDULED',
      ]);
    } finally {
      await harness.close();
    }
  });
}

test('competing deliveries of the same child result cannot both append to the buffer', async () => {
  let competingWrite: string | undefined;
  const harness = await startInProcessService(store => new Proxy(store, {
    get(target, property, receiver) {
      if (property !== 'appendSignalHistory') return Reflect.get(target, property, receiver);
      return async (...args: Parameters<typeof store.appendSignalHistory>) => {
        // Two processors have both read the empty buffer. A buffered write leaves nextEventId unchanged.
        if (args[0].workflowId === 'parent' && !competingWrite) competingWrite = await target.appendSignalHistory(...args);
        return target.appendSignalHistory(...args);
      };
    },
  }));
  try {
    await registerNamespace(harness, NAMESPACE);
    const driver = new WorkflowDriver(harness, NAMESPACE);
    await startParentWithChild(driver, 'parent', 'child');
    const task = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('child-queue'), [command.completeWorkflow('one')]);
    await drain(driver);
    assert.equal(competingWrite, 'appended');
    await driver.completeWorkflowTask(task);
    const next = await driver.pollWorkflowTask('parent-queue');
    assert.deepEqual(next.history.events.flatMap((event: RpcResponse) => event.childWorkflowExecutionCompletedEventAttributes
      ? decodePayloads(event.childWorkflowExecutionCompletedEventAttributes.result) : []), ['one']);
  } finally {
    await harness.close();
  }
});

test('a previously buffered child result without a request key suppresses only its own retry', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await driver.startAndComplete('parent', [command.startChild('first'), command.startChild('second')]);
    await drain(driver);
    const task = await driver.pollWorkflowTask('parent-queue');
    const key = { namespaceId: await namespaceId(driver), workflowId: 'parent', runId };
    const started = (await driver.history('parent')).find(event =>
      event.childWorkflowExecutionStartedEventAttributes?.workflowExecution.workflowId === 'first')!;
    for (const id of ['first', 'second']) {
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(`${id}-queue`), [command.completeWorkflow(id)]);
    }
    const nextId = driver.harness.store.getWorkflow(key)!.nextEventId;
    const original = historyEvent(nextId, EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
      'childWorkflowExecutionCompletedEventAttributes', {
        ...started.childWorkflowExecutionStartedEventAttributes, startedEventId: started.eventId, result: jsonPayloads('first'),
      });
    assert.equal(driver.harness.store.appendSignalHistory(key, nextId, [original]), 'appended');
    await drain(driver);
    await driver.completeWorkflowTask(task);
    const results = (await driver.history('parent')).flatMap(event => event.childWorkflowExecutionCompletedEventAttributes
      ? decodePayloads(event.childWorkflowExecutionCompletedEventAttributes.result) : []);
    assert.deepEqual(results, ['first', 'second']);
  });
});

test('child failure records CHILD_WORKFLOW_EXECUTION_FAILED with the failure and retry state', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child');
    await settleParentTask(driver, 'parent');

    const childTask = await driver.pollWorkflowTask('child-queue');
    await driver.completeWorkflowTask(childTask, [command.failWorkflow('out of stock')]);
    await drain(driver);

    const history = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(history).slice(9), ['CHILD_WORKFLOW_EXECUTION_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
    const failed = eventAt(history, 10, 'CHILD_WORKFLOW_EXECUTION_FAILED').childWorkflowExecutionFailedEventAttributes;
    assert.equal(failed.failure.message, 'out of stock');
    assert.equal(failed.failure.applicationFailureInfo.type, 'TestFailure');
    assert.equal(failed.retryState, RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET);
    assert.equal(Number(failed.initiatedEventId), 5);
    assert.equal(Number(failed.startedEventId), 6);
    assert.deepEqual(execution(failed.workflowExecution), { workflowId: 'child', runId: childRunId });
  });
});

test('terminating the child records CHILD_WORKFLOW_EXECUTION_TERMINATED in the parent', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child');
    await settleParentTask(driver, 'parent');

    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'child', runId: childRunId }, reason: 'operator', identity: 'admin',
    });
    await drain(driver);

    const history = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(history).slice(9), ['CHILD_WORKFLOW_EXECUTION_TERMINATED', 'WORKFLOW_TASK_SCHEDULED']);
    const terminated = eventAt(history, 10, 'CHILD_WORKFLOW_EXECUTION_TERMINATED')
      .childWorkflowExecutionTerminatedEventAttributes;
    assert.equal(Number(terminated.initiatedEventId), 5);
    assert.equal(Number(terminated.startedEventId), 6);
    assert.deepEqual(execution(terminated.workflowExecution), { workflowId: 'child', runId: childRunId });
    assert.equal(terminated.workflowType.name, 'child-workflow');
  });
});

test('a child run timeout records CHILD_WORKFLOW_EXECUTION_TIMED_OUT in the parent', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child', {
      workflowRunTimeout: seconds(1),
    });
    await settleParentTask(driver, 'parent');

    await new Promise(resolve => setTimeout(resolve, 1_100));
    await drain(driver);

    assert.deepEqual((await driver.historyNames('child', childRunId)).at(-1), 'WORKFLOW_EXECUTION_TIMED_OUT');
    const history = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(history).slice(9), ['CHILD_WORKFLOW_EXECUTION_TIMED_OUT', 'WORKFLOW_TASK_SCHEDULED']);
    const timedOut = eventAt(history, 10, 'CHILD_WORKFLOW_EXECUTION_TIMED_OUT').childWorkflowExecutionTimedOutEventAttributes;
    assert.equal(Number(timedOut.initiatedEventId), 5);
    assert.equal(Number(timedOut.startedEventId), 6);
    assert.equal(timedOut.retryState, RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET);
    assert.deepEqual(execution(timedOut.workflowExecution), { workflowId: 'child', runId: childRunId });
  });
});

test('starting a child whose workflow ID is already running records START_CHILD_WORKFLOW_EXECUTION_FAILED', async () => {
  await withDriver(NAMESPACE, async driver => {
    const busyRunId = await driver.start('busy');
    const { runId: parentRunId } = await driver.startAndComplete('parent', [command.startChild('busy')]);
    await drain(driver);

    const history = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(history).slice(4), [
      'START_CHILD_WORKFLOW_EXECUTION_INITIATED',
      'START_CHILD_WORKFLOW_EXECUTION_FAILED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const failed = eventAt(history, 6, 'START_CHILD_WORKFLOW_EXECUTION_FAILED').startChildWorkflowExecutionFailedEventAttributes;
    assert.equal(failed.cause,
      StartChildWorkflowExecutionFailedCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS);
    assert.equal(Number(failed.initiatedEventId), 5);
    assert.equal(Number(failed.workflowTaskCompletedEventId), 4);
    assert.equal(failed.workflowId, 'busy');
    assert.equal(failed.workflowType.name, 'child-workflow');
    assert.equal(failed.namespace, NAMESPACE);

    // The running workflow is untouched and the parent has no pending children.
    const busy = await driver.describe('busy');
    assert.equal(busy.workflowExecutionInfo.execution.runId, busyRunId);
    assert.deepEqual(await driver.historyNames('busy'), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.deepEqual((await driver.describe('parent')).pendingChildren, []);
  });
});

test('describe of the parent lists the pending child from initiation until the child closes', async () => {
  await withDriver(NAMESPACE, async driver => {
    const pendingChildren = async (runId: string) =>
      ((await driver.describe('parent', runId)).pendingChildren as RpcResponse[]).map(pending => ({
        workflowId: pending.workflowId,
        runId: pending.runId,
        workflowTypeName: pending.workflowTypeName,
        initiatedId: Number(pending.initiatedId),
        parentClosePolicy: pending.parentClosePolicy,
      }));
    const { runId: parentRunId } = await driver.startAndComplete('parent', [command.startChild('child', {
      workflowType: { name: 'billing' },
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
    })]);
    const expected = {
      workflowId: 'child',
      workflowTypeName: 'billing',
      initiatedId: 5,
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
    };
    // Initiated but not yet started: no run ID yet.
    assert.deepEqual(await pendingChildren(parentRunId), [{ ...expected, runId: '' }]);

    await drain(driver);
    const childRunId = String((await driver.describe('child')).workflowExecutionInfo.execution.runId);
    assert.deepEqual(await pendingChildren(parentRunId), [{ ...expected, runId: childRunId }]);

    const childTask = await driver.pollWorkflowTask('child-queue');
    await driver.completeWorkflowTask(childTask, [command.completeWorkflow()]);
    await drain(driver);
    assert.deepEqual((await driver.describe('parent', parentRunId)).pendingChildren, []);
  });
});

test('describe of a child reports its parent and root executions', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child');
    const parent = { workflowId: 'parent', runId: parentRunId };

    const child = await driver.describe('child', childRunId);
    assert.deepEqual(execution(child.workflowExecutionInfo.parentExecution), parent);
    assert.equal(child.workflowExecutionInfo.parentNamespaceId, await namespaceId(driver));
    assert.deepEqual(execution(child.workflowExecutionInfo.rootExecution), parent);
    // A top-level workflow has no parent and is its own root.
    const top = await driver.describe('parent', parentRunId);
    assert.equal(top.workflowExecutionInfo.parentExecution, null);
    assert.deepEqual(execution(top.workflowExecutionInfo.rootExecution), parent);
    // The child's start event names the root workflow too.
    const started = (await driver.history('child', childRunId))[0]!.workflowExecutionStartedEventAttributes;
    assert.deepEqual(execution(started.rootWorkflowExecution), parent);
  });
});

test('a child-only cancel request from the parent cancels the child and records each side', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child');
    const parentTask = await driver.pollWorkflowTask('parent-queue'); // 8 WFT_STARTED
    await driver.completeWorkflowTask(parentTask, [command.cancelExternal('child', {
      runId: childRunId, childWorkflowOnly: true, reason: 'order withdrawn',
    })]); // 9 WFT_COMPLETED, 10 REQUEST_CANCEL_EXTERNAL_INITIATED
    await drain(driver);

    const parentHistory = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(parentHistory).slice(9), [
      'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED',
      'EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const initiated = eventAt(parentHistory, 10, 'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED')
      .requestCancelExternalWorkflowExecutionInitiatedEventAttributes;
    assert.equal(initiated.childWorkflowOnly, true);
    assert.equal(Number(initiated.workflowTaskCompletedEventId), 9);
    assert.deepEqual(execution(initiated.workflowExecution), { workflowId: 'child', runId: childRunId });
    const requested = eventAt(parentHistory, 11, 'EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED')
      .externalWorkflowExecutionCancelRequestedEventAttributes;
    assert.equal(Number(requested.initiatedEventId), 10);
    assert.deepEqual(execution(requested.workflowExecution), { workflowId: 'child', runId: childRunId });

    assert.deepEqual(await driver.historyNames('child', childRunId), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_EXECUTION_CANCEL_REQUESTED',
    ]);

    // The child honors the request; the parent learns that its child was canceled.
    await settleParentTask(driver, 'parent'); // 12 WFT_SCHEDULED, 13 STARTED, 14 COMPLETED
    const childTask = await driver.pollWorkflowTask('child-queue');
    await driver.completeWorkflowTask(childTask, [command.cancelWorkflow()]);
    await drain(driver);
    assert.equal((await driver.describe('child', childRunId)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED);
    const finalHistory = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(finalHistory).slice(14), ['CHILD_WORKFLOW_EXECUTION_CANCELED', 'WORKFLOW_TASK_SCHEDULED']);
    const canceled = eventAt(finalHistory, 15, 'CHILD_WORKFLOW_EXECUTION_CANCELED').childWorkflowExecutionCanceledEventAttributes;
    assert.equal(Number(canceled.initiatedEventId), 5);
    assert.equal(Number(canceled.startedEventId), 6);
    assert.deepEqual(execution(canceled.workflowExecution), { workflowId: 'child', runId: childRunId });
  });
});

test('the child cancel-requested event names the requesting parent and its initiated event', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child');
    const parentTask = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(parentTask, [command.cancelExternal('child', {
      runId: childRunId, childWorkflowOnly: true, reason: 'order withdrawn',
    })]);
    await drain(driver);

    const childHistory = await driver.history('child', childRunId);
    const cancelRequested = eventAt(childHistory, 3, 'WORKFLOW_EXECUTION_CANCEL_REQUESTED')
      .workflowExecutionCancelRequestedEventAttributes;
    assert.equal(Number(cancelRequested.externalInitiatedEventId), 10);
    assert.deepEqual(execution(cancelRequested.externalWorkflowExecution), { workflowId: 'parent', runId: parentRunId });
    assert.equal(cancelRequested.cause, 'order withdrawn');
  });
});

test('a cancel-external command without a namespace targets, and records the ID of, the parent namespace', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { childRunId } = await startParentWithChild(driver, 'parent', 'child');
    const parentTask = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(parentTask, [command.cancelExternal('child', { runId: childRunId })]);
    const initiated = eventAt(await driver.history('parent'), 10, 'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED')
      .requestCancelExternalWorkflowExecutionInitiatedEventAttributes;
    assert.equal(initiated.namespaceId, await namespaceId(driver));
  });
});

test('a child-only cancel of a workflow that is not a child fails with EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND', async () => {
  await withDriver(NAMESPACE, async driver => {
    const strangerRunId = await driver.start('stranger');
    const { runId: parentRunId } = await driver.startAndComplete('parent', [
      command.cancelExternal('stranger', { runId: strangerRunId, childWorkflowOnly: true }),
    ]);
    await drain(driver);

    const history = await driver.history('parent', parentRunId);
    assert.deepEqual(eventNames(history).slice(4), [
      'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED',
      'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const failed = eventAt(history, 6, 'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED')
      .requestCancelExternalWorkflowExecutionFailedEventAttributes;
    assert.equal(failed.cause, CancelExternalFailedCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND);
    assert.equal(Number(failed.initiatedEventId), 5);
    assert.equal(Number(failed.workflowTaskCompletedEventId), 4);
    assert.deepEqual(execution(failed.workflowExecution), { workflowId: 'stranger', runId: strangerRunId });
    // The unrelated workflow is not canceled.
    assert.deepEqual(await driver.historyNames('stranger'), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

test('describe reflects buffered child starts, start failures and results without advancing parent history', async () => {
  await withDriver(NAMESPACE, async driver => {
    await driver.start('busy');
    await driver.startAndComplete('parent', [command.startChild('child'), command.startChild('busy')]);
    await driver.rpc('signalWorkflowExecution', { workflowExecution: { workflowId: 'parent' }, signalName: 'wake' });
    const held = await driver.pollWorkflowTask('parent-queue');
    await drain(driver);
    const childRunId = (await driver.describe('child')).workflowExecutionInfo.execution.runId;
    const pending = (await driver.describe('parent')).pendingChildren as RpcResponse[];
    assert.deepEqual(pending.map(child => child.runId), [childRunId]);
    assert.equal((await driver.historyNames('parent')).at(-1), 'WORKFLOW_TASK_STARTED');
    await driver.completeWorkflowTask(held);
    const next = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('child-queue'), [command.completeWorkflow()]);
    await drain(driver);
    assert.deepEqual((await driver.describe('parent')).pendingChildren, []);
    assert.equal((await driver.historyNames('parent')).at(-1), 'WORKFLOW_TASK_STARTED');
    await driver.completeWorkflowTask(next);
  });
});

for (const close of ['termination', 'replacement', 'timeout', 'ancestor termination'] as const) {
  test(`parent close policies apply to child starts buffered at ${close}`, async t => {
    await withDriver(NAMESPACE, async driver => {
      if (close === 'ancestor termination') {
        await driver.startAndComplete('ancestor', [command.startChild('parent')]);
        await drain(driver);
      } else {
        await driver.start('parent', close === 'timeout' ? { workflowRunTimeout: seconds(5) } : {});
      }
      await driver.completeWorkflowTask(await driver.pollWorkflowTask('parent-queue'), [
        command.startChild('terminate'),
        command.startChild('cancel', { parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL }),
        command.startChild('abandon', { parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON }),
      ]);
      // Start the next parent task before the child-start processor can report the starts.
      await driver.rpc('signalWorkflowExecution', { workflowExecution: { workflowId: 'parent' }, signalName: 'wake' });
      const held = await driver.pollWorkflowTask('parent-queue');
      await drain(driver);
      assert.equal((await driver.historyNames('parent')).at(-1), 'WORKFLOW_TASK_STARTED');
      if (close === 'timeout') {
        const afterDeadline = Date.now() + 6_000;
        t.mock.method(Date, 'now', () => afterDeadline);
      } else if (close === 'replacement') {
        await driver.start('parent', {
          workflowIdConflictPolicy: enums.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
        });
      } else {
        const workflowId = close === 'ancestor termination' ? 'ancestor' : 'parent';
        await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId } });
      }
      await drain(driver);
      t.mock.restoreAll();
      const events = await driver.historyNames('parent', held.workflowExecution.runId);
      assert.equal(events.filter(name => name === 'CHILD_WORKFLOW_EXECUTION_STARTED').length, 3);
      assert.equal(events.at(-1), close === 'timeout' ? 'WORKFLOW_EXECUTION_TIMED_OUT' : 'WORKFLOW_EXECUTION_TERMINATED');
      assert.equal((await driver.historyNames('terminate')).at(-1), 'WORKFLOW_EXECUTION_TERMINATED');
      assert.equal((await driver.historyNames('cancel')).filter(name => name === 'WORKFLOW_EXECUTION_CANCEL_REQUESTED').length, 1);
      assert.deepEqual(await driver.historyNames('abandon'), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    });
  });
}

test('parent close policy TERMINATE terminates the running child when the parent completes', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child', {
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE,
    });
    const parentTask = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(parentTask, [command.completeWorkflow('done')]);
    // The child is still running until the parent-close transfer work runs.
    assert.equal((await driver.describe('child', childRunId)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    await drain(driver);

    const child = await driver.describe('child', childRunId);
    assert.equal(child.workflowExecutionInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.deepEqual(await driver.historyNames('child', childRunId), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_EXECUTION_TERMINATED',
    ]);
    // The closed parent records nothing about the child's termination.
    assert.equal((await driver.historyNames('parent', parentRunId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

test('parent close policy TERMINATE also applies when the parent is terminated', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child', {
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE,
    });
    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'parent', runId: parentRunId }, reason: 'shutdown',
    });
    await drain(driver);

    assert.equal((await driver.describe('child', childRunId)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.equal((await driver.historyNames('child', childRunId)).at(-1), 'WORKFLOW_EXECUTION_TERMINATED');
    assert.equal((await driver.historyNames('parent', parentRunId)).at(-1), 'WORKFLOW_EXECUTION_TERMINATED');
  });
});

test('parent close policy REQUEST_CANCEL requests cancellation of the child when the parent completes', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child', {
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
    });
    const parentTask = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(parentTask, [command.completeWorkflow()]);
    await drain(driver);

    assert.deepEqual(await driver.historyNames('child', childRunId), [
      'WORKFLOW_EXECUTION_STARTED',
      'WORKFLOW_TASK_SCHEDULED',
      'WORKFLOW_EXECUTION_CANCEL_REQUESTED',
    ]);
    // The child keeps running and decides how to react to the request.
    assert.equal((await driver.describe('child', childRunId)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    const childTask = await driver.pollWorkflowTask('child-queue');
    assert.ok(eventNames(childTask.history.events).includes('WORKFLOW_EXECUTION_CANCEL_REQUESTED'));
    assert.equal((await driver.historyNames('parent', parentRunId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

test('parent close policy REQUEST_CANCEL names the closed parent on the child cancel request', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child', {
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
    });
    const parentTask = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(parentTask, [command.completeWorkflow()]);
    await drain(driver);

    const cancelRequested = eventAt(await driver.history('child', childRunId), 3, 'WORKFLOW_EXECUTION_CANCEL_REQUESTED')
      .workflowExecutionCancelRequestedEventAttributes;
    assert.deepEqual(execution(cancelRequested.externalWorkflowExecution), { workflowId: 'parent', runId: parentRunId });
  });
});

test('parent close policy ABANDON leaves the child running and able to complete', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { parentRunId, childRunId } = await startParentWithChild(driver, 'parent', 'child', {
      parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON,
    });
    const parentTask = await driver.pollWorkflowTask('parent-queue');
    await driver.completeWorkflowTask(parentTask, [command.completeWorkflow()]);
    await drain(driver);

    assert.deepEqual(await driver.historyNames('child', childRunId), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.equal((await driver.describe('child', childRunId)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);

    // The abandoned child completes normally; its closed parent records nothing more.
    const childTask = await driver.pollWorkflowTask('child-queue');
    await driver.completeWorkflowTask(childTask, [command.completeWorkflow('orphan')]);
    await drain(driver);
    assert.equal((await driver.describe('child', childRunId)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.equal((await driver.historyNames('parent', parentRunId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

for (const [name, options] of [
  ['a workflow retry', { retryPolicy: { initialInterval: seconds(0.001), maximumAttempts: 3 } }],
  ['a cron schedule', { cronSchedule: '@every 1s' }],
] as const) {
  test(`the parent close policy applies when ${name} replaces the failed parent run`, async () => {
    await withDriver(NAMESPACE, async driver => {
      const runId = await driver.start('replaced-parent', options);
      const deadline = Date.now() + 15_000;
      let task: RpcResponse | undefined;
      while (!task && Date.now() < deadline) {
        await driver.harness.service.processDueTimers();
        task = await driver.pollWorkflowTaskOrNone('replaced-parent-queue');
      }
      assert.ok(task);
      await driver.completeWorkflowTask(task, [
        command.startChild('orphan', { parentClosePolicy: ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE }),
      ]);
      await drain(driver);
      await driver.completeWorkflowTask(await driver.pollWorkflowTask('replaced-parent-queue'), [command.failWorkflow('boom')]);
      await drain(driver);
      assert.equal((await driver.historyNames('replaced-parent', runId)).at(-1), 'WORKFLOW_EXECUTION_FAILED');
      assert.equal((await driver.describe('orphan')).workflowExecutionInfo.status,
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    });
  });
}

test('a workflow cannot signal or cancel its own workflow ID', async () => {
  await withDriver(NAMESPACE, async driver => {
    const { runId } = await driver.startAndComplete('self', [
      command.signalExternal('self', 'to-myself'), command.cancelExternal('self'),
    ]);
    await drain(driver);
    const events = await driver.history('self', runId);
    const names = eventNames(events);
    assert.ok(!names.includes('WORKFLOW_EXECUTION_SIGNALED') && !names.includes('WORKFLOW_EXECUTION_CANCEL_REQUESTED'));
    const causes = events.flatMap(event => {
      const attributes = event.signalExternalWorkflowExecutionFailedEventAttributes ??
        event.requestCancelExternalWorkflowExecutionFailedEventAttributes;
      return attributes ? [attributes.cause] : [];
    });
    assert.deepEqual(causes, [
      enums.SignalExternalWorkflowExecutionFailedCause
        .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
      CancelExternalFailedCause.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
    ]);
  });
});
