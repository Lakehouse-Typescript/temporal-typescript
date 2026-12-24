import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import type { LeasedTask } from '../src/domain.js';
import { interposeOnce, startInProcessService, type InProcessService, type RpcResponse } from './support/in-process-service.js';

const { CommandType, EventType } = temporal.api.enums.v1;

async function startWorkflowWithRunningActivity(
  harness: InProcessService,
  namespace: string,
  activity: Record<string, unknown>,
): Promise<{ runId: string; activityTask: RpcResponse; namespaceId: string }> {
  await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
  const started = await harness.rpc('startWorkflowExecution', {
    namespace, workflowId: 'workflow', workflowType: { name: 'workflow' },
    taskQueue: { name: 'workflow-queue' }, requestId: `start-${namespace}`, identity: 'test',
  });
  const workflowTask = await harness.rpc('pollWorkflowTaskQueue', {
    namespace, taskQueue: { name: 'workflow-queue' }, identity: 'workflow-worker',
  });
  await harness.rpc('respondWorkflowTaskCompleted', {
    namespace, taskToken: workflowTask.taskToken, identity: 'workflow-worker',
    commands: [{
      commandType: CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      scheduleActivityTaskCommandAttributes: {
        activityId: 'activity-1', activityType: { name: 'activity' }, taskQueue: { name: 'activity-queue' },
        scheduleToCloseTimeout: { seconds: 60 }, startToCloseTimeout: { seconds: 1 }, ...activity,
      },
    }],
  });
  const activityTask = await harness.rpc('pollActivityTaskQueue', {
    namespace, taskQueue: { name: 'activity-queue' }, identity: 'activity-worker',
  });
  assert.ok(activityTask.taskToken instanceof Uint8Array);
  return { runId: String(started.runId), activityTask, namespaceId: harness.store.getNamespaceByName(namespace)!.id };
}

test('a start-to-close timeout processed while the activity completes does not run the activity again', async () => {
  let timeoutToken: string | undefined;
  let completeActivity: (() => Promise<unknown>) | undefined;
  // The timeout handler has already read the workflow (activity still running) when it commits.
  // The worker's completion runs at exactly that point, so it commits first.
  const harness = await startInProcessService(interposeOnce(
    'completeTaskAndAppendHistory',
    args => args[0] === timeoutToken,
    () => completeActivity!(),
  ));
  try {
    const { runId, activityTask, namespaceId } = await startWorkflowWithRunningActivity(harness, 'race', {});
    await new Promise(resolve => setTimeout(resolve, 1_200));
    const timeoutTask = harness.store.leaseTask(namespaceId, '', 'timeout', 'temporal-timeout-processor', 30_000);
    assert.ok(timeoutTask, 'the start-to-close timeout is due');
    timeoutToken = timeoutTask.taskToken;
    let completed = false;
    completeActivity = async () => {
      await harness.rpc('respondActivityTaskCompleted', {
        namespace: 'race', taskToken: activityTask.taskToken, identity: 'activity-worker', result: { payloads: [] },
      });
      completed = true;
    };

    await (harness.service as unknown as { processTimeoutTask(task: LeasedTask): Promise<void> })
      .processTimeoutTask(timeoutTask);
    assert.ok(completed, 'the completion ran inside the timeout commit');

    assert.equal(harness.store.getActivityExecutionState({ namespaceId, workflowId: 'workflow', runId }, 5), undefined,
      'the completed activity was not reset to a scheduled retry attempt');
    const described = await harness.rpc('describeWorkflowExecution', {
      namespace: 'race', execution: { workflowId: 'workflow', runId },
    });
    assert.deepEqual(described.pendingActivities ?? [], [], 'no retry attempt is pending for the completed activity');
    const history = await harness.rpc('getWorkflowExecutionHistory', {
      namespace: 'race', execution: { workflowId: 'workflow', runId },
    });
    const types = (history.history?.events ?? []).map((event: RpcResponse) => event.eventType);
    assert.equal(types.filter((type: number) => type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).length, 1);
    assert.equal(types.filter((type: number) => type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT).length, 0);
  } finally {
    await harness.close();
  }
});

test('an activity start-to-close timeout fires on the first attempt and schedules the retry', async () => {
  const harness = await startInProcessService();
  try {
    const { runId, namespaceId } = await startWorkflowWithRunningActivity(harness, 'timeouts', {
      retryPolicy: { initialInterval: { seconds: 1 }, maximumAttempts: 2 },
    });
    await new Promise(resolve => setTimeout(resolve, 1_200));
    await harness.service.processDueTimers();

    const state = harness.store.getActivityExecutionState({ namespaceId, workflowId: 'workflow', runId }, 5);
    assert.equal(state?.attempt, 2, 'the timed-out first attempt was followed by a second attempt');
    assert.equal(state?.state, 'scheduled');
    assert.ok(state?.lastFailure, 'the retry records the timeout as its last failure');
  } finally {
    await harness.close();
  }
});

test('one failing background task does not stop the rest of the pass', async () => {
  const harness = await startInProcessService();
  try {
    const first = await startWorkflowWithRunningActivity(harness, 'isolation-a', {});
    const second = await startWorkflowWithRunningActivity(harness, 'isolation-b', {});
    await new Promise(resolve => setTimeout(resolve, 1_200));

    // The first timeout task the pass reaches fails; the other namespace's must still be processed.
    const service = harness.service as unknown as { processTimeoutTask(task: LeasedTask): Promise<void> };
    const original = service.processTimeoutTask.bind(harness.service);
    let failedNamespace: string | undefined;
    service.processTimeoutTask = async task => {
      if (failedNamespace === undefined) {
        failedNamespace = task.namespaceId;
        throw new Error('injected failure');
      }
      return original(task);
    };
    const originalError = console.error;
    const logged: unknown[][] = [];
    console.error = (...args: unknown[]) => { logged.push(args); };
    try {
      await harness.service.processDueTimers();
    } finally {
      console.error = originalError;
    }
    assert.ok(failedNamespace, 'a timeout task failed');
    assert.ok(logged.some(args => String(args[0]).includes('Failed to process timeout task')), 'the failure was logged');

    const other = failedNamespace === first.namespaceId ? second : first;
    const failed = failedNamespace === first.namespaceId ? first : second;
    const otherState = harness.store.getActivityExecutionState(
      { namespaceId: other.namespaceId, workflowId: 'workflow', runId: other.runId }, 5);
    assert.equal(otherState?.attempt, 2, 'the other namespace timed out and retried in the same pass');
    const failedState = harness.store.getActivityExecutionState(
      { namespaceId: failed.namespaceId, workflowId: 'workflow', runId: failed.runId }, 5);
    assert.equal(failedState?.attempt, 1, 'the failed task stays leased for a later pass');
  } finally {
    await harness.close();
  }
});

test('a payment receipt survives an activity timeout before acknowledgment', async () => {
  const harness = await startInProcessService();
  try {
    const namespace = 'payment-retry';
    const { activityTask, runId } = await startWorkflowWithRunningActivity(harness, namespace, {
      retryPolicy: { initialInterval: { nanos: 1_000_000 }, maximumAttempts: 2 },
    });
    // The payment provider owns the receipt across worker attempts.
    const receipts = new Map<string, string>();
    let charges = 0;
    function charge(task: RpcResponse): string {
      const key = JSON.stringify([namespace, task.workflowExecution.workflowId, task.activityId]);
      const existing = receipts.get(key);
      if (existing) return existing;
      const receipt = 'charge-' + ++charges;
      receipts.set(key, receipt);
      return receipt;
    }
    const receipt = charge(activityTask);
    // The first worker exits after charging and before reporting completion.
    await new Promise(resolve => setTimeout(resolve, 1_200));
    await harness.service.processDueTimers();
    await new Promise(resolve => setTimeout(resolve, 10));
    const retry = await harness.rpc('pollActivityTaskQueue', {
      namespace, taskQueue: { name: 'activity-queue' }, identity: 'replacement-worker',
    });
    assert.equal(retry.attempt, 2);
    assert.equal(retry.workflowExecution.runId, runId);
    assert.equal(charge(retry), receipt);
    assert.equal(charges, 1);
    await harness.rpc('respondActivityTaskCompleted', {
      namespace, taskToken: retry.taskToken, identity: 'replacement-worker',
      result: { payloads: [{ data: Buffer.from(receipt) }] },
    });
    const history = await harness.rpc('getWorkflowExecutionHistory', {
      namespace, execution: { workflowId: 'workflow', runId },
    });
    const completed = history.history.events.filter((event: RpcResponse) =>
      event.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED);
    assert.equal(completed.length, 1);
    assert.equal(Buffer.from(completed[0].activityTaskCompletedEventAttributes.result.payloads[0].data).toString(), receipt);
  } finally {
    await harness.close();
  }
});
