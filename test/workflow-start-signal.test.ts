import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { ServiceError } from '@grpc/grpc-js';
import { temporal, temporalProtoRoot } from '../src/temporal-proto.js';
import { historyEvent } from '../src/history/events.js';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';
import { startInProcessService } from './support/in-process-service.js';
import {
  command,
  decodePayload,
  decodePayloads,
  durationMs,
  enums,
  eventNames,
  expectRpcError,
  jsonPayload,
  jsonPayloads,
  seconds,
  status,
  timestampMs,
  withDriver,
  type RpcResponse,
  registerNamespace,
  WorkflowDriver,
} from './support/workflow-driver.js';

const NAMESPACE = 'start-signal';
const { WorkflowExecutionStatus, WorkflowIdConflictPolicy, WorkflowIdReusePolicy, RetryState } = enums;

function run(body: (driver: WorkflowDriver) => Promise<void>): Promise<void> {
  return withDriver(NAMESPACE, body);
}

const sleep = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms));

/** Decodes the rich gRPC error detail of `typeName` (e.g. `WorkflowExecutionAlreadyStartedFailure`). */
function errorDetail(error: ServiceError, typeName: string): RpcResponse | undefined {
  const encoded = error.metadata?.get('grpc-status-details-bin')[0];
  if (!(encoded instanceof Buffer)) return undefined;
  const rpcStatus = temporalProtoRoot.google.rpc.Status.decode(encoded);
  const detail = rpcStatus.details.find(item => item.type_url === `type.googleapis.com/temporal.api.errordetails.v1.${typeName}`);
  if (!detail?.value) return undefined;
  const codec = (temporal.api.errordetails.v1 as unknown as Record<string, { decode(data: Uint8Array): RpcResponse }>)[typeName]!;
  return codec.decode(detail.value);
}

function startedAttributes(events: RpcResponse[]): RpcResponse {
  return events[0]!.workflowExecutionStartedEventAttributes;
}

function plainFields(fields: Record<string, RpcResponse> | null | undefined): Record<string, unknown> {
  return Object.fromEntries(Object.entries(fields ?? {}).map(([key, payload]) => [key, decodePayload(payload)]));
}

async function completeWith(driver: WorkflowDriver, workflowId: string, commands: Array<Record<string, unknown>>): Promise<string> {
  const { runId } = await driver.startAndComplete(workflowId, commands);
  return runId;
}

function signalWithStart(driver: WorkflowDriver, workflowId: string, extra: Record<string, unknown> = {}): Promise<RpcResponse> {
  return driver.rpc('signalWithStartWorkflowExecution', {
    workflowId,
    workflowType: { name: 'test-workflow' },
    taskQueue: { name: `${workflowId}-queue` },
    identity: 'sws-client',
    requestId: `sws-${Math.random().toString(36).slice(2)}`,
    signalName: 'go',
    signalInput: jsonPayloads('payload'),
    ...extra,
  });
}

function signal(driver: WorkflowDriver, workflowId: string, extra: Record<string, unknown> = {}): Promise<RpcResponse> {
  return driver.rpc('signalWorkflowExecution', {
    workflowExecution: { workflowId },
    signalName: 'notify',
    input: jsonPayloads('ping'),
    identity: 'signaler',
    ...extra,
  });
}

/** Polls the next workflow task on `taskQueue` and completes it with `commands`. */
async function completeTaskOf(driver: WorkflowDriver, taskQueue: string, commands: Array<Record<string, unknown>>): Promise<void> {
  const task = await driver.pollWorkflowTask(taskQueue);
  await driver.completeWorkflowTask(task, commands);
}

// ---------------------------------------------------------------------------------------------
// StartWorkflowExecution
// ---------------------------------------------------------------------------------------------

test('start records the request in WORKFLOW_EXECUTION_STARTED and schedules the first workflow task', async () => {
  await run(async driver => {
    const namespaceId = driver.harness.store.getNamespaceByName(NAMESPACE)!.id;
    driver.harness.store.addCustomSearchAttributes(namespaceId, {
      CustomKeywordField: enums.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
    });
    const response = await driver.startRaw('recorded', {
      workflowType: 'order-workflow',
      taskQueue: 'orders',
      identity: 'starter-identity',
      input: jsonPayloads('hello', 42),
      header: { fields: { traceId: jsonPayload('trace-1') } },
      memo: { fields: { owner: jsonPayload('user03') } },
      searchAttributes: { indexedFields: { CustomKeywordField: jsonPayload('blue') } },
    });
    assert.equal(response.started, true);
    const runId = String(response.runId);
    assert.match(runId, /^[0-9a-f-]{36}$/);

    const events = await driver.history('recorded', runId);
    assert.deepEqual(eventNames(events), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    events.forEach((event, index) => assert.equal(Number(event.eventId), index + 1));
    const started = startedAttributes(events);
    assert.equal(started.workflowType.name, 'order-workflow');
    assert.equal(started.taskQueue.name, 'orders');
    assert.equal(started.identity, 'starter-identity');
    assert.deepEqual(decodePayloads(started.input), ['hello', 42]);
    assert.deepEqual(plainFields(started.header.fields), { traceId: 'trace-1' });
    assert.deepEqual(plainFields(started.memo.fields), { owner: 'user03' });
    assert.deepEqual(plainFields(started.searchAttributes.indexedFields), { CustomKeywordField: 'blue' });
    assert.equal(started.originalExecutionRunId, runId);
    assert.equal(started.firstExecutionRunId, runId);
    assert.equal(Number(started.attempt), 1);
    assert.equal(durationMs(started.workflowTaskTimeout), 10_000, 'the default workflow task timeout is 10s');
    assert.equal(durationMs(started.firstWorkflowTaskBackoff), 0);
    assert.equal(durationMs(started.workflowRunTimeout), 0);
    assert.equal(durationMs(started.workflowExecutionTimeout), 0);

    const scheduled = events[1]!.workflowTaskScheduledEventAttributes;
    assert.equal(scheduled.taskQueue.name, 'orders');
    assert.equal(durationMs(scheduled.startToCloseTimeout), 10_000);
    assert.equal(Number(scheduled.attempt), 1);

    const described = await driver.describe('recorded');
    const info = described.workflowExecutionInfo;
    assert.equal(info.execution.runId, runId);
    assert.equal(info.type.name, 'order-workflow');
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert.equal(info.taskQueue, 'orders');
    assert.deepEqual(plainFields(info.memo.fields), { owner: 'user03' });
    assert.equal(decodePayload(info.searchAttributes.indexedFields.CustomKeywordField), 'blue');
    assert.equal(timestampMs(info.executionTime), timestampMs(info.startTime));
    assert.equal(described.executionConfig.taskQueue.name, 'orders');
    assert.equal(durationMs(described.executionConfig.defaultWorkflowTaskTimeout), 10_000);

    const task = await driver.pollWorkflowTask('orders');
    assert.equal(task.workflowExecution.workflowId, 'recorded');
    assert.equal(task.workflowExecution.runId, runId);
    assert.equal(task.workflowType.name, 'order-workflow');
    assert.equal(Number(task.previousStartedEventId), 0);
    assert.equal(Number(task.startedEventId), 3);
    assert.equal(Number(task.attempt), 1);
    assert.deepEqual(eventNames(task.history.events),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
    const taskStarted = task.history.events[2].workflowTaskStartedEventAttributes;
    assert.equal(Number(taskStarted.scheduledEventId), 2);
    assert.equal(taskStarted.identity, 'workflow-worker');
  });
});

test('a start retried with the same requestId returns the original run and starts nothing new', async () => {
  await run(async driver => {
    const first = await driver.startRaw('retried', { requestId: 'same-request' });
    const retry = await driver.startRaw('retried', { requestId: 'same-request', input: jsonPayloads('ignored') });
    assert.equal(retry.runId, first.runId);
    const events = await driver.history('retried');
    assert.deepEqual(eventNames(events), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.deepEqual(decodePayloads(startedAttributes(events).input), [], 'the retry did not overwrite the start');
    // Exactly one workflow task is delivered for the single run.
    const task = await driver.pollWorkflowTask('retried-queue');
    assert.equal(task.workflowExecution.runId, first.runId);
    assert.equal(await driver.pollWorkflowTaskOrNone('retried-queue'), undefined);
  });
});

test('a start retried with the same requestId reports started=true like the original response', async () => {
  await run(async driver => {
    const first = await driver.startRaw('retried-flag', { requestId: 'same-request' });
    const retry = await driver.startRaw('retried-flag', { requestId: 'same-request' });
    assert.equal(first.started, true);
    assert.equal(retry.runId, first.runId);
    assert.equal(retry.started, true);
  });
});

test('a second start with a new requestId while running fails ALREADY_EXISTS with WorkflowExecutionAlreadyStartedFailure', async () => {
  await run(async driver => {
    const first = await driver.startRaw('duplicate', { requestId: 'first-request' });
    const error = await expectRpcError(driver.startRaw('duplicate', { requestId: 'second-request' }),
      status.ALREADY_EXISTS, /already running/i);
    const detail = errorDetail(error, 'WorkflowExecutionAlreadyStartedFailure');
    assert.ok(detail, 'the error carries a WorkflowExecutionAlreadyStartedFailure detail');
    assert.equal(detail.runId, first.runId);

    // An explicit FAIL conflict policy behaves the same.
    await expectRpcError(driver.startRaw('duplicate', {
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
    }), status.ALREADY_EXISTS);
    assert.deepEqual(await driver.historyNames('duplicate'), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

test('the WorkflowExecutionAlreadyStartedFailure names the request ID that started the running run', async () => {
  await run(async driver => {
    await driver.startRaw('duplicate-request-id', { requestId: 'first-request' });
    const error = await expectRpcError(driver.startRaw('duplicate-request-id', { requestId: 'second-request' }),
      status.ALREADY_EXISTS);
    assert.equal(errorDetail(error, 'WorkflowExecutionAlreadyStartedFailure')?.startRequestId, 'first-request');
  });
});

test('USE_EXISTING conflict policy returns the running run with started=false and appends nothing', async () => {
  await run(async driver => {
    const first = await driver.startRaw('use-existing');
    const second = await driver.startRaw('use-existing', {
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
      input: jsonPayloads('second'),
    });
    assert.equal(second.runId, first.runId);
    assert.equal(second.started, false);
    assert.deepEqual(await driver.historyNames('use-existing'), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

test('TERMINATE_EXISTING conflict policy terminates the running run and starts a new one', async () => {
  await run(async driver => {
    const oldRunId = await driver.start('terminate-existing');
    const response = await driver.startRaw('terminate-existing', {
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
      input: jsonPayloads('replacement'),
    });
    assert.equal(response.started, true);
    const newRunId = String(response.runId);
    assert.notEqual(newRunId, oldRunId);

    assert.deepEqual(await driver.historyNames('terminate-existing', oldRunId),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_TERMINATED']);
    const oldInfo = (await driver.describe('terminate-existing', oldRunId)).workflowExecutionInfo;
    assert.equal(oldInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.ok(timestampMs(oldInfo.closeTime) > 0);

    const newEvents = await driver.history('terminate-existing', newRunId);
    assert.deepEqual(eventNames(newEvents), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.deepEqual(decodePayloads(startedAttributes(newEvents).input), ['replacement']);
    assert.equal(startedAttributes(newEvents).firstExecutionRunId, newRunId);
    const current = (await driver.describe('terminate-existing')).workflowExecutionInfo;
    assert.equal(current.execution.runId, newRunId);
    assert.equal(current.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);

    // Only the new run's workflow task is dispatched; the terminated run's task is dropped.
    const task = await driver.pollWorkflowTask('terminate-existing-queue');
    assert.equal(task.workflowExecution.runId, newRunId);
    assert.equal(await driver.pollWorkflowTaskOrNone('terminate-existing-queue'), undefined);
  });
});

test('the run terminated by TERMINATE_EXISTING records Temporal\'s reason, details, and history-service identity', async () => {
  await run(async driver => {
    const oldRunId = await driver.start('terminate-reason');
    const response = await driver.startRaw('terminate-reason', {
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
    });
    const events = await driver.history('terminate-reason', oldRunId);
    const terminated = events[2]!.workflowExecutionTerminatedEventAttributes;
    assert.equal(terminated.reason, 'TerminateIfRunning WorkflowIdReusePolicy');
    assert.deepEqual(decodePayloads(terminated.details), [`terminated by new runID: ${String(response.runId)}`]);
    assert.equal(terminated.identity, 'history-service');
  });
});

test('REJECT_DUPLICATE reuse policy rejects a start after the previous run completed', async () => {
  await run(async driver => {
    const runId = await completeWith(driver, 'reject-duplicate', [command.completeWorkflow('done')]);
    const error = await expectRpcError(driver.startRaw('reject-duplicate', {
      workflowIdReusePolicy: WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
    }), status.ALREADY_EXISTS);
    const detail = errorDetail(error, 'WorkflowExecutionAlreadyStartedFailure');
    assert.ok(detail);
    assert.equal(detail.runId, runId);
    assert.equal((await driver.describe('reject-duplicate')).workflowExecutionInfo.execution.runId, runId);
  });
});

test('ALLOW_DUPLICATE_FAILED_ONLY rejects reuse after success and allows it after a failure or termination', async () => {
  await run(async driver => {
    const policy = { workflowIdReusePolicy: WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY };

    const completedRun = await completeWith(driver, 'failed-only-completed', [command.completeWorkflow('ok')]);
    const error = await expectRpcError(driver.startRaw('failed-only-completed', policy), status.ALREADY_EXISTS);
    assert.equal(errorDetail(error, 'WorkflowExecutionAlreadyStartedFailure')?.runId, completedRun);

    const failedRun = await completeWith(driver, 'failed-only-failed', [command.failWorkflow('boom')]);
    assert.equal((await driver.describe('failed-only-failed')).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED);
    const afterFailure = await driver.startRaw('failed-only-failed', policy);
    assert.equal(afterFailure.started, true);
    assert.notEqual(afterFailure.runId, failedRun);

    const terminatedRun = await driver.start('failed-only-terminated');
    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'failed-only-terminated' }, reason: 'stop', identity: 'operator',
    });
    const afterTermination = await driver.startRaw('failed-only-terminated', policy);
    assert.equal(afterTermination.started, true);
    assert.notEqual(afterTermination.runId, terminatedRun);
    assert.equal((await driver.describe('failed-only-terminated')).workflowExecutionInfo.execution.runId,
      afterTermination.runId);
  });
});

test('the default reuse policy (ALLOW_DUPLICATE) starts a fresh chain after the previous run completed', async () => {
  await run(async driver => {
    const firstRun = await completeWith(driver, 'allow-duplicate', [command.completeWorkflow('ok')]);
    const response = await driver.startRaw('allow-duplicate', {
      workflowIdReusePolicy: WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
    });
    assert.equal(response.started, true);
    const secondRun = String(response.runId);
    assert.notEqual(secondRun, firstRun);
    const started = startedAttributes(await driver.history('allow-duplicate', secondRun));
    assert.equal(started.firstExecutionRunId, secondRun);
    assert.equal(started.originalExecutionRunId, secondRun);
    assert.equal((await driver.describe('allow-duplicate', firstRun)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);

    // Without an explicit policy a closed run is also reusable.
    await completeTaskOf(driver, 'allow-duplicate-queue', [command.completeWorkflow('ok')]);
    const third = await driver.startRaw('allow-duplicate');
    assert.equal(third.started, true);
    assert.notEqual(third.runId, secondRun);
  });
});

test('TERMINATE_IF_RUNNING reuse policy terminates a running run, and reuses a closed one like ALLOW_DUPLICATE', async () => {
  await run(async driver => {
    const policy = { workflowIdReusePolicy: WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING };
    const runningRun = await driver.start('terminate-if-running');
    const replacement = await driver.startRaw('terminate-if-running', policy);
    assert.equal(replacement.started, true);
    assert.notEqual(replacement.runId, runningRun);
    assert.equal((await driver.describe('terminate-if-running', runningRun)).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);

    await completeTaskOf(driver, 'terminate-if-running-queue', [command.completeWorkflow('ok')]);
    assert.equal((await driver.describe('terminate-if-running', String(replacement.runId))).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    const afterClose = await driver.startRaw('terminate-if-running', policy);
    assert.equal(afterClose.started, true);
    assert.notEqual(afterClose.runId, replacement.runId);
    assert.deepEqual(await driver.historyNames('terminate-if-running', String(replacement.runId)), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED',
      'WORKFLOW_EXECUTION_COMPLETED',
    ], 'a closed run is not terminated again');
  });
});

test('start rejects missing required fields with INVALID_ARGUMENT and an unknown namespace with NOT_FOUND', async () => {
  await run(async driver => {
    await expectRpcError(driver.startRaw(''), status.INVALID_ARGUMENT, /workflowId/i);
    await expectRpcError(driver.rpc('startWorkflowExecution', {
      workflowId: 'no-type', taskQueue: { name: 'q' }, requestId: 'r1',
    }), status.INVALID_ARGUMENT, /workflowType/i);
    await expectRpcError(driver.rpc('startWorkflowExecution', {
      workflowId: 'no-queue', workflowType: { name: 'wf' }, requestId: 'r2',
    }), status.INVALID_ARGUMENT, /missing task queue name/i);
    await expectRpcError(driver.harness.rpc('startWorkflowExecution', {
      namespace: 'no-such-namespace', workflowId: 'wf', workflowType: { name: 'wf' }, taskQueue: { name: 'q' },
      requestId: 'r3',
    }), status.NOT_FOUND, /no-such-namespace/);
    for (const workflowId of ['no-type', 'no-queue']) {
      await expectRpcError(driver.describe(workflowId), status.NOT_FOUND);
    }
  });
});

test('start rejects negative timeouts, a negative start delay, and a cron schedule combined with a start delay', async () => {
  await run(async driver => {
    for (const field of ['workflowExecutionTimeout', 'workflowRunTimeout', 'workflowTaskTimeout', 'workflowStartDelay']) {
      await expectRpcError(driver.startRaw(`negative-${field}`, { [field]: { seconds: -1 } }), status.INVALID_ARGUMENT);
    }
    await expectRpcError(driver.startRaw('cron-and-delay', { cronSchedule: '* * * * *', workflowStartDelay: seconds(5) }),
      status.INVALID_ARGUMENT);
  });
});

test('the started event records the task queue with kind NORMAL', async () => {
  await run(async driver => {
    const events = await driver.history('queue-kind', await driver.start('queue-kind'));
    assert.equal(startedAttributes(events).taskQueue.kind, enums.TaskQueueKind.TASK_QUEUE_KIND_NORMAL);
    assert.equal(events[1]!.workflowTaskScheduledEventAttributes.taskQueue.kind, enums.TaskQueueKind.TASK_QUEUE_KIND_NORMAL);
  });
});

test('workflowStartDelay records firstWorkflowTaskBackoff and holds the first workflow task until it elapses', async () => {
  await run(async driver => {
    const runId = await driver.start('delayed', { workflowStartDelay: seconds(1) });
    const started = startedAttributes(await driver.history('delayed', runId));
    assert.equal(durationMs(started.firstWorkflowTaskBackoff), 1_000);
    const listed = await driver.rpc('listWorkflowExecutions', { query: 'WorkflowId = \'delayed\'' });
    assert.equal(listed.executions.length, 1);
    assert.equal(timestampMs(listed.executions[0].executionTime) - timestampMs(listed.executions[0].startTime), 1_000,
      'the visibility execution time is the start time plus the delay');

    assert.equal(await driver.pollWorkflowTaskOrNone('delayed-queue'), undefined, 'no workflow task before the delay');
    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    const task = await driver.pollWorkflowTask('delayed-queue');
    assert.equal(task.workflowExecution.runId, runId);
    assert.deepEqual(eventNames(task.history.events),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
  });
});

test('describe reports the execution time of a delayed start as start time plus the delay', async () => {
  await run(async driver => {
    await driver.start('delayed-describe', { workflowStartDelay: seconds(30) });
    const info = (await driver.describe('delayed-describe')).workflowExecutionInfo;
    assert.equal(timestampMs(info.executionTime) - timestampMs(info.startTime), 30_000);
  });
});

test('a signal during workflowStartDelay is buffered until the first workflow task is dispatched', async () => {
  await run(async driver => {
    const runId = await driver.start('delayed-signal', { workflowStartDelay: seconds(30) });
    await signal(driver, 'delayed-signal', { signalName: 'wake' });
    assert.deepEqual(await driver.historyNames('delayed-signal', runId), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_EXECUTION_SIGNALED',
    ]);
    assert.equal(await driver.pollWorkflowTaskOrNone('delayed-signal-queue'), undefined);
  });
});

test('during workflowStartDelay the history holds only WORKFLOW_EXECUTION_STARTED', async () => {
  await run(async driver => {
    await driver.start('delayed-history', { workflowStartDelay: seconds(30) });
    assert.deepEqual(await driver.historyNames('delayed-history'), ['WORKFLOW_EXECUTION_STARTED']);
  });
});

test('the execution timeout caps the run timeout and sets the execution expiration time', async () => {
  await run(async driver => {
    const runId = await driver.start('capped', {
      workflowExecutionTimeout: seconds(60), workflowRunTimeout: seconds(120), workflowTaskTimeout: seconds(5),
    });
    const events = await driver.history('capped', runId);
    const started = startedAttributes(events);
    assert.equal(durationMs(started.workflowExecutionTimeout), 60_000);
    assert.equal(durationMs(started.workflowRunTimeout), 60_000);
    assert.equal(durationMs(started.workflowTaskTimeout), 5_000);
    assert.equal(timestampMs(started.workflowExecutionExpirationTime) - timestampMs(events[0]!.eventTime), 60_000);
    assert.equal(durationMs(events[1]!.workflowTaskScheduledEventAttributes.startToCloseTimeout), 5_000);
    const config = (await driver.describe('capped')).executionConfig;
    assert.equal(durationMs(config.workflowExecutionTimeout), 60_000);
    assert.equal(durationMs(config.workflowRunTimeout), 60_000);
  });
});

test('the workflow task timeout is capped at 120s and at the run timeout', async () => {
  await run(async driver => {
    const longTask = await driver.history('long-task', await driver.start('long-task', { workflowTaskTimeout: seconds(300) }));
    assert.equal(durationMs(startedAttributes(longTask).workflowTaskTimeout), 120_000);
    assert.equal(durationMs(longTask[1]!.workflowTaskScheduledEventAttributes.startToCloseTimeout), 120_000);
    const shortRun = await driver.history('short-run', await driver.start('short-run', {
      workflowTaskTimeout: seconds(10), workflowRunTimeout: seconds(5),
    }));
    assert.equal(durationMs(startedAttributes(shortRun).workflowTaskTimeout), 5_000);
  });
});

test('the run timeout fires WORKFLOW_EXECUTION_TIMED_OUT and closes the run', async () => {
  await run(async driver => {
    const runId = await driver.start('run-timeout', { workflowRunTimeout: seconds(1) });
    assert.equal(durationMs(startedAttributes(await driver.history('run-timeout', runId)).workflowRunTimeout), 1_000);
    await driver.harness.service.processDueTimers();
    assert.equal((await driver.describe('run-timeout')).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING, 'the timeout is not due yet');

    await sleep(1_100);
    await driver.harness.service.processDueTimers();
    const events = await driver.history('run-timeout', runId);
    assert.deepEqual(eventNames(events),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_TIMED_OUT']);
    const timedOut = events[2]!.workflowExecutionTimedOutEventAttributes;
    assert.equal(timedOut.retryState, RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET);
    assert.equal(timedOut.newExecutionRunId, '');
    const info = (await driver.describe('run-timeout')).workflowExecutionInfo;
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT);
    assert.ok(timestampMs(info.closeTime) >= timestampMs(info.startTime) + 1_000);
    assert.equal(await driver.pollWorkflowTaskOrNone('run-timeout-queue'), undefined,
      'the timed-out run no longer dispatches its workflow task');
  });
});

// ---------------------------------------------------------------------------------------------
// SignalWithStartWorkflowExecution
// ---------------------------------------------------------------------------------------------

test('signalWithStart with no workflow starts a run with STARTED, SIGNALED, WORKFLOW_TASK_SCHEDULED', async () => {
  await run(async driver => {
    const response = await signalWithStart(driver, 'sws-new', {
      input: jsonPayloads('start-arg'),
      header: { fields: { traceId: jsonPayload('t-1') } },
    });
    assert.equal(response.started, true);
    const runId = String(response.runId);
    const events = await driver.history('sws-new', runId);
    assert.deepEqual(eventNames(events),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED']);
    events.forEach((event, index) => assert.equal(Number(event.eventId), index + 1));
    assert.deepEqual(decodePayloads(startedAttributes(events).input), ['start-arg']);
    assert.equal(startedAttributes(events).identity, 'sws-client');
    const signaled = events[1]!.workflowExecutionSignaledEventAttributes;
    assert.equal(signaled.signalName, 'go');
    assert.deepEqual(decodePayloads(signaled.input), ['payload']);
    assert.equal(signaled.identity, 'sws-client');

    const task = await driver.pollWorkflowTask('sws-new-queue');
    assert.equal(task.workflowExecution.runId, runId);
    assert.equal(Number(task.startedEventId), 4);
    assert.equal(Number(task.history.events[3].workflowTaskStartedEventAttributes.scheduledEventId), 3);
  });
});

test('signalWithStart on a running workflow only appends the signal to the same run', async () => {
  await run(async driver => {
    const runId = await driver.start('sws-running');
    const response = await signalWithStart(driver, 'sws-running', { signalInput: jsonPayloads('late') });
    assert.equal(response.runId, runId);
    assert.equal(response.started, false);
    const events = await driver.history('sws-running', runId);
    assert.deepEqual(eventNames(events),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED']);
    assert.deepEqual(decodePayloads(events[2]!.workflowExecutionSignaledEventAttributes.input), ['late']);
    assert.deepEqual(decodePayloads(startedAttributes(events).input), [], 'the start input is untouched');

    // Once the first workflow task completed with a timer pending, the signal also schedules a task.
    await completeTaskOf(driver, 'sws-running-queue', [command.startTimer('wait', 60)]);
    const second = await signalWithStart(driver, 'sws-running', { signalName: 'again' });
    assert.equal(second.runId, runId);
    assert.deepEqual((await driver.historyNames('sws-running', runId)).slice(3), [
      'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED', 'WORKFLOW_EXECUTION_SIGNALED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
  });
});

test('signalWithStart on a closed workflow starts a new run', async () => {
  await run(async driver => {
    const closedRun = await completeWith(driver, 'sws-closed', [command.completeWorkflow('done')]);
    const response = await signalWithStart(driver, 'sws-closed');
    assert.equal(response.started, true);
    assert.notEqual(response.runId, closedRun);
    assert.deepEqual(await driver.historyNames('sws-closed', String(response.runId)),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.deepEqual(await driver.historyNames('sws-closed', closedRun), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED',
      'WORKFLOW_EXECUTION_COMPLETED',
    ]);

    // REJECT_DUPLICATE forbids starting the new run.
    await completeTaskOf(driver, 'sws-closed-queue', [command.completeWorkflow('done')]);
    await expectRpcError(signalWithStart(driver, 'sws-closed', {
      workflowIdReusePolicy: WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
    }), status.ALREADY_EXISTS);
  });
});

test('signalWithStart retried with the same requestId records one signal', async () => {
  await run(async driver => {
    const first = await signalWithStart(driver, 'sws-retry', { requestId: 'sws-request' });
    const retry = await signalWithStart(driver, 'sws-retry', { requestId: 'sws-request' });
    assert.equal(retry.runId, first.runId);
    assert.deepEqual(await driver.historyNames('sws-retry'),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED']);

    const runId = await driver.start('sws-retry-running');
    await signalWithStart(driver, 'sws-retry-running', { requestId: 'signal-request' });
    const again = await signalWithStart(driver, 'sws-retry-running', { requestId: 'signal-request' });
    assert.equal(again.runId, runId);
    assert.deepEqual(await driver.historyNames('sws-retry-running'),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED']);
  });
});

test('signalWithStart without a signal name is INVALID_ARGUMENT and starts nothing', async () => {
  await run(async driver => {
    await expectRpcError(signalWithStart(driver, 'sws-invalid', { signalName: '' }), status.INVALID_ARGUMENT);
    await expectRpcError(signalWithStart(driver, 'sws-invalid', { workflowType: { name: '' } }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.describe('sws-invalid'), status.NOT_FOUND);
  });
});

test('signalWithStart honors workflowStartDelay and its signal does not dispatch the first workflow task', async () => {
  await run(async driver => {
    const response = await signalWithStart(driver, 'sws-delayed', { workflowStartDelay: seconds(30) });
    const events = await driver.history('sws-delayed', String(response.runId));
    assert.equal(durationMs(startedAttributes(events).firstWorkflowTaskBackoff), 30_000);
    assert.equal(await driver.pollWorkflowTaskOrNone('sws-delayed-queue'), undefined);
  });
});

// ---------------------------------------------------------------------------------------------
// SignalWorkflowExecution
// ---------------------------------------------------------------------------------------------

test('a signal records its name, input, header, and identity and wakes an idle workflow with a new task', async () => {
  await run(async driver => {
    const runId = await driver.start('signal-basic');
    await signal(driver, 'signal-basic', { header: { fields: { traceId: jsonPayload('h-1') } } });
    let events = await driver.history('signal-basic', runId);
    assert.deepEqual(eventNames(events),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED'],
      'a pending workflow task absorbs the signal');
    const signaled = events[2]!.workflowExecutionSignaledEventAttributes;
    assert.equal(signaled.signalName, 'notify');
    assert.deepEqual(decodePayloads(signaled.input), ['ping']);
    assert.equal(signaled.identity, 'signaler');
    assert.deepEqual(plainFields(signaled.header.fields), { traceId: 'h-1' });

    await completeTaskOf(driver, 'signal-basic-queue', [command.startTimer('t', 60)]);
    await signal(driver, 'signal-basic', { signalName: 'second', workflowExecution: { workflowId: 'signal-basic', runId } });
    events = await driver.history('signal-basic', runId);
    assert.deepEqual(eventNames(events).slice(3), [
      'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED', 'WORKFLOW_EXECUTION_SIGNALED',
      'WORKFLOW_TASK_SCHEDULED',
    ]);
    const task = await driver.pollWorkflowTask('signal-basic-queue');
    assert.equal(Number(task.previousStartedEventId), 4);
    assert.equal(Number(task.startedEventId), 9);
    assert.equal(Number(task.history.events.at(-1).workflowTaskStartedEventAttributes.scheduledEventId), 8);
  });
});

test('a signal received during an in-flight workflow task produces a new workflow task after completion', async () => {
  await run(async driver => {
    const runId = await driver.start('signal-inflight');
    const task = await driver.pollWorkflowTask('signal-inflight-queue');
    await signal(driver, 'signal-inflight', { signalName: 'during' });
    assert.equal(await driver.pollWorkflowTaskOrNone('signal-inflight-queue'), undefined,
      'no second workflow task while the first is in flight');
    await driver.completeWorkflowTask(task, [command.startTimer('t', 60)]);

    const events = await driver.history('signal-inflight', runId);
    assert.deepEqual([...eventNames(events)].sort(), [
      'TIMER_STARTED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_COMPLETED',
      'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
    ]);
    assert.equal(eventNames(events).at(-1), 'WORKFLOW_TASK_SCHEDULED');
    const completed = events.find(event => event.workflowTaskCompletedEventAttributes)!.workflowTaskCompletedEventAttributes;
    assert.equal(Number(completed.scheduledEventId), 2);
    assert.equal(Number(completed.startedEventId), 3);

    const next = await driver.pollWorkflowTask('signal-inflight-queue');
    assert.equal(Number(next.previousStartedEventId), 3);
    assert.equal(Number(next.startedEventId), 8);
    const signaled = (next.history.events as RpcResponse[]).filter(event => event.workflowExecutionSignaledEventAttributes);
    assert.equal(signaled.length, 1);
    assert.equal(signaled[0]!.workflowExecutionSignaledEventAttributes.signalName, 'during');
  });
});

test('a signal received during an in-flight workflow task is buffered after the task\'s completion events', async () => {
  await run(async driver => {
    const runId = await driver.start('signal-buffered');
    const task = await driver.pollWorkflowTask('signal-buffered-queue');
    await signal(driver, 'signal-buffered');
    assert.deepEqual(await driver.historyNames('signal-buffered', runId),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED'],
      'the buffered signal is not yet part of the history');
    await driver.completeWorkflowTask(task, [command.startTimer('t', 60)]);
    const events = await driver.history('signal-buffered', runId);
    assert.deepEqual(eventNames(events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED',
      'TIMER_STARTED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED',
    ]);
    assert.equal(Number(events[4]!.timerStartedEventAttributes.workflowTaskCompletedEventId), 4);
  });
});

test('a signal retried with the same requestId is recorded once', async () => {
  await run(async driver => {
    await driver.start('signal-dedupe');
    await signal(driver, 'signal-dedupe', { requestId: 'signal-1' });
    await signal(driver, 'signal-dedupe', { requestId: 'signal-1', input: jsonPayloads('other') });
    await signal(driver, 'signal-dedupe', { requestId: 'signal-2' });
    const events = await driver.history('signal-dedupe');
    assert.deepEqual(eventNames(events), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_EXECUTION_SIGNALED',
    ]);
    assert.deepEqual(decodePayloads(events[2]!.workflowExecutionSignaledEventAttributes.input), ['ping']);
    assert.equal(events[2]!.workflowExecutionSignaledEventAttributes.requestId, 'signal-1');
    assert.equal(events[3]!.workflowExecutionSignaledEventAttributes.requestId, 'signal-2');
  });
});

test('signal retries while a workflow task is in flight are recorded once', async () => {
  await run(async driver => {
    const runId = await driver.start('signal-buffered-retry');
    const task = await driver.pollWorkflowTask('signal-buffered-retry-queue');
    await signal(driver, 'signal-buffered-retry', { requestId: 'signal-1' });
    await signal(driver, 'signal-buffered-retry', { requestId: 'signal-1', input: jsonPayloads('retry') });
    await signalWithStart(driver, 'signal-buffered-retry', { requestId: 'signal-1' });
    await signal(driver, 'signal-buffered-retry', { requestId: 'signal-2' });
    await driver.completeWorkflowTask(task, [command.startTimer('t', 60)]);
    const signals = (await driver.history('signal-buffered-retry', runId))
      .filter(event => event.workflowExecutionSignaledEventAttributes)
      .map(event => event.workflowExecutionSignaledEventAttributes);
    assert.deepEqual(signals.map(signal => signal.requestId), ['signal-1', 'signal-2']);
    assert.deepEqual(decodePayloads(signals[0]!.input), ['ping']);
  });
});

test('one buffer lookup deduplicates a signal and checks the per-run limit', async t => {
  const config = new WorkflowTaskCompletionPaginationConfigProvider();
  const limits = config.workflowExecutionLimitsForNamespace(NAMESPACE);
  config.workflowExecutionLimitsForNamespace = () => ({ ...limits, maximumSignalsPerExecution: 3 });
  const harness = await startInProcessService(undefined, { workflowTaskCompletionPaginationConfigProvider: config });
  try {
    await registerNamespace(harness, NAMESPACE);
    const driver = new WorkflowDriver(harness, NAMESPACE);
    const versions = t.mock.method(harness.store, 'getBufferedWorkflowEventsReadVersion');
    const pages = t.mock.method(harness.store, 'listBufferedWorkflowEventsPage');
    const id = 'limited-signals';
    await driver.start(id);
    await signal(driver, id, { requestId: 'persisted' });
    const task = await driver.pollWorkflowTask(id + '-queue');
    await signal(driver, id);
    versions.mock.resetCalls();
    pages.mock.resetCalls();
    await signal(driver, id, { requestId: 'buffered' });
    assert.equal(versions.mock.callCount(), 1);
    assert.equal(pages.mock.callCount(), 1);
    await signal(driver, id, { requestId: 'buffered' });
    await signal(driver, id, { requestId: 'persisted' });
    await expectRpcError(signal(driver, id, { requestId: 'over' }), status.INVALID_ARGUMENT, /signal events/);
    await expectRpcError(signal(driver, id), status.INVALID_ARGUMENT, /signal events/);
    await driver.completeWorkflowTask(task);
    const signals = (await driver.history(id)).filter(event => event.workflowExecutionSignaledEventAttributes);
    assert.deepEqual(signals.map(event => event.workflowExecutionSignaledEventAttributes.requestId),
      ['persisted', '', 'buffered']);
  } finally {
    await harness.close();
  }
});

test('a legacy signal buffered after the first lookup is still deduplicated', async () => {
  await run(async driver => {
    const runId = await driver.start('signal-legacy-buffer');
    const task = await driver.pollWorkflowTask('signal-legacy-buffer-queue');
    await signal(driver, 'signal-legacy-buffer', { requestId: 'new' });
    const namespaceId = driver.harness.store.getNamespaceByName(driver.namespace)!.id;
    const key = { namespaceId, workflowId: 'signal-legacy-buffer', runId };
    const legacy = historyEvent(4, enums.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      'workflowExecutionSignaledEventAttributes', { signalName: 'legacy', requestId: 'legacy' });
    assert.equal(driver.harness.store.appendSignalHistory(key, 4, [legacy]), 'appended');
    await signal(driver, 'signal-legacy-buffer', { requestId: 'legacy' });
    await driver.completeWorkflowTask(task, [command.startTimer('t', 60)]);
    const signals = (await driver.history('signal-legacy-buffer', runId))
      .filter(event => event.workflowExecutionSignaledEventAttributes)
      .map(event => event.workflowExecutionSignaledEventAttributes.requestId);
    assert.deepEqual(signals, ['new', 'legacy']);
  });
});

test('cancellation requests while a workflow task is in flight are recorded once', async () => {
  await run(async driver => {
    const runId = await driver.start('cancel-buffered-retry');
    const task = await driver.pollWorkflowTask('cancel-buffered-retry-queue');
    for (const requestId of ['cancel-1', 'cancel-1', 'cancel-2', '']) {
      await driver.rpc('requestCancelWorkflowExecution', {
        workflowExecution: { workflowId: 'cancel-buffered-retry', runId }, requestId, reason: requestId,
      });
    }
    await driver.completeWorkflowTask(task, [command.startTimer('t', 60)]);
    const cancellations = (await driver.history('cancel-buffered-retry', runId))
      .filter(event => event.workflowExecutionCancelRequestedEventAttributes);
    assert.equal(cancellations.length, 1);
    assert.equal(cancellations[0]!.workflowExecutionCancelRequestedEventAttributes.cause, 'cancel-1');
  });
});

test('signals to an unknown workflow or run are NOT_FOUND; a missing signal name is INVALID_ARGUMENT', async () => {
  await run(async driver => {
    await expectRpcError(signal(driver, 'never-started'), status.NOT_FOUND);
    await driver.start('signal-validation');
    await expectRpcError(signal(driver, 'signal-validation', {
      workflowExecution: { workflowId: 'signal-validation', runId: '00000000-0000-4000-8000-000000000000' },
    }), status.NOT_FOUND);
    await expectRpcError(signal(driver, 'signal-validation', { signalName: '' }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.harness.rpc('signalWorkflowExecution', {
      namespace: 'no-such-namespace', workflowExecution: { workflowId: 'signal-validation' }, signalName: 'x',
    }), status.NOT_FOUND);
    assert.deepEqual(await driver.historyNames('signal-validation'),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

test('a signal to a completed workflow fails NOT_FOUND "workflow execution already completed"', async () => {
  await run(async driver => {
    const runId = await completeWith(driver, 'signal-closed', [command.completeWorkflow('done')]);
    await expectRpcError(signal(driver, 'signal-closed'), status.NOT_FOUND, /already completed/);
    assert.equal(eventNames(await driver.history('signal-closed', runId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

// ---------------------------------------------------------------------------------------------
// ExecuteMultiOperation (update-with-start)
// ---------------------------------------------------------------------------------------------

function startOperation(workflowId: string, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    startWorkflow: {
      namespace: NAMESPACE,
      workflowId,
      workflowType: { name: 'test-workflow' },
      taskQueue: { name: `${workflowId}-queue` },
      requestId: `uws-${workflowId}`,
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
      ...extra,
    },
  };
}

function updateOperation(workflowId: string, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    updateWorkflow: {
      namespace: NAMESPACE,
      workflowExecution: { workflowId },
      request: { meta: { updateId: 'update-1' }, input: { name: 'my-update' } },
      waitPolicy: {
        lifecycleStage: enums.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
      },
      ...extra,
    },
  };
}

test('ExecuteMultiOperation rejects anything but [StartWorkflow, UpdateWorkflow] with INVALID_ARGUMENT', async () => {
  await run(async driver => {
    await expectRpcError(driver.rpc('executeMultiOperation', { operations: [] }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('executeMultiOperation', { operations: [startOperation('uws')] }),
      status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('executeMultiOperation', {
      operations: [updateOperation('uws'), startOperation('uws')],
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('executeMultiOperation', {
      operations: [startOperation('uws'), startOperation('uws')],
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.describe('uws'), status.NOT_FOUND, undefined);
  });
});

test('ExecuteMultiOperation reports invalid operations as MultiOperationExecutionFailure without starting', async () => {
  await run(async driver => {
    const mismatched = await expectRpcError(driver.rpc('executeMultiOperation', {
      operations: [startOperation('uws-a'), updateOperation('uws-b')],
    }), status.INVALID_ARGUMENT);
    const failure = errorDetail(mismatched, 'MultiOperationExecutionFailure');
    assert.ok(failure, 'the error carries a MultiOperationExecutionFailure detail');
    assert.deepEqual(failure.statuses.map((item: RpcResponse) => item.code), [status.ABORTED, status.INVALID_ARGUMENT],
      'the start is aborted because the update operation is invalid');

    const withRunId = await expectRpcError(driver.rpc('executeMultiOperation', {
      operations: [startOperation('uws-a'), updateOperation('uws-a', {
        workflowExecution: { workflowId: 'uws-a', runId: '00000000-0000-4000-8000-000000000000' },
      })],
    }), status.INVALID_ARGUMENT);
    assert.deepEqual(errorDetail(withRunId, 'MultiOperationExecutionFailure')?.statuses
      .map((item: RpcResponse) => item.code), [status.ABORTED, status.INVALID_ARGUMENT]);

    for (const invalidStart of [
      { workflowStartDelay: seconds(5) }, { cronSchedule: '* * * * *' }, { requestEagerExecution: true },
    ]) {
      const error = await expectRpcError(driver.rpc('executeMultiOperation', {
        operations: [startOperation('uws-a', invalidStart), updateOperation('uws-a')],
      }), status.INVALID_ARGUMENT);
      assert.deepEqual(errorDetail(error, 'MultiOperationExecutionFailure')?.statuses
        .map((item: RpcResponse) => item.code), [status.INVALID_ARGUMENT, status.ABORTED],
      `the start operation with ${Object.keys(invalidStart)[0]} is the invalid one`);
    }

    await expectRpcError(driver.rpc('executeMultiOperation', {
      operations: [startOperation('uws-a', { workflowId: '' }), updateOperation('')],
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.describe('uws-a'), status.NOT_FOUND);
  });
});
