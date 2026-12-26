import assert from 'node:assert/strict';
import { test } from 'node:test';
import { startInProcessService } from './support/in-process-service.js';
import {
  command,
  enums,
  eventNames,
  expectRpcError,
  registerNamespace,
  status,
  WorkflowDriver,
  type RpcResponse,
} from './support/workflow-driver.js';

const enableVariable = 'TEMPORAL_ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION';
const sizeLimitVariable = 'TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_SIZE_LIMIT';
const configVariable = 'TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG';
const FIRST_TASK = ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED'];

/**
 * Runs `body` against a service constructed while `environment` is set (pagination settings are read
 * when the service is built), with `namespaces` registered. The variables are restored afterwards.
 */
async function withPagination(
  environment: Record<string, string>,
  namespaces: string[],
  body: (drivers: WorkflowDriver[]) => Promise<void>,
): Promise<void> {
  const previous = Object.fromEntries([enableVariable, sizeLimitVariable, configVariable]
    .map(name => [name, process.env[name]]));
  for (const name of Object.keys(previous)) delete process.env[name];
  Object.assign(process.env, environment);
  let harness;
  try {
    harness = await startInProcessService();
  } finally {
    for (const [name, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
  try {
    for (const namespace of namespaces) await registerNamespace(harness, namespace);
    await body(namespaces.map(namespace => new WorkflowDriver(harness, namespace)));
  } finally {
    await harness.close();
  }
}

function page(task: Record<string, unknown>, pageNumber: number, commands: Array<Record<string, unknown>>,
  intermediatePage: boolean): Record<string, unknown> {
  return { taskToken: task.taskToken, identity: 'workflow-worker', pageNumber, intermediatePage, commands };
}

async function startAndPoll(driver: WorkflowDriver, workflowId: string) {
  await driver.start(workflowId, { taskQueue: `${workflowId}-queue` });
  return driver.pollWorkflowTask(`${workflowId}-queue`);
}

function timerIds(events: RpcResponse[]): string[] {
  return events.filter(event => event.timerStartedEventAttributes)
    .map(event => String(event.timerStartedEventAttributes.timerId));
}

test('with pagination disabled, an intermediate page is refused and the task can still be completed', async () => {
  await withPagination({}, ['paging-off'], async ([driver]) => {
    const task = await startAndPoll(driver!, 'unpaged');
    const described = await driver!.rpc('describeNamespace', {});
    assert.equal(described.namespaceInfo.capabilities.workflowTaskCompletionPagination, false);

    await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted',
      page(task, 0, [command.startTimer('t0', 60)], true)),
    status.FAILED_PRECONDITION, /pagination is disabled/);
    await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted',
      page(task, 1, [command.startTimer('t1', 60)], false)),
    status.FAILED_PRECONDITION, /pagination is disabled/);
    assert.deepEqual(await driver!.historyNames('unpaged'), FIRST_TASK, 'refused pages record nothing');

    await driver!.completeWorkflowTask(task, [command.completeWorkflow()]);
    assert.deepEqual((await driver!.historyNames('unpaged')).slice(3),
      ['WORKFLOW_TASK_COMPLETED', 'WORKFLOW_EXECUTION_COMPLETED']);
  });
});

test('intermediate pages are buffered and the final page commits every page\'s commands in page order', async () => {
  await withPagination({ [enableVariable]: 'true' }, ['paging-on'], async ([driver]) => {
    const described = await driver!.rpc('describeNamespace', {});
    assert.equal(described.namespaceInfo.capabilities.workflowTaskCompletionPagination, true);
    const task = await startAndPoll(driver!, 'paged');

    await driver!.rpc('respondWorkflowTaskCompleted', page(task, 0, [command.startTimer('t0', 60)], true));
    await driver!.rpc('respondWorkflowTaskCompleted',
      page(task, 1, [command.startTimer('t1a', 60), command.startTimer('t1b', 60)], true));
    assert.deepEqual(await driver!.historyNames('paged'), FIRST_TASK, 'buffered pages are not yet in history');

    await driver!.rpc('respondWorkflowTaskCompleted', page(task, 2, [command.startTimer('t2', 60)], false));
    const events = await driver!.history('paged');
    assert.deepEqual(eventNames(events), [
      ...FIRST_TASK, 'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED', 'TIMER_STARTED', 'TIMER_STARTED', 'TIMER_STARTED',
    ]);
    assert.deepEqual(timerIds(events), ['t0', 't1a', 't1b', 't2']);
    for (const event of events.slice(4)) {
      assert.equal(Number(event.timerStartedEventAttributes.workflowTaskCompletedEventId), 4);
    }

    await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted', page(task, 2, [], false)), status.NOT_FOUND);
  });
});

test('re-sending an intermediate page keeps the first copy', async () => {
  await withPagination({ [enableVariable]: 'true' }, ['paging-dup'], async ([driver]) => {
    const task = await startAndPoll(driver!, 'resent');
    await driver!.rpc('respondWorkflowTaskCompleted', page(task, 0, [command.startTimer('first', 60)], true));
    await driver!.rpc('respondWorkflowTaskCompleted', page(task, 0, [command.startTimer('second', 60)], true));
    await driver!.rpc('respondWorkflowTaskCompleted', page(task, 1, [command.completeWorkflow('done')], false));
    const events = await driver!.history('resent');
    assert.deepEqual(eventNames(events).slice(3),
      ['WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED', 'WORKFLOW_EXECUTION_COMPLETED']);
    assert.deepEqual(timerIds(events), ['first']);
  });
});

test('a final page whose earlier pages are missing reports the buffer as lost and commits nothing', async () => {
  await withPagination({ [enableVariable]: 'true' }, ['paging-lost'], async ([driver]) => {
    const task = await startAndPoll(driver!, 'gap');
    await driver!.rpc('respondWorkflowTaskCompleted', page(task, 0, [command.startTimer('t0', 60)], true));
    const error = await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted',
      page(task, 2, [command.startTimer('t2', 60)], false)), status.UNAVAILABLE, /missing page 1 of 2/);
    assert.ok(error.metadata.get('grpc-status-details-bin').length > 0, 'the error carries a failure detail');
    assert.deepEqual(await driver!.historyNames('gap'), FIRST_TASK);

    const other = await startAndPoll(driver!, 'never-buffered');
    await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted',
      page(other, 1, [command.completeWorkflow()], false)), status.UNAVAILABLE, /buffer lost/);
    assert.deepEqual(await driver!.historyNames('never-buffered'), FIRST_TASK);

    // The worker can still complete the task in one unpaginated response.
    await driver!.completeWorkflowTask(other, [command.completeWorkflow()]);
    assert.equal((await driver!.historyNames('never-buffered')).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

test('malformed pages are rejected with INVALID_ARGUMENT', async () => {
  await withPagination({ [enableVariable]: 'true' }, ['paging-invalid'], async ([driver]) => {
    const task = await startAndPoll(driver!, 'malformed');
    await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted', page(task, 0, [], true)),
      status.INVALID_ARGUMENT, /at least one command/);
    await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted',
      page(task, 1_024, [command.startTimer('t', 60)], true)), status.INVALID_ARGUMENT, /at most 1024 pages/);
    assert.deepEqual(await driver!.historyNames('malformed'), FIRST_TASK);
  });
});

test('an intermediate page past the per-workflow buffer limit fails the task as REQUEST_TOO_LARGE and terminates the run', async () => {
  await withPagination({ [enableVariable]: 'true', [sizeLimitVariable]: '64' }, ['paging-limit'], async ([driver]) => {
    const task = await startAndPoll(driver!, 'oversized');
    const many = Array.from({ length: 8 }, (_, index) => command.startTimer(`timer-${index}`, 60));
    await expectRpcError(driver!.rpc('respondWorkflowTaskCompleted', page(task, 0, many, true)),
      status.INVALID_ARGUMENT, /per-workflow limit/);
    const events = await driver!.history('oversized');
    assert.deepEqual(eventNames(events), [...FIRST_TASK, 'WORKFLOW_TASK_FAILED', 'WORKFLOW_EXECUTION_TERMINATED']);
    const failed = events[3]!.workflowTaskFailedEventAttributes;
    assert.equal(Number(failed.scheduledEventId), 2);
    assert.equal(Number(failed.startedEventId), 3);
    assert.equal(failed.cause, enums.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_REQUEST_TOO_LARGE);
    assert.equal(failed.identity, 'workflow-worker');
    assert.match(String(failed.failure.message), /per-workflow limit/);
    assert.ok(failed.failure.serverFailureInfo, 'the failure is a server failure');
    const terminated = events[4]!.workflowExecutionTerminatedEventAttributes;
    assert.match(String(terminated.reason), /per-workflow limit/);
    assert.equal(terminated.identity, 'history-service');
    assert.equal((await driver!.describe('oversized')).workflowExecutionInfo.status,
      enums.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    await expectRpcError(driver!.completeWorkflowTask(task, [command.completeWorkflow()]), status.NOT_FOUND);
  });
});

test('an oversized page terminates a child whose start is buffered behind the parent task', async () => {
  await withPagination({ [enableVariable]: 'true', [sizeLimitVariable]: '64' }, ['paging-child'], async ([driver]) => {
    assert.ok(driver);
    await driver.startAndComplete('parent', [command.startChild('child')]);
    await driver.rpc('signalWorkflowExecution', { workflowExecution: { workflowId: 'parent' }, signalName: 'wake' });
    const task = await driver.pollWorkflowTask('parent-queue');
    await driver.harness.service.processDueTimers();
    assert.equal((await driver.historyNames('parent')).at(-1), 'WORKFLOW_TASK_STARTED');
    const many = Array.from({ length: 8 }, (_, index) => command.startTimer(`timer-${index}`, 60));
    await expectRpcError(driver.rpc('respondWorkflowTaskCompleted', page(task, 0, many, true)),
      status.INVALID_ARGUMENT, /per-workflow limit/);
    await driver.harness.service.processDueTimers();
    assert.equal((await driver.historyNames('child')).at(-1), 'WORKFLOW_EXECUTION_TERMINATED');
  });
});

test('per-namespace configuration enables pagination for one namespace only', async () => {
  const config = JSON.stringify({ namespaces: { 'paged-ns': { enabled: true } } });
  await withPagination({ [configVariable]: config }, ['paged-ns', 'plain-ns'], async ([paged, plain]) => {
    assert.equal((await paged!.rpc('describeNamespace', {})).namespaceInfo.capabilities
      .workflowTaskCompletionPagination, true);
    assert.equal((await plain!.rpc('describeNamespace', {})).namespaceInfo.capabilities
      .workflowTaskCompletionPagination, false);

    const pagedTask = await startAndPoll(paged!, 'ns-paged');
    await paged!.rpc('respondWorkflowTaskCompleted', page(pagedTask, 0, [command.startTimer('t0', 60)], true));
    await paged!.rpc('respondWorkflowTaskCompleted', page(pagedTask, 1, [command.completeWorkflow()], false));
    assert.deepEqual((await paged!.historyNames('ns-paged')).slice(3),
      ['WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED', 'WORKFLOW_EXECUTION_COMPLETED']);

    const plainTask = await startAndPoll(plain!, 'ns-plain');
    await expectRpcError(plain!.rpc('respondWorkflowTaskCompleted',
      page(plainTask, 0, [command.startTimer('t0', 60)], true)), status.FAILED_PRECONDITION);
  });
});
