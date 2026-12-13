/**
 * A run that the History store terminates because an append pushed it past its History count limit closes like any
 * other terminated run: its parent records CHILD_WORKFLOW_EXECUTION_TERMINATED, and its children's parent close
 * policies are applied. Drives the in-process WorkflowService over SQLite; the store-level contract for every backend
 * is in history-store-contract-limit-termination.test.ts.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { defaultWorkflowHistoryLimits } from '../src/history/workflow-history-limits.js';
import { startInProcessService } from './support/in-process-service.js';
import {
  command,
  enums,
  eventTypeName,
  registerNamespace,
  status,
  WorkflowDriver,
  type RpcResponse,
} from './support/workflow-driver.js';

async function withLimitedService(body: (driver: WorkflowDriver, limitHistoryCount: (countError?: number) => void) => Promise<void>): Promise<void> {
  const harness = await startInProcessService();
  try {
    await registerNamespace(harness, 'ns');
    const limitHistoryCount = (countError?: number): void => {
      harness.store.setWorkflowHistoryLimitsProvider(() => countError === undefined
        ? { ...defaultWorkflowHistoryLimits }
        : { ...defaultWorkflowHistoryLimits, countWarn: countError - 1, countError });
    };
    await body(new WorkflowDriver(harness, 'ns'), limitHistoryCount);
  } finally {
    await harness.close();
  }
}

/** Signals `workflowId` until the store terminates it for exceeding the History count limit. */
async function signalPastHistoryLimit(driver: WorkflowDriver, workflowId: string): Promise<void> {
  for (let index = 0; index < 10; index++) {
    try {
      await driver.rpc('signalWorkflowExecution', {
        workflowExecution: { workflowId }, signalName: 'grow', identity: 'test-client', requestId: `grow-${workflowId}-${index}`,
      });
    } catch (error) {
      assert.equal((error as { code?: number }).code, status.INVALID_ARGUMENT);
      assert.match((error as Error).message, /history count exceeds limit/i);
      return;
    }
  }
  assert.fail(`${workflowId} never reached its History count limit`);
}

async function processDueTasks(driver: WorkflowDriver): Promise<void> {
  for (let round = 0; round < 3; round++) await driver.harness.service.processDueTimers();
}

async function historyLength(driver: WorkflowDriver, workflowId: string): Promise<number> {
  return Number((await driver.describe(workflowId)).workflowExecutionInfo?.historyLength ?? 0);
}

async function workflowStatus(driver: WorkflowDriver, workflowId: string): Promise<number> {
  return Number((await driver.describe(workflowId)).workflowExecutionInfo?.status ?? 0);
}

test('a child terminated for exceeding its History count limit reports CHILD_WORKFLOW_EXECUTION_TERMINATED to its parent', async () => {
  await withLimitedService(async (driver, limitHistoryCount) => {
    const { runId: parentRunId } = await driver.startAndComplete('parent', [command.startChild('child')]);
    await processDueTasks(driver);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('child-queue'), [command.startTimer('wait', 3_600)]);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('parent-queue'), []);

    limitHistoryCount(await historyLength(driver, 'child') + 2);
    await signalPastHistoryLimit(driver, 'child');
    limitHistoryCount();
    assert.equal(await workflowStatus(driver, 'child'), enums.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);

    await processDueTasks(driver);
    const parentEvents = await driver.history('parent', parentRunId);
    const terminated = parentEvents.find(event =>
      eventTypeName(Number(event.eventType)) === 'CHILD_WORKFLOW_EXECUTION_TERMINATED');
    assert.ok(terminated, `the parent recorded the child's termination: ${parentEvents.map(event =>
      eventTypeName(Number(event.eventType))).join(', ')}`);
    const attributes = terminated.childWorkflowExecutionTerminatedEventAttributes as RpcResponse;
    assert.equal(attributes.workflowExecution?.workflowId, 'child');
    assert.equal(eventTypeName(Number(parentEvents.at(-1)?.eventType)), 'WORKFLOW_TASK_SCHEDULED',
      'the parent is given a workflow task to react to the termination');
    const childEvents = await driver.history('child');
    assert.equal(eventTypeName(Number(childEvents.at(-1)?.eventType)), 'WORKFLOW_EXECUTION_TERMINATED');
  });
});

test('a parent terminated for exceeding its History count limit applies its children\'s parent close policies', async () => {
  await withLimitedService(async (driver, limitHistoryCount) => {
    await driver.startAndComplete('parent', [
      command.startChild('child-terminate'),
      command.startChild('child-cancel', { parentClosePolicy: enums.ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL }),
      command.startChild('child-abandon', { parentClosePolicy: enums.ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON }),
    ]);
    await processDueTasks(driver);
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('parent-queue'), [command.startTimer('wait', 3_600)]);
    assert.equal((await driver.historyNames('parent')).filter(name => name === 'CHILD_WORKFLOW_EXECUTION_STARTED').length, 3);

    limitHistoryCount(await historyLength(driver, 'parent') + 2);
    await signalPastHistoryLimit(driver, 'parent');
    limitHistoryCount();
    assert.equal(await workflowStatus(driver, 'parent'), enums.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);

    await processDueTasks(driver);
    const terminatedChild = await driver.history('child-terminate');
    assert.equal(eventTypeName(Number(terminatedChild.at(-1)?.eventType)), 'WORKFLOW_EXECUTION_TERMINATED');
    assert.equal(terminatedChild.at(-1)?.workflowExecutionTerminatedEventAttributes?.identity, 'parent-close');
    assert.ok((await driver.historyNames('child-cancel')).includes('WORKFLOW_EXECUTION_CANCEL_REQUESTED'),
      'the REQUEST_CANCEL child is asked to cancel');
    assert.equal(await workflowStatus(driver, 'child-abandon'), enums.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING,
      'the ABANDON child keeps running');
  });
});
