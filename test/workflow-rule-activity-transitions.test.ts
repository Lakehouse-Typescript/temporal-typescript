import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';
import { startInProcessService } from './support/in-process-service.js';
import { command, registerNamespace, WorkflowDriver } from './support/workflow-driver.js';

async function withRules(body: (driver: WorkflowDriver) => Promise<void>, forbidVisibilityLookup = false): Promise<void> {
  const config = new WorkflowTaskCompletionPaginationConfigProvider();
  config.workflowRulesApisEnabledForNamespace = () => true;
  const harness = await startInProcessService(store => new Proxy(store, {
    get(target, property, receiver) {
      if (forbidVisibilityLookup && property === 'countWorkflows') {
        return () => { throw new Error('Rule matching must use the current execution state'); };
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  }), { workflowTaskCompletionPaginationConfigProvider: config });
  try {
    await registerNamespace(harness, 'rule-transitions');
    await body(new WorkflowDriver(harness, 'rule-transitions'));
  } finally {
    await harness.close();
  }
}

async function scheduleCharge(driver: WorkflowDriver, workflowId: string): Promise<void> {
  await driver.start(workflowId);
  const task = await driver.pollWorkflowTask(`${workflowId}-queue`);
  await driver.completeWorkflowTask(task, [command.scheduleActivity('charge', {
    activityType: { name: 'charge' },
    retryPolicy: { initialInterval: { nanos: 10_000_000 }, backoffCoefficient: 2, maximumAttempts: 5 },
  })]);
}

async function createPauseRule(driver: WorkflowDriver, predicate: string): Promise<void> {
  await driver.rpc('createWorkflowRule', {
    spec: { id: 'pause-charge', activityStart: { predicate }, actions: [{ activityPause: {} }] },
  });
}

async function unpauseCharge(driver: WorkflowDriver, workflowId: string): Promise<void> {
  await driver.rpc('unpauseActivity', { execution: { workflowId }, id: 'charge' });
}

async function waitForCharge(driver: WorkflowDriver) {
  const deadline = Date.now() + 5_000;
  do {
    const task = await driver.pollActivityTaskOrNone('activity-queue');
    if (task) return task;
  } while (Date.now() < deadline);
  throw new Error('Timed out waiting for the charge activity');
}

async function waitForPausedCharge(driver: WorkflowDriver, workflowId: string): Promise<void> {
  const deadline = Date.now() + 5_000;
  do {
    assert.equal(await driver.pollActivityTaskOrNone('activity-queue'), undefined);
    if ((await driver.describe(workflowId)).pendingActivities[0]?.paused) return;
  } while (Date.now() < deadline);
  throw new Error('Timed out waiting for the charge activity to pause');
}

test('a matching rule pauses the first attempt again after an unpause', async () => {
  await withRules(async driver => {
    await createPauseRule(driver, "ActivityType = 'charge'");
    await scheduleCharge(driver, 'first');
    await waitForPausedCharge(driver, 'first');
    await unpauseCharge(driver, 'first');
    await waitForPausedCharge(driver, 'first');

    await driver.rpc('deleteWorkflowRule', { ruleId: 'pause-charge' });
    await unpauseCharge(driver, 'first');
    assert.equal(Number((await driver.pollActivityTask('activity-queue')).attempt), 1);
  });
});

test('retry dispatch evaluates rules against the next attempt', async () => {
  await withRules(async driver => {
    await createPauseRule(driver, "ActivityType = 'charge' AND Attempts >= 2");
    await scheduleCharge(driver, 'retry');
    const first = await driver.pollActivityTask('activity-queue');
    assert.equal(Number(first.attempt), 1);
    const fail = (taskToken: Uint8Array) => driver.rpc('respondActivityTaskFailed', {
      taskToken, failure: { message: 'retry', applicationFailureInfo: { type: 'Transient' } },
    });
    await fail(first.taskToken);
    await waitForPausedCharge(driver, 'retry');
    await unpauseCharge(driver, 'retry');
    await waitForPausedCharge(driver, 'retry');
    await driver.rpc('deleteWorkflowRule', { ruleId: 'pause-charge' });
    await unpauseCharge(driver, 'retry');
    assert.equal(Number((await waitForCharge(driver)).attempt), 2);
  });
});

test('an unstarted activity can match a scalar StartedTime comparison', async () => {
  await withRules(async driver => {
    await createPauseRule(driver, "StartedTime < '2000-01-01T00:00:00Z'");
    await scheduleCharge(driver, 'unstarted');
    await waitForPausedCharge(driver, 'unstarted');
  });
});

test('rule visibility predicates use the current workflow state without a visibility lookup', async () => {
  await withRules(async driver => {
    await driver.rpc('createWorkflowRule', {
      spec: {
        id: 'pause-filtered',
        visibilityQuery: "WorkflowId = 'filtered' AND WorkflowType = 'test-workflow' AND ExecutionStatus = 'Running'" +
          " AND StartTime NOT BETWEEN '1970-01-01T00:00:00Z' AND '2000-01-01T00:00:00Z'",
        activityStart: { predicate: "ActivityType = 'charge'" },
        actions: [{ activityPause: {} }],
      },
    });
    await scheduleCharge(driver, 'filtered');
    await waitForPausedCharge(driver, 'filtered');
    await scheduleCharge(driver, 'other');
    assert.equal(Number((await waitForCharge(driver)).attempt), 1);
  }, true);
});

test('unsupported last-failure operators leave the activity available for retry', async () => {
  await withRules(async driver => {
    const fail = (taskToken: Uint8Array) => driver.rpc('respondActivityTaskFailed', {
      taskToken, failure: { message: 'retry', applicationFailureInfo: { type: 'Transient' } },
    });
    await createPauseRule(driver, "LastFailure = 'retry'");
    await scheduleCharge(driver, 'equality');
    await fail((await waitForCharge(driver)).taskToken);
    assert.equal(Number((await waitForCharge(driver)).attempt), 2);

    await driver.rpc('deleteWorkflowRule', { ruleId: 'pause-charge' });
    await createPauseRule(driver, "LastFailure CONTAINS 'retry'");
    await scheduleCharge(driver, 'contains');
    await fail((await waitForCharge(driver)).taskToken);
    await waitForPausedCharge(driver, 'contains');
  });
});
