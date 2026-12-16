import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';
import {
  maximumWorkflowTaskRetryIntervalMs,
  workflowTaskStartToCloseTimeout,
} from '../src/history/workflow-task-retry-timeout.js';
import { startInProcessService } from './support/in-process-service.js';
import {
  command, durationMs, registerNamespace, seconds, timestampMs, withDriver, WorkflowDriver,
} from './support/workflow-driver.js';

async function verifyRetries(driver: WorkflowDriver, maxIntervalMs: number): Promise<void> {
  const workflowId = 'retry-timeout';
  const queue = 'retry-timeout-queue';
  const runId = await driver.start(workflowId, { taskQueue: queue, workflowTaskTimeout: seconds(10) });
  const namespaceId = driver.harness.store.getNamespaceByName(driver.namespace)!.id;

  let queuedTimeout: number | undefined;
  for (let attempt = 1; attempt <= 6; attempt++) {
    const task = await driver.pollWorkflowTask(queue);
    assert.equal(Number(task.attempt), attempt);
    const scheduledEventId = Number(task.startedEventId) - 1;
    const scheduled = task.history.events.find((event: { eventId: unknown }) => Number(event.eventId) === scheduledEventId);
    assert.ok(scheduled?.workflowTaskScheduledEventAttributes);
    const timeout = durationMs(scheduled.workflowTaskScheduledEventAttributes.startToCloseTimeout);
    if (queuedTimeout !== undefined) assert.equal(timeout, queuedTimeout, 'queued and started timeouts agree');
    const backoff = attempt <= 3 ? 0 : Math.min(maxIntervalMs, 5_000 * 2 ** (attempt - 4));
    assert.ok(timeout >= 10_000 + backoff * 0.8 && timeout <= 10_000 + backoff,
      `attempt ${attempt} has timeout ${timeout}ms`);

    const timer = driver.harness.store.getTaskState({ namespaceId, workflowId, runId }, scheduledEventId, 'timeout', 'workflow-task');
    assert.ok(timer);
    assert.equal(timer.availableAt - timestampMs(task.startedTime), timeout);

    if (attempt === 6) {
      await driver.completeWorkflowTask(task, [command.completeWorkflow()]);
    } else {
      await driver.rpc('respondWorkflowTaskFailed', { taskToken: task.taskToken, cause: 1 });
      const queued = (await driver.history(workflowId, runId)).at(-1)!;
      queuedTimeout = durationMs(queued.workflowTaskScheduledEventAttributes.startToCloseTimeout);
    }
  }
}

test('repeated workflow task failures extend the scheduled and durable start-to-close timeout', async () => {
  await withDriver('workflow-task-retry-timeout', driver => verifyRetries(driver, 600_000));
});

test('workflow task retry timeout honors the global dynamic maximum', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'temporal-task-retry-'));
  const path = join(directory, 'config.yaml');
  const config = new WorkflowTaskCompletionPaginationConfigProvider();
  let harness: Awaited<ReturnType<typeof startInProcessService>> | undefined;
  try {
    writeFileSync(path, 'history.workflowTaskRetryMaxInterval:\n  - value: 6s\n');
    config.watch(path);
    harness = await startInProcessService(undefined, { workflowTaskCompletionPaginationConfigProvider: config });
    await registerNamespace(harness, 'retry-cap');
    await verifyRetries(new WorkflowDriver(harness, 'retry-cap'), 6_000);
  } finally {
    await harness?.close();
    config.close();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('retry jitter is stable per task and spreads across runs', () => {
  const key = { namespaceId: 'namespace', workflowId: 'workflow', runId: 'run' };
  const base = { seconds: 10, nanos: 999_000_000 };
  const timeout = workflowTaskStartToCloseTimeout(base, key, 5, 4);
  assert.deepEqual(workflowTaskStartToCloseTimeout(base, key, 5, 4), timeout);
  assert.ok(durationMs(timeout) >= 14_999 && durationMs(timeout) <= 15_999);
  const values = new Set(Array.from({ length: 50 }, (_, index) =>
    durationMs(workflowTaskStartToCloseTimeout(base, { ...key, runId: `run-${index}` }, 5, 4))));
  assert.ok(values.size > 1);
  assert.deepEqual(workflowTaskStartToCloseTimeout(base, key, 5, 3), base);
});

test('an uncapped retry interval grows beyond the default and stays within the supported duration', () => {
  const key = { namespaceId: 'namespace', workflowId: 'workflow', runId: 'run' };
  const base = { seconds: 10, nanos: 0 };
  const capped = durationMs(workflowTaskStartToCloseTimeout(base, key, 5, 20));
  const uncapped = durationMs(workflowTaskStartToCloseTimeout(base, key, 5, 20, 0));
  const maximum = durationMs(workflowTaskStartToCloseTimeout(base, key, 5, 1_000, 0));
  assert.ok(uncapped > capped);
  assert.ok(maximum >= 10_000 + maximumWorkflowTaskRetryIntervalMs * 0.8);
  assert.ok(maximum <= 10_000 + maximumWorkflowTaskRetryIntervalMs);
  assert.deepEqual(workflowTaskStartToCloseTimeout({}, key, 5, 1), { seconds: 0, nanos: 0 });
});

test('sub-millisecond workflow task timeouts round durable deadlines up', async () => {
  await withDriver('workflow-task-fractional-timeout', async driver => {
    const workflowId = 'fractional-timeout';
    const runId = await driver.start(workflowId, { workflowTaskTimeout: { seconds: 10, nanos: 500_000 } });
    const task = await driver.pollWorkflowTask(`${workflowId}-queue`);
    const scheduled = task.history.events.find((event: { eventId: unknown }) => Number(event.eventId) === 2);
    assert.equal(durationMs(scheduled.workflowTaskScheduledEventAttributes.startToCloseTimeout), 10_000.5);
    const namespaceId = driver.harness.store.getNamespaceByName(driver.namespace)!.id;
    const timer = driver.harness.store.getTaskState({ namespaceId, workflowId, runId }, 2, 'timeout', 'workflow-task');
    assert.ok(timer);
    assert.equal(timer.availableAt - timestampMs(task.startedTime), 10_001);
    await driver.harness.service.refreshWorkflowTasks({ namespaceId, execution: { workflowId, runId } });
    const refreshed = driver.harness.store.getTaskState({ namespaceId, workflowId, runId }, 2, 'timeout', 'workflow-task');
    assert.ok(refreshed);
    assert.equal(refreshed.availableAt, timer.availableAt);
  });
});
