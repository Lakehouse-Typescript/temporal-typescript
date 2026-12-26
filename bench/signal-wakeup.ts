/**
 * Time SignalWorkflowExecution when it must schedule a task on an idle workflow.
 * Run with node --import tsx bench/signal-wakeup.ts [samples]. Set
 * TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES=0 to measure uncached reads.
 */
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { decodeHistoryEvent } from '../src/history/events.js';
import { markerEvent } from '../test/support/history-contract-fixtures.js';
import { startInProcessService } from '../test/support/in-process-service.js';
import { durationMs, registerNamespace, WorkflowDriver } from '../test/support/workflow-driver.js';

const samples = Number(process.argv[2] ?? 21);
assert.ok(Number.isSafeInteger(samples) && samples > 0);
const harness = await startInProcessService();
try {
  await registerNamespace(harness, 'bench');
  const driver = new WorkflowDriver(harness, 'bench');
  const namespaceId = harness.store.getNamespaceByName(driver.namespace)!.id;
  for (const count of [100, 4_000, 10_000]) {
    const workflowId = `idle-${count}`;
    const { runId, taskQueue } = await driver.startAndComplete(workflowId, [], {
      workflowTaskTimeout: { seconds: 30, nanos: 500_000 },
    });
    const key = { namespaceId, workflowId, runId };
    const next = harness.store.getWorkflow(key)!.nextEventId;
    // Seed the history outside the timed loop. Each subsequent poll and completion
    // returns the workflow to idle before the next signal.
    harness.store.appendHistory(key, Array.from({ length: count - next + 1 }, (_, i) => markerEvent(next + i, Date.now())));
    const times: number[] = [];
    for (let i = -3; i < samples; i++) {
      const started = performance.now();
      await driver.rpc('signalWorkflowExecution', {
        workflowExecution: { workflowId, runId }, signalName: 'tick', requestId: `signal-${i}`,
      });
      if (i >= 0) times.push(performance.now() - started);
      const scheduled = harness.store.getWorkflow(key)!.nextEventId - 1;
      const event = decodeHistoryEvent(harness.store.getHistoryEvent(key, scheduled)!);
      assert.equal(durationMs(event.workflowTaskScheduledEventAttributes?.startToCloseTimeout), 30_000.5);
      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(Number(task.startedEventId), scheduled + 1);
      await driver.completeWorkflowTask(task);
    }
    times.sort((a, b) => a - b);
    console.log(`~${count} events: median ${times[Math.floor(samples / 2)]!.toFixed(3)} ms per wake-up signal`);
  }
} finally {
  await harness.close();
}
