/**
 * Run with `node --import tsx bench/update-history-scaling.ts`. Seed completed Updates directly in
 * SQLite, then time sticky worker polls, task completions and completed Update lookups separately over gRPC.
 * Seeding, signaling and the initial non-sticky poll are outside the timed intervals.
 * A marker-only control separates Update decoding from history length.
 */
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { EventType, historyEvent } from '../src/history/events.js';
import { command, enums, withDriver } from '../test/support/workflow-driver.js';

const warmup = 10;
const samples = 75;
const namespace = 'update-scaling';

await withDriver(namespace, async driver => {
  const { store } = driver.harness;
  const namespaceId = store.getNamespaceByName(namespace)!.id;
  for (const [updates, markers] of [[0, 0], [0, 6_000], [1_000, 0], [3_000, 0]] as const) {
    const workflowId = `history-${updates}-${markers}`;
    const { runId, taskQueue } = await driver.startAndComplete(workflowId, []);
    const key = { namespaceId, workflowId, runId };
    const start = store.getWorkflow(key)!.nextEventId;
    const events: Uint8Array[] = [];
    for (let i = 0; i < updates; i++) {
      const meta = { updateId: `update-${i}` };
      const acceptedEventId = start + events.length;
      events.push(historyEvent(acceptedEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
        'workflowExecutionUpdateAcceptedEventAttributes', {
          protocolInstanceId: meta.updateId, acceptedRequest: { meta, input: { name: 'rename' } },
        }));
      events.push(historyEvent(acceptedEventId + 1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
        'workflowExecutionUpdateCompletedEventAttributes', { meta, acceptedEventId, outcome: { success: {} } }));
    }
    for (let i = 0; i < markers; i++) {
      events.push(historyEvent(start + events.length, EventType.EVENT_TYPE_MARKER_RECORDED,
        'markerRecordedEventAttributes', { markerName: 'tick' }));
    }
    if (events.length) store.appendHistory(key, events);

    const sticky = { name: taskQueue + '-sticky', kind: enums.TaskQueueKind.TASK_QUEUE_KIND_STICKY, normalName: taskQueue };
    const extra = { stickyAttributes: { workerTaskQueue: sticky, scheduleToStartTimeout: { seconds: 30 } } };
    const polls: number[] = [];
    const completions: number[] = [];
    const lookups: number[] = [];
    for (let i = 0; i < warmup + samples; i++) {
      await driver.rpc('signalWorkflowExecution', {
        workflowExecution: { workflowId, runId }, signalName: 'wake', requestId: `signal-${i}`,
      });
      const pollStart = performance.now();
      const task = i === 0 ? await driver.pollWorkflowTask(taskQueue)
        : await driver.pollWorkflowTask(sticky.name, { taskQueue: sticky });
      if (i >= warmup) polls.push(performance.now() - pollStart);
      if (i > 0) assert.equal(Number(task.history.events[0].eventId), Number(task.previousStartedEventId) + 1);
      const started = performance.now();
      await driver.completeWorkflowTask(task, [command.recordMarker('bench')], extra);
      if (i >= warmup) completions.push(performance.now() - started);
      if (updates > 0) {
        const updateId = `update-${(i * 137) % updates}`;
        const lookupStart = performance.now();
        const result = await driver.rpc('pollWorkflowExecutionUpdate', {
          updateRef: { workflowExecution: { workflowId, runId }, updateId },
        });
        if (i >= warmup) lookups.push(performance.now() - lookupStart);
        assert.equal(result.updateRef.updateId, updateId);
        assert.ok(result.outcome?.success);
      }
    }
    // Each round adds a signal, three workflow task events and a marker.
    assert.equal(store.getWorkflow(key)!.nextEventId, start + events.length + 5 * (warmup + samples));
    console.log(`${updates} completed updates, ${markers} markers`);
    for (const [label, times] of Object.entries({ polls, completions, lookups })) {
      if (!times.length) continue;
      times.sort((a, b) => a - b);
      const percentile = (p: number) => times[Math.ceil(p * samples) - 1]!.toFixed(2);
      console.log(`  ${label}: p50 ${percentile(0.5)} ms, p95 ${percentile(0.95)} ms`);
    }
  }
});
