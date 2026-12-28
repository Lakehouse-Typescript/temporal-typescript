/**
 * Run with node --import tsx bench/activity-heartbeat-scaling.ts [samples].
 * Keep an activity running while other activities finish. Seed their History
 * outside the timed loop, then send heartbeats and describe the workflow over loopback gRPC.
 */
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { EventType, historyEvent } from '../src/history/events.js';
import { temporal } from '../src/temporal-proto.js';
import { command, decodePayloads, jsonPayloads, seconds, withDriver } from '../test/support/workflow-driver.js';

const samples = Number(process.argv[2] ?? 51);
assert.ok(Number.isSafeInteger(samples) && samples > 0);
const warmup = 5;
const namespace = 'heartbeat-scaling';

await withDriver(namespace, async driver => {
  const { store } = driver.harness;
  const workflowId = 'heartbeat';
  const { runId } = await driver.startAndComplete(workflowId, [command.scheduleActivity('running', {
    scheduleToCloseTimeout: seconds(600), startToCloseTimeout: seconds(600), heartbeatTimeout: seconds(60),
  })]);
  const key = { namespaceId: store.getNamespaceByName(namespace)!.id, workflowId, runId };
  const task = await driver.pollActivityTask('activity-queue');
  assert.equal(task.activityId, 'running');
  const methods = [
    ['recordActivityTaskHeartbeat', { taskToken: task.taskToken }],
    ['recordActivityTaskHeartbeatById', { workflowId, runId, activityId: task.activityId }],
    ['describeWorkflowExecution', { execution: { workflowId, runId } }],
  ] as const;
  let seeded = 0;
  let heartbeats = 0;
  for (const count of [0, 100, 1_000, 3_000]) {
    const next = store.getWorkflow(key)!.nextEventId;
    const events: Uint8Array[] = [];
    while (seeded < count) {
      const scheduledEventId = next + events.length;
      events.push(historyEvent(scheduledEventId, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        'activityTaskScheduledEventAttributes', { activityId: `done-${seeded++}`, activityType: { name: 'work' } }));
      events.push(historyEvent(scheduledEventId + 1, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED,
        'activityTaskStartedEventAttributes', { scheduledEventId, attempt: 1 }));
      events.push(historyEvent(scheduledEventId + 2, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
        'activityTaskCompletedEventAttributes', { scheduledEventId, startedEventId: scheduledEventId + 1 }));
    }
    if (events.length) store.appendHistory(key, events);

    for (const [method, target] of methods) {
      const times: number[] = [];
      for (let i = -warmup; i < samples; i++) {
        const request = method === 'describeWorkflowExecution' ? target : { ...target, details: jsonPayloads(++heartbeats) };
        const start = performance.now();
        const result = await driver.rpc(method, request);
        if (i >= 0) times.push(performance.now() - start);
        if (method === 'describeWorkflowExecution') {
          assert.equal(Number(result.workflowExecutionInfo.historyLength), next + events.length - 1);
          assert.equal(result.pendingActivities.length, 1);
          assert.equal(result.pendingActivities[0].activityId, 'running');
          assert.deepEqual(decodePayloads(result.pendingActivities[0].heartbeatDetails), [heartbeats]);
        } else {
          assert.equal(result.cancelRequested, false);
        }
      }
      const saved = store.getActivityHeartbeat(key, Number(task.scheduledEventId));
      assert.ok(saved);
      assert.deepEqual(decodePayloads(temporal.api.common.v1.Payloads.decode(saved.details)), [heartbeats]);
      assert.equal(store.getWorkflow(key)!.nextEventId, next + events.length);
      times.sort((a, b) => a - b);
      const percentile = (p: number) => times[Math.ceil(p * samples) - 1]!.toFixed(3);
      console.log(`${count} completed activities, ${method}: p50 ${percentile(0.5)} ms, p95 ${percentile(0.95)} ms`);
    }
  }
});
