/**
 * Run with node --import tsx bench/activity-scheduling-scaling.ts [samples].
 * Seed history in SQLite, then schedule, poll and finish one activity per round
 * through loopback gRPC. Each round reuses the previous activity ID. Measure
 * sticky workflow polls, workflow task completions and the full round separately.
 */
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { EventType, historyEvent } from '../src/history/events.js';
import { command, enums, withDriver } from '../test/support/workflow-driver.js';

const samples = Number(process.argv[2] ?? 31);
assert.ok(Number.isSafeInteger(samples) && samples > 0);
const warmup = 8;
const namespace = 'activity-scheduling';

await withDriver(namespace, async driver => {
  const { store } = driver.harness;
  const namespaceId = store.getNamespaceByName(namespace)!.id;
  for (const [completed, open] of [[0, 0], [1_000, 0], [3_000, 0], [0, 1_000]] as const) {
    const workflowId = `chain-${completed}-${open}`;
    const { runId, taskQueue } = await driver.startAndComplete(workflowId, []);
    const key = { namespaceId, workflowId, runId };
    const start = store.getWorkflow(key)!.nextEventId;
    const events: Uint8Array[] = [];
    for (let i = 0; i < completed + open; i++) {
      const scheduledEventId = start + events.length;
      events.push(historyEvent(scheduledEventId, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        'activityTaskScheduledEventAttributes', { activityId: `seed-${i}`, activityType: { name: 'work' } }));
      if (i >= completed) {
        continue;
      }
      events.push(historyEvent(scheduledEventId + 1, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED,
        'activityTaskStartedEventAttributes', { scheduledEventId, attempt: 1 }));
      events.push(historyEvent(scheduledEventId + 2, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
        'activityTaskCompletedEventAttributes', { scheduledEventId, startedEventId: scheduledEventId + 1 }));
    }
    if (events.length) {
      store.appendHistory(key, events);
    }
    const sticky = { name: taskQueue + '-sticky', kind: enums.TaskQueueKind.TASK_QUEUE_KIND_STICKY, normalName: taskQueue };
    const extra = { stickyAttributes: { workerTaskQueue: sticky, scheduleToStartTimeout: { seconds: 30 } } };
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId, runId }, signalName: 'wake', requestId: 'first',
    });
    const polls: number[] = [];
    const completions: number[] = [];
    const rounds: number[] = [];
    for (let i = -warmup; i < samples; i++) {
      const roundStart = performance.now();
      const task = i === -warmup ? await driver.pollWorkflowTask(taskQueue)
        : await driver.pollWorkflowTask(sticky.name, { taskQueue: sticky });
      if (i >= 0) {
        polls.push(performance.now() - roundStart);
        assert.equal(Number(task.history.events[0].eventId), Number(task.previousStartedEventId) + 1);
      }
      const commands = [command.scheduleActivity('next')];
      const started = performance.now();
      await driver.completeWorkflowTask(task, commands, extra);
      if (i >= 0) {
        completions.push(performance.now() - started);
      }
      const activity = await driver.pollActivityTask('activity-queue');
      assert.equal(activity.activityId, 'next');
      assert.equal(Number(activity.scheduledEventId), Number(task.startedEventId) + 2);
      await driver.rpc('respondActivityTaskCompleted', { taskToken: activity.taskToken, result: { payloads: [] } });
      if (i >= 0) {
        rounds.push(performance.now() - roundStart);
      }
    }
    console.log(`Seeded ${completed} completed and ${open} open activities`);
    for (const [label, times] of Object.entries({ polls, completions, rounds })) {
      times.sort((a, b) => a - b);
      const percentile = (p: number) => times[Math.ceil(p * samples) - 1]!.toFixed(3);
      console.log(`  ${label}: p50 ${percentile(0.5)} ms, p95 ${percentile(0.95)} ms`);
    }
  }
});
