/**
 * Measures how the SQLite History store's append cost depends on history length, without the gRPC server and
 * pollers in between (whose scheduling noise hides store costs). Each workflow task is appended as the History
 * service appends it: its Scheduled and Started events (started by a versioned worker) first, then its Completed
 * event (with a deployment version) as a batch of its own. The measured append is the Completed one, which makes
 * the store re-index the run's worker-versioning search attributes.
 *
 * Run with `npx tsx bench/store-append-scaling.ts [samples per point]`.
 */
import { performance } from 'node:perf_hooks';
import { EventType, historyEvent } from '../src/history/events.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';

const BASE_TIME = 1_700_000_000_000;
const CHECKPOINTS = [100, 500, 1_000, 2_000, 4_000];
const samples = Number(process.argv[2] ?? 40);

function workflowTask(firstEventId: number, n: number): Uint8Array[] {
  const time = BASE_TIME + firstEventId * 1_000;
  const buildId = `build-${n % 7}`;
  return [
    historyEvent(firstEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {
      taskQueue: { name: 'bench-queue' }, startToCloseTimeout: { seconds: 10 }, attempt: 1,
    }, time),
    historyEvent(firstEventId + 1, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
      scheduledEventId: firstEventId, workerVersion: { buildId, useVersioning: true },
    }, time),
    historyEvent(firstEventId + 2, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 'workflowTaskCompletedEventAttributes', {
      scheduledEventId: firstEventId,
      startedEventId: firstEventId + 1,
      binaryChecksum: `checksum-${n % 5}`,
      deploymentVersion: { deploymentName: 'bench', buildId },
      versioningBehavior: 2,
    }, time),
  ];
}

const yieldToEventLoop = () => new Promise(resolve => setImmediate(resolve));

const store = new SQLiteEventStore(':memory:', 'bench-cluster');
try {
  const namespace = store.ensureNamespace({
    id: 'bench-namespace', name: 'bench', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: BASE_TIME,
  });
  const key = { namespaceId: namespace.id, workflowId: 'bench-workflow', runId: 'bench-run' };
  store.startWorkflow({
    ...key,
    requestId: 'bench-request',
    workflowType: 'bench',
    taskQueue: 'bench-queue',
    startedAt: BASE_TIME,
    events: [historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: 'bench' }, taskQueue: { name: 'bench-queue' },
    }, BASE_TIME)],
    taskScheduledEventId: 1,
    scheduleWorkflowTask: false,
  });
  let nextEventId = 2;
  let tasks = 0;
  for (const checkpoint of CHECKPOINTS) {
    while (nextEventId + 3 <= checkpoint) {
      const events = workflowTask(nextEventId, tasks++);
      store.appendHistory(key, events.slice(0, 2));
      store.appendHistory(key, events.slice(2));
      nextEventId += 3;
      // Lets the store's shard-lease renewal run, as it would between requests.
      await yieldToEventLoop();
    }
    const durations: number[] = [];
    for (let sample = 0; sample < samples; sample++) {
      await yieldToEventLoop();
      const events = workflowTask(nextEventId, tasks++);
      store.appendHistory(key, events.slice(0, 2));
      const started = performance.now();
      store.appendHistory(key, events.slice(2));
      durations.push(performance.now() - started);
      nextEventId += 3;
    }
    durations.sort((a, b) => a - b);
    const median = durations[Math.floor(durations.length / 2)]!;
    console.log(`history ~${checkpoint} events: append of a WorkflowTaskCompleted median ${median.toFixed(2)}ms`);
  }
} finally {
  store.close();
}
