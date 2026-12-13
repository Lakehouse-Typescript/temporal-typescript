/**
 * Measures two things, by default over an in-process server with in-memory SQLite:
 *
 * 1. Throughput: workflows per second for a workflow that runs one activity and completes,
 *    driven by concurrent pollers over gRPC.
 * 2. Scaling with history length: the latency of a workflow task completion as a workflow's
 *    history grows, which shows whether per-operation cost depends on history size.
 *
 * Run with `npx tsx bench/workflow-throughput.ts [workflows] [concurrency]`. With BENCH_BACKEND set to sqlite,
 * postgres or mysql it starts the server (`src/server.ts`) in its own process on that store instead, as the e2e tests
 * do: postgres and mysql create a fresh database from TEMPORAL_TEST_POSTGRES_URL or TEMPORAL_TEST_MYSQL_URL and drop
 * it afterwards. BENCH_SERVER_NODE_OPTIONS is passed to that process as NODE_OPTIONS.
 */
import { performance } from 'node:perf_hooks';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from '../test/support/in-process-service.js';
import {
  availableBackends, launchServer, type RpcResponse, temporaryDataDirectory, workflowClient,
} from '../test/support/server-process.js';

interface BenchTarget {
  readonly description: string;
  rpc(methodName: string, request: Record<string, unknown>): Promise<RpcResponse>;
  close(): Promise<void>;
}

async function benchTarget(backendName = process.env.BENCH_BACKEND): Promise<BenchTarget> {
  if (!backendName) {
    const harness = await startInProcessService();
    return { description: 'in-process server, in-memory SQLite', rpc: harness.rpc, close: harness.close };
  }
  const backend = availableBackends().find(candidate => candidate.name === backendName);
  if (!backend) {
    throw new Error(`BENCH_BACKEND=${backendName} is not available: use sqlite, or postgres or mysql with ` +
      'TEMPORAL_TEST_POSTGRES_URL or TEMPORAL_TEST_MYSQL_URL set');
  }
  const directory = temporaryDataDirectory();
  const environment = await backend.environment(directory.path);
  const server = await launchServer({
    // BENCH_SERVER_NODE_OPTIONS reaches the server, e.g. `--cpu-prof --cpu-prof-dir=<directory>` to profile it.
    environment: { ...environment, ...(process.env.BENCH_SERVER_NODE_OPTIONS ? { NODE_OPTIONS: process.env.BENCH_SERVER_NODE_OPTIONS } : {}) },
    dataDirectory: directory.path, ...(backend.startupTimeoutMs ? { startupTimeoutMs: backend.startupTimeoutMs } : {}),
  });
  const client = workflowClient(server.frontendAddress);
  return {
    description: `server process, ${backendName}`,
    rpc: (methodName, request) => client.call(methodName, request, 30_000),
    close: async () => {
      client.close();
      await server.stop();
      await backend.release?.(environment);
      directory.remove();
    },
  };
}

const { CommandType } = temporal.api.enums.v1;
const namespace = 'bench';

function percentile(values: number[], fraction: number): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * fraction))] ?? 0;
}

async function runWorkflow(harness: BenchTarget, id: string, latencies: number[]): Promise<void> {
  const queue = `queue-${id}`;
  await harness.rpc('startWorkflowExecution', {
    namespace, workflowId: id, workflowType: { name: 'bench' }, taskQueue: { name: queue }, requestId: id, identity: 'bench',
  });
  const poll = (taskQueue: string, method: string) =>
    harness.rpc(method, { namespace, taskQueue: { name: taskQueue }, identity: 'bench-worker' });
  const first = await poll(queue, 'pollWorkflowTaskQueue');
  let started = performance.now();
  await harness.rpc('respondWorkflowTaskCompleted', {
    namespace, taskToken: first.taskToken, identity: 'bench-worker',
    commands: [{
      commandType: CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      scheduleActivityTaskCommandAttributes: {
        activityId: 'a', activityType: { name: 'bench' }, taskQueue: { name: `${queue}-activities` },
        startToCloseTimeout: { seconds: 30 },
      },
    }],
  });
  latencies.push(performance.now() - started);
  const activity = await poll(`${queue}-activities`, 'pollActivityTaskQueue');
  await harness.rpc('respondActivityTaskCompleted', {
    namespace, taskToken: activity.taskToken, identity: 'bench-worker', result: { payloads: [] },
  });
  const second = await poll(queue, 'pollWorkflowTaskQueue');
  started = performance.now();
  await harness.rpc('respondWorkflowTaskCompleted', {
    namespace, taskToken: second.taskToken, identity: 'bench-worker',
    commands: [{
      commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
      completeWorkflowExecutionCommandAttributes: { result: { payloads: [] } },
    }],
  });
  latencies.push(performance.now() - started);
}

async function throughput(harness: BenchTarget, workflows: number, concurrency: number): Promise<void> {
  const latencies: number[] = [];
  let next = 0;
  const started = performance.now();
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (next < workflows) {
      const index = next++;
      await runWorkflow(harness, `wf-${index}`, latencies);
    }
  }));
  const seconds = (performance.now() - started) / 1000;
  console.log(`throughput: ${workflows} workflows in ${seconds.toFixed(2)}s = ${(workflows / seconds).toFixed(1)} workflows/s ` +
    `(concurrency ${concurrency}); workflow task completion p50 ${percentile(latencies, 0.5).toFixed(1)}ms ` +
    `p99 ${percentile(latencies, 0.99).toFixed(1)}ms`);
}

async function historyScaling(harness: BenchTarget, checkpoints: number[]): Promise<void> {
  const workflowId = 'long-history';
  const queue = 'long-history-queue';
  await harness.rpc('startWorkflowExecution', {
    namespace, workflowId, workflowType: { name: 'bench' }, taskQueue: { name: queue }, requestId: workflowId, identity: 'bench',
  });
  let events = 3;
  for (const target of checkpoints) {
    // Each round adds a signal, WorkflowTaskScheduled/Started/Completed and a marker: about 5 events.
    const samples: number[] = [];
    while (events < target) {
      const task = await harness.rpc('pollWorkflowTaskQueue', { namespace, taskQueue: { name: queue }, identity: 'bench-worker' });
      const started = performance.now();
      await harness.rpc('respondWorkflowTaskCompleted', {
        namespace, taskToken: task.taskToken, identity: 'bench-worker',
        commands: [{
          commandType: CommandType.COMMAND_TYPE_RECORD_MARKER,
          recordMarkerCommandAttributes: { markerName: 'bench' },
        }],
      });
      samples.push(performance.now() - started);
      await harness.rpc('signalWorkflowExecution', {
        namespace, workflowExecution: { workflowId }, signalName: 'tick', identity: 'bench',
      });
      events += 5;
    }
    const recent = samples.slice(-20);
    console.log(`history ~${target} events: workflow task completion median ${percentile(recent, 0.5).toFixed(2)}ms`);
  }
}

const workflows = Number(process.argv[2] ?? 200);
const concurrency = Number(process.argv[3] ?? 16);
const harness = await benchTarget();
console.log(harness.description);
try {
  await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
  await throughput(harness, workflows, concurrency);
  await historyScaling(harness, [100, 500, 1_000, 2_000]);
} finally {
  await harness.close();
}
