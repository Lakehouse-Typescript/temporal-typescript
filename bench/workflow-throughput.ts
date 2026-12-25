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
 * it afterwards. BENCH_MATCHING_BACKEND=postgres also uses a separate PostgreSQL
 * database for Matching. BENCH_SERVER_COMPILED=1 runs the built server, or BENCH_SERVER_ENTRY when supplied.
 * BENCH_SERVER_NODE_OPTIONS is passed to the server as NODE_OPTIONS. TEMPORAL_CLI_DYNAMIC_CONFIG accepts a JSON
 * array of CLI key=value overrides.
 */
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from '../test/support/in-process-service.js';
import { createFreshDatabase, type FreshDatabase } from '../test/sql-test-databases.js';
import {
  availableBackends, launchServer, type RpcResponse, temporaryDataDirectory, workflowClient,
} from '../test/support/server-process.js';

interface BenchTarget {
  readonly description: string;
  rpc(methodName: string, request: Record<string, unknown>): Promise<RpcResponse>;
  close(): Promise<void>;
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Could not allocate a loopback port');
  await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  return address.port;
}

async function temporalCliTarget(): Promise<BenchTarget> {
  const configured: unknown = JSON.parse(process.env.TEMPORAL_CLI_DYNAMIC_CONFIG ?? '[]');
  if (!Array.isArray(configured) || configured.length > 100 || configured.some(value =>
    typeof value !== 'string' || value.length > 4096 || !/^[A-Za-z][A-Za-z0-9_.-]*=.+$/.test(value))) {
    throw new Error('TEMPORAL_CLI_DYNAMIC_CONFIG must be a JSON array of key=value strings');
  }
  const overrides = configured as string[];
  const directory = temporaryDataDirectory();
  const port = await freePort();
  const child = spawn(process.env.TEMPORAL_CLI ?? 'temporal', [
    'server', 'start-dev', '--headless', '--ip', '127.0.0.1', '--port', String(port),
    '--db-filename', join(directory.path, 'temporal.sqlite'),
    ...overrides.flatMap(value => ['--dynamic-config-value', value]),
  ], { stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  let processError: Error | undefined;
  child.stdout.on('data', chunk => { output = (output + String(chunk)).slice(-8_192); });
  child.stderr.on('data', chunk => { output = (output + String(chunk)).slice(-8_192); });
  child.on('error', error => { processError = error; });
  const exited = new Promise<void>(resolve => child.once('close', () => resolve()));
  const stopOnExit = () => { child.kill('SIGTERM'); };
  process.once('exit', stopOnExit);
  const client = workflowClient(`127.0.0.1:${port}`);
  const close = async () => {
    client.close();
    child.kill('SIGTERM');
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([exited, new Promise<void>(resolve => {
      timer = setTimeout(() => { child.kill('SIGKILL'); resolve(); }, 5_000);
    })]);
    if (timer !== undefined) clearTimeout(timer);
    await exited;
    process.off('exit', stopOnExit);
    directory.remove();
  };
  try {
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      if (processError || child.exitCode !== null || child.signalCode !== null) {
        throw new Error(`Temporal CLI exited during startup\n${output}`, { cause: processError });
      }
      try {
        await client.call('describeNamespace', { namespace: 'default' }, 1_000);
        return {
          description: `Temporal CLI dev server, SQLite${overrides.length ? ', custom dynamic configuration' : ''}`,
          rpc: (methodName, request) => client.call(methodName, request, 30_000),
          close,
        };
      } catch {
        await delay(250);
      }
    }
    throw new Error(`Temporal CLI did not become ready\n${output}`);
  } catch (error) {
    await close();
    throw error;
  }
}

async function benchTarget(backendName = process.env.BENCH_BACKEND): Promise<BenchTarget> {
  if (backendName === 'temporal-cli') return temporalCliTarget();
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
  let environment: Record<string, string> = {};
  let matchingDatabase: FreshDatabase | undefined;
  const release = async () => {
    try { await matchingDatabase?.drop(); }
    finally {
      try { await backend.release?.(environment); }
      finally { directory.remove(); }
    }
  };
  let server: Awaited<ReturnType<typeof launchServer>>;
  try {
    environment = await backend.environment(directory.path);
    if (process.env.BENCH_MATCHING_BACKEND) {
      if (backendName !== 'postgres' || process.env.BENCH_MATCHING_BACKEND !== 'postgres') {
        throw new Error('BENCH_MATCHING_BACKEND=postgres requires BENCH_BACKEND=postgres');
      }
      matchingDatabase = await createFreshDatabase('postgres');
      environment.TEMPORAL_MATCHING_PERSISTENCE_DRIVER = 'postgres';
      environment.TEMPORAL_MATCHING_DATABASE_URL = matchingDatabase.url;
    }
    server = await launchServer({
      // CPU profiling uses process arguments because Node does not accept it in NODE_OPTIONS.
      environment: {
        ...environment,
        ...(process.env.BENCH_SERVER_NODE_OPTIONS ? { NODE_OPTIONS: process.env.BENCH_SERVER_NODE_OPTIONS } : {}),
        ...(process.env.TEMPORAL_QUERY_PROFILE_PATH ? { TEMPORAL_QUERY_PROFILE_PATH: process.env.TEMPORAL_QUERY_PROFILE_PATH } : {}),
        ...(process.env.TEMPORAL_SQLITE_PROFILE_DIR ? { TEMPORAL_SQLITE_PROFILE_DIR: process.env.TEMPORAL_SQLITE_PROFILE_DIR } : {}),
      },
      dataDirectory: directory.path, ...(backend.startupTimeoutMs ? { startupTimeoutMs: backend.startupTimeoutMs } : {}),
      ...(process.env.BENCH_SERVER_COMPILED === '1'
        ? { serverEntry: process.env.BENCH_SERVER_ENTRY ?? 'dist/server.js' }
        : {}),
      ...(process.env.BENCH_SERVER_CPU_PROFILE_DIR
        ? { cpuProfileDirectory: process.env.BENCH_SERVER_CPU_PROFILE_DIR }
        : {}),
    });
  } catch (error) {
    await release();
    throw error;
  }
  const client = workflowClient(server.frontendAddress);
  return {
    description: `server process, ${backendName}${matchingDatabase ? ' history and matching' : ''}`,
    rpc: (methodName, request) => client.call(methodName, request, 30_000),
    close: async () => {
      client.close();
      try { await server.stop(); }
      finally { await release(); }
    },
  };
}

const { CommandType } = temporal.api.enums.v1;
const namespace = 'bench';

let rateLimitRetries = 0;

async function retryRateLimits(
  target: BenchTarget, methodName: string, request: Record<string, unknown>,
): Promise<RpcResponse> {
  const deadline = performance.now() + 30_000;
  let backoff = 50;
  while (true) {
    try {
      return await target.rpc(methodName, request);
    } catch (error) {
      if ((error as { code?: number }).code !== 8 || performance.now() + backoff >= deadline) throw error;
      rateLimitRetries++;
      if (process.env.BENCH_DEBUG_EMPTY_POLLS && rateLimitRetries <= 5) {
        console.error(`Retrying ${methodName} after gRPC rate limit`);
      }
      await delay(Math.ceil(backoff * (0.5 + Math.random())));
      backoff = Math.min(backoff * 2, 1_000);
    }
  }
}

function percentile(values: number[], fraction: number): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * fraction))] ?? 0;
}

async function pollTask(
  harness: BenchTarget,
  taskQueue: string,
  method: 'pollWorkflowTaskQueue' | 'pollActivityTaskQueue',
): Promise<RpcResponse> {
  const deadline = performance.now() + 90_000;
  let emptyPolls = 0;
  while (performance.now() < deadline) {
    try {
      const task = await harness.rpc(method, { namespace, taskQueue: { name: taskQueue }, identity: 'bench-worker' });
      if (task.taskToken instanceof Uint8Array && task.taskToken.byteLength > 0) return task;
      if (process.env.BENCH_DEBUG_EMPTY_POLLS && emptyPolls++ < 5) {
        console.error(`Empty ${method} on ${taskQueue}: ${Object.keys(task).join(',')}`);
      }
      await delay(10);
    } catch (error) {
      const code = (error as { code?: number }).code;
      if (code !== 1 && code !== 4) throw error;
      if (process.env.BENCH_DEBUG_EMPTY_POLLS && emptyPolls++ < 5) {
        console.error(`Retrying ${method} on ${taskQueue} after gRPC status ${code}`);
      }
      await delay(10);
    }
  }
  throw new Error(`Timed out waiting for ${method} on ${taskQueue}`);
}

async function runWorkflow(harness: BenchTarget, id: string, latencies: number[], followUps: number[]): Promise<void> {
  const queue = `queue-${id}`;
  await harness.rpc('startWorkflowExecution', {
    namespace, workflowId: id, workflowType: { name: 'bench' }, taskQueue: { name: queue }, requestId: id, identity: 'bench',
  });
  const poll = (taskQueue: string, method: 'pollWorkflowTaskQueue' | 'pollActivityTaskQueue') =>
    pollTask(harness, taskQueue, method);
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
  const completed = performance.now();
  const second = await poll(queue, 'pollWorkflowTaskQueue');
  followUps.push(performance.now() - completed);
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
  const followUps: number[] = [];
  let next = 0;
  const started = performance.now();
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (next < workflows) {
      const index = next++;
      await runWorkflow(harness, `wf-${index}`, latencies, followUps);
    }
  }));
  const seconds = (performance.now() - started) / 1000;
  console.log(`throughput: ${workflows} workflows in ${seconds.toFixed(2)}s = ${(workflows / seconds).toFixed(1)} workflows/s ` +
    `(concurrency ${concurrency}); workflow task completion p50 ${percentile(latencies, 0.5).toFixed(1)}ms ` +
    `p99 ${percentile(latencies, 0.99).toFixed(1)}ms`);
  console.log(`activity completion reply to next workflow task: p50 ${percentile(followUps, 0.5).toFixed(1)}ms ` +
    `p99 ${percentile(followUps, 0.99).toFixed(1)}ms`);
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
      const task = await pollTask(harness, queue, 'pollWorkflowTaskQueue');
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
if (!Number.isSafeInteger(workflows) || workflows < 1 || !Number.isSafeInteger(concurrency) || concurrency < 1) {
  throw new Error('Workflow count and concurrency must be positive integers');
}
const target = await benchTarget();
const harness: BenchTarget = {
  description: target.description,
  rpc: (methodName, request) => retryRateLimits(target, methodName, request),
  close: () => target.close(),
};
console.log(harness.description);
try {
  try {
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
  } catch (error) {
    if ((error as { code?: number }).code !== 6) throw error;
  }
  await throughput(harness, workflows, concurrency);
  if (rateLimitRetries > 0) console.log(`Retried ${rateLimitRetries} rate-limited requests`);
  if (!process.env.BENCH_THROUGHPUT_ONLY) await historyScaling(harness, [100, 500, 1_000, 2_000]);
} finally {
  await harness.close();
}
