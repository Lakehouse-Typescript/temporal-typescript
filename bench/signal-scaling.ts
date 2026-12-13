/**
 * Measures how the cost of one SignalWorkflowExecution depends on history length, through the History service on
 * in-memory SQLite and without the gRPC server. The workflow has a workflow task pending, so every measured signal
 * appends exactly one event and the history grows by one per signal.
 *
 * Run with `npx tsx bench/signal-scaling.ts [samples per point]`.
 */
import { performance } from 'node:perf_hooks';
import { startInProcessService } from '../test/support/in-process-service.js';
import { command, registerNamespace, WorkflowDriver } from '../test/support/workflow-driver.js';

const CHECKPOINTS = [100, 1_000, 2_000, 4_000];
const samples = Number(process.argv[2] ?? 21);
const yieldToEventLoop = () => new Promise(resolve => setImmediate(resolve));

const harness = await startInProcessService();
try {
  await registerNamespace(harness, 'bench');
  const driver = new WorkflowDriver(harness, 'bench');
  await driver.startAndComplete('signalled', [command.startTimer('wait', 86_400)]);
  let sent = 0;
  const signal = () => driver.rpc('signalWorkflowExecution', {
    workflowExecution: { workflowId: 'signalled' }, signalName: 'tick', identity: 'bench', requestId: `signal-${sent++}`,
  });
  for (const checkpoint of CHECKPOINTS) {
    while (sent < checkpoint) {
      await signal();
      // Lets the shard lease renew between signals.
      if (sent % 50 === 0) await yieldToEventLoop();
    }
    const times: number[] = [];
    for (let sample = 0; sample < samples; sample++) {
      const started = performance.now();
      await signal();
      times.push(performance.now() - started);
      await yieldToEventLoop();
    }
    times.sort((left, right) => left - right);
    console.log(`~${checkpoint} events: median ${times[Math.floor(times.length / 2)]!.toFixed(2)} ms per signal`);
  }
} finally {
  await harness.close();
}
