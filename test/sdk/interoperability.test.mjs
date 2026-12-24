import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { launchServer, temporaryDataDirectory } from '../support/server-process.ts';

const require = createRequire(import.meta.url);
const { Worker, NativeConnection, Runtime, DefaultLogger, bundleWorkflowCode } = require('@temporalio/worker');
const { Client, Connection, WithStartWorkflowOperation } = require('@temporalio/client');
const { Context, ApplicationFailure } = require('@temporalio/activity');
const { OperationError, serviceHandler } = require('nexus-rpc');
const { startWorkflow, WorkflowRunOperationHandler } = require('@temporalio/nexus');
const { greetings } = require('./nexus-service');

Runtime.install({ logger: new DefaultLogger('ERROR') });

test('the TypeScript SDK updates schedules without a conflict token', { timeout: 120_000 }, async () => {
  const data = temporaryDataDirectory();
  let server;
  let connection;
  try {
    server = await launchServer({ environment: {}, dataDirectory: data.path });
    connection = await Connection.connect({ address: server.frontendAddress });
    const client = new Client({ connection, namespace: 'default' });
    const handle = await client.schedule.create({
      scheduleId: 'hourly',
      spec: { intervals: [{ every: '1h' }] },
      action: { type: 'startWorkflow', workflowType: 'example', taskQueue: 'schedule-queue' },
      state: { paused: true },
    });
    await handle.update(previous => ({ ...previous, spec: { intervals: [{ every: '2h' }] } }));
    assert.equal((await handle.describe()).spec.intervals[0].every, 7_200_000);
  } finally {
    await connection?.close();
    try { await server?.stop(); }
    finally { data.remove(); }
  }
});

async function withinDeadline(operation, milliseconds) {
  let timer;
  try {
    return await Promise.race([
      operation(),
      new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('SDK workflow checks timed out')), milliseconds); }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

test('the TypeScript SDK runs workflows through the public API', { timeout: 240_000 }, async () => {
  const data = temporaryDataDirectory();
  let server;
  let native;
  let connection;
  try {
    server = await launchServer({ environment: {}, dataDirectory: data.path });
    native = await NativeConnection.connect({ address: server.frontendAddress });
    connection = await Connection.connect({ address: server.frontendAddress });
    const client = new Client({ connection, namespace: 'default' });
    const workflowBundle = await bundleWorkflowCode({
      workflowsPath: fileURLToPath(new URL('./workflows.js', import.meta.url)),
    });
    let activityStarted;
    let activityStopped;
    const started = new Promise(resolve => { activityStarted = resolve; });
    const stopped = new Promise(resolve => { activityStopped = resolve; });
    const worker = await Worker.create({
      connection: native,
      namespace: 'default',
      taskQueue: 'sdk-interoperability',
      workflowBundle,
      activities: {
        async attemptActivity() {
          if (Context.current().info.attempt === 1) {
            throw ApplicationFailure.create({ message: 'Retry once', nextRetryDelay: 100 });
          }
          return 'ok';
        },
        async localEcho(value) { return value; },
        async longActivity() {
          const context = Context.current();
          activityStarted();
          const heartbeat = setInterval(() => context.heartbeat(), 50);
          try {
            context.heartbeat();
            await context.cancelled;
          } finally {
            clearInterval(heartbeat);
            activityStopped();
          }
        },
      },
    });
    const options = workflowId => ({ workflowId, taskQueue: 'sdk-interoperability', workflowExecutionTimeout: '30s' });
    await worker.runUntil(() => withinDeadline(async () => {
      const handle = await client.workflow.start('integration', { ...options('integration'), args: [0] });
      assert.deepEqual(await handle.query('state'), { value: 0, approved: false });
      assert.equal(await handle.executeUpdate('add', { args: [7] }), 7);
      await handle.signal('approve');
      assert.equal(await handle.result(), 'finished');
      const history = await client.workflow.getHandle('integration', handle.firstExecutionRunId).fetchHistory();
      await Worker.runReplayHistory({ workflowBundle }, history, 'integration');

      const updateStart = new WithStartWorkflowOperation('integration', {
        ...options('update-with-start'), args: [0], workflowIdConflictPolicy: 'USE_EXISTING',
      });
      assert.equal(await client.workflow.executeUpdateWithStart('add', {
        startWorkflowOperation: updateStart, args: [7],
      }), 7);
      const updated = await updateStart.workflowHandle();
      await updated.signal('approve');
      assert.equal(await updated.result(), 'finished');

      assert.equal(await client.workflow.execute('localAndTimer', options('local')), 'hello');
      assert.equal(await client.workflow.execute('retryWorkflow', {
        ...options('retry'), retry: { initialInterval: '100ms', maximumAttempts: 2 },
      }), 2);

      const cancelled = await client.workflow.start('cancelFlow', options('cancel'));
      await cancelled.cancel();
      assert.equal(await cancelled.result(), 'cancelled cleanly');

      const signaled = await client.workflow.signalWithStart('signalFlow', {
        ...options('signal-with-start'), signal: 'go', signalArgs: [],
      });
      assert.equal(await signaled.result(), 'signaled');

      const activity = await client.workflow.start('cancelActivity', options('cancel-activity'));
      await started;
      await activity.signal('stop');
      assert.equal(await activity.result(), 'activity cancelled');
      await stopped;
      const activityHistory = await activity.fetchHistory();
      await Worker.runReplayHistory({ workflowBundle }, activityHistory, 'cancel-activity');

      const timer = await client.workflow.start('cancelTimer', options('cancel-timer'));
      assert.equal(await timer.query('state'), 'ready');
      await timer.signal('stop');
      assert.equal(await timer.result(), 'timer cancelled');
      const timerHistory = await timer.fetchHistory();
      await Worker.runReplayHistory({ workflowBundle }, timerHistory, 'cancel-timer');

      const parent = await client.workflow.start('cancelChild', options('cancel-child'));
      let childStarted = false;
      const childDeadline = Date.now() + 15_000;
      while (Date.now() < childDeadline && !childStarted) {
        childStarted = await parent.query('state');
        if (!childStarted) await new Promise(resolve => setTimeout(resolve, 100));
      }
      assert.equal(childStarted, true);
      await parent.signal('stop');
      assert.equal(await parent.result(), 'child cancelled');
      assert.equal((await client.workflow.getHandle('cancel-child-child').describe()).status.name, 'CANCELLED');
      await Worker.runReplayHistory({ workflowBundle }, await parent.fetchHistory(), 'cancel-child');

      const updates = await client.workflow.start('asyncUpdates', options('async-updates'));
      await assert.rejects(updates.executeUpdate('change', { args: [-1] }));
      const changes = await Promise.all([1, 2].map(amount => updates.startUpdate('change', {
        args: [amount], waitForStage: 'ACCEPTED',
      })));
      await updates.signal('stop');
      const results = await Promise.all(changes.map(change => change.result()));
      assert.ok(results.includes(3));
      assert.equal(await updates.result(), 3);
      const updateHistory = await updates.fetchHistory();
      await Worker.runReplayHistory({ workflowBundle }, updateHistory, 'async-updates');
      const firstUpdateCompletion = updateHistory.events.find(event => event.workflowTaskCompletedEventAttributes);
      assert.ok(firstUpdateCompletion);
      const resetUpdates = await connection.workflowService.resetWorkflowExecution({
        namespace: 'default', workflowExecution: { workflowId: 'async-updates', runId: updates.firstExecutionRunId },
        workflowTaskFinishEventId: Number(firstUpdateCompletion.eventId.toString()), reason: 'Exercise update reset', requestId: randomUUID(),
      });
      const resetUpdateHandle = client.workflow.getHandle('async-updates', resetUpdates.runId);
      assert.equal(await resetUpdateHandle.result(), 3);
      await Worker.runReplayHistory({ workflowBundle }, await resetUpdateHandle.fetchHistory(), 'async-updates');

      const original = await client.workflow.start('signalFlow', options('reset-flow'));
      assert.equal(await original.query('state'), false);
      await original.signal('go');
      assert.equal(await original.result(), 'signaled');
      const originalHistory = await original.fetchHistory();
      const firstCompletion = originalHistory.events.find(event => event.workflowTaskCompletedEventAttributes);
      assert.ok(firstCompletion);
      const reset = await connection.workflowService.resetWorkflowExecution({
        namespace: 'default', workflowExecution: { workflowId: 'reset-flow', runId: original.firstExecutionRunId },
        workflowTaskFinishEventId: Number(firstCompletion.eventId.toString()), reason: 'Exercise reset', requestId: randomUUID(),
      });
      const resetHandle = client.workflow.getHandle('reset-flow', reset.runId);
      assert.equal(await resetHandle.result(), 'signaled');
      await Worker.runReplayHistory({ workflowBundle }, await resetHandle.fetchHistory(), 'reset-flow');

      const receiver = await client.workflow.start('externalReceiver', options('external-receiver'));
      assert.equal(await receiver.query('state'), '');
      const sender = await client.workflow.start('externalSender', {
        ...options('external-sender'), args: ['external-receiver'],
      });
      assert.deepEqual(await sender.result(), [true, true]);
      assert.equal(await receiver.result(), 'delivered');
      await Worker.runReplayHistory({ workflowBundle }, await sender.fetchHistory(), 'external-sender');
      await Worker.runReplayHistory({ workflowBundle }, await receiver.fetchHistory(), 'external-receiver');
    }, 120_000));
  } finally {
    await Promise.allSettled([connection?.close(), native?.close()]);
    try {
      if (server) await server.stop();
    } finally {
      data.remove();
    }
  }
});

test('the TypeScript SDK completes synchronous and workflow-backed Nexus operations', { timeout: 180_000 }, async () => {
  const data = temporaryDataDirectory();
  let server;
  let native;
  let connection;
  try {
    server = await launchServer({ environment: {}, dataDirectory: data.path });
    native = await NativeConnection.connect({ address: server.frontendAddress });
    connection = await Connection.connect({ address: server.frontendAddress });
    await connection.operatorService.createNexusEndpoint({
      spec: { name: 'greetings-endpoint', target: { worker: { namespace: 'default', taskQueue: 'sdk-interoperability' } } },
    });
    await connection.workflowService.registerNamespace({
      namespace: 'nexus-caller', workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    const workflowBundle = await bundleWorkflowCode({
      workflowsPath: fileURLToPath(new URL('./workflows.js', import.meta.url)),
    });
    const greetingsReceived = [];
    const worker = await Worker.create({
      connection: native, namespace: 'default', taskQueue: 'sdk-interoperability', workflowBundle,
      nexusServices: [serviceHandler(greetings, {
        async greet(_context, name) {
          greetingsReceived.push(name);
          return `Hello, ${name}`;
        },
        async failSync() {
          throw new OperationError('failed', 'out of inventory', {
            cause: ApplicationFailure.nonRetryable('inventory exhausted', 'InventoryFailure', { remaining: 0 }),
          });
        },
        async cancelSync() {
          throw new OperationError('canceled', 'request canceled');
        },
        greetAsync: new WorkflowRunOperationHandler((context, name) =>
          startWorkflow(context, 'nexusBacking', { workflowId: `nexus-backing-${name}`, args: [name] })),
        wait: new WorkflowRunOperationHandler((context, name) =>
          startWorkflow(context, 'nexusWaitingBacking', { workflowId: `nexus-waiting-${name}`, args: [] })),
        fail: new WorkflowRunOperationHandler((context, name) =>
          startWorkflow(context, 'nexusFailingBacking', { workflowId: `nexus-failing-${name}`, args: [] })),
      })],
    });
    const callerWorker = await Worker.create({
      connection: native, namespace: 'nexus-caller', taskQueue: 'sdk-interoperability', workflowBundle,
    });
    await worker.runUntil(() => callerWorker.runUntil(() => withinDeadline(async () => {
      const client = new Client({ connection, namespace: 'default' });
      const caller = new Client({ connection, namespace: 'nexus-caller' });
      const options = (workflowId, name) => ({ workflowId, taskQueue: 'sdk-interoperability',
        workflowExecutionTimeout: '30s', args: [name] });
      for (const [owner, type, id, name] of [
        [client, 'nexusGreeting', 'nexus-greeting', 'Ada'],
        [client, 'nexusGreetingAsync', 'nexus-greeting-async', 'Grace'],
        [caller, 'nexusGreetingAsync', 'cross-namespace', 'Lin'],
      ]) {
        const handle = await owner.workflow.start(type, options(id, name));
        assert.equal(await handle.result(), `Hello, ${name}`);
        await Worker.runReplayHistory({ workflowBundle }, await handle.fetchHistory(), id);
      }
      assert.deepEqual(greetingsReceived, ['Ada']);
      for (const [operation, state] of [['failSync', 'failed'], ['cancelSync', 'canceled']]) {
        const response = await fetch(`${server.httpUrl}/nexus/namespaces/default/task-queues/sdk-interoperability/nexus-services/greetings/${operation}`, {
          method: 'POST', headers: { 'content-type': 'application/json' }, body: 'null',
          signal: AbortSignal.timeout(30_000),
        });
        assert.equal(response.status, 424);
        assert.equal(response.headers.get('nexus-operation-state'), state);
        const failure = await response.json();
        assert.equal(failure.metadata['unwrap-error'], 'true');
        assert.equal(failure.details.state, state);
        assert.ok(failure.cause.details[state === 'canceled' ? 'canceledFailureInfo' : 'applicationFailureInfo']);
      }
      for (const [owner, callerId, name] of [[client, 'nexus-greeting-async', 'Grace'], [caller, 'cross-namespace', 'Lin']]) {
        const id = `nexus-backing-${name}`;
        const history = await client.workflow.getHandle(id).fetchHistory();
        await Worker.runReplayHistory({ workflowBundle }, history, id);
        // The SDK converts the links between the two histories, so each side names the other's event.
        const callerHistory = await owner.workflow.getHandle(callerId).fetchHistory();
        const scheduled = callerHistory.events.find(event => event.nexusOperationScheduledEventAttributes);
        const started = callerHistory.events.find(event => event.nexusOperationStartedEventAttributes);
        const linked = events => events.flatMap(event => event.links ?? []).map(({ workflowEvent }) =>
          [workflowEvent.namespace, workflowEvent.workflowId, Number(workflowEvent.eventRef.eventId)]);
        assert.deepEqual(linked([started]), [['default', id, 1]]);
        const startEvent = history.events[0];
        const callbackLinks = startEvent.workflowExecutionStartedEventAttributes.completionCallbacks;
        assert.deepEqual(linked([startEvent, ...callbackLinks])[0], [owner.options.namespace, callerId, Number(scheduled.eventId)]);
      }
      for (const [owner, name] of [[client, 'local'], [caller, 'cross']]) {
        const id = `cancel-nexus-${name}`;
        const handle = await owner.workflow.start('cancelNexus', options(id, name));
        let ready = false;
        const deadline = Date.now() + 10_000;
        while (!ready && Date.now() < deadline) {
          ready = await handle.query('state');
          if (!ready) await new Promise(resolve => setTimeout(resolve, 50));
        }
        assert.equal(ready, true);
        await handle.signal('stop');
        assert.equal(await handle.result(), 'nexus cancelled');
        const backing = client.workflow.getHandle(`nexus-waiting-${name}`);
        assert.equal((await backing.describe()).status.name, 'CANCELLED');
        await Worker.runReplayHistory({ workflowBundle }, await handle.fetchHistory(), id);
        await Worker.runReplayHistory({ workflowBundle }, await backing.fetchHistory(), `nexus-waiting-${name}`);
      }
      const failure = await caller.workflow.start('nexusFailure', options('nexus-failure', 'failure'));
      assert.deepEqual(await failure.result(), {
        name: 'NexusOperationFailure', cause: 'ApplicationFailure', type: 'GreetingFailure', details: [{ code: 42 }],
      });
      await Worker.runReplayHistory({ workflowBundle }, await failure.fetchHistory(), 'nexus-failure');
    }, 90_000)));
  } finally {
    await Promise.allSettled([connection?.close(), native?.close()]);
    try {
      if (server) await server.stop();
    } finally {
      data.remove();
    }
  }
});
