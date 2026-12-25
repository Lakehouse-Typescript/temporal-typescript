import assert from 'node:assert/strict';
import { waitForFrontend } from '../../docs/wait-for-frontend.mjs';
import { createRequire } from 'node:module';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { availableBackends, launchServer, reserveServerAddresses, temporaryDataDirectory } from '../support/server-process.ts';

const require = createRequire(import.meta.url);
const { Worker, NativeConnection, Runtime, DefaultLogger, bundleWorkflowCode } = require('@temporalio/worker');
const { Client, Connection } = require('@temporalio/client');

Runtime.install({ logger: new DefaultLogger('ERROR') });

async function waitForWorkerPoll(connection, taskQueue, since) {
  const deadline = Date.now() + 60_000;
  let lastError;
  while (Date.now() < deadline) {
    try {
      const response = await connection.withDeadline(Math.min(deadline, Date.now() + 5_000), () =>
        connection.workflowService.describeTaskQueue({ namespace: 'default', taskQueue: { name: taskQueue }, taskQueueType: 1 }));
      if ((response.pollers ?? []).some(poller => {
        const time = poller.lastAccessTime;
        return Number(time?.seconds?.toString() ?? 0) * 1000 + Number(time?.nanos ?? 0) / 1e6 > since;
      })) return;
    } catch (error) {
      lastError = error;
    }
    await delay(250);
  }
  throw new Error('Worker did not resume polling after the server restarted', { cause: lastError });
}

for (const backend of availableBackends()) {
  test(`an accepted update survives a server crash on ${backend.name}`, { timeout: 240_000 }, async () => {
    const data = temporaryDataDirectory();
    const addresses = await reserveServerAddresses();
    let environment;
    let server;
    let connection;
    let native;
    let worker;
    let running;
    try {
      environment = await backend.environment(data.path);
      const launch = () => launchServer({
        environment, dataDirectory: data.path, addresses,
        ...(backend.startupTimeoutMs ? { startupTimeoutMs: backend.startupTimeoutMs } : {}),
      });
      const bundle = await bundleWorkflowCode({
        workflowsPath: fileURLToPath(new URL('./workflows.js', import.meta.url)),
        logger: new DefaultLogger('ERROR'),
      });
      const connect = async () => {
        await waitForFrontend(Connection, { address: addresses.frontendAddress });
        native = await NativeConnection.connect({ address: addresses.frontendAddress });
        connection = await Connection.connect({ address: addresses.frontendAddress });
        worker = await Worker.create({
          connection: native, namespace: 'default', taskQueue: 'restart-updates', workflowBundle: bundle,
          shutdownGraceTime: '1s', shutdownForceTime: '5s', stickyQueueScheduleToStartTimeout: '1s',
        });
        running = worker.run();
        void running.catch(() => undefined);
        return new Client({ connection, namespace: 'default' });
      };
      server = await launch();
      let client = await connect();
      const handle = await client.workflow.start('durableUpdate', {
        workflowId: 'durable-update', taskQueue: 'restart-updates', workflowExecutionTimeout: '60s',
      });
      const update = await handle.startUpdate('change', { args: [7], waitForStage: 'ACCEPTED' });
      const updateId = update.updateId;
      const runId = handle.firstExecutionRunId;
      await server.stop('SIGKILL');
      server = undefined;
      const restartTime = Date.now();
      server = await launch();
      // Let the existing worker reconnect before draining its polls.
      await waitForWorkerPoll(connection, 'restart-updates', restartTime);
      worker.shutdown();
      await running.catch(() => undefined);
      await Promise.allSettled([connection.close(), native.close()]);
      connection = native = worker = running = undefined;

      client = await connect();
      const restored = client.workflow.getHandle('durable-update', runId);
      await restored.signal('stop');
      assert.equal(await restored.getUpdateHandle(updateId).result(), 7);
      assert.equal(await restored.result(), 7);
    } finally {
      worker?.shutdown();
      await running?.catch(() => undefined);
      await Promise.allSettled([connection?.close(), native?.close()]);
      if (server) await server.stop();
      if (environment) await backend.release?.(environment);
      data.remove();
    }
  });
}
