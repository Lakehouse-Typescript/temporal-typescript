import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { availableBackends, launchServer, reserveServerAddresses, temporaryDataDirectory } from '../support/server-process.ts';

const require = createRequire(import.meta.url);
const { Worker, NativeConnection, Runtime, DefaultLogger, bundleWorkflowCode } = require('@temporalio/worker');
const { Client, Connection } = require('@temporalio/client');

Runtime.install({ logger: new DefaultLogger('ERROR') });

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
      worker.shutdown();
      await running.catch(() => undefined);
      await Promise.allSettled([connection.close(), native.close()]);
      connection = native = worker = running = undefined;

      server = await launch();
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
