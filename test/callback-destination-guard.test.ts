import assert from 'node:assert/strict';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import { after, before, test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService, type InProcessService, type RpcResponse } from './support/in-process-service.js';

const { CommandType } = temporal.api.enums.v1;
const namespace = 'callbacks';

let receiver: Server;
let receiverPort = 0;
const received: string[] = [];

before(async () => {
  receiver = createServer((request: IncomingMessage, response) => {
    received.push(request.url ?? '');
    request.resume();
    request.on('end', () => response.writeHead(200).end());
  });
  await new Promise<void>(resolve => receiver.listen(0, '127.0.0.1', resolve));
  receiverPort = (receiver.address() as { port: number }).port;
});

after(() => new Promise<void>(resolve => receiver.close(() => resolve())));

async function withCallbackAllowList<T>(addresses: string, run: () => Promise<T>): Promise<T> {
  const previous = {
    addresses: process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES,
    insecure: process.env.TEMPORAL_CALLBACK_ALLOW_INSECURE,
  };
  process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES = addresses;
  process.env.TEMPORAL_CALLBACK_ALLOW_INSECURE = 'true';
  try {
    return await run();
  } finally {
    for (const [name, value] of [
      ['TEMPORAL_CALLBACK_ALLOWED_ADDRESSES', previous.addresses],
      ['TEMPORAL_CALLBACK_ALLOW_INSECURE', previous.insecure],
    ] as const) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}

function startWithCallback(harness: InProcessService, workflowId: string, url: string): Promise<RpcResponse> {
  return harness.rpc('startWorkflowExecution', {
    namespace, workflowId, workflowType: { name: 'callbacks' }, taskQueue: { name: workflowId },
    requestId: workflowId, identity: 'test', completionCallbacks: [{ nexus: { url } }],
  });
}

/** Completes the workflow, runs one background pass, and returns the workflow's callback info. */
async function completeAndDeliver(harness: InProcessService, workflowId: string, runId: string): Promise<RpcResponse> {
  const task = await harness.rpc('pollWorkflowTaskQueue', { namespace, taskQueue: { name: workflowId }, identity: 'worker' });
  await harness.rpc('respondWorkflowTaskCompleted', {
    namespace, taskToken: task.taskToken, identity: 'worker',
    commands: [{
      commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
      completeWorkflowExecutionCommandAttributes: { result: { payloads: [] } },
    }],
  });
  await harness.service.processDueTimers();
  const description = await harness.rpc('describeWorkflowExecution', { namespace, execution: { workflowId, runId } });
  const callbacks = (description.callbacks ?? []) as RpcResponse[];
  assert.equal(callbacks.length, 1);
  return callbacks[0]!;
}

test('a wildcard allow-list rule never reaches loopback, by IP literal or by hostname', async () => {
  const harness = await startInProcessService();
  try {
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    await withCallbackAllowList('*', async () => {
      await assert.rejects(startWithCallback(harness, 'literal', `http://127.0.0.1:${receiverPort}/literal`),
        /non-public address/);
      await assert.rejects(startWithCallback(harness, 'mapped', `http://[::ffff:127.0.0.1]:${receiverPort}/mapped`),
        /non-public address/);

      // A hostname passes validation, but delivery resolves it and refuses the loopback answer.
      const started = await startWithCallback(harness, 'hostname', `http://localhost:${receiverPort}/hostname`);
      const callback = await completeAndDeliver(harness, 'hostname', started.runId);
      assert.equal(callback.state, temporal.api.enums.v1.CallbackState.CALLBACK_STATE_FAILED);
      assert.match(String(callback.lastAttemptFailure?.message ?? ''), /non-public address/);
    });
    assert.deepEqual(received, []);
  } finally {
    await harness.close();
  }
});

test('an allow-list rule that names the host exactly may reach a private address', async () => {
  const harness = await startInProcessService();
  received.length = 0;
  try {
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    await withCallbackAllowList('127.0.0.1:*,localhost:*', async () => {
      const literal = await startWithCallback(harness, 'exact-literal', `http://127.0.0.1:${receiverPort}/exact-literal`);
      const hostname = await startWithCallback(harness, 'exact-hostname', `http://localhost:${receiverPort}/exact-hostname`);
      await completeAndDeliver(harness, 'exact-literal', literal.runId);
      await completeAndDeliver(harness, 'exact-hostname', hostname.runId);
    });
    assert.deepEqual(received.sort(), ['/exact-hostname', '/exact-literal']);
  } finally {
    await harness.close();
  }
});
