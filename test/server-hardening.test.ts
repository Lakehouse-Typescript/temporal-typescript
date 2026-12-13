import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import {
  launchServer,
  temporaryDataDirectory,
  workflowClient,
  type ServerProcess,
} from './support/server-process.js';
import { replicationRequestPath, signReplicationRequest } from '../src/transport/replication-auth.js';

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      server.close(() => {
        if (address && typeof address === 'object') resolve(address.port);
        else reject(new Error('Unable to allocate a test port'));
      });
    });
  });
}

function sqliteEnvironment(dataDirectory: string): Record<string, string> {
  return {
    TEMPORAL_PERSISTENCE_DRIVER: 'sqlite',
    TEMPORAL_DATABASE: join(dataDirectory, 'temporal.sqlite'),
  };
}

test('refuses to start with a malformed port instead of binding a random one', async () => {
  const data = temporaryDataDirectory();
  try {
    await assert.rejects(launchServer({
      dataDirectory: data.path,
      environment: { ...sqliteEnvironment(data.path), TEMPORAL_HTTP_PORT: '72a3' },
      startupTimeoutMs: 30_000,
    }), /TEMPORAL_HTTP_PORT/);
  } finally {
    data.remove();
  }
});

describe('server process hardening', () => {
  const data = temporaryDataDirectory();
  const replicationSecret = 'r'.repeat(40);
  let httpPort = 0;
  let server: ServerProcess | undefined;

  before(async () => {
    httpPort = await freePort();
    server = await launchServer({
      dataDirectory: data.path,
      environment: {
        ...sqliteEnvironment(data.path),
        TEMPORAL_HTTP_PORT: String(httpPort),
        TEMPORAL_REPLICATION_SHARED_SECRET: replicationSecret,
        TEMPORAL_NEXUS_CALLBACK_RPS_PER_NAMESPACE: '1',
        TEMPORAL_NEXUS_CALLBACK_BURST_PER_NAMESPACE: '2',
        TEMPORAL_SHUTDOWN_TIMEOUT: '20s',
      },
    });
    const client = workflowClient(server.frontendAddress);
    try {
      await client.call('registerNamespace', { namespace: 'hardening', workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    } finally {
      client.close();
    }
  });

  after(async () => {
    await server?.stop('SIGKILL');
    data.remove();
  });

  test('rejects unsigned and replayed replication requests before applying them', async () => {
    const url = `http://127.0.0.1:${httpPort}${replicationRequestPath}`;
    const unsigned = await fetch(url, { method: 'POST', body: '{}', headers: { 'content-type': 'application/json' } });
    assert.equal(unsigned.status, 401);
    const body = JSON.stringify({ senderClusterName: 'east', snapshotSequence: 1 });
    const headers = { 'content-type': 'application/json', ...signReplicationRequest(replicationSecret, 'east', body) };
    const first = await fetch(url, { method: 'POST', body, headers });
    assert.equal(first.status, 400, 'a signed but incomplete snapshot passes authentication and fails validation');
    const replay = await fetch(url, { method: 'POST', body, headers });
    assert.equal(replay.status, 401);
    const mismatched = JSON.stringify({ senderClusterName: 'west', snapshotSequence: 1, snapshot: {} });
    const relabeled = await fetch(url, {
      method: 'POST',
      body: mismatched,
      headers: { 'content-type': 'application/json', ...signReplicationRequest(replicationSecret, 'east', mismatched) },
    });
    assert.equal(relabeled.status, 401, 'the envelope sender must match the signed sender');
  });

  test('rate limits Nexus callbacks per namespace and caps their size', async () => {
    const url = `http://127.0.0.1:${httpPort}/namespaces/callback-ns/nexus/callback`;
    const tooLarge = await fetch(url, { method: 'POST', body: Buffer.alloc(1024 * 1024 + 1) });
    assert.equal(tooLarge.status, 413);
    let limited: Response | undefined;
    for (let attempt = 0; attempt < 5 && !limited; attempt += 1) {
      const response = await fetch(url, { method: 'POST', body: '{}' });
      await response.arrayBuffer();
      if (response.status === 429) limited = response;
    }
    assert.ok(limited, 'callbacks beyond the namespace burst are rejected');
    assert.ok(Number(limited.headers.get('retry-after')) >= 1);
    const other = await fetch(`http://127.0.0.1:${httpPort}/namespaces/other-ns/nexus/callback`, { method: 'POST', body: '{}' });
    assert.notEqual(other.status, 429, 'other namespaces have their own budget');
  });

  test('answers an in-flight long poll and exits 0 promptly on SIGTERM', async () => {
    const client = workflowClient(server!.frontendAddress);
    const startedAt = Date.now();
    const poll = client.call('pollWorkflowTaskQueue', {
      namespace: 'hardening',
      taskQueue: { name: 'shutdown-tq' },
      identity: 'shutdown-test',
    }, 70_000);
    await new Promise(resolve => setTimeout(resolve, 1_000));
    const exitCode = server!.stop('SIGTERM');
    const response = await poll.then(value => ({ value }), (error: unknown) => ({ error }));
    client.close();
    assert.ok(!('error' in response), `the poll completes instead of failing: ${String((response as { error?: unknown }).error)}`);
    assert.equal(response.value.taskToken?.length ?? 0, 0, 'an empty poll response tells the worker to poll again');
    assert.equal(await exitCode, 0, server!.output().slice(-2_000));
    assert.ok(Date.now() - startedAt < 30_000, 'shutdown does not wait for the 50 s poll timeout');
  });
});
