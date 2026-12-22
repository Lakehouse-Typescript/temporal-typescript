import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Server, ServerCredentials, status } from '@grpc/grpc-js';
import type { MatchingTaskSnapshot } from '../src/domain.js';
import { TemporalMatchingClient } from '../src/matching/matching-client.js';
import type { MatchingPartitionOwner } from '../src/matching/matching-partition-ownership.js';
import { matchingTaskPartitionIndex } from '../src/matching/task-queue-partitions.js';
import { connectLocalMatchingTaskSync } from '../src/server/matching-role.js';
import type { ServerConfig } from '../src/server/config.js';
import type { ServiceClients } from '../src/server/service-clients.js';
import type { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import type { PrometheusRpcMetrics } from '../src/transport/metrics.js';
import { RpcError } from '../src/transport/grpc.js';
import { matchingServiceDefinition } from '../src/transport/proto-service.js';
import { canUseInProcessInternalCalls, loadGrpcSecurityConfig } from '../src/transport/security.js';

test('local task sync uses the selected owner and preserves remote failover', async () => {
  const server = new Server();
  const received: Buffer[] = [];
  server.addService(matchingServiceDefinition, {
    syncTaskQueueTask(call: { request: { payload: Uint8Array } }, callback: (error: null, response: object) => void) {
      received.push(Buffer.from(call.request.payload));
      callback(null, {});
    },
  });
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(),
      (error, boundPort) => error ? reject(error) : resolve(boundPort));
  });
  const remote = `127.0.0.1:${port}`;
  const local = '127.0.0.1:1';
  const client = new TemporalMatchingClient(remote);
  const snapshot = {
    id: 'task-1', namespaceId: 'namespace', pollNamespaceId: 'namespace', taskQueue: 'queue', kind: 'workflow',
  } as MatchingTaskSnapshot;
  const partitionId = matchingTaskPartitionIndex(snapshot.id);
  const owner = (address: string, partition: number): MatchingPartitionOwner => ({
    address, partitionId: partition, hostId: address, hostName: address, leaseUntil: Number.MAX_SAFE_INTEGER,
  });
  let owners = [owner(local, partitionId), owner(remote, partitionId + 1)];
  client.getTaskQueuePartitionOwners = async () => owners;
  const localPayloads: Buffer[] = [];
  let localError: Error | undefined;
  client.setLocalTaskSync(local, async request => {
    localPayloads.push(Buffer.from(request.payload as Uint8Array));
    if (localError) throw localError;
    return {};
  });
  try {
    await client.syncTaskQueueTask(snapshot);
    assert.equal(localPayloads.length, 1);
    assert.equal(received.length, 0);

    owners = [owner(remote, partitionId)];
    await client.syncTaskQueueTask(snapshot);
    assert.equal(localPayloads.length, 1);
    assert.deepEqual(received[0], localPayloads[0]);

    owners = [owner(local, partitionId), owner(remote, partitionId + 1)];
    localError = new RpcError(status.UNAVAILABLE, 'matching moved');
    await client.syncTaskQueueTask(snapshot);
    assert.equal(received.length, 2);
    assert.deepEqual(received[1], localPayloads[1]);

    localError = new RpcError(status.INVALID_ARGUMENT, 'invalid snapshot');
    await assert.rejects(client.syncTaskQueueTask(snapshot), { code: status.INVALID_ARGUMENT });
    assert.equal(received.length, 2);
  } finally {
    client.close();
    server.forceShutdown();
  }
});

test('local task sync observes the unary deadline when the store stalls', async context => {
  context.mock.timers.enable({ apis: ['setTimeout'] });
  const address = '127.0.0.1:7235';
  const client = new TemporalMatchingClient(address);
  const snapshot = {
    id: 'task-1', namespaceId: 'namespace', pollNamespaceId: 'namespace', taskQueue: 'queue', kind: 'workflow',
  } as MatchingTaskSnapshot;
  client.getTaskQueuePartitionOwners = async () => [{
    address, partitionId: matchingTaskPartitionIndex(snapshot.id), hostId: address, hostName: address,
    leaseUntil: Number.MAX_SAFE_INTEGER,
  }];
  let start!: () => void;
  let finish!: () => void;
  const started = new Promise<void>(resolve => { start = resolve; });
  client.setLocalTaskSync(address, () => new Promise(resolve => {
    finish = () => resolve({});
    start();
  }));
  try {
    const pending = client.syncTaskQueueTask(snapshot);
    const timedOut = assert.rejects(pending, { code: status.DEADLINE_EXCEEDED });
    await started;
    context.mock.timers.tick(9_999);
    context.mock.timers.tick(1);
    await timedOut;
    finish();
  } finally {
    client.close();
  }
});

test('local task sync is connected only for an all-in-one loopback listener', async () => {
  const calls: string[] = [];
  const clients = {
    matchingClient: { setLocalTaskSync: (address: string) => { calls.push(address); } },
  } as unknown as ServiceClients;
  const service = {} as TemporalMatchingRpcService;
  const metrics = {} as PrometheusRpcMetrics;
  for (const [serviceRole, address, advertiseAddress] of [
    ['all', '127.0.0.1:7235', '127.0.0.1:7235'],
    ['all', '[::1]:7235', '[::1]:7235'],
    ['history', '127.0.0.1:7235', '127.0.0.1:7235'],
    ['all', '0.0.0.0:7235', '127.0.0.1:7235'],
    ['all', 'example.com:7235', 'example.com:7235'],
    ['all', '127.0.0.1:7235', '127.0.0.1:7236'],
  ]) {
    const config = { serviceRole, matching: { address, advertiseAddress } } as ServerConfig;
    connectLocalMatchingTaskSync(config, clients, service, metrics);
  }
  assert.deepEqual(calls, ['127.0.0.1:7235', '[::1]:7235']);
});

test('local task sync records the same status and keeps TLS transport enabled', async () => {
  const security = loadGrpcSecurityConfig({});
  assert.equal(canUseInProcessInternalCalls(security), true);
  assert.equal(canUseInProcessInternalCalls({
    ...security, internal: { ...security.internal, outboundTlsEnabled: true },
  }), false);
  assert.equal(canUseInProcessInternalCalls({ ...security, internalAllowedClientNames: ['matching'] }), false);

  const callbacks: Array<() => Promise<object>> = [];
  const clients = {
    matchingClient: { setLocalTaskSync: (_address: string, callback: () => Promise<object>) => { callbacks.push(callback); } },
  } as unknown as ServiceClients;
  const codes: Array<number | undefined> = [];
  const metrics = { begin: () => (code: number | undefined) => { codes.push(code); } } as unknown as PrometheusRpcMetrics;
  let failure = false;
  const service = {
    syncTaskQueueTask: async () => {
      if (failure) throw new RpcError(status.INVALID_ARGUMENT, 'invalid snapshot');
      return {};
    },
  } as unknown as TemporalMatchingRpcService;
  const config = { serviceRole: 'all', matching: {
    address: '127.0.0.1:7235', advertiseAddress: '127.0.0.1:7235',
  } } as ServerConfig;
  connectLocalMatchingTaskSync(config, clients, service, metrics);
  const sync = callbacks[0];
  assert.ok(sync);
  await sync();
  failure = true;
  await assert.rejects(sync(), { code: status.INVALID_ARGUMENT });
  assert.deepEqual(codes, [status.OK, status.INVALID_ARGUMENT]);
});
