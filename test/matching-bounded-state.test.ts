import assert from 'node:assert/strict';
import type { Client } from '@grpc/grpc-js';
import { status } from '@grpc/grpc-js';
import { test } from 'node:test';
import { TemporalMatchingService } from '../src/matching/matching-service.js';
import { MatchingTaskQueueChangeNotifier } from '../src/matching/task-queue-change-notifier.js';
import { TemporalMatchingClient } from '../src/matching/matching-client.js';
import {
  applyWorkerDeploymentTaskQueueProjection,
  parseProtoWireFields,
} from '../src/matching/worker-deployment-user-data.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import type { AsyncMatchingTaskStore } from '../src/matching/matching-task-store.js';
import type { TemporalHistoryClient } from '../src/history/history-client.js';

test('worker poll cancellations still cancel in-flight polls but are evicted afterwards', () => {
  const service = new TemporalMatchingService({} as never, 50_000);
  const inFlight = service.workerPollCancellation('namespace', 'queue', 1, 'worker-a', () => false, 'instance-a');
  const unrelated = service.workerPollCancellation('namespace', 'queue', 1, 'worker-b', () => false);
  service.cancelWorkerPolls('namespace', ['queue'], [1], 'worker-a', 'instance-a');
  assert.equal(inFlight(), true);
  assert.equal(unrelated(), false);
  const startedAfterCancellation = service.workerPollCancellation('namespace', 'queue', 1, 'worker-a', () => false);
  assert.equal(startedAfterCancellation(), false);

  for (let index = 0; index < 500; index += 1) {
    service.cancelWorkerPolls('namespace', ['queue'], [1], `departed-${index}`);
  }
  assert.ok(service.retainedWorkerPollShutdownCount > 500);
  const shutdowns = (service as unknown as {
    workerPollShutdowns: Map<string, { cancelledAtMonotonicMs: number }>;
  }).workerPollShutdowns;
  for (const shutdown of shutdowns.values()) shutdown.cancelledAtMonotonicMs = Number.NEGATIVE_INFINITY;
  service.cancelWorkerPolls('namespace', ['queue'], [1], 'last');
  assert.equal(service.retainedWorkerPollShutdownCount, 1);
  // Evicting the record never resurrects a cancellation for a poll that started after it.
  assert.equal(startedAfterCancellation(), false);
});

test('task queue change versions are evicted after they expire even if never read again', () => {
  const notifier = new MatchingTaskQueueChangeNotifier();
  for (let index = 0; index < 200; index += 1) notifier.notify('namespace', `sticky-${index}`);
  assert.equal(notifier.trackedQueueCount, 200);
  assert.equal(notifier.getVersion('namespace', 'sticky-7'), 1);
  const versions = (notifier as unknown as { versions: Map<string, { expiresAt: number }> }).versions;
  for (const version of versions.values()) version.expiresAt = Number.NEGATIVE_INFINITY;
  notifier.notify('namespace', 'active');
  assert.equal(notifier.trackedQueueCount, 1);
  assert.equal(notifier.getVersion('namespace', 'active'), 1);
  notifier.close();
});

test('worker command dispatch waits for the full server-side timeout', async () => {
  const target = '127.0.0.1:7255';
  const matchingClient = new TemporalMatchingClient(target);
  const internals = matchingClient as unknown as {
    clients: Map<string, Client>;
    getTaskQueuePartitionOwners: () => Promise<unknown[]>;
  };
  internals.clients.get(target)?.close();
  let deadline = 0;
  internals.clients.set(target, {
    makeUnaryRequest(...args: unknown[]) {
      deadline = Number((args[4] as { deadline: number }).deadline);
      const callback = args[5] as (error: unknown, response?: unknown) => void;
      queueMicrotask(() => callback(null, { timedOut: true }));
      return { cancel() {} };
    },
    close() {},
  } as unknown as Client);
  internals.getTaskQueuePartitionOwners = async () => [
    { partitionId: 0, hostId: 'host', hostName: 'host', address: target, leaseUntil: 1 },
  ];
  try {
    const started = Date.now();
    await matchingClient.dispatchWorkerCommand('namespace', 'commands', {}, 30_000);
    assert.ok(deadline - started >= 30_000, `deadline ${deadline - started}ms must cover the 30s server timeout`);
  } finally {
    matchingClient.close();
  }
});

test('task queue user data is parsed by one shared protobuf parser with caller-selected errors', async () => {
  const projected = applyWorkerDeploymentTaskQueueProjection(undefined, {
    taskQueueType: 1,
    deploymentName: 'deployment',
    upsertBuildIds: ['build'],
  });
  assert.ok(parseProtoWireFields(projected).some(field => field.number === 3));
  assert.throws(() => parseProtoWireFields(Uint8Array.from([0x0a, 0x05, 0x01])), TypeError);
  const custom = new Error('custom');
  assert.throws(() => parseProtoWireFields(Uint8Array.from([0x0a, 0x05, 0x01]), () => custom), error => error === custom);

  const service = new TemporalMatchingRpcService({
    isNamespaceDeleted: async () => false,
    getTaskQueueUserData: async () => undefined,
  } as unknown as AsyncMatchingTaskStore, {} as TemporalHistoryClient) as unknown as {
    applyTaskQueueUserDataReplicationEvent(request: Record<string, unknown>): Promise<unknown>;
  };
  await assert.rejects(service.applyTaskQueueUserDataReplicationEvent({
    namespaceId: 'namespace',
    taskQueue: 'queue',
    userData: Uint8Array.from([0x0a, 0x05, 0x01]),
  }), { code: status.INVALID_ARGUMENT });
});
