/**
 * The Matching role: the MatchingService RPC surface over the Matching task store, and the one-time bootstrap
 * that seeds an empty task store from the History matching-task outbox.
 */
import { matchingTaskSnapshotCursor } from '../domain.js';
import type { TemporalHistoryClient } from '../history/history-client.js';
import type { AsyncMatchingTaskStore } from '../matching/matching-task-store.js';
import { TemporalMatchingRpcService } from '../matching/matching-rpc-service.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import { status } from '@grpc/grpc-js';
import { asServiceError } from '../transport/grpc.js';
import { isLoopbackHost } from '../transport/network-address.js';
import { matchingServiceDefinition } from '../transport/proto-service.js';
import { canUseInProcessInternalCalls } from '../transport/security.js';
import type { ServerConfig } from './config.js';
import type { ServiceClients } from './service-clients.js';

export function createMatchingRpcService(
  config: ServerConfig,
  matchingTaskQueue: AsyncMatchingTaskStore | undefined,
  clients: ServiceClients,
  prometheusMetrics: PrometheusRpcMetrics,
): TemporalMatchingRpcService | undefined {
  const { serviceRole } = config;
  const { historyClient, matchingForwardClient } = clients;
  return (serviceRole === 'matching' || serviceRole === 'all') && matchingTaskQueue && historyClient
    ? new TemporalMatchingRpcService(matchingTaskQueue, historyClient, 50_000, matchingForwardClient, prometheusMetrics)
    : undefined;
}

/** Connects local task delivery when the all-in-one server owns its loopback listener. */
export function connectLocalMatchingTaskSync(
  config: ServerConfig,
  clients: ServiceClients,
  service: TemporalMatchingRpcService | undefined,
  metrics: PrometheusRpcMetrics,
): void {
  if (config.serviceRole !== 'all' || !clients.matchingClient || !service || !canUseInProcessInternalCalls()) return;
  const { address, advertiseAddress } = config.matching;
  const portSeparator = address.lastIndexOf(':');
  if (address !== advertiseAddress || portSeparator < 0 || !isLoopbackHost(address.slice(0, portSeparator))) return;
  const path = matchingServiceDefinition.syncTaskQueueTask!.path;
  const [, serviceName, methodName] = path.split('/');
  clients.matchingClient.setLocalTaskSync(address, async request => {
    const finish = metrics.begin(serviceName!, methodName!);
    try {
      const result = await service.syncTaskQueueTask(request);
      finish(status.OK);
      return result;
    } catch (error) {
      const failure = asServiceError(error, path);
      finish(failure.code);
      throw failure;
    }
  });
}

/** Copies every outstanding task snapshot into a task store that has never been bootstrapped. */
export async function bootstrapMatchingTaskQueue(
  config: ServerConfig,
  matchingTaskQueue: AsyncMatchingTaskStore | undefined,
  asyncStore: NativeAsyncEventStore | undefined,
  historyClient: TemporalHistoryClient | undefined,
): Promise<void> {
  const { serviceRole } = config;
  if (matchingTaskQueue && await matchingTaskQueue.needsBootstrap()) {
    if (serviceRole !== 'all' && !historyClient) {
      throw new Error('Matching task bootstrap requires the History service');
    }
    let afterTaskId = '';
    for (;;) {
      const snapshots = serviceRole === 'all'
        ? await asyncStore!.listMatchingTaskOutboxSnapshots(afterTaskId, 500)
        : await historyClient!.listMatchingTaskSnapshots(afterTaskId, 500);
      for (const snapshot of snapshots) await matchingTaskQueue.applySnapshot(snapshot);
      if (snapshots.length < 500) break;
      afterTaskId = matchingTaskSnapshotCursor(snapshots[snapshots.length - 1]!);
    }
    await matchingTaskQueue.completeBootstrap();
  }
}
