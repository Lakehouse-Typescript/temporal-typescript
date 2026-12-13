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
