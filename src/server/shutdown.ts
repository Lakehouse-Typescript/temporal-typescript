/**
 * Graceful shutdown: answer in-flight long polls, let background runs finish, stop background work, close
 * listeners (client-facing first), then close clients and stores. When TEMPORAL_SHUTDOWN_TIMEOUT expires, the
 * remaining work is forced to stop and clients and stores get up to five additional seconds to close before exit 1.
 */
import type { Server as HttpServer } from 'node:http';
import type { Server } from '@grpc/grpc-js';
import type { TemporalServerVersionChecker } from '../history/server-version-checker.js';
import type { NexusCircuitBreakerSettingsProvider } from '../history/nexus-circuit-breaker.js';
import type { NexusRetryPolicyProvider } from '../history/nexus-retry-policy.js';
import type { TemporalWorkflowService } from '../history/workflow-service.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../history/workflow-task-completion-pagination.js';
import type { CassandraMatchingTaskStore } from '../matching/cassandra-matching-task-store.js';
import type { AsyncMatchingTaskStore } from '../matching/matching-task-store.js';
import type { CassandraConnection } from '../persistence/cassandra.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import type { ClusterMembershipCoordinator } from '../transport/cluster-membership.js';
import type { FrontendMembershipCoordinator } from '../transport/frontend-membership.js';
import type { HistoryShardRequestRouter } from '../transport/history-shard-router.js';
import type { WorkerControllerService } from '../worker-controller/index.js';
import type { ServerConfig } from './config.js';
import type { GrpcServices } from './grpc-services.js';
import { waitForBackgroundRuns, type ServerLifecycle } from './lifecycle.js';
import type { ServiceClients } from './service-clients.js';

export interface ShutdownDependencies {
  config: ServerConfig;
  lifecycle: ServerLifecycle;
  grpc: GrpcServices;
  httpServers: { callback: HttpServer; health: HttpServer; metrics: HttpServer };
  /** Background loops and watchers that may call Matching or History; stopped before any listener closes. */
  backgroundWork: {
    workerControllerService: WorkerControllerService | undefined;
    serverVersionChecker: TemporalServerVersionChecker | undefined;
    nexusRetryPolicyProvider: NexusRetryPolicyProvider | undefined;
    nexusCircuitBreakerSettingsProvider: NexusCircuitBreakerSettingsProvider | undefined;
    dynamicConfig: WorkflowTaskCompletionPaginationConfigProvider;
    workflowService: TemporalWorkflowService | undefined;
    frontendMembership: FrontendMembershipCoordinator | undefined;
    clusterMembership: ClusterMembershipCoordinator | undefined;
  };
  clients: ServiceClients;
  stores: {
    historyShardRouter: HistoryShardRequestRouter | undefined;
    matchingTaskQueue: AsyncMatchingTaskStore | undefined;
    cassandraMatchingTaskReader: CassandraMatchingTaskStore | undefined;
    asyncStore: NativeAsyncEventStore | undefined;
    cassandraHistoryConnection: CassandraConnection | undefined;
  };
}

function withTimeout(work: Promise<unknown>, timeoutMs: number): Promise<boolean> {
  return new Promise(resolve => {
    const timer = setTimeout(() => resolve(false), Math.max(0, timeoutMs));
    void work.then(() => {
      clearTimeout(timer);
      resolve(true);
    }, () => {
      clearTimeout(timer);
      resolve(true);
    });
  });
}

function closeGrpcServer(enabled: boolean, target: Server): Promise<void> {
  return new Promise(resolve => {
    if (!enabled) {
      resolve();
      return;
    }
    target.tryShutdown(() => resolve());
  });
}

function closeHttpServer(enabled: boolean, target: HttpServer): Promise<void> {
  return new Promise(resolve => {
    if (!enabled || !target.listening) {
      resolve();
      return;
    }
    // Keep-alive sockets that go idle after close() starts would otherwise hold the listener open.
    const idleSweep = setInterval(() => target.closeIdleConnections(), 100);
    target.close(() => {
      clearInterval(idleSweep);
      resolve();
    });
  });
}

/**
 * Returns the shutdown function. Call it after every object it closes is built; the first call wins and exits the
 * process with `requestedExitCode`, or 1 if any shutdown step failed.
 */
export function createShutdown(deps: ShutdownDependencies): (requestedExitCode?: number) => void {
  const { config, lifecycle, grpc, httpServers, backgroundWork, clients, stores } = deps;
  const { roles, shutdownTimeoutMs } = config;
  const { servers, longPollDrainer, matchingLongPollDrainer } = grpc;

  let shutdownStepFailed = false;
  let forcedShutdownStarted = false;
  /** Runs one shutdown step, logging (not propagating) failures so later steps still release their resources. */
  async function shutdownStep(name: string, step: () => unknown): Promise<void> {
    try {
      await step();
    } catch (error) {
      shutdownStepFailed = true;
      console.error(`Shutdown step failed: ${name}`, error);
    }
  }

  /** Background loops and watchers that may call Matching or History; stopped before any listener closes. */
  async function stopBackgroundWork(): Promise<void> {
    await shutdownStep('server version checker', () => backgroundWork.serverVersionChecker?.close());
    await shutdownStep('Nexus retry policy watcher', () => backgroundWork.nexusRetryPolicyProvider?.close());
    await shutdownStep('Nexus circuit breaker watcher', () => backgroundWork.nexusCircuitBreakerSettingsProvider?.close());
    await shutdownStep('dynamic config watcher', () => backgroundWork.dynamicConfig.close());
    await shutdownStep('History background timers', () => backgroundWork.workflowService?.stopBackgroundProcessors());
    await shutdownStep('frontend membership', () => backgroundWork.frontendMembership?.close());
    await shutdownStep('cluster membership', () => backgroundWork.clusterMembership?.close());
  }

  let clientsAndStoresClosed: Promise<void> | undefined;
  /** Closes outbound clients first and stores last; memoized so a forced shutdown never closes twice. */
  function closeClientsAndStores(): Promise<void> {
    clientsAndStoresClosed ??= (async () => {
      await shutdownStep('History service', () => backgroundWork.workflowService?.close());
      await shutdownStep('Worker Controller', () => backgroundWork.workerControllerService?.close());
      await shutdownStep('Matching client', () => clients.matchingClient?.close());
      if (clients.matchingForwardClient !== clients.matchingClient) {
        await shutdownStep('Matching forward client', () => clients.matchingForwardClient?.close());
      }
      await shutdownStep('History client', () => clients.historyClient?.close());
      await shutdownStep('History service proxy', () => clients.historyServiceProxy?.close());
      await shutdownStep('History shard router', () => stores.historyShardRouter?.close());
      await shutdownStep('Matching task store', () => stores.matchingTaskQueue?.close());
      await shutdownStep('Cassandra Matching reader', () => stores.cassandraMatchingTaskReader?.close());
      await shutdownStep('History store', () => stores.asyncStore?.close());
      await shutdownStep('Cassandra History connection', () => stores.cassandraHistoryConnection?.close());
    })();
    return clientsAndStoresClosed;
  }

  return (requestedExitCode = 0): void => {
    if (lifecycle.shuttingDown) return;
    lifecycle.shuttingDown = true;
    const startedAt = performance.now();
    const remainingMs = (): number => shutdownTimeoutMs - (performance.now() - startedAt);
    for (const processor of lifecycle.processors) clearInterval(processor);
    for (const healthService of grpc.healthServices) healthService.shutdown();

    const forceShutdownTimer = setTimeout(() => {
      forcedShutdownStarted = true;
      console.error(`Graceful shutdown exceeded ${shutdownTimeoutMs} ms; forcing remaining work to stop`);
      longPollDrainer.drain();
      matchingLongPollDrainer.drain();
      if (roles.runsFrontend) servers.frontend.forceShutdown();
      if (roles.runsInternalHistoryApi) servers.historyApi.forceShutdown();
      if (roles.runsMatching) servers.matching.forceShutdown();
      if (roles.runsHistoryService) servers.history.forceShutdown();
      if (roles.runsAdminService) servers.admin.forceShutdown();
      for (const httpServer of [httpServers.callback, httpServers.health, httpServers.metrics]) {
        httpServer.closeAllConnections();
        if (httpServer.listening) httpServer.close();
      }
      // Stores still get a bounded chance to flush before the process exits.
      void withTimeout(closeClientsAndStores(), 5_000).finally(() => process.exit(1));
    }, shutdownTimeoutMs);

    void (async () => {
      // 1. Stop admitting long polls, answer them, and let their cancellation cleanup finish before closing stores.
      const answeredPolls = longPollDrainer.drain() + matchingLongPollDrainer.drain();
      if (answeredPolls > 0) console.log(`Shutdown answered ${answeredPolls} in-flight long polls`);
      const pollCleanup = Promise.all([
        longPollDrainer.waitForHandlers(),
        matchingLongPollDrainer.waitForHandlers(),
      ]);
      if (!await withTimeout(pollCleanup, Math.max(0, remainingMs() - 5_000))) {
        console.error('In-flight long-poll cleanup did not finish before the shutdown deadline');
      }
      // 2. Finish background runs while Matching and History are still reachable, then stop background work.
      if (!await withTimeout(waitForBackgroundRuns(lifecycle), Math.max(0, remainingMs() - 5_000))) {
        console.error('Background processors did not finish before the shutdown deadline');
      }
      await stopBackgroundWork();
      // 3. Drain ingress while downstream services remain available for accepted requests.
      await Promise.all([
        closeGrpcServer(roles.runsFrontend, servers.frontend),
        closeGrpcServer(roles.runsInternalHistoryApi, servers.historyApi),
        closeHttpServer(roles.runsHttpIngress, httpServers.callback),
      ]);
      // Admin RPCs can call Matching, so finish them before Matching drains.
      await closeGrpcServer(roles.runsAdminService, servers.admin);
      // Matching RPCs call History while preparing polls, evaluating candidates, and starting tasks.
      await closeGrpcServer(roles.runsMatching, servers.matching);
      await closeGrpcServer(roles.runsHistoryService, servers.history);
      await Promise.all([
        closeHttpServer(roles.runsServiceHealth, httpServers.health),
        closeHttpServer(true, httpServers.metrics),
      ]);
      await waitForBackgroundRuns(lifecycle);
      // 4. Close clients, then stores.
      await closeClientsAndStores();
      clearTimeout(forceShutdownTimer);
      process.exit(requestedExitCode !== 0 || shutdownStepFailed || forcedShutdownStarted || remainingMs() <= 0 ? 1 : 0);
    })().catch(async error => {
      console.error('Shutdown error', error);
      await withTimeout(closeClientsAndStores(), Math.max(1_000, remainingMs()));
      clearTimeout(forceShutdownTimer);
      process.exit(1);
    });
  };
}
