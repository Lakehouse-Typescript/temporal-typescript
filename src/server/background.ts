/**
 * Schedules the background processors for this role. Each processor runs on its own cadence (the Matching task
 * outbox processor also after store writes that queue tasks), never overlaps itself, stops starting new runs once
 * shutdown begins, and reports duration and item counts to Prometheus.
 */
import type { ChasmEngine } from '../chasm/engine.js';
import { forEachConcurrent } from '../async-concurrency.js';
import { CHASM_DELETE_EXECUTION_TASK_TYPE_ID, type ChasmRegistry } from '../chasm/registry.js';
import type { ChasmTaskWorker } from '../chasm/worker.js';
import type { WorkerDeploymentVersionLifecycleService } from '../history/worker-deployment-version-lifecycle.js';
import type { TemporalWorkflowService } from '../history/workflow-service.js';
import { processNamespaceRestoreJobs } from '../operator/operator-service.js';
import { reportUnexpectedError } from '../transport/grpc.js';
import type { StoreWriteSignal } from '../persistence/store-write-signal.js';
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import { coalescedRun } from './coalesced-run.js';
import type { ServerLifecycle } from './lifecycle.js';
import { createOutboxDrains, type BackgroundBatchResult, type OutboxDeliveryDependencies } from './outbox-delivery.js';
import { nextPollDelayMs } from './polling.js';

const MATCHING_TASK_OUTBOX_POLL_INTERVAL_MS = 25;
const MATCHING_TASK_OUTBOX_IDLE_DELAY_MS = 100;
const CHASM_TASK_POLL_INTERVAL_MS = 50;
const CHASM_TASK_IDLE_DELAY_MS = 100;
const MAX_IDLE_POLL_DELAY_MS = 1_000;
const timerPollDelays = { activeMs: 100, idleMs: 100, maxIdleMs: MAX_IDLE_POLL_DELAY_MS };
const batchPollDelays = { activeMs: 10, idleMs: 100, maxIdleMs: MAX_IDLE_POLL_DELAY_MS };
const matchingOutboxPollDelays = {
  activeMs: MATCHING_TASK_OUTBOX_POLL_INTERVAL_MS,
  idleMs: MATCHING_TASK_OUTBOX_IDLE_DELAY_MS,
  maxIdleMs: MAX_IDLE_POLL_DELAY_MS,
};
const versioningPollDelays = { activeMs: 50, idleMs: 100, maxIdleMs: MAX_IDLE_POLL_DELAY_MS };

export interface BackgroundProcessorDependencies extends OutboxDeliveryDependencies {
  lifecycle: ServerLifecycle;
  prometheusMetrics: PrometheusRpcMetrics;
  workflowService: TemporalWorkflowService | undefined;
  chasmRegistry: ChasmRegistry;
  chasmEngine: ChasmEngine | undefined;
  chasmTaskWorker: ChasmTaskWorker | undefined;
  workerDeploymentVersionLifecycle: WorkerDeploymentVersionLifecycleService | undefined;
  /** Store writes that may have queued Matching tasks; each one starts a Matching task outbox drain at once. */
  storeWrites?: StoreWriteSignal;
}

/**
 * Starts the queue-depth snapshot and every processor this role runs. Processors that must catch up at startup
 * (Worker Controller, deployment lifecycle, Workflow Rule expiration, namespace restore) run once immediately.
 */
export function startBackgroundProcessors(deps: BackgroundProcessorDependencies): void {
  const {
    config, lifecycle, prometheusMetrics, asyncStore, matchingTaskQueue, historyClient, matchingClient,
    cassandraHistoryStore, cassandraPrimaryStore, externalVisibilityStore, workflowService, chasmRegistry, chasmEngine, chasmTaskWorker,
    workerControllerService, workerDeploymentVersionLifecycle, storeWrites,
  } = deps;
  const { processors, activeBackgroundRuns } = lifecycle;
  const {
    drainCassandraHistoryOutbox,
    drainReplicationOutbox,
    drainTaskQueueUserDataReplicationOutbox,
    drainInboundTaskQueueUserDataReplicationOutbox,
    drainMatchingTaskOutbox,
    drainWorkerVersioningProjectionOutbox,
    drainWorkflowVisibilityProjectionOutbox,
  } = createOutboxDrains(deps);
  const localClusterName = config.cluster.name;

  const trackBackgroundProcessor = (
    name: string,
    processor: () => Promise<unknown>,
    onFinished: () => void,
  ): void => {
    const finishMetrics = prometheusMetrics.beginProcessor(name);
    const run = Promise.resolve().then(processor)
      .then(result => {
        const batchResult = result && typeof result === 'object' &&
          'processed' in result && 'failures' in result
          ? result as BackgroundBatchResult
          : undefined;
        const itemsProcessed = batchResult ? batchResult.processed
          : typeof result === 'number' ? result : result === true ? 1 : 0;
        finishMetrics(batchResult && batchResult.failures > 0 ? 'error' : 'success', itemsProcessed);
      }, error => {
        finishMetrics('error');
        reportUnexpectedError(error, `background processor: ${name}`);
      })
      .finally(() => {
        activeBackgroundRuns.delete(run);
        onFinished();
      });
    activeBackgroundRuns.add(run);
  };

  let queueSnapshotRun: Promise<void> | undefined;
  const refreshBackgroundQueueSnapshot = (): void => {
    if (lifecycle.shuttingDown || queueSnapshotRun) return;
    const snapshotAt = Date.now();
    const run = Promise.resolve().then(async () => {
      const historyDepths = asyncStore
        ? await asyncStore.getBackgroundQueueDepths(snapshotAt)
        : {};
      const backlog = await matchingTaskQueue?.getQueueBacklogStats?.(snapshotAt);
      const matchingDepth = backlog?.approximateBacklogCount ?? await matchingTaskQueue?.getQueueDepth(snapshotAt);
      const taskQueueUserDataReplicationDepth = matchingTaskQueue
        ? await matchingTaskQueue.getTaskQueueUserDataReplicationOutboxDepth(snapshotAt)
        : undefined;
      const ownedHistoryShards = asyncStore
        ? await asyncStore.listOwnedHistoryShardIds().catch(error => {
          reportUnexpectedError(error, 'History shard ownership metrics snapshot');
          return undefined;
        })
        : undefined;
      const depths: Record<string, number> = {};
      for (const [queue, depth] of Object.entries(historyDepths)) {
        if (typeof depth === 'number') depths[queue] = depth;
      }
      if (matchingDepth !== undefined) depths.matching_tasks = matchingDepth;
      if (taskQueueUserDataReplicationDepth !== undefined) {
        depths.task_queue_user_data_replication_outbox = taskQueueUserDataReplicationDepth;
      }
      prometheusMetrics.recordBackgroundQueueSnapshot(depths, snapshotAt, backlog?.approximateBacklogAgeMs);
      if (ownedHistoryShards) prometheusMetrics.recordHistoryShardsOwned(ownedHistoryShards.length);
    }).catch(error => {
      prometheusMetrics.recordBackgroundQueueSnapshotFailure();
      reportUnexpectedError(error, 'background queue metrics snapshot');
    }).finally(() => {
      activeBackgroundRuns.delete(run);
      queueSnapshotRun = undefined;
    });
    queueSnapshotRun = run;
    activeBackgroundRuns.add(run);
  };

  if (asyncStore || matchingTaskQueue) {
    refreshBackgroundQueueSnapshot();
    const queueSnapshotInterval = setInterval(refreshBackgroundQueueSnapshot, 15_000);
    queueSnapshotInterval.unref();
    processors.push(queueSnapshotInterval);
  }

  if (config.roles.runsMatching && matchingTaskQueue && historyClient) {
    let taskQueueUserDataReplicationProcessorRunning = false;
    processors.push(setInterval(() => {
      if (lifecycle.shuttingDown || taskQueueUserDataReplicationProcessorRunning) return;
      taskQueueUserDataReplicationProcessorRunning = true;
      trackBackgroundProcessor('Task queue user data replication processor', drainTaskQueueUserDataReplicationOutbox,
        () => { taskQueueUserDataReplicationProcessorRunning = false; });
    }, 250));
  }

  // History tasks must run wherever their shards are owned, including split History hosts.
  if ((config.roles.runsHistoryService || config.roles.runsBackgroundProcessors) && asyncStore && workflowService) {
    let timerProcessorRunning = false;
    let timerNextPollAt = 0;
    let timerDelayMs = timerPollDelays.activeMs;
    let timerWakeRequested = false;
    storeWrites?.subscribe(() => {
      timerWakeRequested = true;
      timerDelayMs = timerPollDelays.activeMs;
      timerNextPollAt = 0;
    });
    if (cassandraPrimaryStore) {
      let cassandraInternalTransferProcessorRunning = false;
      const runCassandraInternalTransferProcessor = (): void => {
        if (lifecycle.shuttingDown || cassandraInternalTransferProcessorRunning) return;
        cassandraInternalTransferProcessorRunning = true;
        trackBackgroundProcessor('Cassandra internal transfer processor',
          () => cassandraPrimaryStore.processInternalTransferTasks(Date.now(), task =>
            workflowService.processCassandraInternalTransferTask(task), 50),
          () => { cassandraInternalTransferProcessorRunning = false; });
      };
      runCassandraInternalTransferProcessor();
      processors.push(setInterval(runCassandraInternalTransferProcessor, 250));
      let cassandraTimerProcessorRunning = false;
      const runCassandraTimerProcessor = (): void => {
        if (lifecycle.shuttingDown || cassandraTimerProcessorRunning) return;
        cassandraTimerProcessorRunning = true;
        trackBackgroundProcessor('Cassandra timer processor',
          () => cassandraPrimaryStore.processTimerTasks(Date.now(), task =>
            workflowService.processCassandraTimerTask(task), 50),
          () => { cassandraTimerProcessorRunning = false; });
      };
      runCassandraTimerProcessor();
      processors.push(setInterval(runCassandraTimerProcessor, 250));
    }
    processors.push(setInterval(() => {
      if (lifecycle.shuttingDown || timerProcessorRunning || Date.now() < timerNextPollAt) return;
      timerProcessorRunning = true;
      timerWakeRequested = false;
      trackBackgroundProcessor('Timer processor', async () => {
        let processed = 0;
        try {
          if (await asyncStore.hasOwnedHistoryShards()) {
            processed = await workflowService.processDueTimers({
              skipInternalTransferTasks: Boolean(cassandraPrimaryStore),
              skipTimerAndTimeoutTasks: Boolean(cassandraPrimaryStore),
              shouldStop: () => lifecycle.shuttingDown,
            });
          }
          return processed;
        } finally {
          timerDelayMs = nextPollDelayMs(timerDelayMs, processed > 0 || timerWakeRequested, timerPollDelays);
          timerNextPollAt = timerWakeRequested ? 0 : Date.now() + Math.max(0, timerDelayMs - timerPollDelays.activeMs);
        }
      },
        () => { timerProcessorRunning = false; });
    }, 100));
  }

  if (config.roles.runsBackgroundProcessors) {
    if (!asyncStore || !workflowService) throw new Error('Background processors require History persistence');
    const historyStore = asyncStore;
    const historyService = workflowService;
    let replicationProcessorRunning = false;
    let inboundTaskQueueUserDataReplicationProcessorRunning = false;
    let visibilityProjectionProcessorRunning = false;
    let workflowRuleExpirationProcessorRunning = false;
    let batchOperationProcessorRunning = false;
    let batchOperationProcessorTimer: ReturnType<typeof setTimeout> | undefined;
    let batchOperationNextDelayMs = 10;
    let scheduleProcessorRunning = false;
    let scheduleChasmReconciliationRunning = false;
    let retentionProcessorRunning = false;
    let chasmRetentionProcessorRunning = false;
    let namespaceDeletionProcessorRunning = false;
    let namespaceRestoreProcessorRunning = false;
    let workerControllerProcessorRunning = false;
    let workerDeploymentLifecycleReconciliationRunning = false;
    if (cassandraHistoryStore && historyStore.processCassandraHistoryOutboxBatch) {
      let cassandraHistoryOutboxProcessorRunning = false;
      processors.push(setInterval(() => {
        if (lifecycle.shuttingDown || cassandraHistoryOutboxProcessorRunning) return;
        cassandraHistoryOutboxProcessorRunning = true;
        trackBackgroundProcessor('Cassandra History projection processor', drainCassandraHistoryOutbox,
          () => { cassandraHistoryOutboxProcessorRunning = false; });
      }, 100));
    }
    if (cassandraPrimaryStore) {
      let cassandraVisibilityProjectionProcessorRunning = false;
      const runCassandraVisibilityProjectionProcessor = (): void => {
        if (lifecycle.shuttingDown || cassandraVisibilityProjectionProcessorRunning) return;
        cassandraVisibilityProjectionProcessorRunning = true;
        trackBackgroundProcessor('Cassandra Visibility projection processor',
          () => cassandraPrimaryStore.processWorkflowVisibilityProjectionBatch(Date.now(), 60_000, 100),
          () => { cassandraVisibilityProjectionProcessorRunning = false; });
      };
      runCassandraVisibilityProjectionProcessor();
      processors.push(setInterval(runCassandraVisibilityProjectionProcessor, 1000));
    }
    if (chasmTaskWorker && chasmRegistry.taskTypeIds().length > 0) {
      let chasmTaskProcessorRunning = false;
      let chasmTaskProcessorTimer: ReturnType<typeof setTimeout> | undefined;
      let chasmTaskNextDelayMs = CHASM_TASK_POLL_INTERVAL_MS;
      const scheduleChasmTaskProcessor = (delayMs: number): void => {
        if (lifecycle.shuttingDown) return;
        const nextTimer = setTimeout(runChasmTaskProcessor, delayMs);
        if (chasmTaskProcessorTimer) {
          const timerIndex = processors.indexOf(chasmTaskProcessorTimer);
          if (timerIndex >= 0) processors[timerIndex] = nextTimer;
          else processors.push(nextTimer);
        } else {
          processors.push(nextTimer);
        }
        chasmTaskProcessorTimer = nextTimer;
      };
      const runChasmTaskProcessor = (): void => {
        if (lifecycle.shuttingDown || chasmTaskProcessorRunning) return;
        chasmTaskProcessorRunning = true;
        trackBackgroundProcessor('CHASM task processor', async () => {
          try {
            const processed = await chasmTaskWorker.runOnce();
            chasmTaskNextDelayMs = processed ? CHASM_TASK_POLL_INTERVAL_MS : CHASM_TASK_IDLE_DELAY_MS;
            return processed;
          } catch (error) {
            chasmTaskNextDelayMs = CHASM_TASK_IDLE_DELAY_MS;
            throw error;
          }
        },
        () => {
          chasmTaskProcessorRunning = false;
          scheduleChasmTaskProcessor(chasmTaskNextDelayMs);
        });
      };
      scheduleChasmTaskProcessor(chasmTaskNextDelayMs);
    }
    if (workerControllerService) {
      const runWorkerControllerProcessor = (): void => {
        if (lifecycle.shuttingDown || workerControllerProcessorRunning) return;
        workerControllerProcessorRunning = true;
        trackBackgroundProcessor('Worker Controller Instance processor',
          () => workerControllerService.processOnce(),
          () => { workerControllerProcessorRunning = false; });
      };
      runWorkerControllerProcessor();
      processors.push(setInterval(runWorkerControllerProcessor, 10_000));
    }
    if (workerDeploymentVersionLifecycle) {
      const runWorkerDeploymentLifecycleReconciliation = (): void => {
        if (lifecycle.shuttingDown || workerDeploymentLifecycleReconciliationRunning) return;
        workerDeploymentLifecycleReconciliationRunning = true;
        trackBackgroundProcessor('Worker Deployment version lifecycle reconciliation',
          () => workerDeploymentVersionLifecycle.reconcilePersistedRoutingState(),
          () => { workerDeploymentLifecycleReconciliationRunning = false; });
      };
      runWorkerDeploymentLifecycleReconciliation();
      processors.push(setInterval(runWorkerDeploymentLifecycleReconciliation, 60_000));
    }
    processors.push(setInterval(() => {
      if (lifecycle.shuttingDown || replicationProcessorRunning) return;
      replicationProcessorRunning = true;
      trackBackgroundProcessor('Replication processor', drainReplicationOutbox,
        () => { replicationProcessorRunning = false; });
    }, 250));
    if (matchingClient) {
      processors.push(setInterval(() => {
        if (lifecycle.shuttingDown || inboundTaskQueueUserDataReplicationProcessorRunning) return;
        inboundTaskQueueUserDataReplicationProcessorRunning = true;
        trackBackgroundProcessor('Inbound task queue user data projection processor',
          drainInboundTaskQueueUserDataReplicationOutbox,
          () => { inboundTaskQueueUserDataReplicationProcessorRunning = false; });
      }, 250));
    }
    if (externalVisibilityStore) {
      processors.push(setInterval(() => {
        if (lifecycle.shuttingDown || visibilityProjectionProcessorRunning) return;
        visibilityProjectionProcessorRunning = true;
        trackBackgroundProcessor('Visibility projection processor', drainWorkflowVisibilityProjectionOutbox,
          () => { visibilityProjectionProcessorRunning = false; });
      }, 100));
    }
    const runWorkflowRuleExpirationProcessor = (): void => {
      if (lifecycle.shuttingDown || workflowRuleExpirationProcessorRunning) return;
      workflowRuleExpirationProcessorRunning = true;
      trackBackgroundProcessor('Workflow Rule expiration processor', async () => {
        if (await historyStore.isHistoryClusterLeader()) return historyService.processDueWorkflowRuleExpirations();
        return 0;
      },
      () => { workflowRuleExpirationProcessorRunning = false; });
    };
    runWorkflowRuleExpirationProcessor();
    processors.push(setInterval(runWorkflowRuleExpirationProcessor, 60_000));
    const scheduleBatchOperationProcessor = (delayMs: number): void => {
      if (lifecycle.shuttingDown) return;
      const nextTimer = setTimeout(runBatchOperationProcessor, delayMs);
      if (batchOperationProcessorTimer) {
        const timerIndex = processors.indexOf(batchOperationProcessorTimer);
        if (timerIndex >= 0) processors[timerIndex] = nextTimer;
        else processors.push(nextTimer);
      } else {
        processors.push(nextTimer);
      }
      batchOperationProcessorTimer = nextTimer;
    };
    const runBatchOperationProcessor = (): void => {
      if (lifecycle.shuttingDown || batchOperationProcessorRunning) return;
      batchOperationProcessorRunning = true;
      trackBackgroundProcessor('Batch operation processor', async () => {
        try {
          const processed = await historyService.processDueBatchOperations();
          batchOperationNextDelayMs = nextPollDelayMs(batchOperationNextDelayMs, processed > 0, batchPollDelays);
          return processed;
        } catch (error) {
          batchOperationNextDelayMs = MAX_IDLE_POLL_DELAY_MS;
          throw error;
        }
      },
        () => {
          batchOperationProcessorRunning = false;
          scheduleBatchOperationProcessor(batchOperationNextDelayMs);
        });
    };
    scheduleBatchOperationProcessor(batchOperationNextDelayMs);
    processors.push(setInterval(() => {
      if (lifecycle.shuttingDown || scheduleProcessorRunning) return;
      scheduleProcessorRunning = true;
      trackBackgroundProcessor('Schedule outcome processor', async () => {
        if (await historyStore.isHistoryClusterLeader()) return historyService.processScheduleExecutionOutcomes();
        return 0;
      },
        () => { scheduleProcessorRunning = false; });
    }, 1000));
    processors.push(setInterval(() => {
      if (lifecycle.shuttingDown || scheduleChasmReconciliationRunning) return;
      scheduleChasmReconciliationRunning = true;
      trackBackgroundProcessor('Schedule CHASM reconciliation', async () => {
        if (await historyStore.isHistoryClusterLeader()) return historyService.reconcileSchedulesToChasm();
        return 0;
      },
      () => { scheduleChasmReconciliationRunning = false; });
    }, 60_000));
    processors.push(setInterval(() => {
      if (lifecycle.shuttingDown || namespaceDeletionProcessorRunning) return;
      namespaceDeletionProcessorRunning = true;
      trackBackgroundProcessor('Namespace deletion processor',
        async () => {
          let processed = await historyStore.processDueNamespaceDeletions(Date.now(), 100);
          const now = Date.now();
          const pendingMatchingCleanups = await historyStore.listDueNamespaceMatchingCleanups(now, 100);
          const deleteMatchingNamespaceUserData = matchingClient
            ? (namespaceId: string): Promise<void> => matchingClient.deleteNamespaceUserData(namespaceId)
            : matchingTaskQueue
              ? (namespaceId: string): Promise<void> => matchingTaskQueue.deleteNamespaceUserData(namespaceId)
              : undefined;
          if (pendingMatchingCleanups.length > 0 && !deleteMatchingNamespaceUserData) {
            throw new Error('Matching is required to finish hard namespace deletion');
          }
          let finalized = 0;
          if (deleteMatchingNamespaceUserData) {
            await forEachConcurrent(pendingMatchingCleanups, 8, async namespaceId => {
              await deleteMatchingNamespaceUserData(namespaceId);
              if (await historyStore.finalizeNamespaceDeletion(namespaceId, now)) finalized++;
            });
          }
          processed += finalized;
          return processed;
        },
        () => { namespaceDeletionProcessorRunning = false; });
    }, 1000));
    const runNamespaceRestoreProcessor = (): void => {
      if (lifecycle.shuttingDown || namespaceRestoreProcessorRunning) return;
      namespaceRestoreProcessorRunning = true;
      trackBackgroundProcessor('Namespace restore processor',
        () => processNamespaceRestoreJobs(
          historyStore,
          localClusterName,
          100,
          chasmEngine,
          key => historyService.refreshWorkflowTasksFromProcessor(key),
        ),
        () => { namespaceRestoreProcessorRunning = false; });
    };
    runNamespaceRestoreProcessor();
    processors.push(setInterval(runNamespaceRestoreProcessor, 1000));
    processors.push(setInterval(() => {
      if (lifecycle.shuttingDown || retentionProcessorRunning) return;
      retentionProcessorRunning = true;
      trackBackgroundProcessor('Workflow retention processor',
        () => historyService.processDueWorkflowRetention(Date.now(), 100),
        () => { retentionProcessorRunning = false; });
    }, 1000));
    if (historyStore && chasmTaskWorker) {
      processors.push(setInterval(() => {
        if (lifecycle.shuttingDown || chasmRetentionProcessorRunning) return;
        chasmRetentionProcessorRunning = true;
        trackBackgroundProcessor('CHASM retention processor',
          () => historyStore.scheduleChasmRetentionDeletions(Date.now(), 100, CHASM_DELETE_EXECUTION_TASK_TYPE_ID),
          () => { chasmRetentionProcessorRunning = false; });
      }, 1000));
    }
  }
  if (cassandraPrimaryStore) {
    let namespaceFailoverRecoveryRunning = false;
    const runNamespaceFailoverRecovery = (): void => {
      if (lifecycle.shuttingDown || namespaceFailoverRecoveryRunning) return;
      namespaceFailoverRecoveryRunning = true;
      trackBackgroundProcessor('Namespace failover recovery',
        () => cassandraPrimaryStore.processPendingNamespaceFailoverTransitions(100),
        () => { namespaceFailoverRecoveryRunning = false; });
    };
    runNamespaceFailoverRecovery();
    processors.push(setInterval(runNamespaceFailoverRecovery, 1000));
  }
  if (matchingClient) {
    let workerVersioningProjectionProcessorRunning = false;
    let workerVersioningProjectionTimer: ReturnType<typeof setTimeout> | undefined;
    let workerVersioningProjectionNextDelayMs = 50;
    let matchingTaskOutboxNextPollAt = 0;
    let matchingTaskOutboxDelayMs = MATCHING_TASK_OUTBOX_IDLE_DELAY_MS;
    // Drains on the interval and after every store write that may have queued Matching tasks, so a waiting poller
    // receives a new task without waiting for the next tick. A write during a drain may have come after its claim,
    // so a drain runs once more when it finishes.
    const drainMatchingTasks = coalescedRun(
      finished => trackBackgroundProcessor('Matching task outbox processor', async () => {
        try {
          const result = await drainMatchingTaskOutbox();
          const nextDelayMs = nextPollDelayMs(matchingTaskOutboxDelayMs, result.processed > 0, matchingOutboxPollDelays);
          matchingTaskOutboxDelayMs = nextDelayMs;
          matchingTaskOutboxNextPollAt = Date.now() + Math.max(0,
            nextDelayMs - MATCHING_TASK_OUTBOX_POLL_INTERVAL_MS);
          return result;
        } catch (error) {
          matchingTaskOutboxDelayMs = MAX_IDLE_POLL_DELAY_MS;
          matchingTaskOutboxNextPollAt = Date.now() + MAX_IDLE_POLL_DELAY_MS -
            MATCHING_TASK_OUTBOX_POLL_INTERVAL_MS;
          throw error;
        }
      }, finished),
      () => lifecycle.shuttingDown,
    );
    const pollMatchingTaskOutbox = (): void => {
      if (Date.now() < matchingTaskOutboxNextPollAt) return;
      drainMatchingTasks();
    };
    processors.push(setInterval(pollMatchingTaskOutbox, MATCHING_TASK_OUTBOX_POLL_INTERVAL_MS));
    storeWrites?.subscribe(drainMatchingTasks);
    const scheduleWorkerVersioningProjectionProcessor = (delayMs: number): void => {
      if (lifecycle.shuttingDown) return;
      const nextTimer = setTimeout(runWorkerVersioningProjectionProcessor, delayMs);
      if (workerVersioningProjectionTimer) {
        const timerIndex = processors.indexOf(workerVersioningProjectionTimer);
        if (timerIndex >= 0) processors[timerIndex] = nextTimer;
        else processors.push(nextTimer);
      } else {
        processors.push(nextTimer);
      }
      workerVersioningProjectionTimer = nextTimer;
    };
    const runWorkerVersioningProjectionProcessor = (): void => {
      if (lifecycle.shuttingDown || workerVersioningProjectionProcessorRunning) return;
      workerVersioningProjectionProcessorRunning = true;
      trackBackgroundProcessor('Worker versioning projection processor', async () => {
        try {
          const result = await drainWorkerVersioningProjectionOutbox();
          workerVersioningProjectionNextDelayMs = nextPollDelayMs(
            workerVersioningProjectionNextDelayMs, result.processed > 0, versioningPollDelays,
          );
          return result;
        } catch (error) {
          workerVersioningProjectionNextDelayMs = MAX_IDLE_POLL_DELAY_MS;
          throw error;
        }
      },
      () => {
        workerVersioningProjectionProcessorRunning = false;
        scheduleWorkerVersioningProjectionProcessor(workerVersioningProjectionNextDelayMs);
      });
    };
    scheduleWorkerVersioningProjectionProcessor(workerVersioningProjectionNextDelayMs);
  }
}
