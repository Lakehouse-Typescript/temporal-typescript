/**
 * The OperatorService and AdminService behind the History role, and the server version checker that reports
 * into the admin cluster info.
 */
import { TemporalAdminService, type TemporalAdminClusterInfo } from '../history/admin-service.js';
import { TemporalServerVersionChecker } from '../history/server-version-checker.js';
import type { TemporalWorkflowService } from '../history/workflow-service.js';
import type { TemporalMatchingClient } from '../matching/matching-client.js';
import { TemporalOperatorService } from '../operator/operator-service.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import type { ChasmEngine } from '../chasm/engine.js';
import type { ClusterMembershipCoordinator } from '../transport/cluster-membership.js';
import type { HistoryShardRequestRouter } from '../transport/history-shard-router.js';
import type { ServerConfig } from './config.js';
import type { RegisterStartupCleanup } from './startup-resources.js';

export interface AdminServiceDependencies {
  config: ServerConfig;
  asyncStore: NativeAsyncEventStore | undefined;
  workflowService: TemporalWorkflowService | undefined;
  matchingClient: TemporalMatchingClient | undefined;
  historyShardRouter: HistoryShardRequestRouter | undefined;
  chasmEngine: ChasmEngine | undefined;
  clusterMembership: ClusterMembershipCoordinator | undefined;
}

export interface AdminServices {
  operatorService: TemporalOperatorService | undefined;
  adminService: TemporalAdminService | undefined;
  serverVersionChecker: TemporalServerVersionChecker | undefined;
}

/** Builds the operator and admin services and starts the server version checker. */
export async function startOperatorAndAdminServices(
  deps: AdminServiceDependencies,
  registerCleanup?: RegisterStartupCleanup,
): Promise<AdminServices> {
  const { config, asyncStore, workflowService, historyShardRouter } = deps;
  const { cluster, roles } = config;
  const historyShardCount = config.history.shardCount;
  const operatorService = (roles.runsHistoryService || roles.runsInternalHistoryApi) && workflowService && asyncStore
    ? new TemporalOperatorService(
      asyncStore,
      cluster.namespaceDeleteDelayMs,
      cluster.address,
      cluster.name,
      cluster.httpAddress,
      cluster.initialFailoverVersion,
      cluster.failoverVersionIncrement,
      historyShardCount,
      historyShardRouter,
      deps.chasmEngine,
    )
    : undefined;
  const adminCurrentMemberHostId = deps.clusterMembership?.hostIdForRole('history');
  const adminCurrentMemberIdentity = deps.clusterMembership?.identityForRole('history');
  const adminClusterInfo: TemporalAdminClusterInfo = {
    clusterId: cluster.clusterId,
    clusterName: cluster.name,
    clusterAddress: cluster.address,
    historyShardCount,
    persistenceStore: config.persistence.driver,
    visibilityStore: config.visibility.storeName,
    initialFailoverVersion: cluster.initialFailoverVersion,
    failoverVersionIncrement: cluster.failoverVersionIncrement,
    httpAddress: cluster.httpAddress,
    historyAddress: config.history.address,
    ...(adminCurrentMemberHostId === undefined ? {} : { currentMemberHostId: adminCurrentMemberHostId }),
    ...(adminCurrentMemberIdentity === undefined ? {} : { currentMemberIdentity: adminCurrentMemberIdentity }),
  };
  const serverVersionChecker = roles.runsAdminService && asyncStore
    ? new TemporalServerVersionChecker(asyncStore, {
      clusterId: adminClusterInfo.clusterId,
      persistenceStore: config.persistence.driver,
      enabled: !config.versionCheckDisabled,
      onVersionInfo: info => { adminClusterInfo.versionInfo = info; },
    })
    : undefined;
  if (serverVersionChecker) registerCleanup?.(() => serverVersionChecker.close());
  const adminService = (roles.runsAdminService || roles.runsInternalHistoryApi) && asyncStore && operatorService && workflowService
    ? new TemporalAdminService(asyncStore, adminClusterInfo, operatorService, workflowService, deps.matchingClient, historyShardRouter)
    : undefined;
  await serverVersionChecker?.start();
  return { operatorService, adminService, serverVersionChecker };
}
