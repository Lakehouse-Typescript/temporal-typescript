/**
 * Frontend and cluster service membership: each process registers the roles it serves, through the History store
 * when it has one and through the History service otherwise.
 */
import { hostname } from 'node:os';
import type { TemporalHistoryClient } from '../history/history-client.js';
import type { ClusterServiceRole, FrontendHostLease, NativeAsyncEventStore } from '../persistence/store.js';
import { ClusterMembershipCoordinator } from '../transport/cluster-membership.js';
import { FrontendMembershipCoordinator } from '../transport/frontend-membership.js';
import type { ServerConfig } from './config.js';
import type { RegisterStartupCleanup } from './startup-resources.js';

export interface ServerMembership {
  /** Present on frontend roles; its live host count scales the frontend rate limits. */
  frontend: FrontendMembershipCoordinator | undefined;
  cluster: ClusterMembershipCoordinator | undefined;
}

/** Builds and starts the membership coordinators for the roles this process serves. */
export function startMembership(
  config: ServerConfig,
  asyncStore: NativeAsyncEventStore | undefined,
  historyClient: TemporalHistoryClient | undefined,
  registerCleanup?: RegisterStartupCleanup,
): ServerMembership {
  const { roles, serviceRole } = config;
  let frontendMembershipCoordinator: FrontendMembershipCoordinator | undefined;
  let clusterMembershipCoordinator: ClusterMembershipCoordinator | undefined;
  if (roles.runsFrontend) {
    const frontendMembership = asyncStore ?? (historyClient ? {
      upsertFrontendHost: (lease: FrontendHostLease) =>
        historyClient.registerFrontendHost(lease.hostId, lease.serviceAddress, lease.leaseUntil),
      countActiveFrontendHosts: (now: number) => historyClient.countActiveFrontendHosts(now),
      removeFrontendHost: (hostId: string) => historyClient.removeFrontendHost(hostId),
    } : undefined);
    if (!frontendMembership) throw new Error('Frontend service requires History membership storage');
    frontendMembershipCoordinator = new FrontendMembershipCoordinator(frontendMembership, {
      serviceAddress: config.frontendAddress,
    });
    const coordinator = frontendMembershipCoordinator;
    registerCleanup?.(() => coordinator.close());
    frontendMembershipCoordinator.start();
  }
  const clusterMembershipStore = asyncStore ?? (historyClient ? {
    upsertClusterServiceMember: (member: Parameters<NativeAsyncEventStore['upsertClusterServiceMember']>[0]) =>
      historyClient.registerClusterServiceMember(member),
    removeClusterServiceMember: (hostId: string) => historyClient.removeClusterServiceMember(hostId),
  } : undefined);
  const historyAddress = config.history.address;
  const clusterMembershipMembers: Array<{ role: ClusterServiceRole; serviceAddress: string }> = [
    ...(roles.runsFrontend ? [{ role: 'frontend' as const, serviceAddress: config.cluster.address }] : []),
    ...(roles.runsHistoryService ? [{
      role: 'history' as const,
      serviceAddress: historyAddress.replace(/^0\.0\.0\.0:/, `${hostname()}:`),
    }] : []),
    ...(roles.runsMatching ? [{ role: 'matching' as const, serviceAddress: config.matching.advertiseAddress }] : []),
    ...(roles.runsBackgroundProcessors ? [{
      role: 'worker' as const,
      serviceAddress: (serviceRole === 'worker' ? config.history.serviceAdvertiseAddress : historyAddress)
        .replace(/^0\.0\.0\.0:/, `${hostname()}:`),
    }] : []),
  ];
  if (clusterMembershipMembers.length > 0) {
    if (!clusterMembershipStore) throw new Error('Cluster service membership requires History persistence');
    clusterMembershipCoordinator = new ClusterMembershipCoordinator(clusterMembershipStore, {
      members: clusterMembershipMembers,
    });
    const coordinator = clusterMembershipCoordinator;
    registerCleanup?.(() => coordinator.close());
    clusterMembershipCoordinator.start();
  }
  return { frontend: frontendMembershipCoordinator, cluster: clusterMembershipCoordinator };
}
