/**
 * Outbound gRPC clients between this process and the other service roles. Clients connect lazily, on first call.
 */
import { TemporalHistoryClient } from '../history/history-client.js';
import { TemporalMatchingClient } from '../matching/matching-client.js';
import { GrpcServiceProxy } from '../transport/grpc-proxy.js';
import type { ServerConfig } from './config.js';
import type { RegisterStartupCleanup } from './startup-resources.js';

export interface ServiceClients {
  /** History-to-Matching task delivery and queries (history and all roles, and the worker role on shared databases). */
  matchingClient: TemporalMatchingClient | undefined;
  /** Matching-to-Matching poll forwarding; the History client above when this process has one. */
  matchingForwardClient: TemporalMatchingClient | undefined;
  /** Calls into the History service from the API, Matching, and all roles. */
  historyClient: TemporalHistoryClient | undefined;
  /** Forwards public WorkflowService, OperatorService, and TestService calls to History (API role). */
  historyServiceProxy: GrpcServiceProxy | undefined;
}

export function createServiceClients(config: ServerConfig, registerCleanup?: RegisterStartupCleanup): ServiceClients {
  const { serviceRole } = config;
  const matchingTargetAddresses = config.matching.targetAddresses;
  const matchingClient = serviceRole === 'history' || serviceRole === 'all' ||
    (serviceRole === 'worker' && config.persistence.driver !== 'sqlite')
    ? new TemporalMatchingClient(matchingTargetAddresses) : undefined;
  if (matchingClient) registerCleanup?.(() => matchingClient.close());
  const matchingForwardClient = config.roles.runsMatching
    ? matchingClient ?? new TemporalMatchingClient(matchingTargetAddresses)
    : matchingClient;
  if (matchingForwardClient && matchingForwardClient !== matchingClient) {
    registerCleanup?.(() => matchingForwardClient.close());
  }
  const historyClient = serviceRole === 'api' || serviceRole === 'matching' || serviceRole === 'all'
    ? new TemporalHistoryClient(config.history.target) : undefined;
  if (historyClient) registerCleanup?.(() => historyClient.close());
  const historyServiceProxy = serviceRole === 'api' ? new GrpcServiceProxy(config.history.serviceTarget) : undefined;
  if (historyServiceProxy) registerCleanup?.(() => historyServiceProxy.close());
  return { matchingClient, matchingForwardClient, historyClient, historyServiceProxy };
}
