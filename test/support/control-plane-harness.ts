import {
  credentials,
  makeGenericClientConstructor,
  Server,
  ServerCredentials,
  type ServiceDefinition,
  type ServiceError,
} from '@grpc/grpc-js';
import { TemporalAdminService, type TemporalAdminClusterInfo } from '../../src/history/admin-service.js';
import { TemporalWorkflowService } from '../../src/history/workflow-service.js';
import { TemporalOperatorService } from '../../src/operator/operator-service.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../../src/persistence/sqlite-store.js';
import {
  adminServiceDefinition,
  operatorServiceDefinition,
  workflowServiceDefinition,
} from '../../src/transport/proto-service.js';
import type { InProcessService, RpcResponse } from './in-process-service.js';

type UnaryMethod = (
  request: Record<string, unknown>,
  options: { deadline: Date },
  callback: (error: ServiceError | null, response?: RpcResponse) => void,
) => unknown;
type Rpc = (methodName: string, request: Record<string, unknown>) => Promise<RpcResponse>;

export const testClusterName = 'test-cluster';
export const testHistoryShardCount = 4;

export interface ControlPlaneHarness extends InProcessService {
  operator: Rpc;
  admin: Rpc;
  operatorService: TemporalOperatorService;
  adminService: TemporalAdminService;
  clusterInfo: TemporalAdminClusterInfo;
}

function clientRpc(definition: ServiceDefinition, name: string, address: string): { rpc: Rpc; close(): void } {
  const Client = makeGenericClientConstructor(definition, name);
  const client = new Client(address, credentials.createInsecure());
  return {
    rpc(methodName, request) {
      const method = (client as unknown as Record<string, UnaryMethod>)[methodName];
      if (!method) throw new Error(`${name} client has no ${methodName} method`);
      return new Promise((resolve, reject) => {
        method.call(client, request, { deadline: new Date(Date.now() + 5_000) }, (error, response) => {
          if (error) reject(error);
          else resolve(response ?? {});
        });
      });
    },
    close: () => client.close(),
  };
}

/**
 * Serves the WorkflowService, OperatorService and AdminService over one in-memory SQLite store
 * on a loopback port, wired the way the server process wires them (without a Matching client).
 */
export async function startControlPlaneHarness(): Promise<ControlPlaneHarness> {
  const store = new SQLiteEventStore(':memory:', testClusterName);
  const asyncStore = asyncifySQLiteEventStore(store);
  const service = new TemporalWorkflowService(asyncStore, { pollTimeoutMs: 50, clusterName: testClusterName });
  await service.initialize();
  const operatorService = new TemporalOperatorService(
    asyncStore, 0, '127.0.0.1:7233', testClusterName, '127.0.0.1:7243', 1, 10, testHistoryShardCount,
  );
  const clusterInfo: TemporalAdminClusterInfo = {
    clusterId: 'test-cluster-id',
    clusterName: testClusterName,
    clusterAddress: '127.0.0.1:7233',
    historyShardCount: testHistoryShardCount,
    persistenceStore: 'sqlite',
    visibilityStore: 'sqlite',
    initialFailoverVersion: 1,
    failoverVersionIncrement: 10,
    httpAddress: '127.0.0.1:7243',
    historyAddress: '127.0.0.1:7234',
  };
  const adminService = new TemporalAdminService(asyncStore, clusterInfo, operatorService, service);
  const server = new Server();
  server.addService(workflowServiceDefinition, service.handlers());
  server.addService(operatorServiceDefinition, operatorService.handlers());
  server.addService(adminServiceDefinition, adminService.handlers());
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (error, boundPort) => {
      if (error) reject(error);
      else resolve(boundPort);
    });
  });
  const address = `127.0.0.1:${port}`;
  const workflow = clientRpc(workflowServiceDefinition, 'WorkflowService', address);
  const operator = clientRpc(operatorServiceDefinition, 'OperatorService', address);
  const admin = clientRpc(adminServiceDefinition, 'AdminService', address);
  return {
    store,
    service,
    operatorService,
    adminService,
    clusterInfo,
    rpc: workflow.rpc,
    operator: operator.rpc,
    admin: admin.rpc,
    async close() {
      workflow.close();
      operator.close();
      admin.close();
      await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
      await service.close();
      store.close();
    },
  };
}
