import {
  credentials,
  Metadata,
  makeGenericClientConstructor,
  Server,
  ServerCredentials,
  type ServiceError,
} from '@grpc/grpc-js';
import { TemporalWorkflowService, type TemporalWorkflowServiceOptions } from '../../src/history/workflow-service.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../../src/persistence/sqlite-store.js';
import { workflowServiceDefinition } from '../../src/transport/proto-service.js';

export type RpcResponse = Record<string, any>;
type UnaryMethod = (
  request: Record<string, unknown>,
  metadata: Metadata,
  options: { deadline: Date | number },
  callback: (error: ServiceError | null, response?: RpcResponse) => void,
) => unknown;
type AsyncStore = ReturnType<typeof asyncifySQLiteEventStore>;

export interface InProcessService {
  store: SQLiteEventStore;
  service: TemporalWorkflowService;
  rpc(methodName: string, request: Record<string, unknown>, deadline?: Date | number, metadata?: Metadata): Promise<RpcResponse>;
  close(): Promise<void>;
}

/**
 * Starts a WorkflowService over an in-memory SQLite store on a loopback gRPC port. `wrapStore`
 * lets a test interpose on store calls, for example to run a competing request at the exact
 * moment the service commits.
 */
export async function startInProcessService(
  wrapStore: (store: AsyncStore) => AsyncStore = store => store,
  options: TemporalWorkflowServiceOptions = {},
): Promise<InProcessService> {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  const service = new TemporalWorkflowService(wrapStore(asyncifySQLiteEventStore(store)), {
    pollTimeoutMs: 50, clusterName: 'test-cluster', ...options,
  });
  const served = await serveOverGrpc(service);
  return {
    store,
    service,
    rpc: served.rpc,
    async close() {
      await served.close();
      store.close();
    },
  };
}

/**
 * Starts a second WorkflowService over the same store, as another History process would be during a shard handoff:
 * its writes are not serialized with the first service's, only checked against them by the store.
 */
export async function startPeerService(store: SQLiteEventStore): Promise<Omit<InProcessService, 'store'>> {
  return serveOverGrpc(new TemporalWorkflowService(asyncifySQLiteEventStore(store), { pollTimeoutMs: 50, clusterName: 'test-cluster' }));
}

async function serveOverGrpc(service: TemporalWorkflowService): Promise<Omit<InProcessService, 'store'>> {
  await service.initialize();
  const server = new Server();
  server.addService(workflowServiceDefinition, service.handlers());
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (error, boundPort) => {
      if (error) reject(error);
      else resolve(boundPort);
    });
  });
  const WorkflowClient = makeGenericClientConstructor(workflowServiceDefinition, 'WorkflowService');
  const client = new WorkflowClient(`127.0.0.1:${port}`, credentials.createInsecure());
  return {
    service,
    rpc(methodName, request, deadline = new Date(Date.now() + 5_000), metadata = new Metadata()) {
      const method = (client as unknown as Record<string, UnaryMethod>)[methodName];
      if (!method) throw new Error(`WorkflowService client has no ${methodName} method`);
      return new Promise((resolve, reject) => {
        method.call(client, request, metadata, { deadline }, (error, response) => {
          if (error) reject(error);
          else resolve(response ?? {});
        });
      });
    },
    async close() {
      client.close();
      await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
      await service.close();
    },
  };
}

/**
 * Wraps a store so that, the first time `method` is called with `firstArgument`, `beforeCall` runs
 * to completion before the real call proceeds.
 */
export function interposeOnce<Store extends object>(
  method: string,
  matches: (args: unknown[]) => boolean,
  beforeCall: () => Promise<unknown>,
): (store: Store) => Store {
  let pending = true;
  return store => new Proxy(store, {
    get(target, property, receiver) {
      const value = Reflect.get(target, property, receiver) as unknown;
      if (property !== method || typeof value !== 'function') return value;
      return async (...args: unknown[]) => {
        if (pending && matches(args)) {
          pending = false;
          await beforeCall();
        }
        return (value as (...callArgs: unknown[]) => unknown).apply(target, args);
      };
    },
  });
}
