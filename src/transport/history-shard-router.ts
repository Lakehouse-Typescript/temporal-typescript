import { Metadata } from '@grpc/grpc-js';
import { HistoryShardOwnershipLostError } from '../domain.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { acquireAddressedGrpcClient, closeAddressedGrpcClients } from './addressed-grpc-client-cache.js';
import { GrpcServiceProxy, type UnaryMethodDefinition } from './grpc-proxy.js';
import type { RpcCallContext, RpcOperation } from './grpc.js';

const shardRouteHopMetadata = 'temporal-history-shard-hop';
const maximumShardRouteHops = 8;

export class HistoryShardRequestRouter {
  private readonly proxies = new Map<string, GrpcServiceProxy>();
  private readonly activeProxyCalls = new Map<GrpcServiceProxy, number>();

  constructor(private readonly store: NativeAsyncEventStore) {}

  route(
    serviceDefinition: Record<string, unknown>,
    methodName: string,
    operation: RpcOperation,
  ): RpcOperation {
    const method = serviceDefinition[methodName] as UnaryMethodDefinition | undefined;
    if (!method) throw new Error(`RPC ${methodName} is missing from its service definition`);
    return async (request, isCancelled, context) => {
      try {
        return await operation(request, isCancelled, context);
      } catch (error) {
        if (!(error instanceof HistoryShardOwnershipLostError)) throw error;
        const metadata: Metadata = context?.metadata.clone() ?? new Metadata();
        const priorHopValue = metadata.get(shardRouteHopMetadata)[0];
        const hopCount = priorHopValue === undefined ? 0 : Number(priorHopValue.toString());
        if (!Number.isSafeInteger(hopCount) || hopCount < 0 || hopCount >= maximumShardRouteHops) throw error;
        const address = await this.store.getHistoryShardOwnerAddress(error.shardId);
        if (!address) throw error;
        const proxyLease = acquireAddressedGrpcClient(
          this.proxies,
          this.activeProxyCalls,
          address,
          () => new GrpcServiceProxy(address),
        );
        metadata.set(shardRouteHopMetadata, String(hopCount + 1));
        const routedContext: RpcCallContext = {
          metadata,
          deadline: context?.deadline ?? Date.now() + 30_000,
          ...(context?.onCancelled ? { onCancelled: context.onCancelled } : {}),
        };
        try {
          return await proxyLease.client.call(method, request, isCancelled, routedContext);
        } finally {
          proxyLease.release();
        }
      }
    };
  }

  close(): void {
    closeAddressedGrpcClients(this.proxies, this.activeProxyCalls);
  }
}
