import {
  Client,
  Metadata,
  status,
  type ClientUnaryCall,
  type ServiceError,
  type UntypedServiceImplementation,
} from '@grpc/grpc-js';
import { grpcChannelCredentials } from './security.js';
import { grpcMessageSizeOptions, RpcError, type RpcCallContext, unary } from './grpc.js';
import { checkGrpcServiceHealth } from './grpc-health.js';

export interface UnaryMethodDefinition {
  path: string;
  requestSerialize(value: unknown): Buffer;
  responseDeserialize(value: Buffer): unknown;
}

export class GrpcServiceProxy {
  private readonly client: Client;

  constructor(address: string) {
    this.client = new Client(address, grpcChannelCredentials(), grpcMessageSizeOptions);
  }

  handlers(
    serviceDefinition: Record<string, unknown>,
    stripMetadataKeys: readonly string[] = [],
  ): UntypedServiceImplementation {
    const handlers: UntypedServiceImplementation = {};
    for (const [name, definition] of Object.entries(serviceDefinition)) {
      const method = definition as UnaryMethodDefinition;
      handlers[name] = unary((request, isCancelled, context) => {
        if (!context || stripMetadataKeys.length === 0) return this.forward(method, request, isCancelled, context);
        const metadata = context.metadata.clone();
        for (const key of stripMetadataKeys) metadata.remove(key);
        return this.forward(method, request, isCancelled, { ...context, metadata });
      });
    }
    return handlers;
  }

  close(): void {
    this.client.close();
  }

  /** Forwards `request`, a decoded message of `method`'s request type, which the proxy does not read. */
  call(
    method: UnaryMethodDefinition,
    request: object,
    isCancelled: () => boolean,
    context?: RpcCallContext,
  ): Promise<unknown> {
    return this.forward(method, request, isCancelled, context);
  }

  isServiceServing(service: string): Promise<boolean> {
    return checkGrpcServiceHealth(this.client, service);
  }

  private forward(
    method: UnaryMethodDefinition,
    request: object,
    isCancelled: () => boolean,
    context?: RpcCallContext,
  ): Promise<unknown> {
    if (isCancelled()) return Promise.reject(new RpcError(status.CANCELLED, 'Request was cancelled'));
    return new Promise((resolve, reject) => {
      let settled = false;
      let cancellationPoll: ReturnType<typeof setInterval> | undefined;
      let removeCancellationListener: (() => void) | undefined;
      const finish = <T>(callback: (value: T) => void, value: T): void => {
        if (settled) return;
        settled = true;
        if (cancellationPoll) clearInterval(cancellationPoll);
        removeCancellationListener?.();
        callback(value);
      };
      const upstreamCall: ClientUnaryCall = this.client.makeUnaryRequest<object, unknown>(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        request,
        context?.metadata ?? new Metadata(),
        context ? { deadline: context.deadline } : {},
        (error, response) => {
          if (error) {
            finish(reject, error as ServiceError);
          } else {
            finish(resolve, response);
          }
        },
      );
      if (settled) return;
      const cancelUpstream = (): void => {
        if (settled) return;
        upstreamCall?.cancel();
        finish(reject, new RpcError(status.CANCELLED, 'Request was cancelled'));
      };
      if (context?.onCancelled) {
        removeCancellationListener = context.onCancelled(cancelUpstream);
        if (isCancelled()) cancelUpstream();
      } else {
        cancellationPoll = setInterval(() => {
          if (isCancelled()) cancelUpstream();
        }, 25);
      }
    });
  }
}
