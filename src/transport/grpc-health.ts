import {
  status as grpcStatus,
  type Client,
  type MethodDefinition,
  type ServerWritableStream,
  type ServerUnaryCall,
  type sendUnaryData,
  type UntypedServiceImplementation,
} from '@grpc/grpc-js';
import { healthServiceDefinition } from './proto-service.js';
import { asServiceError, RpcError } from './grpc.js';

const servingStatus = {
  UNKNOWN: 0,
  SERVING: 1,
  NOT_SERVING: 2,
  SERVICE_UNKNOWN: 3,
} as const;

type ServingStatus = typeof servingStatus[keyof typeof servingStatus];
type HealthRequest = { service?: string };
type HealthResponse = { status: ServingStatus };
type ReadinessCheck = () => boolean | Promise<boolean>;
type HealthWatcher = {
  call: ServerWritableStream<HealthRequest, HealthResponse>;
  service: string;
  lastStatus?: ServingStatus;
};

interface HealthMethodDefinition extends MethodDefinition<unknown, unknown> {
  path: string;
}

const checkMethod = healthServiceDefinition.check as HealthMethodDefinition;

export function checkGrpcServiceHealth(client: Client, service: string, timeoutMs = 2_000): Promise<boolean> {
  return new Promise(resolve => {
    client.makeUnaryRequest(
      checkMethod.path,
      checkMethod.requestSerialize as (value: { service: string }) => Buffer,
      checkMethod.responseDeserialize as (value: Buffer) => HealthResponse,
      { service },
      { deadline: Date.now() + timeoutMs },
      (error, response) => resolve(!error && response?.status === servingStatus.SERVING),
    );
  });
}

export class GrpcHealthService {
  private readonly statuses = new Map<string, ServingStatus>();
  private readonly watchers = new Set<HealthWatcher>();
  private pollInterval: ReturnType<typeof setInterval> | undefined;
  private refreshInProgress: Promise<void> | undefined;
  private shutDown = false;

  constructor(private readonly readiness: Record<string, ReadinessCheck>) {
    this.statuses.set('', servingStatus.UNKNOWN);
    for (const service of Object.keys(readiness)) this.statuses.set(service, servingStatus.UNKNOWN);
  }

  handlers(): UntypedServiceImplementation {
    return {
      check: (call: ServerUnaryCall<HealthRequest, HealthResponse>, callback: sendUnaryData<HealthResponse>) => {
        void this.refresh().then(() => {
          const service = call.request.service ?? '';
          const value = this.statuses.get(service);
          if (value === undefined) {
            callback(asServiceError(new RpcError(grpcStatus.NOT_FOUND, `Health status is not available for service ${service}`)));
            return;
          }
          callback(null, { status: value });
        }).catch(error => callback(asServiceError(error, '/grpc.health.v1.Health/Check')));
      },
      list: (_call: ServerUnaryCall<Record<string, never>, { statuses: Record<string, HealthResponse> }>,
        callback: sendUnaryData<{ statuses: Record<string, HealthResponse> }>) => {
        void this.refresh().then(() => {
          callback(null, {
            statuses: Object.fromEntries([...this.statuses].map(([service, value]) => [service, { status: value }])),
          });
        }).catch(error => callback(asServiceError(error, '/grpc.health.v1.Health/List')));
      },
      watch: (call: ServerWritableStream<HealthRequest, HealthResponse>) => this.watch(call),
    };
  }

  shutdown(): void {
    this.shutDown = true;
    if (this.pollInterval) clearInterval(this.pollInterval);
    this.pollInterval = undefined;
    for (const service of this.statuses.keys()) this.statuses.set(service, servingStatus.NOT_SERVING);
    this.notifyWatchers();
    for (const watcher of [...this.watchers]) watcher.call.end();
    this.watchers.clear();
  }

  private watch(call: ServerWritableStream<HealthRequest, HealthResponse>): void {
    const watcher: HealthWatcher = { call, service: call.request.service ?? '' };
    if (this.shutDown) {
      call.write({ status: servingStatus.NOT_SERVING });
      call.end();
      return;
    }
    const remove = (): void => this.removeWatcher(watcher);
    this.watchers.add(watcher);
    call.once('cancelled', remove);
    call.once('close', remove);
    if (call.cancelled) {
      remove();
      return;
    }

    this.notifyWatcher(watcher);
    if (!this.pollInterval) {
      this.pollInterval = setInterval(() => {
        void this.refresh().catch(() => undefined);
      }, 2_000);
      this.pollInterval.unref();
    }
    void this.refresh().catch(() => undefined);
  }

  private removeWatcher(watcher: HealthWatcher): void {
    this.watchers.delete(watcher);
    if (this.watchers.size === 0 && this.pollInterval) {
      clearInterval(this.pollInterval);
      this.pollInterval = undefined;
    }
  }

  private notifyWatchers(): void {
    for (const watcher of this.watchers) this.notifyWatcher(watcher);
  }

  private notifyWatcher(watcher: HealthWatcher): void {
    if (watcher.call.cancelled) return;
    const nextStatus = this.statuses.get(watcher.service) ?? servingStatus.SERVICE_UNKNOWN;
    if (watcher.lastStatus === nextStatus) return;
    watcher.lastStatus = nextStatus;
    watcher.call.write({ status: nextStatus });
  }

  private refresh(): Promise<void> {
    if (this.shutDown) return Promise.resolve();
    if (this.refreshInProgress) return this.refreshInProgress;
    const refresh = Promise.all(Object.entries(this.readiness).map(async ([service, check]) => {
      const serving = await Promise.resolve().then(() => check()).catch(() => false);
      return [service, serving ? servingStatus.SERVING : servingStatus.NOT_SERVING] as const;
    })).then(serviceStatuses => {
      if (this.shutDown) return;
      for (const [service, value] of serviceStatuses) this.statuses.set(service, value);
      this.statuses.set('', serviceStatuses.length > 0 && serviceStatuses.every(([, value]) => value === servingStatus.SERVING)
        ? servingStatus.SERVING : servingStatus.NOT_SERVING);
      this.notifyWatchers();
    }).finally(() => {
      if (this.refreshInProgress === refresh) this.refreshInProgress = undefined;
    });
    this.refreshInProgress = refresh;
    return refresh;
  }
}
