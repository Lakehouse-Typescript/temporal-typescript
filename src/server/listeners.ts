/** Binds every gRPC and HTTP listener this role serves. */
import type { Server as HttpServer } from 'node:http';
import type { Server } from '@grpc/grpc-js';
import type { PrometheusHttpConfig } from '../transport/metrics.js';
import { grpcInternalServerCredentials, grpcServerCredentials } from '../transport/security.js';
import type { ServerConfig } from './config.js';
import type { GrpcServers } from './grpc-services.js';

function bindGrpcServer(
  target: Server,
  bindAddress: string,
  credentials: typeof grpcServerCredentials,
  description: string,
): Promise<void> {
  return new Promise((resolve, reject) => {
    target.bindAsync(bindAddress, credentials(), (error, boundPort) => {
      if (error) {
        reject(new Error(`${description} could not listen on ${bindAddress}: ${error.message}`));
        return;
      }
      console.log(`${description} listening on ${bindAddress} (port ${boundPort})`);
      resolve();
    });
  });
}

function listenHttpServer(
  target: HttpServer,
  port: number,
  host: string,
  description: string,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const onError = (error: Error): void => {
      reject(new Error(`${description} could not listen on ${host}:${port}: ${error.message}`));
    };
    target.once('error', onError);
    target.listen(port, host, () => {
      target.off('error', onError);
      target.on('error', error => console.error(`${description} error`, error));
      resolve();
    });
  });
}

export interface ListenerDependencies {
  config: ServerConfig;
  grpcServers: GrpcServers;
  callbackServer: HttpServer;
  healthServer: HttpServer;
  metricsServer: HttpServer;
  metricsConfig: PrometheusHttpConfig;
}

/** Starts every listener at once and waits for all of them; resolves with the ones that failed to bind. */
export async function startListeners(deps: ListenerDependencies): Promise<PromiseRejectedResult[]> {
  const { config, grpcServers, callbackServer, healthServer, metricsServer, metricsConfig } = deps;
  const { roles } = config;
  const listenerStartups: Promise<void>[] = [];
  if (roles.runsFrontend) {
    listenerStartups.push(bindGrpcServer(grpcServers.frontend, config.frontendAddress, grpcServerCredentials,
      'Temporal TypeScript API'));
  }
  if (roles.runsInternalHistoryApi) {
    listenerStartups.push(bindGrpcServer(grpcServers.historyApi, config.history.serviceAddress, grpcInternalServerCredentials,
      'Temporal TypeScript internal History API'));
  }
  if (roles.runsMatching) {
    listenerStartups.push(bindGrpcServer(grpcServers.matching, config.matching.address, grpcInternalServerCredentials,
      'Temporal TypeScript Matching service'));
  }
  if (roles.runsHistoryService) {
    listenerStartups.push(bindGrpcServer(grpcServers.history, config.history.address, grpcInternalServerCredentials,
      'Temporal TypeScript History service'));
  }
  if (roles.runsAdminService) {
    listenerStartups.push(bindGrpcServer(grpcServers.admin, config.adminAddress, grpcInternalServerCredentials,
      'Temporal TypeScript Admin service'));
  }
  if (roles.runsHttpIngress) {
    listenerStartups.push(listenHttpServer(callbackServer, config.http.port, config.http.host, 'Temporal TypeScript HTTP ingress'));
  }
  if (roles.runsServiceHealth) {
    const { host, port } = config.health;
    listenerStartups.push(listenHttpServer(healthServer, port, host,
      'Temporal TypeScript service health endpoint').then(() => {
      console.log(`Temporal TypeScript service health endpoint listening on http://${host}:${port}/healthz`);
    }));
  }
  if (metricsConfig.enabled !== false) {
    listenerStartups.push(listenHttpServer(metricsServer, metricsConfig.port, metricsConfig.host,
      'Prometheus metrics endpoint').then(() => {
      console.log(`Prometheus metrics endpoint listening on http://${metricsConfig.host}:${metricsConfig.port}/metrics`);
    }));
  }
  return (await Promise.allSettled(listenerStartups))
    .filter((result): result is PromiseRejectedResult => result.status === 'rejected');
}
