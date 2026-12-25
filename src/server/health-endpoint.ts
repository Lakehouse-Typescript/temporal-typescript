/** GET /healthz for load balancers and orchestrators, reporting whether this role can serve traffic. */
import { createServer, type Server as HttpServer } from 'node:http';
import type { ServerConfig } from './config.js';
import type { ServerLifecycle } from './lifecycle.js';
import {
  closeHttpRequestAfterResponse,
  drainOrCloseRejectedHttpRequest,
  httpRequestHasBody,
} from '../transport/http-request-lifecycle.js';

export interface HealthEndpointDependencies {
  config: ServerConfig;
  lifecycle: ServerLifecycle;
  matchingReady: () => Promise<boolean>;
  historyReady: () => Promise<boolean>;
}

/** Builds the health server; it is not listening until the entry point starts it. */
export function createHealthServer(deps: HealthEndpointDependencies): HttpServer {
  const { config, lifecycle, matchingReady, historyReady } = deps;
  const { serviceRole } = config;
  return createServer((request, response) => {
    if (request.method !== 'GET' || request.url?.split('?')[0] !== '/healthz') {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(request.method === 'GET' ? 404 : 405, { allow: 'GET' }).end();
      return;
    }
    if (httpRequestHasBody(request)) {
      closeHttpRequestAfterResponse(request, response);
      response.writeHead(400, { 'cache-control': 'no-store' }).end();
      return;
    }
    void (async () => {
      const ready = async (): Promise<boolean> => {
        if (serviceRole === 'matching') return matchingReady();
        if (serviceRole === 'all') return await historyReady() && await matchingReady();
        return historyReady();
      };
      const serving = !lifecycle.shuttingDown && await ready() && !lifecycle.shuttingDown;
      response.writeHead(serving ? 200 : 503, {
        'cache-control': 'no-store',
        'content-type': 'application/json',
      }).end(JSON.stringify({ status: serving ? 'SERVING' : 'NOT_SERVING' }));
    })().catch(() => {
      response.writeHead(503, { 'cache-control': 'no-store', 'content-type': 'application/json' })
        .end(JSON.stringify({ status: 'NOT_SERVING' }));
    });
  });
}
