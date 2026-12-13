/** GET /healthz for load balancers and orchestrators, reporting whether this role can serve traffic. */
import { createServer, type Server as HttpServer } from 'node:http';
import type { TemporalHistoryClient } from '../history/history-client.js';
import type { AsyncMatchingTaskStore } from '../matching/matching-task-store.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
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
  asyncStore: NativeAsyncEventStore | undefined;
  matchingTaskQueue: AsyncMatchingTaskStore | undefined;
  historyClient: TemporalHistoryClient | undefined;
  historyReady: () => Promise<boolean>;
}

/** Builds the health server; it is not listening until the entry point starts it. */
export function createHealthServer(deps: HealthEndpointDependencies): HttpServer {
  const { config, lifecycle, asyncStore, matchingTaskQueue, historyClient, historyReady } = deps;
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
      let serving: boolean;
      if (lifecycle.shuttingDown) {
        serving = false;
      } else if (serviceRole === 'matching') {
        if (!matchingTaskQueue) throw new Error('Matching task storage is not configured');
        await matchingTaskQueue.healthCheck();
        serving = true;
      } else if (serviceRole === 'all') {
        if (!matchingTaskQueue || !historyClient) throw new Error('Matching task service is not configured');
        await matchingTaskQueue.healthCheck();
        serving = await historyReady() && await historyClient.isHistoryServiceServing();
      } else {
        serving = await asyncStore?.hasOwnedHistoryShards() === true;
      }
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
