import assert from 'node:assert/strict';
import { once } from 'node:events';
import { test } from 'node:test';
import { createHealthServer, type HealthEndpointDependencies } from '../src/server/health-endpoint.js';
import { PrometheusRpcMetrics } from '../src/transport/metrics.js';

test('Matching HTTP readiness follows gRPC readiness through History outages and shutdown', async t => {
  const lifecycle = { shuttingDown: false };
  let ready = false;
  const server = createHealthServer({
    config: { serviceRole: 'matching' }, lifecycle,
    matchingReady: async () => ready,
  } as unknown as HealthEndpointDependencies);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.close(); });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const check = async (status: number) => {
    const response = await fetch(`http://127.0.0.1:${address.port}/healthz`);
    assert.equal(response.status, status);
    assert.deepEqual(await response.json(), { status: status === 200 ? 'SERVING' : 'NOT_SERVING' });
  };
  await check(503);
  ready = true;
  await check(200);
  ready = false;
  await check(503);
  ready = true;
  lifecycle.shuttingDown = true;
  await check(503);
});

test('Matching backlog age is reported in seconds and resets once the queue drains', () => {
  const metrics = new PrometheusRpcMetrics();
  assert.doesNotMatch(metrics.render(), /temporal_matching_backlog_age_seconds/);
  metrics.recordBackgroundQueueSnapshot({ matching_tasks: 10 }, 10_000, 1_500);
  assert.match(metrics.render(), /^temporal_matching_backlog_age_seconds 1\.5$/m);
  metrics.recordBackgroundQueueSnapshot({ matching_tasks: 0 }, 11_000, 0);
  assert.match(metrics.render(), /^temporal_matching_backlog_age_seconds 0$/m);
});
