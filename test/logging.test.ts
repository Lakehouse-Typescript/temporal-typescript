import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Metadata } from '@grpc/grpc-js';
import {
  currentLogContext,
  installStructuredConsole,
  logFormatFromEnvironment,
  logLevelFromEnvironment,
  logRecord,
  withLogContext,
} from '../src/logging.js';
import { rpcLogFields, unary } from '../src/transport/grpc.js';

const now = new Date('2026-01-02T03:04:05.000Z');

test('console arguments become one structured record', () => {
  const error = new Error('disk full', { cause: new Error('ENOSPC') });
  const record = logRecord('ERROR', ['Failed to process timeout task for ns/wf', error], now);
  assert.equal(record.severity, 'ERROR');
  assert.equal(record.time, '2026-01-02T03:04:05.000Z');
  assert.equal(record.message, 'Failed to process timeout task for ns/wf');
  assert.deepEqual((record.error as Record<string, unknown>).cause, {
    name: 'Error', message: 'ENOSPC', stack: (error.cause as Error).stack,
  });

  const withFields = logRecord('INFO', ['shard acquired', { shardId: 7, owner: 'host-a' }], now);
  assert.equal(withFields.message, 'shard acquired');
  assert.equal(withFields.shardId, 7);
});

test('pre-formatted JSON log lines keep their fields and severity', () => {
  const record = logRecord('INFO', [JSON.stringify({ severity: 'ERROR', event: 'temporal.unexpected_error', errorId: 'x' })], now);
  assert.equal(record.severity, 'ERROR');
  assert.equal(record.errorId, 'x');
  assert.equal(record.message, 'temporal.unexpected_error');
  assert.equal(record.time, now.toISOString());
});

test('the structured console writes JSON lines, filters by level, and can be restored', () => {
  const out: string[] = [];
  const err: string[] = [];
  const restore = installStructuredConsole({
    format: 'json', level: 'INFO', stdout: line => out.push(line), stderr: line => err.push(line),
  });
  try {
    console.debug('hidden');
    console.log('started', { port: 7233 });
    console.error('failed', new Error('boom'));
  } finally {
    restore();
  }
  assert.equal(out.length, 1);
  assert.equal(JSON.parse(out[0]!).port, 7233);
  assert.equal(err.length, 1);
  assert.equal(JSON.parse(err[0]!).error.message, 'boom');
});

test('log settings are validated', () => {
  assert.equal(logFormatFromEnvironment({}), 'text');
  assert.equal(logFormatFromEnvironment({ TEMPORAL_LOG_FORMAT: 'JSON' }), 'json');
  assert.throws(() => logFormatFromEnvironment({ TEMPORAL_LOG_FORMAT: 'xml' }), /TEMPORAL_LOG_FORMAT/);
  assert.equal(logLevelFromEnvironment({ TEMPORAL_LOG_LEVEL: 'warn' }), 'WARNING');
  assert.throws(() => logLevelFromEnvironment({ TEMPORAL_LOG_LEVEL: 'loud' }), /TEMPORAL_LOG_LEVEL/);
});

test('log context fields reach every record written during the work, across awaits, and nest', async () => {
  const record = await withLogContext({ namespace: 'orders', workflowId: 'wf-1', runId: undefined }, async () => {
    await new Promise(resolve => setImmediate(resolve));
    return withLogContext({ runId: 'run-1', task: '' }, () => logRecord('INFO', ['inside', { workflowId: 'explicit' }], now));
  });
  assert.equal(record.namespace, 'orders');
  assert.equal(record.runId, 'run-1');
  assert.equal(record.workflowId, 'explicit', 'a field the call passes wins over the context');
  assert.equal('task' in record, false, 'empty fields are left out');
  assert.equal(currentLogContext(), undefined, 'the context ends with the work');
  assert.equal('namespace' in logRecord('INFO', ['outside'], now), false);
  const preformatted = withLogContext({ rpc: '/x' }, () => logRecord('ERROR', [JSON.stringify({ event: 'e' })], now));
  assert.equal(preformatted.rpc, '/x');
});

test('an RPC that fails unexpectedly logs its error with the RPC and workflow it acted on', async () => {
  const lines: string[] = [];
  const restore = installStructuredConsole({ format: 'json', level: 'INFO', stdout: line => lines.push(line), stderr: line => lines.push(line) });
  try {
    const handler = unary(async () => {
      await new Promise(resolve => setImmediate(resolve));
      throw new Error('store exploded');
    });
    const call = {
      metadata: new Metadata(),
      request: { namespace: 'orders', workflowExecution: { workflowId: 'wf-1', runId: 'run-1' }, taskQueue: { name: 'q' } },
      cancelled: false,
      getDeadline: () => Infinity,
      getPath: () => '/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution',
      on: () => undefined,
      removeListener: () => undefined,
    };
    const error = await new Promise<unknown>(resolve => {
      handler(call as unknown as Parameters<typeof handler>[0], failure => resolve(failure));
    });
    assert.ok(error);
  } finally {
    restore();
  }
  const record = lines.map(line => JSON.parse(line) as Record<string, unknown>)
    .find(entry => entry.event === 'temporal.unexpected_error');
  assert.ok(record, 'the unexpected error is logged');
  assert.equal(record.rpc, '/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution');
  assert.equal(record.namespace, 'orders');
  assert.equal(record.workflowId, 'wf-1');
  assert.equal(record.runId, 'run-1');
  assert.equal(record.taskQueue, 'q');
});

test('RPC log fields come from the request fields Temporal requests share', () => {
  assert.deepEqual(rpcLogFields('/p', { namespace: 'n', execution: { workflowId: 'w' }, runId: 'r' }),
    { rpc: '/p', namespace: 'n', workflowId: 'w', runId: 'r', taskQueue: undefined });
  assert.deepEqual(rpcLogFields('/p', undefined), { rpc: '/p' });
});
