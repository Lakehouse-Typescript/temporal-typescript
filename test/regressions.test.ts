import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import type { PoolClient } from 'pg';
import { temporalProtoRoot } from '../src/temporal-proto.js';
import { EventType, historyEvent, historyEventId } from '../src/history/events.js';
import { TemporalAdminService, type TemporalAdminClusterInfo } from '../src/history/admin-service.js';
import { TemporalTestService } from '../src/history/test-service.js';
import { nextScheduleTime, normalizeScheduleSpec } from '../src/history/schedule-engine.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { ensurePostgresColumns } from '../src/persistence/postgres.js';
import { asServiceError, RpcError } from '../src/transport/grpc.js';
import { isRemoteHttpClient } from '../src/transport/http-gateway.js';

test('initializes a new SQLite store and its Matching payload view', () => {
  const store = new SQLiteEventStore(':memory:');
  try {
    assert.ok(Array.isArray(store.listNamespaces()));
  } finally {
    store.close();
  }
});

test('stops schedule search at the configured end time', () => {
  const spec = normalizeScheduleSpec({ cronString: ['0 0 1 1 * *'] });
  const endTime = Date.UTC(2024, 11, 31, 23, 59, 59);

  assert.equal(nextScheduleTime({ ...spec, endTime: { seconds: endTime / 1000, nanos: 0 } },
    Date.UTC(2024, 0, 2)), undefined);
});

test('ignores a client supplied leftmost forwarded address', () => {
  assert.equal(isRemoteHttpClient(
    '10.0.0.2',
    '127.0.0.1, 203.0.113.8',
    true,
    ['10.0.0.0/8'],
  ), true);
});

test('uses an idempotent PostgreSQL column addition after checking the catalog', async () => {
  const statements: string[] = [];
  const client = {
    async query(sql: string) {
      statements.push(sql);
      return sql.includes('SELECT EXISTS')
        ? { rows: [{ present: false }], rowCount: 1 }
        : { rows: [], rowCount: 0 };
    },
  } as unknown as PoolClient;

  await ensurePostgresColumns(client, 'workflow_executions', [['history_shard_id', 'integer NOT NULL DEFAULT 0']]);

  assert.equal(statements.length, 2);
  assert.match(statements[1]!, /ADD COLUMN IF NOT EXISTS "history_shard_id"/);
});

test('stops raw history scans at the requested end event', async () => {
  const events = [
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {}),
    historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {}),
    historyEvent(3, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {}),
  ];
  const requestedAfterIds: number[] = [];
  const store = {
    async getWorkflow() {
      return { namespaceId: 'namespace-id', workflowId: 'workflow-id', runId: 'run-id' };
    },
    async getArchivedWorkflow() {
      return undefined;
    },
    async listHistoryPage(_key: unknown, afterEventId: number, pageSize: number) {
      requestedAfterIds.push(afterEventId);
      return events.filter(event => historyEventId(event) > afterEventId).slice(0, pageSize);
    },
  } as unknown as NativeAsyncEventStore;
  const service = new TemporalAdminService(
    store,
    {} as TemporalAdminClusterInfo,
    {} as never,
    {} as never,
  ) as unknown as {
    getWorkflowExecutionRawHistory(request: Record<string, unknown>, versioned: boolean): Promise<{
      historyBatches: Array<{ data: Uint8Array }>;
    }>;
  };

  const response = await service.getWorkflowExecutionRawHistory({
    namespaceId: 'namespace-id',
    execution: { workflowId: 'workflow-id', runId: 'run-id' },
    endEventId: 2,
    endEventVersion: 0,
    maximumPageSize: 1,
  }, false);
  const decoded = temporalProtoRoot.temporal.api.history.v1.History.decode(response.historyBatches[0]!.data);

  assert.deepEqual(requestedAfterIds, [0]);
  assert.deepEqual(decoded.events.map(event => Number(event.eventId)), [1]);
});

test('relocks test-service time skipping after a cancelled sleep', async () => {
  let sleepRemoved = false;
  let clockLocked = false;
  const store = {
    async createTestServiceSleep() {
      return { targetTime: Date.now() + 1_000 };
    },
    async removeTestServiceSleep() {
      sleepRemoved = true;
    },
    async lockTestServiceTimeSkipping() {
      clockLocked = true;
      return {};
    },
  } as unknown as NativeAsyncEventStore;
  const service = new TemporalTestService(store) as unknown as {
    unlockTimeSkippingWithSleep(request: Record<string, unknown>, cancelled: () => boolean): Promise<unknown>;
  };

  await assert.rejects(
    service.unlockTimeSkippingWithSleep({ duration: { seconds: 1 } }, () => true),
    (error: { code?: number }) => error.code === status.CANCELLED,
  );

  assert.equal(sleepRemoved, true);
  assert.equal(clockLocked, true);
});

test('rejects unsafe PostgreSQL table identifiers before querying the catalog', async () => {
  let queried = false;
  const client = {
    async query() {
      queried = true;
      return { rows: [], rowCount: 0 };
    },
  } as unknown as PoolClient;

  await assert.rejects(
    ensurePostgresColumns(client, 'workflow_executions; DROP TABLE namespaces', []),
    /Invalid PostgreSQL identifier/,
  );
  assert.equal(queried, false);
});

test('preserves Any type URLs in rich gRPC error details', () => {
  const error = asServiceError(new RpcError(status.INVALID_ARGUMENT, 'Invalid update', [{
    typeUrl: 'type.googleapis.com/temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure',
    value: new Uint8Array([1, 2, 3]),
  }]));
  const encoded = error.metadata.get('grpc-status-details-bin')[0];
  assert.ok(encoded instanceof Buffer);
  const decoded = temporalProtoRoot.google.rpc.Status.decode(encoded);

  assert.equal(decoded.details[0]?.type_url,
    'type.googleapis.com/temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure');
  assert.deepEqual(Array.from(decoded.details[0]?.value ?? []), [1, 2, 3]);
});

test('reopens an existing SQLite database whose triggers use custom SQL functions', async () => {
  const { mkdtempSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { SQLiteEventStore } = await import('../src/persistence/sqlite-store.js');
  const directory = mkdtempSync(join(tmpdir(), 'temporal-sqlite-reopen-'));
  const filename = join(directory, 'temporal.sqlite');
  try {
    new SQLiteEventStore(filename, 'test-cluster').close();
    const reopened = new SQLiteEventStore(filename, 'test-cluster');
    reopened.close();
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
