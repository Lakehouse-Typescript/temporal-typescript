/**
 * History store behaviour against real PostgreSQL and MySQL servers (skipped unless
 * TEMPORAL_TEST_POSTGRES_URL / TEMPORAL_TEST_MYSQL_URL are set). Every expectation is PostgreSQL's,
 * so the MySQL runs check the compatibility layer reproduces it.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, describe, test } from 'node:test';
import type { NewTask, VisibilityOrder, WorkflowFilter, WorkflowKey, WorkflowListCursor } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { connectMySqlHistoryExecutionStore } from '../src/persistence/mysql-history-execution-store.js';
import { createPostgresPool } from '../src/persistence/postgres.js';
import {
  PostgresHistoryExecutionStore,
  type PostgresHistoryExecutionStoreOptions,
} from '../src/persistence/postgres-history-execution-store.js';
import { temporal } from '../src/temporal-proto.js';
import {
  createFreshDatabase,
  freshDatabase,
  sqlTestOptions,
  sqlTestUrl,
  withRawConnection,
  type FreshDatabase,
  type SqlBackend,
} from './sql-test-databases.js';
import { completedEvent, newNamespace, workflowKey, workflowStart } from './support/history-contract-fixtures.js';
import { openHistoryStore } from './support/history-store-backends.js';

const { IndexedValueType } = temporal.api.enums.v1;
const SHARD_COUNT = 16;

interface StatementRecorder {
  statements: string[];
  recording: boolean;
}

function newRecorder(): StatementRecorder {
  return { statements: [], recording: false };
}

async function recorded<T>(recorder: StatementRecorder, operation: () => Promise<T>): Promise<{ result: T; statements: string[] }> {
  recorder.statements = [];
  recorder.recording = true;
  try {
    const result = await operation();
    return { result, statements: recorder.statements };
  } finally {
    recorder.recording = false;
  }
}

/** Connects a History store whose statements (in PostgreSQL dialect) are captured by `recorder`. */
async function connectStore(
  database: FreshDatabase,
  options: PostgresHistoryExecutionStoreOptions = {},
  recorder?: StatementRecorder,
): Promise<PostgresHistoryExecutionStore> {
  const record = (sql: string): void => {
    if (recorder?.recording) recorder.statements.push(sql.trim().replace(/\s+/g, ' '));
  };
  const storeOptions: PostgresHistoryExecutionStoreOptions = {
    historyShardCount: SHARD_COUNT,
    backgroundProcessor: false,
    localClusterName: 'sql-test-cluster',
    ...options,
  };
  if (database.backend === 'mysql') {
    return connectMySqlHistoryExecutionStore(database.url, storeOptions, {
      interceptor: async (_connection, sql) => {
        record(sql);
        return undefined;
      },
    });
  }
  const pool = createPostgresPool({
    connectionString: database.url,
    maxConnections: 4,
    applicationName: 'temporal-sql-test',
  });
  pool.on('connect', client => {
    const query = client.query.bind(client) as (...args: unknown[]) => unknown;
    (client as unknown as { query: (...args: unknown[]) => unknown }).query = (...args: unknown[]) => {
      const sql = typeof args[0] === 'string' ? args[0] : (args[0] as { text?: unknown } | undefined)?.text;
      if (typeof sql === 'string') record(sql);
      return query(...args);
    };
  });
  return PostgresHistoryExecutionStore.connectWithPool(pool, { ...storeOptions, ownsPool: true });
}

function intPayload(value: number | string): Record<string, unknown> {
  return { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from(JSON.stringify(value)) };
}

function countMatching(statements: readonly string[], pattern: RegExp): number {
  return statements.filter(statement => pattern.test(statement)).length;
}

for (const backend of ['postgres', 'mysql'] as const satisfies readonly SqlBackend[]) {
  describe(`History store on real ${backend}`, { skip: sqlTestUrl(backend) ? false : `set the ${backend} test URL to run` }, () => {
    const recorder = newRecorder();
    const namespaceId = randomUUID();
    const base = 1_700_000_000_000;
    let database: FreshDatabase;
    let store: PostgresHistoryExecutionStore;

    const key = (workflowId: string): WorkflowKey => ({ namespaceId, workflowId, runId: `run-${workflowId}` });

    before(async () => {
      database = await createFreshDatabase(backend);
      store = await connectStore(database, {}, recorder);
      await store.ensureNamespace({
        id: namespaceId,
        name: `sql-test-${namespaceId}`,
        description: '',
        ownerEmail: '',
        retentionSeconds: 86_400,
        createdAt: Date.now(),
      });
      await store.addCustomSearchAttributes(namespaceId, {
        CustomIntField: IndexedValueType.INDEXED_VALUE_TYPE_INT,
        CustomKeywordField: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      });
      // w1 and w3 close (w3 later, with a longer history); w2 and w4 keep running.
      // w1 and w2 carry custom attributes; w3 and w4 have none.
      const seeds = [
        { workflowId: 'w1', closeAt: base + 10_000, extraEvents: 0, attributes: { CustomIntField: 3, CustomKeywordField: 'beta' } },
        { workflowId: 'w2', attributes: { CustomIntField: 1, CustomKeywordField: 'alpha' } },
        { workflowId: 'w3', closeAt: base + 20_000, extraEvents: 1 },
        { workflowId: 'w4' },
      ];
      for (const [index, seed] of seeds.entries()) {
        const startedAt = base + index * 1_000;
        const indexedFields = Object.fromEntries(Object.entries(seed.attributes ?? {})
          .map(([name, value]) => [name, intPayload(value)]));
        await store.startWorkflow({
          ...key(seed.workflowId),
          requestId: `${seed.workflowId}-request`,
          workflowType: 'ordering-workflow',
          taskQueue: 'ordering-queue',
          startedAt,
          events: [historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
            workflowType: { name: 'ordering-workflow' },
            taskQueue: { name: 'ordering-queue' },
            ...(seed.attributes ? { searchAttributes: { indexedFields } } : {}),
          }, startedAt)],
          taskScheduledEventId: 1,
          scheduleWorkflowTask: false,
        });
        if (seed.closeAt === undefined) continue;
        const events = Array.from({ length: seed.extraEvents ?? 0 }, (_, extra) => historyEvent(2 + extra,
          EventType.EVENT_TYPE_MARKER_RECORDED, 'markerRecordedEventAttributes', { markerName: 'seed' }, seed.closeAt - 1));
        events.push(historyEvent(2 + events.length, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
          'workflowExecutionCompletedEventAttributes', {}, seed.closeAt));
        await store.appendHistory(key(seed.workflowId), events, [], 'completed');
      }
    });

    after(async () => {
      await store?.close();
      await database?.drop();
    });

    const order = (...entries: Array<[string, number, 'ASC' | 'DESC']>): WorkflowFilter => ({
      orderBy: entries.map(([attributeName, attributeType, direction]): VisibilityOrder =>
        ({ attributeName, attributeType, direction })),
    });

    test('orders every sort key with PostgreSQL null placement (ASC last, DESC first), offset and cursor pages', async () => {
      const { INDEXED_VALUE_TYPE_DATETIME: DATETIME, INDEXED_VALUE_TYPE_INT: INT, INDEXED_VALUE_TYPE_KEYWORD: KEYWORD } =
        IndexedValueType;
      const cases: Array<[WorkflowFilter, string[]]> = [
        [order(['CloseTime', DATETIME, 'ASC']), ['w1', 'w3', 'w2', 'w4']],
        [order(['CloseTime', DATETIME, 'DESC']), ['w2', 'w4', 'w3', 'w1']],
        [order(['ExecutionDuration', INT, 'ASC']), ['w1', 'w3', 'w2', 'w4']],
        [order(['ExecutionDuration', INT, 'DESC']), ['w2', 'w4', 'w3', 'w1']],
        [order(['HistoryLength', INT, 'ASC']), ['w1', 'w3', 'w2', 'w4']],
        [order(['HistoryLength', INT, 'DESC']), ['w2', 'w4', 'w3', 'w1']],
        [order(['StateTransitionCount', INT, 'DESC']), ['w2', 'w4', 'w1', 'w3']],
        [order(['ExecutionStatus', KEYWORD, 'ASC']), ['w1', 'w3', 'w2', 'w4']],
        [order(['ExecutionStatus', KEYWORD, 'DESC']), ['w2', 'w4', 'w1', 'w3']],
        [order(['CustomIntField', INT, 'ASC']), ['w2', 'w1', 'w3', 'w4']],
        [order(['CustomIntField', INT, 'DESC']), ['w3', 'w4', 'w1', 'w2']],
        [order(['CustomKeywordField', KEYWORD, 'ASC']), ['w2', 'w1', 'w3', 'w4']],
        [order(['CustomKeywordField', KEYWORD, 'DESC']), ['w3', 'w4', 'w1', 'w2']],
        [order(['StartTime', DATETIME, 'DESC']), ['w4', 'w3', 'w2', 'w1']],
        [order(['WorkflowId', KEYWORD, 'DESC']), ['w4', 'w3', 'w2', 'w1']],
        [order(['ExecutionStatus', KEYWORD, 'ASC'], ['CloseTime', DATETIME, 'DESC']), ['w3', 'w1', 'w2', 'w4']],
      ];
      for (const [filter, expected] of cases) {
        const label = filter.orderBy!.map(entry => `${entry.attributeName} ${entry.direction}`).join(', ');
        assert.deepEqual((await store.listWorkflows(namespaceId, filter, 10, 0)).map(record => record.workflowId),
          expected, `${label} (offset listing)`);
        assert.deepEqual((await store.listWorkflows(namespaceId, filter, 2, 2)).map(record => record.workflowId),
          expected.slice(2), `${label} (offset 2)`);
        const paged: string[] = [];
        let cursor: WorkflowListCursor | undefined;
        for (let page = 0; page < 10; page++) {
          const result = await store.listWorkflowsPage(namespaceId, filter, 1, cursor);
          if (result.records.length === 0) break;
          paged.push(...result.records.map(record => record.workflowId));
          cursor = result.cursors.at(-1);
        }
        assert.deepEqual(paged, expected, `${label} (one row per cursor page)`);
      }
    });

    test('batches event, started-event and task inserts into multi-row statements', async () => {
      const batchKey = key('batch');
      await store.startWorkflow({
        ...batchKey,
        requestId: 'batch-request',
        workflowType: 'batch-workflow',
        taskQueue: 'batch-queue',
        startedAt: Date.now(),
        events: [historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
          workflowType: { name: 'batch-workflow' },
          taskQueue: { name: 'batch-queue' },
        })],
        taskScheduledEventId: 1,
        scheduleWorkflowTask: false,
      });
      const eventCount = 1_200;
      const events = Array.from({ length: eventCount }, (_, index) => {
        const eventId = index + 2;
        return eventId % 10 === 0
          ? historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
            scheduledEventId: eventId - 1,
            identity: 'sql-test',
          })
          : historyEvent(eventId, EventType.EVENT_TYPE_MARKER_RECORDED, 'markerRecordedEventAttributes', { markerName: `m${eventId}` });
      });
      const tasks: NewTask[] = [
        ...Array.from({ length: 5 }, (_, index): NewTask => ({
          ...batchKey,
          kind: 'timer',
          taskQueue: 'batch-queue',
          scheduledEventId: 2 + index,
          availableAt: Date.now() + 3_600_000,
        })),
        { ...batchKey, kind: 'workflow', taskQueue: 'batch-queue', scheduledEventId: eventCount + 1 },
      ];
      const { statements } = await recorded(recorder, () => store.appendHistory(batchKey, events, tasks));

      assert.equal(countMatching(statements, /^INSERT INTO workflow_events\b/), Math.ceil(eventCount / 500));
      assert.equal(countMatching(statements, /^INSERT INTO workflow_task_started_events\b/), 1);
      assert.equal(countMatching(statements, /^INSERT INTO tasks\b/), 1);

      await withRawConnection(database, async query => {
        const keyValues = [batchKey.namespaceId, batchKey.workflowId, batchKey.runId];
        const stored = await query(`SELECT COUNT(*) AS count, MIN(event_id) AS first, MAX(event_id) AS last
          FROM workflow_events WHERE namespace_id = $1
            AND workflow_id = $2 AND run_id = $3`, keyValues);
        assert.deepEqual(stored.map(row => [Number(row.count), Number(row.first), Number(row.last)]), [[eventCount + 1, 1, eventCount + 1]]);
        const started = await query(`SELECT event_id FROM workflow_task_started_events
          WHERE namespace_id = $1 AND workflow_id = $2
          ORDER BY event_id`, keyValues.slice(0, 2));
        assert.deepEqual(started.map(row => Number(row.event_id)),
          Array.from({ length: eventCount / 10 }, (_, index) => (index + 1) * 10));
        const inserted = await query(`SELECT id, task_kind, temporal_task_id, scheduled_event_id FROM tasks
          WHERE namespace_id = $1 AND workflow_id = $2
          ORDER BY scheduled_event_id`, keyValues.slice(0, 2));
        assert.deepEqual(inserted.map(row => [row.task_kind, Number(row.scheduled_event_id)]),
          tasks.map(task => [task.kind, task.scheduledEventId]));
        const temporalTaskIds = inserted.map(row => BigInt(String(row.temporal_task_id)));
        assert.equal(new Set(temporalTaskIds).size, tasks.length, 'every task has its own Temporal task ID');
        assert.ok(temporalTaskIds.every(id => id > 0n));
        const workflowTask = inserted.find(row => row.task_kind === 'workflow')!;
        const outbox = await query(`SELECT payload_json FROM matching_task_outbox WHERE task_id = $1`,
          [workflowTask.id]);
        assert.equal(outbox.length, 1, 'the matching task snapshot was queued');
        const payload = typeof outbox[0]!.payload_json === 'string'
          ? JSON.parse(outbox[0]!.payload_json) as Record<string, unknown>
          : outbox[0]!.payload_json as Record<string, unknown>;
        assert.equal(String(payload.temporalTaskId), String(workflowTask.temporal_task_id));
      });
    });

    test('lists archived executions with one history query per page', async () => {
      for (const workflowId of ['w1', 'w3']) assert.equal(await store.deleteWorkflow(key(workflowId)), true);
      const listing = await recorded(recorder, () => store.listArchivedWorkflows(namespaceId, {}, 10, 0));
      assert.equal(countMatching(listing.statements, /FROM archived_workflow_events\b/), 1);
      const byWorkflow = new Map(listing.result.map(record => [record.workflow.workflowId, record]));
      assert.deepEqual([...byWorkflow.keys()].sort(), ['w1', 'w3']);
      const eventIds = (workflowId: string): number[] => byWorkflow.get(workflowId)!.history
        .map(event => Number(temporal.api.history.v1.HistoryEvent.decode(event).eventId));
      assert.deepEqual(eventIds('w1'), [1, 2]);
      assert.deepEqual(eventIds('w3'), [1, 2, 3]);

      const asc = order(['CustomIntField', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'ASC']);
      const desc = order(['CustomIntField', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'DESC']);
      for (const [filter, expected] of [[asc, ['w1', 'w3']], [desc, ['w3', 'w1']]] as const) {
        const page = await recorded(recorder, () => store.listArchivedWorkflowsPage(namespaceId, filter, 10));
        assert.equal(countMatching(page.statements, /FROM archived_workflow_events\b/), 1);
        assert.deepEqual(page.result.records.map(record => record.workflow.workflowId), expected);
        assert.deepEqual(page.result.records.map(record => record.history.length), expected.map(id => id === 'w1' ? 2 : 3));
        const paged: string[] = [];
        let cursor: WorkflowListCursor | undefined;
        for (let index = 0; index < 5; index++) {
          const next = await store.listArchivedWorkflowsPage(namespaceId, filter, 1, cursor);
          if (next.records.length === 0) break;
          paged.push(...next.records.map(record => record.workflow.workflowId));
          cursor = next.cursors.at(-1);
        }
        assert.deepEqual(paged, expected);
      }
      assert.deepEqual(await store.listArchivedWorkflows(namespaceId, {}, 10, 5), []);
    });

    if (backend === 'mysql') {
      test('creates MySQL indexes without starved key prefixes', async () => {
        await withRawConnection(database, async query => {
          const starved = await query(`SELECT table_name AS table_name, index_name AS index_name, column_name AS column_name,
              sub_part AS sub_part
            FROM information_schema.statistics
            WHERE table_schema = DATABASE() AND sub_part IS NOT NULL AND sub_part < 64`);
          assert.deepEqual(starved, []);
          const unique = await query(`SELECT DISTINCT index_name AS index_name FROM information_schema.statistics
            WHERE table_schema = DATABASE() AND table_name = 'chasm_executions' AND non_unique = 0`);
          assert.ok(unique.some(row => row.index_name === 'chasm_executions_active_business'),
            `chasm_executions_active_business exists (found ${unique.map(row => row.index_name).join(', ')})`);
        });
      });
    }
  });

  test(`${backend}: concurrent first start, DDL-free restart and immediate shard takeover after close`,
    sqlTestOptions(backend), async t => {
      const database = await freshDatabase(t, backend);
      const starts = await Promise.allSettled([
        connectStore(database, { ownerId: 'host-a', historyServiceAddress: '127.0.0.1:7001' }),
        connectStore(database, { ownerId: 'host-b', historyServiceAddress: '127.0.0.1:7002' }),
      ]);
      for (const start of starts) if (start.status === 'fulfilled') await start.value.close();
      for (const start of starts) if (start.status === 'rejected') throw start.reason;

      const recorder = newRecorder();
      const { result: successor, statements } = await recorded(recorder, () =>
        connectStore(database, { ownerId: 'host-c', historyServiceAddress: '127.0.0.1:7003' }, recorder));
      try {
        assert.deepEqual(statements.filter(statement => /^(?:CREATE|ALTER|DROP)\b/i.test(statement)), [],
          'a restart against an up-to-date schema runs no DDL');
        await withRawConnection(database, async query => {
          const markers = await query(`SELECT migration_id FROM temporal_history_schema_migrations
            WHERE migration_id LIKE 'history-schema-fingerprint:%'`);
          assert.equal(markers.length, 1);
          const owners = await query(`SELECT owner_id, COUNT(*) AS shards FROM history_shards
            WHERE lease_until > ${Date.now()} GROUP BY owner_id`);
          assert.deepEqual(owners.map(row => [row.owner_id, Number(row.shards)]), [['host-c', SHARD_COUNT]],
            'closed hosts released their shards, so the successor owns all of them at once');
        });
      } finally {
        await successor.close();
      }
    });

  test(`${backend}: a delivered visibility projection is completed and not claimed again`, sqlTestOptions(backend), async t => {
    const { store } = await openHistoryStore(t, backend, { workflowVisibilityOutboxMode: 'enabled' });
    const sqlStore = store as PostgresHistoryExecutionStore;
    const namespace = await store.ensureNamespace(newNamespace());
    const workflow = workflowKey(namespace.id, 'projected');
    await store.startWorkflow(workflowStart(workflow));
    const [item, ...others] = await sqlStore.claimWorkflowVisibilityProjectionOutbox(Date.now() + 1_000, 1, 10);
    assert.deepEqual([item?.workflowId, others.length], ['projected', 0]);
    assert.equal(await sqlStore.completeWorkflowVisibilityProjectionOutbox(item!, item!.revision, item!.leaseUntil), true);
    assert.deepEqual(await sqlStore.claimWorkflowVisibilityProjectionOutbox(Date.now() + 60_000, 1, 10), []);
    await store.appendHistory(workflow, [completedEvent(2, Date.now())], [], 'completed');
    assert.equal((await sqlStore.claimWorkflowVisibilityProjectionOutbox(Date.now() + 60_000, 1, 10)).length, 1,
      'a later change is projected again');
  });

  test(`${backend}: writing tasks prunes expired task queue metric events`, sqlTestOptions(backend), async t => {
    const { store, database } = await openHistoryStore(t, backend);
    const namespace = await store.ensureNamespace(newNamespace());
    const eventCounts = () => withRawConnection(database!, async query => {
      const [row] = await query(`SELECT COUNT(*) AS total, COUNT(CASE WHEN event_time < 1000000 THEN 1 END) AS expired
        FROM task_queue_metric_events`);
      return [Number(row!.total), Number(row!.expired)];
    });
    await withRawConnection(database!, async query => {
      const row = `('${namespace.id}', 'contract-queue', 1, 3, 'add', 1)`;
      await query(`INSERT INTO task_queue_metric_events(namespace_id, task_queue, task_queue_type, priority_key, event_type, event_time)
        VALUES ${Array<string>(1_500).fill(row).join(', ')}`);
    });
    const start = (workflowId: string) =>
      store.startWorkflow(workflowStart(workflowKey(namespace.id, workflowId), { startedAt: Date.now(), scheduleWorkflowTask: true }));
    await start('first');
    assert.deepEqual(await eventCounts(), [501, 500], 'one task write prunes a bounded batch');
    await start('second');
    assert.deepEqual(await eventCounts(), [2, 0], 'the next one continues, and keeps current events');
  });
}
