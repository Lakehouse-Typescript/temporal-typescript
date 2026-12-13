import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { EventType, historyEvent } from '../src/history/events.js';
import type { VisibilityOrder, WorkflowFilter, WorkflowKey } from '../src/domain.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { workflowUpdateAdmissionChanges } from '../src/persistence/workflow-update-admissions.js';

const { IndexedValueType } = temporal.api.enums.v1;
const NAMESPACE_ID = 'sqlite-order-namespace';

function intPayload(value: number): Record<string, unknown> {
  return { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from(JSON.stringify(value)) };
}

interface SeedWorkflow {
  workflowId: string;
  closeTime?: number;
  customInt?: number;
}

/**
 * w1 closed with CustomIntField=3, w2 running with CustomIntField=1,
 * w3 closed without the attribute, w4 running without the attribute.
 */
const seedWorkflows: SeedWorkflow[] = [
  { workflowId: 'w1', closeTime: 1_700_000_010_000, customInt: 3 },
  { workflowId: 'w2', customInt: 1 },
  { workflowId: 'w3', closeTime: 1_700_000_020_000 },
  { workflowId: 'w4' },
];

function seededStore(): SQLiteEventStore {
  const store = new SQLiteEventStore(':memory:', 'sqlite-order-cluster');
  store.ensureNamespace({
    id: NAMESPACE_ID,
    name: 'sqlite-order',
    description: '',
    ownerEmail: '',
    retentionSeconds: 86_400,
    createdAt: Date.now(),
  });
  store.addCustomSearchAttributes(NAMESPACE_ID, { CustomIntField: IndexedValueType.INDEXED_VALUE_TYPE_INT });
  seedWorkflows.forEach((seed, index) => {
    const startedAt = 1_700_000_000_000 + index;
    const key = workflowKey(seed.workflowId);
    store.startWorkflow({
      ...key,
      requestId: `${seed.workflowId}-request`,
      workflowType: 'ordering-workflow',
      taskQueue: 'ordering-queue',
      startedAt,
      events: [historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
        workflowType: { name: 'ordering-workflow' },
        taskQueue: { name: 'ordering-queue' },
        ...(seed.customInt === undefined ? {} : {
          searchAttributes: { indexedFields: { CustomIntField: intPayload(seed.customInt) } },
        }),
      }, startedAt)],
      taskScheduledEventId: 1,
      scheduleWorkflowTask: false,
    });
    if (seed.closeTime !== undefined) {
      store.appendHistory(key, [historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
        'workflowExecutionCompletedEventAttributes', {}, seed.closeTime)], [], 'completed');
    }
  });
  return store;
}

function workflowKey(workflowId: string): WorkflowKey {
  return { namespaceId: NAMESPACE_ID, workflowId, runId: `run-${workflowId}` };
}

function orderBy(attributeName: string, attributeType: number, direction: 'ASC' | 'DESC'): WorkflowFilter {
  const order: VisibilityOrder = { attributeName, attributeType, direction };
  return { orderBy: [order] };
}

function listArchivedWithCursors(store: SQLiteEventStore, filter: WorkflowFilter): string[] {
  const seen: string[] = [];
  let cursor: Parameters<SQLiteEventStore['listArchivedWorkflowsPage']>[3];
  for (let page = 0; page < 10; page++) {
    const result = store.listArchivedWorkflowsPage(NAMESPACE_ID, filter, 1, cursor);
    if (result.records.length === 0) break;
    seen.push(...result.records.map(record => record.workflow.workflowId));
    cursor = result.cursors.at(-1);
  }
  return seen;
}

test('SQLite workflow listings place nulls like PostgreSQL (ASC last, DESC first) across cursor pages', () => {
  const store = seededStore();
  try {
    const cases: Array<[string, number, 'ASC' | 'DESC', string[]]> = [
      ['CloseTime', IndexedValueType.INDEXED_VALUE_TYPE_DATETIME, 'ASC', ['w1', 'w3', 'w2', 'w4']],
      ['CloseTime', IndexedValueType.INDEXED_VALUE_TYPE_DATETIME, 'DESC', ['w2', 'w4', 'w3', 'w1']],
      ['HistoryLength', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'ASC', ['w1', 'w3', 'w2', 'w4']],
      ['HistoryLength', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'DESC', ['w2', 'w4', 'w1', 'w3']],
      ['CustomIntField', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'ASC', ['w2', 'w1', 'w3', 'w4']],
      ['CustomIntField', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'DESC', ['w3', 'w4', 'w1', 'w2']],
      ['WorkflowId', IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, 'DESC', ['w4', 'w3', 'w2', 'w1']],
    ];
    for (const [attribute, type, direction, expected] of cases) {
      const filter = orderBy(attribute, type, direction);
      const label = `${attribute} ${direction}`;
      assert.deepEqual(store.listWorkflows(NAMESPACE_ID, filter, 10, 0).map(record => record.workflowId), expected,
        `${label} (offset listing)`);
      assert.deepEqual(store.listWorkflowsPage(NAMESPACE_ID, filter, 10).records.map(record => record.workflowId),
        expected, `${label} (single cursor page)`);
      const paged: string[] = [];
      let cursor: Parameters<SQLiteEventStore['listWorkflowsPage']>[3];
      for (let page = 0; page < 10; page++) {
        const result = store.listWorkflowsPage(NAMESPACE_ID, filter, 1, cursor);
        if (result.records.length === 0) break;
        paged.push(...result.records.map(record => record.workflowId));
        cursor = result.cursors.at(-1);
      }
      assert.deepEqual(paged, expected, `${label} (one row per cursor page)`);
    }

    // Archived copies exist for the closed executions only; w3 has no CustomIntField value.
    const archivedAsc = orderBy('CustomIntField', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'ASC');
    const archivedDesc = orderBy('CustomIntField', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'DESC');
    assert.deepEqual(listArchivedWithCursors(store, archivedAsc), ['w1', 'w3']);
    assert.deepEqual(listArchivedWithCursors(store, archivedDesc), ['w3', 'w1']);
    assert.deepEqual(store.listArchivedWorkflows(NAMESPACE_ID, archivedAsc, 10, 0)
      .map(record => record.workflow.workflowId), ['w1', 'w3']);
  } finally {
    store.close();
  }
});

test('SQLite archived listings read a row\'s history only when it is accessed', () => {
  const store = seededStore();
  try {
    const db = (store as unknown as { db: { prepare(sql: string): unknown } }).db;
    const originalPrepare = db.prepare.bind(db);
    let historyQueries = 0;
    db.prepare = (sql: string) => {
      const statement = originalPrepare(sql) as { all(...values: unknown[]): unknown[] };
      if (!/FROM archived_workflow_events/.test(sql)) return statement;
      return {
        all(...values: unknown[]) {
          historyQueries += 1;
          return statement.all(...values);
        },
      };
    };

    const records = store.listArchivedWorkflows(NAMESPACE_ID, {}, 10, 0);
    const page = store.listArchivedWorkflowsPage(NAMESPACE_ID, {}, 10);
    assert.equal(records.length, 2);
    assert.equal(page.records.length, 2);
    assert.equal(historyQueries, 0, 'listing archived executions does not read their events');
    assert.deepEqual(records.map(record => record.workflow.workflowId).sort(), ['w1', 'w3']);

    const history = records[0]!.history;
    assert.equal(historyQueries, 1);
    assert.equal(history.length, 2);
    assert.deepEqual(history, store.listHistory(workflowKey(records[0]!.workflow.workflowId)));
    assert.equal(records[0]!.history, history, 'the loaded history is cached on the record');
    assert.equal(historyQueries, 1);
    assert.deepEqual(Object.keys(records[1]!), ['workflow', 'history', 'archivedAt']);
    assert.equal({ ...records[1]! }.history.length, 2, 'spreading a record loads its history');

    const archived = store.getArchivedWorkflow(workflowKey('w1'));
    assert.equal(archived?.history.length, 2);
    assert.deepEqual(store.getArchivedWorkflow(workflowKey('w1'), false)?.history, []);
  } finally {
    store.close();
  }
});

test('workflow update admissions keep sub-millisecond admission times, floored to milliseconds', () => {
  const HistoryEvent = temporal.api.history.v1.HistoryEvent;
  const admitted = HistoryEvent.encode(HistoryEvent.create({
    eventId: 5,
    eventType: EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    eventTime: { seconds: 1_700_000_000, nanos: 123_456_789 },
    workflowExecutionUpdateAdmittedEventAttributes: { request: { meta: { updateId: 'update-1' } } },
  } as unknown as Parameters<typeof HistoryEvent.create>[0])).finish();

  const changes = workflowUpdateAdmissionChanges(workflowKey('w1'), [admitted]);

  assert.deepEqual(changes.mutations, [{
    kind: 'upsert',
    record: { ...workflowKey('w1'), updateId: 'update-1', admittedEventId: 5, admittedAt: 1_700_000_000_123 },
  }]);
});
