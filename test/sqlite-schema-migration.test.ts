import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import Database from 'better-sqlite3';
import { temporal } from '../src/temporal-proto.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { EventType, historyEvent } from '../src/history/events.js';

const namespaceId = 'migration-namespace';

function schedule(scheduleId: string, paused: boolean) {
  const now = Date.now();
  return {
    namespaceId, scheduleId,
    scheduleData: temporal.api.schedule.v1.Schedule.encode({ state: { paused } }).finish(),
    paused,
    infoData: new Uint8Array(), memoData: new Uint8Array(), searchAttributesData: new Uint8Array(),
    conflictToken: new Uint8Array([1]),
    nextScheduledTime: null, nextScheduledActionTime: null, nextActionTime: null,
    bufferedTime: null, bufferedScheduledTime: null, manualActionsData: '[]', actionCount: 0,
    createdAt: now, updatedAt: now,
  };
}

test('reopening a database whose schedules predate the paused index backfills it', () => {
  const directory = mkdtempSync(join(tmpdir(), 'temporal-sqlite-migration-'));
  const path = join(directory, 'temporal.sqlite');
  try {
    const store = new SQLiteEventStore(path, 'migration-cluster');
    store.ensureNamespace({
      id: namespaceId, name: 'migration', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: Date.now(),
    });
    assert.equal(store.createSchedule(schedule('running', false)), true);
    assert.equal(store.createSchedule(schedule('paused', true)), true);
    store.close();

    // Recreate a database written before the paused column existed: the next start adds the column and backfills it.
    const raw = new Database(path);
    raw.exec('DROP INDEX IF EXISTS schedules_by_paused');
    raw.exec('ALTER TABLE schedules DROP COLUMN paused');
    raw.close();

    const reopened = new SQLiteEventStore(path, 'migration-cluster');
    reopened.close();
    const check = new Database(path, { readonly: true });
    const rows = check.prepare('SELECT schedule_id, paused FROM schedules ORDER BY schedule_id').all();
    check.close();
    assert.deepEqual(rows, [{ schedule_id: 'paused', paused: 1 }, { schedule_id: 'running', paused: 0 }]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test('reopening backfills missing root IDs while preserving child roots', () => {
  const directory = mkdtempSync(join(tmpdir(), 'temporal-root-migration-'));
  const path = join(directory, 'temporal.sqlite');
  try {
    const store = new SQLiteEventStore(path, 'migration-cluster');
    store.ensureNamespace({
      id: namespaceId, name: 'migration', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: Date.now(),
    });
    for (const workflowId of ['root', 'child']) {
      const event = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        'workflowExecutionStartedEventAttributes', {
          workflowType: { name: 'workflow' }, taskQueue: { name: 'queue' },
          ...(workflowId === 'child' ? { rootWorkflowExecution: { workflowId: 'root', runId: 'root-run' } } : {}),
        });
      assert.equal(store.startWorkflow({
        namespaceId, workflowId, runId: `${workflowId}-run`, requestId: workflowId, workflowType: 'workflow',
        taskQueue: 'queue', startedAt: Date.now(), events: [event], taskScheduledEventId: 1, scheduleWorkflowTask: false,
      }), true);
    }
    store.close();
    const raw = new Database(path);
    raw.function('history_shard_lease_valid', (_shard: number, _range: number, _owner: string, _until: number) => 1);
    raw.exec(`DELETE FROM workflow_search_attribute_values
      WHERE workflow_id = 'root' AND attribute_name IN ('RootWorkflowId', 'RootRunId');
      DELETE FROM workflow_search_attribute_migrations WHERE migration_id = 'root-workflow-search-attributes-v1'`);
    raw.close();
    const reopened = new SQLiteEventStore(path, 'migration-cluster');
    reopened.close();
    const check = new Database(path, { readonly: true });
    const rows = check.prepare(`SELECT workflow_id, attribute_name, value_text FROM workflow_search_attribute_values
      WHERE attribute_name IN ('RootWorkflowId', 'RootRunId') ORDER BY workflow_id, attribute_name`).all();
    check.close();
    assert.deepEqual(rows, [
      { workflow_id: 'child', attribute_name: 'RootRunId', value_text: 'root-run' },
      { workflow_id: 'child', attribute_name: 'RootWorkflowId', value_text: 'root' },
      { workflow_id: 'root', attribute_name: 'RootRunId', value_text: 'root-run' },
      { workflow_id: 'root', attribute_name: 'RootWorkflowId', value_text: 'root' },
    ]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
