import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import Database from 'better-sqlite3';
import { temporal } from '../src/temporal-proto.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';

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
