import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import Database from 'better-sqlite3';
import { EventType, historyEvent } from '../src/history/events.js';
import { SQLiteTaskLifecycleStore, type SQLiteTaskLifecycleStoreHost } from '../src/persistence/sqlite-store-task-lifecycle.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';

function addNamespace(store: SQLiteEventStore, id: string, now: number): void {
  store.ensureNamespace({ id, name: id, description: '', ownerEmail: '', retentionSeconds: 86400, createdAt: now });
}

function addTimer(
  store: SQLiteEventStore, namespaceId: string, workflowId: string, now: number, availableAt: number, taskQueue = '',
): void {
  const key = { namespaceId, workflowId, runId: workflowId };
  const started = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
    'workflowExecutionStartedEventAttributes', { workflowType: { name: 'Example' }, taskQueue: { name: 'queue' } }, now);
  assert.equal(store.startWorkflow({ ...key, requestId: workflowId, workflowType: 'Example', taskQueue: 'queue',
    startedAt: now, events: [started], taskScheduledEventId: 1, scheduleWorkflowTask: false }), true);
  const timer = historyEvent(2, EventType.EVENT_TYPE_TIMER_STARTED,
    'timerStartedEventAttributes', { timerId: workflowId }, now);
  store.appendHistory(key, [timer], [{ ...key, kind: 'timer', taskQueue, scheduledEventId: 2, availableAt }]);
}

test('unrouted polling finds due tasks and expired leases after empty and busy polls', t => {
  let now = 1_700_000_000_000;
  t.mock.method(Date, 'now', () => now);
  const store = new SQLiteEventStore(':memory:', 'test-cluster', 1, 1, 'enabled', 4, 'test-owner', 3_600_000);
  try {
    addNamespace(store, 'one', now);
    addNamespace(store, 'two', now);
    addTimer(store, 'one', 'first', now, now - 2);
    addTimer(store, 'one', 'second', now, now - 1);
    addTimer(store, 'one', 'future', now, now + 1_000);
    addTimer(store, 'two', 'other-namespace', now, now - 1);
    addTimer(store, 'one', 'other-queue', now, now - 1, 'named');

    const first = store.leaseTask('one', '', 'timer', 'owner', 5_000);
    const second = store.leaseTask('one', '', 'timer', 'owner', 5_000);
    assert.deepEqual([first?.workflowId, second?.workflowId], ['first', 'second']);
    assert.equal(store.leaseTask('one', '', 'timer', 'owner', 5_000), undefined);
    assert.equal(store.leaseTask('two', '', 'timer', 'owner', 5_000)?.workflowId, 'other-namespace');
    assert.equal(store.leaseTask('one', 'named', 'timer', 'owner', 5_000)?.workflowId, 'other-queue');

    now += 1_000;
    assert.equal(store.leaseTask('one', '', 'timer', 'owner', 5_000)?.workflowId, 'future');
    assert.equal(store.leaseTask('one', '', 'timer', 'owner', 5_000), undefined);
    now += 4_000;
    const retried = store.leaseTask('one', '', 'timer', 'new-owner', 5_000);
    assert.deepEqual([retried?.id, retried?.attempt, retried?.leaseOwner], [first?.id, 2, 'new-owner']);
    assert.notEqual(retried?.taskToken, first?.taskToken);
  } finally {
    store.close();
  }
});

test('empty background polls use the lease expiry index and can read under a write lock', () => {
  const directory = mkdtempSync(join(tmpdir(), 'temporal-due-poll-'));
  const filename = join(directory, 'history.sqlite');
  const store = new SQLiteEventStore(filename, 'test-cluster', 1, 1, 'enabled', 4, 'test-owner', 3_600_000);
  const writer = new Database(filename, { timeout: 0 });
  try {
    const now = Date.now();
    addNamespace(store, 'one', now);
    addTimer(store, 'one', 'future', now, now + 60_000);
    const lifecycle = new SQLiteTaskLifecycleStore({
      isHistoryShardOwner: () => true,
      statement: (sql: string) => {
        const plan = writer.prepare(`EXPLAIN QUERY PLAN ${sql}`)
          .all('one', 'timer', now, 'one', 'timer', now, now) as Array<{ detail: string }>;
        assert.ok(plan.some(row => row.detail.includes('tasks_queue_leases') && row.detail.includes('lease_until')));
        return writer.prepare(sql);
      },
    } as unknown as SQLiteTaskLifecycleStoreHost);
    assert.equal(lifecycle.leaseTask('one', '', 'timer', 'owner', 5_000), undefined);
    writer.exec('BEGIN IMMEDIATE');
    assert.equal(store.leaseTask('one', '', 'timer', 'owner', 5_000), undefined);
    writer.exec('ROLLBACK');
  } finally {
    if (writer.inTransaction) writer.exec('ROLLBACK');
    writer.close();
    store.close();
    rmSync(directory, { recursive: true, force: true });
  }
});
