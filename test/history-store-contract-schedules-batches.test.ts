/**
 * History store contract: schedules (conditional create / update / delete, offset and cursor
 * paging, paused index, due-schedule claims) and batch operations (creation limits, ordering,
 * leased claims, state-conditional updates). Runs on SQLite, PostgreSQL and MySQL.
 */
import assert from 'node:assert/strict';
import type { BatchOperationRecord, ScheduleRecord } from '../src/domain.js';
import { temporal } from '../src/temporal-proto.js';
import { historyContract, newNamespace } from './support/history-contract-fixtures.js';

function scheduleData(paused: boolean, note = ''): Uint8Array {
  return new Uint8Array(temporal.api.schedule.v1.Schedule.encode({ state: { paused, notes: note } }).finish());
}

function schedule(namespaceId: string, scheduleId: string, overrides: Partial<ScheduleRecord> = {}): ScheduleRecord {
  return {
    namespaceId,
    scheduleId,
    scheduleData: scheduleData(false),
    infoData: new Uint8Array([1, 2]),
    memoData: new Uint8Array([3]),
    searchAttributesData: new Uint8Array([4]),
    conflictToken: new Uint8Array(Buffer.from(`token-${scheduleId}`)),
    nextScheduledTime: null,
    nextScheduledActionTime: null,
    nextActionTime: null,
    bufferedTime: null,
    bufferedScheduledTime: null,
    manualActionsData: '[]',
    actionCount: 0,
    createdAt: 1_000,
    updatedAt: 1_000,
    ...overrides,
  };
}

function batch(namespaceId: string, jobId: string, overrides: Partial<BatchOperationRecord> = {}): BatchOperationRecord {
  return {
    namespaceId,
    jobId,
    requestData: new Uint8Array(Buffer.from(`request-${jobId}`)),
    executionsData: new Uint8Array(),
    progressData: new Uint8Array([0]),
    operationType: 1,
    state: 1,
    startTime: 1_000,
    closeTime: null,
    nextActionTime: null,
    reason: `reason ${jobId}`,
    ...overrides,
  };
}

const ids = (records: ReadonlyArray<{ scheduleId: string }>): string[] => records.map(record => record.scheduleId);
const jobs = (records: ReadonlyArray<{ jobId: string }>): string[] => records.map(record => record.jobId);

historyContract('schedules round-trip, are created once and updated only with the current conflict token',
  async ({ store, namespace }) => {
    const created = schedule(namespace.id, 'alpha', {
      nextScheduledTime: 2_000, nextScheduledActionTime: 2_100, nextActionTime: 2_200, bufferedTime: 2_300,
      bufferedScheduledTime: 2_400, manualActionsData: '[{"kind":"trigger"}]', actionCount: 7,
    });
    assert.equal(await store.createSchedule(created), true);
    assert.equal(await store.createSchedule(schedule(namespace.id, 'alpha', { actionCount: 99 })), false);
    assert.deepEqual(await store.getSchedule(namespace.id, 'alpha'), { ...created, paused: false });
    assert.equal(await store.getSchedule(namespace.id, 'missing'), undefined);

    const paused = {
      ...created, scheduleData: scheduleData(true, 'paused by test'), conflictToken: new Uint8Array([7, 7]),
      nextActionTime: null, actionCount: 8, updatedAt: 3_000,
    };
    assert.equal(await store.updateSchedule(paused, new Uint8Array([0])), false, 'stale conflict token');
    assert.equal(await store.updateSchedule(paused, created.conflictToken), true);
    assert.deepEqual(await store.getSchedule(namespace.id, 'alpha'), { ...paused, paused: true });
    assert.equal(await store.updateSchedule({ ...paused, actionCount: 9 }, created.conflictToken), false,
      'the old token no longer matches');
    assert.equal(await store.updateSchedule(schedule(namespace.id, 'missing'), new Uint8Array(Buffer.from('token-missing'))), false);

    assert.equal(await store.deleteSchedule(namespace.id, 'alpha', created.conflictToken), false,
      'a stale token cannot delete the schedule');
    assert.ok(await store.getSchedule(namespace.id, 'alpha'));
    assert.equal(await store.deleteSchedule(namespace.id, 'alpha', paused.conflictToken), true);
    assert.equal(await store.deleteSchedule(namespace.id, 'alpha'), false);
    assert.equal(await store.getSchedule(namespace.id, 'alpha'), undefined);
    assert.equal(await store.createSchedule(created), true, 'a deleted schedule ID can be reused');
  });

historyContract('schedules page by offset and by cursor in ID order, overall and per paused state', async ({ store, namespace }) => {
  const other = await store.ensureNamespace(newNamespace());
  const order = ['s-05', 's-01', 's-04', 's-02', 's-03', 's-06', 's-07'];
  for (const [index, id] of order.entries()) {
    assert.equal(await store.createSchedule(schedule(namespace.id, id, { scheduleData: scheduleData(index % 2 === 1) })), true);
  }
  assert.equal(await store.createSchedule(schedule(other.id, 's-00')), true);
  // Paused: s-01, s-02, s-06 (odd positions in `order`).
  assert.equal(await store.countSchedules(namespace.id), 7);
  assert.equal(await store.countSchedulesByPaused(namespace.id, true), 3);
  assert.equal(await store.countSchedulesByPaused(namespace.id, false), 4);
  assert.equal(await store.countSchedules(other.id), 1);

  assert.deepEqual(ids(await store.listSchedules(namespace.id, 3, 0)), ['s-01', 's-02', 's-03']);
  assert.deepEqual(ids(await store.listSchedules(namespace.id, 3, 3)), ['s-04', 's-05', 's-06']);
  assert.deepEqual(ids(await store.listSchedules(namespace.id, 3, 6)), ['s-07']);
  assert.deepEqual(ids(await store.listSchedules(namespace.id, 3, 9)), []);

  const cursorPages: string[][] = [];
  let after: string | undefined;
  for (;;) {
    const page = ids(await store.listSchedulesAfter(namespace.id, 3, after));
    if (!page.length) break;
    cursorPages.push(page);
    after = page.at(-1);
  }
  assert.deepEqual(cursorPages, [['s-01', 's-02', 's-03'], ['s-04', 's-05', 's-06'], ['s-07']]);

  assert.deepEqual(ids(await store.listSchedulesByPaused(namespace.id, true, 2, 0)), ['s-01', 's-02']);
  assert.deepEqual(ids(await store.listSchedulesByPaused(namespace.id, true, 2, 2)), ['s-06']);
  assert.deepEqual(ids(await store.listSchedulesByPaused(namespace.id, false, 10, 1)), ['s-04', 's-05', 's-07']);
  assert.deepEqual(ids(await store.listSchedulesByPausedAfter(namespace.id, false, 2)), ['s-03', 's-04']);
  assert.deepEqual(ids(await store.listSchedulesByPausedAfter(namespace.id, false, 2, 's-04')), ['s-05', 's-07']);
  assert.deepEqual(ids(await store.listSchedulesByPausedAfter(namespace.id, false, 2, 's-07')), []);
  assert.deepEqual(ids(await store.listSchedulesByPausedAfter(namespace.id, true, 5, 's-01')), ['s-02', 's-06']);

  // Pausing through an update moves the schedule between the paused listings.
  const s03 = (await store.getSchedule(namespace.id, 's-03'))!;
  assert.equal(await store.updateSchedule({ ...s03, scheduleData: scheduleData(true) }, s03.conflictToken), true);
  assert.equal(await store.countSchedulesByPaused(namespace.id, true), 4);
  assert.deepEqual(ids(await store.listSchedulesByPausedAfter(namespace.id, true, 10)), ['s-01', 's-02', 's-03', 's-06']);
});

historyContract('claimDueSchedules returns due schedules of active local namespaces in due-time order', async ({ store, namespace }) => {
  const other = await store.ensureNamespace(newNamespace());
  await store.createSchedule(schedule(namespace.id, 'late', { nextActionTime: 3_000 }));
  await store.createSchedule(schedule(namespace.id, 'b-early', { nextActionTime: 1_000 }));
  await store.createSchedule(schedule(namespace.id, 'a-early', { nextActionTime: 1_000 }));
  await store.createSchedule(schedule(namespace.id, 'never', { nextActionTime: null }));
  await store.createSchedule(schedule(other.id, 'other', { nextActionTime: 2_000 }));

  const due = (await store.claimDueSchedules(2_500, 10)).filter(item => [namespace.id, other.id].includes(item.namespaceId));
  assert.deepEqual(due.map(item => `${item.namespaceId === namespace.id ? 'n' : 'o'}:${item.scheduleId}`),
    ['n:a-early', 'n:b-early', 'o:other']);
  assert.deepEqual(ids(await store.claimDueSchedules(2_500, 2)), ['a-early', 'b-early'], 'page size limits the claim');
  assert.deepEqual(ids(await store.claimDueSchedules(999, 10)), []);

  assert.equal(await store.softDeleteNamespace(other.id), true);
  assert.deepEqual(ids(await store.claimDueSchedules(5_000, 10)), ['a-early', 'b-early', 'late'],
    'schedules of a soft-deleted namespace are not claimed');
  await assert.rejects(store.createSchedule(schedule(other.id, 'blocked')), /soft-deleted/);
});

historyContract('batch operations enforce the concurrency limit, list newest first and update conditionally on state',
  async ({ store, namespace }) => {
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-1', { startTime: 1_000 }), 2), 'created');
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-1'), 2), 'already-exists');
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-2', { startTime: 3_000 }), 2), 'created');
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-3', { startTime: 2_000 }), 2), 'max-concurrent');
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-3', { startTime: 2_000, state: 2 }), 2), 'created',
      'a completed operation does not count against the limit');
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-4', { startTime: 2_000, operationType: 0 }), 2),
      'max-concurrent', 'the limit applies to any running operation being created');
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-5', { startTime: 2_000 })), 'created',
      'without a limit any number may run');

    assert.equal(await store.countBatchOperations(namespace.id), 4);
    assert.deepEqual(jobs(await store.listBatchOperations(namespace.id, 10, 0)), ['job-2', 'job-3', 'job-5', 'job-1']);
    assert.deepEqual(jobs(await store.listBatchOperations(namespace.id, 2, 2)), ['job-5', 'job-1']);
    assert.deepEqual(await store.getBatchOperation(namespace.id, 'job-1'), batch(namespace.id, 'job-1', { startTime: 1_000 }));
    assert.equal(await store.getBatchOperation(namespace.id, 'missing'), undefined);

    const completed = batch(namespace.id, 'job-1', {
      startTime: 1_000, state: 2, closeTime: 9_000, progressData: new Uint8Array([9]), executionsData: new Uint8Array([1, 2, 3]),
      reason: 'done',
    });
    assert.equal(await store.updateBatchOperation(completed, 2), false, 'expected state mismatch');
    assert.equal(await store.updateBatchOperation(completed, 1), true);
    assert.deepEqual(await store.getBatchOperation(namespace.id, 'job-1'), completed);
    assert.equal(await store.updateBatchOperation({ ...completed, reason: 'again' }, 1), false);
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-6', { startTime: 500 }), 2), 'max-concurrent',
      'job-2 and job-5 are still running');
    assert.equal(await store.updateBatchOperation(batch(namespace.id, 'job-5', { startTime: 2_000, state: 3 }), 1), true);
    assert.equal(await store.createBatchOperation(batch(namespace.id, 'job-6', { startTime: 500 }), 2), 'created',
      'finishing job-5 freed a slot');
    assert.deepEqual(jobs(await store.listBatchOperations(namespace.id, 10, 0)), ['job-2', 'job-3', 'job-5', 'job-1', 'job-6']);
  });

historyContract('claimDueBatchOperations leases due running operations in due-time order until the lease expires',
  async ({ store, namespace }) => {
    await store.createBatchOperation(batch(namespace.id, 'later', { nextActionTime: 2_000 }));
    await store.createBatchOperation(batch(namespace.id, 'b-first', { nextActionTime: 1_000 }));
    await store.createBatchOperation(batch(namespace.id, 'a-first', { nextActionTime: 1_000 }));
    await store.createBatchOperation(batch(namespace.id, 'idle', { nextActionTime: null }));
    await store.createBatchOperation(batch(namespace.id, 'closed', { nextActionTime: 500, state: 2 }));

    const first = await store.claimDueBatchOperations(1_500, 10, 10_000);
    assert.deepEqual(first.map(item => [item.jobId, item.nextActionTime]), [['a-first', 11_500], ['b-first', 11_500]]);
    assert.deepEqual(jobs(await store.claimDueBatchOperations(1_500, 10, 10_000)), [], 'claimed operations are leased');
    assert.equal((await store.getBatchOperation(namespace.id, 'a-first'))?.nextActionTime, 11_500);

    const second = await store.claimDueBatchOperations(2_000, 1, 10_000);
    assert.deepEqual(second.map(item => [item.jobId, item.nextActionTime]), [['later', 12_000]]);
    const expired = await store.claimDueBatchOperations(11_500, 10, 1_000);
    assert.deepEqual(expired.map(item => [item.jobId, item.nextActionTime]), [['a-first', 12_500], ['b-first', 12_500]],
      'an expired lease is claimed again');
  });
