import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import type { ScheduleRecord } from '../src/domain.js';
import { CassandraScheduleStore } from '../src/persistence/cassandra-schedules.js';
import { createFakeCassandra, type FakeCassandraConnection } from './support/cassandra-fake.js';

function scheduleData(paused: boolean): Uint8Array {
  return temporal.api.schedule.v1.Schedule.encode({ state: { paused } }).finish();
}

function schedule(namespaceId: string, scheduleId: string, overrides: Partial<ScheduleRecord> = {}): ScheduleRecord {
  return {
    namespaceId,
    scheduleId,
    scheduleData: scheduleData(false),
    infoData: new Uint8Array([1]),
    memoData: new Uint8Array(),
    searchAttributesData: new Uint8Array(),
    conflictToken: Buffer.from(randomUUID()),
    nextScheduledTime: null,
    nextScheduledActionTime: null,
    nextActionTime: 1_000,
    bufferedTime: null,
    bufferedScheduledTime: null,
    manualActionsData: '[]',
    actionCount: 0,
    createdAt: 1,
    updatedAt: 1,
    ...overrides,
  };
}

function conditionalTables(fake: FakeCassandraConnection, mark: number): string[] {
  return fake.statementsSince(mark).filter(record => record.conditional)
    .map(record => /(?:INTO|UPDATE|FROM)\s+(\w+)/i.exec(record.query)![1]!);
}

function indexRows(fake: FakeCassandraConnection, namespaceId: string) {
  return {
    paused: fake.dump('ts_schedules_paused_by_namespace')
      .filter(row => String(row.namespace_id) === namespaceId)
      .map(row => `${String(row.schedule_id)}:${String(row.paused)}`).sort(),
    due: fake.dump('ts_schedules_due_by_namespace')
      .filter(row => String(row.namespace_id) === namespaceId)
      .map(row => `${String(row.schedule_id)}@${String(row.next_action_time)}`).sort(),
  };
}

test('Cassandra fake rejects the conditional multi-table Schedule batch the store used to send', async () => {
  const fake = await createFakeCassandra();
  const namespaceId = randomUUID();
  await assert.rejects(fake.batch([
    {
      query: `UPDATE ts_schedules_by_namespace SET conflict_token = ? WHERE namespace_id = ? AND schedule_id = ?
        IF conflict_token = ?`,
      parameters: [Buffer.from('a'), namespaceId, 's', Buffer.from('a')],
    },
    {
      query: 'INSERT INTO ts_schedules_paused_by_namespace(namespace_id, paused, schedule_id) VALUES (?, ?, ?)',
      parameters: [namespaceId, false, 's'],
    },
  ], fake.conditionalOptions()), /Batch with conditions cannot span multiple tables/);
});

test('Cassandra Schedule writes keep the LWT on the primary table and maintain index rows separately', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraScheduleStore(fake.connection);
  const namespaceId = randomUUID();
  const created = schedule(namespaceId, 'alpha');

  let mark = fake.statements.length;
  assert.equal(await store.createSchedule(created), true);
  assert.deepEqual(conditionalTables(fake, mark), ['ts_schedules_by_namespace']);
  assert.equal(fake.statementsSince(mark).some(record => record.batch !== undefined), false);
  assert.deepEqual(indexRows(fake, namespaceId), { paused: ['alpha:false'], due: ['alpha@1000'] });
  assert.equal(await store.createSchedule(schedule(namespaceId, 'alpha', { nextActionTime: 5_000 })), false,
    'duplicate create must not apply');
  assert.deepEqual(indexRows(fake, namespaceId), { paused: ['alpha:false'], due: ['alpha@1000'] },
    'a failed create retires the index rows it pre-wrote');

  const updated = { ...created, scheduleData: scheduleData(true), nextActionTime: 2_000, conflictToken: Buffer.from('v2') };
  mark = fake.statements.length;
  assert.equal(await store.updateSchedule(updated, created.conflictToken), true);
  assert.deepEqual(conditionalTables(fake, mark), ['ts_schedules_by_namespace']);
  assert.deepEqual(indexRows(fake, namespaceId), { paused: ['alpha:true'], due: ['alpha@2000'] });

  assert.equal(await store.updateSchedule({ ...updated, nextActionTime: 9_000 }, created.conflictToken), false,
    'stale conflict token is rejected');
  assert.deepEqual(indexRows(fake, namespaceId), { paused: ['alpha:true'], due: ['alpha@2000'] });

  assert.equal(await store.countSchedulesByPaused(namespaceId, true), 1);
  assert.equal(await store.countSchedulesByPaused(namespaceId, false), 0);

  mark = fake.statements.length;
  assert.equal(await store.deleteSchedule(namespaceId, 'alpha', created.conflictToken), false);
  assert.deepEqual(indexRows(fake, namespaceId), { paused: ['alpha:true'], due: ['alpha@2000'] });
  assert.equal(await store.deleteSchedule(namespaceId, 'alpha', updated.conflictToken), true);
  assert.deepEqual(conditionalTables(fake, mark), ['ts_schedules_by_namespace']);
  assert.deepEqual(indexRows(fake, namespaceId), { paused: [], due: [] });
  assert.equal(fake.flags.filter(flag => flag.startsWith('MIXED_LWT') || flag.startsWith('LWT_DEFAULT')).length, 0);
});

test('Cassandra Schedule readers tolerate and clean stale index rows left by an interrupted write', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraScheduleStore(fake.connection);
  const namespaceId = randomUUID();
  const original = schedule(namespaceId, 'beta', { nextActionTime: 1_000 });
  assert.equal(await store.createSchedule(original), true);
  assert.equal(await store.countSchedulesByPaused(namespaceId, false), 1);

  // Crash after the pre-LWT index inserts: the LWT never runs.
  fake.beforeExecute = query => {
    if (/UPDATE ts_schedules_by_namespace/.test(query)) throw new Error('simulated crash');
  };
  await assert.rejects(store.updateSchedule(
    { ...original, scheduleData: scheduleData(true), nextActionTime: 500, conflictToken: Buffer.from('v2') },
    original.conflictToken,
  ), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.deepEqual(indexRows(fake, namespaceId), {
    paused: ['beta:false', 'beta:true'], due: ['beta@1000', 'beta@500'],
  });

  // Readers re-check the primary row, so the stale hints are neither listed, counted nor claimed.
  assert.deepEqual((await store.listSchedulesByPaused(namespaceId, true, 10, 0)).map(item => item.scheduleId), []);
  assert.equal(await store.countSchedulesByPaused(namespaceId, false), 1);
  const claimed = await store.claimDueSchedules([namespaceId], 2_000, 10);
  assert.deepEqual(claimed.map(item => [item.scheduleId, item.nextActionTime]), [['beta', 1_000]]);
  assert.deepEqual(indexRows(fake, namespaceId), { paused: ['beta:false'], due: ['beta@1000'] },
    'stale rows are removed while live rows are kept');

  // Crash after the LWT committed but before the old index rows were retired.
  fake.beforeExecute = query => {
    if (/^DELETE FROM ts_schedules_due_by_namespace/.test(query.trim())) throw new Error('simulated crash');
  };
  await assert.rejects(store.updateSchedule(
    { ...original, nextActionTime: 1_500, conflictToken: Buffer.from('v3') }, original.conflictToken,
  ), /simulated crash/);
  fake.beforeExecute = undefined;
  assert.deepEqual(indexRows(fake, namespaceId).due, ['beta@1000', 'beta@1500']);
  const reclaimed = await store.claimDueSchedules([namespaceId], 2_000, 10);
  assert.deepEqual(reclaimed.map(item => [item.scheduleId, item.nextActionTime]), [['beta', 1_500]],
    'the committed due time is claimed exactly once');
  assert.deepEqual(indexRows(fake, namespaceId).due, ['beta@1500']);
});

test('Cassandra Schedule retire re-inserts an index row when a concurrent writer moved the Schedule back', async () => {
  const fake = await createFakeCassandra();
  const store = new CassandraScheduleStore(fake.connection);
  const namespaceId = randomUUID();
  const first = schedule(namespaceId, 'gamma', { nextActionTime: 1_000, conflictToken: Buffer.from('t1') });
  assert.equal(await store.createSchedule(first), true);
  const second = { ...first, nextActionTime: 2_000, conflictToken: Buffer.from('t2') };
  const third = { ...first, nextActionTime: 1_000, conflictToken: Buffer.from('t3') };
  let interleaved = false;
  // While the first update retires the 1000 row, a second update moves the Schedule back to 1000.
  fake.beforeExecute = async query => {
    if (!interleaved && /^DELETE FROM ts_schedules_due_by_namespace/.test(query.trim())) {
      interleaved = true;
      fake.beforeExecute = undefined;
      assert.equal(await store.updateSchedule(third, second.conflictToken), true);
    }
  };
  assert.equal(await store.updateSchedule(second, first.conflictToken), true);
  assert.equal(interleaved, true);
  assert.equal((await store.getSchedule(namespaceId, 'gamma'))?.nextActionTime, 1_000);
  assert.ok(indexRows(fake, namespaceId).due.includes('gamma@1000'), 'the live due row survived the race');
  const claimed = await store.claimDueSchedules([namespaceId], 5_000, 10);
  assert.deepEqual(claimed.map(item => item.nextActionTime), [1_000]);
});
