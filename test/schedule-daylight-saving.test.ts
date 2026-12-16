import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createScheduleComputeBudget, matchingScheduleTimes, nextScheduleTime, normalizeScheduleSpec } from '../src/history/schedule-engine.js';
import { startInProcessService } from './support/in-process-service.js';

const instant = (value: string): number => Date.parse(value);
const iso = (values: number[]): string[] => values.map(value => new Date(value).toISOString());
const stamp = (value: string) => ({ seconds: instant(value) / 1000, nanos: 0 });

function embeddedZone(): Uint8Array {
  const transitions = ['2026-10-25T01:00:00Z', '2026-10-26T01:00:00Z', '2026-11-01T01:00:00Z'];
  const names = Buffer.from('CET\0CEST\0');
  const data = Buffer.alloc(44 + transitions.length * 5 + 12 + names.length);
  data.write('TZif');
  data.writeUInt32BE(transitions.length, 32);
  data.writeUInt32BE(2, 36);
  data.writeUInt32BE(names.length, 40);
  let offset = 44;
  for (const transition of transitions) {
    data.writeInt32BE(instant(transition) / 1000, offset);
    offset += 4;
  }
  data.set([1, 0, 1], offset);
  offset += transitions.length;
  data.writeInt32BE(7200, offset);
  data[offset + 4] = 1;
  data[offset + 5] = 4;
  data.writeInt32BE(3600, offset + 6);
  names.copy(data, offset + 12);
  return data;
}

function embeddedZoneWithFooter(): Uint8Array {
  const names = Buffer.from('CET\0CEST\0');
  const block = Buffer.alloc(44 + 12 + names.length);
  block.write('TZif2');
  block.writeUInt32BE(2, 36);
  block.writeUInt32BE(names.length, 40);
  block.writeInt32BE(3600, 44);
  block.writeInt32BE(7200, 50);
  block[54] = 1;
  block[55] = 4;
  names.copy(block, 56);
  return Buffer.concat([block, block, Buffer.from('\nCET-1CEST,M3.5.0/2,M10.5.0/3\n')]);
}

test('calendar schedules return both copies of a repeated hour in UTC order', () => {
  const spec = normalizeScheduleSpec({ timezoneName: 'Europe/Berlin', cronString: ['0,30 2 * * *'] });
  assert.deepEqual(iso(matchingScheduleTimes(spec, instant('2026-10-25T00:00:00Z'), instant('2026-10-25T02:00:00Z'))), [
    '2026-10-25T00:00:00.000Z', '2026-10-25T00:30:00.000Z',
    '2026-10-25T01:00:00.000Z', '2026-10-25T01:30:00.000Z',
  ]);
  assert.equal(nextScheduleTime(spec, instant('2026-10-25T00:40:00Z')), instant('2026-10-25T01:00:00Z'));
  assert.equal(nextScheduleTime(spec, instant('2026-10-25T01:10:00Z')), instant('2026-10-25T01:30:00Z'));
});

test('a schedule end time during the repeated hour includes earlier matching instants', () => {
  const spec = normalizeScheduleSpec({
    timezoneName: 'Europe/Berlin', cronString: ['30,45 2 * * *'], endTime: stamp('2026-10-25T01:15:00Z'),
  });
  assert.deepEqual(iso(matchingScheduleTimes(spec, instant('2026-10-24T12:00:00Z'), instant('2026-10-25T02:00:00Z'))), [
    '2026-10-25T00:30:00.000Z', '2026-10-25T00:45:00.000Z',
  ]);
});

test('calendar schedules handle a half-hour fall-back and spring-forward', () => {
  const spec = normalizeScheduleSpec({ timezoneName: 'Australia/Lord_Howe', cronString: ['30,45 1 * * *'] });
  assert.deepEqual(iso(matchingScheduleTimes(spec, instant('2026-04-04T14:00:00Z'), instant('2026-04-04T16:00:00Z'))), [
    '2026-04-04T14:30:00.000Z', '2026-04-04T14:45:00.000Z',
    '2026-04-04T15:00:00.000Z', '2026-04-04T15:15:00.000Z',
  ]);
  const spring = normalizeScheduleSpec({ timezoneName: 'Europe/Berlin', cronString: ['30 2 * * *'] });
  assert.equal(nextScheduleTime(spring, instant('2026-03-29T00:00:00Z')), instant('2026-03-30T00:30:00Z'));
});

test('fall-back search respects multiple calendars and exclusions', () => {
  const spec = normalizeScheduleSpec({
    timezoneName: 'America/New_York', cronString: ['0,30 1 * * *', '15 1 * * *'],
    excludeCalendar: [{ hour: '1', minute: '15', second: '0' }],
  });
  assert.deepEqual(iso(matchingScheduleTimes(spec, instant('2026-11-01T05:00:00Z'), instant('2026-11-01T07:00:00Z'))), [
    '2026-11-01T05:00:00.000Z', '2026-11-01T05:30:00.000Z',
    '2026-11-01T06:00:00.000Z', '2026-11-01T06:30:00.000Z',
  ]);
});

test('embedded timezone transitions are searched in chronological order', () => {
  const spec = normalizeScheduleSpec({ timezoneData: embeddedZone(), cronString: ['0,30 2 * * *'] });
  assert.deepEqual(iso(matchingScheduleTimes(spec, instant('2026-10-25T00:00:00Z'), instant('2026-10-25T02:00:00Z'))), [
    '2026-10-25T00:00:00.000Z', '2026-10-25T00:30:00.000Z',
    '2026-10-25T01:00:00.000Z', '2026-10-25T01:30:00.000Z',
  ]);
  assert.equal(nextScheduleTime(spec, instant('2026-10-25T00:40:00Z')), instant('2026-10-25T01:00:00Z'));
  const bounded = normalizeScheduleSpec({
    timezoneData: embeddedZone(), cronString: ['0 4 1 11 *'], endTime: stamp('2026-10-31T12:00:00Z'),
  });
  assert.equal(nextScheduleTime(bounded, instant('2026-10-31T00:00:00Z')), undefined);
});

test('embedded timezone footer rules apply after the last explicit transition', () => {
  const spec = normalizeScheduleSpec({ timezoneData: embeddedZoneWithFooter(), cronString: ['0,30 2 * * *'] });
  assert.deepEqual(iso(matchingScheduleTimes(spec, instant('2050-10-30T00:00:00Z'), instant('2050-10-30T02:00:00Z'))), [
    '2050-10-30T00:00:00.000Z', '2050-10-30T00:30:00.000Z',
    '2050-10-30T01:00:00.000Z', '2050-10-30T01:30:00.000Z',
  ]);
});

test('a short bounded schedule stops searching at its end', () => {
  const start = instant('2026-07-01T00:00:00Z');
  const spec = normalizeScheduleSpec({
    timezoneName: 'Europe/Berlin', cronString: ['* * * * * * *'],
    excludeCalendar: [{ second: '*', minute: '*', hour: '*' }], endTime: stamp('2026-07-01T00:00:02Z'),
  });
  assert.equal(nextScheduleTime(spec, start, createScheduleComputeBudget(10)), undefined);
});

test('calendar year validation and schedule searches respect the server year limits', () => {
  for (const year of ['1999', '2101']) {
    assert.throws(() => normalizeScheduleSpec({ calendar: [{ year }] }));
    assert.throws(() => normalizeScheduleSpec({ structuredCalendar: [{ year: [{ start: Number(year) }] }] }));
  }
  for (const year of ['2000', '2100']) {
    assert.doesNotThrow(() => normalizeScheduleSpec({ calendar: [{ year }] }));
  }
  const calendar = normalizeScheduleSpec({ cronString: ['* * * * * * *'] });
  const interval = normalizeScheduleSpec({ interval: [{ interval: { seconds: 1 } }] });
  const lastSecond = instant('2100-12-31T23:59:59Z');
  for (const spec of [calendar, interval]) {
    assert.equal(nextScheduleTime(spec, lastSecond - 1000), lastSecond);
    assert.equal(nextScheduleTime(spec, lastSecond), undefined);
  }
});


test('calendar results agree with local clock matching across offset changes', () => {
  const cases = [
    ['Europe/Berlin', '2026-10-24T23:00:00Z', '2026-10-25T04:00:00Z'],
    ['America/New_York', '2026-11-01T04:00:00Z', '2026-11-01T09:00:00Z'],
    ['Australia/Lord_Howe', '2026-04-04T13:00:00Z', '2026-04-04T17:00:00Z'],
    ['Pacific/Kwajalein', '1969-09-30T10:00:00Z', '1969-10-01T15:00:00Z'],
  ] as const;
  for (const [timezoneName, start, end] of cases) {
    const spec = normalizeScheduleSpec({
      timezoneName, cronString: ['0,15,30,45 1,2,3 * * *'], startTime: stamp(start),
      excludeCalendar: [{ hour: '2', minute: '15' }],
    });
    const formatter = new Intl.DateTimeFormat('en-GB', {
      timeZone: timezoneName, hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
    });
    const expected: number[] = [];
    for (let time = instant(start); time <= instant(end); time += 60_000) {
      const parts = Object.fromEntries(formatter.formatToParts(time).map(part => [part.type, part.value]));
      const hour = Number(parts.hour);
      const minute = Number(parts.minute);
      if ([1, 2, 3].includes(hour) && minute % 15 === 0 && !(hour === 2 && minute === 15)) expected.push(time);
    }
    assert.deepEqual(matchingScheduleTimes(spec, instant(start), instant(end)), expected, timezoneName);
  }
});

test('the schedule API returns both copies of a repeated hour', async () => {
  const server = await startInProcessService();
  try {
    await server.rpc('registerNamespace', { namespace: 'dst', workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    await server.rpc('createSchedule', {
      namespace: 'dst', scheduleId: 'berlin', requestId: 'create',
      schedule: {
        spec: { timezoneName: 'Europe/Berlin', cronString: ['0,30 2 * * *'] },
        action: { startWorkflow: { workflowId: 'report', workflowType: { name: 'Report' }, taskQueue: { name: 'reports' } } },
      },
    });
    const response = await server.rpc('listScheduleMatchingTimes', {
      namespace: 'dst', scheduleId: 'berlin', startTime: stamp('2026-10-24T23:59:59Z'), endTime: stamp('2026-10-25T02:00:00Z'),
    });
    assert.deepEqual(iso(response.startTime.map((time: { seconds: unknown }) => Number(time.seconds) * 1000)), [
      '2026-10-25T00:00:00.000Z', '2026-10-25T00:30:00.000Z',
      '2026-10-25T01:00:00.000Z', '2026-10-25T01:30:00.000Z',
    ]);
  } finally {
    await server.close();
  }
});
