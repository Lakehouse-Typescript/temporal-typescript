import assert from 'node:assert/strict';
import { test } from 'node:test';
import { jitteredScheduleTime, matchingScheduleTimes, nextScheduleTime, normalizeScheduleSpec } from '../src/history/schedule-engine.js';
import { startInProcessService } from './support/in-process-service.js';

const instant = (value: string): number => Date.parse(value);

test('empty schedule specs have no automatic times', async () => {
  for (const spec of [undefined, null, {}]) {
    const normalized = normalizeScheduleSpec(spec);
    assert.equal(nextScheduleTime(normalized, instant('2026-12-20T00:00:00Z')), undefined);
  }
  const server = await startInProcessService();
  try {
    await server.rpc('registerNamespace', { namespace: 'empty-spec', workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    for (const [scheduleId, spec] of [['omitted', undefined], ['empty', {}]] as const) {
      await server.rpc('createSchedule', {
        namespace: 'empty-spec', scheduleId, requestId: `create-${scheduleId}`,
        schedule: { spec, action: { startWorkflow: {
          workflowId: 'report', workflowType: { name: 'Report' }, taskQueue: { name: 'reports' },
        } } },
      });
      const described = await server.rpc('describeSchedule', { namespace: 'empty-spec', scheduleId });
      assert.deepEqual(described.info.futureActionTimes, []);
      const matches = await server.rpc('listScheduleMatchingTimes', {
        namespace: 'empty-spec', scheduleId,
        startTime: { seconds: 1_800_000_000 }, endTime: { seconds: 1_800_086_400 },
      });
      assert.deepEqual(matches.startTime, []);
    }
  } finally {
    await server.close();
  }
});

test('weekday steps include Sunday when the range reaches seven', () => {
  const spec = normalizeScheduleSpec({ calendar: [{ dayOfWeek: '1/2' }] });
  const times = matchingScheduleTimes(spec, instant('2026-12-20T00:00:00Z'), instant('2026-12-27T00:00:00Z'));
  assert.deepEqual(times.map(time => new Date(time).toISOString()), [
    '2026-12-20T00:00:00.000Z', '2026-12-21T00:00:00.000Z',
    '2026-12-23T00:00:00.000Z', '2026-12-25T00:00:00.000Z',
    '2026-12-27T00:00:00.000Z',
  ]);
  const other = normalizeScheduleSpec({ calendar: [{ dayOfWeek: '2/5' }] });
  assert.equal(nextScheduleTime(other, instant('2026-12-26T00:00:00Z')), instant('2026-12-27T00:00:00Z'));
});

test('weekday ranges and oversized steps follow server range normalization', () => {
  const mondayToSunday = normalizeScheduleSpec({ cronString: ['0 0 * * 1-7'] });
  assert.equal(nextScheduleTime(mondayToSunday, instant('2026-12-26T00:00:00Z')), instant('2026-12-28T00:00:00Z'));
  const wrapped = normalizeScheduleSpec({ cronString: ['0 0 * * */4294967296'] });
  assert.equal(nextScheduleTime(wrapped, instant('2026-12-26T00:00:00Z')), instant('2026-12-27T00:00:00Z'));
  assert.throws(() => normalizeScheduleSpec({ cronString: ['0 0 * * */2147483648'] }));
  assert.doesNotThrow(() => normalizeScheduleSpec({ cronString: ['0 0 * * 7/2147483648'] }));
});

test('a year wildcard inside a list uses the explicit year range', () => {
  const wildcard = normalizeScheduleSpec({ calendar: [{ year: '*' }] });
  const listed = normalizeScheduleSpec({ calendar: [{ year: '*,2025' }] });
  assert.deepEqual(wildcard.structuredCalendar[0]?.year, []);
  assert.deepEqual(listed.structuredCalendar[0]?.year, [{ start: 2000, end: 2100, step: 1 }]);
  assert.equal(nextScheduleTime(listed, instant('1999-12-31T23:59:59Z')), instant('2000-01-01T00:00:00Z'));
});

test('interval cron expressions leave the schedule timezone unchanged', () => {
  const spec = normalizeScheduleSpec({
    timezoneName: 'America/New_York', cronString: ['TZ=Europe/Berlin @every 1h/', '0 12 * * *'],
  });
  assert.equal(spec.timezoneName, 'America/New_York');
  assert.deepEqual(spec.interval, [{ interval: { seconds: 3600, nanos: 0 }, phase: { seconds: 0, nanos: 0 } }]);
});

test('an empty cron timezone directive leaves the schedule timezone unchanged', () => {
  const spec = normalizeScheduleSpec({ timezoneName: 'Europe/Berlin', cronString: ['TZ= 0 0 * * *', '0 1 * * *'] });
  assert.equal(spec.timezoneName, 'Europe/Berlin');
  assert.equal(spec.structuredCalendar.length, 2);
});

test('an unset schedule timezone stays unset, so a described spec accepts a cron timezone directive', () => {
  const described = normalizeScheduleSpec({ cronString: ['0 12 * * *'] });
  assert.equal(described.timezoneName, '');
  assert.equal(nextScheduleTime(described, instant('2026-07-01T00:00:00Z')), instant('2026-07-01T12:00:00Z'));
  const updated = normalizeScheduleSpec({ timezoneName: described.timezoneName, cronString: ['CRON_TZ=Europe/Berlin 0 12 * * *'] });
  assert.equal(updated.timezoneName, 'Europe/Berlin');
  assert.equal(nextScheduleTime(updated, instant('2026-07-01T00:00:00Z')), instant('2026-07-01T10:00:00Z'));
});

test('cron shorthands use the documented spelling', () => {
  assert.doesNotThrow(() => normalizeScheduleSpec({ cronString: ['@daily'] }));
  assert.throws(() => normalizeScheduleSpec({ cronString: ['@DAILY'] }));
});

test('interval cron prefixes follow the server parser', () => {
  const spec = normalizeScheduleSpec({ cronString: ['@everyfoo 1h'] });
  assert.deepEqual(spec.interval, [{ interval: { seconds: 3600, nanos: 0 }, phase: { seconds: 0, nanos: 0 } }]);
});

test('fractional start times use the server second-resolution search boundary', () => {
  const spec = normalizeScheduleSpec({ cronString: ['* * * * *'], startTime: { seconds: 60, nanos: 500_000_000 } });
  assert.equal(nextScheduleTime(spec, 0), 60_000);
  assert.equal(nextScheduleTime(spec, 60_000), 120_000);
});

test('interval phases use the server integer division at the epoch', () => {
  const spec = normalizeScheduleSpec({ interval: [{ interval: { seconds: 7200 }, phase: { seconds: 3600 } }] });
  assert.equal(nextScheduleTime(spec, 0), 10_800_000);
  assert.equal(nextScheduleTime(spec, 10_800_000), 18_000_000);
});

test('jitter is bounded by the next nominal time even when it is excluded or beyond the end', () => {
  const nominal = instant('2026-12-20T00:00:00Z');
  const hour = 3_600_000;
  const jitter = { seconds: 10_800 };
  const expected = jitteredScheduleTime({ jitter }, nominal, nominal + hour, 'schedule');
  const excluded = normalizeScheduleSpec({
    interval: [{ interval: { seconds: 3600 } }], jitter,
    excludeCalendar: [{ hour: '1' }],
  });
  const following = nextScheduleTime(excluded, nominal);
  assert.equal(following, nominal + 2 * hour);
  assert.equal(jitteredScheduleTime(excluded, nominal, following, 'schedule'), expected);
  const bounded = normalizeScheduleSpec({
    interval: [{ interval: { seconds: 3600 } }], jitter,
    endTime: { seconds: (nominal + hour / 2) / 1000 },
  });
  assert.equal(nextScheduleTime(bounded, nominal), undefined);
  assert.equal(jitteredScheduleTime(bounded, nominal, undefined, 'schedule'), expected);
});
