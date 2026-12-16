import { status } from '@grpc/grpc-js';
import { RpcError } from '../transport/grpc.js';
import { parseScheduleDurationNanoseconds } from './schedule-engine.js';

// Cron calendar stepping follows robfig/cron v3. See docs/licenses/robfig-cron.txt.
type Field = { values: number[]; wildcard: boolean };
type WorkflowCron =
  | { interval: number }
  | {
    fields: [Field, Field, Field, Field, Field];
    clock: CronClock;
  };

type ClockParts = {
  year: number; month: number; day: number; hour: number; minute: number; second: number; weekday: number;
};
type CronClock = {
  parts: (instant: number) => ClockParts;
  date: (year: number, month: number, day: number, hour: number, minute: number, second: number) => number;
};

const months: Record<string, number> = {
  jan: 1, feb: 2, mar: 3, apr: 4, may: 5, jun: 6,
  jul: 7, aug: 8, sep: 9, oct: 10, nov: 11, dec: 12,
};
const weekdays: Record<string, number> = { sun: 0, mon: 1, tue: 2, wed: 3, thu: 4, fri: 5, sat: 6 };
const descriptors: Record<string, string> = {
  '@yearly': '0 0 1 1 *', '@annually': '0 0 1 1 *', '@monthly': '0 0 1 * *',
  '@weekly': '0 0 * * 0', '@daily': '0 0 * * *', '@midnight': '0 0 * * *', '@hourly': '0 * * * *',
};

function invalidCron(): never {
  throw new RpcError(status.INVALID_ARGUMENT, 'invalid CronSchedule.');
}

function cronInteger(value: string, names?: Record<string, number>): number {
  const key = value.toLowerCase();
  const named = names && Object.hasOwn(names, key) ? names[key] : undefined;
  if (named !== undefined) return named;
  if (!/^\+?\d+$/.test(value)) return invalidCron();
  const digits = value.replace(/^\+?0*/, '') || '0';
  if (digits.length > 19) return invalidCron();
  const number = BigInt(digits);
  if (number > 0x7fff_ffff_ffff_ffffn) return invalidCron();
  return Number(number);
}

function cronField(source: string, minimum: number, maximum: number, names?: Record<string, number>): Field {
  const values = new Set<number>();
  let wildcard = false;
  for (const item of source.split(',').filter(Boolean)) {
    const parts = item.split('/');
    if (parts.length > 2) return invalidCron();
    const range = parts[0]!.split('-');
    const star = range[0] === '*' || range[0] === '?';
    let start: number;
    let end: number;
    if (star) {
      start = minimum;
      end = maximum;
    } else {
      if (range.length > 2) return invalidCron();
      start = cronInteger(range[0]!, names);
      end = range.length === 2 ? cronInteger(range[1]!, names) : start;
    }
    const step = parts.length === 2 ? cronInteger(parts[1]!) : 1;
    if (parts.length === 2 && range.length === 1) end = maximum;
    if (start < minimum || end > maximum || start > end || step < 1) return invalidCron();
    wildcard ||= star && step === 1;
    for (let value = start; value <= end; value += step) values.add(value);
  }
  return { values: [...values].sort((a, b) => a - b), wildcard };
}

function utcDate(year: number, month: number, day: number, hour: number, minute: number, second: number): number {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, second, 0);
  return date.getTime();
}

function cronClock(timezone: string): CronClock {
  const utc = timezone === 'UTC';
  const formatter = utc ? undefined : new Intl.DateTimeFormat('en-GB-u-ca-gregory-nu-latn', {
    timeZone: timezone, year: 'numeric', month: 'numeric', day: 'numeric',
    hour: 'numeric', minute: 'numeric', second: 'numeric', hourCycle: 'h23',
  });
  let lastInstant = NaN;
  let lastParts: ClockParts;
  const parts = (instant: number): ClockParts => {
    if (instant === lastInstant) return lastParts;
    let result: ClockParts;
    if (!formatter) {
      const date = new Date(instant);
      result = {
        year: date.getUTCFullYear(), month: date.getUTCMonth() + 1, day: date.getUTCDate(),
        hour: date.getUTCHours(), minute: date.getUTCMinutes(), second: date.getUTCSeconds(), weekday: date.getUTCDay(),
      };
    } else {
      const values: Record<string, number> = {};
      for (const part of formatter.formatToParts(instant)) {
        if (part.type !== 'literal') values[part.type] = Number(part.value);
      }
      const year = values.year!;
      const month = values.month!;
      const day = values.day!;
      result = {
        year, month, day, hour: values.hour!, minute: values.minute!, second: values.second!,
        weekday: new Date(utcDate(year, month, day, 0, 0, 0)).getUTCDay(),
      };
    }
    lastInstant = instant;
    lastParts = result;
    return result;
  };
  const offset = (instant: number): number => {
    const p = parts(instant);
    return utcDate(p.year, p.month, p.day, p.hour, p.minute, p.second) - Math.floor(instant / 1000) * 1000;
  };
  const date: CronClock['date'] = (year, month, day, hour, minute, second) => {
    const wall = utcDate(year, month, day, hour, minute, second);
    if (utc) return wall;
    const firstOffset = offset(wall);
    const adjustedOffset = offset(wall - firstOffset);
    return wall - adjustedOffset;
  };
  return { parts, date };
}

function parseWorkflowCron(expression: string): WorkflowCron {
  let source = expression;
  let timezone = 'UTC';
  if (source.startsWith('TZ=') || source.startsWith('CRON_TZ=')) {
    const separator = source.indexOf(' ');
    if (separator < 0) return invalidCron();
    timezone = source.slice(source.indexOf('=') + 1, separator) || 'UTC';
    if (timezone === 'Local' || timezone === 'Factory') timezone = 'UTC';
    source = source.slice(separator + 1).trim();
    try { new Intl.DateTimeFormat('en-US', { timeZone: timezone }).format(0); }
    catch { return invalidCron(); }
  }
  if (source.startsWith('@every ')) {
    const duration = source.slice('@every '.length);
    if (duration.includes('d')) return invalidCron();
    let nanos: bigint;
    try { nanos = parseScheduleDurationNanoseconds(duration); }
    catch { return invalidCron(); }
    return { interval: Math.max(1, Number(nanos / 1_000_000_000n)) * 1000 };
  }
  if (Object.hasOwn(descriptors, source)) source = descriptors[source]!;
  const fields = source.trim().split(/\s+/);
  if (fields.length !== 5) return invalidCron();
  const minute = cronField(fields[0]!, 0, 59);
  const hour = cronField(fields[1]!, 0, 23);
  const day = cronField(fields[2]!, 1, 31);
  const month = cronField(fields[3]!, 1, 12, months);
  const weekday = cronField(fields[4]!, 0, 6, weekdays);
  return { fields: [minute, hour, day, month, weekday], clock: cronClock(timezone) };
}

function nextParsedCron(cron: WorkflowCron, after: number): number | undefined {
  if ('interval' in cron) return Math.floor(after / 1000) * 1000 + cron.interval;
  const [minute, hour, day, month, weekday] = cron.fields;
  if (!minute.values.length || !hour.values.length || !month.values.length ||
    (day.wildcard || weekday.wildcard
      ? !day.values.length || !weekday.values.length
      : !day.values.length && !weekday.values.length)) return undefined;
  const { parts, date } = cron.clock;
  const matches = (field: Field, value: number): boolean => field.values.includes(value);
  const dayMatches = (p: ClockParts): boolean => {
    const dom = matches(day, p.day);
    const dow = matches(weekday, p.weekday);
    return day.wildcard || weekday.wildcard ? dom && dow : dom || dow;
  };
  let t = Math.floor(after / 1000) * 1000 + 1000;
  const yearLimit = parts(t).year + 5;
  let added = false;
  // Follow the cron parser's local calendar stepping, including daylight-saving transitions.
  search: while (true) {
    let p = parts(t);
    if (p.year > yearLimit) return undefined;
    while (!matches(month, p.month)) {
      if (!added) {
        added = true;
        t = date(p.year, p.month, 1, 0, 0, 0);
        p = parts(t);
      }
      t = date(p.year, p.month + 1, p.day, p.hour, p.minute, p.second);
      p = parts(t);
      if (p.month === 1) continue search;
    }
    while (!dayMatches(p)) {
      if (!added) {
        added = true;
        t = date(p.year, p.month, p.day, 0, 0, 0);
        p = parts(t);
      }
      t = date(p.year, p.month, p.day + 1, p.hour, p.minute, p.second);
      p = parts(t);
      if (p.hour !== 0) {
        t += (p.hour > 12 ? 24 - p.hour : -p.hour) * 3_600_000;
        p = parts(t);
      }
      if (p.day === 1) continue search;
    }
    while (!matches(hour, p.hour)) {
      if (!added) {
        added = true;
        t = date(p.year, p.month, p.day, p.hour, 0, 0);
      }
      t += 3_600_000;
      p = parts(t);
      if (p.hour === 0) continue search;
    }
    while (!matches(minute, p.minute)) {
      if (!added) {
        added = true;
        t = Math.floor(t / 60_000) * 60_000;
      }
      t += 60_000;
      p = parts(t);
      if (p.minute === 0) continue search;
    }
    if (p.second !== 0) {
      t += (60 - p.second) * 1000;
      continue search;
    }
    return t;
  }
}

export function nextWorkflowCronTime(expression: string, after: number): number | undefined {
  return nextParsedCron(parseWorkflowCron(expression), after);
}

export function validateWorkflowCronSchedule(expression: string, now = Date.now()): void {
  if (!expression) return;
  if (nextWorkflowCronTime(expression, now) === undefined) {
    throw new RpcError(status.INVALID_ARGUMENT, 'invalid CronSchedule, no time can be found to satisfy the schedule');
  }
}

export function workflowCronBackoff(expression: string, scheduledAt: number, now: number): number | undefined {
  if (!expression) return undefined;
  let cron: WorkflowCron;
  try { cron = parseWorkflowCron(expression); }
  catch (error) {
    if (error instanceof RpcError) return undefined;
    throw error;
  }
  let next = scheduledAt > now ? scheduledAt : nextParsedCron(cron, scheduledAt);
  if (next !== undefined && next < now) {
    next = 'interval' in cron
      ? next + Math.ceil((now - next) / cron.interval) * cron.interval
      : nextParsedCron(cron, now - 1);
  }
  return next === undefined ? undefined : Math.ceil((next - now) / 1000) * 1000;
}
