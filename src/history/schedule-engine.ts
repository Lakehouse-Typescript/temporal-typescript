import { status } from '@grpc/grpc-js';
import { createHash } from 'node:crypto';
import { fingerprint32 as farmHashFingerprint32 } from 'farmhashjs';
import { RpcError } from '../transport/grpc.js';
import { validateNonNegativeProtobufDuration, validateProtobufTimestamp } from './workflow-service-helpers.js';
import type {
  CalendarSpecMessage,
  DurationMessage,
  IntervalSpecMessage,
  RangeMessage,
  ScheduleSpecMessage,
  StructuredCalendarSpecMessage,
  TimestampMessage,
} from './schedules/schedule-types.js';

type CalendarFieldName = 'second' | 'minute' | 'hour' | 'dayOfMonth' | 'month' | 'year' | 'dayOfWeek';
type CalendarFields = Record<CalendarFieldName, number[]>;
type Calendar = { fields: CalendarFields; yearSet: Set<number>; comment?: string };
type ExclusionCalendar = {
  fields: Omit<CalendarFields, 'year'>;
  matchesYear: (year: number) => boolean;
};

/** A calendar written as cron-style field strings: a `CalendarSpec`, or the fields of a parsed cron string. */
type SimpleCalendarInput = Partial<Record<CalendarFieldName | 'comment', string | null | undefined>>;

interface DurationValue {
  seconds: number;
  nanos: number;
}

/** An `IntervalSpec` after normalization: both durations are present and use plain numbers. */
interface ScheduleIntervalValue {
  interval: DurationValue;
  phase: DurationValue;
}

interface ScheduleRangeValue {
  start: number;
  end: number;
  step: number;
}

/** A `StructuredCalendarSpec` after normalization: every field is an explicit list of ranges. */
type StructuredCalendarValue = Record<CalendarFieldName, ScheduleRangeValue[]> & { comment: string };

/**
 * A `ScheduleSpec` after `normalizeScheduleSpec`: cron strings and simple calendars are folded into
 * structured calendars, and the timezone fields are always set.
 */
export type NormalizedScheduleSpec = Omit<ScheduleSpecMessage,
  | 'interval' | 'structuredCalendar' | 'cronString' | 'calendar' | 'excludeStructuredCalendar'
  | 'excludeCalendar' | 'timezoneName' | 'timezoneData'> & {
  interval: ScheduleIntervalValue[];
  structuredCalendar: StructuredCalendarValue[];
  cronString: string[];
  calendar: CalendarSpecMessage[];
  excludeStructuredCalendar: StructuredCalendarValue[];
  excludeCalendar: CalendarSpecMessage[];
  timezoneName: string;
  timezoneData: Uint8Array;
};

const fieldBounds = {
  second: [0, 59], minute: [0, 59], hour: [0, 23], dayOfMonth: [1, 31], month: [1, 12], year: [2000, 2100], dayOfWeek: [0, 6],
} as const;
const maximumScheduleTimeExclusive = Date.UTC(fieldBounds.year[1] + 1, 0, 1);
const maximumCalendarCommentBytes = 200;
const monthNames: Record<string, number> = {
  january: 1, february: 2, march: 3, april: 4, may: 5, june: 6,
  july: 7, august: 8, september: 9, october: 10, november: 11, december: 12,
};
const weekdayNames: Record<string, number> = { sun: 0, mon: 1, tue: 2, wed: 3, thu: 4, fri: 5, sat: 6 };
const weekdayNameValues: Record<string, number> = {
  sunday: 0, monday: 1, tuesday: 2, wednesday: 3, thursday: 4, friday: 5, saturday: 6,
};

function invalid(message: string): never {
  throw new RpcError(status.INVALID_ARGUMENT, message);
}

function validateScheduleSearchTime(value: number, field: string): void {
  if (!Number.isFinite(value) || !Number.isFinite(new Date(value).getTime())) {
    invalid(`${field} must be a finite timestamp in the supported date range`);
  }
}

export const defaultScheduleSpecMaxIterations = 100_000;
export const maximumScheduleSpecMaxIterations = 1_000_000;

export interface ScheduleComputeBudget {
  maxIterations: number;
  iterations: number;
}

export class ScheduleComputeLimitError extends RpcError {
  constructor(readonly maxIterations: number) {
    super(status.RESOURCE_EXHAUSTED,
      `schedule specification exceeded the maximum of ${maxIterations} matching-time iterations`);
    this.name = 'ScheduleComputeLimitError';
  }
}

export function createScheduleComputeBudget(
  maxIterations = defaultScheduleSpecMaxIterations,
): ScheduleComputeBudget {
  if (!Number.isSafeInteger(maxIterations) || maxIterations < 1 || maxIterations > maximumScheduleSpecMaxIterations) {
    throw new RangeError(`schedule compute max iterations must be an integer between 1 and ${maximumScheduleSpecMaxIterations}`);
  }
  return { maxIterations, iterations: 0 };
}

function countScheduleComputeIteration(budget: ScheduleComputeBudget): void {
  budget.iterations++;
  if (budget.iterations > budget.maxIterations) throw new ScheduleComputeLimitError(budget.maxIterations);
}

interface TzifHeader {
  version: number;
  standardCount: number;
  universalCount: number;
  leapCount: number;
  transitionCount: number;
  typeCount: number;
  designationCount: number;
  blockStart: number;
  blockLength: number;
}

interface TzifLocalTimeType {
  offsetSeconds: number;
  unspecified: boolean;
}

type PosixTransitionRule =
  | { kind: 'julian'; day: number; timeSeconds: number }
  | { kind: 'day'; day: number; timeSeconds: number }
  | { kind: 'month'; month: number; week: number; weekday: number; timeSeconds: number };

interface PosixTimeZone {
  standardOffsetSeconds: number;
  daylightOffsetSeconds?: number;
  startRule?: PosixTransitionRule;
  endRule?: PosixTransitionRule;
  allYearDaylight: boolean;
}

interface PosixTransition {
  milliseconds: number;
  offsetSeconds: number;
}

interface TzifTimeZone {
  types: TzifLocalTimeType[];
  transitionTimes: number[];
  transitionTypeIndices: number[];
  posix?: PosixTimeZone;
}

interface ScheduleTimeZone {
  name: string;
  tzif?: TzifTimeZone;
}

interface TzifLeapSecond {
  occurrence: bigint;
  correction: number;
}

const maxTimezoneDataBytes = 4 * 1024 * 1024;
const maxTzifCount = 250_000;
const tzifCache = new Map<string, TzifTimeZone>();
const tzifIdentityCache = new WeakMap<Uint8Array, TzifTimeZone>();
const posixTransitionCache = new WeakMap<PosixTimeZone, Map<number, PosixTransition[]>>();

function tzifError(message: string): never {
  throw new Error(message);
}

function utcMilliseconds(year: number, month: number, day: number, hour = 0, minute = 0, second = 0): number {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, second, 0);
  return date.getTime();
}

function readTzifHeader(bytes: Uint8Array, start: number, timeSize: 4 | 8): TzifHeader {
  if (start < 0 || start + 44 > bytes.length) tzifError('truncated header');
  if (bytes[start] !== 0x54 || bytes[start + 1] !== 0x5a || bytes[start + 2] !== 0x69 || bytes[start + 3] !== 0x66) {
    tzifError('invalid magic');
  }
  const versionByte = bytes[start + 4]!;
  const version = versionByte === 0 ? 1 : versionByte - 0x30;
  if (![1, 2, 3, 4].includes(version)) tzifError(`unsupported version ${versionByte}`);
  for (let index = start + 5; index < start + 20; index++) {
    if (bytes[index] !== 0) tzifError('reserved header bytes must be zero');
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const standardCount = view.getUint32(start + 20, false);
  const universalCount = view.getUint32(start + 24, false);
  const leapCount = view.getUint32(start + 28, false);
  const transitionCount = view.getUint32(start + 32, false);
  const typeCount = view.getUint32(start + 36, false);
  const designationCount = view.getUint32(start + 40, false);
  if (typeCount < 1 || typeCount > 256) tzifError('type count must be between 1 and 256');
  if (designationCount < 1) tzifError('designation count must be positive');
  if (standardCount !== 0 && standardCount !== typeCount) tzifError('invalid standard/wall indicator count');
  if (universalCount !== 0 && universalCount !== typeCount) tzifError('invalid UT/local indicator count');
  if ([leapCount, transitionCount, designationCount].some(count => count > maxTzifCount)) tzifError('header count exceeds supported limits');
  const blockLength = transitionCount * timeSize + transitionCount + typeCount * 6 + designationCount + leapCount * (timeSize + 4) + standardCount + universalCount;
  if (!Number.isSafeInteger(blockLength) || start + 44 + blockLength > bytes.length) tzifError('data block extends past the end of the file');
  return { version, standardCount, universalCount, leapCount, transitionCount, typeCount, designationCount, blockStart: start + 44, blockLength };
}

function floorDivide(numerator: bigint, denominator: bigint): bigint {
  // BigInt division truncates toward zero, so adjust negative non-integral quotients.
  const quotient = numerator / denominator;
  const remainder = numerator % denominator;
  return remainder < 0n ? quotient - 1n : quotient;
}

function isUtcMonthStart(unixSeconds: bigint): boolean {
  // Keep Gregorian date checks exact across the full signed TZif timestamp range.
  const secondsPerDay = 86_400n;
  if (unixSeconds % secondsPerDay !== 0n) return false;
  const daysSinceEpoch = unixSeconds / secondsPerDay;
  const shiftedDays = daysSinceEpoch + 719_468n;
  const era = floorDivide(shiftedDays, 146_097n);
  const dayOfEra = shiftedDays - era * 146_097n;
  const yearOfEra = (dayOfEra - dayOfEra / 1_460n + dayOfEra / 36_524n - dayOfEra / 146_096n) / 365n;
  const dayOfYear = dayOfEra - (365n * yearOfEra + yearOfEra / 4n - yearOfEra / 100n);
  const monthPart = (5n * dayOfYear + 2n) / 153n;
  const dayOfMonth = dayOfYear - (153n * monthPart + 2n) / 5n + 1n;
  return dayOfMonth === 1n;
}

function readTzifBlock(bytes: Uint8Array, header: TzifHeader, timeSize: 4 | 8): { types: TzifLocalTimeType[]; transitionTimes: bigint[]; transitionTypeIndices: number[] } {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = header.blockStart;
  const transitionTimes: bigint[] = [];
  for (let index = 0; index < header.transitionCount; index++) {
    const seconds = timeSize === 8 ? view.getBigInt64(offset, false) : BigInt(view.getInt32(offset, false));
    if (index && seconds <= transitionTimes[index - 1]!) tzifError('transition times must be strictly increasing');
    transitionTimes.push(seconds);
    offset += timeSize;
  }
  const transitionTypeIndices = Array.from(bytes.subarray(offset, offset + header.transitionCount));
  offset += header.transitionCount;
  if (transitionTypeIndices.some(index => index >= header.typeCount)) tzifError('transition type index is out of range');
  const rawTypes: Array<{ offsetSeconds: number; isDst: number; designationIndex: number }> = [];
  for (let index = 0; index < header.typeCount; index++) {
    const offsetSeconds = view.getInt32(offset, false);
    const isDst = bytes[offset + 4]!;
    const designationIndex = bytes[offset + 5]!;
    if (offsetSeconds === -0x80000000) tzifError('UTC offset is out of range');
    if (isDst !== 0 && isDst !== 1) tzifError('DST indicator must be 0 or 1');
    rawTypes.push({ offsetSeconds, isDst, designationIndex });
    offset += 6;
  }
  const designationStart = offset;
  const designationEnd = designationStart + header.designationCount;
  const types: TzifLocalTimeType[] = rawTypes.map(type => {
    if (type.designationIndex >= header.designationCount) tzifError('designation index is out of range');
    let hasTerminator = false;
    for (let index = designationStart + type.designationIndex; index < designationEnd; index++) {
      if (bytes[index] === 0) {
        hasTerminator = true;
        break;
      }
    }
    if (!hasTerminator) tzifError('designation is not NUL terminated');
    let end = designationStart + type.designationIndex;
    while (end < designationEnd && bytes[end] !== 0) end++;
    const designation = Buffer.from(bytes.subarray(designationStart + type.designationIndex, end)).toString('ascii');
    return { offsetSeconds: type.offsetSeconds, unspecified: designation === '-00' };
  });
  offset = designationEnd;
  const leaps: TzifLeapSecond[] = [];
  for (let index = 0; index < header.leapCount; index++) {
    const occurrence = timeSize === 8 ? view.getBigInt64(offset, false) : BigInt(view.getInt32(offset, false));
    const correction = view.getInt32(offset + timeSize, false);
    if (index === 0 && occurrence < 0n) tzifError('the first leap-second occurrence must be non-negative');
    if (index === 0 && header.version !== 4 && correction !== 1 && correction !== -1) {
      tzifError('the first leap-second correction must be 1 or -1 outside version 4');
    }
    if (index && occurrence <= leaps[index - 1]!.occurrence) tzifError('leap-second occurrences must be strictly increasing');
    const previousCorrection = index === 0
      ? header.version === 4 ? correction - (correction > 0 ? 1 : -1) : 0
      : leaps[index - 1]!.correction;
    const isVersionFourExpiration = header.version === 4 && index > 0 && index === header.leapCount - 1 && correction === previousCorrection;
    if (index) {
      const change = correction - previousCorrection;
      if (change !== 1 && change !== -1 && !isVersionFourExpiration) tzifError('invalid leap-second correction sequence');
    }
    if (!isVersionFourExpiration && !isUtcMonthStart(occurrence - BigInt(previousCorrection))) {
      tzifError('leap-second occurrence must fall at the end of a UTC month');
    }
    leaps.push({ occurrence, correction });
    offset += timeSize + 4;
  }
  for (let index = 0; index < header.standardCount; index++) {
    if (bytes[offset + index] !== 0 && bytes[offset + index] !== 1) tzifError('standard/wall indicators must be 0 or 1');
  }
  offset += header.standardCount;
  for (let index = 0; index < header.universalCount; index++) {
    const indicator = bytes[offset + index];
    if (indicator !== 0 && indicator !== 1) tzifError('UT/local indicators must be 0 or 1');
    if (indicator === 1 && (!header.standardCount || bytes[offset - header.standardCount + index] !== 1)) {
      tzifError('UT indicators require standard-time indicators');
    }
  }
  offset += header.universalCount;
  if (offset !== header.blockStart + header.blockLength) tzifError('invalid data block length');
  const correctionAt = (seconds: bigint): number => {
    if (leaps.length === 0) return 0;
    let low = 0;
    let high = leaps.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (leaps[middle]!.occurrence <= seconds) low = middle + 1;
      else high = middle;
    }
    if (low === 0) {
      const firstCorrection = leaps[0]!.correction;
      if (firstCorrection !== 1 && firstCorrection !== -1) tzifError('leap table does not define the initial correction');
      return 0;
    }
    return leaps[low - 1]!.correction;
  };
  const adjustedTransitions = transitionTimes.map(seconds => seconds - BigInt(correctionAt(seconds)));
  for (let index = 1; index < adjustedTransitions.length; index++) {
    if (adjustedTransitions[index]! < adjustedTransitions[index - 1]!) tzifError('leap correction reordered transition times');
  }
  return { types, transitionTimes: adjustedTransitions, transitionTypeIndices };
}

function parsePosixName(source: string, start: number): { end: number } {
  if (source[start] === '<') {
    const close = source.indexOf('>', start + 1);
    if (close < 0 || close - start - 1 < 3) tzifError('invalid quoted POSIX timezone name');
    for (let index = start + 1; index < close; index++) {
      const code = source.charCodeAt(index);
      if (code < 0x21 || code > 0x7e || source[index] === ',') tzifError('invalid quoted POSIX timezone name');
    }
    return { end: close + 1 };
  }
  const match = /^[A-Za-z]{3,}/.exec(source.slice(start));
  if (!match) tzifError('POSIX timezone names must contain at least three letters or use angle brackets');
  return { end: start + match[0].length };
}

function parsePosixClock(source: string, start: number, maximumHours: number, allowSigned: boolean): { seconds: number; end: number } {
  const match = /^([+-]?)(\d{1,3})(?::(\d{1,2})(?::(\d{1,2}))?)?/.exec(source.slice(start));
  if (!match) tzifError('invalid POSIX timezone offset or transition time');
  const signText = match[1]!;
  if (signText && !allowSigned) tzifError('signed transition times require a version 3 or 4 TZif file');
  const hours = Number(match[2]);
  const minutes = Number(match[3] ?? 0);
  const seconds = Number(match[4] ?? 0);
  if (hours > maximumHours || minutes > 59 || seconds > 59) tzifError('POSIX timezone time is out of range');
  const sign = signText === '-' ? -1 : 1;
  return { seconds: sign * (hours * 3600 + minutes * 60 + seconds), end: start + match[0].length };
}

function parsePosixRule(source: string, start: number, version: number): { rule: PosixTransitionRule; end: number } {
  let rule: PosixTransitionRule;
  let end: number;
  if (source[start] === 'M') {
    const match = /^M(\d{1,2})\.(\d)\.(\d)/.exec(source.slice(start));
    if (!match) tzifError('invalid POSIX month/week/weekday rule');
    const month = Number(match[1]);
    const week = Number(match[2]);
    const weekday = Number(match[3]);
    if (month < 1 || month > 12 || week < 1 || week > 5 || weekday > 6) tzifError('POSIX month/week/weekday rule is out of range');
    end = start + match[0].length;
    rule = { kind: 'month', month, week, weekday, timeSeconds: 2 * 3600 };
  } else {
    const julian = source[start] === 'J';
    const match = new RegExp(`^${julian ? 'J' : ''}(\\d{1,3})`).exec(source.slice(start));
    if (!match) tzifError('invalid POSIX day-of-year rule');
    const day = Number(match[1]);
    if (day > (julian ? 365 : 365) || (julian && day < 1)) tzifError('POSIX day-of-year rule is out of range');
    end = start + match[0].length;
    rule = { kind: julian ? 'julian' : 'day', day, timeSeconds: 2 * 3600 };
  }
  if (source[end] === '/') {
    const parsed = parsePosixClock(source, end + 1, version >= 3 ? 167 : 24, version >= 3);
    rule = { ...rule, timeSeconds: parsed.seconds };
    end = parsed.end;
  }
  return { rule, end };
}

function parsePosixTimeZone(source: string, version: number): PosixTimeZone {
  if (source.startsWith(':')) source = source.slice(1);
  const standardName = parsePosixName(source, 0);
  const standard = parsePosixClock(source, standardName.end, 24, true);
  const standardOffsetSeconds = -standard.seconds;
  if (standard.end === source.length) return { standardOffsetSeconds, allYearDaylight: false };
  const daylightName = parsePosixName(source, standard.end);
  let position = daylightName.end;
  let daylightOffsetSeconds = standardOffsetSeconds + 3600;
  if (source[position] !== ',') {
    const daylight = parsePosixClock(source, position, 24, true);
    daylightOffsetSeconds = -daylight.seconds;
    position = daylight.end;
  }
  if (position === source.length) {
    if (daylightOffsetSeconds < standardOffsetSeconds) {
      return { standardOffsetSeconds, daylightOffsetSeconds, allYearDaylight: true };
    }
    tzifError('daylight-saving footer must include start and end rules');
  }
  if (source[position] !== ',') tzifError('invalid POSIX timezone footer');
  const startRule = parsePosixRule(source, position + 1, version);
  if (source[startRule.end] !== ',') tzifError('POSIX timezone footer must include both transition rules');
  const endRule = parsePosixRule(source, startRule.end + 1, version);
  if (endRule.end !== source.length) tzifError('trailing data in POSIX timezone footer');
  return {
    standardOffsetSeconds,
    daylightOffsetSeconds,
    startRule: startRule.rule,
    endRule: endRule.rule,
    allYearDaylight: false,
  };
}

function safeTzifSeconds(seconds: bigint): number {
  const max = BigInt(Number.MAX_SAFE_INTEGER);
  if (seconds > max) return Number.MAX_SAFE_INTEGER;
  if (seconds < -max) return -Number.MAX_SAFE_INTEGER;
  return Number(seconds);
}

function parseTzif(bytes: Uint8Array): TzifTimeZone {
  const first = readTzifHeader(bytes, 0, 4);
  if (first.version === 1) {
    const block = readTzifBlock(bytes, first, 4);
    if (first.blockStart + first.blockLength !== bytes.length) tzifError('version 1 files must end after the data block');
    return {
      types: block.types,
      transitionTimes: block.transitionTimes.map(safeTzifSeconds),
      transitionTypeIndices: block.transitionTypeIndices,
    };
  }
  const secondHeaderOffset = first.blockStart + first.blockLength;
  const second = readTzifHeader(bytes, secondHeaderOffset, 8);
  if (second.version !== first.version) tzifError('version 2+ headers must use the same version');
  const block = readTzifBlock(bytes, second, 8);
  const footerStart = second.blockStart + second.blockLength;
  if (bytes[footerStart] !== 0x0a || bytes[bytes.length - 1] !== 0x0a || footerStart + 2 > bytes.length) {
    tzifError('version 2+ files must end with a newline-delimited footer');
  }
  const footerBytes = bytes.subarray(footerStart + 1, bytes.length - 1);
  if (footerBytes.some(byte => byte < 0x20 || byte > 0x7e)) tzifError('POSIX timezone footer must be ASCII');
  const footerText = Buffer.from(footerBytes).toString('ascii');
  const posix = footerText ? parsePosixTimeZone(footerText, second.version) : undefined;
  if (posix && block.transitionTimes.length) {
    const lastIndex = block.transitionTimes.length - 1;
    const lastMilliseconds = safeTzifSeconds(block.transitionTimes[lastIndex]!) * 1000;
    const lastType = block.types[block.transitionTypeIndices[lastIndex]!]!;
    if (Number.isFinite(new Date(lastMilliseconds).getTime()) && posixOffsetAt(posix, lastMilliseconds) !== lastType.offsetSeconds) {
      tzifError('POSIX footer is inconsistent with the final transition');
    }
  }
  return {
    types: block.types,
    transitionTimes: block.transitionTimes.map(safeTzifSeconds),
    transitionTypeIndices: block.transitionTypeIndices,
    ...(posix ? { posix } : {}),
  };
}

function tzifTimeZone(bytes: Uint8Array): TzifTimeZone {
  if (bytes.length > maxTimezoneDataBytes) invalid(`schedule.spec.timezoneData exceeds ${maxTimezoneDataBytes} bytes`);
  const byIdentity = tzifIdentityCache.get(bytes);
  if (byIdentity) return byIdentity;
  const key = createHash('sha256').update(bytes).digest('hex');
  let zone = tzifCache.get(key);
  if (!zone) {
    try {
      zone = parseTzif(bytes);
    } catch (error) {
      invalid(`Invalid schedule.spec.timezoneData: ${error instanceof Error ? error.message : 'invalid TZif file'}`);
    }
    tzifCache.set(key, zone);
    if (tzifCache.size > 16) tzifCache.delete(tzifCache.keys().next().value!);
  }
  tzifIdentityCache.set(bytes, zone);
  return zone;
}

function scheduleTimeZone(spec: Pick<ScheduleSpecMessage, 'timezoneName' | 'timezoneData'>): ScheduleTimeZone {
  const name = String(spec.timezoneName || 'UTC');
  if (spec.timezoneData?.length) {
    if (!(spec.timezoneData instanceof Uint8Array)) invalid('schedule.spec.timezoneData must be a byte array');
    return { name, tzif: tzifTimeZone(spec.timezoneData) };
  }
  return { name };
}

function ruleDayOfYear(year: number, rule: PosixTransitionRule): number {
  if (rule.kind === 'julian') {
    return rule.day - 1 + (isLeapYear(year) && rule.day >= 60 ? 1 : 0);
  }
  if (rule.kind === 'day') return rule.day;
  const firstWeekday = new Date(utcMilliseconds(year, rule.month, 1)).getUTCDay();
  let day = 1 + ((rule.weekday - firstWeekday + 7) % 7) + (rule.week - 1) * 7;
  const daysInMonth = new Date(utcMilliseconds(year, rule.month + 1, 0)).getUTCDate();
  if (day > daysInMonth) day -= 7;
  return (utcMilliseconds(year, rule.month, day) - utcMilliseconds(year, 1, 1)) / 86_400_000;
}

function isLeapYear(year: number): boolean {
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
}

function posixTransitionMilliseconds(year: number, rule: PosixTransitionRule, offsetBeforeSeconds: number): number {
  const januaryFirst = utcMilliseconds(year, 1, 1);
  return januaryFirst + ruleDayOfYear(year, rule) * 86_400_000 + rule.timeSeconds * 1000 - offsetBeforeSeconds * 1000;
}

function posixOffsetAt(zone: PosixTimeZone, milliseconds: number): number {
  if (zone.daylightOffsetSeconds === undefined) return zone.standardOffsetSeconds;
  if (zone.allYearDaylight) return zone.daylightOffsetSeconds;
  if (!zone.startRule || !zone.endRule) tzifError('incomplete daylight-saving transition rules');
  const year = new Date(milliseconds).getUTCFullYear();
  let cache = posixTransitionCache.get(zone);
  if (!cache) {
    cache = new Map();
    posixTransitionCache.set(zone, cache);
  }
  let transitions = cache.get(year);
  if (!transitions) {
    transitions = [];
    for (let candidateYear = Math.max(1, year - 2); candidateYear <= year + 2; candidateYear++) {
      transitions.push(
        { milliseconds: posixTransitionMilliseconds(candidateYear, zone.startRule, zone.standardOffsetSeconds), offsetSeconds: zone.daylightOffsetSeconds },
        { milliseconds: posixTransitionMilliseconds(candidateYear, zone.endRule, zone.daylightOffsetSeconds), offsetSeconds: zone.standardOffsetSeconds },
      );
    }
    transitions.sort((left, right) => left.milliseconds - right.milliseconds);
    cache.set(year, transitions);
    if (cache.size > 8) cache.delete(cache.keys().next().value!);
  }
  let latest: PosixTransition | undefined;
  for (const transition of transitions) {
    if (transition.milliseconds > milliseconds) break;
    latest = transition;
  }
  return latest?.offsetSeconds ?? zone.standardOffsetSeconds;
}

function tzifOffsetAt(zone: TzifTimeZone, milliseconds: number): number {
  const seconds = milliseconds / 1000;
  const useFooter = zone.transitionTimes.length === 0 || seconds >= zone.transitionTimes[zone.transitionTimes.length - 1]!;
  if (useFooter && zone.posix) return posixOffsetAt(zone.posix, milliseconds);
  let typeIndex = 0;
  if (zone.transitionTimes.length && seconds >= zone.transitionTimes[0]!) {
    let low = 0;
    let high = zone.transitionTimes.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (zone.transitionTimes[middle]! <= seconds) low = middle + 1;
      else high = middle;
    }
    if (low === zone.transitionTimes.length) invalid('schedule.spec.timezoneData does not define local time after its last transition');
    typeIndex = zone.transitionTypeIndices[low - 1]!;
  }
  const type = zone.types[typeIndex]!;
  if (type.unspecified) invalid('schedule.spec.timezoneData marks this local time as unspecified');
  return type.offsetSeconds;
}

function scheduleDurationParts(
  value: DurationMessage | null | undefined,
  field: string,
): DurationValue & { totalNanos: bigint } {
  const duration = validateNonNegativeProtobufDuration(value, field);
  const seconds = duration?.seconds ?? 0;
  const nanos = duration?.nanos ?? 0;
  return {
    seconds,
    nanos,
    totalNanos: BigInt(seconds) * 1_000_000_000n + BigInt(nanos),
  };
}

function normalizeScheduleInterval(
  intervalValue: DurationMessage | null | undefined,
  phaseValue: DurationMessage | null | undefined,
): ScheduleIntervalValue {
  const interval = scheduleDurationParts(intervalValue, 'Schedule interval');
  const phase = scheduleDurationParts(phaseValue, 'Schedule interval phase');
  if (interval.totalNanos < 1_000_000_000n) invalid('Schedule interval must be at least one second');
  if (phase.totalNanos < 0n) invalid('Schedule interval phase must be non-negative');
  if (phase.totalNanos >= interval.totalNanos) invalid('Schedule interval phase must be less than interval');
  return {
    interval: { seconds: interval.seconds, nanos: interval.nanos },
    phase: { seconds: phase.seconds, nanos: phase.nanos },
  };
}

const durationUnitsNanoseconds: Record<string, bigint> = {
  ns: 1n,
  us: 1_000n,
  'µs': 1_000n,
  'μs': 1_000n,
  ms: 1_000_000n,
  s: 1_000_000_000n,
  m: 60_000_000_000n,
  h: 3_600_000_000_000n,
  d: 86_400_000_000_000n,
};
const maximumDurationMagnitude = 1n << 63n;

function decimalFractionNanoseconds(fraction: string, unitNanoseconds: bigint): bigint {
  let carry = 0n;
  for (let index = fraction.length - 1; index >= 0; index--) {
    const digit = BigInt(fraction.charCodeAt(index) - 0x30);
    carry = (digit * unitNanoseconds + carry) / 10n;
  }
  return carry;
}

export function parseScheduleDurationNanoseconds(value: string): bigint {
  const invalidDuration = (): never => invalid(`Invalid @every duration ${JSON.stringify(value)}`);
  let source = value;
  let negative = false;
  if (source.startsWith('+') || source.startsWith('-')) {
    negative = source[0] === '-';
    source = source.slice(1);
  }
  if (source === '0') return 0n;
  if (source.length === 0) return invalidDuration();

  const segmentPattern = /((?:\d+(?:\.\d*)?|\.\d+))(ns|us|µs|μs|ms|s|m|h|d)/y;
  let offset = 0;
  let magnitude = 0n;
  while (offset < source.length) {
    segmentPattern.lastIndex = offset;
    const match = segmentPattern.exec(source);
    if (!match || match.index !== offset) return invalidDuration();
    const number = match[1]!;
    const unit = match[2]!;
    const unitNanoseconds = durationUnitsNanoseconds[unit]!;
    const decimalIndex = number.indexOf('.');
    const integerDigits = (decimalIndex < 0 ? number : number.slice(0, decimalIndex)).replace(/^0+/, '') || '0';
    if (integerDigits.length > 19) return invalidDuration();
    const integer = BigInt(integerDigits);
    if (integer > maximumDurationMagnitude / unitNanoseconds) return invalidDuration();
    let segment = integer * unitNanoseconds;

    if (decimalIndex >= 0) {
      const fraction = number.slice(decimalIndex + 1);
      segment += decimalFractionNanoseconds(fraction, unitNanoseconds);
    }

    if (segment > maximumDurationMagnitude) return invalidDuration();
    magnitude += segment;
    if (magnitude > maximumDurationMagnitude) return invalidDuration();
    offset = segmentPattern.lastIndex;
  }

  if (!negative && magnitude === maximumDurationMagnitude) return invalidDuration();
  return negative ? -magnitude : magnitude;
}

function durationNanosecondsToProto(value: bigint): DurationValue {
  return {
    seconds: Number(value / 1_000_000_000n),
    nanos: Number(value % 1_000_000_000n),
  };
}

function namedValue(value: string, field: keyof typeof fieldBounds): number {
  const lower = value.toLowerCase();
  if (field === 'month' && lower.length >= 3) {
    const name = Object.keys(monthNames).find(candidate => candidate.startsWith(lower));
    if (name) return monthNames[name]!;
  }
  if (field === 'dayOfWeek' && lower.length >= 2) {
    const name = Object.keys(weekdayNameValues).find(candidate => candidate.startsWith(lower));
    if (name) return weekdayNameValues[name]!;
  }
  if (field === 'dayOfWeek' && value === '7') return 7;
  return decimalInteger(value);
}

function decimalInteger(value: string): number {
  if (!/^[+-]?\d+$/.test(value)) return Number.NaN;
  let parsed: bigint;
  try {
    parsed = BigInt(value);
  } catch {
    return Number.NaN;
  }
  if (parsed < -(1n << 63n) || parsed > (1n << 63n) - 1n) return Number.NaN;
  return Number(parsed);
}

function parseField(
  value: string | null | undefined,
  field: keyof typeof fieldBounds,
  defaultValue: 'all' | 'zero',
): number[] {
  const [min, max] = fieldBounds[field];
  // An unset proto3 string field may arrive as null from callers that build messages in process.
  if (value === undefined || value === null || value.trim() === '') {
    if (field === 'year' && defaultValue === 'all') return [];
    return defaultValue === 'all' ? Array.from({ length: max - min + 1 }, (_, index) => min + index) : [0];
  }
  if (field === 'year' && value.trim() === '*') return [];
  const result = new Set<number>();
  const allowedMax = field === 'dayOfWeek' ? 7 : max;
  for (const item of value.trim().split(',')) {
    if (item.indexOf('/') !== item.lastIndexOf('/')) invalid(`${field} has too many slashes`);
    const [rangePart, stepPart] = item.split('/');
    const parsedStep = stepPart === undefined ? 1 : decimalInteger(stepPart);
    if (!Number.isInteger(parsedStep) || parsedStep < 1) invalid(`Invalid ${field} step ${stepPart}`);
    const step = stepPart === undefined ? 1n : BigInt(stepPart);
    let start: number;
    let end: number;
    if (rangePart === '*') {
      start = min;
      end = allowedMax;
    } else if (rangePart?.includes('-')) {
      const parts = rangePart.split('-');
      if (parts.length !== 2) invalid(`Invalid ${field} range ${rangePart}`);
      start = namedValue(parts[0]!, field);
      end = namedValue(parts[1]!, field);
    } else {
      start = namedValue(rangePart ?? '', field);
      end = stepPart === undefined ? start : allowedMax;
    }
    if (!Number.isInteger(start) || !Number.isInteger(end) || start < min || start > allowedMax || end < min || end > allowedMax || end < start) {
      invalid(`Invalid ${field} range ${rangePart}`);
    }
    // The server stores parsed steps in an int32 range. Sunday is normalized
    // before that conversion, including the special case of a lone seven.
    if (field === 'dayOfWeek' && end === 7) {
      if (BigInt(7 - start) % step === 0n && (step > 1n || start > 1)) {
        result.add(0);
        if (start === 7) continue;
      }
      end = 6;
    }
    const storedStep = Number(BigInt.asIntN(32, step));
    if (storedStep < 0) invalid(`Invalid ${field} step ${stepPart}`);
    for (let current = start; current <= end; current += storedStep || 1) result.add(current);
  }
  if (result.size === 0) invalid(`${field} must match at least one value`);
  return [...result].sort((a, b) => a - b);
}

function structuredField(ranges: RangeMessage[] | null | undefined, field: keyof typeof fieldBounds): number[] {
  if (!ranges?.length) return [];
  const [min, max] = fieldBounds[field];
  const result = new Set<number>();
  for (const range of ranges) {
    if (!range || typeof range !== 'object') invalid(`Invalid structured ${field} range`);
    const start = Number(range.start ?? 0);
    const rawEnd = Number(range.end ?? 0);
    const end = rawEnd < start ? start : rawEnd;
    const step = Number(range.step ?? 1) || 1;
    const allowedMax = max;
    if (!Number.isInteger(start) || !Number.isInteger(rawEnd) || !Number.isInteger(step) ||
      start < min || start > allowedMax || (rawEnd !== 0 && rawEnd < start) || end > allowedMax || step < 1) {
      invalid(`Invalid structured ${field} range`);
    }
    for (let current = start; current <= end; current += step) result.add(current);
  }
  return [...result].sort((a, b) => a - b);
}

function calendarFromSimple(spec: SimpleCalendarInput): Calendar {
  const fields: CalendarFields = {
    second: parseField(spec.second, 'second', 'zero'),
    minute: parseField(spec.minute, 'minute', 'zero'),
    hour: parseField(spec.hour, 'hour', 'zero'),
    dayOfMonth: parseField(spec.dayOfMonth, 'dayOfMonth', 'all'),
    month: parseField(spec.month, 'month', 'all'),
    year: parseField(spec.year, 'year', 'all'),
    dayOfWeek: parseField(spec.dayOfWeek, 'dayOfWeek', 'all'),
  };
  return {
    fields,
    yearSet: new Set(fields.year),
    ...(spec.comment ? { comment: spec.comment } : {}),
  };
}

function calendarFromStructured(spec: StructuredCalendarSpecMessage): Calendar {
  if (!spec || typeof spec !== 'object') invalid('Invalid structured calendar');
  if (Buffer.byteLength(spec.comment ?? '', 'utf8') > maximumCalendarCommentBytes) {
    invalid('invalid calendar spec: comment is too long');
  }
  const fields: CalendarFields = {
    second: structuredField(spec.second, 'second'),
    minute: structuredField(spec.minute, 'minute'),
    hour: structuredField(spec.hour, 'hour'),
    dayOfMonth: structuredField(spec.dayOfMonth, 'dayOfMonth'),
    month: structuredField(spec.month, 'month'),
    year: structuredField(spec.year, 'year'),
    dayOfWeek: structuredField(spec.dayOfWeek, 'dayOfWeek'),
  };
  return {
    fields,
    yearSet: new Set(fields.year),
    ...(spec.comment ? { comment: spec.comment } : {}),
  };
}

// Keep stored exclusion ranges compact and bound the work needed to match them.
function cleanExclusionCalendar(spec: StructuredCalendarSpecMessage): StructuredCalendarValue {
  const ranges = (values: RangeMessage[] | null | undefined): ScheduleRangeValue[] => (values ?? []).map(range => {
    const start = Number(range?.start ?? 0);
    const end = Number(range?.end ?? 0);
    const step = Number(range?.step ?? 0);
    if ([start, end, step].some(value => !Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff)) {
      invalid('Invalid structured exclusion range');
    }
    return { start, end: Math.max(start, end), step: step === 0 ? 1 : step };
  });
  return {
    second: ranges(spec.second), minute: ranges(spec.minute), hour: ranges(spec.hour),
    dayOfMonth: ranges(spec.dayOfMonth), month: ranges(spec.month), year: ranges(spec.year),
    dayOfWeek: ranges(spec.dayOfWeek), comment: spec.comment ?? '',
  };
}

function exclusionCalendarFromStructured(spec: StructuredCalendarSpecMessage): ExclusionCalendar {
  const cleaned = cleanExclusionCalendar(spec);
  const values = (ranges: ScheduleRangeValue[]): number[] => {
    const result = new Set<number>();
    for (const range of ranges) {
      const end = Math.min(range.end, 63);
      const step = Math.max(range.step, 1);
      for (let value = Math.max(range.start, 0); value <= end; value += step) result.add(value);
    }
    return [...result];
  };
  return {
    fields: {
      second: values(cleaned.second), minute: values(cleaned.minute), hour: values(cleaned.hour),
      dayOfMonth: values(cleaned.dayOfMonth), month: values(cleaned.month), dayOfWeek: values(cleaned.dayOfWeek),
    },
    matchesYear: year => cleaned.year.length === 0 || cleaned.year.some(range =>
      year >= range.start && year <= range.end && (year - range.start) % Math.max(range.step, 1) === 0),
  };
}

function toStructured(calendar: Calendar): StructuredCalendarValue {
  const toRanges = (values: number[]): ScheduleRangeValue[] => {
    const ranges: ScheduleRangeValue[] = [];
    for (let index = 0; index < values.length;) {
      const start = values[index]!;
      if (index === values.length - 1) {
        ranges.push({ start, end: start, step: 1 });
        break;
      }
      const step = values[index + 1]! - start;
      let endIndex = index + 1;
      while (endIndex + 1 < values.length && values[endIndex + 1]! - values[endIndex]! === step) endIndex++;
      ranges.push({ start, end: values[endIndex]!, step });
      index = endIndex + 1;
    }
    return ranges;
  };
  return {
    second: toRanges(calendar.fields.second), minute: toRanges(calendar.fields.minute), hour: toRanges(calendar.fields.hour),
    dayOfMonth: toRanges(calendar.fields.dayOfMonth), month: toRanges(calendar.fields.month), year: toRanges(calendar.fields.year),
    dayOfWeek: toRanges(calendar.fields.dayOfWeek), comment: calendar.comment ?? '',
  };
}

function parseCron(
  expression: string,
  timezoneName: string,
  timezoneExplicit: boolean,
  intervals: ScheduleIntervalValue[],
): { calendar?: Calendar; timezoneName: string; timezoneExplicit: boolean; timezoneDirective?: string } {
  let source = expression.trim();
  const scheduleTimezoneName = timezoneName;
  const scheduleTimezoneExplicit = timezoneExplicit;
  let timezoneDirective: string | undefined;
  if (source.startsWith('TZ=') || source.startsWith('CRON_TZ=')) {
    const separator = source.indexOf(' ');
    if (separator < 0) invalid('CronString has time zone but missing fields');
    const timezone = source.slice(0, separator);
    timezoneDirective = timezone.slice(timezone.indexOf('=') + 1) || undefined;
    if (timezoneDirective !== undefined) {
      timezoneName = timezoneDirective;
      timezoneExplicit = true;
    }
    source = source.slice(separator + 1);
  }
  const commentIndex = source.indexOf('#');
  const comment = commentIndex >= 0 ? source.slice(commentIndex + 1).trim() : '';
  if (commentIndex >= 0) source = source.slice(0, commentIndex).trim();
  if (source.startsWith('@every')) {
    const separator = source.indexOf(' ');
    if (separator < 0) invalid(`Invalid @every expression ${expression}`);
    const intervalAndPhase = source.slice(separator + 1);
    const phaseSeparator = intervalAndPhase.indexOf('/');
    const interval = phaseSeparator < 0 ? intervalAndPhase : intervalAndPhase.slice(0, phaseSeparator);
    const phase = phaseSeparator < 0 ? undefined : intervalAndPhase.slice(phaseSeparator + 1);
    intervals.push(normalizeScheduleInterval(
      durationNanosecondsToProto(parseScheduleDurationNanoseconds(interval)),
      durationNanosecondsToProto(!phase ? 0n : parseScheduleDurationNanoseconds(phase)),
    ));
    return {
      timezoneName: scheduleTimezoneName,
      timezoneExplicit: scheduleTimezoneExplicit,
    };
  }
  if (timezoneDirective !== undefined && scheduleTimezoneExplicit && scheduleTimezoneName !== timezoneDirective) {
    invalid('CRON_TZ and timezoneName must agree');
  }
  const shorthand: Record<string, string> = {
    '@yearly': '0 0 0 1 1 * *', '@annually': '0 0 0 1 1 * *', '@monthly': '0 0 0 1 * * *',
    '@weekly': '0 0 0 * * 0 *', '@daily': '0 0 0 * * * *', '@midnight': '0 0 0 * * * *', '@hourly': '0 0 * * * * *',
  };
  source = shorthand[source] ?? source;
  const fields: string[] = [];
  const fieldPattern = /\S+/g;
  let fieldMatch: RegExpExecArray | null;
  while ((fieldMatch = fieldPattern.exec(source)) !== null) {
    if (fields.length === 7) invalid('CronString does not have 5-7 fields');
    fields.push(fieldMatch[0]);
  }
  if (fields.length === 5) {
    fields.splice(0, 0, '0');
    fields.push('*');
  }
  else if (fields.length === 6) fields.splice(0, 0, '0');
  else if (fields.length !== 7) invalid('CronString does not have 5-7 fields');
  const [second, minute, hour, dayOfMonth, month, dayOfWeek, year] = fields;
  return {
    timezoneName, timezoneExplicit,
    ...(timezoneDirective === undefined ? {} : { timezoneDirective }),
    calendar: calendarFromSimple({ second, minute, hour, dayOfMonth, month, dayOfWeek, year, comment }),
  };
}

export function normalizeScheduleSpec(input: ScheduleSpecMessage | null | undefined): NormalizedScheduleSpec {
  input ??= {};
  if (typeof input !== 'object' || Array.isArray(input)) invalid('schedule.spec must be an object');
  const suppliedTimezoneData = input.timezoneData;
  if (suppliedTimezoneData?.length && !(suppliedTimezoneData instanceof Uint8Array)) {
    invalid('schedule.spec.timezoneData must be a byte array');
  }
  const timezoneData = suppliedTimezoneData?.length ? new Uint8Array(suppliedTimezoneData) : new Uint8Array();
  if (timezoneData.length) tzifTimeZone(timezoneData);
  const intervals = [...(input.interval ?? [])].map(entry =>
    normalizeScheduleInterval(entry.interval, entry.phase));
  let timezoneName = String(input.timezoneName || 'UTC');
  let timezoneExplicit = Boolean(input.timezoneName);
  let cronTimezoneDirective: string | undefined;
  let plainCronStringSeen = false;
  const calendars: Calendar[] = (input.structuredCalendar ?? []).map(spec => calendarFromStructured(spec));
  calendars.push(...(input.calendar ?? []).map(spec => calendarFromSimple(spec)));
  for (const expression of input.cronString ?? []) {
    const parsed = parseCron(String(expression), timezoneName, timezoneExplicit, intervals);
    if (parsed.timezoneDirective === undefined) {
      if (cronTimezoneDirective !== undefined) invalid('CronString entries must all use the same timezone directive');
      plainCronStringSeen = true;
    } else {
      if (plainCronStringSeen ||
        (cronTimezoneDirective !== undefined && cronTimezoneDirective !== parsed.timezoneDirective)) {
        invalid('CronString entries must all use the same timezone directive');
      }
      cronTimezoneDirective = parsed.timezoneDirective;
    }
    if (parsed.timezoneDirective !== undefined && timezoneData.length > 0) {
      invalid('CRON_TZ cannot be combined with schedule timezoneData');
    }
    timezoneName = parsed.timezoneName;
    timezoneExplicit = parsed.timezoneExplicit;
    if (parsed.calendar) calendars.push(parsed.calendar);
  }
  if (calendars.some(calendar => Buffer.byteLength(calendar.comment ?? '', 'utf8') > maximumCalendarCommentBytes)) {
    invalid('invalid calendar spec: comment is too long');
  }
  const exclusions = [
    ...(input.excludeStructuredCalendar ?? []).map(spec => {
      calendarFromStructured(spec);
      return cleanExclusionCalendar(spec);
    }),
    ...(input.excludeCalendar ?? []).map(spec => toStructured(calendarFromSimple(spec))),
  ];
  if (!timezoneData.length) {
    try { new Intl.DateTimeFormat('en-US', { timeZone: timezoneName }).format(0); }
    catch { invalid(`Invalid schedule timezone ${timezoneName}`); }
  }
  validateNonNegativeProtobufDuration(input.jitter, 'Schedule jitter');
  const start = input.startTime ? timestampMilliseconds(input.startTime) : undefined;
  const end = input.endTime ? timestampMilliseconds(input.endTime) : undefined;
  if (start !== undefined && end !== undefined && start > end) invalid('Schedule startTime must not be after endTime');
  return {
    ...input,
    interval: intervals,
    structuredCalendar: calendars.map(toStructured),
    cronString: [],
    calendar: [],
    excludeStructuredCalendar: exclusions,
    excludeCalendar: [],
    // Left empty when unset, so a client can add CRON_TZ to a spec it was described; scheduleTimeZone reads it as UTC.
    timezoneName: timezoneExplicit ? timezoneName : '',
    timezoneData,
  };
}

function timestampMilliseconds(value: TimestampMessage): number {
  const timestamp = validateProtobufTimestamp(value, 'Schedule timestamp');
  if (!timestamp) invalid('Schedule timestamp is required');
  return timestamp.seconds * 1000 + timestamp.nanos / 1_000_000;
}

function localParts(milliseconds: number, timezone: ScheduleTimeZone): { year: number; month: number; day: number; hour: number; minute: number; second: number; weekday: number } {
  if (timezone.tzif) {
    const date = new Date(milliseconds + tzifOffsetAt(timezone.tzif, milliseconds) * 1000);
    if (!Number.isFinite(date.getTime())) invalid('schedule.spec.timezoneData cannot represent this timestamp');
    return {
      year: date.getUTCFullYear(), month: date.getUTCMonth() + 1, day: date.getUTCDate(),
      hour: date.getUTCHours(), minute: date.getUTCMinutes(), second: date.getUTCSeconds(), weekday: date.getUTCDay(),
    };
  }
  const timezoneName = timezone.name;
  let formatter = formatters.get(timezoneName);
  if (formatter) {
    formatters.delete(timezoneName);
    formatters.set(timezoneName, formatter);
  } else {
    formatter = new Intl.DateTimeFormat('en-US', {
      timeZone: timezoneName, year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric', weekday: 'short', hourCycle: 'h23',
    });
    formatters.set(timezoneName, formatter);
    if (formatters.size > maximumCachedFormatters) formatters.delete(formatters.keys().next().value!);
  }
  const parts = Object.fromEntries(formatter.formatToParts(new Date(milliseconds)).map(part => [part.type, part.value]));
  const day = weekdayNames[String(parts.weekday).slice(0, 3).toLowerCase()];
  return { year: Number(parts.year), month: Number(parts.month), day: Number(parts.day), hour: Number(parts.hour), minute: Number(parts.minute), second: Number(parts.second), weekday: day ?? 0 };
}

const formatters = new Map<string, Intl.DateTimeFormat>();
const maximumCachedFormatters = 128;

function wallTimeMilliseconds(parts: ReturnType<typeof localParts>): number {
  return utcMilliseconds(parts.year, parts.month, parts.day, parts.hour, parts.minute, parts.second);
}

function timezoneOffsetMilliseconds(instant: number, timezone: ScheduleTimeZone): number {
  return wallTimeMilliseconds(localParts(instant, timezone)) - Math.floor(instant / 1000) * 1000;
}

function matchesDate(calendar: Calendar, year: number, month: number, day: number, weekday: number): boolean {
  const fields = calendar.fields;
  return (fields.year.length === 0 || calendar.yearSet.has(year)) && fields.month.includes(month) &&
    fields.dayOfMonth.includes(day) && fields.dayOfWeek.includes(weekday);
}

function resolveLocalTime(year: number, month: number, day: number, hour: number, minute: number, second: number, timezone: ScheduleTimeZone): number[] {
  const localAsUtc = utcMilliseconds(year, month, day, hour, minute, second);
  if (!timezone.tzif && timezone.name === 'UTC') return [localAsUtc];
  const offsets = new Set<number>();
  if (timezone.tzif) {
    for (const type of timezone.tzif.types) offsets.add(type.offsetSeconds * 1000);
    if (timezone.tzif.posix) {
      offsets.add(timezone.tzif.posix.standardOffsetSeconds * 1000);
      if (timezone.tzif.posix.daylightOffsetSeconds !== undefined) offsets.add(timezone.tzif.posix.daylightOffsetSeconds * 1000);
    }
  } else {
    for (const delta of [-36, -12, 0, 12, 36]) {
      const instant = localAsUtc + delta * 3_600_000;
      const parts = localParts(instant, timezone);
      const localEpoch = utcMilliseconds(parts.year, parts.month, parts.day, parts.hour, parts.minute, parts.second);
      offsets.add(localEpoch - Math.floor(instant / 1000) * 1000);
    }
  }
  const candidates = new Set<number>();
  let definedCandidates = 0;
  let undefinedTime: unknown;
  for (const offset of offsets) {
    const instant = localAsUtc - offset;
    let parts: ReturnType<typeof localParts>;
    try {
      parts = localParts(instant, timezone);
      definedCandidates++;
    } catch (error) {
      if (!timezone.tzif) throw error;
      undefinedTime = error;
      continue;
    }
    if (parts.year === year && parts.month === month && parts.day === day && parts.hour === hour && parts.minute === minute && parts.second === second) candidates.add(instant);
  }
  if (definedCandidates === 0 && undefinedTime instanceof Error) throw undefinedTime;
  return [...candidates].sort((a, b) => a - b);
}

function excludedAt(
  milliseconds: number,
  timezone: ScheduleTimeZone,
  excludeCalendars: ExclusionCalendar[],
): boolean {
  if (excludeCalendars.length === 0) return false;
  const parts = localParts(milliseconds, timezone);
  return excludeCalendars.some(calendar => matchesExcludedLocalTime(calendar, parts));
}

function matchesExcludedLocalTime(
  calendar: ExclusionCalendar,
  parts: { year: number; month: number; day: number; weekday: number; hour: number; minute: number; second: number },
): boolean {
  return calendar.matchesYear(parts.year) && calendar.fields.month.includes(parts.month) &&
    calendar.fields.dayOfMonth.includes(parts.day) && calendar.fields.dayOfWeek.includes(parts.weekday) &&
    calendar.fields.hour.includes(parts.hour) && calendar.fields.minute.includes(parts.minute) &&
    calendar.fields.second.includes(parts.second);
}

function nextCalendarTimeFromLocal(
  spec: ScheduleSpecMessage,
  after: number,
  limit: number,
  budget: ScheduleComputeBudget,
  excludeCalendars: ExclusionCalendar[],
  timezone: ScheduleTimeZone,
  afterLocal: ReturnType<typeof localParts>,
  segment?: { offset: number; end: number },
): number[] {
  const endTime = spec.endTime ? timestampMilliseconds(spec.endTime) : undefined;
  if ((endTime !== undefined && after >= endTime) || (segment && after >= segment.end)) return [];
  // The local clock at the end can be earlier than a valid time before a fall-back.
  // Use the greatest possible offset for pruning and check the actual instant below.
  const maximumOffset = segment?.offset ?? (timezone.tzif
    ? Math.max(...timezone.tzif.types.map(type => type.offsetSeconds),
      timezone.tzif.posix?.standardOffsetSeconds ?? -Infinity,
      timezone.tzif.posix?.daylightOffsetSeconds ?? -Infinity) * 1000
    : timezone.name === 'UTC' || endTime === undefined ? 0 : Math.max(
      timezoneOffsetMilliseconds(endTime, timezone),
      timezoneOffsetMilliseconds(Math.max(-62_135_596_800_000, endTime - 48 * 3_600_000), timezone),
    ));
  const localEndBound = endTime === undefined ? undefined : new Date(endTime + maximumOffset);
  const endLocal = localEndBound === undefined ? undefined : {
    year: localEndBound.getUTCFullYear(), month: localEndBound.getUTCMonth() + 1, day: localEndBound.getUTCDate(),
    hour: localEndBound.getUTCHours(), minute: localEndBound.getUTCMinutes(), second: localEndBound.getUTCSeconds(),
  };
  const calendars = (spec.structuredCalendar ?? []).map(calendar => calendarFromStructured(calendar));
  if (calendars.length === 0) return [];
  const found: number[] = [];
  const unique = new Set<number>();
  const earliestYear = afterLocal.year;
  const cycleLimit = Math.min(fieldBounds.year[1], earliestYear + 400);
  const explicitYearLimits = calendars.flatMap(calendar => {
    const years = calendar.fields.year;
    return years.length === 0 ? [] : [years[years.length - 1]!];
  });
  const calendarYearLimit = Math.min(fieldBounds.year[1], Math.max(cycleLimit, ...explicitYearLimits));
  const segmentYear = segment ? new Date(segment.end + segment.offset).getUTCFullYear() : calendarYearLimit;
  const yearLimit = Math.min(calendarYearLimit, endLocal?.year ?? calendarYearLimit, segmentYear);
  for (let year = earliestYear; year <= yearLimit; year++) {
    for (const calendar of calendars) {
      countScheduleComputeIteration(budget);
      const calendarMatches = new Set<number>();
      const fields = calendar.fields;
      if (fields.year.length > 0 && !calendar.yearSet.has(year)) continue;
      calendarDates: for (const month of fields.month) {
        if (year === earliestYear && month < afterLocal.month) continue;
        if (endLocal && year === endLocal.year && month > endLocal.month) continue;
        const daysInMonth = new Date(utcMilliseconds(year, month + 1, 0)).getUTCDate();
        for (let day = 1; day <= daysInMonth; day++) {
          if (year === earliestYear && month === afterLocal.month && day < afterLocal.day) continue;
          if (endLocal && year === endLocal.year && month === endLocal.month && day > endLocal.day) continue;
          const weekday = new Date(utcMilliseconds(year, month, day)).getUTCDay();
          if (!matchesDate(calendar, year, month, day, weekday)) continue;
          for (const hour of fields.hour) {
            if (year === earliestYear && month === afterLocal.month && day === afterLocal.day && hour < afterLocal.hour) continue;
            if (endLocal && year === endLocal.year && month === endLocal.month && day === endLocal.day && hour > endLocal.hour) continue;
            for (const minute of fields.minute) {
              if (year === earliestYear && month === afterLocal.month && day === afterLocal.day && hour === afterLocal.hour && minute < afterLocal.minute) continue;
              if (endLocal && year === endLocal.year && month === endLocal.month && day === endLocal.day &&
                hour === endLocal.hour && minute > endLocal.minute) continue;
              for (const second of fields.second) {
                if (endLocal && year === endLocal.year && month === endLocal.month && day === endLocal.day &&
                  hour === endLocal.hour && minute === endLocal.minute && second > endLocal.second) continue;
                countScheduleComputeIteration(budget);
                const segmentInstant = segment
                  ? utcMilliseconds(year, month, day, hour, minute, second) - segment.offset : undefined;
                if (segment && segmentInstant! >= segment.end) break calendarDates;
                if (excludeCalendars.some(calendar => matchesExcludedLocalTime(calendar, {
                  year, month, day, weekday, hour, minute, second,
                }))) continue;
                const instants = segmentInstant === undefined
                  ? resolveLocalTime(year, month, day, hour, minute, second, timezone) : [segmentInstant];
                for (const instant of instants) {
                  if (instant <= after || (spec.startTime && instant < timestampMilliseconds(spec.startTime)) ||
                    (endTime !== undefined && instant > endTime)) continue;
                  if (calendarMatches.has(instant)) continue;
                  calendarMatches.add(instant);
                  if (!unique.has(instant)) {
                    unique.add(instant);
                    found.push(instant);
                  }
                  if (calendarMatches.size >= limit) break;
                }
                if (calendarMatches.size >= limit) break;
              }
              if (calendarMatches.size >= limit) break;
            }
            if (calendarMatches.size >= limit) break;
          }
          if (calendarMatches.size >= limit) break calendarDates;
        }
      }
    }
    if (found.length) break;
  }
  return found.sort((a, b) => a - b).slice(0, limit);
}

function nextTzifTransition(zone: TzifTimeZone, after: number, before: number): number | undefined {
  let low = 0;
  let high = zone.transitionTimes.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (zone.transitionTimes[middle]! * 1000 <= after) low = middle + 1;
    else high = middle;
  }
  const explicit = zone.transitionTimes[low];
  let next = explicit === undefined ? Infinity : explicit * 1000;
  const posix = zone.posix;
  if (posix?.startRule && posix.endRule && posix.daylightOffsetSeconds !== undefined && !posix.allYearDaylight) {
    const lastExplicit = (zone.transitionTimes.at(-1) ?? -Infinity) * 1000;
    const year = new Date(after).getUTCFullYear();
    for (let candidateYear = year - 2; candidateYear <= year + 2; candidateYear++) {
      for (const candidate of [
        posixTransitionMilliseconds(candidateYear, posix.startRule, posix.standardOffsetSeconds),
        posixTransitionMilliseconds(candidateYear, posix.endRule, posix.daylightOffsetSeconds),
      ]) {
        if (candidate > after && candidate > lastExplicit && candidate < next) next = candidate;
      }
    }
  }
  return next < before ? next : undefined;
}

function nextCalendarTime(
  spec: ScheduleSpecMessage,
  after: number,
  budget: ScheduleComputeBudget,
  excludeCalendars: ExclusionCalendar[],
): number[] {
  if (!spec.structuredCalendar?.length) return [];
  const timezone = scheduleTimeZone(spec);
  const afterLocal = localParts(after, timezone);
  const normal = (): number[] => nextCalendarTimeFromLocal(spec, after, 1, budget, excludeCalendars, timezone, afterLocal);
  if (!timezone.tzif && timezone.name === 'UTC') return normal();

  const probe = Math.floor(after / 1000) * 1000 + 48 * 3_600_000;
  if (timezone.tzif) {
    const zone = timezone.tzif;
    let position = after;
    let cursor = after;
    let positionLocal = afterLocal;
    while (cursor < probe) {
      const transition = nextTzifTransition(zone, cursor, probe);
      if (transition === undefined) break;
      const offset = tzifOffsetAt(zone, cursor) * 1000;
      const result = nextCalendarTimeFromLocal(spec, position, 1, budget, excludeCalendars, timezone,
        positionLocal, { offset, end: transition });
      if (result.length) return result;
      if (spec.endTime && transition > timestampMilliseconds(spec.endTime)) return [];
      countScheduleComputeIteration(budget);
      position = transition - 1;
      positionLocal = localParts(transition, timezone);
      cursor = transition;
    }
    return nextCalendarTimeFromLocal(spec, position, 1, budget, excludeCalendars, timezone, positionLocal);
  }

  // Split a fall-back into chronological segments so both copies of a wall time
  // are considered in UTC order.
  const offsetAt = (instant: number): number => timezoneOffsetMilliseconds(instant, timezone);
  const currentOffset = wallTimeMilliseconds(afterLocal) - Math.floor(after / 1000) * 1000;
  const futureOffset = offsetAt(probe);
  if (futureOffset >= currentOffset) return normal();
  let low = Math.floor(after / 1000);
  let high = probe / 1000;
  while (high - low > 1) {
    const middle = Math.floor((low + high) / 2);
    if (offsetAt(middle * 1000) === currentOffset) low = middle;
    else high = middle;
  }
  const transition = high * 1000;
  const first = nextCalendarTimeFromLocal(spec, after, 1, budget, excludeCalendars, timezone, afterLocal,
    { offset: currentOffset, end: transition });
  if (first.length) return first;
  const second = nextCalendarTimeFromLocal(spec, after, 1, budget, excludeCalendars, timezone,
    localParts(transition, timezone), { offset: futureOffset, end: probe });
  return second.length ? second : normal();
}

interface ScheduleInterval {
  intervalSeconds: bigint;
  phaseSeconds: bigint;
}

function scheduleInterval(entry: IntervalSpecMessage): ScheduleInterval {
  const intervalNanoseconds = scheduleDurationParts(entry.interval, 'Schedule interval').totalNanos;
  const phaseNanoseconds = scheduleDurationParts(entry.phase, 'Schedule interval phase').totalNanos;
  if (intervalNanoseconds < 1_000_000_000n) invalid('Schedule interval must be at least one second');
  if (phaseNanoseconds < 0n) invalid('Schedule interval phase must be non-negative');
  const intervalSeconds = intervalNanoseconds / 1_000_000_000n;
  const phaseSeconds = phaseNanoseconds / 1_000_000_000n;
  return { intervalSeconds: intervalSeconds > 0n ? intervalSeconds : 1n, phaseSeconds };
}

function nextIntervalTime(interval: ScheduleInterval, after: number): bigint {
  const afterSeconds = BigInt(Math.floor(after / 1000));
  const deltaSeconds = afterSeconds - interval.phaseSeconds;
  // The server uses signed integer division, which truncates toward zero.
  const steps = deltaSeconds / interval.intervalSeconds + 1n;
  return steps * interval.intervalSeconds + interval.phaseSeconds;
}

/**
 * Skip a prefix of expired occurrences for a single, uninterrupted interval.
 * The jitter bound makes every skipped occurrence older than the cutoff even
 * when its actual action time is delayed. Other specs use the normal iterator.
 */
export function skipExpiredIntervalPrefix(
  spec: ScheduleSpecMessage,
  first: number,
  cutoff: number,
): { count: number; next: number | undefined } | undefined {
  if (spec.interval?.length !== 1 || spec.structuredCalendar?.length ||
      spec.excludeStructuredCalendar?.length) return undefined;
  const interval = Number(scheduleInterval(spec.interval[0]!).intervalSeconds) * 1000;
  if (!Number.isSafeInteger(interval) || interval <= 0 ||
      nextScheduleTime(spec, first - 1) !== first) return undefined;
  const jitter = Math.trunc(Number(spec.jitter?.seconds ?? 0) * 1000 +
    Number(spec.jitter?.nanos ?? 0) / 1_000_000);
  if (!Number.isFinite(jitter)) return undefined;
  const maxJitter = Math.min(Math.max(0, jitter), interval, 0xffff_ffff);
  const lastExpired = Math.min(
    cutoff - 1 - maxJitter,
    spec.endTime ? timestampMilliseconds(spec.endTime) : Infinity,
  );
  const count = Math.max(0, Math.floor((lastExpired - first) / interval) + 1);
  if (!Number.isSafeInteger(count) || count === 0) return undefined;
  const last = first + (count - 1) * interval;
  return { count, next: nextScheduleTime(spec, last) };
}

export function nextScheduleTime(
  spec: ScheduleSpecMessage | null | undefined,
  after: number,
  budget = createScheduleComputeBudget(),
): number | undefined {
  // A decoded Schedule without a spec has `spec: null`; report it instead of failing with a TypeError.
  if (!spec) invalid('schedule.spec is required');
  validateScheduleSearchTime(after, 'Schedule time');
  const timezone = scheduleTimeZone(spec);
  const excludeCalendars = (spec.excludeStructuredCalendar ?? []).map(exclusionCalendarFromStructured);
  // The server treats an unset start time as the Unix epoch.
  // Schedule matching has second resolution, including its start boundary.
  const startTime = spec.startTime ? Math.floor(timestampMilliseconds(spec.startTime) / 1000) * 1000 : 0;
  const endTime = spec.endTime ? timestampMilliseconds(spec.endTime) : undefined;
  const cursor = Math.max(after, startTime - 1);
  if (endTime !== undefined && cursor >= endTime) return undefined;
  const intervals = (spec.interval ?? []).map(scheduleInterval);
  // With several calendars, compare their nominal times before applying exclusions.
  // One calendar may be entirely excluded while another has a valid earlier match.
  const calendarExclusions = (spec.structuredCalendar?.length ?? 0) > 1 ? [] : excludeCalendars;
  let position = cursor;
  while (true) {
    let nextInterval: number | undefined;
    for (const interval of intervals) {
      countScheduleComputeIteration(budget);
      const candidate = Number(nextIntervalTime(interval, position)) * 1000;
      if (candidate < startTime || candidate >= maximumScheduleTimeExclusive ||
        (endTime !== undefined && candidate > endTime)) continue;
      if (nextInterval === undefined || candidate < nextInterval) nextInterval = candidate;
    }

    // A calendar only needs to be searched through the next interval occurrence.
    const calendarEnd = nextInterval !== undefined && (endTime === undefined || nextInterval < endTime)
      ? { seconds: nextInterval / 1000 } : spec.endTime ?? null;
    const calendarTime = nextCalendarTime({ ...spec, startTime: null, endTime: calendarEnd },
      position, budget, calendarExclusions)[0];
    if (calendarTime !== undefined) {
      if (calendarTime >= maximumScheduleTimeExclusive) return undefined;
      if (!excludedAt(calendarTime, timezone, excludeCalendars)) return calendarTime;
      position = calendarTime;
      continue;
    }
    if (nextInterval === undefined) return undefined;
    if (!excludedAt(nextInterval, timezone, excludeCalendars)) return nextInterval;
    position = nextInterval;
  }
}

export function matchingScheduleTimes(
  spec: ScheduleSpecMessage | null | undefined,
  start: number,
  end: number,
  limit = 10_000,
  budget = createScheduleComputeBudget(),
): number[] {
  validateScheduleSearchTime(start, 'startTime');
  validateScheduleSearchTime(end, 'endTime');
  if (end < start) invalid('endTime must not be before startTime');
  const result: number[] = [];
  let cursor = start - 1;
  while (result.length < limit) {
    const next = nextScheduleTime(spec, cursor, budget);
    if (next === undefined || next > end) break;
    result.push(next);
    cursor = next;
  }
  return result;
}

function nextRawScheduleTime(spec: ScheduleSpecMessage, after: number): number | undefined {
  const calendarTimes = nextCalendarTime({ ...spec, startTime: null, endTime: null }, after, createScheduleComputeBudget(), []);
  let next = calendarTimes[0];
  for (const entry of spec.interval ?? []) {
    const candidate = Number(nextIntervalTime(scheduleInterval(entry), after)) * 1000;
    if (Number.isFinite(candidate) && (next === undefined || candidate < next)) next = candidate;
  }
  return next;
}

export function jitteredScheduleTime(
  spec: ScheduleSpecMessage | null | undefined,
  scheduledTime: number,
  nextScheduledTime?: number,
  seed = '',
): number {
  const seconds = Number(spec?.jitter?.seconds ?? 0);
  const nanos = Number(spec?.jitter?.nanos ?? 0);
  if (!Number.isFinite(seconds) || !Number.isFinite(nanos)) return scheduledTime;
  const jitterMilliseconds = Math.trunc(seconds * 1000 + nanos / 1_000_000);
  if (jitterMilliseconds <= 0) return scheduledTime;

  // The next nominal time bounds jitter even when that time is excluded or
  // falls beyond the schedule's end.
  const following = spec && (spec.excludeStructuredCalendar?.length || spec.endTime || nextScheduledTime === undefined)
    ? nextRawScheduleTime(spec, scheduledTime)
    : nextScheduledTime;

  const maxJitterMilliseconds = Math.min(
    0xffff_ffff,
    jitterMilliseconds,
    following === undefined ? jitterMilliseconds : Math.max(0, following - scheduledTime),
  );
  if (maxJitterMilliseconds <= 0) return scheduledTime;

  const unixSeconds = Math.floor(scheduledTime / 1000);
  const nanoseconds = Math.trunc((scheduledTime - unixSeconds * 1000) * 1_000_000);
  const timeBytes = Buffer.allocUnsafe(15);
  timeBytes[0] = 1;
  timeBytes.writeBigInt64BE(BigInt(unixSeconds) + 62_135_596_800n, 1);
  timeBytes.writeUInt32BE(nanoseconds, 9);
  timeBytes.writeInt16BE(-1, 13);
  const hashInput = Buffer.concat([timeBytes, Buffer.from(seed)]);
  // The FarmHash implementation accepts byte buffers at runtime, though its public type is string-only.
  const fingerprint = (farmHashFingerprint32 as unknown as (bytes: Uint8Array) => number)(hashInput);
  const jitter = Number((BigInt(fingerprint) * BigInt(maxJitterMilliseconds)) >> 32n);
  return scheduledTime + jitter;
}
