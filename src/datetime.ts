/** Parse an RFC3339 timestamp into epoch milliseconds without discarding sub-millisecond digits. */
const rfc3339DateTimePattern = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})$/;

export function parseRfc3339DateString(value: string): number | undefined {
  const match = value.match(rfc3339DateTimePattern);
  if (!match) return undefined;
  const [, yearText, monthText, dayText, hourText, minuteText, secondText, fraction, zone] = match;
  const year = Number(yearText);
  const month = Number(monthText);
  const day = Number(dayText);
  const hour = Number(hourText);
  const minute = Number(minuteText);
  const second = Number(secondText);
  if (!zone) return undefined;
  if (month < 1 || month > 12 || hour > 23 || minute > 59 || second > 59) return undefined;
  const leapYear = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const daysInMonth = [31, leapYear ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  if (day < 1 || day > daysInMonth[month - 1]!) return undefined;
  if (zone !== 'Z') {
    const offsetHour = Number(zone.slice(1, 3));
    const offsetMinute = Number(zone.slice(4, 6));
    if (offsetHour > 23 || offsetMinute > 59) return undefined;
  }
  const milliseconds = Date.parse(value);
  if (!Number.isFinite(milliseconds)) return undefined;
  if (!fraction) return milliseconds;
  const preciseFraction = Number(`0.${fraction}`) * 1_000;
  const parsedFraction = Number(fraction.slice(0, 3).padEnd(3, '0'));
  return milliseconds + preciseFraction - parsedFraction;
}

/** Preserve RFC3339Nano precision while retaining existing Date.parse-compatible input formats. */
export function parseDateTimeString(value: string): number {
  const rfc3339Milliseconds = parseRfc3339DateString(value);
  if (rfc3339Milliseconds !== undefined) return rfc3339Milliseconds;
  // Keep legacy formats, but don't let Date.parse normalize malformed RFC3339 calendar values.
  return rfc3339DateTimePattern.test(value) ? Number.NaN : Date.parse(value);
}
