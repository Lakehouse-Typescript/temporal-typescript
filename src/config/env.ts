/**
 * Strict environment-variable parsing. Every helper treats an unset or blank variable as "use the fallback"
 * and throws an error that names the variable when a value is present but invalid, so a typo never turns
 * into a silent default, a random port, or a disabled safety check.
 */
export type Environment = Readonly<Record<string, string | undefined>>;

export class EnvironmentConfigError extends Error {
  constructor(readonly variable: string, message: string) {
    super(message);
    this.name = 'EnvironmentConfigError';
  }
}

export interface IntegerRange {
  min?: number;
  max?: number;
}

function configuredValue(name: string, env: Environment): string | undefined {
  const value = env[name];
  if (value === undefined) return undefined;
  const trimmed = value.trim();
  return trimmed === '' ? undefined : trimmed;
}

function describe(value: string): string {
  return JSON.stringify(value.length > 64 ? `${value.slice(0, 64)}...` : value);
}

function checkRange(name: string, value: number, range: IntegerRange, unit = ''): number {
  if (range.min !== undefined && value < range.min) {
    throw new EnvironmentConfigError(name, `${name} must be at least ${range.min}${unit}`);
  }
  if (range.max !== undefined && value > range.max) {
    throw new EnvironmentConfigError(name, `${name} must be at most ${range.max}${unit}`);
  }
  return value;
}

/** Returns the trimmed value, or the fallback when the variable is unset or blank. */
export function envString(name: string, fallback: string, env?: Environment): string;
export function envString(name: string, fallback?: undefined, env?: Environment): string | undefined;
export function envString(name: string, fallback?: string, env: Environment = process.env): string | undefined {
  return configuredValue(name, env) ?? fallback;
}

/** Comma-separated list with blank entries removed. */
export function envList(name: string, env: Environment = process.env): string[] {
  return (configuredValue(name, env) ?? '').split(',').map(item => item.trim()).filter(Boolean);
}

/** Accepts true/false, 1/0, yes/no and on/off (case-insensitive). */
export function envBoolean(name: string, fallback: boolean, env: Environment = process.env): boolean {
  const value = configuredValue(name, env);
  if (value === undefined) return fallback;
  if (/^(true|1|yes|on)$/i.test(value)) return true;
  if (/^(false|0|no|off)$/i.test(value)) return false;
  throw new EnvironmentConfigError(name, `${name} must be true or false, got ${describe(value)}`);
}

/** A base-10 safe integer within the optional inclusive range. */
export function envInteger(
  name: string,
  fallback: number,
  range: IntegerRange = {},
  env: Environment = process.env,
): number {
  const value = configuredValue(name, env);
  if (value === undefined) return fallback;
  if (!/^[+-]?\d+$/.test(value)) {
    throw new EnvironmentConfigError(name, `${name} must be an integer, got ${describe(value)}`);
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) {
    throw new EnvironmentConfigError(name, `${name} must be a safe integer, got ${describe(value)}`);
  }
  return checkRange(name, parsed, range);
}

/** A base-10 decimal number such as `3`, `1.2` or `-0.5`, within the optional inclusive range. */
export function envDecimal(
  name: string,
  fallback: number,
  range: IntegerRange = {},
  env: Environment = process.env,
): number {
  const value = configuredValue(name, env);
  if (value === undefined) return fallback;
  if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(value)) {
    throw new EnvironmentConfigError(name, `${name} must be a decimal number, got ${describe(value)}`);
  }
  return checkRange(name, Number(value), range);
}

/** A TCP port from 1 to 65535; `allowZero` also accepts 0 (an OS-assigned port). */
export function envPort(
  name: string,
  fallback: number,
  options: { allowZero?: boolean } = {},
  env: Environment = process.env,
): number {
  return envInteger(name, fallback, { min: options.allowZero ? 0 : 1, max: 65_535 }, env);
}

const byteUnits: Record<string, number> = {
  '': 1,
  b: 1,
  k: 1024,
  kb: 1024,
  kib: 1024,
  m: 1024 ** 2,
  mb: 1024 ** 2,
  mib: 1024 ** 2,
  g: 1024 ** 3,
  gb: 1024 ** 3,
  gib: 1024 ** 3,
};

/** Parses a byte size such as `1048576`, `512KiB`, `64MiB`, or `1GiB` (K/M/G units are binary). */
export function parseByteSize(value: string): number | undefined {
  const match = /^(\d+)\s*([a-z]*)$/i.exec(value.trim());
  if (!match) return undefined;
  const multiplier = byteUnits[match[2]!.toLowerCase()];
  if (multiplier === undefined) return undefined;
  const bytes = Number(match[1]) * multiplier;
  return Number.isSafeInteger(bytes) ? bytes : undefined;
}

export function envBytes(
  name: string,
  fallback: number,
  range: IntegerRange = {},
  env: Environment = process.env,
): number {
  const value = configuredValue(name, env);
  if (value === undefined) return fallback;
  const parsed = parseByteSize(value);
  if (parsed === undefined) {
    throw new EnvironmentConfigError(name,
      `${name} must be a byte count such as 1048576 or 64MiB, got ${describe(value)}`);
  }
  return checkRange(name, parsed, range, ' bytes');
}

const durationUnits: Record<string, number> = {
  ms: 1,
  s: 1000,
  m: 60_000,
  h: 3_600_000,
};

/** Parses `1500` (milliseconds) or a unit sequence such as `500ms`, `30s`, `5m`, or `1h30m`. */
export function parseDurationMs(value: string): number | undefined {
  const text = value.trim();
  if (/^\d+$/.test(text)) {
    const milliseconds = Number(text);
    return Number.isSafeInteger(milliseconds) ? milliseconds : undefined;
  }
  if (!/^(?:\d+(?:ms|s|m|h))+$/i.test(text)) return undefined;
  let total = 0;
  for (const match of text.matchAll(/(\d+)(ms|s|m|h)/gi)) {
    total += Number(match[1]) * durationUnits[match[2]!.toLowerCase()]!;
  }
  return Number.isSafeInteger(total) ? total : undefined;
}

/** A duration in milliseconds; plain integers are milliseconds. */
export function envDuration(
  name: string,
  fallbackMs: number,
  range: IntegerRange = {},
  env: Environment = process.env,
): number {
  const value = configuredValue(name, env);
  if (value === undefined) return fallbackMs;
  const parsed = parseDurationMs(value);
  if (parsed === undefined) {
    throw new EnvironmentConfigError(name,
      `${name} must be a duration such as 1500, 500ms, 30s, or 5m, got ${describe(value)}`);
  }
  return checkRange(name, parsed, range, ' ms');
}
