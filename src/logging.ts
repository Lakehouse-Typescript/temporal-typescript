/**
 * Process logging.
 *
 * Server code logs through `console.error`, `console.warn`, `console.info` and `console.log`.
 * `installStructuredConsole` turns every such call into one JSON line on stderr (errors and
 * warnings) or stdout, so log pipelines get a severity, a timestamp, the message, and error
 * details without each call site formatting them. Calls that already pass a single JSON object
 * string (such as `reportUnexpectedError`) are passed through with a timestamp added.
 *
 * `withLogContext` attaches fields (the RPC, namespace, workflow ID, run ID, background task) to
 * every record written while a piece of work runs, including from code it awaits, so JSON records
 * can be filtered by workflow without parsing messages. Fields a call passes itself take precedence.
 */
import { AsyncLocalStorage } from 'node:async_hooks';

export type LogFormat = 'json' | 'text';
export type LogSeverity = 'DEBUG' | 'INFO' | 'WARNING' | 'ERROR';

export interface LogRecord {
  time: string;
  severity: LogSeverity;
  message: string;
  [field: string]: unknown;
}

const severityRank: Record<LogSeverity, number> = { DEBUG: 10, INFO: 20, WARNING: 30, ERROR: 40 };

const logContext = new AsyncLocalStorage<Readonly<Record<string, unknown>>>();

/**
 * Runs `work` with `fields` added to every log record written during it, including after awaits and in
 * promise callbacks it registers. Nested contexts add to the enclosing one; undefined, null and empty-string
 * fields are left out.
 */
export function withLogContext<T>(fields: Readonly<Record<string, unknown>>, work: () => T): T {
  const merged: Record<string, unknown> = { ...logContext.getStore() };
  for (const [name, value] of Object.entries(fields)) {
    if (value !== undefined && value !== null && value !== '') merged[name] = value;
  }
  return logContext.run(merged, work);
}

/** The fields of the innermost `withLogContext`, if any. */
export function currentLogContext(): Readonly<Record<string, unknown>> | undefined {
  return logContext.getStore();
}

/** Reads `TEMPORAL_LOG_FORMAT` (`json` or `text`, default `text`). */
export function logFormatFromEnvironment(environment: NodeJS.ProcessEnv = process.env): LogFormat {
  const value = (environment.TEMPORAL_LOG_FORMAT ?? 'text').trim().toLowerCase();
  if (value !== 'json' && value !== 'text') {
    throw new Error(`TEMPORAL_LOG_FORMAT must be "json" or "text", not "${environment.TEMPORAL_LOG_FORMAT}"`);
  }
  return value;
}

/** Reads `TEMPORAL_LOG_LEVEL` (`debug`, `info`, `warning`, or `error`, default `info`). */
export function logLevelFromEnvironment(environment: NodeJS.ProcessEnv = process.env): LogSeverity {
  const value = (environment.TEMPORAL_LOG_LEVEL ?? 'info').trim().toUpperCase();
  const severity = value === 'WARN' ? 'WARNING' : value;
  if (!(severity in severityRank)) {
    throw new Error(`TEMPORAL_LOG_LEVEL must be debug, info, warning, or error, not "${environment.TEMPORAL_LOG_LEVEL}"`);
  }
  return severity as LogSeverity;
}

function errorFields(error: Error): Record<string, unknown> {
  const fields: Record<string, unknown> = { name: error.name, message: error.message };
  if (error.stack) fields.stack = error.stack;
  const code = (error as { code?: unknown }).code;
  if (code !== undefined) fields.code = code;
  if (error.cause instanceof Error) fields.cause = errorFields(error.cause);
  return fields;
}

function describe(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value instanceof Error) return `${value.name}: ${value.message}`;
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    return String(value);
  }
}

/**
 * Builds the record for one console call. The first `Error` argument becomes `error`; plain
 * objects after the message are merged in as fields; everything else joins the message.
 */
export function logRecord(severity: LogSeverity, args: readonly unknown[], now: Date = new Date()): LogRecord {
  if (args.length === 1 && typeof args[0] === 'string' && args[0].startsWith('{')) {
    try {
      const parsed = JSON.parse(args[0]) as unknown;
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        const object = parsed as Record<string, unknown>;
        return {
          ...logContext.getStore(),
          ...object,
          time: now.toISOString(),
          severity: (typeof object.severity === 'string' && object.severity in severityRank
            ? object.severity : severity) as LogSeverity,
          message: typeof object.message === 'string' ? object.message : String(object.event ?? ''),
        };
      }
    } catch {
      // Not JSON: log it as text.
    }
  }
  const messageParts: string[] = [];
  const fields: Record<string, unknown> = {};
  let error: Error | undefined;
  for (const arg of args) {
    if (arg instanceof Error && !error) error = arg;
    else if (arg && typeof arg === 'object' && !Array.isArray(arg) && !(arg instanceof Error) &&
      Object.getPrototypeOf(arg) === Object.prototype && messageParts.length > 0) {
      Object.assign(fields, arg);
    } else {
      messageParts.push(describe(arg));
    }
  }
  const record: LogRecord = {
    ...logContext.getStore(),
    ...fields,
    time: now.toISOString(),
    severity,
    message: messageParts.join(' ') || (error ? error.message : ''),
  };
  if (error) record.error = errorFields(error);
  return record;
}

export interface StructuredConsoleOptions {
  format: LogFormat;
  level: LogSeverity;
  stdout?: (line: string) => void;
  stderr?: (line: string) => void;
}

/**
 * Replaces the global console's error, warn, info, log, and debug methods. With the `text`
 * format only the level filter applies. Returns a function that restores the original methods.
 */
export function installStructuredConsole(options: StructuredConsoleOptions): () => void {
  const original = {
    error: console.error, warn: console.warn, info: console.info, log: console.log, debug: console.debug,
  };
  const stdout = options.stdout ?? (line => process.stdout.write(`${line}\n`));
  const stderr = options.stderr ?? (line => process.stderr.write(`${line}\n`));
  const minimum = severityRank[options.level];
  const method = (severity: LogSeverity, fallback: (...args: unknown[]) => void) => (...args: unknown[]) => {
    if (severityRank[severity] < minimum) return;
    if (options.format === 'text') {
      fallback(...args);
      return;
    }
    const line = JSON.stringify(logRecord(severity, args));
    if (severity === 'ERROR' || severity === 'WARNING') stderr(line);
    else stdout(line);
  };
  console.error = method('ERROR', original.error);
  console.warn = method('WARNING', original.warn);
  console.info = method('INFO', original.info);
  console.log = method('INFO', original.log);
  console.debug = method('DEBUG', original.debug);
  return () => Object.assign(console, original);
}
