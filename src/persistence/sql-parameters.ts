/**
 * Protobuf int64 fields decode to `Long` objects. Database drivers serialize unknown objects as
 * JSON (pg) or as `key = value` lists (mysql2), so a `Long` that reaches a query parameter turns a
 * bigint column write into a type error or a silently wrong value. Every driver entry point
 * normalizes parameters through this function so int64 values bind as exact decimal strings.
 */
export function normalizeSqlParameter(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (isLongLike(value)) return value.toString();
  return value;
}

export function normalizeSqlParameters<T>(values: T): T {
  return (Array.isArray(values) ? values.map(normalizeSqlParameter) : values) as T;
}

interface LongLike {
  low: number;
  high: number;
  unsigned: boolean;
  toString(): string;
}

function isLongLike(value: object): value is LongLike {
  const candidate = value as Partial<LongLike>;
  return typeof candidate.low === 'number' && typeof candidate.high === 'number' &&
    typeof candidate.unsigned === 'boolean' && typeof candidate.toString === 'function' &&
    !(value instanceof Uint8Array);
}
