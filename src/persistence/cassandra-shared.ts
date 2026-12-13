/**
 * Validation helpers shared by the Cassandra stores. Each store keeps its own thin wrapper so its
 * error messages stay unchanged; the parsing rules live here once.
 */
import { types } from 'cassandra-driver';

/** Largest value of a Cassandra `int`, the column type of every History shard ID. */
export const CASSANDRA_MAX_INT = 2_147_483_647;

/** Parses a UUID string, throwing `TypeError(message)` when it is not one. */
export function parseCassandraUuid(value: string, message: string, options: { cause?: boolean } = {}): types.Uuid {
  try {
    return types.Uuid.fromString(value);
  } catch (error) {
    throw new TypeError(message, options.cause ? { cause: error } : undefined);
  }
}

/** Normalizes a UUID read from Cassandra (a `types.Uuid` or a string) to its canonical text. */
export function cassandraUuidText(value: unknown, message: string): string {
  if (typeof value === 'string') return parseCassandraUuid(value, message).toString();
  if (value && typeof value === 'object' && 'toString' in value) return parseCassandraUuid(String(value), message).toString();
  throw new TypeError(message);
}

/** Copies a blob column value, throwing `TypeError(message)` when it is not binary. */
export function copyCassandraBlob(value: unknown, message: string): Uint8Array {
  if (!(value instanceof Uint8Array)) throw new TypeError(message);
  return Uint8Array.from(value);
}

/**
 * Converts a numeric column value (bigint, number or numeric string) to a safe JavaScript integer.
 * When `missingMessage` is given, null and undefined are rejected with a TypeError first.
 */
export function requireSafeInteger(value: unknown, rangeMessage: string, missingMessage?: string): number {
  if (missingMessage !== undefined && (value === null || value === undefined)) throw new TypeError(missingMessage);
  const number = Number(value);
  if (!Number.isSafeInteger(number)) throw new RangeError(rangeMessage);
  return number;
}

/** Validates a History shard ID: a positive safe integer that fits a Cassandra `int`. */
export function requireCassandraShardId(value: number, message: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > CASSANDRA_MAX_INT) throw new RangeError(message);
  return value;
}
