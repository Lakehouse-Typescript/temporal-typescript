import { types } from 'cassandra-driver';
import { HistoryShardOwnershipLostError } from '../domain.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';
import {
  assertCassandraNamespaceFailoverFencesStillMatch,
  cassandraNamespaceFailoverGuardsForBatch,
} from './cassandra-namespace-failover-fences.js';

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

const ROW_TYPE_SHARD = 0;
const SHARD_NAMESPACE_ID = types.Uuid.fromString('10000000-1000-f000-f000-000000000000');
const SHARD_WORKFLOW_ID = '20000000-1000-f000-f000-000000000000';
const SHARD_RUN_ID = types.Uuid.fromString('30000000-1000-f000-f000-000000000000');
const SHARD_VISIBILITY_TIMESTAMP = new Date(Date.UTC(2000, 0, 1));
// bigint, not types.Long: the driver is configured with useBigIntAsLong and rejects Long for bigint columns.
const SHARD_TASK_ID = -11n;
const proto3Encoding = 'proto3';

const GET_SHARD = `SELECT shard, shard_encoding, range_id FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?`;

const GET_SHARD_RANGE = `SELECT range_id FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?`;

const CREATE_SHARD = `INSERT INTO executions(
    shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id,
    shard, shard_encoding, range_id
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`;

const UPDATE_SHARD = `UPDATE executions SET shard = ?, shard_encoding = ?, range_id = ?
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ? IF range_id = ?`;

const ASSERT_OWNERSHIP = `UPDATE executions SET range_id = ?
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ? IF range_id = ?`;

export interface CassandraShardRecord {
  shardId: number;
  rangeId: bigint;
  data: Uint8Array;
  encoding: string;
}

export interface CassandraHistoryShardInfo {
  shardId: number;
  rangeId: bigint;
  owner: string;
}

export interface NewCassandraShard {
  rangeId: bigint;
  data: Uint8Array;
  encoding: string;
}

function shardKey(shardId: number): unknown[] {
  if (!Number.isSafeInteger(shardId) || shardId < 1 || shardId > 2_147_483_647) {
    throw new RangeError(`History shard ID ${shardId} must be a positive Cassandra int`);
  }
  return [
    shardId,
    ROW_TYPE_SHARD,
    SHARD_NAMESPACE_ID,
    SHARD_WORKFLOW_ID,
    SHARD_RUN_ID,
    SHARD_VISIBILITY_TIMESTAMP,
    SHARD_TASK_ID,
  ];
}

function readVarint(data: Uint8Array, offset: number, field: string): { value: bigint; nextOffset: number } {
  let value = 0n;
  for (let index = 0; index < 10; index++) {
    const byte = data[offset + index];
    if (byte === undefined) throw new TypeError(`Cassandra History shard ${field} has a truncated protobuf varint`);
    if (index === 9 && (byte & 0xfe) !== 0) {
      throw new TypeError(`Cassandra History shard ${field} has an oversized protobuf varint`);
    }
    value |= BigInt(byte & 0x7f) << BigInt(index * 7);
    if ((byte & 0x80) === 0) return { value, nextOffset: offset + index + 1 };
  }
  throw new TypeError(`Cassandra History shard ${field} has an oversized protobuf varint`);
}

function appendVarint(target: number[], value: bigint): void {
  let remaining = value;
  while (remaining > 0x7fn) {
    target.push(Number((remaining & 0x7fn) | 0x80n));
    remaining >>= 7n;
  }
  target.push(Number(remaining));
}

interface ParsedShardInfo {
  info: CassandraHistoryShardInfo;
  unknownFields: Uint8Array[];
}

function parseShardInfo(data: Uint8Array): ParsedShardInfo {
  if (!(data instanceof Uint8Array)) throw new TypeError('Cassandra History shard data must be protobuf bytes');
  let offset = 0;
  let shardId = 0;
  let rangeId = 0n;
  let owner = '';
  const unknownFields: Uint8Array[] = [];
  while (offset < data.byteLength) {
    const fieldStart = offset;
    const tag = readVarint(data, offset, 'ShardInfo tag');
    offset = tag.nextOffset;
    const fieldNumberValue = tag.value >> 3n;
    if (fieldNumberValue < 1n || fieldNumberValue > 0x1fff_ffffn) {
      throw new TypeError('Cassandra History shard data contains an invalid protobuf field number');
    }
    const fieldNumber = Number(fieldNumberValue);
    const wireType = Number(tag.value & 7n);

    if (fieldNumber === 1 || fieldNumber === 2) {
      if (wireType !== 0) throw new TypeError(`Cassandra History ShardInfo field ${fieldNumber} must use protobuf varint encoding`);
      const value = readVarint(data, offset, `ShardInfo field ${fieldNumber}`);
      offset = value.nextOffset;
      if (fieldNumber === 1) shardId = Number(BigInt.asIntN(32, value.value));
      else rangeId = BigInt.asIntN(64, value.value);
      continue;
    }

    if (fieldNumber === 3) {
      if (wireType !== 2) throw new TypeError('Cassandra History ShardInfo owner must use protobuf length-delimited encoding');
      const length = readVarint(data, offset, 'ShardInfo owner length');
      offset = length.nextOffset;
      if (length.value > BigInt(data.byteLength - offset)) {
        throw new TypeError('Cassandra History ShardInfo owner has a truncated protobuf value');
      }
      const end = offset + Number(length.value);
      try {
        owner = utf8Decoder.decode(data.subarray(offset, end));
      } catch {
        throw new TypeError('Cassandra History ShardInfo owner is not valid UTF-8');
      }
      offset = end;
      continue;
    }

    switch (wireType) {
      case 0:
        offset = readVarint(data, offset, `unknown field ${fieldNumber}`).nextOffset;
        break;
      case 1:
        offset += 8;
        break;
      case 2: {
        const length = readVarint(data, offset, `unknown field ${fieldNumber} length`);
        offset = length.nextOffset;
        if (length.value > BigInt(data.byteLength - offset)) {
          throw new TypeError(`Cassandra History shard field ${fieldNumber} is truncated`);
        }
        offset += Number(length.value);
        break;
      }
      case 5:
        offset += 4;
        break;
      default:
        throw new TypeError(`Cassandra History shard data contains unsupported protobuf wire type ${wireType}`);
    }
    if (offset > data.byteLength) throw new TypeError(`Cassandra History shard field ${fieldNumber} is truncated`);
    unknownFields.push(data.slice(fieldStart, offset));
  }
  return { info: { shardId, rangeId, owner }, unknownFields };
}

function encodeShardInfoFields(info: CassandraHistoryShardInfo): Uint8Array {
  if (!Number.isSafeInteger(info.shardId) || info.shardId < 1 || info.shardId > 2_147_483_647) {
    throw new RangeError('Cassandra History ShardInfo shard ID must be a positive Cassandra int');
  }
  const rangeId = cassandraInt64(info.rangeId, 'ShardInfo range ID');
  if (rangeId < 0n) throw new RangeError('Cassandra History ShardInfo range ID must be non-negative');
  if (typeof info.owner !== 'string') throw new TypeError('Cassandra History ShardInfo owner must be a string');
  const encoded: number[] = [];
  appendVarint(encoded, 1n << 3n);
  appendVarint(encoded, BigInt(info.shardId));
  appendVarint(encoded, 2n << 3n);
  appendVarint(encoded, rangeId);
  const owner = Buffer.from(info.owner, 'utf8');
  appendVarint(encoded, (3n << 3n) | 2n);
  appendVarint(encoded, BigInt(owner.byteLength));
  const bytes = new Uint8Array(encoded.length + owner.length);
  bytes.set(encoded);
  bytes.set(owner, encoded.length);
  return bytes;
}

/** Decodes the stable ShardInfo fields while leaving newer fields available for round-trip preservation. */
export function decodeCassandraHistoryShardInfo(data: Uint8Array): CassandraHistoryShardInfo {
  return parseShardInfo(data).info;
}

/** Replaces ShardInfo's stable identity fields and preserves fields this implementation does not yet model. */
export function encodeCassandraHistoryShardInfo(
  info: CassandraHistoryShardInfo,
  previousData?: Uint8Array,
): Uint8Array {
  const unknownFields = previousData ? parseShardInfo(previousData).unknownFields : [];
  const encoded = encodeShardInfoFields(info);
  if (unknownFields.length === 0) return encoded;
  const length = unknownFields.reduce((sum, field) => sum + field.byteLength, encoded.byteLength);
  const result = new Uint8Array(length);
  result.set(encoded);
  let offset = encoded.byteLength;
  for (const field of unknownFields) {
    result.set(field, offset);
    offset += field.byteLength;
  }
  return result;
}

function validateShardInfo(data: Uint8Array, shardId: number, rangeId: bigint): CassandraHistoryShardInfo {
  const info = decodeCassandraHistoryShardInfo(data);
  if (info.shardId !== shardId || info.rangeId !== rangeId) {
    throw new TypeError(`Cassandra History shard ${shardId} metadata does not match its shard row`);
  }
  return info;
}

export function cassandraShardOwnershipGuard(shardId: number, rangeId: bigint): {
  query: string;
  parameters: unknown[];
} {
  const expectedRange = cassandraInt64(rangeId, 'expected shard range_id');
  return {
    query: ASSERT_OWNERSHIP,
    parameters: [expectedRange, ...shardKey(shardId), expectedRange],
  };
}

/** Applies shard-partition writes only while the caller still owns the shard range. */
export async function commitCassandraHistoryShardBatch(
  connection: CassandraConnection,
  shardId: number,
  expectedRangeId: bigint,
  statements: readonly { query: string; parameters?: readonly unknown[] }[],
): Promise<boolean> {
  const safeShardId = Number(shardKey(shardId)[0]);
  const safeRangeId = cassandraInt64(expectedRangeId, 'expected shard range_id');
  const namespaceFences = await cassandraNamespaceFailoverGuardsForBatch(connection, safeShardId, statements);
  const result = await connection.batch([
    ...statements,
    ...namespaceFences.guards,
    cassandraShardOwnershipGuard(safeShardId, safeRangeId),
  ], connection.conditionalOptions());
  if (result.wasApplied()) return true;

  const current = await connection.execute(GET_SHARD_RANGE, shardKey(safeShardId));
  const currentRangeId = current.rows[0]?.range_id;
  if (currentRangeId === undefined || cassandraInt64(currentRangeId, 'current shard range_id') !== safeRangeId) {
    throw new HistoryShardOwnershipLostError(safeShardId);
  }
  await assertCassandraNamespaceFailoverFencesStillMatch(connection, safeShardId, namespaceFences.tokens);
  return false;
}

function shardRecord(row: Record<string, unknown> | undefined, shardId: number): CassandraShardRecord | undefined {
  if (!row) return undefined;
  const data = row.shard;
  const encoding = row.shard_encoding;
  if (!(data instanceof Uint8Array) || typeof encoding !== 'string') {
    throw new TypeError(`Cassandra History shard ${shardId} has an invalid serialized shard record`);
  }
  if (encoding !== proto3Encoding) {
    throw new TypeError(`Cassandra History shard ${shardId} uses unsupported encoding ${encoding}`);
  }
  const rangeId = cassandraInt64(row.range_id, 'shard range_id');
  validateShardInfo(data, shardId, rangeId);
  return {
    shardId,
    rangeId,
    data: Uint8Array.from(data),
    encoding,
  };
}

/** Reads and conditionally updates shard rows in Temporal's Cassandra executions table. */
export class CassandraHistoryShardStore {
  constructor(private readonly connection: CassandraConnection) {}

  async getShard(shardId: number): Promise<CassandraShardRecord | undefined> {
    const result = await this.connection.execute(GET_SHARD, shardKey(shardId));
    return shardRecord(result.rows[0], shardId);
  }

  async getShardInfo(shardId: number): Promise<CassandraHistoryShardInfo | undefined> {
    const record = await this.getShard(shardId);
    return record ? decodeCassandraHistoryShardInfo(record.data) : undefined;
  }

  async getOrCreateShard(
    shardId: number,
    create: () => NewCassandraShard | Promise<NewCassandraShard>,
  ): Promise<CassandraShardRecord> {
    const existing = await this.getShard(shardId);
    if (existing) return existing;

    const initial = await create();
    const rangeId = cassandraInt64(initial.rangeId, 'initial shard range_id');
    if (initial.encoding !== proto3Encoding) {
      throw new TypeError(`Cassandra History shard ${shardId} must use ${proto3Encoding} encoding`);
    }
    validateShardInfo(initial.data, shardId, rangeId);
    const key = shardKey(shardId);
    const result = await this.connection.execute(CREATE_SHARD, [
      ...key,
      Buffer.from(initial.data),
      initial.encoding,
      rangeId,
    ], this.connection.conditionalOptions());
    if (result.wasApplied()) {
      return { shardId, rangeId, data: Uint8Array.from(initial.data), encoding: initial.encoding };
    }

    const winner = await this.getShard(shardId);
    if (!winner) throw new Error(`Cassandra History shard ${shardId} was created concurrently but is not readable`);
    return winner;
  }

  async updateShard(shardId: number, previousRangeId: bigint, next: NewCassandraShard): Promise<void> {
    const previousRange = cassandraInt64(previousRangeId, 'previous shard range_id');
    const nextRange = cassandraInt64(next.rangeId, 'next shard range_id');
    if (nextRange < previousRange) throw new RangeError('A Cassandra History shard range_id cannot decrease');
    if (next.encoding !== proto3Encoding) {
      throw new TypeError(`Cassandra History shard ${shardId} must use ${proto3Encoding} encoding`);
    }
    validateShardInfo(next.data, shardId, nextRange);

    const result = await this.connection.execute(UPDATE_SHARD, [
      Buffer.from(next.data),
      next.encoding,
      nextRange,
      ...shardKey(shardId),
      previousRange,
    ], this.connection.conditionalOptions());
    if (!result.wasApplied()) throw new HistoryShardOwnershipLostError(shardId);
  }

  async updateShardInfo(
    shardId: number,
    previousRangeId: bigint,
    next: CassandraHistoryShardInfo,
  ): Promise<CassandraShardRecord> {
    const expectedRangeId = cassandraInt64(previousRangeId, 'previous shard range_id');
    const current = await this.getShard(shardId);
    if (!current || current.rangeId !== expectedRangeId) {
      throw new HistoryShardOwnershipLostError(shardId);
    }
    if (next.shardId !== shardId) throw new TypeError('Cassandra History ShardInfo shard ID must match its row');
    const nextRangeId = cassandraInt64(next.rangeId, 'next ShardInfo range ID');
    if (nextRangeId <= current.rangeId) {
      throw new RangeError('Cassandra History ShardInfo updates must advance the shard range_id');
    }
    const data = encodeCassandraHistoryShardInfo(next, current.data);
    await this.updateShard(shardId, current.rangeId, { rangeId: nextRangeId, data, encoding: proto3Encoding });
    return { shardId, rangeId: nextRangeId, data, encoding: proto3Encoding };
  }

  async assertShardOwnership(shardId: number, rangeId: bigint): Promise<void> {
    const guard = cassandraShardOwnershipGuard(shardId, rangeId);
    const result = await this.connection.execute(guard.query, guard.parameters, this.connection.conditionalOptions());
    if (!result.wasApplied()) throw new HistoryShardOwnershipLostError(shardId);
  }
}
