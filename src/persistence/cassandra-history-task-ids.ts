import { HistoryShardOwnershipLostError } from '../domain.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';

const INSERT_SEQUENCE = `INSERT INTO ts_history_task_id_sequences(shard_id, range_id, next_task_id)
  VALUES (?, ?, ?) IF NOT EXISTS`;
const READ_SEQUENCE = `SELECT range_id, next_task_id FROM ts_history_task_id_sequences WHERE shard_id = ?`;
const ADVANCE_SEQUENCE = `UPDATE ts_history_task_id_sequences SET range_id = ?, next_task_id = ?
  WHERE shard_id = ? IF range_id = ? AND next_task_id = ?`;
const MAX_INT64 = (1n << 63n) - 1n;
const DEFAULT_BLOCK_SIZE = 256;
const MAX_RESERVATION_ATTEMPTS = 128;

interface ReservedTaskIds {
  rangeId: bigint;
  next: bigint;
  end: bigint;
}

export interface CassandraHistoryTaskIdAllocatorOptions {
  /** Number of task IDs reserved per shard LWT. Unused IDs remain safe gaps after a restart. */
  blockSize?: number;
}

/** Reserves monotonic task-ID blocks while fencing reservations by the History shard range. */
export class CassandraHistoryTaskIdAllocator {
  private readonly blocks = new Map<number, ReservedTaskIds>();
  private readonly tails = new Map<number, Promise<void>>();
  private readonly blockSize: bigint;

  constructor(
    private readonly connection: CassandraConnection,
    options: CassandraHistoryTaskIdAllocatorOptions = {},
  ) {
    const blockSize = options.blockSize ?? DEFAULT_BLOCK_SIZE;
    if (!Number.isSafeInteger(blockSize) || blockSize < 1) {
      throw new RangeError('Cassandra History task ID block size must be a positive safe integer');
    }
    this.blockSize = BigInt(blockSize);
  }

  allocate(shardId: number, expectedRangeId: bigint): Promise<bigint> {
    return this.allocateMany(shardId, expectedRangeId, 1).then(taskIds => taskIds[0]!);
  }

  allocateMany(shardId: number, expectedRangeId: bigint, count: number): Promise<bigint[]> {
    if (!Number.isSafeInteger(shardId) || shardId < 1 || shardId > 2_147_483_647) {
      throw new RangeError(`History shard ID ${shardId} must be a positive Cassandra int`);
    }
    if (!Number.isSafeInteger(count) || count < 0) {
      throw new RangeError('Cassandra History task ID allocation count must be a non-negative safe integer');
    }
    const rangeId = cassandraInt64(expectedRangeId, 'expected shard range_id');
    if (rangeId < 1n) throw new RangeError('Expected History shard range_id must be positive');
    if (count === 0) return Promise.resolve([]);

    return this.withShardLock(shardId, async () => {
      const taskIds: bigint[] = [];
      while (taskIds.length < count) {
        let block = this.blocks.get(shardId);
        if (!block || block.rangeId !== rangeId || block.next > block.end) {
          const reserved = await this.reserveBlock(shardId, rangeId);
          block = { rangeId, next: reserved.next, end: reserved.end };
          this.blocks.set(shardId, block);
        }
        const requested = BigInt(count - taskIds.length);
        const available = block.end - block.next + 1n;
        const take = Number(available < requested ? available : requested);
        for (let offset = 0; offset < take; offset += 1) taskIds.push(block.next + BigInt(offset));
        block.next += BigInt(take);
      }
      return taskIds;
    });
  }

  private async withShardLock<T>(shardId: number, operation: () => Promise<T>): Promise<T> {
    const previous = this.tails.get(shardId) ?? Promise.resolve();
    let release!: () => void;
    const current = new Promise<void>(resolve => { release = resolve; });
    const tail = previous.then(() => current);
    this.tails.set(shardId, tail);
    await previous;
    try {
      return await operation();
    } finally {
      release();
      if (this.tails.get(shardId) === tail) this.tails.delete(shardId);
    }
  }

  private async reserveBlock(shardId: number, rangeId: bigint): Promise<{ next: bigint; end: bigint }> {
    for (let attempt = 0; attempt < MAX_RESERVATION_ATTEMPTS; attempt++) {
      const result = await this.connection.execute(READ_SEQUENCE, [shardId]);
      const row = result.rows[0] as Record<string, unknown> | undefined;
      if (!row) {
        const end = this.blockSize;
        const next = end + 1n;
        this.assertInt64(end, 'last reserved task ID');
        this.assertInt64(next, 'next task ID');
        const created = await this.connection.execute(
          INSERT_SEQUENCE,
          [shardId, rangeId, next],
          this.connection.conditionalOptions(),
        );
        if (created.wasApplied()) return { next: 1n, end };
        continue;
      }

      const currentRangeId = cassandraInt64(row.range_id, 'stored shard range_id');
      const first = cassandraInt64(row.next_task_id, 'next task ID');
      if (currentRangeId > rangeId) throw new HistoryShardOwnershipLostError(shardId);
      if (currentRangeId < 0n || first < 1n) {
        throw new TypeError(`Cassandra History shard ${shardId} has an invalid task ID sequence`);
      }

      const end = first + this.blockSize - 1n;
      const next = end + 1n;
      this.assertInt64(end, 'last reserved task ID');
      this.assertInt64(next, 'next task ID');
      const advanced = await this.connection.execute(ADVANCE_SEQUENCE, [
        rangeId, next, shardId, currentRangeId, first,
      ], this.connection.conditionalOptions());
      if (advanced.wasApplied()) return { next: first, end };
    }
    throw new Error(`Could not reserve Cassandra History task IDs for shard ${shardId} after ${MAX_RESERVATION_ATTEMPTS} attempts`);
  }

  private assertInt64(value: bigint, field: string): void {
    if (value < 1n || value > MAX_INT64) {
      throw new RangeError(`Cassandra History ${field} exceeds the positive int64 range`);
    }
  }
}
