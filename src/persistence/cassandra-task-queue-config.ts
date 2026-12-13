import { types } from 'cassandra-driver';
import { parseCassandraUuid, cassandraUuidText, requireSafeInteger } from './cassandra-shared.js';
import type { TaskQueueConfigRecord } from './store.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';

interface CassandraTaskQueueConfigRow {
  namespace_id: unknown;
  task_queue: unknown;
  task_queue_type: unknown;
  config_data: unknown;
  updated_at: unknown;
}

function uuid(value: string): types.Uuid {
  return parseCassandraUuid(value, 'Cassandra Task Queue Config namespace ID must be a UUID');
}

function uuidString(value: unknown): string {
  return cassandraUuidText(value, 'Cassandra Task Queue Config namespace ID must be a UUID');
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra Task Queue Config ${field} exceeds the safe integer range`,
    `Cassandra Task Queue Config ${field} is missing`);
}

function configObject(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Cassandra Task Queue Config data must be an object');
  }
  return value as Record<string, unknown>;
}

function taskQueueConfigRecord(row: CassandraTaskQueueConfigRow): TaskQueueConfigRecord {
  if (typeof row.task_queue !== 'string' || !row.task_queue || !(row.config_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra Task Queue Config row has invalid queue or config data');
  }
  const taskQueueType = safeNumber(row.task_queue_type, 'type');
  const updatedAt = safeNumber(row.updated_at, 'update time');
  if (taskQueueType < 0 || taskQueueType > 2_147_483_647 || updatedAt < 0) {
    throw new RangeError('Cassandra Task Queue Config row has a negative or out-of-range type or timestamp');
  }
  let config: unknown;
  try {
    config = JSON.parse(Buffer.from(row.config_data).toString('utf8')) as unknown;
  } catch {
    throw new TypeError('Cassandra Task Queue Config row contains invalid JSON');
  }
  return {
    namespaceId: uuidString(row.namespace_id),
    taskQueue: row.task_queue,
    taskQueueType,
    config: configObject(config),
    updatedAt,
  };
}

function validateTaskQueueConfig(record: TaskQueueConfigRecord): Uint8Array {
  uuid(record.namespaceId);
  if (typeof record.taskQueue !== 'string' || !record.taskQueue.trim()) {
    throw new TypeError('Cassandra Task Queue Config task queue must not be empty');
  }
  if (!Number.isSafeInteger(record.taskQueueType) || record.taskQueueType < 0 || record.taskQueueType > 2_147_483_647) {
    throw new RangeError('Cassandra Task Queue Config type must be a non-negative int32');
  }
  if (!Number.isSafeInteger(record.updatedAt) || record.updatedAt < 0) {
    throw new RangeError('Cassandra Task Queue Config update time must be a non-negative safe integer');
  }
  const serialized = JSON.stringify(configObject(record.config));
  if (serialized === undefined) throw new TypeError('Cassandra Task Queue Config data must be JSON serializable');
  return Buffer.from(serialized, 'utf8');
}

export class CassandraTaskQueueConfigStore {
  constructor(private readonly connection: CassandraConnection) {}

  async getTaskQueueConfig(
    namespaceIdValue: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<TaskQueueConfigRecord | undefined> {
    if (typeof taskQueue !== 'string' || !taskQueue || !Number.isSafeInteger(taskQueueType) ||
      taskQueueType < 0 || taskQueueType > 2_147_483_647) {
      throw new TypeError('Cassandra Task Queue Config key is invalid');
    }
    const result = await this.connection.execute(`SELECT * FROM ts_task_queue_configs_by_namespace
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`,
    [uuid(namespaceIdValue), taskQueue, taskQueueType]);
    const row = result.rows[0] as unknown as CassandraTaskQueueConfigRow | undefined;
    return row ? taskQueueConfigRecord(row) : undefined;
  }

  async setTaskQueueConfig(record: TaskQueueConfigRecord): Promise<void> {
    const configData = validateTaskQueueConfig(record);
    await this.connection.execute(`INSERT INTO ts_task_queue_configs_by_namespace(
      namespace_id, task_queue, task_queue_type, config_data, updated_at
    ) VALUES (?, ?, ?, ?, ?)`, [
      uuid(record.namespaceId),
      record.taskQueue,
      record.taskQueueType,
      Buffer.from(configData),
      cassandraInt64(record.updatedAt, 'task queue config update time'),
    ]);
  }
}
