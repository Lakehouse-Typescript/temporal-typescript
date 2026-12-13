import { types } from 'cassandra-driver';
import { parseCassandraUuid } from './cassandra-shared.js';
import type {
  TaskQueuePollerRecord,
  WorkerHeartbeatRecord,
  WorkerHeartbeatGroupRecord,
} from '../domain.js';
import { workerHeartbeatGroupExpiryScanTime } from '../domain.js';
import type { WorkerConfigRecord } from './store.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';
import { compareStringsOrdinal } from '../string-order.js';

const heartbeatBucketCount = 64;
const pollerBucketCount = 64;
const pollerTtlSeconds = 6 * 60;
const bucketQueryConcurrency = 8;
const expiryScanPageSize = 1_000;

interface WorkerHeartbeatRow {
  namespace_id: unknown;
  worker_instance_key: unknown;
  worker_grouping_key: unknown;
  system_worker: unknown;
  heartbeat_data: unknown;
  heartbeat_time: unknown;
}

interface WorkerHeartbeatGroupRow {
  namespace_id: unknown;
  worker_grouping_key: unknown;
  revision: unknown;
  state: unknown;
  lease_expires_at: unknown;
  expiry_scan_at: unknown;
  group_data: unknown;
}

interface WorkerHeartbeatGroupExpiryRow {
  bucket: unknown;
  lease_expires_at: unknown;
  namespace_id: unknown;
  worker_grouping_key: unknown;
  revision: unknown;
}

/** One bucket of the expiry index, read a page at a time in clustering (expiry) order. */
interface ExpiryBucketCursor {
  bucket: number;
  rows: WorkerHeartbeatGroupExpiryRow[];
  next: number;
  pageState: Buffer | undefined;
}

interface TaskQueuePollerRow {
  namespace_id: unknown;
  task_queue: unknown;
  task_queue_type: unknown;
  identity: unknown;
  worker_instance_key: unknown;
  last_poll_time: unknown;
  target_pollers: unknown;
  rate_per_second: unknown;
  worker_version_capabilities_data: unknown;
  deployment_options_data: unknown;
}

function uuid(value: string): types.Uuid {
  return parseCassandraUuid(value, 'Cassandra Worker Metadata namespace ID must be a UUID');
}

function uuidString(value: unknown): string {
  if (typeof value !== 'string' && (!value || typeof value !== 'object' || !('toString' in value))) {
    throw new TypeError('Cassandra Worker Metadata row has an invalid namespace ID');
  }
  return uuid(String(value)).toString();
}

function compareCassandraUuid(left: unknown, right: unknown): number {
  const leftBytes = uuid(uuidString(left)).getBuffer();
  const rightBytes = uuid(uuidString(right)).getBuffer();
  const leftVersion = leftBytes[6]! >>> 4;
  const rightVersion = rightBytes[6]! >>> 4;
  if (leftVersion !== rightVersion) return leftVersion - rightVersion;

  if (leftVersion === 1) {
    for (const index of [6, 7, 4, 5, 0, 1, 2, 3]) {
      const difference = leftBytes[index]! - rightBytes[index]!;
      if (difference !== 0) return difference;
    }
  } else {
    const mostSignificant = Buffer.compare(leftBytes.subarray(0, 8), rightBytes.subarray(0, 8));
    if (mostSignificant !== 0) return mostSignificant;
  }

  return Buffer.compare(leftBytes.subarray(8), rightBytes.subarray(8));
}

function compareCassandraText(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'));
}

function safeInteger(value: unknown, field: string): number {
  if (value === null || value === undefined) throw new TypeError(`Cassandra Worker Metadata ${field} is missing`);
  const result = Number(value);
  if (!Number.isSafeInteger(result)) throw new RangeError(`Cassandra Worker Metadata ${field} exceeds the safe integer range`);
  return result;
}

function bucketFor(value: string, count: number): number {
  let hash = 2_166_136_261;
  for (let index = 0; index < value.length; index++) {
    hash ^= value.charCodeAt(index);
    hash = Math.imul(hash, 16_777_619);
  }
  return (hash >>> 0) % count;
}

function heartbeatRecord(row: WorkerHeartbeatRow): WorkerHeartbeatRecord {
  const candidate = heartbeatCandidate(row);
  return { ...candidate, heartbeatData: Uint8Array.from(candidate.heartbeatData) };
}

/** The Cassandra driver's page buffer is retained only while this row is among the requested candidates. */
function heartbeatCandidate(row: WorkerHeartbeatRow): WorkerHeartbeatRecord {
  const workerInstanceKey = row.worker_instance_key;
  const workerGroupingKey = row.worker_grouping_key;
  const heartbeatData = row.heartbeat_data;
  const heartbeatTime = safeInteger(row.heartbeat_time, 'heartbeat time');
  if (typeof workerInstanceKey !== 'string' || typeof workerGroupingKey !== 'string' ||
    !(heartbeatData instanceof Uint8Array) || heartbeatTime < 0) {
    throw new TypeError('Cassandra Worker Heartbeat row has invalid data');
  }
  return {
    namespaceId: uuidString(row.namespace_id),
    workerInstanceKey,
    workerGroupingKey,
    ...(typeof row.system_worker === 'boolean' ? { isSystemWorker: row.system_worker } : {}),
    heartbeatData,
    heartbeatTime,
  };
}

function compareHeartbeatNewest(left: WorkerHeartbeatRecord, right: WorkerHeartbeatRecord): number {
  return right.heartbeatTime - left.heartbeatTime ||
    (left.workerInstanceKey < right.workerInstanceKey ? -1 : left.workerInstanceKey > right.workerInstanceKey ? 1 : 0);
}

function compareHeartbeatOldest(left: WorkerHeartbeatRecord, right: WorkerHeartbeatRecord): number {
  return left.heartbeatTime - right.heartbeatTime ||
    (left.workerInstanceKey < right.workerInstanceKey ? -1 : left.workerInstanceKey > right.workerInstanceKey ? 1 : 0);
}

/** Retain the first `limit` items under `compare` in a max-heap. */
function retainFirst<T>(heap: T[], candidate: T, limit: number, compare: (left: T, right: T) => number): void {
  const siftDown = (start: number): void => {
    let parent = start;
    for (;;) {
      const left = parent * 2 + 1;
      const right = left + 1;
      let worst = parent;
      if (left < heap.length && compare(heap[left]!, heap[worst]!) > 0) worst = left;
      if (right < heap.length && compare(heap[right]!, heap[worst]!) > 0) worst = right;
      if (worst === parent) return;
      [heap[parent], heap[worst]] = [heap[worst]!, heap[parent]!];
      parent = worst;
    }
  };

  if (heap.length < limit) {
    heap.push(candidate);
    let child = heap.length - 1;
    while (child > 0) {
      const parent = Math.floor((child - 1) / 2);
      if (compare(heap[parent]!, heap[child]!) >= 0) break;
      [heap[parent], heap[child]] = [heap[child]!, heap[parent]!];
      child = parent;
    }
  } else if (limit > 0 && compare(candidate, heap[0]!) < 0) {
    heap[0] = candidate;
    siftDown(0);
  }
}

function heartbeatGroupRecord(row: WorkerHeartbeatGroupRow): WorkerHeartbeatGroupRecord {
  const workerGroupingKey = row.worker_grouping_key;
  const revision = safeInteger(row.revision, 'heartbeat group revision');
  const state = row.state;
  const leaseExpiresAt = row.lease_expires_at == null ? null : safeInteger(row.lease_expires_at, 'heartbeat group expiry');
  const expiryScanAt = row.expiry_scan_at == null ? null : safeInteger(row.expiry_scan_at, 'heartbeat group expiry scan time');
  if (typeof workerGroupingKey !== 'string' || typeof state !== 'string' || typeof row.group_data !== 'string') {
    throw new TypeError('Cassandra Worker Heartbeat Group row has invalid data');
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(row.group_data) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Worker Heartbeat Group contains invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Worker Heartbeat Group data must be an object');
  }
  const group = decoded as WorkerHeartbeatGroupRecord;
  const normalizedGroup = {
    ...group,
    expiryScanAt: group.expiryScanAt ?? expiryScanAt,
    pendingExpiryRuns: Array.isArray(group.pendingExpiryRuns) ? group.pendingExpiryRuns : [],
  };
  if (group.namespaceId !== uuidString(row.namespace_id) || group.workerGroupingKey !== workerGroupingKey ||
    group.revision !== revision || group.state !== state || group.leaseExpiresAt !== leaseExpiresAt ||
    normalizedGroup.expiryScanAt !== expiryScanAt ||
    workerHeartbeatGroupExpiryScanTime(normalizedGroup) !== expiryScanAt ||
    typeof group.runId !== 'string' || typeof group.currentVersion !== 'string' ||
    typeof group.lastAckToken !== 'string' || typeof group.lastRequestDigest !== 'string' ||
    !Number.isSafeInteger(group.heartbeatTime) || group.heartbeatTime < 0 ||
    !Number.isSafeInteger(group.heartbeatTimeoutMs) || !Array.isArray(group.activityTaskTokens) ||
    group.activityTaskTokens.some(token => typeof token !== 'string') ||
    normalizedGroup.pendingExpiryRuns.some(run => !run || typeof run.runId !== 'string' ||
      !Number.isSafeInteger(run.heartbeatTimeoutMs) || !Number.isSafeInteger(run.leaseExpiresAt) ||
      run.leaseExpiresAt < 0 || !Array.isArray(run.activityTaskTokens) ||
      run.activityTaskTokens.some(token => typeof token !== 'string'))) {
    throw new TypeError('Cassandra Worker Heartbeat Group row has invalid data');
  }
  return {
    ...normalizedGroup,
    activityTaskTokens: [...group.activityTaskTokens],
    pendingExpiryRuns: normalizedGroup.pendingExpiryRuns.map(run => ({ ...run, activityTaskTokens: [...run.activityTaskTokens] })),
  };
}

function pollerRecord(row: TaskQueuePollerRow): TaskQueuePollerRecord {
  const taskQueue = row.task_queue;
  const identity = row.identity;
  const workerInstanceKey = row.worker_instance_key;
  const taskQueueType = safeInteger(row.task_queue_type, 'task queue type');
  const lastPollTime = safeInteger(row.last_poll_time, 'last poll time');
  const targetPollers = row.target_pollers == null ? 0 : safeInteger(row.target_pollers, 'target pollers');
  const ratePerSecond = Number(row.rate_per_second);
  if (typeof taskQueue !== 'string' || typeof identity !== 'string' || typeof workerInstanceKey !== 'string' ||
    taskQueueType < 0 || taskQueueType > 2_147_483_647 || lastPollTime < 0 || targetPollers < 0 ||
    !Number.isFinite(ratePerSecond) || ratePerSecond < 0 ||
    row.worker_version_capabilities_data !== null && !(row.worker_version_capabilities_data instanceof Uint8Array) ||
    row.deployment_options_data !== null && !(row.deployment_options_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra Task Queue Poller row has invalid data');
  }
  return {
    namespaceId: uuidString(row.namespace_id),
    taskQueue,
    taskQueueType,
    identity,
    workerInstanceKey,
    lastPollTime,
    targetPollers,
    ratePerSecond,
    ...(row.worker_version_capabilities_data instanceof Uint8Array
      ? { workerVersionCapabilitiesData: Uint8Array.from(row.worker_version_capabilities_data) } : {}),
    ...(row.deployment_options_data instanceof Uint8Array
      ? { deploymentOptionsData: Uint8Array.from(row.deployment_options_data) } : {}),
  };
}

function compareExpiryRows(left: WorkerHeartbeatGroupExpiryRow, right: WorkerHeartbeatGroupExpiryRow): number {
  const leftExpiry = safeInteger(left.lease_expires_at, 'worker heartbeat group expiry');
  const rightExpiry = safeInteger(right.lease_expires_at, 'worker heartbeat group expiry');
  const expiryOrder = leftExpiry - rightExpiry;
  if (expiryOrder !== 0) return expiryOrder;

  const namespaceOrder = compareCassandraUuid(left.namespace_id, right.namespace_id);
  if (namespaceOrder !== 0) return namespaceOrder;

  const groupOrder = compareCassandraText(
    String(left.worker_grouping_key ?? ''), String(right.worker_grouping_key ?? ''),
  );
  if (groupOrder !== 0) return groupOrder;

  const revisionOrder = safeInteger(left.revision, 'worker heartbeat group revision') -
    safeInteger(right.revision, 'worker heartbeat group revision');
  if (revisionOrder !== 0) return revisionOrder;
  return safeInteger(left.bucket, 'worker heartbeat group expiry bucket') -
    safeInteger(right.bucket, 'worker heartbeat group expiry bucket');
}

function comparePollers(left: TaskQueuePollerRecord, right: TaskQueuePollerRecord): number {
  const compareText = (a: string, b: string): number => a < b ? -1 : a > b ? 1 : 0;
  return right.lastPollTime - left.lastPollTime || compareText(left.identity, right.identity) ||
    compareText(left.workerInstanceKey, right.workerInstanceKey);
}

async function forEachRow<T>(
  connection: CassandraConnection,
  query: string,
  parameters: readonly unknown[],
  visit: (row: T) => void | Promise<void>,
): Promise<void> {
  let pageState: Buffer | undefined;
  do {
    const page = await connection.execute(query, parameters, {
      fetchSize: 200,
      ...(pageState ? { pageState } : {}),
    });
    for (const row of page.rows) {
      const result = visit(row as T);
      if (result !== undefined) await result;
    }
    pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
  } while (pageState);
}

async function forEachBucket<T>(count: number, operation: (bucket: number) => Promise<T>): Promise<T[]> {
  const results: T[] = [];
  for (let start = 0; start < count; start += bucketQueryConcurrency) {
    const end = Math.min(count, start + bucketQueryConcurrency);
    results.push(...await Promise.all(Array.from({ length: end - start }, (_, offset) => operation(start + offset))));
  }
  return results;
}

function parseConfig(value: unknown): Record<string, unknown> {
  if (typeof value !== 'string') throw new TypeError('Cassandra Worker Config must contain JSON text');
  let decoded: unknown;
  try {
    decoded = JSON.parse(value) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Worker Config contains invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Worker Config must be a JSON object');
  }
  return decoded as Record<string, unknown>;
}

export class CassandraWorkerMetadataStore {
  constructor(private readonly connection: CassandraConnection) {}

  async recordWorkerHeartbeatIfAbsent(heartbeat: WorkerHeartbeatRecord): Promise<boolean> {
    const namespaceId = uuid(heartbeat.namespaceId);
    if (typeof heartbeat.workerInstanceKey !== 'string' || typeof heartbeat.workerGroupingKey !== 'string' ||
      !(heartbeat.heartbeatData instanceof Uint8Array) || !Number.isSafeInteger(heartbeat.heartbeatTime) ||
      heartbeat.heartbeatTime < 0) {
      throw new TypeError('Cassandra Worker Heartbeat data is invalid');
    }
    const bucket = bucketFor(heartbeat.workerInstanceKey, heartbeatBucketCount);
    const result = await this.connection.execute(`INSERT INTO ts_worker_heartbeats_by_namespace_bucket(
      namespace_id, bucket, worker_instance_key, worker_grouping_key, system_worker, heartbeat_data, heartbeat_time
    ) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
      namespaceId,
      bucket,
      heartbeat.workerInstanceKey,
      heartbeat.workerGroupingKey,
      heartbeat.isSystemWorker ?? null,
      Buffer.from(heartbeat.heartbeatData),
      cassandraInt64(heartbeat.heartbeatTime, 'worker heartbeat time'),
    ], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  async updateWorkerHeartbeatIfCurrent(
    current: WorkerHeartbeatRecord,
    next: WorkerHeartbeatRecord,
  ): Promise<boolean> {
    if (current.namespaceId !== next.namespaceId || current.workerInstanceKey !== next.workerInstanceKey) {
      throw new Error('Cassandra Worker Heartbeat compare-and-set identity changed');
    }
    const namespaceId = uuid(current.namespaceId);
    const bucket = bucketFor(current.workerInstanceKey, heartbeatBucketCount);
    const result = await this.connection.execute(`UPDATE ts_worker_heartbeats_by_namespace_bucket
      SET worker_grouping_key = ?, system_worker = ?, heartbeat_data = ?, heartbeat_time = ?
      WHERE namespace_id = ? AND bucket = ? AND worker_instance_key = ?
      IF heartbeat_time = ? AND heartbeat_data = ?`, [
      next.workerGroupingKey,
      next.isSystemWorker ?? null,
      Buffer.from(next.heartbeatData),
      cassandraInt64(next.heartbeatTime, 'worker heartbeat time'),
      namespaceId,
      bucket,
      current.workerInstanceKey,
      cassandraInt64(current.heartbeatTime, 'worker heartbeat compare time'),
      Buffer.from(current.heartbeatData),
    ], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  async deleteWorkerHeartbeat(namespaceIdValue: string, workerInstanceKey: string): Promise<void> {
    const namespaceId = uuid(namespaceIdValue);
    if (typeof workerInstanceKey !== 'string') throw new TypeError('Cassandra Worker Heartbeat instance key must be a string');
    const bucket = bucketFor(workerInstanceKey, heartbeatBucketCount);
    await this.connection.execute(`DELETE FROM ts_worker_heartbeats_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND worker_instance_key = ?`, [namespaceId, bucket, workerInstanceKey]);
  }

  async deleteWorkerHeartbeatIfCurrent(heartbeat: WorkerHeartbeatRecord): Promise<boolean> {
    const namespaceId = uuid(heartbeat.namespaceId);
    if (typeof heartbeat.workerInstanceKey !== 'string' ||
      !Number.isSafeInteger(heartbeat.heartbeatTime) || heartbeat.heartbeatTime < 0 ||
      !(heartbeat.heartbeatData instanceof Uint8Array)) {
      throw new TypeError('Cassandra Worker Heartbeat compare-delete key is invalid');
    }
    const bucket = bucketFor(heartbeat.workerInstanceKey, heartbeatBucketCount);
    const result = await this.connection.execute(`DELETE FROM ts_worker_heartbeats_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND worker_instance_key = ?
      IF heartbeat_time = ? AND heartbeat_data = ?`, [
      namespaceId,
      bucket,
      heartbeat.workerInstanceKey,
      cassandraInt64(heartbeat.heartbeatTime, 'worker heartbeat time'),
      Buffer.from(heartbeat.heartbeatData),
    ], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  async pruneExpiredWorkerHeartbeats(namespaceIdValue: string, cutoffTime: number, limit: number): Promise<number> {
    const namespaceId = uuid(namespaceIdValue);
    if (!Number.isFinite(cutoffTime) || cutoffTime < 0 || !Number.isSafeInteger(limit) || limit < 0) {
      throw new RangeError('Cassandra Worker Heartbeat cleanup cutoff and limit are invalid');
    }
    if (limit === 0) return 0;
    const expired: WorkerHeartbeatRecord[] = [];
    await this.forEachWorkerHeartbeat(namespaceId, record => {
      if (record.heartbeatTime < cutoffTime) retainFirst(expired, record, limit, compareHeartbeatOldest);
    });
    return this.deleteWorkerHeartbeatRecords(expired.sort(compareHeartbeatOldest));
  }

  async getWorkerHeartbeat(namespaceIdValue: string, workerInstanceKey: string): Promise<WorkerHeartbeatRecord | undefined> {
    const namespaceId = uuid(namespaceIdValue);
    if (typeof workerInstanceKey !== 'string') throw new TypeError('Cassandra Worker Heartbeat instance key must be a string');
    const bucket = bucketFor(workerInstanceKey, heartbeatBucketCount);
    const result = await this.connection.execute(`SELECT * FROM ts_worker_heartbeats_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND worker_instance_key = ?`, [namespaceId, bucket, workerInstanceKey]);
    const row = result.rows[0] as unknown as WorkerHeartbeatRow | undefined;
    return row ? heartbeatRecord(row) : undefined;
  }

  async listWorkerHeartbeats(
    namespaceIdValue: string,
    pageSize: number,
    offset: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<WorkerHeartbeatRecord[]> {
    const namespaceId = uuid(namespaceIdValue);
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError('Cassandra Worker Heartbeat page size and offset must be non-negative safe integers');
    }
    if (pageSize === 0) return [];
    const retainCount = Math.min(offset + pageSize, Number.MAX_SAFE_INTEGER);
    const retained: WorkerHeartbeatRecord[] = [];
    await this.forEachWorkerHeartbeat(namespaceId, record => {
      if (!filter || filter(record)) retainFirst(retained, record, retainCount, compareHeartbeatNewest);
    });
    return retained.sort(compareHeartbeatNewest).slice(offset, offset + pageSize).map(record => ({
      ...record,
      heartbeatData: Uint8Array.from(record.heartbeatData),
    }));
  }

  async listWorkerHeartbeatsWithExpiry(
    namespaceIdValue: string,
    pageSize: number,
    offset: number,
    minimumHeartbeatTime: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<WorkerHeartbeatRecord[]> {
    const namespaceId = uuid(namespaceIdValue);
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0 ||
      !Number.isFinite(minimumHeartbeatTime) || minimumHeartbeatTime < 0) {
      throw new RangeError('Cassandra Worker Heartbeat page and expiry values are invalid');
    }
    if (pageSize === 0) return [];
    const retainCount = Math.min(offset + pageSize, Number.MAX_SAFE_INTEGER);
    const expired: WorkerHeartbeatRecord[] = [];
    const retained: WorkerHeartbeatRecord[] = [];
    await this.forEachWorkerHeartbeat(namespaceId, record => {
      if (record.heartbeatTime < minimumHeartbeatTime) {
        retainFirst(expired, record, 256, compareHeartbeatOldest);
      } else if (!filter || filter(record)) {
        retainFirst(retained, record, retainCount, compareHeartbeatNewest);
      }
    });
    await this.deleteWorkerHeartbeatRecords(expired.sort(compareHeartbeatOldest));
    return retained.sort(compareHeartbeatNewest).slice(offset, offset + pageSize).map(record => ({
      ...record,
      heartbeatData: Uint8Array.from(record.heartbeatData),
    }));
  }

  private async forEachWorkerHeartbeat(
    namespaceId: types.Uuid,
    visit: (record: WorkerHeartbeatRecord) => void,
  ): Promise<void> {
    await forEachBucket(heartbeatBucketCount, bucket => forEachRow<WorkerHeartbeatRow>(
      this.connection,
      'SELECT * FROM ts_worker_heartbeats_by_namespace_bucket WHERE namespace_id = ? AND bucket = ?',
      [namespaceId, bucket],
      row => visit(heartbeatCandidate(row)),
    ));
  }

  private async deleteWorkerHeartbeatRecords(records: readonly WorkerHeartbeatRecord[]): Promise<number> {
    let deleted = 0;
    for (let start = 0; start < records.length; start += bucketQueryConcurrency) {
      const batch = records.slice(start, start + bucketQueryConcurrency);
      const results = await Promise.all(batch.map(record => this.deleteWorkerHeartbeatIfCurrent(record)));
      deleted += results.filter(Boolean).length;
    }
    return deleted;
  }

  async countWorkerHeartbeats(
    namespaceIdValue: string,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<number> {
    const namespaceId = uuid(namespaceIdValue);
    if (minimumHeartbeatTime !== undefined && (!Number.isFinite(minimumHeartbeatTime) || minimumHeartbeatTime < 0)) {
      throw new RangeError('Cassandra Worker Heartbeat count cutoff must be non-negative');
    }
    if (minimumHeartbeatTime !== undefined || filter) {
      const expired: WorkerHeartbeatRecord[] = [];
      let count = 0;
      await this.forEachWorkerHeartbeat(namespaceId, record => {
        if (minimumHeartbeatTime !== undefined && record.heartbeatTime < minimumHeartbeatTime) {
          retainFirst(expired, record, 256, compareHeartbeatOldest);
        } else if (!filter || filter(record)) {
          count++;
        }
      });
      if (minimumHeartbeatTime !== undefined) {
        await this.deleteWorkerHeartbeatRecords(expired.sort(compareHeartbeatOldest));
      }
      return count;
    }
    const counts = await forEachBucket(heartbeatBucketCount, async bucket => {
      const result = await this.connection.execute(`SELECT COUNT(*) AS count FROM ts_worker_heartbeats_by_namespace_bucket
          WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket]);
      const count = safeInteger(result.rows[0]?.count, 'heartbeat count');
      if (count < 0) throw new RangeError('Cassandra Worker Heartbeat count cannot be negative');
      return count;
    });
    return counts.reduce((total, count) => total + count, 0);
  }

  async recordWorkerHeartbeatGroupIfAbsent(group: WorkerHeartbeatGroupRecord): Promise<boolean> {
    this.validateWorkerHeartbeatGroup(group);
    const namespaceId = uuid(group.namespaceId);
    const bucket = bucketFor(group.workerGroupingKey, heartbeatBucketCount);
    if (group.expiryScanAt !== null) {
      await this.insertWorkerHeartbeatGroupExpiryIndex(group, bucket);
    }
    const result = await this.connection.execute(`INSERT INTO ts_worker_heartbeat_groups_by_namespace_bucket(
      namespace_id, bucket, worker_grouping_key, revision, state, lease_expires_at, expiry_scan_at, group_data
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
      namespaceId,
      bucket,
      group.workerGroupingKey,
      cassandraInt64(group.revision, 'worker heartbeat group revision'),
      group.state,
      group.leaseExpiresAt === null ? null : cassandraInt64(group.leaseExpiresAt, 'worker heartbeat group expiry'),
      group.expiryScanAt === null ? null : cassandraInt64(group.expiryScanAt, 'worker heartbeat group expiry scan time'),
      JSON.stringify(group),
    ], this.connection.conditionalOptions());
    if (result.wasApplied()) return true;
    const existing = await this.getWorkerHeartbeatGroup(group.namespaceId, group.workerGroupingKey);
    if (!existing || existing.revision !== group.revision || existing.expiryScanAt !== group.expiryScanAt) {
      await this.deleteWorkerHeartbeatGroupExpiryIndex(group, bucket);
    }
    return false;
  }

  async updateWorkerHeartbeatGroupIfCurrent(
    current: WorkerHeartbeatGroupRecord,
    next: WorkerHeartbeatGroupRecord,
  ): Promise<boolean> {
    this.validateWorkerHeartbeatGroup(next);
    if (current.namespaceId !== next.namespaceId || current.workerGroupingKey !== next.workerGroupingKey ||
      next.revision !== current.revision + 1) {
      throw new Error('Cassandra Worker Heartbeat Group compare-and-set identity or revision changed');
    }
    const namespaceId = uuid(current.namespaceId);
    const bucket = bucketFor(current.workerGroupingKey, heartbeatBucketCount);
    if (next.expiryScanAt !== null) {
      await this.insertWorkerHeartbeatGroupExpiryIndex(next, bucket);
    }
    const result = await this.connection.execute(`UPDATE ts_worker_heartbeat_groups_by_namespace_bucket
      SET revision = ?, state = ?, lease_expires_at = ?, expiry_scan_at = ?, group_data = ?
      WHERE namespace_id = ? AND bucket = ? AND worker_grouping_key = ?
      IF revision = ? AND state = ?`, [
      cassandraInt64(next.revision, 'worker heartbeat group revision'),
      next.state,
      next.leaseExpiresAt === null ? null : cassandraInt64(next.leaseExpiresAt, 'worker heartbeat group expiry'),
      next.expiryScanAt === null ? null : cassandraInt64(next.expiryScanAt, 'worker heartbeat group expiry scan time'),
      JSON.stringify(next),
      namespaceId,
      bucket,
      current.workerGroupingKey,
      cassandraInt64(current.revision, 'worker heartbeat group compare revision'),
      current.state,
    ], this.connection.conditionalOptions());
    if (!result.wasApplied()) {
      const existing = await this.getWorkerHeartbeatGroup(current.namespaceId, current.workerGroupingKey);
      if (!existing || existing.revision !== next.revision || existing.expiryScanAt !== next.expiryScanAt) {
        await this.deleteWorkerHeartbeatGroupExpiryIndex(next, bucket);
      }
      return false;
    }
    if (current.expiryScanAt !== null) {
      await this.deleteWorkerHeartbeatGroupExpiryIndex(current, bucket);
    }
    return true;
  }

  async getWorkerHeartbeatGroup(
    namespaceIdValue: string,
    workerGroupingKey: string,
  ): Promise<WorkerHeartbeatGroupRecord | undefined> {
    const namespaceId = uuid(namespaceIdValue);
    if (typeof workerGroupingKey !== 'string' || !workerGroupingKey) {
      throw new TypeError('Cassandra Worker Heartbeat Group key must be a non-empty string');
    }
    const bucket = bucketFor(workerGroupingKey, heartbeatBucketCount);
    const result = await this.connection.execute(`SELECT * FROM ts_worker_heartbeat_groups_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND worker_grouping_key = ?`, [namespaceId, bucket, workerGroupingKey]);
    const row = result.rows[0] as unknown as WorkerHeartbeatGroupRow | undefined;
    return row ? heartbeatGroupRecord(row) : undefined;
  }

  async listExpiredWorkerHeartbeatGroups(now: number, limit: number): Promise<WorkerHeartbeatGroupRecord[]> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 0) {
      throw new RangeError('Cassandra Worker Heartbeat Group expiry time and limit are invalid');
    }
    if (limit === 0) return [];
    // Index rows that are skipped (a future revision pre-indexed by an update that has not committed, or
    // crashed before its LWT) must not use up a bucket's share of the limit, so each bucket is paged on
    // demand and the buckets are merged in expiry order until `limit` due groups are found.
    const fetchSize = Math.min(limit, expiryScanPageSize);
    const readPage = async (cursor: ExpiryBucketCursor): Promise<void> => {
      const page = await this.connection.execute(`SELECT * FROM ts_worker_heartbeat_groups_by_expiry
        WHERE bucket = ? AND lease_expires_at <= ?`, [
        cursor.bucket,
        cassandraInt64(now, 'worker heartbeat group expiry cutoff'),
      ], { fetchSize, ...(cursor.pageState ? { pageState: cursor.pageState } : {}) });
      cursor.rows = page.rows as unknown as WorkerHeartbeatGroupExpiryRow[];
      cursor.next = 0;
      cursor.pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    };
    let cursors = await forEachBucket(heartbeatBucketCount, async bucket => {
      const cursor: ExpiryBucketCursor = { bucket, rows: [], next: 0, pageState: undefined };
      await readPage(cursor);
      return cursor;
    });
    const expired: WorkerHeartbeatGroupRecord[] = [];
    while (expired.length < limit) {
      for (const cursor of cursors) {
        while (cursor.next >= cursor.rows.length && cursor.pageState) await readPage(cursor);
      }
      cursors = cursors.filter(cursor => cursor.next < cursor.rows.length);
      if (cursors.length === 0) break;
      let earliest = cursors[0]!;
      for (const cursor of cursors) {
        if (compareExpiryRows(cursor.rows[cursor.next]!, earliest.rows[earliest.next]!) < 0) earliest = cursor;
      }
      const row = earliest.rows[earliest.next++]!;
      const namespaceId = uuidString(row.namespace_id);
      const workerGroupingKey = String(row.worker_grouping_key ?? '');
      const revision = safeInteger(row.revision, 'worker heartbeat group revision');
      const leaseExpiresAt = safeInteger(row.lease_expires_at, 'worker heartbeat group expiry');
      const group = workerGroupingKey
        ? await this.getWorkerHeartbeatGroup(namespaceId, workerGroupingKey)
        : undefined;
      if (group && revision > group.revision) continue;
      if ((group?.state === 'active' || group?.state === 'expiring') &&
        group.revision === revision && group.expiryScanAt === leaseExpiresAt &&
        leaseExpiresAt <= now) {
        expired.push(group);
      } else {
        await this.deleteWorkerHeartbeatGroupExpiryIndex({
          namespaceId,
          workerGroupingKey,
          revision,
          expiryScanAt: leaseExpiresAt,
        }, safeInteger(row.bucket, 'worker heartbeat group expiry bucket'));
      }
    }
    // The bounded merge follows Cassandra's clustering order; returned ties use a stable text order.
    return expired.sort((left, right) => left.expiryScanAt! - right.expiryScanAt! ||
      compareStringsOrdinal(left.namespaceId, right.namespaceId) ||
      compareStringsOrdinal(left.workerGroupingKey, right.workerGroupingKey));
  }

  private async insertWorkerHeartbeatGroupExpiryIndex(
    group: Pick<WorkerHeartbeatGroupRecord, 'namespaceId' | 'workerGroupingKey' | 'revision' | 'expiryScanAt'>,
    bucket: number,
  ): Promise<void> {
    if (group.expiryScanAt === null) return;
    await this.connection.execute(`INSERT INTO ts_worker_heartbeat_groups_by_expiry(
      bucket, lease_expires_at, namespace_id, worker_grouping_key, revision
    ) VALUES (?, ?, ?, ?, ?)`, [
      bucket,
      cassandraInt64(group.expiryScanAt, 'worker heartbeat group expiry scan time'),
      uuid(group.namespaceId),
      group.workerGroupingKey,
      cassandraInt64(group.revision, 'worker heartbeat group revision'),
    ]);
  }

  private async deleteWorkerHeartbeatGroupExpiryIndex(
    group: Pick<WorkerHeartbeatGroupRecord, 'namespaceId' | 'workerGroupingKey' | 'revision' | 'expiryScanAt'>,
    bucket: number,
  ): Promise<void> {
    if (group.expiryScanAt === null) return;
    await this.connection.execute(`DELETE FROM ts_worker_heartbeat_groups_by_expiry
      WHERE bucket = ? AND lease_expires_at = ? AND namespace_id = ? AND worker_grouping_key = ? AND revision = ?`, [
      bucket,
      cassandraInt64(group.expiryScanAt, 'worker heartbeat group expiry scan time'),
      uuid(group.namespaceId),
      group.workerGroupingKey,
      cassandraInt64(group.revision, 'worker heartbeat group revision'),
    ]);
  }

  private validateWorkerHeartbeatGroup(group: WorkerHeartbeatGroupRecord): void {
    uuid(group.namespaceId);
    if (!group.workerGroupingKey || !group.runId || !Number.isSafeInteger(group.revision) || group.revision < 1 ||
      !/^\d+$/.test(group.currentVersion) || typeof group.lastAckToken !== 'string' ||
      typeof group.lastRequestDigest !== 'string' || !Number.isSafeInteger(group.heartbeatTime) ||
      group.heartbeatTime < 0 || !Number.isSafeInteger(group.heartbeatTimeoutMs) ||
      group.leaseExpiresAt !== null && (!Number.isSafeInteger(group.leaseExpiresAt) || group.leaseExpiresAt < 0) ||
      group.expiryScanAt !== workerHeartbeatGroupExpiryScanTime(group) ||
      !['active', 'expiring', 'expired'].includes(group.state) || !Array.isArray(group.activityTaskTokens) ||
      group.activityTaskTokens.some(token => typeof token !== 'string') || !Array.isArray(group.pendingExpiryRuns) ||
      group.pendingExpiryRuns.some(run => !run || typeof run.runId !== 'string' ||
        !Number.isSafeInteger(run.heartbeatTimeoutMs) || !Number.isSafeInteger(run.leaseExpiresAt) ||
        run.leaseExpiresAt < 0 || !Array.isArray(run.activityTaskTokens) ||
        run.activityTaskTokens.some(token => typeof token !== 'string'))) {
      throw new TypeError('Cassandra Worker Heartbeat Group data is invalid');
    }
  }

  async observeTaskQueuePoller(poller: TaskQueuePollerRecord): Promise<void> {
    const namespaceId = uuid(poller.namespaceId);
    if (typeof poller.taskQueue !== 'string' || typeof poller.identity !== 'string' ||
      typeof poller.workerInstanceKey !== 'string' || !Number.isSafeInteger(poller.taskQueueType) ||
      poller.taskQueueType < 0 || poller.taskQueueType > 2_147_483_647 ||
      !Number.isSafeInteger(poller.lastPollTime) || poller.lastPollTime < 0 ||
      poller.targetPollers !== undefined && (!Number.isSafeInteger(poller.targetPollers) || poller.targetPollers < 0) ||
      !Number.isFinite(poller.ratePerSecond) || poller.ratePerSecond < 0 ||
      poller.workerVersionCapabilitiesData !== undefined && !(poller.workerVersionCapabilitiesData instanceof Uint8Array) ||
      poller.deploymentOptionsData !== undefined && !(poller.deploymentOptionsData instanceof Uint8Array)) {
      throw new TypeError('Cassandra Task Queue Poller data is invalid');
    }
    const bucket = bucketFor(poller.taskQueue, pollerBucketCount);
    await this.connection.execute(`INSERT INTO ts_task_queue_pollers_by_namespace_bucket(
      namespace_id, bucket, task_queue, task_queue_type, worker_instance_key, identity, last_poll_time,
      target_pollers, rate_per_second, worker_version_capabilities_data, deployment_options_data
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ${pollerTtlSeconds}`, [
      namespaceId,
      bucket,
      poller.taskQueue,
      poller.taskQueueType,
      poller.workerInstanceKey,
      poller.identity,
      cassandraInt64(poller.lastPollTime, 'task queue poll time'),
      poller.targetPollers ?? 0,
      poller.ratePerSecond,
      poller.workerVersionCapabilitiesData ? Buffer.from(poller.workerVersionCapabilitiesData) : null,
      poller.deploymentOptionsData ? Buffer.from(poller.deploymentOptionsData) : null,
    ]);
  }

  async recordTaskQueuePollerTarget(poller: import('../domain.js').TaskQueuePollerTargetRecord): Promise<void> {
    const namespaceId = uuid(poller.namespaceId);
    if (typeof poller.taskQueue !== 'string' || typeof poller.identity !== 'string' ||
      typeof poller.workerInstanceKey !== 'string' || !Number.isSafeInteger(poller.taskQueueType) ||
      poller.taskQueueType < 0 || poller.taskQueueType > 2_147_483_647 ||
      !Number.isSafeInteger(poller.lastPollTime) || poller.lastPollTime < 0 ||
      !Number.isSafeInteger(poller.targetPollers) || poller.targetPollers < 0 || poller.targetPollers > 2_147_483_647) {
      throw new TypeError('Cassandra Task Queue Poller target is invalid');
    }
    const bucket = bucketFor(poller.taskQueue, pollerBucketCount);
    await this.connection.execute(`UPDATE ts_task_queue_pollers_by_namespace_bucket
      USING TTL ${pollerTtlSeconds} SET identity = ?, last_poll_time = ?, target_pollers = ?
      WHERE namespace_id = ? AND bucket = ? AND task_queue = ? AND task_queue_type = ? AND worker_instance_key = ?`, [
      poller.identity,
      cassandraInt64(poller.lastPollTime, 'task queue poll time'),
      poller.targetPollers,
      namespaceId,
      bucket,
      poller.taskQueue,
      poller.taskQueueType,
      poller.workerInstanceKey,
    ]);
  }

  async getTaskQueuePollerTargetSummary(
    namespaceIdValue: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): Promise<{ totalTargetPollers: number; activePollerCount: number }> {
    const namespaceId = uuid(namespaceIdValue);
    if (typeof taskQueue !== 'string' || !Number.isSafeInteger(taskQueueType) || taskQueueType < 0 ||
      taskQueueType > 2_147_483_647 || !Number.isSafeInteger(sinceTime) || sinceTime < 0) {
      throw new TypeError('Cassandra Task Queue Poller target query is invalid');
    }
    const bucket = bucketFor(taskQueue, pollerBucketCount);
    let totalTargetPollers = 0;
    let activePollerCount = 0;
    await forEachRow<TaskQueuePollerRow>(this.connection, `SELECT last_poll_time, target_pollers
      FROM ts_task_queue_pollers_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND task_queue = ? AND task_queue_type = ?`,
    [namespaceId, bucket, taskQueue, taskQueueType], row => {
      const lastPollTime = safeInteger(row.last_poll_time, 'last poll time');
      const targetPollers = row.target_pollers == null ? 0 : safeInteger(row.target_pollers, 'target pollers');
      if (lastPollTime >= sinceTime && targetPollers > 0) {
        totalTargetPollers += targetPollers;
        activePollerCount++;
      }
    });
    return { totalTargetPollers, activePollerCount };
  }

  async listTaskQueuePollers(
    namespaceIdValue: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): Promise<TaskQueuePollerRecord[]> {
    const namespaceId = uuid(namespaceIdValue);
    if (typeof taskQueue !== 'string' || !Number.isSafeInteger(taskQueueType) || taskQueueType < 0 ||
      taskQueueType > 2_147_483_647 || !Number.isSafeInteger(sinceTime) || sinceTime < 0) {
      throw new TypeError('Cassandra Task Queue Poller query is invalid');
    }
    const bucket = bucketFor(taskQueue, pollerBucketCount);
    const pollers: TaskQueuePollerRecord[] = [];
    await forEachRow<TaskQueuePollerRow>(this.connection, `SELECT * FROM ts_task_queue_pollers_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND task_queue = ? AND task_queue_type = ?`,
    [namespaceId, bucket, taskQueue, taskQueueType], async raw => {
      const poller = pollerRecord(raw);
      if (poller.lastPollTime >= sinceTime) {
        pollers.push(poller);
        return;
      }
      await this.connection.execute(`DELETE FROM ts_task_queue_pollers_by_namespace_bucket
        WHERE namespace_id = ? AND bucket = ? AND task_queue = ? AND task_queue_type = ? AND worker_instance_key = ?
        IF last_poll_time = ? AND identity = ?`, [
        namespaceId, bucket, taskQueue, taskQueueType, poller.workerInstanceKey,
        cassandraInt64(poller.lastPollTime, 'task queue poll time'), poller.identity,
      ], this.connection.conditionalOptions());
    });
    return pollers.sort(comparePollers);
  }

  async deleteTaskQueuePollers(
    namespaceIdValue: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
    workerIdentity: string,
  ): Promise<number> {
    const namespaceId = uuid(namespaceIdValue);
    if (typeof taskQueue !== 'string' || !Number.isSafeInteger(taskQueueType) || taskQueueType < 0 ||
      taskQueueType > 2_147_483_647 || typeof workerInstanceKey !== 'string' || typeof workerIdentity !== 'string') {
      throw new TypeError('Cassandra Task Queue Poller deletion key is invalid');
    }
    const workerKeys = new Set([workerInstanceKey, workerIdentity].filter(Boolean));
    if (workerKeys.size === 0) return 0;
    const bucket = bucketFor(taskQueue, pollerBucketCount);
    let deleted = 0;
    await forEachRow<TaskQueuePollerRow>(this.connection, `SELECT * FROM ts_task_queue_pollers_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND task_queue = ? AND task_queue_type = ?`,
    [namespaceId, bucket, taskQueue, taskQueueType], async raw => {
      const poller = pollerRecord(raw);
      if (!workerKeys.has(poller.workerInstanceKey) && (!workerIdentity || poller.identity !== workerIdentity)) return;
      const result = await this.connection.execute(`DELETE FROM ts_task_queue_pollers_by_namespace_bucket
        WHERE namespace_id = ? AND bucket = ? AND task_queue = ? AND task_queue_type = ? AND worker_instance_key = ?
        IF last_poll_time = ? AND identity = ?`, [
        namespaceId, bucket, taskQueue, taskQueueType, poller.workerInstanceKey,
        cassandraInt64(poller.lastPollTime, 'task queue poll time'), poller.identity,
      ], this.connection.conditionalOptions());
      if (result.wasApplied()) deleted += 1;
    });
    return deleted;
  }

  async getWorkerConfigLayer(
    namespaceIdValue: string,
    resourceId: string,
    workerInstanceKey = '',
  ): Promise<Record<string, unknown>> {
    const namespaceId = uuid(namespaceIdValue);
    if (typeof resourceId !== 'string' || typeof workerInstanceKey !== 'string') {
      throw new TypeError('Cassandra Worker Config key is invalid');
    }
    const result = await this.connection.execute(`SELECT config_json FROM ts_worker_configs_by_resource
      WHERE namespace_id = ? AND resource_id = ? AND worker_instance_key = ?`,
    [namespaceId, resourceId, workerInstanceKey]);
    return result.rows[0] ? parseConfig(result.rows[0].config_json) : {};
  }

  async getWorkerConfig(
    namespaceId: string,
    resourceId: string,
    workerInstanceKey = '',
  ): Promise<Record<string, unknown>> {
    const group = await this.getWorkerConfigLayer(namespaceId, resourceId, '');
    if (!workerInstanceKey) return group;
    const instance = await this.getWorkerConfigLayer(namespaceId, resourceId, workerInstanceKey);
    const result: Record<string, unknown> = { ...group, ...instance };
    for (const field of ['simplePollerBehavior', 'autoscalingPollerBehavior']) {
      const groupBehavior = group[field];
      const instanceBehavior = instance[field];
      if (groupBehavior && instanceBehavior && typeof groupBehavior === 'object' && typeof instanceBehavior === 'object') {
        result[field] = { ...(groupBehavior as Record<string, unknown>), ...(instanceBehavior as Record<string, unknown>) };
      }
    }
    if (instance.pollerBehavior === 'simplePollerBehavior') delete result.autoscalingPollerBehavior;
    else if (instance.pollerBehavior === 'autoscalingPollerBehavior') delete result.simplePollerBehavior;
    else result.pollerBehavior = group.pollerBehavior;
    return result;
  }

  async setWorkerConfig(record: WorkerConfigRecord): Promise<void> {
    const namespaceId = uuid(record.namespaceId);
    if (typeof record.resourceId !== 'string' || typeof record.workerInstanceKey !== 'string' ||
      !Number.isSafeInteger(record.updatedAt) || record.updatedAt < 0) {
      throw new TypeError('Cassandra Worker Config data is invalid');
    }
    if (!record.config || typeof record.config !== 'object' || Array.isArray(record.config)) {
      throw new TypeError('Cassandra Worker Config data must be an object');
    }
    const configJson = JSON.stringify(record.config);
    if (configJson === undefined) throw new TypeError('Cassandra Worker Config data must be JSON serializable');
    await this.connection.execute(`INSERT INTO ts_worker_configs_by_resource(
      namespace_id, resource_id, worker_instance_key, config_json, updated_at
    ) VALUES (?, ?, ?, ?, ?)`, [
      namespaceId, record.resourceId, record.workerInstanceKey, configJson,
      cassandraInt64(record.updatedAt, 'worker config update time'),
    ]);
  }
}
