import { types } from 'cassandra-driver';
import { parseCassandraUuid, requireSafeInteger } from './cassandra-shared.js';
import type {
  WorkerBuildIdPollerRecord,
  WorkerVersioningProjectionOutboxRecord,
  WorkerVersioningProjectionPayload,
} from '../domain.js';
import type { WorkerVersioningRulesRecord } from './store.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';
import { compareStringsOrdinal } from '../string-order.js';

const workerPollerBucketCount = 64;
const projectionWorkBucketCount = 64;

interface VersioningRow {
  namespace_id: unknown;
  task_queue: unknown;
  sets_json: unknown;
  compatibility_updated_at: unknown;
  assignment_rules_json: unknown;
  compatible_redirect_rules_json: unknown;
  conflict_version: unknown;
  updated_at: unknown;
  revision: unknown;
  sent_revision: unknown;
  payload_json: unknown;
  available_at: unknown;
  lease_until: unknown;
  attempts: unknown;
  last_error: unknown;
}

interface WorkerBuildIdPollerRow {
  namespace_id: unknown;
  task_queue: unknown;
  build_id: unknown;
  task_queue_type: unknown;
  worker_instance_key: unknown;
  identity: unknown;
  last_poll_time: unknown;
}

interface ProjectionWorkRow {
  bucket: unknown;
  available_at: unknown;
  namespace_id: unknown;
  task_queue: unknown;
  revision: unknown;
}

interface VersioningState {
  sets: string[][];
  compatibilityUpdatedAt: number;
  assignmentRules: Array<Record<string, unknown>>;
  compatibleRedirectRules: Array<Record<string, unknown>>;
  conflictVersion: number;
  updatedAt: number;
}

function uuid(value: string): types.Uuid {
  return parseCassandraUuid(value, 'Cassandra Worker Versioning namespace ID must be a UUID');
}

function uuidString(value: unknown): string {
  if (typeof value !== 'string' && (!value || typeof value !== 'object' || !('toString' in value))) {
    throw new TypeError('Cassandra Worker Versioning row has an invalid namespace ID');
  }
  return uuid(String(value)).toString();
}

function text(value: unknown, field: string): string {
  if (typeof value !== 'string') throw new TypeError(`Cassandra Worker Versioning ${field} must be a string`);
  return value;
}

function requiredText(value: unknown, field: string): string {
  const result = text(value, field);
  if (!result.trim()) throw new TypeError(`Cassandra Worker Versioning ${field} must not be empty`);
  return result;
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra Worker Versioning ${field} exceeds the safe integer range`,
    `Cassandra Worker Versioning ${field} is missing`);
}

function parseJson(value: unknown, field: string): unknown {
  if (typeof value !== 'string') throw new TypeError(`Cassandra Worker Versioning ${field} must be encoded as JSON text`);
  try {
    return JSON.parse(value) as unknown;
  } catch (error) {
    throw new TypeError(`Cassandra Worker Versioning ${field} contains invalid JSON`, { cause: error });
  }
}

function stringSets(value: unknown, field: string): string[][] {
  if (!Array.isArray(value) || value.some(set => !Array.isArray(set) || set.some(item => typeof item !== 'string'))) {
    throw new TypeError(`Cassandra Worker Versioning ${field} must be an array of string arrays`);
  }
  return value.map(set => [...set] as string[]);
}

function ruleArray(value: unknown, field: string): Array<Record<string, unknown>> {
  if (!Array.isArray(value) || value.some(rule => !rule || typeof rule !== 'object' || Array.isArray(rule))) {
    throw new TypeError(`Cassandra Worker Versioning ${field} must be an array of objects`);
  }
  return value as Array<Record<string, unknown>>;
}

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function bucketFor(value: string, count: number): number {
  let hash = 2_166_136_261;
  for (let index = 0; index < value.length; index++) {
    hash ^= value.charCodeAt(index);
    hash = Math.imul(hash, 16_777_619);
  }
  return (hash >>> 0) % count;
}

function pollerRecord(row: WorkerBuildIdPollerRow): WorkerBuildIdPollerRecord {
  const taskQueueType = safeNumber(row.task_queue_type, 'task queue type');
  const lastPollTime = safeNumber(row.last_poll_time, 'last poll time');
  if (taskQueueType < 0 || taskQueueType > 2_147_483_647 || lastPollTime < 0) {
    throw new RangeError('Cassandra Worker Versioning poller has an invalid queue type or poll time');
  }
  return {
    namespaceId: uuidString(row.namespace_id),
    taskQueue: requiredText(row.task_queue, 'task queue'),
    buildId: requiredText(row.build_id, 'build ID'),
    taskQueueType,
    workerInstanceKey: requiredText(row.worker_instance_key, 'worker instance key'),
    identity: text(row.identity, 'poller identity'),
    lastPollTime,
  };
}

function stateFromRow(row?: VersioningRow): VersioningState {
  if (!row) return {
    sets: [],
    compatibilityUpdatedAt: 0,
    assignmentRules: [],
    compatibleRedirectRules: [],
    conflictVersion: 0,
    updatedAt: 0,
  };
  const sets = stringSets(parseJson(row.sets_json, 'Build ID compatibility'), 'Build ID compatibility');
  const assignmentRules = ruleArray(parseJson(row.assignment_rules_json, 'assignment rules'), 'assignment rules');
  const compatibleRedirectRules = ruleArray(
    parseJson(row.compatible_redirect_rules_json, 'compatible redirect rules'), 'compatible redirect rules',
  );
  const compatibilityUpdatedAt = safeNumber(row.compatibility_updated_at, 'compatibility update time');
  const conflictVersion = safeNumber(row.conflict_version, 'conflict version');
  const updatedAt = safeNumber(row.updated_at, 'rules update time');
  if (compatibilityUpdatedAt < 0 || conflictVersion < 0 || updatedAt < 0) {
    throw new RangeError('Cassandra Worker Versioning row has a negative version or timestamp');
  }
  return { sets, compatibilityUpdatedAt, assignmentRules, compatibleRedirectRules, conflictVersion, updatedAt };
}

function projectionPayload(state: VersioningState): WorkerVersioningProjectionPayload {
  return {
    workerBuildIdCompatibility: state.sets,
    workerBuildIdCompatibilityUpdatedAt: state.compatibilityUpdatedAt,
    assignmentRules: state.assignmentRules,
    compatibleRedirectRules: state.compatibleRedirectRules,
    conflictVersion: state.conflictVersion,
    updatedAt: state.updatedAt,
  };
}

function ruleContainsBuildId(entry: Record<string, unknown>, field: 'sourceBuildId' | 'targetBuildId', buildId: string): boolean {
  const rule = entry.rule;
  return Boolean(rule && typeof rule === 'object' && !Array.isArray(rule) &&
    (rule as Record<string, unknown>)[field] === buildId);
}

function versioningRow(
  namespaceId: types.Uuid,
  taskQueue: string,
  state: VersioningState,
  revision: number,
  sentRevision: number,
  availableAt: number,
  attempts: number,
  lastError: string,
): Omit<VersioningRow, 'revision' | 'sent_revision' | 'available_at' | 'attempts' | 'last_error'> & {
  revision: number;
  sent_revision: number;
  available_at: number;
  lease_until: number;
  attempts: number;
  last_error: string;
} {
  return {
    namespace_id: namespaceId,
    task_queue: taskQueue,
    sets_json: JSON.stringify(state.sets),
    compatibility_updated_at: state.compatibilityUpdatedAt,
    assignment_rules_json: JSON.stringify(state.assignmentRules),
    compatible_redirect_rules_json: JSON.stringify(state.compatibleRedirectRules),
    conflict_version: state.conflictVersion,
    updated_at: state.updatedAt,
    revision,
    sent_revision: sentRevision,
    payload_json: JSON.stringify(projectionPayload(state)),
    available_at: availableAt,
    lease_until: 0,
    attempts,
    last_error: lastError,
  };
}

export class CassandraWorkerVersioningStore {
  constructor(private readonly connection: CassandraConnection) {}

  async getWorkerBuildIdCompatibility(namespaceIdValue: string, taskQueue: string): Promise<string[][]> {
    requiredText(taskQueue, 'task queue');
    return stateFromRow(await this.readRow(uuid(namespaceIdValue), taskQueue)).sets;
  }

  async setWorkerBuildIdCompatibility(
    namespaceIdValue: string,
    taskQueue: string,
    sets: string[][],
    updatedAt: number,
  ): Promise<void> {
    await this.mutateWorkerBuildIdCompatibility(namespaceIdValue, taskQueue, () => sets, updatedAt);
  }

  async mutateWorkerBuildIdCompatibility(
    namespaceIdValue: string,
    taskQueue: string,
    mutate: (sets: string[][]) => string[][],
    updatedAt: number,
  ): Promise<string[][]> {
    const namespaceId = uuid(namespaceIdValue);
    requiredText(taskQueue, 'task queue');
    this.validateTime(updatedAt, 'compatibility update time');
    for (let attempt = 0; attempt < 12; attempt++) {
      const current = await this.readRow(namespaceId, taskQueue);
      const state = stateFromRow(current);
      state.sets = stringSets(mutate(state.sets.map(set => [...set])), 'Build ID compatibility');
      state.compatibilityUpdatedAt = updatedAt;
      const row = this.nextProjectionRow(namespaceId, taskQueue, state, current, Date.now());
      if (await this.persistRow(row, current ? safeNumber(current.revision, 'outbox revision') : undefined)) {
        await this.writeWorkIndex(namespaceId, taskQueue, row.revision, row.available_at);
        return state.sets;
      }
    }
    throw new Error(`Cassandra Worker Versioning compatibility for ${taskQueue} changed during 12 update attempts`);
  }

  async getWorkerVersioningRules(namespaceIdValue: string, taskQueue: string): Promise<WorkerVersioningRulesRecord> {
    requiredText(taskQueue, 'task queue');
    const namespaceId = uuid(namespaceIdValue);
    const state = stateFromRow(await this.readRow(namespaceId, taskQueue));
    return {
      namespaceId: namespaceId.toString(),
      taskQueue,
      assignmentRules: state.assignmentRules,
      compatibleRedirectRules: state.compatibleRedirectRules,
      conflictVersion: state.conflictVersion,
      updatedAt: state.updatedAt,
      workerBuildIdCompatibilityUpdatedAt: state.compatibilityUpdatedAt,
    };
  }

  async updateWorkerVersioningRules(record: WorkerVersioningRulesRecord, expectedVersion: number): Promise<boolean> {
    const namespaceId = uuid(record.namespaceId);
    requiredText(record.taskQueue, 'task queue');
    const assignmentRules = ruleArray(record.assignmentRules, 'assignment rules');
    const compatibleRedirectRules = ruleArray(record.compatibleRedirectRules, 'compatible redirect rules');
    if (!Number.isSafeInteger(expectedVersion) || expectedVersion < 0 ||
      !Number.isSafeInteger(record.conflictVersion) || record.conflictVersion < 0) {
      throw new RangeError('Cassandra Worker Versioning conflict versions must be non-negative safe integers');
    }
    this.validateTime(record.updatedAt, 'rules update time');
    for (let attempt = 0; attempt < 12; attempt++) {
      const current = await this.readRow(namespaceId, record.taskQueue);
      const state = stateFromRow(current);
      if (state.conflictVersion !== expectedVersion) return false;
      state.assignmentRules = assignmentRules;
      state.compatibleRedirectRules = compatibleRedirectRules;
      state.conflictVersion = record.conflictVersion;
      state.updatedAt = record.updatedAt;
      const row = this.nextProjectionRow(namespaceId, record.taskQueue, state, current, Date.now());
      if (await this.persistRow(row, current ? safeNumber(current.revision, 'outbox revision') : undefined)) {
        await this.writeWorkIndex(namespaceId, record.taskQueue, row.revision, row.available_at);
        return true;
      }
    }
    return false;
  }

  async applyReplicatedWorkerVersioningState(
    namespaceIdValue: string,
    taskQueue: string,
    setsValue: string[][],
    compatibilityUpdatedAt: number,
    record: WorkerVersioningRulesRecord,
  ): Promise<void> {
    const namespaceId = uuid(namespaceIdValue);
    requiredText(taskQueue, 'task queue');
    if (uuid(record.namespaceId).toString() !== namespaceId.toString() || record.taskQueue !== taskQueue) {
      throw new TypeError('Replicated worker versioning state has a mismatched namespace or task queue');
    }
    const sets = stringSets(setsValue, 'Build ID compatibility');
    const assignmentRules = ruleArray(record.assignmentRules, 'assignment rules');
    const compatibleRedirectRules = ruleArray(record.compatibleRedirectRules, 'compatible redirect rules');
    if (!Number.isSafeInteger(record.conflictVersion) || record.conflictVersion < 0) {
      throw new RangeError('Cassandra Worker Versioning conflict version must be non-negative and safe');
    }
    this.validateTime(compatibilityUpdatedAt, 'compatibility update time');
    this.validateTime(record.updatedAt, 'rules update time');

    for (let attempt = 0; attempt < 12; attempt++) {
      const current = await this.readRow(namespaceId, taskQueue);
      const state = stateFromRow(current);
      state.sets = sets;
      state.compatibilityUpdatedAt = compatibilityUpdatedAt;
      state.assignmentRules = assignmentRules;
      state.compatibleRedirectRules = compatibleRedirectRules;
      state.conflictVersion = record.conflictVersion;
      state.updatedAt = record.updatedAt;
      const row = this.nextProjectionRow(namespaceId, taskQueue, state, current, Date.now());
      if (await this.persistRow(row, current ? safeNumber(current.revision, 'outbox revision') : undefined)) {
        await this.writeWorkIndex(namespaceId, taskQueue, row.revision, row.available_at);
        return;
      }
    }
    throw new Error(`Replicated worker versioning state for ${taskQueue} changed during 12 update attempts`);
  }

  async observeWorkerBuildIdPoller(record: WorkerBuildIdPollerRecord): Promise<void> {
    const namespaceId = uuid(record.namespaceId);
    requiredText(record.taskQueue, 'task queue');
    requiredText(record.buildId, 'build ID');
    requiredText(record.workerInstanceKey, 'worker instance key');
    text(record.identity, 'poller identity');
    if (!Number.isSafeInteger(record.taskQueueType) || record.taskQueueType < 0 || record.taskQueueType > 2_147_483_647) {
      throw new RangeError('Cassandra Worker Versioning task queue type must be a non-negative int32');
    }
    this.validateTime(record.lastPollTime, 'poller last poll time');
    const bucket = bucketFor(record.taskQueue, workerPollerBucketCount);
    await this.connection.execute(`INSERT INTO ts_worker_build_id_pollers_by_namespace_bucket(
      namespace_id, bucket, task_queue, build_id, task_queue_type, worker_instance_key, identity, last_poll_time
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [
      namespaceId, bucket, record.taskQueue, record.buildId, record.taskQueueType, record.workerInstanceKey,
      record.identity, cassandraInt64(record.lastPollTime, 'worker build ID poller last poll time'),
    ]);
  }

  async listWorkerBuildIdPollers(
    namespaceIdValue: string,
    taskQueue?: string,
    buildId?: string,
  ): Promise<WorkerBuildIdPollerRecord[]> {
    const namespaceId = uuid(namespaceIdValue);
    if (taskQueue !== undefined) requiredText(taskQueue, 'task queue');
    if (buildId !== undefined) requiredText(buildId, 'build ID');
    const buckets = taskQueue === undefined
      ? Array.from({ length: workerPollerBucketCount }, (_, bucket) => bucket)
      : [bucketFor(taskQueue, workerPollerBucketCount)];
    const pollers: WorkerBuildIdPollerRecord[] = [];
    for (const bucket of buckets) {
      const query = taskQueue === undefined
        ? 'SELECT * FROM ts_worker_build_id_pollers_by_namespace_bucket WHERE namespace_id = ? AND bucket = ?'
        : `SELECT * FROM ts_worker_build_id_pollers_by_namespace_bucket
          WHERE namespace_id = ? AND bucket = ? AND task_queue = ?`;
      const parameters = taskQueue === undefined ? [namespaceId, bucket] : [namespaceId, bucket, taskQueue];
      for await (const row of this.scan<WorkerBuildIdPollerRow>(query, parameters)) {
        if (buildId === undefined || row.build_id === buildId) pollers.push(pollerRecord(row));
      }
    }
    return pollers.sort((left, right) =>
      compareText(left.taskQueue, right.taskQueue) || compareText(left.buildId, right.buildId) ||
      left.taskQueueType - right.taskQueueType || compareText(left.workerInstanceKey, right.workerInstanceKey));
  }

  async hasWorkerBuildIdPoller(namespaceIdValue: string, taskQueue: string, buildId: string): Promise<boolean> {
    const namespaceId = uuid(namespaceIdValue);
    requiredText(taskQueue, 'task queue');
    requiredText(buildId, 'build ID');
    const bucket = bucketFor(taskQueue, workerPollerBucketCount);
    const result = await this.connection.execute(`SELECT task_queue FROM ts_worker_build_id_pollers_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND task_queue = ? AND build_id = ? LIMIT 1`,
    [namespaceId, bucket, taskQueue, buildId]);
    return result.rows.length > 0;
  }

  async listWorkerBuildIdTaskQueues(namespaceIdValue: string, buildId: string): Promise<string[]> {
    const namespaceId = uuid(namespaceIdValue);
    requiredText(buildId, 'build ID');
    const taskQueues = new Set<string>();
    for (let bucket = 0; bucket < workerPollerBucketCount; bucket++) {
      for await (const row of this.scan<WorkerBuildIdPollerRow>(`SELECT * FROM ts_worker_build_id_pollers_by_namespace_bucket
        WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket])) {
        if (row.build_id === buildId) taskQueues.add(pollerRecord(row).taskQueue);
      }
    }
    for (const taskQueue of await this.listWorkerBuildIdVersioningTaskQueues(namespaceId.toString(), buildId)) {
      taskQueues.add(taskQueue);
    }
    return [...taskQueues].sort(compareStringsOrdinal);
  }

  async listWorkerBuildIdVersioningTaskQueues(namespaceIdValue: string, buildId: string): Promise<string[]> {
    const namespaceId = uuid(namespaceIdValue);
    requiredText(buildId, 'build ID');
    const taskQueues = new Set<string>();
    for await (const row of this.scan<VersioningRow>(`SELECT * FROM ts_worker_versioning_by_queue
      WHERE namespace_id = ?`, [namespaceId])) {
      const taskQueue = requiredText(row.task_queue, 'task queue');
      const state = stateFromRow(row);
      if (state.sets.some(set => set.includes(buildId)) ||
        state.assignmentRules.some(entry => ruleContainsBuildId(entry, 'targetBuildId', buildId)) ||
        state.compatibleRedirectRules.some(entry => ruleContainsBuildId(entry, 'sourceBuildId', buildId) ||
          ruleContainsBuildId(entry, 'targetBuildId', buildId))) {
        taskQueues.add(taskQueue);
      }
    }
    return [...taskQueues].sort(compareStringsOrdinal);
  }

  async initializeProjectionOutbox(namespaceIds: readonly string[]): Promise<void> {
    for (const namespaceIdValue of namespaceIds) {
      const namespaceId = uuid(namespaceIdValue);
      for await (const row of this.scan<VersioningRow>(`SELECT * FROM ts_worker_versioning_by_queue
        WHERE namespace_id = ?`, [namespaceId])) {
        const revision = safeNumber(row.revision, 'outbox revision');
        if (safeNumber(row.sent_revision, 'outbox sent revision') >= revision) continue;
        const availableAt = Math.max(
          safeNumber(row.available_at, 'outbox availability time'), safeNumber(row.lease_until, 'outbox lease time'),
        );
        await this.writeWorkIndex(namespaceId, requiredText(row.task_queue, 'task queue'), revision, availableAt);
      }
    }
  }

  async claimWorkerVersioningProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
    withNamespaceReadLock?: <T>(namespaceId: string, operation: () => Promise<T>) => Promise<T>,
  ): Promise<WorkerVersioningProjectionOutboxRecord[]> {
    this.validateTime(now, 'outbox claim time');
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1 || now + leaseMs > Number.MAX_SAFE_INTEGER) {
      throw new RangeError('Cassandra Worker Versioning outbox lease must be a positive safe duration');
    }
    if (!Number.isSafeInteger(limit) || limit < 1) throw new RangeError('Cassandra Worker Versioning outbox limit must be positive');
    const items: WorkerVersioningProjectionOutboxRecord[] = [];
    const leaseUntil = now + leaseMs;
    for (let bucket = 0; bucket < projectionWorkBucketCount && items.length < limit; bucket++) {
      const query = 'SELECT * FROM ts_worker_versioning_projection_work WHERE bucket = ? AND available_at <= ?';
      for await (const row of this.scan<ProjectionWorkRow>(query,
        [bucket, cassandraInt64(now, 'outbox claim time')], Math.min(100, Math.max(1, limit - items.length)))) {
        const namespaceId = uuidString(row.namespace_id);
        const claim = (): Promise<WorkerVersioningProjectionOutboxRecord | undefined> =>
          this.claimIndexedWork(row, now, leaseUntil);
        const item = withNamespaceReadLock
          ? await withNamespaceReadLock(namespaceId, claim)
          : await claim();
        if (item) items.push(item);
        if (items.length >= limit) break;
      }
    }
    return items;
  }

  async completeWorkerVersioningProjectionOutbox(
    namespaceIdValue: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    undeliverableError?: string,
  ): Promise<boolean> {
    const namespaceId = uuid(namespaceIdValue);
    requiredText(taskQueue, 'task queue');
    if (!Number.isSafeInteger(revision) || revision < 1) throw new RangeError('Cassandra Worker Versioning outbox revision must be positive');
    const current = await this.readRow(namespaceId, taskQueue);
    if (!current) return false;
    const currentRevision = safeNumber(current.revision, 'outbox revision');
    const sentRevision = safeNumber(current.sent_revision, 'outbox sent revision');
    const currentLeaseUntil = safeNumber(current.lease_until, 'outbox lease time');
    if (currentRevision < revision || currentLeaseUntil !== leaseUntil) return false;
    const updated = await this.connection.execute(`UPDATE ts_worker_versioning_by_queue
      SET sent_revision = ?, lease_until = 0, last_error = ?
      WHERE namespace_id = ? AND task_queue = ? IF revision = ? AND sent_revision = ? AND lease_until = ?`, [
      cassandraInt64(Math.max(sentRevision, revision), 'outbox sent revision'), undeliverableError?.slice(0, 2_000) ?? '',
      namespaceId, taskQueue,
      cassandraInt64(currentRevision, 'outbox revision'), cassandraInt64(sentRevision, 'outbox sent revision'),
      cassandraInt64(leaseUntil, 'outbox lease time'),
    ], this.connection.conditionalOptions());
    return updated.wasApplied();
  }

  async retryWorkerVersioningProjectionOutbox(
    namespaceIdValue: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    const namespaceId = uuid(namespaceIdValue);
    requiredText(taskQueue, 'task queue');
    if (!Number.isSafeInteger(revision) || revision < 1) throw new RangeError('Cassandra Worker Versioning outbox revision must be positive');
    this.validateTime(availableAt, 'outbox retry time');
    const current = await this.readRow(namespaceId, taskQueue);
    if (!current || safeNumber(current.revision, 'outbox revision') !== revision ||
      safeNumber(current.lease_until, 'outbox lease time') !== leaseUntil) return false;
    const attempts = safeNumber(current.attempts, 'outbox attempts');
    if (attempts < 0 || attempts >= 2_147_483_647) throw new RangeError('Cassandra Worker Versioning outbox attempts are out of range');
    const updated = await this.connection.execute(`UPDATE ts_worker_versioning_by_queue SET
      attempts = ?, available_at = ?, lease_until = 0, last_error = ?
      WHERE namespace_id = ? AND task_queue = ? IF revision = ? AND attempts = ? AND lease_until = ?`, [
      attempts + 1, cassandraInt64(availableAt, 'outbox retry time'), error.slice(0, 2_000), namespaceId, taskQueue,
      cassandraInt64(revision, 'outbox revision'), attempts, cassandraInt64(leaseUntil, 'outbox lease time'),
    ], this.connection.conditionalOptions());
    if (!updated.wasApplied()) return false;
    await this.writeWorkIndex(namespaceId, taskQueue, revision, availableAt);
    return true;
  }

  private nextProjectionRow(
    namespaceId: types.Uuid,
    taskQueue: string,
    state: VersioningState,
    current: VersioningRow | undefined,
    availableAt: number,
  ): ReturnType<typeof versioningRow> {
    const revision = current ? safeNumber(current.revision, 'outbox revision') + 1 : 1;
    if (!Number.isSafeInteger(revision) || revision < 1) throw new RangeError('Cassandra Worker Versioning outbox revision is out of range');
    return versioningRow(
      namespaceId, taskQueue, state, revision,
      current ? safeNumber(current.sent_revision, 'outbox sent revision') : 0,
      availableAt, 0, '',
    );
  }

  private async persistRow(row: ReturnType<typeof versioningRow>, expectedRevision?: number): Promise<boolean> {
    const values = [
      text(row.sets_json, 'compatibility JSON'), cassandraInt64(row.compatibility_updated_at, 'compatibility update time'),
      text(row.assignment_rules_json, 'assignment rules JSON'), text(row.compatible_redirect_rules_json, 'redirect rules JSON'),
      cassandraInt64(row.conflict_version, 'conflict version'), cassandraInt64(row.updated_at, 'rules update time'),
      cassandraInt64(row.revision, 'projection revision'), cassandraInt64(row.sent_revision, 'sent revision'),
      text(row.payload_json, 'projection payload'), cassandraInt64(row.available_at, 'projection availability time'),
      cassandraInt64(row.lease_until, 'projection lease time'), safeNumber(row.attempts, 'outbox attempts'),
      text(row.last_error, 'outbox last error'),
    ];
    if (expectedRevision === undefined) {
      const result = await this.connection.execute(`INSERT INTO ts_worker_versioning_by_queue(
        namespace_id, task_queue, sets_json, compatibility_updated_at, assignment_rules_json,
        compatible_redirect_rules_json, conflict_version, updated_at, revision, sent_revision,
        payload_json, available_at, lease_until, attempts, last_error
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
        row.namespace_id, row.task_queue, ...values,
      ], this.connection.conditionalOptions());
      return result.wasApplied();
    }
    const result = await this.connection.execute(`UPDATE ts_worker_versioning_by_queue SET
      sets_json = ?, compatibility_updated_at = ?, assignment_rules_json = ?, compatible_redirect_rules_json = ?,
      conflict_version = ?, updated_at = ?, revision = ?, sent_revision = ?, payload_json = ?, available_at = ?,
      lease_until = ?, attempts = ?, last_error = ?
      WHERE namespace_id = ? AND task_queue = ? IF revision = ?`, [
      ...values, row.namespace_id, row.task_queue, cassandraInt64(expectedRevision, 'expected outbox revision'),
    ], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  private async readRow(namespaceId: types.Uuid, taskQueue: string): Promise<VersioningRow | undefined> {
    const result = await this.connection.execute(`SELECT * FROM ts_worker_versioning_by_queue
      WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, taskQueue]);
    return result.rows[0] as unknown as VersioningRow | undefined;
  }

  private async claimIndexedWork(
    rawIndex: ProjectionWorkRow,
    now: number,
    leaseUntil: number,
  ): Promise<WorkerVersioningProjectionOutboxRecord | undefined> {
    const bucket = safeNumber(rawIndex.bucket, 'outbox work bucket');
    const availableAt = safeNumber(rawIndex.available_at, 'outbox work availability time');
    const namespaceIdValue = uuidString(rawIndex.namespace_id);
    const namespaceId = uuid(namespaceIdValue);
    const taskQueue = requiredText(rawIndex.task_queue, 'outbox task queue');
    const indexedRevision = safeNumber(rawIndex.revision, 'outbox work revision');
    const current = await this.readRow(namespaceId, taskQueue);
    if (!current) {
      await this.deleteWorkIndex(bucket, availableAt, namespaceId, taskQueue, indexedRevision);
      return undefined;
    }
    const revision = safeNumber(current.revision, 'outbox revision');
    const sentRevision = safeNumber(current.sent_revision, 'outbox sent revision');
    const currentAvailableAt = safeNumber(current.available_at, 'outbox availability time');
    const currentLeaseUntil = safeNumber(current.lease_until, 'outbox lease time');
    if (sentRevision >= revision) {
      await this.deleteWorkIndex(bucket, availableAt, namespaceId, taskQueue, indexedRevision);
      return undefined;
    }
    if (revision !== indexedRevision || currentAvailableAt !== availableAt) {
      await this.writeWorkIndex(namespaceId, taskQueue, revision, Math.max(currentAvailableAt, currentLeaseUntil));
      await this.deleteWorkIndex(bucket, availableAt, namespaceId, taskQueue, indexedRevision);
      if (currentAvailableAt > now || currentLeaseUntil > now) return undefined;
    }
    if (currentLeaseUntil > now) {
      await this.writeWorkIndex(namespaceId, taskQueue, revision, currentLeaseUntil);
      await this.deleteWorkIndex(bucket, availableAt, namespaceId, taskQueue, indexedRevision);
      return undefined;
    }
    if (currentAvailableAt > now) {
      await this.writeWorkIndex(namespaceId, taskQueue, revision, currentAvailableAt);
      await this.deleteWorkIndex(bucket, availableAt, namespaceId, taskQueue, indexedRevision);
      return undefined;
    }
    if (typeof current.payload_json !== 'string' || !Number.isSafeInteger(leaseUntil)) {
      throw new TypeError('Cassandra Worker Versioning projection outbox row has invalid payload or lease');
    }
    const claimed = await this.connection.execute(`UPDATE ts_worker_versioning_by_queue SET lease_until = ?
      WHERE namespace_id = ? AND task_queue = ? IF revision = ? AND sent_revision = ?
        AND available_at = ? AND lease_until = ?`, [
      cassandraInt64(leaseUntil, 'outbox lease time'), namespaceId, taskQueue,
      cassandraInt64(revision, 'outbox revision'), cassandraInt64(sentRevision, 'outbox sent revision'),
      cassandraInt64(currentAvailableAt, 'outbox availability time'), cassandraInt64(currentLeaseUntil, 'outbox lease time'),
    ], this.connection.conditionalOptions());
    if (!claimed.wasApplied()) return undefined;
    await this.writeWorkIndex(namespaceId, taskQueue, revision, leaseUntil);
    await this.deleteWorkIndex(bucket, availableAt, namespaceId, taskQueue, indexedRevision);
    return {
      namespaceId: namespaceIdValue,
      taskQueue,
      revision,
      attempts: safeNumber(current.attempts, 'outbox attempts'),
      payloadJson: current.payload_json,
      leaseUntil,
    };
  }

  private async writeWorkIndex(
    namespaceId: types.Uuid,
    taskQueue: string,
    revision: number,
    availableAt: number,
  ): Promise<void> {
    const bucket = bucketFor(`${namespaceId.toString()}\0${taskQueue}`, projectionWorkBucketCount);
    await this.connection.execute(`INSERT INTO ts_worker_versioning_projection_work(
      bucket, available_at, namespace_id, task_queue, revision
    ) VALUES (?, ?, ?, ?, ?)`, [
      bucket, cassandraInt64(availableAt, 'projection work availability time'), namespaceId, taskQueue,
      cassandraInt64(revision, 'projection work revision'),
    ]);
  }

  private async deleteWorkIndex(
    bucket: number,
    availableAt: number,
    namespaceId: types.Uuid,
    taskQueue: string,
    revision: number,
  ): Promise<void> {
    await this.connection.execute(`DELETE FROM ts_worker_versioning_projection_work
      WHERE bucket = ? AND available_at = ? AND namespace_id = ? AND task_queue = ? AND revision = ?`, [
      bucket, cassandraInt64(availableAt, 'projection work availability time'), namespaceId, taskQueue,
      cassandraInt64(revision, 'projection work revision'),
    ]);
  }

  private async *scan<Row>(query: string, parameters: readonly unknown[], fetchSize = 200): AsyncGenerator<Row> {
    let pageState: Buffer | undefined;
    do {
      const result = await this.connection.execute(query, parameters, {
        fetchSize,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of result.rows) yield row as unknown as Row;
      pageState = result.pageState?.length ? Buffer.from(result.pageState, 'hex') : undefined;
    } while (pageState);
  }

  private validateTime(value: number, field: string): void {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new RangeError(`Cassandra Worker Versioning ${field} must be a non-negative safe integer`);
    }
  }
}
