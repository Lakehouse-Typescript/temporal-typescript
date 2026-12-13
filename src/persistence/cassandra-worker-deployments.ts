import { types } from 'cassandra-driver';
import { parseCassandraUuid, requireSafeInteger } from './cassandra-shared.js';
import type {
  NamespaceRecord,
  WorkerDeploymentPollerRecord,
  WorkerDeploymentRecord,
  WorkerDeploymentVersionRecord,
} from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import type { WorkerDeploymentListCursor, WorkerDeploymentListPage } from './store.js';

interface WorkerDeploymentRow {
  namespace_id: unknown;
  deployment_name: unknown;
  info_data: unknown;
  conflict_version: unknown;
  create_request_id: unknown;
  created_at: unknown;
  deleted: unknown;
}

interface WorkerDeploymentVersionRow {
  namespace_id: unknown;
  deployment_name: unknown;
  build_id: unknown;
  info_data: unknown;
  create_request_id: unknown;
  deployment_create_request_id: unknown;
  created_at: unknown;
}

interface WorkerDeploymentPollerRow {
  namespace_id: unknown;
  deployment_name: unknown;
  build_id: unknown;
  task_queue: unknown;
  task_queue_type: unknown;
  worker_instance_key: unknown;
  identity: unknown;
  deployment_create_request_id: unknown;
  last_poll_time: unknown;
}

const workerDeploymentPollerQueueIndexMigrationId = 'worker-deployment-poller-queue-index-v1';
const workerDeploymentPollerQueueBucketCount = 16;
const workerDeploymentPollerQueueReadConcurrency = 8;
/** Bounds how often a create re-claims a name that concurrent deletes keep tombstoning. */
const maxCreateAttempts = 5;

function uuid(value: string): types.Uuid {
  return parseCassandraUuid(value, 'Cassandra Worker Deployment namespace ID must be a UUID');
}

function uuidString(value: unknown): string {
  if (typeof value !== 'string' && (!value || typeof value !== 'object' || !('toString' in value))) {
    throw new TypeError('Cassandra Worker Deployment row has an invalid namespace ID');
  }
  return uuid(String(value)).toString();
}

function stringValue(value: unknown, field: string): string {
  if (typeof value !== 'string') throw new TypeError(`Cassandra Worker Deployment ${field} must be a string`);
  return value;
}

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function pollerQueueBucket(workerInstanceKey: string): number {
  let hash = 2_166_136_261;
  for (let index = 0; index < workerInstanceKey.length; index++) {
    hash ^= workerInstanceKey.charCodeAt(index);
    hash = Math.imul(hash, 16_777_619);
  }
  return (hash >>> 0) % workerDeploymentPollerQueueBucketCount;
}

function nonEmptyString(value: unknown, field: string): string {
  const parsed = stringValue(value, field);
  if (!parsed.trim()) throw new TypeError(`Cassandra Worker Deployment ${field} must not be empty`);
  return parsed;
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra Worker Deployment ${field} exceeds the safe integer range`,
    `Cassandra Worker Deployment ${field} is missing`);
}

function bytes(value: unknown, field: string): Uint8Array {
  if (!(value instanceof Uint8Array)) throw new TypeError(`Cassandra Worker Deployment ${field} must be bytes`);
  return new Uint8Array(value);
}

function deploymentRecord(row: WorkerDeploymentRow): WorkerDeploymentRecord {
  const conflictVersion = safeNumber(row.conflict_version, 'conflict version');
  const createdAt = safeNumber(row.created_at, 'creation time');
  if (conflictVersion < 0 || createdAt < 0 || typeof row.deleted !== 'boolean') {
    throw new RangeError('Cassandra Worker Deployment row has an invalid version, timestamp, or deletion state');
  }
  return {
    namespaceId: uuidString(row.namespace_id),
    name: nonEmptyString(row.deployment_name, 'name'),
    infoData: bytes(row.info_data, 'info data'),
    conflictVersion,
    createRequestId: stringValue(row.create_request_id, 'create request ID'),
    createdAt,
  };
}

function deploymentVersionRecord(row: WorkerDeploymentVersionRow): WorkerDeploymentVersionRecord {
  const createdAt = safeNumber(row.created_at, 'version creation time');
  if (createdAt < 0) throw new RangeError('Cassandra Worker Deployment version creation time must not be negative');
  return {
    namespaceId: uuidString(row.namespace_id),
    deploymentName: nonEmptyString(row.deployment_name, 'name'),
    buildId: nonEmptyString(row.build_id, 'build ID'),
    infoData: bytes(row.info_data, 'version info data'),
    createRequestId: stringValue(row.create_request_id, 'version create request ID'),
    createdAt,
  };
}

function pollerRecord(row: WorkerDeploymentPollerRow): WorkerDeploymentPollerRecord {
  const taskQueueType = safeNumber(row.task_queue_type, 'poller task queue type');
  const lastPollTime = safeNumber(row.last_poll_time, 'poller last poll time');
  if (taskQueueType < 0 || taskQueueType > 2_147_483_647 || lastPollTime < 0) {
    throw new RangeError('Cassandra Worker Deployment poller has an invalid queue type or poll time');
  }
  return {
    namespaceId: uuidString(row.namespace_id),
    deploymentName: nonEmptyString(row.deployment_name, 'name'),
    buildId: nonEmptyString(row.build_id, 'build ID'),
    taskQueue: nonEmptyString(row.task_queue, 'poller task queue'),
    taskQueueType,
    workerInstanceKey: nonEmptyString(row.worker_instance_key, 'worker instance key'),
    identity: stringValue(row.identity, 'poller identity'),
    lastPollTime,
  };
}

function validateDeployment(record: WorkerDeploymentRecord): void {
  uuid(record.namespaceId);
  nonEmptyString(record.name, 'name');
  if (!(record.infoData instanceof Uint8Array)) throw new TypeError('Cassandra Worker Deployment info data must be bytes');
  if (!Number.isSafeInteger(record.conflictVersion) || record.conflictVersion < 0) {
    throw new RangeError('Cassandra Worker Deployment conflict version must be a non-negative safe integer');
  }
  stringValue(record.createRequestId, 'create request ID');
  if (!Number.isSafeInteger(record.createdAt) || record.createdAt < 0) {
    throw new RangeError('Cassandra Worker Deployment creation time must be a non-negative safe integer');
  }
}

function validateVersion(record: WorkerDeploymentVersionRecord): void {
  uuid(record.namespaceId);
  nonEmptyString(record.deploymentName, 'name');
  nonEmptyString(record.buildId, 'build ID');
  if (!(record.infoData instanceof Uint8Array)) throw new TypeError('Cassandra Worker Deployment version info data must be bytes');
  stringValue(record.createRequestId, 'version create request ID');
  if (!Number.isSafeInteger(record.createdAt) || record.createdAt < 0) {
    throw new RangeError('Cassandra Worker Deployment version creation time must be a non-negative safe integer');
  }
}

function validatePoller(record: WorkerDeploymentPollerRecord): void {
  uuid(record.namespaceId);
  nonEmptyString(record.deploymentName, 'name');
  nonEmptyString(record.buildId, 'build ID');
  nonEmptyString(record.taskQueue, 'poller task queue');
  if (!Number.isSafeInteger(record.taskQueueType) || record.taskQueueType < 0 || record.taskQueueType > 2_147_483_647) {
    throw new RangeError('Cassandra Worker Deployment poller task queue type must be a non-negative int32');
  }
  nonEmptyString(record.workerInstanceKey, 'worker instance key');
  stringValue(record.identity, 'poller identity');
  if (!Number.isSafeInteger(record.lastPollTime) || record.lastPollTime < 0) {
    throw new RangeError('Cassandra Worker Deployment poll time must be a non-negative safe integer');
  }
}

export class CassandraWorkerDeploymentStore {
  constructor(private readonly connection: CassandraConnection) {}

  async createWorkerDeployment(record: WorkerDeploymentRecord): Promise<boolean> {
    validateDeployment(record);
    const namespaceId = uuid(record.namespaceId);
    for (let attempt = 0; attempt < maxCreateAttempts; attempt++) {
      const result = await this.connection.execute(`INSERT INTO ts_worker_deployments_by_namespace(
        namespace_id, deployment_name, info_data, conflict_version, create_request_id, created_at, deleted
      ) VALUES (?, ?, ?, ?, ?, ?, false) IF NOT EXISTS`, [
        namespaceId, record.name, Buffer.from(record.infoData),
        cassandraInt64(record.conflictVersion, 'worker deployment conflict version'), record.createRequestId,
        cassandraInt64(record.createdAt, 'worker deployment creation time'),
      ], this.connection.conditionalOptions());
      if (result.wasApplied()) return true;
      const existing = await this.readDeploymentRow(record.namespaceId, record.name);
      if (existing && existing.deleted !== true) return false;
      // A delete that crashed after writing its tombstone still occupies the name while readers already
      // report it as gone: finish that delete (its versions and pollers too), then claim the name again.
      if (existing) {
        await this.finishDeploymentDelete(namespaceId, record.name,
          stringValue(existing.create_request_id, 'create request ID'));
      }
    }
    throw new Error(`Cassandra Worker Deployment ${record.name} kept changing while it was being created`);
  }

  async getWorkerDeployment(namespaceIdValue: string, name: string): Promise<WorkerDeploymentRecord | undefined> {
    const row = await this.readDeploymentRow(namespaceIdValue, name);
    if (!row || row.deleted === true) return undefined;
    return deploymentRecord(row);
  }

  async listWorkerDeployments(
    namespaceIdValue: string,
    pageSize: number,
    offset: number,
  ): Promise<WorkerDeploymentRecord[]> {
    this.validatePage(pageSize, offset);
    if (pageSize === 0) return [];
    const namespaceId = uuid(namespaceIdValue);
    const records: WorkerDeploymentRecord[] = [];
    let skipped = 0;
    for await (const rawRow of this.scan<WorkerDeploymentRow>(
      'SELECT * FROM ts_worker_deployments_by_namespace WHERE namespace_id = ?', [namespaceId],
      Math.min(500, pageSize),
    )) {
      if (rawRow.deleted === true) continue;
      if (skipped < offset) {
        skipped++;
        continue;
      }
      records.push(deploymentRecord(rawRow));
      if (records.length >= pageSize) break;
    }
    return records;
  }

  async listWorkerDeploymentsPage(
    namespaceIdValue: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): Promise<WorkerDeploymentListPage> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000 ||
      (cursor !== undefined && (!cursor.deploymentName || typeof cursor.deploymentName !== 'string'))) {
      throw new RangeError('Cassandra Worker Deployment page size or cursor is invalid');
    }
    const namespaceId = uuid(namespaceIdValue);
    const query = cursor
      ? 'SELECT * FROM ts_worker_deployments_by_namespace WHERE namespace_id = ? AND deployment_name > ?'
      : 'SELECT * FROM ts_worker_deployments_by_namespace WHERE namespace_id = ?';
    const parameters = cursor ? [namespaceId, cursor.deploymentName] : [namespaceId];
    const records: WorkerDeploymentRecord[] = [];
    for await (const row of this.scan<WorkerDeploymentRow>(query, parameters, Math.min(500, pageSize + 1))) {
      if (row.deleted === true) continue;
      records.push(deploymentRecord(row));
      if (records.length > pageSize) break;
    }
    const hasMore = records.length > pageSize;
    const selected = records.slice(0, pageSize);
    const nextCursor = hasMore && selected.length ? { deploymentName: selected.at(-1)!.name } : undefined;
    return { records: selected, hasMore, ...(nextCursor ? { nextCursor } : {}) };
  }

  async countWorkerDeployments(namespaceIdValue: string): Promise<number> {
    const namespaceId = uuid(namespaceIdValue);
    let count = 0;
    for await (const row of this.scan<WorkerDeploymentRow>(
      'SELECT * FROM ts_worker_deployments_by_namespace WHERE namespace_id = ?', [namespaceId],
    )) {
      if (row.deleted !== true) count++;
    }
    return count;
  }

  async updateWorkerDeployment(
    record: WorkerDeploymentRecord,
    expectedConflictVersion: number,
  ): Promise<boolean> {
    validateDeployment(record);
    if (!Number.isSafeInteger(expectedConflictVersion) || expectedConflictVersion < 0) {
      throw new RangeError('Cassandra Worker Deployment expected conflict version must be a non-negative safe integer');
    }
    const result = await this.connection.execute(`UPDATE ts_worker_deployments_by_namespace
      SET info_data = ?, conflict_version = ? WHERE namespace_id = ? AND deployment_name = ?
      IF conflict_version = ? AND deleted = false`, [
      Buffer.from(record.infoData), cassandraInt64(record.conflictVersion, 'worker deployment conflict version'),
      uuid(record.namespaceId), record.name,
      cassandraInt64(expectedConflictVersion, 'expected worker deployment conflict version'),
    ], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  async deleteWorkerDeployment(namespaceIdValue: string, name: string): Promise<boolean> {
    const namespaceId = uuid(namespaceIdValue);
    const existing = await this.readDeploymentRow(namespaceIdValue, name);
    if (!existing) return false;
    const record = deploymentRecord(existing);
    const generation = record.createRequestId;

    let tombstonedHere = false;
    if (existing.deleted !== true) {
      const marked = await this.connection.execute(`UPDATE ts_worker_deployments_by_namespace SET deleted = true
        WHERE namespace_id = ? AND deployment_name = ? IF deleted = false AND conflict_version = ?
        AND create_request_id = ?`, [
        namespaceId, name, cassandraInt64(record.conflictVersion, 'worker deployment conflict version'), generation,
      ], this.connection.conditionalOptions());
      tombstonedHere = marked.wasApplied();
      if (!tombstonedHere) {
        const latest = await this.readDeploymentRow(namespaceIdValue, name);
        if (latest?.deleted !== true || latest.create_request_id !== generation) return false;
      }
    }
    // A create of the same name finishes a tombstoned delete itself, so the tombstone may already be gone;
    // the delete that wrote it has still taken effect.
    return await this.finishDeploymentDelete(namespaceId, name, generation) || tombstonedHere;
  }

  /**
   * Removes the versions and pollers of a tombstoned deployment generation, then the tombstone itself.
   * Every step is conditional on the generation, so it is safe to repeat after a crash and never
   * touches a deployment that was re-created under the same name.
   */
  private async finishDeploymentDelete(namespaceId: types.Uuid, name: string, generation: string): Promise<boolean> {
    const versions: Array<Pick<WorkerDeploymentVersionRow, 'build_id' | 'deployment_create_request_id'>> = [];
    for await (const version of this.scan<Pick<WorkerDeploymentVersionRow,
      'build_id' | 'deployment_create_request_id'>>(`SELECT build_id, deployment_create_request_id
      FROM ts_worker_deployment_versions_by_deployment WHERE namespace_id = ? AND deployment_name = ?`,
    [namespaceId, name])) {
      if (version.deployment_create_request_id === generation) versions.push(version);
    }
    for (const version of versions) {
      const buildId = nonEmptyString(version.build_id, 'build ID');
      await this.deletePollersForGeneration(namespaceId, name, buildId, generation);
      await this.deleteVersionRow(namespaceId, name, buildId, generation);
    }

    const removed = await this.connection.execute(`DELETE FROM ts_worker_deployments_by_namespace
      WHERE namespace_id = ? AND deployment_name = ? IF deleted = true AND create_request_id = ?`,
    [namespaceId, name, generation], this.connection.conditionalOptions());
    return removed.wasApplied();
  }

  async createWorkerDeploymentVersion(record: WorkerDeploymentVersionRecord): Promise<boolean> {
    validateVersion(record);
    const deployment = await this.getWorkerDeployment(record.namespaceId, record.deploymentName);
    if (!deployment) throw new Error(`Worker Deployment ${record.deploymentName} was not found`);
    const namespaceId = uuid(record.namespaceId);
    const generation = deployment.createRequestId;
    const result = await this.connection.execute(`INSERT INTO ts_worker_deployment_versions_by_deployment(
      namespace_id, deployment_name, build_id, info_data, create_request_id, deployment_create_request_id, created_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
      namespaceId, record.deploymentName, record.buildId, Buffer.from(record.infoData), record.createRequestId,
      generation, cassandraInt64(record.createdAt, 'worker deployment version creation time'),
    ], this.connection.conditionalOptions());
    let created = result.wasApplied();
    if (!created) {
      const existing = await this.readVersionRow(namespaceId, record.deploymentName, record.buildId);
      const existingGeneration = existing?.deployment_create_request_id;
      if (typeof existingGeneration !== 'string' || existingGeneration === generation) return false;
      await this.deletePollersForGeneration(namespaceId, record.deploymentName, record.buildId, existingGeneration);
      const replaced = await this.connection.execute(`UPDATE ts_worker_deployment_versions_by_deployment
        SET info_data = ?, create_request_id = ?, deployment_create_request_id = ?, created_at = ?
        WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?
        IF deployment_create_request_id = ?`, [
        Buffer.from(record.infoData), record.createRequestId, generation,
        cassandraInt64(record.createdAt, 'worker deployment version creation time'),
        namespaceId, record.deploymentName, record.buildId, existingGeneration,
      ], this.connection.conditionalOptions());
      created = replaced.wasApplied();
    }
    if (created && !await this.isActiveGeneration(record.namespaceId, record.deploymentName, generation)) {
      await this.deleteVersionRow(namespaceId, record.deploymentName, record.buildId, generation);
      return false;
    }
    return created;
  }

  async getWorkerDeploymentVersion(
    namespaceIdValue: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentVersionRecord | undefined> {
    const deployment = await this.getWorkerDeployment(namespaceIdValue, deploymentName);
    if (!deployment) return undefined;
    const row = await this.readVersionRow(uuid(namespaceIdValue), deploymentName, buildId);
    if (!row || row.deployment_create_request_id !== deployment.createRequestId) return undefined;
    return deploymentVersionRecord(row);
  }

  async listWorkerDeploymentVersions(
    namespaceIdValue: string,
    deploymentName: string,
  ): Promise<WorkerDeploymentVersionRecord[]> {
    const deployment = await this.getWorkerDeployment(namespaceIdValue, deploymentName);
    if (!deployment) return [];
    const versions: WorkerDeploymentVersionRecord[] = [];
    for await (const row of this.scan<WorkerDeploymentVersionRow>(`SELECT * FROM ts_worker_deployment_versions_by_deployment
      WHERE namespace_id = ? AND deployment_name = ?`, [uuid(namespaceIdValue), deploymentName])) {
      if (row.deployment_create_request_id === deployment.createRequestId) {
        versions.push(deploymentVersionRecord(row));
      }
    }
    return versions.sort((left, right) =>
      right.createdAt - left.createdAt || compareText(left.buildId, right.buildId));
  }

  async *streamWorkerDeploymentVersions(
    namespaceIdValue: string,
    deploymentName: string,
  ): AsyncGenerator<WorkerDeploymentVersionRecord> {
    const deployment = await this.getWorkerDeployment(namespaceIdValue, deploymentName);
    if (!deployment) return;
    const namespaceId = uuid(namespaceIdValue);
    for await (const row of this.scan<WorkerDeploymentVersionRow>(`SELECT * FROM ts_worker_deployment_versions_by_deployment
      WHERE namespace_id = ? AND deployment_name = ?`, [namespaceId, deploymentName])) {
      if (row.deployment_create_request_id !== deployment.createRequestId) continue;
      yield deploymentVersionRecord(row);
    }
  }

  async updateWorkerDeploymentVersion(record: WorkerDeploymentVersionRecord): Promise<boolean> {
    validateVersion(record);
    const deployment = await this.getWorkerDeployment(record.namespaceId, record.deploymentName);
    if (!deployment) return false;
    const namespaceId = uuid(record.namespaceId);
    const result = await this.connection.execute(`UPDATE ts_worker_deployment_versions_by_deployment
      SET info_data = ? WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?
      IF deployment_create_request_id = ?`, [
      Buffer.from(record.infoData), namespaceId, record.deploymentName, record.buildId, deployment.createRequestId,
    ], this.connection.conditionalOptions());
    if (!result.wasApplied()) return false;
    if (await this.isActiveGeneration(record.namespaceId, record.deploymentName, deployment.createRequestId)) return true;
    await this.deleteVersionRow(namespaceId, record.deploymentName, record.buildId, deployment.createRequestId);
    return false;
  }

  async deleteWorkerDeploymentVersion(
    namespaceIdValue: string,
    deploymentName: string,
    buildId: string,
  ): Promise<boolean> {
    const deployment = await this.getWorkerDeployment(namespaceIdValue, deploymentName);
    if (!deployment) return false;
    const namespaceId = uuid(namespaceIdValue);
    const row = await this.readVersionRow(namespaceId, deploymentName, buildId);
    const deletedVersion = row?.deployment_create_request_id === deployment.createRequestId &&
      await this.deleteVersionRow(namespaceId, deploymentName, buildId, deployment.createRequestId);
    const deletedPollers = await this.deletePollersForGeneration(
      namespaceId, deploymentName, buildId, deployment.createRequestId,
    );
    return Boolean(deletedVersion) || deletedPollers;
  }

  async observeWorkerDeploymentPoller(record: WorkerDeploymentPollerRecord): Promise<void> {
    validatePoller(record);
    const deployment = await this.getWorkerDeployment(record.namespaceId, record.deploymentName);
    if (!deployment) throw new Error(`Worker Deployment ${record.deploymentName} was not found`);
    const namespaceId = uuid(record.namespaceId);
    const generation = deployment.createRequestId;
    const version = await this.readVersionRow(namespaceId, record.deploymentName, record.buildId);
    if (!version || version.deployment_create_request_id !== generation) {
      throw new Error(`Worker Deployment version ${record.buildId} was not found`);
    }

    const key = [namespaceId, record.deploymentName, record.buildId, record.taskQueue,
      record.taskQueueType, record.workerInstanceKey] as const;
    const inserted = await this.connection.execute(`INSERT INTO ts_worker_deployment_pollers_by_version(
      namespace_id, deployment_name, build_id, task_queue, task_queue_type, worker_instance_key,
      identity, deployment_create_request_id, last_poll_time
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
      ...key, record.identity, generation, cassandraInt64(record.lastPollTime, 'worker deployment poll time'),
    ], this.connection.conditionalOptions());
    if (!inserted.wasApplied()) {
      const existing = await this.readPollerRow(key);
      if (!existing) return;
      const existingGeneration = existing.deployment_create_request_id;
      const updated = await this.connection.execute(`UPDATE ts_worker_deployment_pollers_by_version SET
        identity = ?, deployment_create_request_id = ?, last_poll_time = ?
        WHERE namespace_id = ? AND deployment_name = ? AND build_id = ? AND task_queue = ?
          AND task_queue_type = ? AND worker_instance_key = ? IF deployment_create_request_id = ?`, [
        record.identity, generation, cassandraInt64(record.lastPollTime, 'worker deployment poll time'),
        ...key, existingGeneration,
      ], this.connection.conditionalOptions());
      if (!updated.wasApplied()) return;
    }

    if (!await this.isActiveGeneration(record.namespaceId, record.deploymentName, generation) ||
      !await this.isActiveVersionGeneration(record.namespaceId, record.deploymentName, record.buildId, generation)) {
      await this.deletePollerRow(key, generation);
      return;
    }
    await this.writePollerQueueIndex(record, generation);
  }

  async listWorkerDeploymentPollers(
    namespaceIdValue: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    const deployment = await this.getWorkerDeployment(namespaceIdValue, deploymentName);
    if (!deployment) return [];
    const namespaceId = uuid(namespaceIdValue);
    const pollers: WorkerDeploymentPollerRecord[] = [];
    for await (const row of this.scan<WorkerDeploymentPollerRow>(`SELECT * FROM ts_worker_deployment_pollers_by_version
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`, [namespaceId, deploymentName, buildId])) {
      if (row.deployment_create_request_id === deployment.createRequestId) pollers.push(pollerRecord(row));
    }
    return pollers.sort((left, right) =>
      compareText(left.taskQueue, right.taskQueue) || compareText(left.workerInstanceKey, right.workerInstanceKey));
  }

  async listWorkerDeploymentPollersByQueue(
    namespaceIdValue: string,
    taskQueueValue: string,
    taskQueueType: number,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    const namespaceId = uuid(namespaceIdValue);
    const taskQueue = nonEmptyString(taskQueueValue, 'poller task queue');
    if (!Number.isSafeInteger(taskQueueType) || taskQueueType < 0 || taskQueueType > 2_147_483_647) {
      throw new RangeError('Cassandra Worker Deployment poller task queue type must be a non-negative int32');
    }
    const activeVersions = new Map<string, Promise<boolean>>();
    const pollers: WorkerDeploymentPollerRecord[] = [];
    const processPage = async (rows: readonly WorkerDeploymentPollerRow[]): Promise<void> => {
      for (let offset = 0; offset < rows.length; offset += workerDeploymentPollerQueueReadConcurrency) {
        const batch = await Promise.all(rows.slice(offset, offset + workerDeploymentPollerQueueReadConcurrency)
          .map(async rawRow => {
            const poller = pollerRecord(rawRow);
            const generation = stringValue(rawRow.deployment_create_request_id, 'poller deployment generation');
            const versionKey = JSON.stringify([poller.deploymentName, poller.buildId, generation]);
            let active = activeVersions.get(versionKey);
            if (!active) {
              active = this.isActiveVersionGeneration(
                namespaceIdValue, poller.deploymentName, poller.buildId, generation,
              );
              activeVersions.set(versionKey, active);
            }
            return await active ? poller : undefined;
          }));
        for (const poller of batch) {
          if (poller) pollers.push(poller);
        }
      }
    };
    const query = 'SELECT * FROM ts_worker_deployment_pollers_by_queue\n' +
      'WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket = ?';
    for (let offset = 0; offset < workerDeploymentPollerQueueBucketCount; offset += workerDeploymentPollerQueueReadConcurrency) {
      let cursors: Array<{ bucket: number; pageState?: Buffer }> =
        Array.from({ length: Math.min(workerDeploymentPollerQueueReadConcurrency,
          workerDeploymentPollerQueueBucketCount - offset) }, (_value, index) => ({
          bucket: offset + index,
        }));
      while (cursors.length > 0) {
        const pages = await Promise.all(cursors.map(cursor => this.connection.execute(query,
          [namespaceId, taskQueue, taskQueueType, cursor.bucket], {
            fetchSize: 200,
            ...(cursor.pageState ? { pageState: cursor.pageState } : {}),
          })));
        const nextCursors: typeof cursors = [];
        for (let index = 0; index < cursors.length; index++) {
          const cursor = cursors[index]!;
          const page = pages[index]!;
          await processPage(page.rows as unknown as WorkerDeploymentPollerRow[]);
          const pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
          if (pageState) nextCursors.push({ bucket: cursor.bucket, pageState });
        }
        cursors = nextCursors;
      }
    }
    return pollers.sort((left, right) => compareText(left.deploymentName, right.deploymentName) ||
      compareText(left.buildId, right.buildId) || compareText(left.workerInstanceKey, right.workerInstanceKey));
  }

  async backfillPollerQueueIndex(namespaces: readonly NamespaceRecord[]): Promise<void> {
    const migration = await this.connection.execute(`SELECT migration_id
      FROM ts_worker_deployment_poller_queue_index_migrations WHERE migration_id = ?`,
    [workerDeploymentPollerQueueIndexMigrationId]);
    if (migration.rows.length > 0) return;

    for (const namespace of namespaces) {
      const deploymentCount = await this.countWorkerDeployments(namespace.id);
      let listed = 0;
      let cursor: WorkerDeploymentListCursor | undefined;
      while (listed < deploymentCount) {
        const pageSize = Math.min(500, deploymentCount - listed);
        const page = await this.listWorkerDeploymentsPage(namespace.id, pageSize, cursor);
        for (const deployment of page.records) {
          const versions = await this.listWorkerDeploymentVersions(namespace.id, deployment.name);
          for (const version of versions) {
            const pollers = await this.listWorkerDeploymentPollers(namespace.id, deployment.name, version.buildId);
            const statementsByQueue = new Map<string, CassandraStatement[]>();
            for (const poller of pollers) {
              const key = `${poller.taskQueue}\u0000${poller.taskQueueType}\u0000${pollerQueueBucket(poller.workerInstanceKey)}`;
              const statements = statementsByQueue.get(key) ?? [];
              statements.push(this.pollerQueueIndexStatement(poller, deployment.createRequestId));
              statementsByQueue.set(key, statements);
            }
            for (const statements of statementsByQueue.values()) {
              for (let offset = 0; offset < statements.length; offset += 50) {
                await this.connection.batch(statements.slice(offset, offset + 50));
              }
            }
          }
        }
        listed += page.records.length;
        if (!page.hasMore || listed >= deploymentCount) break;
        if (!page.nextCursor) throw new Error('Worker Deployment page cursor is missing');
        cursor = page.nextCursor;
      }
    }

    await this.connection.execute(`INSERT INTO ts_worker_deployment_poller_queue_index_migrations(
      migration_id, completed_at
    ) VALUES (?, ?)`, [workerDeploymentPollerQueueIndexMigrationId, new Date()]);
  }

  private async readDeploymentRow(namespaceId: string, name: string): Promise<WorkerDeploymentRow | undefined> {
    const result = await this.connection.execute(`SELECT * FROM ts_worker_deployments_by_namespace
      WHERE namespace_id = ? AND deployment_name = ?`, [uuid(namespaceId), name]);
    return result.rows[0] as unknown as WorkerDeploymentRow | undefined;
  }

  private async readVersionRow(
    namespaceId: types.Uuid,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentVersionRow | undefined> {
    const result = await this.connection.execute(`SELECT * FROM ts_worker_deployment_versions_by_deployment
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`, [namespaceId, deploymentName, buildId]);
    return result.rows[0] as unknown as WorkerDeploymentVersionRow | undefined;
  }

  private async readPollerRow(
    key: readonly [types.Uuid, string, string, string, number, string],
  ): Promise<WorkerDeploymentPollerRow | undefined> {
    const result = await this.connection.execute(`SELECT * FROM ts_worker_deployment_pollers_by_version
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ? AND task_queue = ?
        AND task_queue_type = ? AND worker_instance_key = ?`, key);
    return result.rows[0] as unknown as WorkerDeploymentPollerRow | undefined;
  }

  private async deletePollersForGeneration(
    namespaceId: types.Uuid,
    deploymentName: string,
    buildId: string,
    generation: string,
  ): Promise<boolean> {
    let deleted = false;
    for await (const row of this.scan<WorkerDeploymentPollerRow>(`SELECT * FROM ts_worker_deployment_pollers_by_version
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`, [namespaceId, deploymentName, buildId])) {
      if (row.deployment_create_request_id !== generation) continue;
      deleted = await this.deletePollerRow([
        namespaceId, deploymentName, buildId, nonEmptyString(row.task_queue, 'poller task queue'),
        safeNumber(row.task_queue_type, 'poller task queue type'),
        nonEmptyString(row.worker_instance_key, 'worker instance key'),
      ], generation) || deleted;
    }
    return deleted;
  }

  private async deletePollerRow(
    key: readonly [types.Uuid, string, string, string, number, string],
    generation: string,
  ): Promise<boolean> {
    const result = await this.connection.execute(`DELETE FROM ts_worker_deployment_pollers_by_version
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ? AND task_queue = ?
        AND task_queue_type = ? AND worker_instance_key = ? IF deployment_create_request_id = ?`,
    [...key, generation], this.connection.conditionalOptions());
    if (!result.wasApplied()) return false;
    await this.connection.execute(`DELETE FROM ts_worker_deployment_pollers_by_queue
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket = ?
        AND deployment_name = ? AND build_id = ?
        AND deployment_create_request_id = ? AND worker_instance_key = ?`, [
      key[0], key[3], key[4], pollerQueueBucket(key[5]), key[1], key[2], generation, key[5],
    ]);
    return true;
  }

  private async writePollerQueueIndex(poller: WorkerDeploymentPollerRecord, generation: string): Promise<void> {
    const statement = this.pollerQueueIndexStatement(poller, generation);
    await this.connection.execute(statement.query, statement.parameters);
  }

  private pollerQueueIndexStatement(poller: WorkerDeploymentPollerRecord, generation: string): CassandraStatement {
    return {
      query: `INSERT INTO ts_worker_deployment_pollers_by_queue(
        namespace_id, task_queue, task_queue_type, bucket, deployment_name, build_id,
        deployment_create_request_id, worker_instance_key, identity, last_poll_time
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      parameters: [
        uuid(poller.namespaceId), poller.taskQueue, poller.taskQueueType, pollerQueueBucket(poller.workerInstanceKey),
        poller.deploymentName, poller.buildId, generation, poller.workerInstanceKey, poller.identity,
        cassandraInt64(poller.lastPollTime, 'worker deployment poll time'),
      ],
    };
  }

  private async deleteVersionRow(
    namespaceId: types.Uuid,
    deploymentName: string,
    buildId: string,
    generation: string,
  ): Promise<boolean> {
    const result = await this.connection.execute(`DELETE FROM ts_worker_deployment_versions_by_deployment
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?
      IF deployment_create_request_id = ?`, [namespaceId, deploymentName, buildId, generation],
    this.connection.conditionalOptions());
    return result.wasApplied();
  }

  private async isActiveGeneration(namespaceId: string, name: string, generation: string): Promise<boolean> {
    const row = await this.readDeploymentRow(namespaceId, name);
    return row?.deleted === false && row.create_request_id === generation;
  }

  private async isActiveVersionGeneration(
    namespaceId: string,
    name: string,
    buildId: string,
    generation: string,
  ): Promise<boolean> {
    const row = await this.readVersionRow(uuid(namespaceId), name, buildId);
    return row?.deployment_create_request_id === generation && await this.isActiveGeneration(namespaceId, name, generation);
  }

  private validatePage(pageSize: number, offset: number): void {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError('Cassandra Worker Deployment page size and offset must be non-negative safe integers');
    }
  }

  private async *scan<Row>(
    query: string,
    parameters: readonly unknown[],
    fetchSize = 200,
  ): AsyncGenerator<Row> {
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
}
