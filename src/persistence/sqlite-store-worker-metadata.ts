/**
 * Worker heartbeats and heartbeat groups, task queue poller records and targets, and per-worker
 * configuration. The IfCurrent writes are conditional on the stored state, so a stale writer
 * changes nothing. Recording a poller prunes idle pollers at most once a minute, tracked in
 * lastTaskQueuePollerCleanupAt.
 */
import {
  type WorkerHeartbeatRecord,
  type WorkerHeartbeatGroupRecord,
  type TaskQueuePollerRecord,
  workerHeartbeatGroupExpiryScanTime,
} from '../domain.js';
import type { WorkerConfigRecord } from './store.js';
import type { WorkerHeartbeatGroupRow } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface WorkerHeartbeatRow {
  namespace_id: string;
  worker_instance_key: string;
  worker_grouping_key: string;
  system_worker: number | null;
  heartbeat_data: Buffer;
  heartbeat_time: number;
}

export interface TaskQueuePollerRow {
  namespace_id: string;
  task_queue: string;
  task_queue_type: number;
  identity: string;
  worker_instance_key: string;
  last_poll_time: number;
  target_pollers: number | null;
  rate_per_second: number;
  worker_version_capabilities_data: Buffer | null;
  deployment_options_data: Buffer | null;
}

export const workerHeartbeatRecord = (row: WorkerHeartbeatRow): WorkerHeartbeatRecord => ({
  namespaceId: row.namespace_id,
  workerInstanceKey: row.worker_instance_key,
  workerGroupingKey: row.worker_grouping_key,
  ...(row.system_worker === null ? {} : { isSystemWorker: Boolean(row.system_worker) }),
  heartbeatData: new Uint8Array(row.heartbeat_data),
  heartbeatTime: row.heartbeat_time,
});

export const workerHeartbeatGroupRecord = (row: WorkerHeartbeatGroupRow): WorkerHeartbeatGroupRecord => {
  let value: unknown;
  try {
    value = JSON.parse(row.group_data) as unknown;
  } catch (error) {
    throw new TypeError('Worker heartbeat group contains invalid JSON', { cause: error });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Worker heartbeat group data must be an object');
  }
  const group = value as WorkerHeartbeatGroupRecord;
  const normalizedGroup = {
    ...group,
    expiryScanAt: group.expiryScanAt ?? row.expiry_scan_at,
    pendingExpiryRuns: Array.isArray(group.pendingExpiryRuns) ? group.pendingExpiryRuns : [],
  };
  if (group.namespaceId !== row.namespace_id || group.workerGroupingKey !== row.worker_grouping_key ||
    group.revision !== row.revision || group.state !== row.state || group.leaseExpiresAt !== row.lease_expires_at ||
    normalizedGroup.expiryScanAt !== row.expiry_scan_at ||
    workerHeartbeatGroupExpiryScanTime(normalizedGroup) !== normalizedGroup.expiryScanAt ||
    typeof group.runId !== 'string' || typeof group.currentVersion !== 'string' ||
    typeof group.lastAckToken !== 'string' || typeof group.lastRequestDigest !== 'string' ||
    !Number.isSafeInteger(group.heartbeatTime) || group.heartbeatTime < 0 ||
    !Number.isSafeInteger(group.heartbeatTimeoutMs) ||
    !Array.isArray(group.activityTaskTokens) || group.activityTaskTokens.some(token => typeof token !== 'string') ||
    !Array.isArray(normalizedGroup.pendingExpiryRuns) || normalizedGroup.pendingExpiryRuns.some(run =>
      !run || typeof run.runId !== 'string' || !Number.isSafeInteger(run.heartbeatTimeoutMs) ||
      !Number.isSafeInteger(run.leaseExpiresAt) || run.leaseExpiresAt < 0 || !Array.isArray(run.activityTaskTokens) ||
      run.activityTaskTokens.some(token => typeof token !== 'string'))) {
    throw new TypeError('Worker heartbeat group row has invalid data');
  }
  return {
    ...normalizedGroup,
    activityTaskTokens: [...group.activityTaskTokens],
    pendingExpiryRuns: normalizedGroup.pendingExpiryRuns.map(run => ({ ...run, activityTaskTokens: [...run.activityTaskTokens] })),
  };
};

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteWorkerMetadataStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteWorkerMetadataStore {
  private lastTaskQueuePollerCleanupAt = 0;

  constructor(private readonly host: SQLiteWorkerMetadataStoreHost) {}

  recordWorkerHeartbeatIfAbsent(heartbeat: WorkerHeartbeatRecord): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(heartbeat.namespaceId);
      const result = this.host.db.prepare(`INSERT INTO worker_heartbeats
        (namespace_id, worker_instance_key, worker_grouping_key, system_worker, heartbeat_data, heartbeat_time)
        VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(namespace_id, worker_instance_key) DO NOTHING`)
        .run(heartbeat.namespaceId, heartbeat.workerInstanceKey, heartbeat.workerGroupingKey,
          heartbeat.isSystemWorker === undefined ? null : Number(heartbeat.isSystemWorker),
          Buffer.from(heartbeat.heartbeatData), heartbeat.heartbeatTime);
      return result.changes === 1;
    }).immediate();
  }

  updateWorkerHeartbeatIfCurrent(current: WorkerHeartbeatRecord, next: WorkerHeartbeatRecord): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(current.namespaceId);
      if (current.namespaceId !== next.namespaceId || current.workerInstanceKey !== next.workerInstanceKey) {
        throw new Error('Worker heartbeat compare-and-set identity changed');
      }
      const result = this.host.db.prepare(`UPDATE worker_heartbeats
        SET worker_grouping_key = ?, system_worker = ?, heartbeat_data = ?, heartbeat_time = ?
        WHERE namespace_id = ? AND worker_instance_key = ? AND heartbeat_time = ? AND heartbeat_data = ?`)
        .run(next.workerGroupingKey, next.isSystemWorker === undefined ? null : Number(next.isSystemWorker),
          Buffer.from(next.heartbeatData), next.heartbeatTime,
          current.namespaceId, current.workerInstanceKey, current.heartbeatTime, Buffer.from(current.heartbeatData));
      return result.changes === 1;
    }).immediate();
  }

  deleteWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): void {
    this.host.db.prepare(`DELETE FROM worker_heartbeats
      WHERE namespace_id = ? AND worker_instance_key = ?`).run(namespaceId, workerInstanceKey);
  }

  deleteWorkerHeartbeatIfCurrent(heartbeat: WorkerHeartbeatRecord): boolean {
    const result = this.host.db.prepare(`DELETE FROM worker_heartbeats
      WHERE namespace_id = ? AND worker_instance_key = ? AND heartbeat_time = ? AND heartbeat_data = ?`)
      .run(heartbeat.namespaceId, heartbeat.workerInstanceKey, heartbeat.heartbeatTime, Buffer.from(heartbeat.heartbeatData));
    return result.changes > 0;
  }

  pruneExpiredWorkerHeartbeats(namespaceId: string, cutoffTime: number, limit: number): number {
    if (!Number.isFinite(cutoffTime) || cutoffTime < 0 || !Number.isSafeInteger(limit) || limit < 0) {
      throw new RangeError('Worker heartbeat cleanup cutoff and limit are invalid');
    }
    if (limit === 0) return 0;
    const expired = this.host.db.prepare(`SELECT namespace_id, worker_instance_key, worker_grouping_key,
        system_worker, heartbeat_data, heartbeat_time
      FROM worker_heartbeats
      WHERE namespace_id = ? AND heartbeat_time < ?
      ORDER BY heartbeat_time ASC, worker_instance_key ASC LIMIT ?`)
      .all(namespaceId, cutoffTime, limit) as WorkerHeartbeatRow[];
    const remove = this.host.db.prepare(`DELETE FROM worker_heartbeats
      WHERE namespace_id = ? AND worker_instance_key = ? AND heartbeat_time = ? AND heartbeat_data = ?`);
    let deleted = 0;
    for (const row of expired) {
      if (remove.run(namespaceId, row.worker_instance_key, row.heartbeat_time, row.heartbeat_data).changes > 0) {
        deleted++;
      }
    }
    return deleted;
  }

  getWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): WorkerHeartbeatRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM worker_heartbeats
      WHERE namespace_id = ? AND worker_instance_key = ?`).get(namespaceId, workerInstanceKey) as WorkerHeartbeatRow | undefined;
    return row ? workerHeartbeatRecord(row) : undefined;
  }

  listWorkerHeartbeats(
    namespaceId: string,
    pageSize: number,
    offset: number,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): WorkerHeartbeatRecord[] {
    if (minimumHeartbeatTime !== undefined) this.pruneExpiredWorkerHeartbeats(namespaceId, minimumHeartbeatTime, 256);
    if (filter) {
      if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0) {
        throw new RangeError('Worker heartbeat page size and offset must be non-negative safe integers');
      }
      if (pageSize === 0) return [];
      const matches: WorkerHeartbeatRecord[] = [];
      let matchedOffset = 0;
      let cursor: WorkerHeartbeatRecord | undefined;
      for (;;) {
        const where = ['namespace_id = ?'];
        const parameters: unknown[] = [namespaceId];
        if (minimumHeartbeatTime !== undefined) {
          where.push('heartbeat_time >= ?');
          parameters.push(minimumHeartbeatTime);
        }
        if (cursor) {
          where.push('(heartbeat_time < ? OR (heartbeat_time = ? AND worker_instance_key > ?))');
          parameters.push(cursor.heartbeatTime, cursor.heartbeatTime, cursor.workerInstanceKey);
        }
        parameters.push(256);
        const rows = this.host.db.prepare(`SELECT * FROM worker_heartbeats WHERE ${where.join(' AND ')}
          ORDER BY heartbeat_time DESC, worker_instance_key LIMIT ?`).all(...parameters) as WorkerHeartbeatRow[];
        if (rows.length === 0) break;
        for (const row of rows) {
          const record = workerHeartbeatRecord(row);
          cursor = record;
          if (filter(record)) {
            if (matchedOffset < offset) matchedOffset++;
            else matches.push(record);
          }
          if (matches.length >= pageSize) break;
        }
        if (matches.length >= pageSize || rows.length < 256) break;
      }
      return matches;
    }
    if (minimumHeartbeatTime === undefined) {
      return (this.host.db.prepare(`SELECT * FROM worker_heartbeats WHERE namespace_id = ?
        ORDER BY heartbeat_time DESC, worker_instance_key LIMIT ? OFFSET ?`)
        .all(namespaceId, pageSize, offset) as WorkerHeartbeatRow[]).map(workerHeartbeatRecord);
    }
    return (this.host.db.prepare(`SELECT * FROM worker_heartbeats
      WHERE namespace_id = ? AND heartbeat_time >= ?
      ORDER BY heartbeat_time DESC, worker_instance_key LIMIT ? OFFSET ?`)
      .all(namespaceId, minimumHeartbeatTime, pageSize, offset) as WorkerHeartbeatRow[]).map(workerHeartbeatRecord);
  }

  countWorkerHeartbeats(
    namespaceId: string,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): number {
    if (minimumHeartbeatTime !== undefined) this.pruneExpiredWorkerHeartbeats(namespaceId, minimumHeartbeatTime, 256);
    if (filter) {
      let count = 0;
      let cursor: WorkerHeartbeatRecord | undefined;
      for (;;) {
        const where = ['namespace_id = ?'];
        const parameters: unknown[] = [namespaceId];
        if (minimumHeartbeatTime !== undefined) {
          where.push('heartbeat_time >= ?');
          parameters.push(minimumHeartbeatTime);
        }
        if (cursor) {
          where.push('(heartbeat_time < ? OR (heartbeat_time = ? AND worker_instance_key > ?))');
          parameters.push(cursor.heartbeatTime, cursor.heartbeatTime, cursor.workerInstanceKey);
        }
        parameters.push(256);
        const rows = this.host.db.prepare(`SELECT * FROM worker_heartbeats WHERE ${where.join(' AND ')}
          ORDER BY heartbeat_time DESC, worker_instance_key LIMIT ?`).all(...parameters) as WorkerHeartbeatRow[];
        if (rows.length === 0) break;
        for (const row of rows) {
          const record = workerHeartbeatRecord(row);
          cursor = record;
          if (filter(record)) count++;
        }
        if (rows.length < 256) break;
      }
      return count;
    }
    if (minimumHeartbeatTime !== undefined) {
      const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM worker_heartbeats
        WHERE namespace_id = ? AND heartbeat_time >= ?`).get(namespaceId, minimumHeartbeatTime) as { count: number };
      return row.count;
    }
    const row = this.host.db.prepare('SELECT COUNT(*) AS count FROM worker_heartbeats WHERE namespace_id = ?')
      .get(namespaceId) as { count: number };
    return row.count;
  }

  recordWorkerHeartbeatGroupIfAbsent(group: WorkerHeartbeatGroupRecord): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(group.namespaceId);
      this.validateWorkerHeartbeatGroup(group);
      const result = this.host.db.prepare(`INSERT INTO worker_heartbeat_groups(
        namespace_id, worker_grouping_key, revision, state, lease_expires_at, expiry_scan_at, group_data
      ) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(namespace_id, worker_grouping_key) DO NOTHING`)
        .run(group.namespaceId, group.workerGroupingKey, group.revision, group.state, group.leaseExpiresAt, group.expiryScanAt,
          JSON.stringify(group));
      return result.changes === 1;
    }).immediate();
  }

  updateWorkerHeartbeatGroupIfCurrent(
    current: WorkerHeartbeatGroupRecord,
    next: WorkerHeartbeatGroupRecord,
  ): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(current.namespaceId);
      this.validateWorkerHeartbeatGroup(next);
      if (current.namespaceId !== next.namespaceId || current.workerGroupingKey !== next.workerGroupingKey ||
        next.revision !== current.revision + 1) {
        throw new Error('Worker heartbeat group compare-and-set identity or revision changed');
      }
      const result = this.host.db.prepare(`UPDATE worker_heartbeat_groups
        SET revision = ?, state = ?, lease_expires_at = ?, expiry_scan_at = ?, group_data = ?
        WHERE namespace_id = ? AND worker_grouping_key = ? AND revision = ?`)
        .run(next.revision, next.state, next.leaseExpiresAt, next.expiryScanAt, JSON.stringify(next),
          current.namespaceId, current.workerGroupingKey, current.revision);
      return result.changes === 1;
    }).immediate();
  }

  getWorkerHeartbeatGroup(namespaceId: string, workerGroupingKey: string): WorkerHeartbeatGroupRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM worker_heartbeat_groups
      WHERE namespace_id = ? AND worker_grouping_key = ?`)
      .get(namespaceId, workerGroupingKey) as WorkerHeartbeatGroupRow | undefined;
    return row ? workerHeartbeatGroupRecord(row) : undefined;
  }

  listExpiredWorkerHeartbeatGroups(now: number, limit: number): WorkerHeartbeatGroupRecord[] {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 0) {
      throw new RangeError('Worker heartbeat group expiry time and limit are invalid');
    }
    if (limit === 0) return [];
    return (this.host.db.prepare(`SELECT * FROM worker_heartbeat_groups
      WHERE state IN ('active', 'expiring') AND expiry_scan_at IS NOT NULL AND expiry_scan_at <= ?
      ORDER BY expiry_scan_at ASC, namespace_id, worker_grouping_key LIMIT ?`)
      .all(now, limit) as WorkerHeartbeatGroupRow[]).map(workerHeartbeatGroupRecord);
  }

  private validateWorkerHeartbeatGroup(group: WorkerHeartbeatGroupRecord): void {
    if (!group.namespaceId || !group.workerGroupingKey || !group.runId ||
      !Number.isSafeInteger(group.revision) || group.revision < 1 ||
      !/^\d+$/.test(group.currentVersion) ||
      typeof group.lastAckToken !== 'string' || typeof group.lastRequestDigest !== 'string' ||
      !Number.isSafeInteger(group.heartbeatTime) || group.heartbeatTime < 0 ||
      !Number.isSafeInteger(group.heartbeatTimeoutMs) ||
      group.leaseExpiresAt !== null && (!Number.isSafeInteger(group.leaseExpiresAt) || group.leaseExpiresAt < 0) ||
      group.expiryScanAt !== workerHeartbeatGroupExpiryScanTime(group) ||
      !['active', 'expiring', 'expired'].includes(group.state) || !Array.isArray(group.activityTaskTokens) ||
      group.activityTaskTokens.some(token => typeof token !== 'string') || !Array.isArray(group.pendingExpiryRuns) ||
      group.pendingExpiryRuns.some(run => !run || typeof run.runId !== 'string' ||
        !Number.isSafeInteger(run.heartbeatTimeoutMs) || !Number.isSafeInteger(run.leaseExpiresAt) ||
        run.leaseExpiresAt < 0 || !Array.isArray(run.activityTaskTokens) ||
        run.activityTaskTokens.some(token => typeof token !== 'string'))) {
      throw new TypeError('Worker heartbeat group data is invalid');
    }
  }

  observeTaskQueuePoller(poller: TaskQueuePollerRecord): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(poller.namespaceId);
      if (poller.lastPollTime - this.lastTaskQueuePollerCleanupAt >= 60_000 || this.lastTaskQueuePollerCleanupAt === 0) {
        this.host.db.prepare('DELETE FROM task_queue_pollers WHERE last_poll_time < ?')
          .run(poller.lastPollTime - 5 * 60_000);
        this.lastTaskQueuePollerCleanupAt = poller.lastPollTime;
      }
      this.host.db.prepare(`INSERT INTO task_queue_pollers(namespace_id, task_queue, task_queue_type, identity,
        worker_instance_key, last_poll_time, target_pollers, rate_per_second,
        worker_version_capabilities_data, deployment_options_data)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, worker_instance_key) DO UPDATE SET
        identity = excluded.identity,
        last_poll_time = excluded.last_poll_time,
        target_pollers = excluded.target_pollers,
        rate_per_second = excluded.rate_per_second,
        worker_version_capabilities_data = excluded.worker_version_capabilities_data,
        deployment_options_data = excluded.deployment_options_data`)
        .run(poller.namespaceId, poller.taskQueue, poller.taskQueueType, poller.identity,
          poller.workerInstanceKey, poller.lastPollTime, poller.targetPollers ?? 0, poller.ratePerSecond,
          poller.workerVersionCapabilitiesData ? Buffer.from(poller.workerVersionCapabilitiesData) : null,
          poller.deploymentOptionsData ? Buffer.from(poller.deploymentOptionsData) : null);
    }).immediate();
  }

  recordTaskQueuePollerTarget(poller: import('../domain.js').TaskQueuePollerTargetRecord): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(poller.namespaceId);
      if (poller.lastPollTime - this.lastTaskQueuePollerCleanupAt >= 60_000 || this.lastTaskQueuePollerCleanupAt === 0) {
        this.host.db.prepare('DELETE FROM task_queue_pollers WHERE last_poll_time < ?')
          .run(poller.lastPollTime - 5 * 60_000);
        this.lastTaskQueuePollerCleanupAt = poller.lastPollTime;
      }
      this.host.db.prepare(`INSERT INTO task_queue_pollers(namespace_id, task_queue, task_queue_type, identity,
        worker_instance_key, last_poll_time, target_pollers, rate_per_second)
      VALUES (?, ?, ?, ?, ?, ?, ?, 0)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, worker_instance_key) DO UPDATE SET
        identity = excluded.identity,
        last_poll_time = excluded.last_poll_time,
        target_pollers = excluded.target_pollers`)
        .run(poller.namespaceId, poller.taskQueue, poller.taskQueueType, poller.identity,
          poller.workerInstanceKey, poller.lastPollTime, poller.targetPollers);
    }).immediate();
  }

  getTaskQueuePollerTargetSummary(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): { totalTargetPollers: number; activePollerCount: number } {
    const row = this.host.db.prepare(`SELECT
        COALESCE(SUM(CASE WHEN target_pollers > 0 THEN target_pollers ELSE 0 END), 0) AS total_target_pollers,
        COALESCE(SUM(CASE WHEN target_pollers > 0 THEN 1 ELSE 0 END), 0) AS active_poller_count
      FROM task_queue_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND last_poll_time >= ?`)
      .get(namespaceId, taskQueue, taskQueueType, sinceTime) as {
        total_target_pollers: number;
        active_poller_count: number;
      };
    return {
      totalTargetPollers: row.total_target_pollers,
      activePollerCount: row.active_poller_count,
    };
  }

  listTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): TaskQueuePollerRecord[] {
    this.host.db.prepare(`DELETE FROM task_queue_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND last_poll_time < ?`)
      .run(namespaceId, taskQueue, taskQueueType, sinceTime);
    return (this.host.db.prepare(`SELECT * FROM task_queue_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND last_poll_time >= ?
      ORDER BY last_poll_time DESC, identity`)
      .all(namespaceId, taskQueue, taskQueueType, sinceTime) as TaskQueuePollerRow[]).map(row => ({
        namespaceId: row.namespace_id,
        taskQueue: row.task_queue,
        taskQueueType: row.task_queue_type,
        identity: row.identity,
        workerInstanceKey: row.worker_instance_key,
        lastPollTime: row.last_poll_time,
        targetPollers: row.target_pollers ?? 0,
        ratePerSecond: row.rate_per_second,
        ...(row.worker_version_capabilities_data
          ? { workerVersionCapabilitiesData: new Uint8Array(row.worker_version_capabilities_data) } : {}),
        ...(row.deployment_options_data ? { deploymentOptionsData: new Uint8Array(row.deployment_options_data) } : {}),
      }));
  }

  deleteTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
    workerIdentity: string,
  ): number {
    const workerKeys = [...new Set([workerInstanceKey, workerIdentity].filter(Boolean))];
    if (workerKeys.length === 0) return 0;
    const placeholders = workerKeys.map(() => '?').join(', ');
    return this.host.db.prepare(`DELETE FROM task_queue_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
        AND (worker_instance_key IN (${placeholders}) OR (? <> '' AND identity = ?))`)
      .run(namespaceId, taskQueue, taskQueueType, ...workerKeys, workerIdentity, workerIdentity).changes;
  }

  getWorkerConfig(namespaceId: string, resourceId: string, workerInstanceKey = ''): Record<string, unknown> {
    const group = this.getWorkerConfigLayer(namespaceId, resourceId, '');
    if (!workerInstanceKey) return group;
    const instance = this.getWorkerConfigLayer(namespaceId, resourceId, workerInstanceKey);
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

  getWorkerConfigLayer(namespaceId: string, resourceId: string, workerInstanceKey = ''): Record<string, unknown> {
    const row = this.host.db.prepare(`SELECT config_json FROM worker_configs
      WHERE namespace_id = ? AND resource_id = ? AND worker_instance_key = ?`)
      .get(namespaceId, resourceId, workerInstanceKey) as { config_json: string } | undefined;
    return row ? JSON.parse(row.config_json) as Record<string, unknown> : {};
  }

  setWorkerConfig(record: WorkerConfigRecord): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(record.namespaceId);
      this.host.db.prepare(`INSERT INTO worker_configs(namespace_id, resource_id, worker_instance_key, config_json, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, resource_id, worker_instance_key) DO UPDATE SET
          config_json = excluded.config_json, updated_at = excluded.updated_at`)
        .run(record.namespaceId, record.resourceId, record.workerInstanceKey, JSON.stringify(record.config), record.updatedAt);
      this.host.queueNamespaceReplicationInsideTransaction(record.namespaceId);
    })();
  }
}
