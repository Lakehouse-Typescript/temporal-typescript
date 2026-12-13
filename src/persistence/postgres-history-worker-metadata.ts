/**
 * Worker heartbeats and heartbeat groups, task queue poller records and targets, and per-worker
 * configuration.
 *
 * Invariants: mostly single-statement conditional writes on the pool: the IfCurrent methods match
 * the stored heartbeat (time and data) or the group's revision, so a stale writer changes nothing.
 * Recording a poller deletes pollers idle for five minutes at most once a minute, tracked in
 * lastTaskQueuePollerCleanupAt. Not shard-fenced.
 */
import {
  type TaskQueuePollerRecord,
  workerHeartbeatGroupExpiryScanTime,
  type WorkerHeartbeatRecord,
  type WorkerHeartbeatGroupRecord,
} from '../domain.js';
import { withPostgresTransaction } from './postgres.js';
import type { WorkerConfigRecord } from './store.js';
import { jsonValue } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresWorkerMetadataStoreHost = Pick<PostgresHistoryStoreHost,
  'pool' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress' | 'assertStarted'
>;

interface PostgresWorkerHeartbeatRow {
  namespace_id: string;
  worker_instance_key: string;
  worker_grouping_key: string;
  system_worker: boolean | number | null;
  heartbeat_data: Buffer;
  heartbeat_time: string | number;
}

function postgresWorkerHeartbeatRecord(row: PostgresWorkerHeartbeatRow): WorkerHeartbeatRecord {
  return {
    namespaceId: row.namespace_id,
    workerInstanceKey: row.worker_instance_key,
    workerGroupingKey: row.worker_grouping_key,
    ...(row.system_worker == null ? {} : { isSystemWorker: Boolean(row.system_worker) }),
    heartbeatData: new Uint8Array(row.heartbeat_data),
    heartbeatTime: Number(row.heartbeat_time),
  };
}

export class PostgresWorkerMetadataStore {
  private lastTaskQueuePollerCleanupAt = 0;

  constructor(private readonly host: PostgresWorkerMetadataStoreHost) {}

  async recordWorkerHeartbeatIfAbsent(heartbeat: WorkerHeartbeatRecord): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, heartbeat.namespaceId);
      const result = await client.query(`INSERT INTO worker_heartbeats(
        namespace_id, worker_instance_key, worker_grouping_key, system_worker, heartbeat_data, heartbeat_time
      ) VALUES ($1, $2, $3, $4, $5, $6)
      ON CONFLICT(namespace_id, worker_instance_key) DO NOTHING`, [
        heartbeat.namespaceId, heartbeat.workerInstanceKey, heartbeat.workerGroupingKey,
        heartbeat.isSystemWorker ?? null,
        Buffer.from(heartbeat.heartbeatData), heartbeat.heartbeatTime,
      ]);
      return (result.rowCount ?? 0) === 1;
    });
  }

  async updateWorkerHeartbeatIfCurrent(
    current: WorkerHeartbeatRecord,
    next: WorkerHeartbeatRecord,
  ): Promise<boolean> {
    this.host.assertStarted();
    if (current.namespaceId !== next.namespaceId || current.workerInstanceKey !== next.workerInstanceKey) {
      throw new Error('Worker heartbeat compare-and-set identity changed');
    }
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, current.namespaceId);
      const result = await client.query(`UPDATE worker_heartbeats
        SET worker_grouping_key = $1, system_worker = $2, heartbeat_data = $3, heartbeat_time = $4
        WHERE namespace_id = $5 AND worker_instance_key = $6 AND heartbeat_time = $7 AND heartbeat_data = $8`, [
        next.workerGroupingKey, next.isSystemWorker ?? null,
        Buffer.from(next.heartbeatData), next.heartbeatTime,
        current.namespaceId, current.workerInstanceKey, current.heartbeatTime, Buffer.from(current.heartbeatData),
      ]);
      return (result.rowCount ?? 0) === 1;
    });
  }

  async deleteWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): Promise<void> {
    this.host.assertStarted();
    await this.host.pool.query('DELETE FROM worker_heartbeats WHERE namespace_id = $1 AND worker_instance_key = $2',
      [namespaceId, workerInstanceKey]);
  }

  async deleteWorkerHeartbeatIfCurrent(heartbeat: WorkerHeartbeatRecord): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`DELETE FROM worker_heartbeats
      WHERE namespace_id = $1 AND worker_instance_key = $2 AND heartbeat_time = $3 AND heartbeat_data = $4`, [
      heartbeat.namespaceId,
      heartbeat.workerInstanceKey,
      heartbeat.heartbeatTime,
      Buffer.from(heartbeat.heartbeatData),
    ]);
    return (result.rowCount ?? 0) > 0;
  }

  async pruneExpiredWorkerHeartbeats(namespaceId: string, cutoffTime: number, limit: number): Promise<number> {
    this.host.assertStarted();
    if (!Number.isFinite(cutoffTime) || cutoffTime < 0 || !Number.isSafeInteger(limit) || limit < 0) {
      throw new RangeError('Worker heartbeat cleanup cutoff and limit are invalid');
    }
    if (limit === 0) return 0;
    const result = await this.host.pool.query<{
      namespace_id: string;
      worker_instance_key: string;
      worker_grouping_key: string;
      system_worker: boolean | number | null;
      heartbeat_data: Buffer;
      heartbeat_time: string | number;
    }>(`SELECT * FROM worker_heartbeats
      WHERE namespace_id = $1 AND heartbeat_time < $2
      ORDER BY heartbeat_time ASC, worker_instance_key ASC LIMIT $3`, [namespaceId, cutoffTime, limit]);
    let deleted = 0;
    for (let start = 0; start < result.rows.length; start += 16) {
      const batch = result.rows.slice(start, start + 16);
      const outcomes = await Promise.all(batch.map(row => this.host.pool.query(`DELETE FROM worker_heartbeats
        WHERE namespace_id = $1 AND worker_instance_key = $2 AND heartbeat_time = $3 AND heartbeat_data = $4`, [
        row.namespace_id,
        row.worker_instance_key,
        Number(row.heartbeat_time),
        row.heartbeat_data,
      ])));
      deleted += outcomes.reduce((total, outcome) => total + Number((outcome.rowCount ?? 0) > 0), 0);
    }
    return deleted;
  }

  async getWorkerHeartbeat(namespaceId: string, workerInstanceKey: string): Promise<WorkerHeartbeatRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; worker_instance_key: string; worker_grouping_key: string;
      system_worker: boolean | number | null;
      heartbeat_data: Buffer; heartbeat_time: string | number;
    }>('SELECT * FROM worker_heartbeats WHERE namespace_id = $1 AND worker_instance_key = $2',
    [namespaceId, workerInstanceKey]);
    const row = result.rows[0];
    return row ? {
      namespaceId: row.namespace_id,
      workerInstanceKey: row.worker_instance_key,
      workerGroupingKey: row.worker_grouping_key,
      ...(row.system_worker == null ? {} : { isSystemWorker: Boolean(row.system_worker) }),
      heartbeatData: new Uint8Array(row.heartbeat_data),
      heartbeatTime: Number(row.heartbeat_time),
    } : undefined;
  }

  async listWorkerHeartbeats(
    namespaceId: string,
    pageSize: number,
    offset: number,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<WorkerHeartbeatRecord[]> {
    this.host.assertStarted();
    if (minimumHeartbeatTime !== undefined) {
      await this.pruneExpiredWorkerHeartbeats(namespaceId, minimumHeartbeatTime, 256);
    }
    if (!filter) {
      const result = await this.host.pool.query<PostgresWorkerHeartbeatRow>(`SELECT * FROM worker_heartbeats WHERE namespace_id = $1
        ${minimumHeartbeatTime === undefined ? '' : 'AND heartbeat_time >= $2'}
        ORDER BY heartbeat_time DESC, worker_instance_key LIMIT $${minimumHeartbeatTime === undefined ? 2 : 3}
        OFFSET $${minimumHeartbeatTime === undefined ? 3 : 4}`, minimumHeartbeatTime === undefined
        ? [namespaceId, pageSize, offset]
        : [namespaceId, minimumHeartbeatTime, pageSize, offset]);
      return result.rows.map(postgresWorkerHeartbeatRecord);
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError('Worker heartbeat page size and offset must be non-negative safe integers');
    }
    if (pageSize === 0) return [];
    const matches: WorkerHeartbeatRecord[] = [];
    let matchedOffset = 0;
    let cursor: WorkerHeartbeatRecord | undefined;
    for (;;) {
      const where = ['namespace_id = $1'];
      const parameters: unknown[] = [namespaceId];
      if (minimumHeartbeatTime !== undefined) {
        where.push('heartbeat_time >= $2');
        parameters.push(minimumHeartbeatTime);
      }
      if (cursor) {
        const cursorTimeParameter = parameters.length + 1;
        const cursorKeyParameter = cursorTimeParameter + 1;
        where.push(`(heartbeat_time < $${cursorTimeParameter} OR
          (heartbeat_time = $${cursorTimeParameter} AND worker_instance_key > $${cursorKeyParameter}))`);
        parameters.push(cursor.heartbeatTime, cursor.workerInstanceKey);
      }
      parameters.push(256);
      const result = await this.host.pool.query<PostgresWorkerHeartbeatRow>(`SELECT * FROM worker_heartbeats
        WHERE ${where.join(' AND ')} ORDER BY heartbeat_time DESC, worker_instance_key LIMIT $${parameters.length}`,
      parameters);
      if (result.rows.length === 0) break;
      for (const row of result.rows) {
        const record = postgresWorkerHeartbeatRecord(row);
        cursor = record;
        if (filter(record)) {
          if (matchedOffset < offset) matchedOffset++;
          else matches.push(record);
        }
        if (matches.length >= pageSize) break;
      }
      if (matches.length >= pageSize || result.rows.length < 256) break;
    }
    return matches;
  }

  async countWorkerHeartbeats(
    namespaceId: string,
    minimumHeartbeatTime?: number,
    filter?: (record: WorkerHeartbeatRecord) => boolean,
  ): Promise<number> {
    this.host.assertStarted();
    if (minimumHeartbeatTime !== undefined) {
      await this.pruneExpiredWorkerHeartbeats(namespaceId, minimumHeartbeatTime, 256);
    }
    if (filter) {
      let count = 0;
      let cursor: WorkerHeartbeatRecord | undefined;
      for (;;) {
        const where = ['namespace_id = $1'];
        const parameters: unknown[] = [namespaceId];
        if (minimumHeartbeatTime !== undefined) {
          where.push('heartbeat_time >= $2');
          parameters.push(minimumHeartbeatTime);
        }
        if (cursor) {
          const cursorTimeParameter = parameters.length + 1;
          const cursorKeyParameter = cursorTimeParameter + 1;
          where.push(`(heartbeat_time < $${cursorTimeParameter} OR
            (heartbeat_time = $${cursorTimeParameter} AND worker_instance_key > $${cursorKeyParameter}))`);
          parameters.push(cursor.heartbeatTime, cursor.workerInstanceKey);
        }
        parameters.push(256);
        const result = await this.host.pool.query<PostgresWorkerHeartbeatRow>(`SELECT * FROM worker_heartbeats
          WHERE ${where.join(' AND ')} ORDER BY heartbeat_time DESC, worker_instance_key LIMIT $${parameters.length}`,
        parameters);
        if (result.rows.length === 0) break;
        for (const row of result.rows) {
          const record = postgresWorkerHeartbeatRecord(row);
          cursor = record;
          if (filter(record)) count++;
        }
        if (result.rows.length < 256) break;
      }
      return count;
    }
    if (minimumHeartbeatTime !== undefined) {
      const result = await this.host.pool.query<{ count: string | number }>(
        'SELECT COUNT(*) AS count FROM worker_heartbeats WHERE namespace_id = $1 AND heartbeat_time >= $2',
        [namespaceId, minimumHeartbeatTime]);
      return Number(result.rows[0]?.count ?? 0);
    }
    const result = await this.host.pool.query<{ count: string | number }>(
      'SELECT COUNT(*) AS count FROM worker_heartbeats WHERE namespace_id = $1', [namespaceId]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async recordWorkerHeartbeatGroupIfAbsent(group: WorkerHeartbeatGroupRecord): Promise<boolean> {
    this.host.assertStarted();
    this.validateWorkerHeartbeatGroup(group);
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, group.namespaceId);
      const result = await client.query(`INSERT INTO worker_heartbeat_groups(
        namespace_id, worker_grouping_key, revision, state, lease_expires_at, expiry_scan_at, group_data
      ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
      ON CONFLICT(namespace_id, worker_grouping_key) DO NOTHING`, [
        group.namespaceId, group.workerGroupingKey, group.revision, group.state, group.leaseExpiresAt,
        group.expiryScanAt, JSON.stringify(group),
      ]);
      return (result.rowCount ?? 0) === 1;
    });
  }

  async updateWorkerHeartbeatGroupIfCurrent(
    current: WorkerHeartbeatGroupRecord,
    next: WorkerHeartbeatGroupRecord,
  ): Promise<boolean> {
    this.host.assertStarted();
    this.validateWorkerHeartbeatGroup(next);
    if (current.namespaceId !== next.namespaceId || current.workerGroupingKey !== next.workerGroupingKey ||
      next.revision !== current.revision + 1) {
      throw new Error('Worker heartbeat group compare-and-set identity or revision changed');
    }
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, current.namespaceId);
      const result = await client.query(`UPDATE worker_heartbeat_groups
        SET revision = $1, state = $2, lease_expires_at = $3, expiry_scan_at = $4, group_data = $5::jsonb
        WHERE namespace_id = $6 AND worker_grouping_key = $7 AND revision = $8`, [
        next.revision, next.state, next.leaseExpiresAt, next.expiryScanAt, JSON.stringify(next),
        current.namespaceId, current.workerGroupingKey, current.revision,
      ]);
      return (result.rowCount ?? 0) === 1;
    });
  }

  async getWorkerHeartbeatGroup(
    namespaceId: string,
    workerGroupingKey: string,
  ): Promise<WorkerHeartbeatGroupRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; worker_grouping_key: string; revision: string | number; state: string;
      lease_expires_at: string | number | null; expiry_scan_at: string | number | null;
      group_data: WorkerHeartbeatGroupRecord | string;
    }>(`SELECT * FROM worker_heartbeat_groups WHERE namespace_id = $1 AND worker_grouping_key = $2`, [
      namespaceId, workerGroupingKey,
    ]);
    const row = result.rows[0];
    return row ? this.workerHeartbeatGroupFromRow(row) : undefined;
  }

  async listExpiredWorkerHeartbeatGroups(now: number, limit: number): Promise<WorkerHeartbeatGroupRecord[]> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 0) {
      throw new RangeError('Worker heartbeat group expiry time and limit are invalid');
    }
    if (limit === 0) return [];
    const result = await this.host.pool.query<{
      namespace_id: string; worker_grouping_key: string; revision: string | number; state: string;
      lease_expires_at: string | number | null; expiry_scan_at: string | number | null;
      group_data: WorkerHeartbeatGroupRecord | string;
    }>(`SELECT * FROM worker_heartbeat_groups
      WHERE state IN ('active', 'expiring') AND expiry_scan_at IS NOT NULL AND expiry_scan_at <= $1
      ORDER BY expiry_scan_at ASC, namespace_id, worker_grouping_key LIMIT $2`, [now, limit]);
    return result.rows.map(row => this.workerHeartbeatGroupFromRow(row));
  }

  private workerHeartbeatGroupFromRow(row: {
    namespace_id: string; worker_grouping_key: string; revision: string | number; state: string;
    lease_expires_at: string | number | null; expiry_scan_at: string | number | null;
    group_data: WorkerHeartbeatGroupRecord | string;
  }): WorkerHeartbeatGroupRecord {
    let group = row.group_data;
    if (typeof group === 'string') {
      try {
        group = JSON.parse(group) as WorkerHeartbeatGroupRecord;
      } catch (error) {
        throw new TypeError('Postgres Worker Heartbeat Group contains invalid JSON', { cause: error });
      }
    }
    const revision = Number(row.revision);
    const leaseExpiresAt = row.lease_expires_at === null ? null : Number(row.lease_expires_at);
    const expiryScanAt = row.expiry_scan_at === null ? null : Number(row.expiry_scan_at);
    const normalizedGroup = {
      ...group,
      expiryScanAt: group.expiryScanAt ?? expiryScanAt,
      pendingExpiryRuns: Array.isArray(group?.pendingExpiryRuns) ? group.pendingExpiryRuns : [],
    };
    if (!group || typeof group !== 'object' || group.namespaceId !== row.namespace_id ||
      group.workerGroupingKey !== row.worker_grouping_key || group.revision !== revision ||
      group.state !== row.state || group.leaseExpiresAt !== leaseExpiresAt ||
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
      throw new TypeError('Postgres Worker Heartbeat Group row has invalid data');
    }
    return {
      ...normalizedGroup,
      activityTaskTokens: [...group.activityTaskTokens],
      pendingExpiryRuns: normalizedGroup.pendingExpiryRuns.map(run => ({ ...run, activityTaskTokens: [...run.activityTaskTokens] })),
    };
  }

  private validateWorkerHeartbeatGroup(group: WorkerHeartbeatGroupRecord): void {
    if (!group.namespaceId || !group.workerGroupingKey || !group.runId ||
      !Number.isSafeInteger(group.revision) || group.revision < 1 || !/^\d+$/.test(group.currentVersion) ||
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
      throw new TypeError('Postgres Worker Heartbeat Group data is invalid');
    }
  }

  async observeTaskQueuePoller(poller: TaskQueuePollerRecord): Promise<void> {
    this.host.assertStarted();
    if (poller.lastPollTime - this.lastTaskQueuePollerCleanupAt >= 60_000 || this.lastTaskQueuePollerCleanupAt === 0) {
      await this.host.pool.query('DELETE FROM task_queue_pollers WHERE last_poll_time < $1', [poller.lastPollTime - 5 * 60_000]);
      this.lastTaskQueuePollerCleanupAt = poller.lastPollTime;
    }
    await withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, poller.namespaceId);
      await client.query(`INSERT INTO task_queue_pollers(
        namespace_id, task_queue, task_queue_type, identity, worker_instance_key, last_poll_time,
        target_pollers, rate_per_second, worker_version_capabilities_data, deployment_options_data
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, worker_instance_key) DO UPDATE SET
        identity = EXCLUDED.identity, last_poll_time = EXCLUDED.last_poll_time,
        target_pollers = EXCLUDED.target_pollers,
        rate_per_second = EXCLUDED.rate_per_second,
        worker_version_capabilities_data = EXCLUDED.worker_version_capabilities_data,
        deployment_options_data = EXCLUDED.deployment_options_data`, [
        poller.namespaceId, poller.taskQueue, poller.taskQueueType, poller.identity, poller.workerInstanceKey,
        poller.lastPollTime, poller.targetPollers ?? 0, poller.ratePerSecond,
        poller.workerVersionCapabilitiesData ? Buffer.from(poller.workerVersionCapabilitiesData) : null,
        poller.deploymentOptionsData ? Buffer.from(poller.deploymentOptionsData) : null,
      ]);
    });
  }

  async recordTaskQueuePollerTarget(poller: import('../domain.js').TaskQueuePollerTargetRecord): Promise<void> {
    this.host.assertStarted();
    if (poller.lastPollTime - this.lastTaskQueuePollerCleanupAt >= 60_000 || this.lastTaskQueuePollerCleanupAt === 0) {
      await this.host.pool.query('DELETE FROM task_queue_pollers WHERE last_poll_time < $1', [poller.lastPollTime - 5 * 60_000]);
      this.lastTaskQueuePollerCleanupAt = poller.lastPollTime;
    }
    await withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, poller.namespaceId);
      await client.query(`INSERT INTO task_queue_pollers(
        namespace_id, task_queue, task_queue_type, identity, worker_instance_key,
        last_poll_time, target_pollers, rate_per_second
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, 0)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, worker_instance_key) DO UPDATE SET
        identity = EXCLUDED.identity, last_poll_time = EXCLUDED.last_poll_time,
        target_pollers = EXCLUDED.target_pollers`, [
        poller.namespaceId, poller.taskQueue, poller.taskQueueType, poller.identity, poller.workerInstanceKey,
        poller.lastPollTime, poller.targetPollers,
      ]);
    });
  }

  async getTaskQueuePollerTargetSummary(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): Promise<{ totalTargetPollers: number; activePollerCount: number }> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      total_target_pollers: string | number;
      active_poller_count: string | number;
    }>(`SELECT
        COALESCE(SUM(CASE WHEN target_pollers > 0 THEN target_pollers ELSE 0 END), 0) AS total_target_pollers,
        COALESCE(SUM(CASE WHEN target_pollers > 0 THEN 1 ELSE 0 END), 0) AS active_poller_count
      FROM task_queue_pollers
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND last_poll_time >= $4`,
    [namespaceId, taskQueue, taskQueueType, sinceTime]);
    return {
      totalTargetPollers: Number(result.rows[0]?.total_target_pollers ?? 0),
      activePollerCount: Number(result.rows[0]?.active_poller_count ?? 0),
    };
  }

  async listTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    sinceTime: number,
  ): Promise<TaskQueuePollerRecord[]> {
    this.host.assertStarted();
    await this.host.pool.query(`DELETE FROM task_queue_pollers
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND last_poll_time < $4`,
    [namespaceId, taskQueue, taskQueueType, sinceTime]);
    const result = await this.host.pool.query<{
      namespace_id: string; task_queue: string; task_queue_type: number; identity: string;
      worker_instance_key: string; last_poll_time: string | number; target_pollers: number | null;
      rate_per_second: string | number;
      worker_version_capabilities_data: Buffer | null; deployment_options_data: Buffer | null;
    }>(`SELECT * FROM task_queue_pollers
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND last_poll_time >= $4
      ORDER BY last_poll_time DESC, identity`, [namespaceId, taskQueue, taskQueueType, sinceTime]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      taskQueue: row.task_queue,
      taskQueueType: Number(row.task_queue_type),
      identity: row.identity,
      workerInstanceKey: row.worker_instance_key,
      lastPollTime: Number(row.last_poll_time),
      targetPollers: Number(row.target_pollers ?? 0),
      ratePerSecond: Number(row.rate_per_second),
      ...(row.worker_version_capabilities_data
        ? { workerVersionCapabilitiesData: new Uint8Array(row.worker_version_capabilities_data) } : {}),
      ...(row.deployment_options_data ? { deploymentOptionsData: new Uint8Array(row.deployment_options_data) } : {}),
    }));
  }

  async deleteTaskQueuePollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
    workerIdentity: string,
  ): Promise<number> {
    this.host.assertStarted();
    const workerKeys = [...new Set([workerInstanceKey, workerIdentity].filter(Boolean))];
    if (workerKeys.length === 0) return 0;
    const result = await this.host.pool.query(`DELETE FROM task_queue_pollers
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
        AND (worker_instance_key = ANY($4::text[]) OR ($5 <> '' AND identity = $5))`,
    [namespaceId, taskQueue, taskQueueType, workerKeys, workerIdentity]);
    return result.rowCount ?? 0;
  }

  async getWorkerConfig(namespaceId: string, resourceId: string, workerInstanceKey = ''): Promise<Record<string, unknown>> {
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

  async getWorkerConfigLayer(namespaceId: string, resourceId: string, workerInstanceKey = ''): Promise<Record<string, unknown>> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ config_json: unknown }>(`SELECT config_json FROM worker_configs
      WHERE namespace_id = $1 AND resource_id = $2 AND worker_instance_key = $3`,
    [namespaceId, resourceId, workerInstanceKey]);
    return result.rows[0] ? jsonValue(result.rows[0].config_json as string | Record<string, unknown>) : {};
  }

  async setWorkerConfig(record: WorkerConfigRecord): Promise<void> {
    this.host.assertStarted();
    await withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, record.namespaceId);
      await client.query(`INSERT INTO worker_configs(
          namespace_id, resource_id, worker_instance_key, config_json, updated_at
        ) VALUES ($1, $2, $3, $4::jsonb, $5)
        ON CONFLICT(namespace_id, resource_id, worker_instance_key) DO UPDATE SET
          config_json = EXCLUDED.config_json, updated_at = EXCLUDED.updated_at`,
      [record.namespaceId, record.resourceId, record.workerInstanceKey, JSON.stringify(record.config), record.updatedAt]);
      await this.host.queueNamespaceReplicationInsideTransaction(client, record.namespaceId);
    });
  }
}
