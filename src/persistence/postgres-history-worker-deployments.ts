/**
 * Persistence of Worker Deployments, their versions and the pollers observed for them.
 *
 * Invariants: mutations run in their own transaction after assertNamespaceCanProgress; updates are
 * conditional on the caller's expected conflict version. Not shard-fenced.
 */
import type { WorkerDeploymentPollerRecord, WorkerDeploymentRecord, WorkerDeploymentVersionRecord } from '../domain.js';
import type { WorkerDeploymentListCursor, WorkerDeploymentListPage } from './store.js';
import { withPostgresTransaction } from './postgres.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresWorkerDeploymentStoreHost = Pick<PostgresHistoryStoreHost,
  'pool' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress' | 'assertStarted'
>;

export class PostgresWorkerDeploymentStore {
  constructor(private readonly host: PostgresWorkerDeploymentStoreHost) {}

  async createWorkerDeployment(deployment: WorkerDeploymentRecord): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, deployment.namespaceId);
      const result = await client.query(`INSERT INTO worker_deployments(
          namespace_id, deployment_name, info_data, conflict_version, create_request_id, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT(namespace_id, deployment_name) DO NOTHING`, [
        deployment.namespaceId, deployment.name, Buffer.from(deployment.infoData), deployment.conflictVersion,
        deployment.createRequestId, deployment.createdAt,
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, deployment.namespaceId);
      return result.rowCount === 1;
    });
  }

  async getWorkerDeployment(namespaceId: string, name: string): Promise<WorkerDeploymentRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; deployment_name: string; info_data: Buffer;
      conflict_version: string | number; create_request_id: string; created_at: string | number;
    }>('SELECT * FROM worker_deployments WHERE namespace_id = $1 AND deployment_name = $2', [namespaceId, name]);
    const row = result.rows[0];
    return row ? {
      namespaceId: row.namespace_id,
      name: row.deployment_name,
      infoData: new Uint8Array(row.info_data),
      conflictVersion: Number(row.conflict_version),
      createRequestId: row.create_request_id,
      createdAt: Number(row.created_at),
    } : undefined;
  }

  async listWorkerDeployments(namespaceId: string, pageSize: number, offset: number): Promise<WorkerDeploymentRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; deployment_name: string; info_data: Buffer;
      conflict_version: string | number; create_request_id: string; created_at: string | number;
    }>(`SELECT * FROM worker_deployments WHERE namespace_id = $1
      ORDER BY deployment_name LIMIT $2 OFFSET $3`, [namespaceId, pageSize, offset]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      name: row.deployment_name,
      infoData: new Uint8Array(row.info_data),
      conflictVersion: Number(row.conflict_version),
      createRequestId: row.create_request_id,
      createdAt: Number(row.created_at),
    }));
  }

  async listWorkerDeploymentsPage(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): Promise<WorkerDeploymentListPage> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000 ||
      (cursor !== undefined && (!cursor.deploymentName || typeof cursor.deploymentName !== 'string'))) {
      throw new RangeError('Worker Deployment page size or cursor is invalid');
    }
    const result = cursor
      ? await this.host.pool.query<{
        namespace_id: string; deployment_name: string; info_data: Buffer;
        conflict_version: string | number; create_request_id: string; created_at: string | number;
      }>(`SELECT * FROM worker_deployments WHERE namespace_id = $1 AND deployment_name > $2
        ORDER BY deployment_name LIMIT $3`, [namespaceId, cursor.deploymentName, pageSize + 1])
      : await this.host.pool.query<{
        namespace_id: string; deployment_name: string; info_data: Buffer;
        conflict_version: string | number; create_request_id: string; created_at: string | number;
      }>(`SELECT * FROM worker_deployments WHERE namespace_id = $1
        ORDER BY deployment_name LIMIT $2`, [namespaceId, pageSize + 1]);
    const hasMore = result.rows.length > pageSize;
    const records = result.rows.slice(0, pageSize).map(row => ({
      namespaceId: row.namespace_id,
      name: row.deployment_name,
      infoData: new Uint8Array(row.info_data),
      conflictVersion: Number(row.conflict_version),
      createRequestId: row.create_request_id,
      createdAt: Number(row.created_at),
    }));
    const nextCursor = hasMore && records.length ? { deploymentName: records.at(-1)!.name } : undefined;
    return { records, hasMore, ...(nextCursor ? { nextCursor } : {}) };
  }

  async countWorkerDeployments(namespaceId: string): Promise<number> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ count: string | number }>(
      'SELECT COUNT(*) AS count FROM worker_deployments WHERE namespace_id = $1', [namespaceId]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async updateWorkerDeployment(deployment: WorkerDeploymentRecord, expectedConflictVersion: number): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, deployment.namespaceId);
      const result = await client.query(`UPDATE worker_deployments SET info_data = $1, conflict_version = $2
        WHERE namespace_id = $3 AND deployment_name = $4 AND conflict_version = $5`, [
        Buffer.from(deployment.infoData), deployment.conflictVersion, deployment.namespaceId,
        deployment.name, expectedConflictVersion,
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, deployment.namespaceId);
      return result.rowCount === 1;
    });
  }

  async deleteWorkerDeployment(namespaceId: string, name: string): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      const result = await client.query(
        'DELETE FROM worker_deployments WHERE namespace_id = $1 AND deployment_name = $2', [namespaceId, name]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return result.rowCount === 1;
    });
  }

  async createWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, version.namespaceId);
      const result = await client.query(`INSERT INTO worker_deployment_versions(
          namespace_id, deployment_name, build_id, info_data, create_request_id, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT(namespace_id, deployment_name, build_id) DO NOTHING`, [
        version.namespaceId, version.deploymentName, version.buildId, Buffer.from(version.infoData),
        version.createRequestId, version.createdAt,
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, version.namespaceId);
      return result.rowCount === 1;
    });
  }

  async getWorkerDeploymentVersion(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentVersionRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; deployment_name: string; build_id: string; info_data: Buffer;
      create_request_id: string; created_at: string | number;
    }>(`SELECT * FROM worker_deployment_versions
      WHERE namespace_id = $1 AND deployment_name = $2 AND build_id = $3`, [namespaceId, deploymentName, buildId]);
    const row = result.rows[0];
    return row ? {
      namespaceId: row.namespace_id,
      deploymentName: row.deployment_name,
      buildId: row.build_id,
      infoData: new Uint8Array(row.info_data),
      createRequestId: row.create_request_id,
      createdAt: Number(row.created_at),
    } : undefined;
  }

  async listWorkerDeploymentVersions(namespaceId: string, deploymentName: string): Promise<WorkerDeploymentVersionRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; deployment_name: string; build_id: string; info_data: Buffer;
      create_request_id: string; created_at: string | number;
    }>(`SELECT * FROM worker_deployment_versions
      WHERE namespace_id = $1 AND deployment_name = $2 ORDER BY created_at DESC, build_id`,
    [namespaceId, deploymentName]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      deploymentName: row.deployment_name,
      buildId: row.build_id,
      infoData: new Uint8Array(row.info_data),
      createRequestId: row.create_request_id,
      createdAt: Number(row.created_at),
    }));
  }

  async updateWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, version.namespaceId);
      const result = await client.query(`UPDATE worker_deployment_versions SET info_data = $1
        WHERE namespace_id = $2 AND deployment_name = $3 AND build_id = $4`, [
        Buffer.from(version.infoData), version.namespaceId, version.deploymentName, version.buildId,
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, version.namespaceId);
      return result.rowCount === 1;
    });
  }

  async deleteWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      const result = await client.query(`DELETE FROM worker_deployment_versions
        WHERE namespace_id = $1 AND deployment_name = $2 AND build_id = $3`, [namespaceId, deploymentName, buildId]);
      const pollers = await client.query(`DELETE FROM worker_deployment_pollers
        WHERE namespace_id = $1 AND deployment_name = $2 AND build_id = $3`, [namespaceId, deploymentName, buildId]);
      const changed = Boolean(result.rowCount || pollers.rowCount);
      if (changed) await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return changed;
    });
  }

  async observeWorkerDeploymentPoller(poller: WorkerDeploymentPollerRecord): Promise<void> {
    this.host.assertStarted();
    await this.host.pool.query(`INSERT INTO worker_deployment_pollers(
        namespace_id, deployment_name, build_id, task_queue, task_queue_type, identity, worker_instance_key, last_poll_time
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
      ON CONFLICT(namespace_id, deployment_name, build_id, task_queue, task_queue_type, worker_instance_key)
      DO UPDATE SET identity = EXCLUDED.identity, last_poll_time = EXCLUDED.last_poll_time`, [
      poller.namespaceId, poller.deploymentName, poller.buildId, poller.taskQueue, poller.taskQueueType,
      poller.identity, poller.workerInstanceKey, poller.lastPollTime,
    ]);
  }

  async listWorkerDeploymentPollers(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; deployment_name: string; build_id: string; task_queue: string;
      task_queue_type: number; identity: string; worker_instance_key: string; last_poll_time: string | number;
    }>(`SELECT * FROM worker_deployment_pollers
      WHERE namespace_id = $1 AND deployment_name = $2 AND build_id = $3
      ORDER BY task_queue, worker_instance_key`, [namespaceId, deploymentName, buildId]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      deploymentName: row.deployment_name,
      buildId: row.build_id,
      taskQueue: row.task_queue,
      taskQueueType: Number(row.task_queue_type),
      identity: row.identity,
      workerInstanceKey: row.worker_instance_key,
      lastPollTime: Number(row.last_poll_time),
    }));
  }

  async listWorkerDeploymentPollersByQueue(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; deployment_name: string; build_id: string; task_queue: string;
      task_queue_type: number; identity: string; worker_instance_key: string; last_poll_time: string | number;
    }>(`SELECT * FROM worker_deployment_pollers
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
      ORDER BY deployment_name, build_id, worker_instance_key`, [namespaceId, taskQueue, taskQueueType]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      deploymentName: row.deployment_name,
      buildId: row.build_id,
      taskQueue: row.task_queue,
      taskQueueType: Number(row.task_queue_type),
      identity: row.identity,
      workerInstanceKey: row.worker_instance_key,
      lastPollTime: Number(row.last_poll_time),
    }));
  }
}
