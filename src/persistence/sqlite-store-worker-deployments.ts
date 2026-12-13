/**
 * Persistence of Worker Deployments, their versions and the pollers observed for them.
 *
 * Invariants: mutations run in a transaction after assertNamespaceCanProgress; updates are
 * conditional on the caller's expected conflict version.
 */
import type { WorkerDeploymentPollerRecord, WorkerDeploymentRecord, WorkerDeploymentVersionRecord } from '../domain.js';
import type { WorkerDeploymentListCursor, WorkerDeploymentListPage } from './store.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface WorkerDeploymentRow {
  namespace_id: string;
  deployment_name: string;
  info_data: Buffer;
  conflict_version: number;
  create_request_id: string;
  created_at: number;
}

export interface WorkerDeploymentVersionRow {
  namespace_id: string;
  deployment_name: string;
  build_id: string;
  info_data: Buffer;
  create_request_id: string;
  created_at: number;
}

export interface WorkerDeploymentPollerRow {
  namespace_id: string;
  deployment_name: string;
  build_id: string;
  task_queue: string;
  task_queue_type: number;
  identity: string;
  worker_instance_key: string;
  last_poll_time: number;
}

export const workerDeploymentRecord = (row: WorkerDeploymentRow): WorkerDeploymentRecord => ({
  namespaceId: row.namespace_id,
  name: row.deployment_name,
  infoData: new Uint8Array(row.info_data),
  conflictVersion: row.conflict_version,
  createRequestId: row.create_request_id,
  createdAt: row.created_at,
});

export const workerDeploymentVersionRecord = (row: WorkerDeploymentVersionRow): WorkerDeploymentVersionRecord => ({
  namespaceId: row.namespace_id,
  deploymentName: row.deployment_name,
  buildId: row.build_id,
  infoData: new Uint8Array(row.info_data),
  createRequestId: row.create_request_id,
  createdAt: row.created_at,
});

export const workerDeploymentPollerRecord = (row: WorkerDeploymentPollerRow): WorkerDeploymentPollerRecord => ({
  namespaceId: row.namespace_id,
  deploymentName: row.deployment_name,
  buildId: row.build_id,
  taskQueue: row.task_queue,
  taskQueueType: row.task_queue_type,
  identity: row.identity,
  workerInstanceKey: row.worker_instance_key,
  lastPollTime: row.last_poll_time,
});

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteWorkerDeploymentStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteWorkerDeploymentStore {
  constructor(private readonly host: SQLiteWorkerDeploymentStoreHost) {}

  createWorkerDeployment(deployment: WorkerDeploymentRecord): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(deployment.namespaceId);
      const result = this.host.db.prepare(`INSERT INTO worker_deployments
        (namespace_id, deployment_name, info_data, conflict_version, create_request_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(namespace_id, deployment_name) DO NOTHING`)
        .run(deployment.namespaceId, deployment.name, Buffer.from(deployment.infoData), deployment.conflictVersion,
          deployment.createRequestId, deployment.createdAt);
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(deployment.namespaceId);
      return result.changes > 0;
    })();
  }

  getWorkerDeployment(namespaceId: string, name: string): WorkerDeploymentRecord | undefined {
    const row = this.host.db.prepare('SELECT * FROM worker_deployments WHERE namespace_id = ? AND deployment_name = ?')
      .get(namespaceId, name) as WorkerDeploymentRow | undefined;
    return row ? workerDeploymentRecord(row) : undefined;
  }

  listWorkerDeployments(namespaceId: string, pageSize: number, offset: number): WorkerDeploymentRecord[] {
    return (this.host.db.prepare(`SELECT * FROM worker_deployments WHERE namespace_id = ?
      ORDER BY deployment_name LIMIT ? OFFSET ?`).all(namespaceId, pageSize, offset) as WorkerDeploymentRow[])
      .map(workerDeploymentRecord);
  }

  listWorkerDeploymentsPage(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkerDeploymentListCursor,
  ): WorkerDeploymentListPage {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000 ||
      (cursor !== undefined && (!cursor.deploymentName || typeof cursor.deploymentName !== 'string'))) {
      throw new RangeError('Worker Deployment page size or cursor is invalid');
    }
    const rows = cursor
      ? this.host.db.prepare(`SELECT * FROM worker_deployments WHERE namespace_id = ? AND deployment_name > ?
        ORDER BY deployment_name LIMIT ?`).all(namespaceId, cursor.deploymentName, pageSize + 1) as WorkerDeploymentRow[]
      : this.host.db.prepare(`SELECT * FROM worker_deployments WHERE namespace_id = ?
        ORDER BY deployment_name LIMIT ?`).all(namespaceId, pageSize + 1) as WorkerDeploymentRow[];
    const hasMore = rows.length > pageSize;
    const records = rows.slice(0, pageSize).map(workerDeploymentRecord);
    const nextCursor = hasMore && records.length ? { deploymentName: records.at(-1)!.name } : undefined;
    return { records, hasMore, ...(nextCursor ? { nextCursor } : {}) };
  }

  countWorkerDeployments(namespaceId: string): number {
    const row = this.host.db.prepare('SELECT COUNT(*) AS count FROM worker_deployments WHERE namespace_id = ?')
      .get(namespaceId) as { count: number };
    return row.count;
  }

  updateWorkerDeployment(deployment: WorkerDeploymentRecord, expectedConflictVersion: number): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(deployment.namespaceId);
      const result = this.host.db.prepare(`UPDATE worker_deployments SET info_data = ?, conflict_version = ?
        WHERE namespace_id = ? AND deployment_name = ? AND conflict_version = ?`)
        .run(Buffer.from(deployment.infoData), deployment.conflictVersion, deployment.namespaceId, deployment.name, expectedConflictVersion);
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(deployment.namespaceId);
      return result.changes > 0;
    })();
  }

  deleteWorkerDeployment(namespaceId: string, name: string): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const deleted = this.host.db.prepare('DELETE FROM worker_deployments WHERE namespace_id = ? AND deployment_name = ?')
        .run(namespaceId, name).changes > 0;
      if (deleted) this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return deleted;
    })();
  }

  createWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(version.namespaceId);
      const result = this.host.db.prepare(`INSERT INTO worker_deployment_versions
        (namespace_id, deployment_name, build_id, info_data, create_request_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(namespace_id, deployment_name, build_id) DO NOTHING`)
        .run(version.namespaceId, version.deploymentName, version.buildId, Buffer.from(version.infoData),
          version.createRequestId, version.createdAt);
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(version.namespaceId);
      return result.changes > 0;
    })();
  }

  getWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): WorkerDeploymentVersionRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM worker_deployment_versions
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`).get(namespaceId, deploymentName, buildId) as WorkerDeploymentVersionRow | undefined;
    return row ? workerDeploymentVersionRecord(row) : undefined;
  }

  listWorkerDeploymentVersions(namespaceId: string, deploymentName: string): WorkerDeploymentVersionRecord[] {
    return (this.host.db.prepare(`SELECT * FROM worker_deployment_versions
      WHERE namespace_id = ? AND deployment_name = ? ORDER BY created_at DESC, build_id`)
      .all(namespaceId, deploymentName) as WorkerDeploymentVersionRow[]).map(workerDeploymentVersionRecord);
  }

  updateWorkerDeploymentVersion(version: WorkerDeploymentVersionRecord): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(version.namespaceId);
      const result = this.host.db.prepare(`UPDATE worker_deployment_versions SET info_data = ?
        WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`)
        .run(Buffer.from(version.infoData), version.namespaceId, version.deploymentName, version.buildId);
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(version.namespaceId);
      return result.changes > 0;
    })();
  }

  deleteWorkerDeploymentVersion(namespaceId: string, deploymentName: string, buildId: string): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const deleted = this.host.db.prepare(`DELETE FROM worker_deployment_versions
        WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`)
        .run(namespaceId, deploymentName, buildId).changes > 0;
      const deletedPollers = this.host.db.prepare(`DELETE FROM worker_deployment_pollers
        WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`)
        .run(namespaceId, deploymentName, buildId).changes > 0;
      const changed = deleted || deletedPollers;
      if (changed) this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return changed;
    })();
  }

  observeWorkerDeploymentPoller(poller: WorkerDeploymentPollerRecord): void {
    this.host.db.prepare(`INSERT INTO worker_deployment_pollers
      (namespace_id, deployment_name, build_id, task_queue, task_queue_type, identity, worker_instance_key, last_poll_time)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(namespace_id, deployment_name, build_id, task_queue, task_queue_type, worker_instance_key)
      DO UPDATE SET identity = excluded.identity, last_poll_time = excluded.last_poll_time`)
      .run(poller.namespaceId, poller.deploymentName, poller.buildId, poller.taskQueue, poller.taskQueueType,
        poller.identity, poller.workerInstanceKey, poller.lastPollTime);
  }

  listWorkerDeploymentPollers(namespaceId: string, deploymentName: string, buildId: string): WorkerDeploymentPollerRecord[] {
    return (this.host.db.prepare(`SELECT * FROM worker_deployment_pollers
      WHERE namespace_id = ? AND deployment_name = ? AND build_id = ? ORDER BY task_queue, worker_instance_key`)
      .all(namespaceId, deploymentName, buildId) as WorkerDeploymentPollerRow[]).map(workerDeploymentPollerRecord);
  }

  listWorkerDeploymentPollersByQueue(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): WorkerDeploymentPollerRecord[] {
    return (this.host.db.prepare(`SELECT * FROM worker_deployment_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
      ORDER BY deployment_name, build_id, worker_instance_key`)
      .all(namespaceId, taskQueue, taskQueueType) as WorkerDeploymentPollerRow[]).map(workerDeploymentPollerRecord);
  }
}
