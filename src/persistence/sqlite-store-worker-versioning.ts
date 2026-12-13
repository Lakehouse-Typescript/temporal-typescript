/**
 * Worker versioning state: legacy build ID compatibility sets, versioning rules, build ID pollers,
 * and the worker versioning projection outbox that publishes versioning changes to Matching.
 *
 * Invariants: rule and compatibility updates run in a transaction after assertNamespaceCanProgress
 * and queue their projection in the same transaction
 * (queueWorkerVersioningProjectionInsideTransaction).
 */
import type {
  WorkerVersioningProjectionOutboxRecord,
  WorkerVersioningProjectionPayload,
  WorkerBuildIdPollerRecord,
} from '../domain.js';
import type { WorkerVersioningRulesRecord } from './store.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';
import { compareStringsOrdinal } from '../string-order.js';

export interface WorkerVersioningProjectionOutboxRow {
  namespace_id: string;
  task_queue: string;
  revision: number;
  attempts: number;
  payload_json: string;
}

export interface WorkerBuildIdPollerRow {
  namespace_id: string;
  task_queue: string;
  build_id: string;
  task_queue_type: number;
  identity: string;
  worker_instance_key: string;
  last_poll_time: number;
}

export interface WorkerVersioningRulesRow {
  namespace_id: string;
  task_queue: string;
  assignment_rules_json: string;
  compatible_redirect_rules_json: string;
  conflict_version: number;
  updated_at: number;
}

export const workerBuildIdPollerRecord = (row: WorkerBuildIdPollerRow): WorkerBuildIdPollerRecord => ({
  namespaceId: row.namespace_id,
  taskQueue: row.task_queue,
  buildId: row.build_id,
  taskQueueType: row.task_queue_type,
  identity: row.identity,
  workerInstanceKey: row.worker_instance_key,
  lastPollTime: row.last_poll_time,
});

export const workerVersioningRulesRecord = (row: WorkerVersioningRulesRow): WorkerVersioningRulesRecord => ({
  namespaceId: row.namespace_id,
  taskQueue: row.task_queue,
  assignmentRules: JSON.parse(row.assignment_rules_json) as Array<Record<string, unknown>>,
  compatibleRedirectRules: JSON.parse(row.compatible_redirect_rules_json) as Array<Record<string, unknown>>,
  conflictVersion: row.conflict_version,
  updatedAt: row.updated_at,
});

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteWorkerVersioningStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteWorkerVersioningStore {
  constructor(private readonly host: SQLiteWorkerVersioningStoreHost) {}

  private workerVersioningProjectionPayloadInsideTransaction(
    namespaceId: string,
    taskQueue: string,
  ): WorkerVersioningProjectionPayload {
    const compatibility = this.host.db.prepare(`SELECT sets_json, updated_at FROM worker_build_id_compatibility
      WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as
      { sets_json: string; updated_at: number } | undefined;
    const rules = this.host.db.prepare(`SELECT assignment_rules_json, compatible_redirect_rules_json,
        conflict_version, updated_at FROM worker_versioning_rules
      WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as {
        assignment_rules_json: string;
        compatible_redirect_rules_json: string;
        conflict_version: number;
        updated_at: number;
      } | undefined;
    return {
      workerBuildIdCompatibility: compatibility ? JSON.parse(compatibility.sets_json) as string[][] : [],
      workerBuildIdCompatibilityUpdatedAt: compatibility?.updated_at ?? 0,
      assignmentRules: rules ? JSON.parse(rules.assignment_rules_json) as Array<Record<string, unknown>> : [],
      compatibleRedirectRules: rules
        ? JSON.parse(rules.compatible_redirect_rules_json) as Array<Record<string, unknown>> : [],
      conflictVersion: rules?.conflict_version ?? 0,
      updatedAt: rules?.updated_at ?? 0,
    };
  }

  queueWorkerVersioningProjectionInsideTransaction(namespaceId: string, taskQueue: string): void {
    const payload = this.workerVersioningProjectionPayloadInsideTransaction(namespaceId, taskQueue);
    this.host.db.prepare(`INSERT INTO worker_versioning_projection_outbox(
        namespace_id, task_queue, revision, payload_json, available_at
      ) VALUES (?, ?, 1, ?, ?)
      ON CONFLICT(namespace_id, task_queue) DO UPDATE SET
        revision = worker_versioning_projection_outbox.revision + 1,
        payload_json = excluded.payload_json,
        available_at = excluded.available_at,
        lease_until = NULL,
        attempts = 0,
        last_error = NULL`)
      .run(namespaceId, taskQueue, JSON.stringify(payload), Date.now());
  }

  initializeWorkerVersioningProjectionOutbox(): void {
    const initialize = this.host.db.transaction(() => {
      const keys = this.host.db.prepare(`SELECT namespace_id, task_queue FROM worker_build_id_compatibility
        UNION SELECT namespace_id, task_queue FROM worker_versioning_rules`).all() as Array<{
          namespace_id: string;
          task_queue: string;
        }>;
      const insert = this.host.db.prepare(`INSERT INTO worker_versioning_projection_outbox(
          namespace_id, task_queue, revision, payload_json, available_at
        ) VALUES (?, ?, 1, ?, ?) ON CONFLICT(namespace_id, task_queue) DO NOTHING`);
      for (const key of keys) {
        const payload = this.workerVersioningProjectionPayloadInsideTransaction(key.namespace_id, key.task_queue);
        insert.run(key.namespace_id, key.task_queue, JSON.stringify(payload), Date.now());
      }
    });
    initialize.immediate();
  }

  claimWorkerVersioningProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkerVersioningProjectionOutboxRecord[] {
    return this.host.db.transaction(() => {
      const rows = this.host.db.prepare(`SELECT * FROM worker_versioning_projection_outbox
        WHERE sent_revision < revision AND available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)
        ORDER BY available_at, namespace_id, task_queue LIMIT ?`).all(
        now, now, Math.max(1, Math.min(500, limit)),
      ) as WorkerVersioningProjectionOutboxRow[];
      const claim = this.host.db.prepare(`UPDATE worker_versioning_projection_outbox SET lease_until = ?
        WHERE namespace_id = ? AND task_queue = ? AND revision = ? AND sent_revision < revision
          AND (lease_until IS NULL OR lease_until <= ?)`);
      const items: WorkerVersioningProjectionOutboxRecord[] = [];
      const leaseUntil = now + leaseMs;
      for (const row of rows) {
        if (claim.run(leaseUntil, row.namespace_id, row.task_queue, row.revision, now).changes !== 1) continue;
        items.push({
          namespaceId: row.namespace_id,
          taskQueue: row.task_queue,
          revision: row.revision,
          attempts: row.attempts,
          payloadJson: row.payload_json,
          leaseUntil,
        });
      }
      return items;
    })();
  }

  completeWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    undeliverableError?: string,
  ): boolean {
    return this.host.db.prepare(`UPDATE worker_versioning_projection_outbox
      SET sent_revision = MAX(sent_revision, ?), lease_until = NULL, last_error = ?
      WHERE namespace_id = ? AND task_queue = ? AND revision >= ? AND lease_until = ?
        AND sent_revision < revision`)
      .run(revision, undeliverableError?.slice(0, 2000) ?? null, namespaceId, taskQueue, revision, leaseUntil).changes > 0;
  }

  retryWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean {
    return this.host.db.prepare(`UPDATE worker_versioning_projection_outbox SET attempts = attempts + 1,
      available_at = ?, lease_until = NULL, last_error = ?
      WHERE namespace_id = ? AND task_queue = ? AND revision = ? AND lease_until = ?
        AND sent_revision < revision`)
      .run(availableAt, error.slice(0, 2000), namespaceId, taskQueue, revision, leaseUntil).changes > 0;
  }

  getWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string): string[][] {
    const row = this.host.db.prepare(`SELECT sets_json FROM worker_build_id_compatibility
      WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as { sets_json: string } | undefined;
    return row ? JSON.parse(row.sets_json) as string[][] : [];
  }

  setWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string, sets: string[][], updatedAt: number): void {
    this.mutateWorkerBuildIdCompatibility(namespaceId, taskQueue, () => sets, updatedAt);
  }

  mutateWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    mutate: (sets: string[][]) => string[][],
    updatedAt: number,
  ): string[][] {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const sets = mutate(this.getWorkerBuildIdCompatibility(namespaceId, taskQueue).map(set => [...set]));
      this.host.db.prepare(`INSERT INTO worker_build_id_compatibility(namespace_id, task_queue, sets_json, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(namespace_id, task_queue) DO UPDATE SET sets_json = excluded.sets_json, updated_at = excluded.updated_at`)
        .run(namespaceId, taskQueue, JSON.stringify(sets), updatedAt);
      this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      this.queueWorkerVersioningProjectionInsideTransaction(namespaceId, taskQueue);
      return sets;
    })();
  }

  getWorkerVersioningRules(namespaceId: string, taskQueue: string): WorkerVersioningRulesRecord {
    const row = this.host.db.prepare(`SELECT * FROM worker_versioning_rules
      WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as WorkerVersioningRulesRow | undefined;
    const compatibility = this.host.db.prepare(`SELECT updated_at FROM worker_build_id_compatibility
      WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as { updated_at: number } | undefined;
    const record = row ? workerVersioningRulesRecord(row) : {
      namespaceId,
      taskQueue,
      assignmentRules: [],
      compatibleRedirectRules: [],
      conflictVersion: 0,
      updatedAt: 0,
    };
    return { ...record, workerBuildIdCompatibilityUpdatedAt: compatibility?.updated_at ?? 0 };
  }

  updateWorkerVersioningRules(record: WorkerVersioningRulesRecord, expectedVersion: number): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(record.namespaceId);
      const update = this.host.db.prepare(`UPDATE worker_versioning_rules SET assignment_rules_json = ?,
          compatible_redirect_rules_json = ?, conflict_version = ?, updated_at = ?
        WHERE namespace_id = ? AND task_queue = ? AND conflict_version = ?`)
        .run(JSON.stringify(record.assignmentRules), JSON.stringify(record.compatibleRedirectRules), record.conflictVersion,
          record.updatedAt, record.namespaceId, record.taskQueue, expectedVersion);
      if (update.changes > 0) {
        this.host.queueNamespaceReplicationInsideTransaction(record.namespaceId);
        this.queueWorkerVersioningProjectionInsideTransaction(record.namespaceId, record.taskQueue);
        return true;
      }
      if (expectedVersion !== 0) return false;
      const insert = this.host.db.prepare(`INSERT INTO worker_versioning_rules(namespace_id, task_queue,
          assignment_rules_json, compatible_redirect_rules_json, conflict_version, updated_at)
        VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(namespace_id, task_queue) DO NOTHING`)
        .run(record.namespaceId, record.taskQueue, JSON.stringify(record.assignmentRules),
          JSON.stringify(record.compatibleRedirectRules), record.conflictVersion, record.updatedAt);
      if (insert.changes) {
        this.host.queueNamespaceReplicationInsideTransaction(record.namespaceId);
        this.queueWorkerVersioningProjectionInsideTransaction(record.namespaceId, record.taskQueue);
      }
      return insert.changes > 0;
    })();
  }

  observeWorkerBuildIdPoller(poller: WorkerBuildIdPollerRecord): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(poller.namespaceId);
      this.host.db.prepare(`INSERT INTO worker_build_id_pollers(namespace_id, task_queue, build_id, task_queue_type,
          identity, worker_instance_key, last_poll_time)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, task_queue, build_id, task_queue_type, worker_instance_key)
        DO UPDATE SET identity = excluded.identity, last_poll_time = excluded.last_poll_time`)
        .run(poller.namespaceId, poller.taskQueue, poller.buildId, poller.taskQueueType,
          poller.identity, poller.workerInstanceKey, poller.lastPollTime);
    }).immediate();
  }

  hasWorkerBuildIdPoller(namespaceId: string, taskQueue: string, buildId: string): boolean {
    return this.host.db.prepare(`SELECT 1 FROM worker_build_id_pollers
      WHERE namespace_id = ? AND task_queue = ? AND build_id = ? LIMIT 1`)
      .get(namespaceId, taskQueue, buildId) !== undefined;
  }

  listWorkerBuildIdPollers(namespaceId: string, taskQueue?: string, buildId?: string): WorkerBuildIdPollerRecord[] {
    const predicates = ['namespace_id = ?'];
    const values: unknown[] = [namespaceId];
    if (taskQueue !== undefined) {
      predicates.push('task_queue = ?');
      values.push(taskQueue);
    }
    if (buildId !== undefined) {
      predicates.push('build_id = ?');
      values.push(buildId);
    }
    const rows = this.host.db.prepare(`SELECT * FROM worker_build_id_pollers WHERE ${predicates.join(' AND ')}
      ORDER BY task_queue, build_id, task_queue_type, worker_instance_key`).all(...values) as WorkerBuildIdPollerRow[];
    return rows.map(workerBuildIdPollerRecord);
  }

  listWorkerBuildIdTaskQueues(namespaceId: string, buildId: string): string[] {
    const taskQueues = new Set(this.listWorkerBuildIdPollers(namespaceId, undefined, buildId).map(poller => poller.taskQueue));
    for (const taskQueue of this.listWorkerBuildIdVersioningTaskQueues(namespaceId, buildId)) taskQueues.add(taskQueue);
    return [...taskQueues].sort(compareStringsOrdinal);
  }

  listWorkerBuildIdVersioningTaskQueues(namespaceId: string, buildId: string): string[] {
    const taskQueues = new Set<string>();
    const compatibilities = this.host.db.prepare(`SELECT task_queue, sets_json FROM worker_build_id_compatibility
      WHERE namespace_id = ?`).all(namespaceId) as Array<{ task_queue: string; sets_json: string }>;
    for (const row of compatibilities) {
      const sets = JSON.parse(row.sets_json) as string[][];
      if (sets.some(set => set.includes(buildId))) taskQueues.add(row.task_queue);
    }
    const rules = this.host.db.prepare(`SELECT task_queue, assignment_rules_json, compatible_redirect_rules_json
      FROM worker_versioning_rules WHERE namespace_id = ?`).all(namespaceId) as Array<{
        task_queue: string;
        assignment_rules_json: string;
        compatible_redirect_rules_json: string;
      }>;
    for (const row of rules) {
      const assignmentRules = JSON.parse(row.assignment_rules_json) as Array<{ rule?: Record<string, unknown> }>;
      const redirects = JSON.parse(row.compatible_redirect_rules_json) as Array<{ rule?: Record<string, unknown> }>;
      if (assignmentRules.some(entry => entry.rule?.targetBuildId === buildId) ||
        redirects.some(entry => entry.rule?.sourceBuildId === buildId || entry.rule?.targetBuildId === buildId)) {
        taskQueues.add(row.task_queue);
      }
    }
    return [...taskQueues].sort(compareStringsOrdinal);
  }
}
