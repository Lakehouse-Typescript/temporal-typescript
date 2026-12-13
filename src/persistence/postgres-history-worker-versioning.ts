/**
 * Worker versioning state: legacy build ID compatibility sets, versioning rules, build ID pollers,
 * and the worker versioning projection outbox that publishes versioning changes to Matching.
 *
 * Invariants:
 * - Rule and compatibility updates run in their own transaction after assertNamespaceCanProgress,
 *   lock the task queue's row FOR UPDATE, and queue their projection in the same transaction
 *   (queueWorkerVersioningProjectionInsideTransaction), so a committed change always has an outbox
 *   row.
 * - Outbox rows are claimed with FOR UPDATE SKIP LOCKED and a lease; complete and retry match the
 *   row's revision.
 */
import type { PoolClient } from 'pg';
import type {
  WorkerVersioningProjectionOutboxRecord,
  WorkerVersioningProjectionPayload,
  WorkerBuildIdPollerRecord,
} from '../domain.js';
import { withPostgresTransaction } from './postgres.js';
import type { WorkerVersioningRulesRecord } from './store.js';
import { jsonValue } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';
import { compareStringsOrdinal } from '../string-order.js';

export interface WorkerVersioningProjectionOutboxRow {
  namespace_id: string;
  task_queue: string;
  revision: string | number;
  attempts: number;
  payload_json: unknown;
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresWorkerVersioningStoreHost = Pick<PostgresHistoryStoreHost,
  'pool' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress' | 'assertStarted'
>;

export class PostgresWorkerVersioningStore {
  constructor(private readonly host: PostgresWorkerVersioningStoreHost) {}

  async getWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string): Promise<string[][]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ sets_json: unknown }>(`SELECT sets_json FROM worker_build_id_compatibility
      WHERE namespace_id = $1 AND task_queue = $2`, [namespaceId, taskQueue]);
    return result.rows[0] ? jsonValue(result.rows[0].sets_json as string | string[][]) : [];
  }

  async setWorkerBuildIdCompatibility(namespaceId: string, taskQueue: string, sets: string[][], updatedAt: number): Promise<void> {
    await this.mutateWorkerBuildIdCompatibility(namespaceId, taskQueue, () => sets, updatedAt);
  }

  async mutateWorkerBuildIdCompatibility(
    namespaceId: string,
    taskQueue: string,
    mutate: (sets: string[][]) => string[][],
    updatedAt: number,
  ): Promise<string[][]> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      await client.query(`INSERT INTO worker_build_id_compatibility(namespace_id, task_queue, sets_json, updated_at)
        VALUES ($1, $2, '[]'::jsonb, 0) ON CONFLICT(namespace_id, task_queue) DO NOTHING`, [namespaceId, taskQueue]);
      const current = await client.query<{ sets_json: unknown }>(`SELECT sets_json FROM worker_build_id_compatibility
        WHERE namespace_id = $1 AND task_queue = $2 FOR UPDATE`, [namespaceId, taskQueue]);
      const currentSets = current.rows[0]
        ? jsonValue(current.rows[0].sets_json as string | string[][])
        : [];
      const sets = mutate(currentSets.map(set => [...set]));
      await client.query(`UPDATE worker_build_id_compatibility SET sets_json = $1::jsonb, updated_at = $2
        WHERE namespace_id = $3 AND task_queue = $4`, [JSON.stringify(sets), updatedAt, namespaceId, taskQueue]);
      await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      await this.queueWorkerVersioningProjectionInsideTransaction(client, namespaceId, taskQueue, updatedAt);
      return sets;
    });
  }

  async getWorkerVersioningRules(namespaceId: string, taskQueue: string): Promise<WorkerVersioningRulesRecord> {
    this.host.assertStarted();
    const [result, compatibility] = await Promise.all([this.host.pool.query<{
      namespace_id: string; task_queue: string; assignment_rules_json: unknown;
      compatible_redirect_rules_json: unknown; conflict_version: string | number; updated_at: string | number;
    }>('SELECT * FROM worker_versioning_rules WHERE namespace_id = $1 AND task_queue = $2', [namespaceId, taskQueue]),
    this.host.pool.query<{ updated_at: string | number }>(`SELECT updated_at FROM worker_build_id_compatibility
      WHERE namespace_id = $1 AND task_queue = $2`, [namespaceId, taskQueue])]);
    const row = result.rows[0];
    const workerBuildIdCompatibilityUpdatedAt = Number(compatibility.rows[0]?.updated_at ?? 0);
    return row ? {
      namespaceId: row.namespace_id,
      taskQueue: row.task_queue,
      assignmentRules: jsonValue(row.assignment_rules_json as string | WorkerVersioningRulesRecord['assignmentRules']),
      compatibleRedirectRules: jsonValue(row.compatible_redirect_rules_json as string | WorkerVersioningRulesRecord['compatibleRedirectRules']),
      conflictVersion: Number(row.conflict_version),
      updatedAt: Number(row.updated_at),
      workerBuildIdCompatibilityUpdatedAt,
    } : {
      namespaceId, taskQueue, assignmentRules: [], compatibleRedirectRules: [], conflictVersion: 0, updatedAt: 0,
      workerBuildIdCompatibilityUpdatedAt,
    };
  }

  async updateWorkerVersioningRules(record: WorkerVersioningRulesRecord, expectedVersion: number): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, record.namespaceId);
      const updated = await client.query(`UPDATE worker_versioning_rules SET assignment_rules_json = $1::jsonb,
          compatible_redirect_rules_json = $2::jsonb, conflict_version = $3, updated_at = $4
        WHERE namespace_id = $5 AND task_queue = $6 AND conflict_version = $7`, [
        JSON.stringify(record.assignmentRules), JSON.stringify(record.compatibleRedirectRules), record.conflictVersion,
        record.updatedAt, record.namespaceId, record.taskQueue, expectedVersion,
      ]);
      if (updated.rowCount) {
        await this.host.queueNamespaceReplicationInsideTransaction(client, record.namespaceId);
        await this.queueWorkerVersioningProjectionInsideTransaction(
          client, record.namespaceId, record.taskQueue, record.updatedAt,
        );
        return true;
      }
      if (expectedVersion !== 0) return false;
      const inserted = await client.query(`INSERT INTO worker_versioning_rules(
          namespace_id, task_queue, assignment_rules_json, compatible_redirect_rules_json, conflict_version, updated_at
        ) VALUES ($1, $2, $3::jsonb, $4::jsonb, $5, $6) ON CONFLICT(namespace_id, task_queue) DO NOTHING`, [
        record.namespaceId, record.taskQueue, JSON.stringify(record.assignmentRules),
        JSON.stringify(record.compatibleRedirectRules), record.conflictVersion, record.updatedAt,
      ]);
      if (inserted.rowCount) {
        await this.host.queueNamespaceReplicationInsideTransaction(client, record.namespaceId);
        await this.queueWorkerVersioningProjectionInsideTransaction(
          client, record.namespaceId, record.taskQueue, record.updatedAt,
        );
      }
      return inserted.rowCount === 1;
    });
  }

  async observeWorkerBuildIdPoller(poller: WorkerBuildIdPollerRecord): Promise<void> {
    this.host.assertStarted();
    await withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, poller.namespaceId);
      await client.query(`INSERT INTO worker_build_id_pollers(
        namespace_id, task_queue, build_id, task_queue_type, identity, worker_instance_key, last_poll_time
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT(namespace_id, task_queue, build_id, task_queue_type, worker_instance_key)
      DO UPDATE SET identity = EXCLUDED.identity, last_poll_time = EXCLUDED.last_poll_time`, [
        poller.namespaceId, poller.taskQueue, poller.buildId, poller.taskQueueType,
        poller.identity, poller.workerInstanceKey, poller.lastPollTime,
      ]);
    });
  }

  async hasWorkerBuildIdPoller(namespaceId: string, taskQueue: string, buildId: string): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(
      `SELECT 1 FROM worker_build_id_pollers
        WHERE namespace_id = $1 AND task_queue = $2 AND build_id = $3 LIMIT 1`,
      [namespaceId, taskQueue, buildId],
    );
    return result.rowCount === 1;
  }

  async listWorkerBuildIdPollers(namespaceId: string, taskQueue?: string, buildId?: string): Promise<WorkerBuildIdPollerRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; task_queue: string; build_id: string; task_queue_type: number;
      identity: string; worker_instance_key: string; last_poll_time: string | number;
    }>(`SELECT * FROM worker_build_id_pollers WHERE namespace_id = $1
        AND ($2::text IS NULL OR task_queue = $2) AND ($3::text IS NULL OR build_id = $3)
      ORDER BY task_queue, build_id, task_queue_type, worker_instance_key`,
    [namespaceId, taskQueue ?? null, buildId ?? null]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      taskQueue: row.task_queue,
      buildId: row.build_id,
      taskQueueType: Number(row.task_queue_type),
      identity: row.identity,
      workerInstanceKey: row.worker_instance_key,
      lastPollTime: Number(row.last_poll_time),
    }));
  }

  async listWorkerBuildIdTaskQueues(namespaceId: string, buildId: string): Promise<string[]> {
    this.host.assertStarted();
    const taskQueues = new Set((await this.listWorkerBuildIdPollers(namespaceId, undefined, buildId))
      .map(poller => poller.taskQueue));
    for (const taskQueue of await this.listWorkerBuildIdVersioningTaskQueues(namespaceId, buildId)) taskQueues.add(taskQueue);
    return [...taskQueues].sort(compareStringsOrdinal);
  }

  async listWorkerBuildIdVersioningTaskQueues(namespaceId: string, buildId: string): Promise<string[]> {
    this.host.assertStarted();
    const taskQueues = new Set<string>();
    const compatibilities = await this.host.pool.query<{ task_queue: string; sets_json: unknown }>(
      'SELECT task_queue, sets_json FROM worker_build_id_compatibility WHERE namespace_id = $1', [namespaceId]);
    for (const row of compatibilities.rows) {
      const sets = jsonValue(row.sets_json as string | string[][]);
      if (sets.some(set => set.includes(buildId))) taskQueues.add(row.task_queue);
    }
    const rules = await this.host.pool.query<{
      task_queue: string; assignment_rules_json: unknown; compatible_redirect_rules_json: unknown;
    }>(`SELECT task_queue, assignment_rules_json, compatible_redirect_rules_json
      FROM worker_versioning_rules WHERE namespace_id = $1`, [namespaceId]);
    for (const row of rules.rows) {
      const assignmentRules = jsonValue(row.assignment_rules_json as string | Array<{ rule?: Record<string, unknown> }>);
      const redirects = jsonValue(row.compatible_redirect_rules_json as string | Array<{ rule?: Record<string, unknown> }>);
      if (assignmentRules.some(entry => entry.rule?.targetBuildId === buildId) ||
        redirects.some(entry => entry.rule?.sourceBuildId === buildId || entry.rule?.targetBuildId === buildId)) {
        taskQueues.add(row.task_queue);
      }
    }
    return [...taskQueues].sort(compareStringsOrdinal);
  }

  private async workerVersioningProjectionPayloadInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
  ): Promise<WorkerVersioningProjectionPayload> {
    const compatibility = await client.query<{ sets_json: unknown; updated_at: string | number }>(
      `SELECT sets_json, updated_at FROM worker_build_id_compatibility
        WHERE namespace_id = $1 AND task_queue = $2`, [namespaceId, taskQueue]);
    const rules = await client.query<{
      assignment_rules_json: unknown;
      compatible_redirect_rules_json: unknown;
      conflict_version: string | number;
      updated_at: string | number;
    }>(`SELECT assignment_rules_json, compatible_redirect_rules_json, conflict_version, updated_at
      FROM worker_versioning_rules WHERE namespace_id = $1 AND task_queue = $2`, [namespaceId, taskQueue]);
    const compatibilityRow = compatibility.rows[0];
    const rulesRow = rules.rows[0];
    return {
      workerBuildIdCompatibility: compatibilityRow
        ? jsonValue(compatibilityRow.sets_json as string | string[][]) : [],
      workerBuildIdCompatibilityUpdatedAt: Number(compatibilityRow?.updated_at ?? 0),
      assignmentRules: rulesRow
        ? jsonValue(rulesRow.assignment_rules_json as string | Array<Record<string, unknown>>) : [],
      compatibleRedirectRules: rulesRow
        ? jsonValue(rulesRow.compatible_redirect_rules_json as string | Array<Record<string, unknown>>) : [],
      conflictVersion: Number(rulesRow?.conflict_version ?? 0),
      updatedAt: Number(rulesRow?.updated_at ?? 0),
    };
  }

  async queueWorkerVersioningProjectionInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    availableAt: number,
  ): Promise<void> {
    const payload = await this.workerVersioningProjectionPayloadInsideTransaction(client, namespaceId, taskQueue);
    await client.query(`INSERT INTO worker_versioning_projection_outbox(
        namespace_id, task_queue, revision, payload_json, available_at
      ) VALUES ($1, $2, 1, $3::jsonb, $4)
      ON CONFLICT(namespace_id, task_queue) DO UPDATE SET
        revision = worker_versioning_projection_outbox.revision + 1,
        payload_json = EXCLUDED.payload_json,
        available_at = EXCLUDED.available_at,
        lease_until = NULL,
        attempts = 0,
        last_error = NULL`,
    [namespaceId, taskQueue, JSON.stringify(payload), availableAt]);
  }

  async initializeWorkerVersioningProjectionOutbox(): Promise<void> {
    await withPostgresTransaction(this.host.pool, async client => {
      const keys = await client.query<{ namespace_id: string; task_queue: string }>(`SELECT namespace_id, task_queue
        FROM worker_build_id_compatibility
        UNION SELECT namespace_id, task_queue FROM worker_versioning_rules`);
      const availableAt = Date.now();
      for (const key of keys.rows) {
        const payload = await this.workerVersioningProjectionPayloadInsideTransaction(client,
          key.namespace_id, key.task_queue);
        await client.query(`INSERT INTO worker_versioning_projection_outbox(
            namespace_id, task_queue, revision, payload_json, available_at
          ) VALUES ($1, $2, 1, $3::jsonb, $4) ON CONFLICT(namespace_id, task_queue) DO NOTHING`,
        [key.namespace_id, key.task_queue, JSON.stringify(payload), availableAt]);
      }
    });
  }

  async claimWorkerVersioningProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkerVersioningProjectionOutboxRecord[]> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<WorkerVersioningProjectionOutboxRow>(`SELECT namespace_id, task_queue,
          revision, attempts, payload_json FROM worker_versioning_projection_outbox
        WHERE sent_revision < revision AND available_at <= $1
          AND (lease_until IS NULL OR lease_until <= $1)
        ORDER BY available_at, namespace_id, task_queue LIMIT $2 FOR UPDATE SKIP LOCKED`,
      [now, Math.max(1, Math.min(500, limit))]);
      const items: WorkerVersioningProjectionOutboxRecord[] = [];
      const leaseUntil = now + leaseMs;
      for (const row of result.rows) {
        const revision = Number(row.revision);
        const claimed = await client.query(`UPDATE worker_versioning_projection_outbox SET lease_until = $1
          WHERE namespace_id = $2 AND task_queue = $3 AND revision = $4 AND sent_revision < revision
            AND (lease_until IS NULL OR lease_until <= $5)`,
        [leaseUntil, row.namespace_id, row.task_queue, revision, now]);
        if (claimed.rowCount !== 1) continue;
        items.push({
          namespaceId: row.namespace_id,
          taskQueue: row.task_queue,
          revision,
          attempts: Number(row.attempts),
          payloadJson: JSON.stringify(row.payload_json),
          leaseUntil,
        });
      }
      return items;
    });
  }

  async completeWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    undeliverableError?: string,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`UPDATE worker_versioning_projection_outbox
      SET sent_revision = GREATEST(sent_revision, $1), lease_until = NULL, last_error = $5
      WHERE namespace_id = $2 AND task_queue = $3 AND revision >= $1 AND lease_until = $4
        AND sent_revision < revision`, [revision, namespaceId, taskQueue, leaseUntil, undeliverableError?.slice(0, 2000) ?? null]);
    return result.rowCount === 1;
  }

  async retryWorkerVersioningProjectionOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`UPDATE worker_versioning_projection_outbox
      SET attempts = attempts + 1, available_at = $1, lease_until = NULL, last_error = $2
      WHERE namespace_id = $3 AND task_queue = $4 AND revision = $5 AND lease_until = $6
        AND sent_revision < revision`,
    [availableAt, error.slice(0, 2000), namespaceId, taskQueue, revision, leaseUntil]);
    return result.rowCount === 1;
  }
}
