/**
 * Persistence of CHASM executions: create, read and list executions with their nodes, tasks and
 * visibility, task leasing and completion, transitions, update-with-start, and deletion.
 *
 * Invariants:
 * - Every write runs in an owned-shard transaction for the execution's History shard and checks
 *   assertNamespaceCanProgress inside it.
 * - createChasmExecution and commitChasmUpdateWithStart take a transaction-scoped advisory lock on
 *   (namespace, archetype, business ID), so two hosts cannot create the same current execution
 *   concurrently.
 * - Transitions are conditional on the expected transition count and a running or paused state;
 *   renewing, completing and retrying a task match its lease owner.
 * - Methods named *InsideTransaction never open, commit or roll back a transaction: they run on the
 *   caller's client inside a transaction the caller already opened and fenced.
 */
import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import {
  type ChasmExecutionKey,
  type ChasmExecutionFilter,
  type ChasmExecutionListEntry,
  type ChasmExecutionRecord,
  type ChasmExecutionPage,
  type ChasmExecutionPageCursor,
  type ChasmNodeRecord,
  type ChasmTaskRecord,
  type ChasmTransitionCommit,
  type ChasmVisibilitySnapshot,
  type ChasmUpdateWithStartCommit,
  type ChasmUpdateWithStartCommitResult,
  NamespaceProgressStoppedError,
  type NewChasmExecution,
  HistoryShardOwnershipLostError,
  type VisibilityQueryExpression,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { isVisibilityMembershipType, negateVisibilityQueryExpression, tokenizeText } from '../visibility-query.js';
import { normalizeChasmVisibilityValues } from '../chasm/visibility.js';
import {
  type ChasmExecutionRow,
  chasmExecutionRecord,
  type ChasmNodeRow,
  chasmNodeRecord,
  type ChasmTaskRow,
  chasmTaskRecord,
  integerColumnParameter,
  numberValue,
} from './postgres-history-rows.js';
import { postgresOrdinalText } from './postgres-string-order.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

export interface ChasmExecutionListRow extends ChasmExecutionRow {
  memo: Uint8Array | null;
  search_attributes_json: Record<string, unknown> | string | null;
}

export function chasmExecutionListEntry(row: ChasmExecutionListRow): ChasmExecutionListEntry {
  const searchAttributes = typeof row.search_attributes_json === 'string'
    ? JSON.parse(row.search_attributes_json) as Record<string, unknown>
    : row.search_attributes_json ?? {};
  return {
    ...chasmExecutionRecord(row),
    ...(row.memo === null ? {} : { memo: new Uint8Array(row.memo) }),
    searchAttributes,
  };
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresChasmStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'localClusterName' | 'coordinator' | 'pool'
  | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress' | 'assertStarted'
>;

export class PostgresChasmStore {
  constructor(private readonly host: PostgresChasmStoreHost) {}

  async createChasmExecution(input: NewChasmExecution): Promise<boolean> {
    this.host.assertStarted();
    const record = input.record;
    this.validateChasmExecutionRecord(record, 1);
    for (const node of input.nodes) this.validateChasmNode(record, node, record.transitionCount);
    for (const task of input.tasks ?? []) this.validateChasmTask(record, task, record.transitionCount);
    return this.host.coordinator.withOwnedShardsTransaction([record.historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, record.namespaceId);
      await this.lockChasmBusinessKey(client, record);
      const duplicateRequest = record.createRequestId
        ? await client.query(`SELECT 1 FROM chasm_executions
            WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND create_request_id = $4 LIMIT 1`,
          [record.namespaceId, record.archetypeId, record.businessId, record.createRequestId])
        : undefined;
      if (duplicateRequest?.rowCount) return false;
      const current = await client.query<{ state: ChasmExecutionRecord['state'] }>(`SELECT state FROM chasm_executions
        WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND state IN ('running', 'paused')
        LIMIT 1 FOR UPDATE`,
      [record.namespaceId, record.archetypeId, record.businessId]);
      if (current.rows[0]?.state === 'running' || current.rows[0]?.state === 'paused') return false;
      const inserted = await client.query(`INSERT INTO chasm_executions(
          namespace_id, archetype_id, business_id, run_id, history_shard_id, create_request_id,
          state, transition_count, start_time, last_update_time, close_time, data, data_encoding
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        ON CONFLICT DO NOTHING RETURNING run_id`, [
        record.namespaceId, record.archetypeId, record.businessId, record.runId, record.historyShardId,
        record.createRequestId, record.state, record.transitionCount, record.startTime, record.lastUpdateTime,
        record.closeTime ?? null, record.data ?? null, record.dataEncoding,
      ]);
      if (!inserted.rowCount) return false;
      if (input.visibility) await this.replaceChasmVisibilityInsideTransaction(client, record, input.visibility);
      for (const node of input.nodes) await this.upsertChasmNodeInsideTransaction(client, node);
      for (const task of input.tasks ?? []) await this.insertChasmTaskInsideTransaction(client, task);
      await this.host.queueNamespaceReplicationInsideTransaction(client, record.namespaceId);
      return true;
    });
  }

  async listChasmExecutions(
    filter: ChasmExecutionFilter,
    pageSize: number,
    offset: number,
  ): Promise<ChasmExecutionListEntry[]> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000 ||
      !Number.isSafeInteger(offset) || offset < 0) {
      throw new Error('CHASM execution page size or offset is invalid');
    }
    const where = this.chasmExecutionFilterSql(filter, 1);
    const order = this.chasmExecutionOrderSql(filter, where.values.length + 1);
    const values = [...where.values, ...order.values];
    const limitParameter = values.length + 1;
    values.push(pageSize, offset);
    const result = await this.host.pool.query<ChasmExecutionListRow>(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE ${where.sql}
      ORDER BY ${order.sql}
      LIMIT $${limitParameter} OFFSET $${limitParameter + 1}`, values);
    return result.rows.map(chasmExecutionListEntry);
  }

  async listChasmExecutionsPage(
    filter: ChasmExecutionFilter,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): Promise<ChasmExecutionPage> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000 ||
      filter.orderBy?.length || cursor && (!cursor.businessId || !cursor.runId || cursor.historyShardId !== undefined)) {
      throw new Error('CHASM execution cursor page is invalid');
    }
    const where = this.chasmExecutionFilterSql(filter, 1);
    const cursorParameter = where.values.length + 1;
    const cursorSql = cursor
      ? `AND (executions.business_id, executions.run_id) > ($${cursorParameter}, $${cursorParameter + 1})`
      : '';
    const values = [
      ...where.values,
      ...(cursor ? [cursor.businessId, cursor.runId] : []),
      pageSize + 1,
    ];
    const result = await this.host.pool.query<ChasmExecutionListRow>(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE ${where.sql} ${cursorSql}
      ORDER BY executions.business_id ASC, executions.run_id ASC
      LIMIT $${values.length}`, values);
    const hasMore = result.rows.length > pageSize;
    const records = result.rows.slice(0, pageSize).map(chasmExecutionListEntry);
    const last = records.at(-1);
    return {
      records,
      hasMore,
      ...(last ? { nextCursor: { businessId: last.businessId, runId: last.runId } } : {}),
    };
  }

  async visitChasmExecutions(
    filter: ChasmExecutionFilter,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void> {
    const pageSize = 1000;
    let cursor: { businessId: string; runId: string } | undefined;
    for (;;) {
      const where = this.chasmExecutionFilterSql(filter, 1);
      const cursorParameter = where.values.length + 1;
      const cursorSql = cursor
        ? `AND (executions.business_id, executions.run_id) > ($${cursorParameter}, $${cursorParameter + 1})`
        : '';
      const values = cursor
        ? [...where.values, cursor.businessId, cursor.runId, pageSize]
        : [...where.values, pageSize];
      const limitParameter = values.length;
      const result = await this.host.pool.query<ChasmExecutionListRow>(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
        FROM chasm_executions AS executions
        LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
        WHERE ${where.sql} ${cursorSql}
        ORDER BY executions.business_id ASC, executions.run_id ASC
        LIMIT $${limitParameter}`, values);
      if (!result.rows.length) return;
      for (const row of result.rows) await visitor(chasmExecutionListEntry(row));
      const last = result.rows[result.rows.length - 1]!;
      cursor = { businessId: last.business_id, runId: last.run_id };
      if (result.rows.length < pageSize) return;
    }
  }

  async listActiveChasmExecutions(namespaceId: string, archetypeId: number): Promise<ChasmExecutionListEntry[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ChasmExecutionListRow>(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE executions.namespace_id = $1 AND executions.archetype_id = $2
        AND executions.state IN ('running', 'paused')
      ORDER BY executions.start_time DESC, ${postgresOrdinalText('executions.business_id')} ASC,
        ${postgresOrdinalText('executions.run_id')} ASC`, [namespaceId, archetypeId]);
    return result.rows.map(chasmExecutionListEntry);
  }

  async countChasmExecutions(filter: ChasmExecutionFilter): Promise<number> {
    this.host.assertStarted();
    const where = this.chasmExecutionFilterSql(filter, 1);
    const result = await this.host.pool.query<{ count: string | number }>(
      `SELECT COUNT(*) AS count FROM chasm_executions AS executions WHERE ${where.sql}`,
      where.values,
    );
    return Number(result.rows[0]?.count ?? 0);
  }

  async hasChasmExecutions(filter: ChasmExecutionFilter): Promise<boolean> {
    this.host.assertStarted();
    const where = this.chasmExecutionFilterSql(filter, 1);
    const result = await this.host.pool.query<{ value: number }>(
      `SELECT 1 AS value FROM chasm_executions AS executions WHERE ${where.sql} LIMIT 1`,
      where.values,
    );
    return result.rows.length > 0;
  }

  async getChasmExecutionWithVisibility(key: ChasmExecutionKey): Promise<ChasmExecutionListEntry | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ChasmExecutionListRow>(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE executions.namespace_id = $1 AND executions.archetype_id = $2
        AND executions.business_id = $3 AND executions.run_id = $4`, [
      key.namespaceId, key.archetypeId, key.businessId, key.runId,
    ]);
    return result.rows[0] ? chasmExecutionListEntry(result.rows[0]) : undefined;
  }

  async getChasmExecution(key: ChasmExecutionKey): Promise<ChasmExecutionRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ChasmExecutionRow>(`SELECT * FROM chasm_executions
      WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4`,
    [key.namespaceId, key.archetypeId, key.businessId, key.runId]);
    return result.rows[0] ? chasmExecutionRecord(result.rows[0]) : undefined;
  }

  async getCurrentChasmExecution(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
  ): Promise<ChasmExecutionRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ChasmExecutionRow>(`SELECT * FROM chasm_executions
      WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3
      ORDER BY (state IN ('running', 'paused')) DESC, start_time DESC, run_id DESC LIMIT 1`, [namespaceId, archetypeId, businessId]);
    return result.rows[0] ? chasmExecutionRecord(result.rows[0]) : undefined;
  }

  async getChasmExecutionByCreateRequest(
    namespaceId: string, businessId: string, archetypeId: number, requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    this.host.assertStarted();
    if (!requestId) return undefined;
    const result = await this.host.pool.query<ChasmExecutionRow>(`SELECT * FROM chasm_executions
      WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND create_request_id = $4`,
    [namespaceId, archetypeId, businessId, requestId]);
    return result.rows[0] ? chasmExecutionRecord(result.rows[0]) : undefined;
  }

  async getChasmUpdateWithStartRequest(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    this.host.assertStarted();
    if (!requestId) return undefined;
    const result = await this.host.pool.query<ChasmExecutionRow>(`SELECT execution.* FROM chasm_update_requests AS request
      JOIN chasm_executions AS execution USING (namespace_id, archetype_id, business_id, run_id)
      WHERE request.namespace_id = $1 AND request.business_id = $2 AND request.archetype_id = $3
        AND request.request_id = $4`, [namespaceId, businessId, archetypeId, requestId]);
    return result.rows[0] ? chasmExecutionRecord(result.rows[0]) : undefined;
  }

  async listChasmNodes(key: ChasmExecutionKey): Promise<ChasmNodeRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ChasmNodeRow>(`SELECT * FROM chasm_nodes
      WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4 ORDER BY path_json`,
    [key.namespaceId, key.archetypeId, key.businessId, key.runId]);
    return result.rows.map(chasmNodeRecord);
  }

  async listChasmTasks(key: ChasmExecutionKey): Promise<ChasmTaskRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ChasmTaskRow>(`SELECT * FROM chasm_tasks
      WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
      ORDER BY transition_count, transition_offset`,
    [key.namespaceId, key.archetypeId, key.businessId, key.runId]);
    return result.rows.map(chasmTaskRecord);
  }

  async getChasmTimeSkippingTarget(
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): Promise<{ blocked: boolean; targetTime?: number }> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(targetTime) || targetTime < now ||
      !Number.isSafeInteger(leaseNow) || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      taskTypeIds.some(id => !Number.isSafeInteger(id) || id <= 0 || id > 0xffff_ffff)) {
      throw new Error('CHASM time-skipping request is invalid');
    }
    if (taskTypeIds.length === 0) return { blocked: false };
    const result = await this.host.pool.query<{ blocked: boolean; target_time: string | number | null }>(`SELECT
        EXISTS(SELECT 1 FROM chasm_tasks WHERE task_type_id = ANY($1::bigint[]) AND
          (state = 'leased' OR (state = 'queued' AND available_at <= $2))) AS blocked,
        (SELECT MIN(available_at) FROM chasm_tasks WHERE task_type_id = ANY($1::bigint[])
          AND state = 'queued' AND available_at > $2 AND available_at <= $3) AS target_time`,
    [taskTypeIds, now, targetTime]);
    const row = result.rows[0];
    if (!row || row.blocked) return { blocked: true };
    const next = numberValue(row.target_time);
    return next === null ? { blocked: false } : { blocked: false, targetTime: next };
  }

  async leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow = now,
  ): Promise<ChasmTaskRecord | undefined> {
    this.host.assertStarted();
    this.validateChasmTaskLease(now, leaseMs, leaseOwner, taskTypeIds, leaseNow);
    if (taskTypeIds.length === 0) return undefined;
    const candidates = await this.host.pool.query<{
      id: string;
      namespace_id: string;
      business_id: string;
      history_shard_id: string | number;
    }>(`SELECT task.id, task.namespace_id, task.business_id, execution.history_shard_id
      FROM chasm_tasks AS task
      JOIN chasm_executions AS execution USING (namespace_id, archetype_id, business_id, run_id)
      JOIN namespaces ON namespaces.id = task.namespace_id AND namespaces.state IN (1, 2)
        AND namespaces.active_cluster_name = $3
      JOIN history_shards AS shard ON shard.shard_id = execution.history_shard_id
        AND shard.owner_id = $4 AND shard.lease_until > $5
      WHERE task.task_type_id = ANY($1::bigint[]) AND task.available_at <= $2
        AND (task.state = 'queued' OR (task.state = 'leased' AND task.lease_until <= $5))
      ORDER BY task.available_at, task.scheduled_time NULLS FIRST, task.transition_count,
        task.transition_offset, task.id LIMIT 50`, [taskTypeIds, now, this.host.localClusterName, this.host.coordinator.hostId, leaseNow]);
    for (const candidate of candidates.rows) {
      try {
        const claimed = await this.host.coordinator.withOwnedShardsTransaction(
          [Number(candidate.history_shard_id)], async client => {
            await this.host.assertNamespaceCanProgress(client, candidate.namespace_id);
            const result = await client.query<ChasmTaskRow>(`UPDATE chasm_tasks SET state = 'leased',
              attempt = attempt + 1, lease_owner = $1, lease_until = $2
              WHERE id = $3 AND available_at <= $4
                AND (state = 'queued' OR (state = 'leased' AND lease_until <= $5))
              RETURNING *`, [leaseOwner, leaseNow + leaseMs, candidate.id, now, leaseNow]);
            return result.rows[0] ? chasmTaskRecord(result.rows[0]) : undefined;
          },
        );
        if (claimed) return claimed;
      } catch (error) {
        if (error instanceof HistoryShardOwnershipLostError || error instanceof NamespaceProgressStoppedError) continue;
        throw error;
      }
    }
    return undefined;
  }

  async renewChasmTaskLease(id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number): Promise<boolean> {
    this.host.assertStarted();
    if (!id || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(now) || !Number.isSafeInteger(leaseUntil) || leaseUntil <= now) {
      throw new Error('CHASM task lease renewal is invalid');
    }
    const identity = await this.chasmTaskExecutionIdentity(id);
    if (!identity) return false;
    return this.host.coordinator.withOwnedShardsTransaction([identity.historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, identity.namespaceId);
      const result = await client.query(`UPDATE chasm_tasks SET lease_until = $1
        WHERE id = $2 AND state = 'leased' AND lease_owner = $3 AND attempt = $4 AND lease_until > $5`,
      [leaseUntil, id, leaseOwner, attempt, now]);
      return result.rowCount === 1;
    });
  }

  async completeChasmTask(id: string, leaseOwner: string, attempt: number): Promise<boolean> {
    this.host.assertStarted();
    if (!id || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1) {
      throw new Error('CHASM task completion claim is invalid');
    }
    const identity = await this.chasmTaskExecutionIdentity(id);
    if (!identity) return false;
    return this.host.coordinator.withOwnedShardsTransaction([identity.historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, identity.namespaceId);
      const result = await client.query(`UPDATE chasm_tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE id = $1 AND state = 'leased' AND lease_owner = $2 AND attempt = $3`, [id, leaseOwner, attempt]);
      if (result.rowCount === 1) await this.host.queueNamespaceReplicationInsideTransaction(client, identity.namespaceId);
      return result.rowCount === 1;
    });
  }

  async retryChasmTask(id: string, leaseOwner: string, attempt: number, availableAt: number): Promise<boolean> {
    this.host.assertStarted();
    if (!id || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1 || !Number.isSafeInteger(availableAt)) {
      throw new Error('CHASM task retry is invalid');
    }
    const identity = await this.chasmTaskExecutionIdentity(id);
    if (!identity) return false;
    return this.host.coordinator.withOwnedShardsTransaction([identity.historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, identity.namespaceId);
      const result = await client.query(`UPDATE chasm_tasks SET state = 'queued', available_at = $1,
          lease_owner = NULL, lease_until = NULL
        WHERE id = $2 AND state = 'leased' AND lease_owner = $3 AND attempt = $4`, [availableAt, id, leaseOwner, attempt]);
      if (result.rowCount === 1) await this.host.queueNamespaceReplicationInsideTransaction(client, identity.namespaceId);
      return result.rowCount === 1;
    });
  }

  async scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number): Promise<boolean> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff ||
      !Number.isSafeInteger(now)) {
      throw new Error('CHASM deletion schedule is invalid');
    }
    const result = await this.host.pool.query<{ history_shard_id: string | number }>(`SELECT history_shard_id
      FROM chasm_executions WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4`,
    [key.namespaceId, key.archetypeId, key.businessId, key.runId]);
    const historyShardId = result.rows[0] ? Number(result.rows[0].history_shard_id) : undefined;
    if (historyShardId === undefined) return false;
    return this.host.coordinator.withOwnedShardsTransaction([historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const execution = await client.query<{
        state: string;
        transition_count: string | number;
      }>(`SELECT state, transition_count FROM chasm_executions
        WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4 FOR UPDATE`,
      [key.namespaceId, key.archetypeId, key.businessId, key.runId]);
      const row = execution.rows[0];
      if (!row || row.state === 'running' || row.state === 'paused') return false;
      const existing = await client.query(`SELECT 1 FROM chasm_tasks
        WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
          AND task_type_id = $5 AND kind = 'system' AND state IN ('queued', 'leased') LIMIT 1 FOR UPDATE`,
      [key.namespaceId, key.archetypeId, key.businessId, key.runId, taskTypeId]);
      if (existing.rowCount) return true;
      const transitionCount = Number(row.transition_count);
      const offset = await client.query<{ next_offset: string | number }>(`SELECT COALESCE(MAX(transition_offset) + 1, 0) AS next_offset
        FROM chasm_tasks WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
          AND transition_count = $5`, [key.namespaceId, key.archetypeId, key.businessId, key.runId, transitionCount]);
      await this.insertChasmTaskInsideTransaction(client, {
        id: randomUUID(),
        ...key,
        path: [],
        taskTypeId,
        kind: 'system',
        destination: 'chasm.delete-execution',
        scheduledTime: now,
        availableAt: now,
        transitionCount,
        transitionOffset: Number(offset.rows[0]?.next_offset ?? 0),
        state: 'queued',
        attempt: 0,
        data: new TextEncoder().encode('{}'),
        dataEncoding: 'json/plain',
      });
      await this.host.queueNamespaceReplicationInsideTransaction(client, key.namespaceId);
      return true;
    });
  }

  async deleteChasmExecution(taskId: string, leaseOwner: string, attempt: number, taskTypeId: number): Promise<boolean> {
    this.host.assertStarted();
    if (!taskId || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff) {
      throw new Error('CHASM deletion task claim is invalid');
    }
    const identity = await this.chasmTaskExecutionIdentity(taskId);
    if (!identity) return true;
    return this.host.coordinator.withOwnedShardsTransaction([identity.historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, identity.namespaceId);
      const claimed = await client.query<{
        namespace_id: string;
        archetype_id: string | number;
        business_id: string;
        run_id: string;
        state: string;
      }>(`SELECT execution.namespace_id, execution.archetype_id, execution.business_id,
          execution.run_id, execution.state
        FROM chasm_tasks AS task JOIN chasm_executions AS execution
          USING (namespace_id, archetype_id, business_id, run_id)
        WHERE task.id = $1 AND task.task_type_id = $2 AND task.kind = 'system'
          AND task.state = 'leased' AND task.lease_owner = $3 AND task.attempt = $4 FOR UPDATE OF task, execution`,
      [taskId, taskTypeId, leaseOwner, attempt]);
      const row = claimed.rows[0];
      if (!row) {
        const remaining = await client.query('SELECT 1 FROM chasm_tasks WHERE id = $1', [taskId]);
        return remaining.rowCount === 0;
      }
      if (row.state === 'running' || row.state === 'paused') return false;
      const deleted = await client.query(`DELETE FROM chasm_executions
        WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
          AND state IN ('completed', 'failed')`,
      [row.namespace_id, row.archetype_id, row.business_id, row.run_id]);
      if (deleted.rowCount === 1) await this.host.queueNamespaceReplicationInsideTransaction(client, identity.namespaceId);
      return deleted.rowCount === 1;
    });
  }

  async commitChasmTransition(input: ChasmTransitionCommit): Promise<boolean> {
    this.host.assertStarted();
    const record = input.record;
    if (!Number.isSafeInteger(input.expectedTransitionCount) ||
      record.transitionCount !== input.expectedTransitionCount + 1) {
      throw new Error('A CHASM transition must advance the transition count by exactly one');
    }
    this.validateChasmExecutionRecord(record, record.transitionCount);
    for (const node of input.upsertNodes) this.validateChasmNode(record, node, record.transitionCount);
    for (const task of input.tasks) this.validateChasmTask(record, task, record.transitionCount);
    return this.host.coordinator.withOwnedShardsTransaction([record.historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, record.namespaceId);
      if (input.completedTask) {
        const claimedTask = await client.query(`SELECT 1 FROM chasm_tasks
          WHERE id = $1 AND namespace_id = $2 AND archetype_id = $3 AND business_id = $4 AND run_id = $5
            AND state = 'leased' AND lease_owner = $6 AND attempt = $7 FOR UPDATE`, [
          input.completedTask.id, record.namespaceId, record.archetypeId, record.businessId,
          record.runId, input.completedTask.leaseOwner, input.completedTask.attempt,
        ]);
        if (!claimedTask.rowCount) return false;
      }
      const updated = await client.query(`UPDATE chasm_executions SET state = $1, transition_count = $2,
          last_update_time = $3, close_time = $4, data = $5, data_encoding = $6
        WHERE namespace_id = $7 AND archetype_id = $8 AND business_id = $9 AND run_id = $10
          AND transition_count = $11 AND state IN ('running', 'paused') RETURNING run_id`, [
        record.state, record.transitionCount, record.lastUpdateTime, record.closeTime ?? null,
        record.data ?? null, record.dataEncoding, record.namespaceId, record.archetypeId, record.businessId,
        record.runId, input.expectedTransitionCount,
      ]);
      if (!updated.rowCount) return false;
      if (input.visibility) await this.replaceChasmVisibilityInsideTransaction(client, record, input.visibility);
      for (const path of input.deleteNodePaths) {
        await client.query(`DELETE FROM chasm_nodes WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3
          AND run_id = $4 AND path_json = $5`, [record.namespaceId, record.archetypeId, record.businessId,
          record.runId, JSON.stringify(path)]);
      }
      for (const node of input.upsertNodes) await this.upsertChasmNodeInsideTransaction(client, node);
      for (const task of input.tasks) await this.insertChasmTaskInsideTransaction(client, task);
      if (input.completedTask) {
        const completed = await client.query(`UPDATE chasm_tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
          WHERE id = $1 AND namespace_id = $2 AND archetype_id = $3 AND business_id = $4 AND run_id = $5
            AND state = 'leased' AND lease_owner = $6 AND attempt = $7`, [
          input.completedTask.id, record.namespaceId, record.archetypeId, record.businessId,
          record.runId, input.completedTask.leaseOwner, input.completedTask.attempt,
        ]);
        if (completed.rowCount !== 1) throw new Error('CHASM task claim changed during its pure transition');
      }
      await this.host.queueNamespaceReplicationInsideTransaction(client, record.namespaceId);
      return true;
    });
  }

  async commitChasmUpdateWithStart(
    input: ChasmUpdateWithStartCommit,
  ): Promise<ChasmUpdateWithStartCommitResult> {
    this.host.assertStarted();
    const start = 'start' in input ? input.start : undefined;
    const update = 'update' in input ? input.update : undefined;
    if (Boolean(start) === Boolean(update)) {
      throw new Error('A CHASM UpdateWithStart commit must contain exactly one start or update plan');
    }
    const record = start?.record ?? update?.record;
    if (!record) throw new Error('A CHASM UpdateWithStart commit must identify an execution');
    if (start) {
      this.validateChasmExecutionRecord(start.record, 1);
      for (const node of start.nodes) this.validateChasmNode(start.record, node, 1);
      for (const task of start.tasks ?? []) this.validateChasmTask(start.record, task, 1);
    }
    if (update) {
      if (!Number.isSafeInteger(update.expectedTransitionCount) ||
        update.record.transitionCount !== update.expectedTransitionCount + 1) {
        throw new Error('A CHASM transition must advance the transition count by exactly one');
      }
      this.validateChasmExecutionRecord(update.record, update.record.transitionCount);
      for (const node of update.upsertNodes) this.validateChasmNode(update.record, node, update.record.transitionCount);
      for (const task of update.tasks) this.validateChasmTask(update.record, task, update.record.transitionCount);
    }

    return this.host.coordinator.withOwnedShardsTransaction([record.historyShardId], async client => {
      await this.host.assertNamespaceCanProgress(client, record.namespaceId);
      await this.lockChasmBusinessKey(client, record);
      if (input.requestId) {
        const duplicate = await client.query<{ run_id: string; created: boolean }>(`SELECT run_id, created
          FROM chasm_update_requests
          WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND request_id = $4`, [
          record.namespaceId, record.archetypeId, record.businessId, input.requestId,
        ]);
        if (duplicate.rows[0]) {
          const execution = await client.query<ChasmExecutionRow>(`SELECT * FROM chasm_executions
            WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4`, [
            record.namespaceId, record.archetypeId, record.businessId, duplicate.rows[0].run_id,
          ]);
          return {
            outcome: 'deduplicated',
            created: false,
            ...(execution.rows[0] ? { execution: chasmExecutionRecord(execution.rows[0]) } : {}),
          };
        }
      }

      const active = await client.query<ChasmExecutionRow>(`SELECT * FROM chasm_executions
        WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3
          AND state IN ('running', 'paused')
        ORDER BY start_time DESC, run_id DESC LIMIT 1 FOR UPDATE`, [
        record.namespaceId, record.archetypeId, record.businessId,
      ]);
      const hasActive = Boolean(active.rows[0]);
      if (hasActive) {
        if (!update) return { outcome: 'retry', created: false };
        const activeRecord = chasmExecutionRecord(active.rows[0]!);
        if (activeRecord.runId !== update.record.runId ||
          activeRecord.transitionCount !== update.expectedTransitionCount) {
          return { outcome: 'retry', created: false };
        }
        if (update.completedTask) {
          const claim = await client.query(`SELECT 1 FROM chasm_tasks
            WHERE id = $1 AND namespace_id = $2 AND archetype_id = $3 AND business_id = $4 AND run_id = $5
              AND state = 'leased' AND lease_owner = $6 AND attempt = $7 FOR UPDATE`, [
            update.completedTask.id, update.record.namespaceId, update.record.archetypeId,
            update.record.businessId, update.record.runId, update.completedTask.leaseOwner, update.completedTask.attempt,
          ]);
          if (!claim.rowCount) return { outcome: 'retry', created: false };
        }
        const updated = await client.query(`UPDATE chasm_executions SET state = $1, transition_count = $2,
            last_update_time = $3, close_time = $4, data = $5, data_encoding = $6
          WHERE namespace_id = $7 AND archetype_id = $8 AND business_id = $9 AND run_id = $10
            AND transition_count = $11 AND state IN ('running', 'paused') RETURNING run_id`, [
          update.record.state, update.record.transitionCount, update.record.lastUpdateTime,
          update.record.closeTime ?? null, update.record.data ?? null, update.record.dataEncoding,
          update.record.namespaceId, update.record.archetypeId, update.record.businessId,
          update.record.runId, update.expectedTransitionCount,
        ]);
        if (!updated.rowCount) return { outcome: 'retry', created: false };
        if (update.visibility) await this.replaceChasmVisibilityInsideTransaction(client, update.record, update.visibility);
        for (const path of update.deleteNodePaths) {
          await client.query(`DELETE FROM chasm_nodes WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3
            AND run_id = $4 AND path_json = $5`, [update.record.namespaceId, update.record.archetypeId,
            update.record.businessId, update.record.runId, JSON.stringify(path)]);
        }
        for (const node of update.upsertNodes) await this.upsertChasmNodeInsideTransaction(client, node);
        for (const task of update.tasks) await this.insertChasmTaskInsideTransaction(client, task);
        if (update.completedTask) {
          const completed = await client.query(`UPDATE chasm_tasks
            SET state = 'completed', lease_owner = NULL, lease_until = NULL
            WHERE id = $1 AND namespace_id = $2 AND archetype_id = $3 AND business_id = $4 AND run_id = $5
              AND state = 'leased' AND lease_owner = $6 AND attempt = $7`, [
            update.completedTask.id, update.record.namespaceId, update.record.archetypeId,
            update.record.businessId, update.record.runId, update.completedTask.leaseOwner, update.completedTask.attempt,
          ]);
          if (completed.rowCount !== 1) throw new Error('CHASM task claim changed during its pure transition');
        }
      } else {
        if (!start) return { outcome: 'retry', created: false };
        const startRecord = start.record;
        await client.query(`INSERT INTO chasm_executions(
            namespace_id, archetype_id, business_id, run_id, history_shard_id, create_request_id,
            state, transition_count, start_time, last_update_time, close_time, data, data_encoding
          ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`, [
          startRecord.namespaceId, startRecord.archetypeId, startRecord.businessId, startRecord.runId,
          startRecord.historyShardId, startRecord.createRequestId, startRecord.state, startRecord.transitionCount,
          startRecord.startTime, startRecord.lastUpdateTime, startRecord.closeTime ?? null,
          startRecord.data ?? null, startRecord.dataEncoding,
        ]);
        if (start.visibility) await this.replaceChasmVisibilityInsideTransaction(client, startRecord, start.visibility);
        for (const node of start.nodes) await this.upsertChasmNodeInsideTransaction(client, node);
        for (const task of start.tasks ?? []) await this.insertChasmTaskInsideTransaction(client, task);
      }

      if (input.requestId) {
        await client.query(`INSERT INTO chasm_update_requests(
            namespace_id, archetype_id, business_id, request_id, run_id, created
          ) VALUES ($1, $2, $3, $4, $5, $6)`, [
          record.namespaceId, record.archetypeId, record.businessId, input.requestId, record.runId, Boolean(start),
        ]);
      }
      await this.host.queueNamespaceReplicationInsideTransaction(client, record.namespaceId);
      return start
        ? { outcome: 'started', created: true, execution: start.record }
        : { outcome: 'updated', created: false, execution: update!.record };
    });
  }

  private async lockChasmBusinessKey(
    client: PoolClient,
    record: Pick<ChasmExecutionRecord, 'namespaceId' | 'archetypeId' | 'businessId'>,
  ): Promise<void> {
    const lockKey = JSON.stringify([record.namespaceId, record.archetypeId, record.businessId]);
    await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [lockKey]);
  }

  validateChasmExecutionRecord(record: ChasmExecutionRecord, transitionCount: number): void {
    if (!record.namespaceId || !record.businessId || !record.runId ||
      !Number.isSafeInteger(record.archetypeId) || record.archetypeId <= 0 || record.archetypeId > 0xffff_ffff ||
      !Number.isSafeInteger(record.transitionCount) || record.transitionCount !== transitionCount ||
      !Number.isSafeInteger(record.startTime) || !Number.isSafeInteger(record.lastUpdateTime)) {
      throw new Error('CHASM execution identity, archetype, timestamps, or transition count is invalid');
    }
    const expectedShard = workflowHistoryShardId(record.namespaceId, record.businessId, this.host.historyShardCount);
    if (record.historyShardId !== expectedShard) throw new Error('CHASM execution history shard does not match its identity');
    if ((record.state === 'running' || record.state === 'paused') && record.closeTime !== undefined) {
      throw new Error('An open CHASM execution cannot have a close time');
    }
    if ((record.state === 'completed' || record.state === 'failed') && record.closeTime === undefined) {
      throw new Error('A closed CHASM execution must have a close time');
    }
  }

  validateChasmNode(record: ChasmExecutionRecord, node: ChasmNodeRecord, transitionCount: number): void {
    if (node.namespaceId !== record.namespaceId || node.businessId !== record.businessId ||
      node.archetypeId !== record.archetypeId || node.runId !== record.runId ||
      !Number.isSafeInteger(node.typeId) || node.typeId <= 0 || node.typeId > 0xffff_ffff ||
      !Number.isSafeInteger(node.initialTransitionCount) || node.initialTransitionCount < 1 ||
      node.lastUpdateTransitionCount !== transitionCount || node.path.some(segment => !segment)) {
      throw new Error('CHASM node identity, type, path, or version is invalid');
    }
  }

  validateChasmTask(record: ChasmExecutionRecord, task: ChasmTaskRecord, transitionCount: number): void {
    if (!task.id || task.namespaceId !== record.namespaceId || task.businessId !== record.businessId ||
      task.archetypeId !== record.archetypeId || task.runId !== record.runId ||
      !Number.isSafeInteger(task.taskTypeId) || task.taskTypeId <= 0 || task.taskTypeId > 0xffff_ffff ||
      task.transitionCount !== transitionCount || !Number.isSafeInteger(task.transitionOffset) ||
      task.transitionOffset < 0 || !Number.isSafeInteger(task.availableAt)) {
      throw new Error('CHASM task identity, type, transition, or schedule is invalid');
    }
  }

  private chasmExecutionFilterSql(
    filter: ChasmExecutionFilter,
    firstParameterNumber: number,
  ): { sql: string; values: unknown[] } {
    const values: unknown[] = [];
    const parameter = (value: unknown): string => {
      values.push(value);
      return `$${firstParameterNumber + values.length - 1}`;
    };
    const columnParameter = (value: unknown): string => integerColumnParameter(parameter(value), value);
    const predicates = [
      `executions.namespace_id = ${parameter(filter.namespaceId)}`,
      `executions.archetype_id = ${parameter(filter.archetypeId)}`,
    ];
    if (filter.businessId !== undefined) predicates.push(`executions.business_id = ${parameter(filter.businessId)}`);
    if (filter.runId !== undefined) predicates.push(`executions.run_id = ${parameter(filter.runId)}`);
    if (filter.state !== undefined) predicates.push(`executions.state = ${parameter(filter.state)}`);
    if (filter.startTimeAfter !== undefined) predicates.push(`executions.start_time >= ${columnParameter(filter.startTimeAfter)}`);
    if (filter.startTimeBefore !== undefined) predicates.push(`executions.start_time <= ${columnParameter(filter.startTimeBefore)}`);
    if (filter.closeTimeAfter !== undefined) predicates.push(`executions.close_time >= ${columnParameter(filter.closeTimeAfter)}`);
    if (filter.closeTimeBefore !== undefined) predicates.push(`executions.close_time <= ${columnParameter(filter.closeTimeBefore)}`);
    const directColumns: Record<string, string> = {
      BusinessId: 'executions.business_id',
      RunId: 'executions.run_id',
      ArchetypeId: 'executions.archetype_id',
      ChasmState: 'executions.state',
      StartTime: 'executions.start_time',
      CloseTime: 'executions.close_time',
      TransitionCount: 'executions.transition_count',
    };
    const compileExpression = (expression: VisibilityQueryExpression): string => {
      if (expression.kind === 'and' || expression.kind === 'or') {
        return `(${compileExpression(expression.left)} ${expression.kind.toUpperCase()} ${compileExpression(expression.right)})`;
      }
      if (expression.kind === 'not') return compileExpression(negateVisibilityQueryExpression(expression.expression));
      if (expression.kind !== 'predicate') throw new Error('Visibility query expression is invalid');
      const { attributeName, attributeType, operator, values: queryValues } = expression;
      const column = directColumns[attributeName];
      if (column) {
        if (operator === 'IS NULL' || operator === 'IS NOT NULL') return `${column} ${operator}`;
        const indexedValueType = temporal.api.enums.v1.IndexedValueType;
        const isKeyword = attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD ||
          attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
        const comparisonColumn = isKeyword && (operator === 'BETWEEN' ||
          operator === '<' || operator === '<=' || operator === '>' || operator === '>=')
          ? postgresOrdinalText(column) : column;
        if (operator === 'BETWEEN') return `${comparisonColumn} BETWEEN ${columnParameter(queryValues[0])} AND ${columnParameter(queryValues[1])}`;
        if (operator === 'IN' || operator === 'NOT IN') {
          return `${column} ${operator} (${queryValues.map(columnParameter).join(', ')})`;
        }
        if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
          const prefix = String(queryValues[0] ?? '');
          const matches = `left((${column})::text, char_length(${parameter(prefix)})) = ${parameter(prefix)}`;
          return operator === 'STARTS_WITH' ? matches : `(${column} IS NOT NULL AND NOT (${matches}))`;
        }
        const comparison = `${comparisonColumn} ${operator} ${columnParameter(queryValues[0])}`;
        return operator === '!=' ? `(${column} IS NOT NULL AND ${comparison})` : comparison;
      }
      const base = `attribute_values.namespace_id = executions.namespace_id
        AND attribute_values.archetype_id = executions.archetype_id
        AND attribute_values.business_id = executions.business_id
        AND attribute_values.run_id = executions.run_id
        AND attribute_values.attribute_name = ${parameter(attributeName)}
        AND attribute_values.attribute_type = ${parameter(attributeType)}`;
      const exists = (condition = '') => `EXISTS (SELECT 1 FROM chasm_search_attribute_values AS attribute_values
        WHERE ${base}${condition ? ` AND ${condition}` : ''})`;
      if (operator === 'IS NULL') return `NOT ${exists()}`;
      if (operator === 'IS NOT NULL') return exists();
      const indexedValueType = temporal.api.enums.v1.IndexedValueType;
      if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
        const tokens = queryValues.flatMap(value => tokenizeText(String(value)));
        if (tokens.length === 0) return operator === '!=' ? exists() : 'FALSE';
        const matching = exists(`attribute_values.text_token IN (${tokens.map(parameter).join(', ')})`);
        return operator === '!=' ? `NOT ${matching}` : matching;
      }
      const valueColumn = attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL
        ? 'attribute_values.bool_value'
        : attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
          attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
          attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME
          ? 'attribute_values.number_value'
          : 'attribute_values.value_text';
      if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
        const prefix = String(queryValues[0] ?? '');
        const condition = `left((attribute_values.value_text)::text, char_length(${parameter(prefix)})) = ${parameter(prefix)}`;
        return exists(operator === 'STARTS_WITH' ? condition : `NOT (${condition})`);
      }
      let condition: string;
      const isKeyword = attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD ||
        attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
      const comparisonColumn = isKeyword && (operator === 'BETWEEN' ||
        operator === '<' || operator === '<=' || operator === '>' || operator === '>=')
        ? postgresOrdinalText(valueColumn) : valueColumn;
      if (operator === 'BETWEEN') condition = `${comparisonColumn} BETWEEN ${parameter(queryValues[0])} AND ${parameter(queryValues[1])}`;
      else if (operator === 'IN' || operator === 'NOT IN') condition = `${valueColumn} IN (${queryValues.map(parameter).join(', ')})`;
      else condition = `${comparisonColumn} ${operator === '!=' ? '=' : operator} ${parameter(queryValues[0])}`;
      const matching = exists(condition);
      return operator === '!=' || operator === 'NOT IN'
        ? isVisibilityMembershipType(attributeType) ? `NOT ${matching}` : exists(`NOT (${condition})`)
        : matching;
    };
    if (filter.visibilityQuery) predicates.push(compileExpression(filter.visibilityQuery));
    return { sql: predicates.join(' AND '), values };
  }

  private chasmExecutionOrderSql(
    filter: ChasmExecutionFilter,
    firstParameterNumber: number,
  ): { sql: string; values: unknown[] } {
    if (!filter.orderBy?.length) {
      return {
        sql: `executions.start_time DESC, ${postgresOrdinalText('executions.business_id')} ASC, ` +
          `${postgresOrdinalText('executions.run_id')} ASC`,
        values: [],
      };
    }
    const directColumns: Record<string, string> = {
      BusinessId: 'executions.business_id',
      RunId: 'executions.run_id',
      ArchetypeId: 'executions.archetype_id',
      ChasmState: 'executions.state',
      StartTime: 'executions.start_time',
      CloseTime: 'executions.close_time',
      TransitionCount: 'executions.transition_count',
    };
    const values: unknown[] = [];
    const parameter = (value: unknown): string => {
      values.push(value);
      return `$${firstParameterNumber + values.length - 1}`;
    };
    // NULLs (an open run's CloseTime, a missing attribute) sort as PostgreSQL does by default, spelled out so the
    // MySQL translation, whose default puts NULLs first ascending, orders them the same way.
    const nulls = (direction: 'ASC' | 'DESC'): string => direction === 'DESC' ? 'NULLS FIRST' : 'NULLS LAST';
    const fields = filter.orderBy.map(order => {
      const direct = directColumns[order.attributeName];
      if (direct) {
        const expression = order.attributeType === temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD
          ? postgresOrdinalText(direct) : direct;
        return `${expression} ${order.direction} ${nulls(order.direction)}`;
      }
      const indexedValueType = temporal.api.enums.v1.IndexedValueType;
      if (order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT ||
        order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST) {
        throw new Error(`ORDER BY is not supported for ${order.attributeName}`);
      }
      const valueColumn = order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL
        ? 'bool_value'
        : order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
          order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
          order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME
          ? 'number_value'
          : 'value_text';
      const name = parameter(order.attributeName);
      const type = parameter(order.attributeType);
      const scalar = `(SELECT sort_value.${valueColumn} FROM chasm_search_attribute_values AS sort_value
        WHERE sort_value.namespace_id = executions.namespace_id
          AND sort_value.archetype_id = executions.archetype_id
          AND sort_value.business_id = executions.business_id
          AND sort_value.run_id = executions.run_id
          AND sort_value.attribute_name = ${name} AND sort_value.attribute_type = ${type}
        ORDER BY sort_value.value_index ASC LIMIT 1)`;
      const expression = order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD
        ? postgresOrdinalText(scalar) : scalar;
      return `${expression} ${order.direction} ${nulls(order.direction)}`;
    });
    fields.push(`${postgresOrdinalText('executions.run_id')} ASC`);
    return { sql: fields.join(', '), values };
  }

  private validateChasmTaskLease(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow = now,
  ): void {
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(leaseNow) || !Number.isSafeInteger(leaseMs) ||
      leaseMs < 1 || !Number.isSafeInteger(leaseNow + leaseMs) || !leaseOwner ||
      taskTypeIds.some(id => !Number.isSafeInteger(id) || id <= 0 || id > 0xffff_ffff)) {
      throw new Error('CHASM task lease request is invalid');
    }
  }

  private async chasmTaskExecutionIdentity(id: string): Promise<{
    namespaceId: string;
    historyShardId: number;
  } | undefined> {
    const result = await this.host.pool.query<{ namespace_id: string; history_shard_id: string | number }>(`SELECT
        execution.namespace_id, execution.history_shard_id
      FROM chasm_tasks AS task JOIN chasm_executions AS execution
        USING (namespace_id, archetype_id, business_id, run_id)
      WHERE task.id = $1`, [id]);
    const row = result.rows[0];
    return row ? { namespaceId: row.namespace_id, historyShardId: Number(row.history_shard_id) } : undefined;
  }

  async upsertChasmNodeInsideTransaction(client: PoolClient, node: ChasmNodeRecord): Promise<void> {
    await client.query(`INSERT INTO chasm_nodes(
        namespace_id, archetype_id, business_id, run_id, path_json, type_id, kind,
        initial_transition_count, last_update_transition_count, metadata, metadata_encoding, data, data_encoding
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
      ON CONFLICT(namespace_id, archetype_id, business_id, run_id, path_json) DO UPDATE SET
        type_id = EXCLUDED.type_id, kind = EXCLUDED.kind, initial_transition_count = EXCLUDED.initial_transition_count,
        last_update_transition_count = EXCLUDED.last_update_transition_count, metadata = EXCLUDED.metadata,
        metadata_encoding = EXCLUDED.metadata_encoding, data = EXCLUDED.data, data_encoding = EXCLUDED.data_encoding`, [
      node.namespaceId, node.archetypeId, node.businessId, node.runId, JSON.stringify(node.path), node.typeId,
      node.kind, node.initialTransitionCount, node.lastUpdateTransitionCount, node.metadata,
      node.metadataEncoding, node.data ?? null, node.dataEncoding,
    ]);
  }

  async replaceChasmVisibilityInsideTransaction(
    client: PoolClient,
    record: ChasmExecutionRecord,
    visibility: ChasmVisibilitySnapshot,
  ): Promise<void> {
    if (!visibility.searchAttributes || typeof visibility.searchAttributes !== 'object' ||
      Array.isArray(visibility.searchAttributes) || !visibility.searchAttributeTypes ||
      typeof visibility.searchAttributeTypes !== 'object' || Array.isArray(visibility.searchAttributeTypes)) {
      throw new Error('CHASM visibility snapshot is invalid');
    }
    if (visibility.memo !== undefined && !(visibility.memo instanceof Uint8Array)) {
      throw new Error('CHASM visibility memo must be a Uint8Array');
    }
    const searchAttributesJson = JSON.stringify(visibility.searchAttributes);
    if (searchAttributesJson === undefined) throw new Error('CHASM visibility search attributes must be JSON serializable');
    const searchAttributeTypesJson = JSON.stringify(visibility.searchAttributeTypes);
    if (searchAttributeTypesJson === undefined) throw new Error('CHASM visibility search attribute types must be JSON serializable');
    await client.query(`INSERT INTO chasm_execution_visibility(
        namespace_id, archetype_id, business_id, run_id, memo, search_attributes_json, search_attribute_types_json
      ) VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb)
      ON CONFLICT(namespace_id, archetype_id, business_id, run_id) DO UPDATE SET
        memo = EXCLUDED.memo, search_attributes_json = EXCLUDED.search_attributes_json,
        search_attribute_types_json = EXCLUDED.search_attribute_types_json`, [
      record.namespaceId, record.archetypeId, record.businessId, record.runId,
      visibility.memo ?? null, searchAttributesJson, searchAttributeTypesJson,
    ]);
    await client.query(`DELETE FROM chasm_search_attribute_values
      WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4`, [
      record.namespaceId, record.archetypeId, record.businessId, record.runId,
    ]);
    for (const [name, value] of Object.entries(visibility.searchAttributes)) {
      const type = Object.hasOwn(visibility.searchAttributeTypes, name) ? visibility.searchAttributeTypes[name] : undefined;
      if (type === undefined) throw new Error(`CHASM visibility returned unregistered search attribute ${name}`);
      const normalized = normalizeChasmVisibilityValues(type, value);
      for (const [valueIndex, entry] of normalized.entries()) {
        await client.query(`INSERT INTO chasm_search_attribute_values(
            namespace_id, archetype_id, business_id, run_id, attribute_name, attribute_type, value_index,
            value_text, text_token, number_value, bool_value
          ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`, [
          record.namespaceId, record.archetypeId, record.businessId, record.runId, name, type, valueIndex,
          entry.text, entry.token, entry.number, entry.bool,
        ]);
      }
    }
  }

  async insertChasmTaskInsideTransaction(client: PoolClient, task: ChasmTaskRecord): Promise<void> {
    await client.query(`INSERT INTO chasm_tasks(
        id, namespace_id, archetype_id, business_id, run_id, path_json, task_type_id, kind, destination,
        scheduled_time, available_at, transition_count, transition_offset, state, attempt, data, data_encoding,
        lease_owner, lease_until
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)`, [
      task.id, task.namespaceId, task.archetypeId, task.businessId, task.runId, JSON.stringify(task.path),
      task.taskTypeId, task.kind, task.destination, task.scheduledTime ?? null, task.availableAt,
      task.transitionCount, task.transitionOffset, task.state, task.attempt, task.data ?? null,
      task.dataEncoding, task.leaseOwner ?? null, task.leaseUntil ?? null,
    ]);
  }
}
