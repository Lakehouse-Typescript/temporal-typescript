/**
 * Persistence of CHASM executions: create, read and list executions with their nodes, tasks and
 * visibility, task leasing and completion, transitions, update-with-start, deletion, and the CHASM
 * visibility query compiler.
 *
 * Invariants: every write runs in a transaction that first asserts ownership of the execution's
 * History shard (assertHistoryShardOwnership) and checks assertNamespaceCanProgress. Methods named
 * *InsideTransaction never open a transaction of their own; they run inside the caller's
 * transaction.
 */
import { randomUUID } from 'node:crypto';
import {
  type NewChasmExecution,
  type ChasmVisibilitySnapshot,
  type VisibilityQueryExpression,
  type ChasmNodeRecord,
  type ChasmTaskRecord,
  type ChasmExecutionListEntry,
  type ChasmExecutionFilter,
  type ChasmExecutionKey,
  type ChasmExecutionRecord,
  type ChasmExecutionPage,
  type ChasmExecutionPageCursor,
  HistoryShardOwnershipLostError,
  NamespaceProgressStoppedError,
  type ChasmTransitionCommit,
  type ChasmUpdateWithStartCommit,
  type ChasmUpdateWithStartCommitResult,
} from '../domain.js';
import { temporal } from '../temporal-proto.js';
import { isVisibilityMembershipType, negateVisibilityQueryExpression, tokenizeText } from '../visibility-query.js';
import { normalizeChasmVisibilityValues } from '../chasm/visibility.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { type ChasmExecutionRow, chasmExecutionRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface ChasmExecutionListRow extends ChasmExecutionRow {
  memo: Uint8Array | null;
  search_attributes_json: string | null;
}

export interface ChasmNodeRow {
  namespace_id: string;
  business_id: string;
  archetype_id: number;
  run_id: string;
  path_json: string;
  type_id: number;
  kind: ChasmNodeRecord['kind'];
  initial_transition_count: number;
  last_update_transition_count: number;
  metadata: Uint8Array;
  metadata_encoding: string;
  data: Uint8Array | null;
  data_encoding: string;
}

export interface ChasmTaskRow {
  id: string;
  namespace_id: string;
  business_id: string;
  archetype_id: number;
  run_id: string;
  path_json: string;
  task_type_id: number;
  kind: ChasmTaskRecord['kind'];
  destination: string;
  scheduled_time: number | null;
  available_at: number;
  transition_count: number;
  transition_offset: number;
  state: ChasmTaskRecord['state'];
  attempt: number;
  data: Uint8Array | null;
  data_encoding: string;
  lease_owner: string | null;
  lease_until: number | null;
}

export const chasmExecutionListEntry = (row: ChasmExecutionListRow): ChasmExecutionListEntry => ({
  ...chasmExecutionRecord(row),
  ...(row.memo === null ? {} : { memo: new Uint8Array(row.memo) }),
  searchAttributes: row.search_attributes_json ? JSON.parse(row.search_attributes_json) as Record<string, unknown> : {},
});

export const chasmNodeRecord = (row: ChasmNodeRow): ChasmNodeRecord => ({
  namespaceId: row.namespace_id,
  businessId: row.business_id,
  archetypeId: row.archetype_id,
  runId: row.run_id,
  path: JSON.parse(row.path_json) as string[],
  typeId: row.type_id,
  kind: row.kind,
  initialTransitionCount: row.initial_transition_count,
  lastUpdateTransitionCount: row.last_update_transition_count,
  metadata: new Uint8Array(row.metadata),
  metadataEncoding: row.metadata_encoding,
  ...(row.data === null ? {} : { data: new Uint8Array(row.data) }),
  dataEncoding: row.data_encoding,
});

export const chasmTaskRecord = (row: ChasmTaskRow): ChasmTaskRecord => ({
  id: row.id,
  namespaceId: row.namespace_id,
  businessId: row.business_id,
  archetypeId: row.archetype_id,
  runId: row.run_id,
  path: JSON.parse(row.path_json) as string[],
  taskTypeId: row.task_type_id,
  kind: row.kind,
  destination: row.destination,
  ...(row.scheduled_time === null ? {} : { scheduledTime: row.scheduled_time }),
  availableAt: row.available_at,
  transitionCount: row.transition_count,
  transitionOffset: row.transition_offset,
  state: row.state,
  attempt: row.attempt,
  ...(row.data === null ? {} : { data: new Uint8Array(row.data) }),
  dataEncoding: row.data_encoding,
  ...(row.lease_owner === null ? {} : { leaseOwner: row.lease_owner }),
  ...(row.lease_until === null ? {} : { leaseUntil: row.lease_until }),
});

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteChasmStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'historyShardCount' | 'assertHistoryShardOwnership'
  | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
  | 'compileVisibilityColumnPredicate'
>;

export class SQLiteChasmStore {
  constructor(private readonly host: SQLiteChasmStoreHost) {}

  createChasmExecution(input: NewChasmExecution): boolean {
    const record = input.record;
    this.validateChasmExecutionRecord(record, 1);
    for (const node of input.nodes) this.validateChasmNode(record, node, record.transitionCount);
    for (const task of input.tasks ?? []) this.validateChasmTask(record, task, record.transitionCount);
    const create = this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(record.namespaceId, record.businessId);
      this.host.assertHistoryShardOwnership(record.historyShardId);
      const duplicateRequest = record.createRequestId
        ? this.host.db.prepare(`SELECT 1 FROM chasm_executions
            WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND create_request_id = ? LIMIT 1`)
          .get(record.namespaceId, record.archetypeId, record.businessId, record.createRequestId)
        : undefined;
      if (duplicateRequest) return false;
      const current = this.getCurrentChasmExecution(record.namespaceId, record.businessId, record.archetypeId);
      if (current?.state === 'running' || current?.state === 'paused') return false;
      this.host.db.prepare(`INSERT INTO chasm_executions(
          namespace_id, archetype_id, business_id, run_id, history_shard_id, create_request_id,
          state, transition_count, start_time, last_update_time, close_time, data, data_encoding
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
        .run(record.namespaceId, record.archetypeId, record.businessId, record.runId, record.historyShardId,
          record.createRequestId, record.state, record.transitionCount, record.startTime, record.lastUpdateTime,
          record.closeTime ?? null, record.data ?? null, record.dataEncoding);
      if (input.visibility) this.replaceChasmVisibilityInsideTransaction(record, input.visibility);
      for (const node of input.nodes) this.upsertChasmNodeInsideTransaction(node);
      for (const task of input.tasks ?? []) this.insertChasmTaskInsideTransaction(task);
      this.host.queueNamespaceReplicationInsideTransaction(record.namespaceId);
      return true;
    });
    return create.immediate();
  }

  listChasmExecutions(filter: ChasmExecutionFilter, pageSize: number, offset: number): ChasmExecutionListEntry[] {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000 ||
      !Number.isSafeInteger(offset) || offset < 0) {
      throw new Error('CHASM execution page size or offset is invalid');
    }
    const where = this.chasmExecutionFilterSql(filter);
    const order = this.chasmExecutionOrderSql(filter);
    const rows = this.host.db.prepare(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE ${where.sql}
      ORDER BY ${order.sql}
      LIMIT ? OFFSET ?`).all(...where.values, ...order.values, pageSize, offset) as ChasmExecutionListRow[];
    return rows.map(chasmExecutionListEntry);
  }

  listChasmExecutionsPage(
    filter: ChasmExecutionFilter,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): ChasmExecutionPage {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000 ||
      filter.orderBy?.length || cursor && (!cursor.businessId || !cursor.runId || cursor.historyShardId !== undefined)) {
      throw new Error('CHASM execution cursor page is invalid');
    }
    const where = this.chasmExecutionFilterSql(filter);
    const cursorSql = cursor
      ? 'AND (executions.business_id COLLATE BINARY, executions.run_id COLLATE BINARY) > (?, ?)'
      : '';
    const rows = this.host.db.prepare(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE ${where.sql} ${cursorSql}
      ORDER BY executions.business_id COLLATE BINARY ASC, executions.run_id COLLATE BINARY ASC
      LIMIT ?`).all(
      ...where.values,
      ...(cursor ? [cursor.businessId, cursor.runId] : []),
      pageSize + 1,
    ) as ChasmExecutionListRow[];
    const hasMore = rows.length > pageSize;
    const records = rows.slice(0, pageSize).map(chasmExecutionListEntry);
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
    const where = this.chasmExecutionFilterSql(filter);
    let cursor: { businessId: string; runId: string } | undefined;
    for (;;) {
      const cursorSql = cursor
        ? 'AND (executions.business_id, executions.run_id) > (?, ?)'
        : '';
      const rows = this.host.db.prepare(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
        FROM chasm_executions AS executions
        LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
        WHERE ${where.sql} ${cursorSql}
        ORDER BY executions.business_id ASC, executions.run_id ASC
        LIMIT ?`).all(
        ...where.values,
        ...(cursor ? [cursor.businessId, cursor.runId] : []),
        pageSize,
      ) as ChasmExecutionListRow[];
      if (!rows.length) return;
      for (const row of rows) await visitor(chasmExecutionListEntry(row));
      const last = rows[rows.length - 1]!;
      cursor = { businessId: last.business_id, runId: last.run_id };
      if (rows.length < pageSize) return;
    }
  }

  listActiveChasmExecutions(namespaceId: string, archetypeId: number): ChasmExecutionListEntry[] {
    const rows = this.host.db.prepare(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE executions.namespace_id = ? AND executions.archetype_id = ?
        AND executions.state IN ('running', 'paused')
      ORDER BY executions.start_time DESC, executions.business_id ASC, executions.run_id ASC`)
      .all(namespaceId, archetypeId) as ChasmExecutionListRow[];
    return rows.map(chasmExecutionListEntry);
  }

  countChasmExecutions(filter: ChasmExecutionFilter): number {
    const where = this.chasmExecutionFilterSql(filter);
    const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM chasm_executions AS executions WHERE ${where.sql}`)
      .get(...where.values) as { count: number };
    return row.count;
  }

  hasChasmExecutions(filter: ChasmExecutionFilter): boolean {
    const where = this.chasmExecutionFilterSql(filter);
    return Boolean(this.host.db.prepare(`SELECT 1 FROM chasm_executions AS executions
      WHERE ${where.sql} LIMIT 1`).get(...where.values));
  }

  getChasmExecutionWithVisibility(key: ChasmExecutionKey): ChasmExecutionListEntry | undefined {
    const row = this.host.db.prepare(`SELECT executions.*, visibility.memo, visibility.search_attributes_json
      FROM chasm_executions AS executions
      LEFT JOIN chasm_execution_visibility AS visibility USING (namespace_id, archetype_id, business_id, run_id)
      WHERE executions.namespace_id = ? AND executions.archetype_id = ?
        AND executions.business_id = ? AND executions.run_id = ?`)
      .get(key.namespaceId, key.archetypeId, key.businessId, key.runId) as ChasmExecutionListRow | undefined;
    return row ? chasmExecutionListEntry(row) : undefined;
  }

  getChasmExecution(key: ChasmExecutionKey): ChasmExecutionRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM chasm_executions
      WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?`)
      .get(key.namespaceId, key.archetypeId, key.businessId, key.runId) as ChasmExecutionRow | undefined;
    return row ? chasmExecutionRecord(row) : undefined;
  }

  getCurrentChasmExecution(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
  ): ChasmExecutionRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM chasm_executions
      WHERE namespace_id = ? AND archetype_id = ? AND business_id = ?
      ORDER BY (state IN ('running', 'paused')) DESC, start_time DESC, run_id DESC LIMIT 1`)
      .get(namespaceId, archetypeId, businessId) as ChasmExecutionRow | undefined;
    return row ? chasmExecutionRecord(row) : undefined;
  }

  getChasmExecutionByCreateRequest(
    namespaceId: string, businessId: string, archetypeId: number, requestId: string,
  ): ChasmExecutionRecord | undefined {
    if (!requestId) return undefined;
    const row = this.host.db.prepare(`SELECT * FROM chasm_executions
      WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND create_request_id = ?`)
      .get(namespaceId, archetypeId, businessId, requestId) as ChasmExecutionRow | undefined;
    return row ? chasmExecutionRecord(row) : undefined;
  }

  getChasmUpdateWithStartRequest(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    requestId: string,
  ): ChasmExecutionRecord | undefined {
    if (!requestId) return undefined;
    const row = this.host.db.prepare(`SELECT execution.* FROM chasm_update_requests AS request
      JOIN chasm_executions AS execution USING (namespace_id, archetype_id, business_id, run_id)
      WHERE request.namespace_id = ? AND request.business_id = ? AND request.archetype_id = ?
        AND request.request_id = ?`)
      .get(namespaceId, businessId, archetypeId, requestId) as ChasmExecutionRow | undefined;
    return row ? chasmExecutionRecord(row) : undefined;
  }

  listChasmNodes(key: ChasmExecutionKey): ChasmNodeRecord[] {
    const rows = this.host.db.prepare(`SELECT * FROM chasm_nodes
      WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
      ORDER BY path_json`)
      .all(key.namespaceId, key.archetypeId, key.businessId, key.runId) as ChasmNodeRow[];
    return rows.map(chasmNodeRecord);
  }

  listChasmTasks(key: ChasmExecutionKey): ChasmTaskRecord[] {
    const rows = this.host.db.prepare(`SELECT * FROM chasm_tasks
      WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
      ORDER BY transition_count, transition_offset`)
      .all(key.namespaceId, key.archetypeId, key.businessId, key.runId) as ChasmTaskRow[];
    return rows.map(chasmTaskRecord);
  }

  getChasmTimeSkippingTarget(
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): { blocked: boolean; targetTime?: number } {
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(targetTime) || targetTime < now ||
      !Number.isSafeInteger(leaseNow) || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      taskTypeIds.some(id => !Number.isSafeInteger(id) || id <= 0 || id > 0xffff_ffff)) {
      throw new Error('CHASM time-skipping request is invalid');
    }
    if (taskTypeIds.length === 0) return { blocked: false };
    const placeholders = taskTypeIds.map(() => '?').join(', ');
    const snapshot = this.host.db.transaction(() => {
      const blocked = this.host.db.prepare(`SELECT 1 FROM chasm_tasks
        WHERE task_type_id IN (${placeholders}) AND
          (state = 'leased' OR (state = 'queued' AND available_at <= ?))
        LIMIT 1`).get(...taskTypeIds, now);
      if (blocked) return { blocked: true };
      const next = this.host.db.prepare(`SELECT MIN(available_at) AS available_at FROM chasm_tasks
        WHERE task_type_id IN (${placeholders}) AND state = 'queued'
          AND available_at > ? AND available_at <= ?`)
        .get(...taskTypeIds, now, targetTime) as { available_at: number | null };
      return next.available_at === null
        ? { blocked: false }
        : { blocked: false, targetTime: next.available_at };
    });
    return snapshot();
  }

  leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow = now,
  ): ChasmTaskRecord | undefined {
    this.validateChasmTaskLease(now, leaseMs, leaseOwner, taskTypeIds, leaseNow);
    if (taskTypeIds.length === 0) return undefined;
    const typePlaceholders = taskTypeIds.map(() => '?').join(', ');
    const candidates = this.host.db.prepare(`SELECT task.id, task.namespace_id, task.business_id, execution.history_shard_id
      FROM chasm_tasks AS task
      JOIN chasm_executions AS execution USING (namespace_id, archetype_id, business_id, run_id)
      JOIN namespaces ON namespaces.id = task.namespace_id AND namespaces.state IN (1, 2)
        AND namespaces.active_cluster_name = ?
      JOIN history_shards AS shard ON shard.shard_id = execution.history_shard_id
        AND history_shard_lease_valid(shard.shard_id, shard.range_id, shard.owner_id, shard.lease_until) = 1
      WHERE task.task_type_id IN (${typePlaceholders}) AND task.available_at <= ?
        AND (task.state = 'queued' OR (task.state = 'leased' AND task.lease_until <= ?))
      ORDER BY task.available_at, task.scheduled_time, task.transition_count, task.transition_offset, task.id
      LIMIT 50`).all(this.host.localClusterName, ...taskTypeIds, now, leaseNow) as Array<{
        id: string;
        namespace_id: string;
        business_id: string;
        history_shard_id: number;
      }>;
    for (const candidate of candidates) {
      try {
        const claim = this.host.db.transaction(() => {
          this.host.assertHistoryShardOwnership(candidate.history_shard_id);
          this.host.assertNamespaceCanProgress(candidate.namespace_id, candidate.business_id);
          const row = this.host.db.prepare(`UPDATE chasm_tasks SET state = 'leased', attempt = attempt + 1,
              lease_owner = ?, lease_until = ?
            WHERE id = ? AND available_at <= ?
              AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?))
            RETURNING *`).get(leaseOwner, leaseNow + leaseMs, candidate.id, now, leaseNow) as ChasmTaskRow | undefined;
          return row ? chasmTaskRecord(row) : undefined;
        });
        const leased = claim.immediate();
        if (leased) return leased;
      } catch (error) {
        if (error instanceof HistoryShardOwnershipLostError || error instanceof NamespaceProgressStoppedError) continue;
        throw error;
      }
    }
    return undefined;
  }

  renewChasmTaskLease(id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number): boolean {
    if (!id || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(now) || !Number.isSafeInteger(leaseUntil) || leaseUntil <= now) {
      throw new Error('CHASM task lease renewal is invalid');
    }
    return this.host.db.transaction(() => {
      const key = this.chasmTaskExecutionIdentity(id);
      if (!key) return false;
      this.host.assertHistoryShardOwnership(key.historyShardId);
      this.host.assertNamespaceCanProgress(key.namespaceId, key.businessId);
      const result = this.host.db.prepare(`UPDATE chasm_tasks SET lease_until = ?
        WHERE id = ? AND state = 'leased' AND lease_owner = ? AND attempt = ? AND lease_until > ?`)
        .run(leaseUntil, id, leaseOwner, attempt, now);
      return result.changes === 1;
    }).immediate();
  }

  completeChasmTask(id: string, leaseOwner: string, attempt: number): boolean {
    if (!id || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1) {
      throw new Error('CHASM task completion claim is invalid');
    }
    return this.host.db.transaction(() => {
      const key = this.chasmTaskExecutionIdentity(id);
      if (!key) return false;
      this.host.assertHistoryShardOwnership(key.historyShardId);
      this.host.assertNamespaceCanProgress(key.namespaceId, key.businessId);
      const result = this.host.db.prepare(`UPDATE chasm_tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE id = ? AND state = 'leased' AND lease_owner = ? AND attempt = ?`)
        .run(id, leaseOwner, attempt);
      if (result.changes === 1) this.host.queueNamespaceReplicationInsideTransaction(key.namespaceId);
      return result.changes === 1;
    }).immediate();
  }

  retryChasmTask(id: string, leaseOwner: string, attempt: number, availableAt: number): boolean {
    if (!id || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1 || !Number.isSafeInteger(availableAt)) {
      throw new Error('CHASM task retry is invalid');
    }
    return this.host.db.transaction(() => {
      const key = this.chasmTaskExecutionIdentity(id);
      if (!key) return false;
      this.host.assertHistoryShardOwnership(key.historyShardId);
      this.host.assertNamespaceCanProgress(key.namespaceId, key.businessId);
      const result = this.host.db.prepare(`UPDATE chasm_tasks SET state = 'queued', available_at = ?,
          lease_owner = NULL, lease_until = NULL
        WHERE id = ? AND state = 'leased' AND lease_owner = ? AND attempt = ?`)
        .run(availableAt, id, leaseOwner, attempt);
      if (result.changes === 1) this.host.queueNamespaceReplicationInsideTransaction(key.namespaceId);
      return result.changes === 1;
    }).immediate();
  }

  scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number): boolean {
    if (!Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff ||
      !Number.isSafeInteger(now)) {
      throw new Error('CHASM deletion schedule is invalid');
    }
    return this.host.db.transaction(() => {
      const execution = this.host.db.prepare(`SELECT history_shard_id, state, transition_count FROM chasm_executions
        WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?`)
        .get(key.namespaceId, key.archetypeId, key.businessId, key.runId) as {
          history_shard_id: number;
          state: string;
          transition_count: number;
        } | undefined;
      if (!execution || execution.state === 'running' || execution.state === 'paused') return false;
      this.host.assertHistoryShardOwnership(execution.history_shard_id);
      this.host.assertNamespaceCanProgress(key.namespaceId, key.businessId);
      const existing = this.host.db.prepare(`SELECT 1 FROM chasm_tasks
        WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
          AND task_type_id = ? AND kind = 'system' AND state IN ('queued', 'leased') LIMIT 1`)
        .get(key.namespaceId, key.archetypeId, key.businessId, key.runId, taskTypeId);
      if (existing) return true;
      const offset = this.host.db.prepare(`SELECT COALESCE(MAX(transition_offset) + 1, 0) AS next_offset
        FROM chasm_tasks WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
          AND transition_count = ?`)
        .get(key.namespaceId, key.archetypeId, key.businessId, key.runId, execution.transition_count) as {
          next_offset: number;
        };
      this.insertChasmTaskInsideTransaction({
        id: randomUUID(),
        ...key,
        path: [],
        taskTypeId,
        kind: 'system',
        destination: 'chasm.delete-execution',
        scheduledTime: now,
        availableAt: now,
        transitionCount: execution.transition_count,
        transitionOffset: offset.next_offset,
        state: 'queued',
        attempt: 0,
        data: new TextEncoder().encode('{}'),
        dataEncoding: 'json/plain',
      });
      this.host.queueNamespaceReplicationInsideTransaction(key.namespaceId);
      return true;
    }).immediate();
  }

  deleteChasmExecution(taskId: string, leaseOwner: string, attempt: number, taskTypeId: number): boolean {
    if (!taskId || !leaseOwner || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff) {
      throw new Error('CHASM deletion task claim is invalid');
    }
    return this.host.db.transaction(() => {
      const claimed = this.host.db.prepare(`SELECT execution.namespace_id, execution.business_id,
          execution.history_shard_id, execution.archetype_id, execution.run_id, execution.state
        FROM chasm_tasks AS task JOIN chasm_executions AS execution
          USING (namespace_id, archetype_id, business_id, run_id)
        WHERE task.id = ? AND task.task_type_id = ? AND task.kind = 'system'
          AND task.state = 'leased' AND task.lease_owner = ? AND task.attempt = ?`)
        .get(taskId, taskTypeId, leaseOwner, attempt) as {
          namespace_id: string;
          business_id: string;
          history_shard_id: number;
          archetype_id: number;
          run_id: string;
          state: string;
        } | undefined;
      if (!claimed) {
        const remaining = this.host.db.prepare('SELECT 1 FROM chasm_tasks WHERE id = ?').get(taskId);
        return !remaining;
      }
      this.host.assertHistoryShardOwnership(claimed.history_shard_id);
      this.host.assertNamespaceCanProgress(claimed.namespace_id, claimed.business_id);
      if (claimed.state === 'running' || claimed.state === 'paused') return false;
      const deleted = this.host.db.prepare(`DELETE FROM chasm_executions
        WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
          AND state IN ('completed', 'failed')`)
        .run(claimed.namespace_id, claimed.archetype_id, claimed.business_id, claimed.run_id);
      if (deleted.changes === 1) this.host.queueNamespaceReplicationInsideTransaction(claimed.namespace_id);
      return deleted.changes === 1;
    }).immediate();
  }

  commitChasmTransition(input: ChasmTransitionCommit): boolean {
    const record = input.record;
    if (!Number.isSafeInteger(input.expectedTransitionCount) ||
      record.transitionCount !== input.expectedTransitionCount + 1) {
      throw new Error('A CHASM transition must advance the transition count by exactly one');
    }
    this.validateChasmExecutionRecord(record, record.transitionCount);
    for (const node of input.upsertNodes) this.validateChasmNode(record, node, record.transitionCount);
    for (const task of input.tasks) this.validateChasmTask(record, task, record.transitionCount);
    const commit = this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(record.namespaceId, record.businessId);
      this.host.assertHistoryShardOwnership(record.historyShardId);
      if (input.completedTask) {
        const task = this.host.db.prepare(`SELECT 1 FROM chasm_tasks
          WHERE id = ? AND namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
            AND state = 'leased' AND lease_owner = ? AND attempt = ?`)
          .get(input.completedTask.id, record.namespaceId, record.archetypeId, record.businessId,
            record.runId, input.completedTask.leaseOwner, input.completedTask.attempt);
        if (!task) return false;
      }
      const current = this.host.db.prepare(`SELECT state FROM chasm_executions
        WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ? AND transition_count = ?`)
        .get(record.namespaceId, record.archetypeId, record.businessId, record.runId,
          input.expectedTransitionCount) as { state: ChasmExecutionRecord['state'] } | undefined;
      if (!current || (current.state !== 'running' && current.state !== 'paused')) return false;
      const result = this.host.db.prepare(`UPDATE chasm_executions SET state = ?, transition_count = ?, last_update_time = ?,
          close_time = ?, data = ?, data_encoding = ?
        WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ? AND transition_count = ?`)
        .run(record.state, record.transitionCount, record.lastUpdateTime, record.closeTime ?? null,
          record.data ?? null, record.dataEncoding, record.namespaceId, record.archetypeId, record.businessId,
          record.runId, input.expectedTransitionCount);
      if (result.changes !== 1) return false;
      if (input.visibility) this.replaceChasmVisibilityInsideTransaction(record, input.visibility);
      for (const path of input.deleteNodePaths) {
        this.host.db.prepare(`DELETE FROM chasm_nodes WHERE namespace_id = ? AND archetype_id = ? AND business_id = ?
          AND run_id = ? AND path_json = ?`)
          .run(record.namespaceId, record.archetypeId, record.businessId, record.runId, JSON.stringify(path));
      }
      for (const node of input.upsertNodes) this.upsertChasmNodeInsideTransaction(node);
      for (const task of input.tasks) this.insertChasmTaskInsideTransaction(task);
      if (input.completedTask) {
        const completed = this.host.db.prepare(`UPDATE chasm_tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
          WHERE id = ? AND namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
            AND state = 'leased' AND lease_owner = ? AND attempt = ?`)
          .run(input.completedTask.id, record.namespaceId, record.archetypeId, record.businessId,
            record.runId, input.completedTask.leaseOwner, input.completedTask.attempt);
        if (completed.changes !== 1) throw new Error('CHASM task claim changed during its pure transition');
      }
      this.host.queueNamespaceReplicationInsideTransaction(record.namespaceId);
      return true;
    });
    return commit.immediate();
  }

  commitChasmUpdateWithStart(input: ChasmUpdateWithStartCommit): ChasmUpdateWithStartCommitResult {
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

    const commit = this.host.db.transaction((): ChasmUpdateWithStartCommitResult => {
      this.host.assertNamespaceCanProgress(record.namespaceId, record.businessId);
      this.host.assertHistoryShardOwnership(record.historyShardId);
      if (input.requestId) {
        const duplicate = this.host.db.prepare(`SELECT run_id, created FROM chasm_update_requests
          WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND request_id = ?`)
          .get(record.namespaceId, record.archetypeId, record.businessId, input.requestId) as
            { run_id: string; created: number } | undefined;
        if (duplicate) {
          const row = this.host.db.prepare(`SELECT * FROM chasm_executions
            WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?`)
            .get(record.namespaceId, record.archetypeId, record.businessId, duplicate.run_id) as ChasmExecutionRow | undefined;
          return {
            outcome: 'deduplicated',
            created: false,
            ...(row ? { execution: chasmExecutionRecord(row) } : {}),
          };
        }
      }

      const active = this.host.db.prepare(`SELECT * FROM chasm_executions
        WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND state IN ('running', 'paused')
        ORDER BY start_time DESC, run_id DESC LIMIT 1`)
        .get(record.namespaceId, record.archetypeId, record.businessId) as ChasmExecutionRow | undefined;
      if (active) {
        if (!update) return { outcome: 'retry', created: false };
        const activeRecord = chasmExecutionRecord(active);
        if (activeRecord.runId !== update.record.runId ||
          activeRecord.transitionCount !== update.expectedTransitionCount) {
          return { outcome: 'retry', created: false };
        }
        if (update.completedTask) {
          const claimedTask = this.host.db.prepare(`SELECT 1 FROM chasm_tasks
            WHERE id = ? AND namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
              AND state = 'leased' AND lease_owner = ? AND attempt = ?`)
            .get(update.completedTask.id, record.namespaceId, record.archetypeId, record.businessId,
              record.runId, update.completedTask.leaseOwner, update.completedTask.attempt);
          if (!claimedTask) return { outcome: 'retry', created: false };
        }
        const updated = this.host.db.prepare(`UPDATE chasm_executions SET state = ?, transition_count = ?, last_update_time = ?,
            close_time = ?, data = ?, data_encoding = ?
          WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ? AND transition_count = ?
            AND state IN ('running', 'paused')`)
          .run(update.record.state, update.record.transitionCount, update.record.lastUpdateTime, update.record.closeTime ?? null,
            update.record.data ?? null, update.record.dataEncoding, update.record.namespaceId, update.record.archetypeId,
            update.record.businessId, update.record.runId, update.expectedTransitionCount);
        if (updated.changes !== 1) return { outcome: 'retry', created: false };
        for (const path of update.deleteNodePaths) {
          this.host.db.prepare(`DELETE FROM chasm_nodes WHERE namespace_id = ? AND archetype_id = ? AND business_id = ?
            AND run_id = ? AND path_json = ?`)
            .run(update.record.namespaceId, update.record.archetypeId, update.record.businessId,
              update.record.runId, JSON.stringify(path));
        }
        for (const node of update.upsertNodes) this.upsertChasmNodeInsideTransaction(node);
        if (update.visibility) this.replaceChasmVisibilityInsideTransaction(update.record, update.visibility);
        for (const task of update.tasks) this.insertChasmTaskInsideTransaction(task);
        if (update.completedTask) {
          const completed = this.host.db.prepare(`UPDATE chasm_tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
            WHERE id = ? AND namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
              AND state = 'leased' AND lease_owner = ? AND attempt = ?`)
            .run(update.completedTask.id, update.record.namespaceId, update.record.archetypeId,
              update.record.businessId, update.record.runId, update.completedTask.leaseOwner, update.completedTask.attempt);
          if (completed.changes !== 1) throw new Error('CHASM task claim changed during its pure transition');
        }
      } else {
        if (!start) return { outcome: 'retry', created: false };
        const startRecord = start.record;
        this.host.db.prepare(`INSERT INTO chasm_executions(
            namespace_id, archetype_id, business_id, run_id, history_shard_id, create_request_id,
            state, transition_count, start_time, last_update_time, close_time, data, data_encoding
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
          .run(startRecord.namespaceId, startRecord.archetypeId, startRecord.businessId, startRecord.runId,
            startRecord.historyShardId, startRecord.createRequestId, startRecord.state, startRecord.transitionCount,
            startRecord.startTime, startRecord.lastUpdateTime, startRecord.closeTime ?? null,
            startRecord.data ?? null, startRecord.dataEncoding);
        if (start.visibility) this.replaceChasmVisibilityInsideTransaction(startRecord, start.visibility);
        for (const node of start.nodes) this.upsertChasmNodeInsideTransaction(node);
        for (const task of start.tasks ?? []) this.insertChasmTaskInsideTransaction(task);
      }

      if (input.requestId) {
        this.host.db.prepare(`INSERT INTO chasm_update_requests(
            namespace_id, archetype_id, business_id, request_id, run_id, created
          ) VALUES (?, ?, ?, ?, ?, ?)`)
          .run(record.namespaceId, record.archetypeId, record.businessId, input.requestId, record.runId, start ? 1 : 0);
      }
      this.host.queueNamespaceReplicationInsideTransaction(record.namespaceId);
      return start
        ? { outcome: 'started', created: true, execution: start.record }
        : { outcome: 'updated', created: false, execution: update!.record };
    });
    return commit.immediate();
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

  private chasmTaskExecutionIdentity(id: string): { namespaceId: string; businessId: string; historyShardId: number } | undefined {
    const row = this.host.db.prepare(`SELECT execution.namespace_id, execution.business_id, execution.history_shard_id
      FROM chasm_tasks AS task JOIN chasm_executions AS execution
        USING (namespace_id, archetype_id, business_id, run_id)
      WHERE task.id = ?`).get(id) as {
        namespace_id: string;
        business_id: string;
        history_shard_id: number;
      } | undefined;
    return row ? {
      namespaceId: row.namespace_id,
      businessId: row.business_id,
      historyShardId: row.history_shard_id,
    } : undefined;
  }

  upsertChasmNodeInsideTransaction(node: ChasmNodeRecord): void {
    this.host.db.prepare(`INSERT INTO chasm_nodes(
        namespace_id, archetype_id, business_id, run_id, path_json, type_id, kind,
        initial_transition_count, last_update_transition_count, metadata, metadata_encoding, data, data_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(namespace_id, archetype_id, business_id, run_id, path_json) DO UPDATE SET
        type_id = excluded.type_id, kind = excluded.kind, initial_transition_count = excluded.initial_transition_count,
        last_update_transition_count = excluded.last_update_transition_count, metadata = excluded.metadata,
        metadata_encoding = excluded.metadata_encoding, data = excluded.data, data_encoding = excluded.data_encoding`)
      .run(node.namespaceId, node.archetypeId, node.businessId, node.runId, JSON.stringify(node.path), node.typeId,
        node.kind, node.initialTransitionCount, node.lastUpdateTransitionCount, node.metadata,
        node.metadataEncoding, node.data ?? null, node.dataEncoding);
  }

  replaceChasmVisibilityInsideTransaction(
    record: ChasmExecutionRecord,
    visibility: ChasmVisibilitySnapshot,
  ): void {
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
    this.host.db.prepare(`INSERT INTO chasm_execution_visibility(
        namespace_id, archetype_id, business_id, run_id, memo, search_attributes_json, search_attribute_types_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(namespace_id, archetype_id, business_id, run_id) DO UPDATE SET
        memo = excluded.memo, search_attributes_json = excluded.search_attributes_json,
        search_attribute_types_json = excluded.search_attribute_types_json`)
      .run(record.namespaceId, record.archetypeId, record.businessId, record.runId,
        visibility.memo ?? null, searchAttributesJson, searchAttributeTypesJson);
    this.host.db.prepare(`DELETE FROM chasm_search_attribute_values
      WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?`)
      .run(record.namespaceId, record.archetypeId, record.businessId, record.runId);
    const insert = this.host.db.prepare(`INSERT INTO chasm_search_attribute_values(
      namespace_id, archetype_id, business_id, run_id, attribute_name, attribute_type, value_index,
      value_text, text_token, number_value, bool_value
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
    for (const [name, value] of Object.entries(visibility.searchAttributes)) {
      const type = Object.hasOwn(visibility.searchAttributeTypes, name) ? visibility.searchAttributeTypes[name] : undefined;
      if (type === undefined) throw new Error(`CHASM visibility returned unregistered search attribute ${name}`);
      const normalized = normalizeChasmVisibilityValues(type, value);
      normalized.forEach((entry, valueIndex) => insert.run(
        record.namespaceId, record.archetypeId, record.businessId, record.runId, name, type, valueIndex,
        entry.text, entry.token, entry.number, entry.bool === null ? null : Number(entry.bool),
      ));
    }
  }

  insertChasmTaskInsideTransaction(task: ChasmTaskRecord): void {
    this.host.db.prepare(`INSERT INTO chasm_tasks(
        id, namespace_id, archetype_id, business_id, run_id, path_json, task_type_id, kind, destination,
        scheduled_time, available_at, transition_count, transition_offset, state, attempt, data, data_encoding,
        lease_owner, lease_until
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
      .run(task.id, task.namespaceId, task.archetypeId, task.businessId, task.runId, JSON.stringify(task.path),
        task.taskTypeId, task.kind, task.destination, task.scheduledTime ?? null, task.availableAt,
        task.transitionCount, task.transitionOffset, task.state, task.attempt, task.data ?? null,
        task.dataEncoding, task.leaseOwner ?? null, task.leaseUntil ?? null);
  }

  private chasmExecutionFilterSql(filter: ChasmExecutionFilter): { sql: string; values: unknown[] } {
    const predicates = ['executions.namespace_id = ?', 'executions.archetype_id = ?'];
    const values: unknown[] = [filter.namespaceId, filter.archetypeId];
    if (filter.businessId !== undefined) { predicates.push('executions.business_id = ?'); values.push(filter.businessId); }
    if (filter.runId !== undefined) { predicates.push('executions.run_id = ?'); values.push(filter.runId); }
    if (filter.state !== undefined) { predicates.push('executions.state = ?'); values.push(filter.state); }
    if (filter.startTimeAfter !== undefined) { predicates.push('executions.start_time >= ?'); values.push(filter.startTimeAfter); }
    if (filter.startTimeBefore !== undefined) { predicates.push('executions.start_time <= ?'); values.push(filter.startTimeBefore); }
    if (filter.closeTimeAfter !== undefined) { predicates.push('executions.close_time >= ?'); values.push(filter.closeTimeAfter); }
    if (filter.closeTimeBefore !== undefined) { predicates.push('executions.close_time <= ?'); values.push(filter.closeTimeBefore); }
    if (filter.visibilityQuery) {
      const query = this.compileChasmVisibilityQuerySql(filter.visibilityQuery, 'executions');
      predicates.push(query.sql);
      values.push(...query.values);
    }
    return { sql: predicates.join(' AND '), values };
  }

  private chasmExecutionOrderSql(filter: ChasmExecutionFilter): { sql: string; values: unknown[] } {
    if (!filter.orderBy?.length) {
      return { sql: 'executions.start_time DESC, executions.business_id ASC, executions.run_id ASC', values: [] };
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
    const fields = filter.orderBy.map(order => {
      const direct = directColumns[order.attributeName];
      // PostgreSQL places nulls last for ASC and first for DESC; SQLite sorts them lowest, so
      // nullable keys request the PostgreSQL placement. NOT NULL columns keep the native order,
      // which is identical for them and still lets SQLite walk an index.
      const nulls = order.direction === 'ASC' ? 'NULLS LAST' : 'NULLS FIRST';
      if (direct) return `${direct} ${order.direction}${order.attributeName === 'CloseTime' ? ` ${nulls}` : ''}`;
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
      values.push(order.attributeName, order.attributeType);
      return `(SELECT sort_value.${valueColumn} FROM chasm_search_attribute_values AS sort_value
        WHERE sort_value.namespace_id = executions.namespace_id
          AND sort_value.archetype_id = executions.archetype_id
          AND sort_value.business_id = executions.business_id
          AND sort_value.run_id = executions.run_id
          AND sort_value.attribute_name = ? AND sort_value.attribute_type = ?
        ORDER BY sort_value.value_index ASC LIMIT 1) ${order.direction} ${nulls}`;
    });
    fields.push('executions.run_id ASC');
    return { sql: fields.join(', '), values };
  }

  private compileChasmVisibilityQuerySql(
    expression: VisibilityQueryExpression,
    outerAlias: string,
  ): { sql: string; values: unknown[] } {
    if (expression.kind === 'and' || expression.kind === 'or') {
      const left = this.compileChasmVisibilityQuerySql(expression.left, outerAlias);
      const right = this.compileChasmVisibilityQuerySql(expression.right, outerAlias);
      return { sql: `(${left.sql} ${expression.kind.toUpperCase()} ${right.sql})`, values: [...left.values, ...right.values] };
    }
    if (expression.kind === 'not') {
      return this.compileChasmVisibilityQuerySql(negateVisibilityQueryExpression(expression.expression), outerAlias);
    }
    if (expression.kind !== 'predicate') throw new Error('Visibility query expression is invalid');
    const { attributeName, attributeType, operator, values } = expression;
    const directColumns: Record<string, string> = {
      BusinessId: `${outerAlias}.business_id`,
      RunId: `${outerAlias}.run_id`,
      ArchetypeId: `${outerAlias}.archetype_id`,
      ChasmState: `${outerAlias}.state`,
      StartTime: `${outerAlias}.start_time`,
      CloseTime: `${outerAlias}.close_time`,
      TransitionCount: `${outerAlias}.transition_count`,
    };
    const column = directColumns[attributeName];
    if (column) return this.host.compileVisibilityColumnPredicate(column, operator, values);
    const base = `attribute_values.namespace_id = ${outerAlias}.namespace_id
      AND attribute_values.archetype_id = ${outerAlias}.archetype_id
      AND attribute_values.business_id = ${outerAlias}.business_id
      AND attribute_values.run_id = ${outerAlias}.run_id
      AND attribute_values.attribute_name = ?
      AND attribute_values.attribute_type = ?`;
    const baseValues = [attributeName, attributeType];
    const exists = (condition = '') => `EXISTS (SELECT 1 FROM chasm_search_attribute_values AS attribute_values
      WHERE ${base}${condition ? ` AND ${condition}` : ''})`;
    const hasAttribute = exists();
    if (operator === 'IS NULL') return { sql: `NOT ${hasAttribute}`, values: baseValues };
    if (operator === 'IS NOT NULL') return { sql: hasAttribute, values: baseValues };
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
      const tokens = values.flatMap(value => tokenizeText(String(value)));
      if (tokens.length === 0) return { sql: operator === '!=' ? hasAttribute : '0 = 1', values: baseValues };
      const matching = exists(`attribute_values.text_token IN (${tokens.map(() => '?').join(', ')})`);
      const matchingValues = [...baseValues, ...tokens];
      return operator === '='
        ? { sql: matching, values: matchingValues }
        : { sql: `NOT ${matching}`, values: matchingValues };
    }
    const valueColumn = attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL
      ? 'attribute_values.bool_value'
      : attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
        attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
        attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME
        ? 'attribute_values.number_value'
        : 'attribute_values.value_text';
    const queryValues = values.map(value => typeof value === 'boolean' ? Number(value) : value);
    if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
      const prefix = String(queryValues[0]);
      const matching = exists('substr(attribute_values.value_text, 1, length(?)) = ?');
      const matchingValues = [...baseValues, prefix, prefix];
      return operator === 'STARTS_WITH'
        ? { sql: matching, values: matchingValues }
        : { sql: exists('NOT (substr(attribute_values.value_text, 1, length(?)) = ?)'), values: matchingValues };
    }
    let condition: string;
    if (operator === 'BETWEEN') condition = `${valueColumn} BETWEEN ? AND ?`;
    else if (operator === 'IN' || operator === 'NOT IN') {
      condition = `${valueColumn} IN (${queryValues.map(() => '?').join(', ')})`;
    } else condition = `${valueColumn} ${operator === '!=' ? '=' : operator} ?`;
    const matching = exists(condition);
    const matchingValues = [...baseValues, ...queryValues];
    return operator === '!=' || operator === 'NOT IN'
      ? { sql: isVisibilityMembershipType(attributeType) ? `NOT ${matching}` : exists(`NOT (${condition})`), values: matchingValues }
      : { sql: matching, values: matchingValues };
  }
}
