/**
 * Administrative reads and repairs of History tasks: background queue depths, shard info, open
 * workflows per shard, listing history and task queue tasks, and removing a history task.
 * Shard-scoped operations assert ownership of the shard first.
 */
import { decodeWorkflowShardWorkflowCursor, encodeWorkflowShardWorkflowCursor } from './workflow-update-admissions.js';
import type { WorkflowShardWorkflowPage } from '../domain.js';
import type {
  BackgroundQueueDepths,
  HistoryShardInfo,
  HistoryTaskQuery,
  HistoryTaskRecord,
  HistoryTaskQueueQuery,
  HistoryTaskQueueRecord,
  HistoryTaskRemovalQuery,
} from './store.js';
import { type WorkflowRow, workflowRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteHistoryTaskAdminStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'workflowVisibilityOutboxEnabled' | 'assertHistoryShardOwnership'
>;

export class SQLiteHistoryTaskAdminStore {
  constructor(private readonly host: SQLiteHistoryTaskAdminStoreHost) {}

  getBackgroundQueueDepths(now: number): BackgroundQueueDepths {
    const matchingTaskOutboxExists = Boolean(this.host.db.prepare(`SELECT 1 FROM sqlite_master
      WHERE type = 'table' AND name = 'matching_task_outbox'`).get());
    const matchingTaskOutboxCount = matchingTaskOutboxExists
      ? (this.host.db.prepare(`SELECT COUNT(*) AS count FROM matching_task_outbox
          WHERE sent_revision < revision AND available_at <= ?
            AND (lease_until IS NULL OR lease_until <= ?)`).get(now, now) as { count: number }).count
      : 0;
    const workerVersioningProjectionOutboxCount = (this.host.db.prepare(`SELECT COUNT(*) AS count
      FROM worker_versioning_projection_outbox
      WHERE sent_revision < revision AND available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)`)
      .get(now, now) as { count: number }).count;
    const workflowVisibilityProjectionOutboxCount = this.host.workflowVisibilityOutboxEnabled
      ? (this.host.db.prepare(`SELECT COUNT(*) AS count FROM workflow_visibility_projection_outbox
          WHERE sent_revision < revision AND available_at <= ?
            AND (lease_until IS NULL OR lease_until <= ?)`).get(now, now) as { count: number }).count
      : 0;
    const row = this.host.db.prepare(`SELECT
      (SELECT COUNT(*) FROM tasks
        WHERE task_kind = 'timer' AND available_at <= @now
          AND ((state = 'queued') OR (state = 'leased' AND lease_until <= @now))
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = @cluster)) AS history_timers,
      (SELECT COUNT(*) FROM schedules
        JOIN namespaces ON namespaces.id = schedules.namespace_id
        WHERE schedules.next_action_time IS NOT NULL AND schedules.next_action_time <= @now
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = @cluster) AS schedules,
      (SELECT COUNT(*) FROM batch_operations
        JOIN namespaces ON namespaces.id = batch_operations.namespace_id
        WHERE batch_operations.state = 1 AND batch_operations.next_action_time IS NOT NULL
          AND batch_operations.next_action_time <= @now
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = @cluster) AS batch_operations,
      (SELECT COUNT(*) FROM namespace_lifecycle
        JOIN namespaces ON namespaces.id = namespace_lifecycle.namespace_id
        WHERE namespaces.state = 3
          AND (namespace_lifecycle.resources_deleted = 0 OR
            (namespace_lifecycle.resources_deleted = 1 AND namespace_lifecycle.delete_after IS NOT NULL
              AND namespace_lifecycle.delete_after <= @now))
          AND NOT EXISTS (SELECT 1 FROM replication_outbox
            WHERE replication_outbox.namespace_id = namespaces.id)) AS namespace_deletions,
      (SELECT COUNT(*) FROM replication_outbox
        WHERE available_at <= @now AND (lease_until IS NULL OR lease_until <= @now)) AS replication_outbox,
      (SELECT COUNT(*) FROM inbound_task_queue_user_data_replication_outbox
        WHERE available_at <= @now AND (lease_until IS NULL OR lease_until <= @now))
        AS inbound_task_queue_user_data_replication_outbox,
      (SELECT COUNT(*) FROM chasm_tasks
        WHERE available_at <= @now
          AND (state = 'queued' OR (state = 'leased' AND lease_until <= @now))
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = chasm_tasks.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = @cluster)) AS chasm_tasks`)
      .get({ now, cluster: this.host.localClusterName }) as Record<string, number>;
    return {
      history_timers: row.history_timers ?? 0,
      schedules: row.schedules ?? 0,
      batch_operations: row.batch_operations ?? 0,
      namespace_deletions: row.namespace_deletions ?? 0,
      replication_outbox: row.replication_outbox ?? 0,
      inbound_task_queue_user_data_replication_outbox: row.inbound_task_queue_user_data_replication_outbox ?? 0,
      matching_task_outbox: matchingTaskOutboxCount,
      worker_versioning_projection_outbox: workerVersioningProjectionOutboxCount,
      visibility_projection_outbox: workflowVisibilityProjectionOutboxCount,
      chasm_tasks: row.chasm_tasks ?? 0,
    };
  }

  getHistoryShardInfo(shardId: number): HistoryShardInfo | undefined {
    const row = this.host.db.prepare(`SELECT shard_id, range_id, owner_id, lease_until
      FROM history_shards WHERE shard_id = ?`).get(shardId) as {
      shard_id: number;
      range_id: number;
      owner_id: string;
      lease_until: number;
    } | undefined;
    return row ? {
      shardId: row.shard_id,
      rangeId: row.range_id,
      ownerId: row.owner_id,
      leaseUntil: row.lease_until,
    } : undefined;
  }

  listOpenWorkflowsByHistoryShard(
    shardId: number,
    pageSize: number,
    pageToken?: string,
  ): WorkflowShardWorkflowPage {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new RangeError('History shard workflow page size must be between 1 and 1000');
    }
    this.host.assertHistoryShardOwnership(shardId);
    const cursor = decodeWorkflowShardWorkflowCursor(pageToken);
    const rows = cursor
      ? this.host.db.prepare(`SELECT * FROM workflow_executions
          WHERE history_shard_id = ? AND status IN ('running', 'paused')
            AND (namespace_id, workflow_id, run_id) > (?, ?, ?)
          ORDER BY namespace_id, workflow_id, run_id LIMIT ?`)
        .all(shardId, cursor.namespaceId, cursor.workflowId, cursor.runId, pageSize + 1) as WorkflowRow[]
      : this.host.db.prepare(`SELECT * FROM workflow_executions
          WHERE history_shard_id = ? AND status IN ('running', 'paused')
          ORDER BY namespace_id, workflow_id, run_id LIMIT ?`)
        .all(shardId, pageSize + 1) as WorkflowRow[];
    const hasMore = rows.length > pageSize;
    const pageRows = rows.slice(0, pageSize);
    const last = pageRows.at(-1);
    return {
      records: pageRows.map(workflowRecord),
      ...(hasMore && last ? { nextPageToken: encodeWorkflowShardWorkflowCursor({
        namespaceId: last.namespace_id,
        workflowId: last.workflow_id,
        runId: last.run_id,
      }) } : {}),
    };
  }

  listHistoryTasks(query: HistoryTaskQuery): HistoryTaskRecord[] {
    if (query.taskKinds.length === 0) return [];
    const conditions = [
      'task.history_shard_id = ?',
      `task.task_kind IN (${query.taskKinds.map(() => '?').join(', ')})`,
      'task.temporal_task_id IS NOT NULL',
      "task.state IN ('queued', 'leased')",
    ];
    const values: Array<string | number> = [query.shardId, ...query.taskKinds];
    const addKeyCondition = (key: HistoryTaskQuery['inclusiveMin'], mode: 'min' | 'max' | 'after'): void => {
      if (!key) return;
      if (query.useFireTime && key.fireTime !== undefined) {
        const comparator = mode === 'min' ? '>' : '<';
        const idComparator = mode === 'min' ? '>=' : '<';
        if (mode === 'after') {
          conditions.push('(task.available_at > ? OR (task.available_at = ? AND task.temporal_task_id > ?))');
          values.push(key.fireTime, key.fireTime, key.taskId);
        } else {
          conditions.push(`(task.available_at ${comparator} ? OR (task.available_at = ? AND task.temporal_task_id ${idComparator} ?))`);
          values.push(key.fireTime, key.fireTime, key.taskId);
        }
      } else if (key.taskId !== '0') {
        const comparator = mode === 'min' ? '>=' : '<';
        conditions.push(`task.temporal_task_id ${comparator} ?`);
        values.push(key.taskId);
      }
    };
    addKeyCondition(query.inclusiveMin, 'min');
    addKeyCondition(query.exclusiveMax, 'max');
    addKeyCondition(query.after, 'after');
    values.push(query.limit);
    const order = query.useFireTime
      ? 'task.available_at, task.temporal_task_id'
      : 'task.temporal_task_id';
    const rows = this.host.db.prepare(`SELECT task.namespace_id, task.workflow_id, task.run_id,
        task.temporal_task_id, task.task_kind, task.timeout_type, task.available_at,
        namespace.failover_version AS version
      FROM tasks AS task
      LEFT JOIN namespaces AS namespace ON namespace.id = task.namespace_id
      WHERE ${conditions.join(' AND ')}
      ORDER BY ${order} LIMIT ?`).all(...values) as Array<{
        namespace_id: string;
        workflow_id: string;
        run_id: string;
        temporal_task_id: number;
        task_kind: string;
        timeout_type: string | null;
        available_at: number;
        version: number | null;
      }>;
    return rows.map(row => ({
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      taskId: String(row.temporal_task_id),
      kind: row.task_kind as HistoryTaskRecord['kind'],
      ...(row.timeout_type ? { timeoutType: row.timeout_type as NonNullable<HistoryTaskRecord['timeoutType']> } : {}),
      fireTime: row.available_at,
      version: Number(row.version ?? 0),
    }));
  }

  listTaskQueueTasks(query: HistoryTaskQueueQuery): HistoryTaskQueueRecord[] {
    if (query.taskKinds.length === 0 || query.limit <= 0) return [];
    const conditions = [
      'task.poll_namespace_id = ?',
      'task.task_queue = ?',
      `task.task_kind IN (${query.taskKinds.map(() => '?').join(', ')})`,
      'task.temporal_task_id IS NOT NULL',
      query.onlyQueued ? "task.state = 'queued'" : "task.state IN ('queued', 'leased')",
    ];
    const values: Array<string | number> = [query.namespaceId, query.taskQueue, ...query.taskKinds];
    if (query.priorityKey !== undefined) {
      conditions.push('task.priority_key = ?');
      values.push(query.priorityKey);
    }
    if (query.inclusiveMinTaskId && query.inclusiveMinTaskId !== '0') {
      conditions.push('task.temporal_task_id >= ?');
      values.push(query.inclusiveMinTaskId);
    }
    if (query.exclusiveMaxTaskId && query.exclusiveMaxTaskId !== '0') {
      conditions.push('task.temporal_task_id < ?');
      values.push(query.exclusiveMaxTaskId);
    }
    if (query.afterTaskId && query.afterTaskId !== '0') {
      conditions.push('task.temporal_task_id > ?');
      values.push(query.afterTaskId);
    }
    values.push(query.limit);
    const rows = this.host.db.prepare(`SELECT task.namespace_id, task.workflow_id, task.run_id,
        CAST(task.temporal_task_id AS TEXT) AS task_id, task.task_kind, task.scheduled_event_id,
        task.created_at, task.priority_key, task.fairness_key, task.fairness_weight
      FROM tasks AS task WHERE ${conditions.join(' AND ')}
      ORDER BY task.temporal_task_id LIMIT ?`).all(...values) as Array<{
        namespace_id: string;
        workflow_id: string;
        run_id: string;
        task_id: string;
        task_kind: string;
        scheduled_event_id: number;
        created_at: number;
        priority_key: number;
        fairness_key: string;
        fairness_weight: number;
      }>;
    return rows.map(row => ({
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      taskId: row.task_id,
      kind: row.task_kind as HistoryTaskQueueRecord['kind'],
      scheduledEventId: row.scheduled_event_id,
      createdAt: row.created_at,
      priorityKey: row.priority_key,
      fairnessKey: row.fairness_key,
      fairnessWeight: row.fairness_weight,
    }));
  }

  removeHistoryTask(query: HistoryTaskRemovalQuery): boolean {
    if (query.taskKinds.length === 0) return false;
    this.host.assertHistoryShardOwnership(query.shardId);
    const conditions = [
      'history_shard_id = ?',
      'temporal_task_id = ?',
      `task_kind IN (${query.taskKinds.map(() => '?').join(', ')})`,
      "state IN ('queued', 'leased')",
    ];
    const values: Array<string | number> = [query.shardId, query.taskId, ...query.taskKinds];
    if (query.fireTime !== undefined) {
      conditions.push('available_at = ?');
      values.push(query.fireTime);
    }
    const result = this.host.db.prepare(`UPDATE tasks SET state = 'completed', task_token = NULL,
        lease_owner = NULL, lease_until = NULL WHERE ${conditions.join(' AND ')}`).run(...values);
    return result.changes > 0;
  }
}
