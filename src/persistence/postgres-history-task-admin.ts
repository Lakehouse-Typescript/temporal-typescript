/**
 * Administrative reads and repairs of History tasks: background queue depths, shard info, open
 * workflows per shard, listing history and task queue tasks, and removing a history task.
 *
 * Invariants: getHistoryShardInfo and removeHistoryTask run in an owned-shard transaction for the
 * requested shard; the listings are reads on the pool.
 */
import type { MatchingTaskKind, WorkflowShardWorkflowPage } from '../domain.js';
import { decodeWorkflowShardWorkflowCursor, encodeWorkflowShardWorkflowCursor } from './workflow-update-admissions.js';
import type {
  BackgroundQueueDepths,
  HistoryShardInfo,
  HistoryTaskQuery,
  HistoryTaskRecord,
  HistoryTaskQueueQuery,
  HistoryTaskQueueRecord,
  HistoryTaskRemovalQuery,
} from './store.js';
import { type TaskRow, type WorkflowRow, matchingKinds, workflowRecord } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresHistoryTaskAdminStoreHost = Pick<PostgresHistoryStoreHost,
  'localClusterName' | 'coordinator' | 'pool' | 'assertStarted' | 'writeMatchingTaskSnapshot'
>;

export class PostgresHistoryTaskAdminStore {
  constructor(private readonly host: PostgresHistoryTaskAdminStoreHost) {}

  async getBackgroundQueueDepths(now: number): Promise<BackgroundQueueDepths> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      history_timers: string | number;
      schedules: string | number;
      batch_operations: string | number;
      namespace_deletions: string | number;
      replication_outbox: string | number;
      cassandra_history_outbox: string | number;
      cassandra_history_deletion_outbox: string | number;
      inbound_task_queue_user_data_replication_outbox: string | number;
      matching_task_outbox: string | number;
      worker_versioning_projection_outbox: string | number;
      visibility_projection_outbox: string | number;
      chasm_tasks: string | number;
    }>(`SELECT
      (SELECT COUNT(*) FROM tasks
        WHERE task_kind = 'timer' AND available_at <= $1
          AND ((state = 'queued') OR (state = 'leased' AND lease_until <= $1))
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2)) AS history_timers,
      (SELECT COUNT(*) FROM schedules
        JOIN namespaces ON namespaces.id = schedules.namespace_id
        WHERE schedules.next_action_time IS NOT NULL AND schedules.next_action_time <= $1
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2) AS schedules,
      (SELECT COUNT(*) FROM batch_operations
        JOIN namespaces ON namespaces.id = batch_operations.namespace_id
        WHERE batch_operations.state = 1 AND batch_operations.next_action_time IS NOT NULL
          AND batch_operations.next_action_time <= $1
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2) AS batch_operations,
      (SELECT COUNT(*) FROM namespace_lifecycle
        JOIN namespaces ON namespaces.id = namespace_lifecycle.namespace_id
        WHERE namespaces.state = 3
          AND (namespace_lifecycle.resources_deleted = false OR
            (namespace_lifecycle.resources_deleted = true AND namespace_lifecycle.delete_after IS NOT NULL
              AND namespace_lifecycle.delete_after <= $1))
          AND NOT EXISTS (SELECT 1 FROM replication_outbox
            WHERE replication_outbox.namespace_id = namespaces.id)) AS namespace_deletions,
      (SELECT COUNT(*) FROM replication_outbox
        WHERE available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)) AS replication_outbox,
      (SELECT COUNT(*) FROM cassandra_history_outbox
        WHERE projected_event_id < target_event_id AND available_at <= $1
          AND (lease_until IS NULL OR lease_until <= $1)
          AND NOT EXISTS (SELECT 1 FROM cassandra_history_deletion_outbox AS deletion
            WHERE deletion.namespace_id = cassandra_history_outbox.namespace_id
              AND deletion.workflow_id = cassandra_history_outbox.workflow_id
              AND deletion.run_id = cassandra_history_outbox.run_id)) AS cassandra_history_outbox,
      (SELECT COUNT(*) FROM cassandra_history_deletion_outbox
        WHERE available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)
          AND NOT EXISTS (SELECT 1 FROM cassandra_history_outbox AS projection
            WHERE projection.namespace_id = cassandra_history_deletion_outbox.namespace_id
              AND projection.workflow_id = cassandra_history_deletion_outbox.workflow_id
              AND projection.run_id = cassandra_history_deletion_outbox.run_id
              AND projection.lease_until > $1)) AS cassandra_history_deletion_outbox,
      (SELECT COUNT(*) FROM inbound_task_queue_user_data_replication_outbox
        WHERE available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1))
        AS inbound_task_queue_user_data_replication_outbox,
      (SELECT COUNT(*) FROM matching_task_outbox
        WHERE sent_revision < revision AND available_at <= $1
          AND (lease_until IS NULL OR lease_until <= $1)) AS matching_task_outbox,
      (SELECT COUNT(*) FROM worker_versioning_projection_outbox
        WHERE sent_revision < revision AND available_at <= $1
          AND (lease_until IS NULL OR lease_until <= $1)) AS worker_versioning_projection_outbox,
      (SELECT COUNT(*) FROM workflow_visibility_projection_outbox
        WHERE sent_revision < revision AND available_at <= $1
          AND (lease_until IS NULL OR lease_until <= $1)) AS visibility_projection_outbox,
      (SELECT COUNT(*) FROM chasm_tasks
        WHERE available_at <= $1
          AND (state = 'queued' OR (state = 'leased' AND lease_until <= $1))
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = chasm_tasks.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2)) AS chasm_tasks`,
    [now, this.host.localClusterName]);
    const row = result.rows[0];
    return {
      history_timers: Number(row?.history_timers ?? 0),
      schedules: Number(row?.schedules ?? 0),
      batch_operations: Number(row?.batch_operations ?? 0),
      namespace_deletions: Number(row?.namespace_deletions ?? 0),
      replication_outbox: Number(row?.replication_outbox ?? 0),
      cassandra_history_outbox: Number(row?.cassandra_history_outbox ?? 0),
      cassandra_history_deletion_outbox: Number(row?.cassandra_history_deletion_outbox ?? 0),
      inbound_task_queue_user_data_replication_outbox: Number(row?.inbound_task_queue_user_data_replication_outbox ?? 0),
      matching_task_outbox: Number(row?.matching_task_outbox ?? 0),
      worker_versioning_projection_outbox: Number(row?.worker_versioning_projection_outbox ?? 0),
      visibility_projection_outbox: Number(row?.visibility_projection_outbox ?? 0),
      chasm_tasks: Number(row?.chasm_tasks ?? 0),
    };
  }

  async getHistoryShardInfo(shardId: number): Promise<HistoryShardInfo | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      shard_id: string | number;
      range_id: string | number;
      owner_id: string;
      lease_until: string | number;
    }>(`SELECT shard_id, range_id, owner_id, lease_until FROM history_shards WHERE shard_id = $1`, [shardId]);
    const row = result.rows[0];
    return row ? {
      shardId: Number(row.shard_id),
      rangeId: Number(row.range_id),
      ownerId: row.owner_id,
      leaseUntil: Number(row.lease_until),
    } : undefined;
  }

  async listOpenWorkflowsByHistoryShard(
    shardId: number,
    pageSize: number,
    pageToken?: string,
  ): Promise<WorkflowShardWorkflowPage> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new RangeError('History shard workflow page size must be between 1 and 1000');
    }
    const cursor = decodeWorkflowShardWorkflowCursor(pageToken);
    return this.host.coordinator.withOwnedShardTransaction(shardId, async client => {
      const values: Array<number | string | string[]> = [shardId, ['running', 'paused']];
      let cursorSql = '';
      if (cursor) {
        values.push(cursor.namespaceId, cursor.workflowId, cursor.runId);
        cursorSql = `AND (namespace_id, workflow_id, run_id) > ($3, $4, $5)`;
      }
      values.push(pageSize + 1);
      const limit = `$${values.length}`;
      const result = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE history_shard_id = $1 AND status = ANY($2::text[]) ${cursorSql}
        ORDER BY namespace_id, workflow_id, run_id LIMIT ${limit}`, values);
      const hasMore = result.rows.length > pageSize;
      const rows = result.rows.slice(0, pageSize);
      const last = rows.at(-1);
      return {
        records: rows.map(workflowRecord),
        ...(hasMore && last ? { nextPageToken: encodeWorkflowShardWorkflowCursor({
          namespaceId: last.namespace_id,
          workflowId: last.workflow_id,
          runId: last.run_id,
        }) } : {}),
      };
    });
  }

  async listHistoryTasks(query: HistoryTaskQuery): Promise<HistoryTaskRecord[]> {
    this.host.assertStarted();
    if (query.taskKinds.length === 0) return [];
    const conditions = [
      'task.history_shard_id = $1',
      'task.task_kind = ANY($2::text[])',
      'task.temporal_task_id IS NOT NULL',
      "task.state IN ('queued', 'leased')",
    ];
    const values: Array<string | number | string[]> = [query.shardId, query.taskKinds];
    const addValue = (value: string | number): string => {
      values.push(value);
      return `$${values.length}`;
    };
    const addKeyCondition = (key: HistoryTaskQuery['inclusiveMin'], mode: 'min' | 'max' | 'after'): void => {
      if (!key) return;
      if (query.useFireTime && key.fireTime !== undefined) {
        const time = addValue(key.fireTime);
        const repeatedTime = addValue(key.fireTime);
        const taskId = addValue(key.taskId);
        if (mode === 'after') {
          conditions.push(`(task.available_at > ${time} OR (task.available_at = ${repeatedTime} AND task.temporal_task_id > ${taskId}))`);
        } else {
          const comparator = mode === 'min' ? '>' : '<';
          const idComparator = mode === 'min' ? '>=' : '<';
          conditions.push(`(task.available_at ${comparator} ${time} OR (task.available_at = ${repeatedTime} AND task.temporal_task_id ${idComparator} ${taskId}))`);
        }
      } else if (key.taskId !== '0') {
        const taskId = addValue(key.taskId);
        const comparator = mode === 'min' ? '>=' : mode === 'max' ? '<' : '>';
        conditions.push(`task.temporal_task_id ${comparator} ${taskId}`);
      }
    };
    addKeyCondition(query.inclusiveMin, 'min');
    addKeyCondition(query.exclusiveMax, 'max');
    addKeyCondition(query.after, 'after');
    const limit = addValue(query.limit);
    const order = query.useFireTime
      ? 'task.available_at, task.temporal_task_id'
      : 'task.temporal_task_id';
    const result = await this.host.pool.query<{
      namespace_id: string;
      workflow_id: string;
      run_id: string;
      temporal_task_id: string | number;
      task_kind: string;
      timeout_type: string | null;
      available_at: string | number;
      version: string | number | null;
    }>(`SELECT task.namespace_id, task.workflow_id, task.run_id, task.temporal_task_id,
        task.task_kind, task.timeout_type, task.available_at, namespace.failover_version AS version
      FROM tasks AS task
      LEFT JOIN namespaces AS namespace ON namespace.id = task.namespace_id
      WHERE ${conditions.join(' AND ')} ORDER BY ${order} LIMIT ${limit}`, values);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      taskId: String(row.temporal_task_id),
      kind: row.task_kind as HistoryTaskRecord['kind'],
      ...(row.timeout_type ? { timeoutType: row.timeout_type as NonNullable<HistoryTaskRecord['timeoutType']> } : {}),
      fireTime: Number(row.available_at),
      version: Number(row.version ?? 0),
    }));
  }

  async listTaskQueueTasks(query: HistoryTaskQueueQuery): Promise<HistoryTaskQueueRecord[]> {
    this.host.assertStarted();
    if (query.taskKinds.length === 0 || query.limit <= 0) return [];
    const conditions = [
      'task.poll_namespace_id = $1',
      'task.task_queue = $2',
      'task.task_kind = ANY($3::text[])',
      'task.temporal_task_id IS NOT NULL',
      query.onlyQueued ? "task.state = 'queued'" : "task.state IN ('queued', 'leased')",
    ];
    const values: Array<string | number | string[]> = [query.namespaceId, query.taskQueue, query.taskKinds];
    const addValue = (value: string | number): string => {
      values.push(value);
      return `$${values.length}`;
    };
    if (query.priorityKey !== undefined) conditions.push(`task.priority_key = ${addValue(query.priorityKey)}`);
    if (query.inclusiveMinTaskId && query.inclusiveMinTaskId !== '0') {
      conditions.push(`task.temporal_task_id >= ${addValue(query.inclusiveMinTaskId)}`);
    }
    if (query.exclusiveMaxTaskId && query.exclusiveMaxTaskId !== '0') {
      conditions.push(`task.temporal_task_id < ${addValue(query.exclusiveMaxTaskId)}`);
    }
    if (query.afterTaskId && query.afterTaskId !== '0') {
      conditions.push(`task.temporal_task_id > ${addValue(query.afterTaskId)}`);
    }
    const limit = addValue(query.limit);
    const result = await this.host.pool.query<{
      namespace_id: string;
      workflow_id: string;
      run_id: string;
      task_id: string | number;
      task_kind: string;
      scheduled_event_id: string | number;
      created_at: string | number;
      priority_key: number;
      fairness_key: string;
      fairness_weight: number;
    }>(`SELECT task.namespace_id, task.workflow_id, task.run_id, task.temporal_task_id AS task_id,
        task.task_kind, task.scheduled_event_id, task.created_at, task.priority_key,
        task.fairness_key, task.fairness_weight
      FROM tasks AS task WHERE ${conditions.join(' AND ')}
      ORDER BY task.temporal_task_id LIMIT ${limit}`, values);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      taskId: String(row.task_id),
      kind: row.task_kind as HistoryTaskQueueRecord['kind'],
      scheduledEventId: Number(row.scheduled_event_id),
      createdAt: Number(row.created_at),
      priorityKey: row.priority_key,
      fairnessKey: row.fairness_key,
      fairnessWeight: row.fairness_weight,
    }));
  }

  async removeHistoryTask(query: HistoryTaskRemovalQuery): Promise<boolean> {
    this.host.assertStarted();
    if (query.taskKinds.length === 0) return false;
    return this.host.coordinator.withOwnedShardTransaction(query.shardId, async client => {
      const conditions = [
        'history_shard_id = $1',
        'temporal_task_id = $2',
        'task_kind = ANY($3::text[])',
        "state IN ('queued', 'leased')",
      ];
      const values: Array<string | number | string[]> = [query.shardId, query.taskId, query.taskKinds];
      if (query.fireTime !== undefined) {
        values.push(query.fireTime);
        conditions.push(`available_at = $${values.length}`);
      }
      const result = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', task_token = NULL,
          lease_owner = NULL, lease_until = NULL WHERE ${conditions.join(' AND ')} RETURNING *`, values);
      for (const row of result.rows) {
        if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
          await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
        }
      }
      return result.rows.length > 0;
    });
  }
}
