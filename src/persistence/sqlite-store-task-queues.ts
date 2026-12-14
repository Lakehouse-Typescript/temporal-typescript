/**
 * Task queue state: queue statistics (synchronous and async), configuration and rate-limit buckets,
 * queued-task counts, sticky task queue maintenance, the matching task outbox, and task queue
 * metric events.
 *
 * Invariants: mutations run in a transaction, after assertNamespaceCanProgress where they change
 * workflow tasks. The matching task outbox is maintained by triggers that the schema component
 * creates or drops; outbox complete and retry match the row's revision. Old metric events are
 * pruned at most once a minute, tracked in lastTaskQueueMetricCleanupAt.
 */
import { temporal } from '../temporal-proto.js';
import {
  type LeasedTask,
  type MatchingTaskOutboxRecord,
  type MatchingTaskSnapshot,
  type NewTask,
  type WorkflowKey,
  type WorkflowRecord,
  parseMatchingTaskSnapshotCursor,
  type WorkflowHistoryLimitExceededError,
} from '../domain.js';
import {
  type AsyncTaskEligibility,
  type TaskQueueStatsRecord,
  asyncTaskStartTransactionContext,
  type TaskQueueConfigRecord,
  type StaleStickyWorkflowTaskPage,
  type StickyWorkflowTaskFallbackResult,
} from './store.js';
import { decodeStaleStickyWorkflowTaskCursor, encodeStaleStickyWorkflowTaskCursor } from './sticky-workflow-task-cursor.js';
import { type TaskRow, leasedTask, type WorkflowRow, workflowRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface MatchingTaskOutboxRow {
  task_id: string;
  revision: number;
  attempts: number;
  payload_json: string;
}

export interface TaskQueueConfigRow {
  namespace_id: string;
  task_queue: string;
  task_queue_type: number;
  config_json: string;
  updated_at: number;
}

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteTaskQueueStoreHost = Pick<SQLiteEventStoreHost,
  'eventStore' | 'db' | 'localClusterName' | 'getWorkflow' | 'invalidateTasksInsideTransaction'
  | 'withAsyncSqliteTransaction' | 'queueNamespaceReplicationInsideTransaction'
  | 'queueWorkflowReplicationInsideTransaction' | 'assertNamespaceCanProgress'
  | 'clearStickyTaskQueueInsideTransaction' | 'updateStickyTaskQueueInsideTransaction'
  | 'appendHistoryInsideTransaction'
>;

export class SQLiteTaskQueueStore {
  private lastTaskQueueMetricCleanupAt: number | undefined;

  constructor(private readonly host: SQLiteTaskQueueStoreHost) {}

  private cleanupTaskQueueMetricEvents(now: number, retentionMs = 5 * 60_000): void {
    if (this.lastTaskQueueMetricCleanupAt !== undefined && now - this.lastTaskQueueMetricCleanupAt < 60_000) return;
    this.host.db.prepare('DELETE FROM task_queue_metric_events WHERE event_time < ?')
      .run(now - Math.max(5 * 60_000, retentionMs));
    this.lastTaskQueueMetricCleanupAt = now;
  }

  claimMatchingTaskOutbox(now: number, leaseMs: number, limit: number): MatchingTaskOutboxRecord[] {
    return this.host.db.transaction(() => {
      const rows = this.host.db.prepare(`SELECT * FROM matching_task_outbox
        WHERE sent_revision < revision AND available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)
        ORDER BY available_at, task_id LIMIT ?`).all(now, now, Math.max(1, Math.min(500, limit))) as MatchingTaskOutboxRow[];
      const claim = this.host.db.prepare(`UPDATE matching_task_outbox SET lease_until = ?
        WHERE task_id = ? AND revision = ? AND sent_revision < revision
          AND (lease_until IS NULL OR lease_until <= ?)`);
      const leaseUntil = now + leaseMs;
      const items: MatchingTaskOutboxRecord[] = [];
      for (const row of rows) {
        if (claim.run(leaseUntil, row.task_id, row.revision, now).changes !== 1) continue;
        items.push({
          snapshot: { ...JSON.parse(row.payload_json), revision: row.revision } as MatchingTaskSnapshot,
          attempts: row.attempts,
          leaseUntil,
        });
      }
      return items;
    })();
  }

  listMatchingTaskOutboxSnapshots(afterTaskId: string, limit: number): MatchingTaskSnapshot[] {
    const cursor = parseMatchingTaskSnapshotCursor(afterTaskId);
    if (afterTaskId && !cursor) throw new Error('Matching task snapshot cursor is invalid');
    const temporalTaskId = cursor?.temporalTaskId ?? '0';
    const taskId = cursor?.taskId ?? '';
    const temporalTaskIdExpression = `CAST(COALESCE(json_extract(payload_json, '$.temporalTaskId'), '0') AS INTEGER)`;
    const rows = this.host.db.prepare(`SELECT task_id, revision, payload_json FROM matching_task_outbox
      WHERE ${temporalTaskIdExpression} > CAST(? AS INTEGER)
        OR (${temporalTaskIdExpression} = CAST(? AS INTEGER) AND task_id > ?)
      ORDER BY ${temporalTaskIdExpression}, task_id LIMIT ?`)
      .all(temporalTaskId, temporalTaskId, taskId, Math.max(1, Math.min(5000, limit))) as Array<{
        task_id: string;
        revision: number;
        payload_json: string;
      }>;
    return rows.map(row => ({ ...JSON.parse(row.payload_json), revision: row.revision } as MatchingTaskSnapshot));
  }

  completeMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, undeliverableError?: string): boolean {
    return this.host.db.prepare(`UPDATE matching_task_outbox SET sent_revision = MAX(sent_revision, ?),
      lease_until = NULL, last_error = ? WHERE task_id = ? AND revision >= ? AND lease_until = ?
        AND sent_revision < revision`)
      .run(revision, undeliverableError?.slice(0, 2000) ?? null, taskId, revision, leaseUntil).changes > 0;
  }

  retryMatchingTaskOutbox(taskId: string, revision: number, leaseUntil: number, availableAt: number, error: string): boolean {
    return this.host.db.prepare(`UPDATE matching_task_outbox SET attempts = attempts + 1, available_at = ?,
      lease_until = NULL, last_error = ? WHERE task_id = ? AND revision = ? AND lease_until = ?
        AND sent_revision < revision`)
      .run(availableAt, error.slice(0, 2000), taskId, revision, leaseUntil).changes > 0;
  }

  getTaskQueueStats(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
  ): import('./store.js').TaskQueueStatsRecord {
    const priorities = Object.values(this.getTaskQueueStatsByPriority(namespaceId, taskQueue, kinds, now, windowMs));
    return priorities.reduce((total, stats) => ({
      approximateBacklogCount: total.approximateBacklogCount + stats.approximateBacklogCount,
      approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, stats.approximateBacklogAgeMs),
      tasksAddRate: total.tasksAddRate + stats.tasksAddRate,
      tasksDispatchRate: total.tasksDispatchRate + stats.tasksDispatchRate,
    }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
  }

  getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: import('./store.js').TaskEligibility,
  ): Record<number, import('./store.js').TaskQueueStatsRecord> {
    if (kinds.length === 0) return {};
    const safeWindowMs = Math.max(1, windowMs);
    if (eligibility) {
      const getStats = this.host.db.transaction(() =>
        this.getEligibleTaskQueueStatsByPriority(namespaceId, taskQueue, kinds, now, safeWindowMs, eligibility));
      return getStats();
    }
    const kindPlaceholders = kinds.map(() => '?').join(', ');
    const backlog = this.host.db.prepare(`SELECT priority_key,
        SUM(CASE WHEN (state = 'queued' AND available_at <= ?) OR
          (state = 'leased' AND lease_until <= ? AND available_at <= ?
            AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)) THEN 1 ELSE 0 END) AS backlog_count,
        MIN(CASE WHEN (state = 'queued' AND available_at <= ?) OR
          (state = 'leased' AND lease_until <= ? AND available_at <= ?
            AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)) THEN created_at END) AS oldest_backlog_at
      FROM tasks
      WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${kindPlaceholders})
      GROUP BY priority_key`)
      .all(now, now, now, now, now, now, namespaceId, taskQueue, ...kinds) as Array<{
        priority_key: number;
        backlog_count: number | null;
        oldest_backlog_at: number | null;
      }>;
    const taskQueueTypes = [...new Set(kinds.map(kind => {
      if (kind === 'workflow' || kind === 'workflow-query') return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
      if (kind === 'activity') return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
      if (kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback') {
        return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
      }
      return undefined;
    }).filter((type): type is number => type !== undefined))];
    const results = new Map<number, import('./store.js').TaskQueueStatsRecord>();
    for (const row of backlog) {
      if ((row.backlog_count ?? 0) > 0) results.set(row.priority_key, {
        approximateBacklogCount: row.backlog_count ?? 0,
        approximateBacklogAgeMs: row.oldest_backlog_at === null ? 0 : Math.max(0, now - row.oldest_backlog_at),
        tasksAddRate: 0,
        tasksDispatchRate: 0,
      });
    }
    if (taskQueueTypes.length === 0) return Object.fromEntries(results);
    const typePlaceholders = taskQueueTypes.map(() => '?').join(', ');
    this.cleanupTaskQueueMetricEvents(now, safeWindowMs);
    const rates = this.host.db.prepare(`SELECT priority_key,
        SUM(CASE WHEN event_type = 'add' THEN 1 ELSE 0 END) AS tasks_added,
        SUM(CASE WHEN event_type = 'dispatch' THEN 1 ELSE 0 END) AS tasks_dispatched
      FROM task_queue_metric_events
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type IN (${typePlaceholders})
        AND event_time >= ? AND event_time <= ?
      GROUP BY priority_key`)
      .all(namespaceId, taskQueue, ...taskQueueTypes, now - safeWindowMs, now) as Array<{
        priority_key: number;
        tasks_added: number | null;
        tasks_dispatched: number | null;
      }>;
    for (const row of rates) {
      const current = results.get(row.priority_key) ?? {
        approximateBacklogCount: 0,
        approximateBacklogAgeMs: 0,
        tasksAddRate: 0,
        tasksDispatchRate: 0,
      };
      results.set(row.priority_key, {
        ...current,
        tasksAddRate: (row.tasks_added ?? 0) * 1000 / safeWindowMs,
        tasksDispatchRate: (row.tasks_dispatched ?? 0) * 1000 / safeWindowMs,
      });
    }
    return Object.fromEntries(results);
  }

  async getTaskQueueStatsByPriorityAsync(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: AsyncTaskEligibility,
  ): Promise<Record<number, TaskQueueStatsRecord>> {
    if (!eligibility) return this.getTaskQueueStatsByPriority(namespaceId, taskQueue, kinds, now, windowMs);
    if (kinds.length === 0) return {};
    const safeWindowMs = Math.max(1, windowMs);
    return this.host.withAsyncSqliteTransaction(async () => {
      const kindPlaceholders = kinds.map(() => '?').join(', ');
      const taskQueueTypes = [...new Set(kinds.map(kind => {
        if (kind === 'workflow' || kind === 'workflow-query') return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
        if (kind === 'activity') return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
        if (kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback') {
          return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
        }
        return undefined;
      }).filter((type): type is number => type !== undefined))];
      if (taskQueueTypes.length === 0) return {};

      const results = new Map<number, TaskQueueStatsRecord>();
      const getStats = (priorityKey: number): TaskQueueStatsRecord => {
        const current = results.get(priorityKey) ?? {
          approximateBacklogCount: 0,
          approximateBacklogAgeMs: 0,
          tasksAddRate: 0,
          tasksDispatchRate: 0,
        };
        results.set(priorityKey, current);
        return current;
      };
      const eligibleTaskIds = new Map<string, boolean>();
      const transaction = asyncTaskStartTransactionContext(this.host.eventStore);
      const isEligible = async (row: TaskRow): Promise<boolean> => {
        const cached = eligibleTaskIds.get(row.id);
        if (cached !== undefined) return cached;
        const task = this.taskForQueueStats(row, now);
        const workflow = task ? this.host.getWorkflow(task) : undefined;
        const eligible = Boolean(task && workflow && await eligibility(task, workflow, transaction));
        eligibleTaskIds.set(row.id, eligible);
        return eligible;
      };
      const queueTasks = this.host.db.prepare(`SELECT * FROM tasks
        WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${kindPlaceholders})
          AND ((state = 'queued' AND available_at <= ?) OR
            (state = 'leased' AND lease_until <= ? AND available_at <= ?
              AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))`);
      for (const row of queueTasks.iterate(namespaceId, taskQueue, ...kinds, now, now, now) as IterableIterator<TaskRow>) {
        if (!await isEligible(row)) continue;
        const stats = getStats(row.priority_key);
        stats.approximateBacklogCount++;
        stats.approximateBacklogAgeMs = Math.max(stats.approximateBacklogAgeMs, now - row.created_at);
      }

      this.cleanupTaskQueueMetricEvents(now, windowMs);
      const eventRows = this.host.db.prepare(`SELECT metric.priority_key AS metric_priority_key,
          metric.event_type AS metric_event_type, task.*
        FROM task_queue_metric_events AS metric
        JOIN tasks AS task ON task.id = metric.task_id
        WHERE metric.namespace_id = ? AND metric.task_queue = ? AND metric.task_queue_type IN (${taskQueueTypes.map(() => '?').join(', ')})
          AND metric.event_time >= ? AND metric.event_time <= ?`);
      for (const row of eventRows.iterate(namespaceId, taskQueue, ...taskQueueTypes, now - safeWindowMs, now) as IterableIterator<
        TaskRow & { metric_priority_key: number; metric_event_type: 'add' | 'dispatch' }
      >) {
        if (!await isEligible(row)) continue;
        const stats = getStats(row.metric_priority_key);
        if (row.metric_event_type === 'add') stats.tasksAddRate += 1000 / safeWindowMs;
        else stats.tasksDispatchRate += 1000 / safeWindowMs;
      }
      return Object.fromEntries(results);
    });
  }

  private getEligibleTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility: import('./store.js').TaskEligibility,
  ): Record<number, import('./store.js').TaskQueueStatsRecord> {
    const kindPlaceholders = kinds.map(() => '?').join(', ');
    const taskQueueTypes = [...new Set(kinds.map(kind => {
      if (kind === 'workflow' || kind === 'workflow-query') return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
      if (kind === 'activity') return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
      if (kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback') {
        return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
      }
      return undefined;
    }).filter((type): type is number => type !== undefined))];
    if (taskQueueTypes.length === 0) return {};

    const results = new Map<number, import('./store.js').TaskQueueStatsRecord>();
    const getStats = (priorityKey: number) => {
      const current = results.get(priorityKey) ?? {
        approximateBacklogCount: 0,
        approximateBacklogAgeMs: 0,
        tasksAddRate: 0,
        tasksDispatchRate: 0,
      };
      results.set(priorityKey, current);
      return current;
    };
    const eligibleTaskIds = new Map<string, boolean>();
    const isEligible = (row: TaskRow): boolean => {
      const cached = eligibleTaskIds.get(row.id);
      if (cached !== undefined) return cached;
      const task = this.taskForQueueStats(row, now);
      const workflow = task ? this.host.getWorkflow(task) : undefined;
      const eligible = Boolean(task && workflow && eligibility(task, workflow, this.host.eventStore));
      eligibleTaskIds.set(row.id, eligible);
      return eligible;
    };
    const queueTasks = this.host.db.prepare(`SELECT * FROM tasks
      WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${kindPlaceholders})
        AND ((state = 'queued' AND available_at <= ?) OR
          (state = 'leased' AND lease_until <= ? AND available_at <= ?
            AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))`);
    for (const row of queueTasks.iterate(namespaceId, taskQueue, ...kinds, now, now, now) as IterableIterator<TaskRow>) {
      if (!isEligible(row)) continue;
      const stats = getStats(row.priority_key);
      stats.approximateBacklogCount++;
      stats.approximateBacklogAgeMs = Math.max(stats.approximateBacklogAgeMs, now - row.created_at);
    }

    this.cleanupTaskQueueMetricEvents(now, windowMs);
    const eventRows = this.host.db.prepare(`SELECT metric.priority_key AS metric_priority_key,
        metric.event_type AS metric_event_type, task.*
      FROM task_queue_metric_events AS metric
      JOIN tasks AS task ON task.id = metric.task_id
      WHERE metric.namespace_id = ? AND metric.task_queue = ? AND metric.task_queue_type IN (${taskQueueTypes.map(() => '?').join(', ')})
        AND metric.event_time >= ? AND metric.event_time <= ?`);
    for (const row of eventRows.iterate(namespaceId, taskQueue, ...taskQueueTypes, now - windowMs, now) as IterableIterator<
      TaskRow & { metric_priority_key: number; metric_event_type: 'add' | 'dispatch' }
    >) {
      if (!isEligible(row)) continue;
      const stats = getStats(row.metric_priority_key);
      if (row.metric_event_type === 'add') stats.tasksAddRate += 1000 / windowMs;
      else stats.tasksDispatchRate += 1000 / windowMs;
    }
    return Object.fromEntries(results);
  }

  private taskForQueueStats(row: TaskRow, now: number): LeasedTask | undefined {
    return leasedTask({
      ...row,
      task_token: row.task_token ?? 'queue-stats',
      lease_owner: row.lease_owner ?? 'queue-stats',
      lease_until: row.lease_until ?? now + 1,
    });
  }

  recordTaskQueueMetricEvent(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    eventType: 'add' | 'dispatch',
    eventTime: number,
    priorityKey = 3,
    taskId?: string,
  ): void {
    if (!taskQueue) return;
    const taskQueueType = kind === 'workflow' || kind === 'workflow-query'
      ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW
      : kind === 'activity'
        ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY
        : kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback'
          ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS
          : undefined;
    if (taskQueueType === undefined) return;
    this.cleanupTaskQueueMetricEvents(eventTime);
    this.host.db.prepare(`INSERT INTO task_queue_metric_events(namespace_id, task_queue, task_queue_type,
        priority_key, event_type, event_time, task_id)
      VALUES (?, ?, ?, ?, ?, ?, ?)`)
      .run(namespaceId, taskQueue, taskQueueType, priorityKey, eventType, eventTime, taskId ?? null);
  }

  getTaskQueueConfig(namespaceId: string, taskQueue: string, taskQueueType: number): TaskQueueConfigRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM task_queue_configs
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`)
      .get(namespaceId, taskQueue, taskQueueType) as TaskQueueConfigRow | undefined;
    return row ? {
      namespaceId: row.namespace_id,
      taskQueue: row.task_queue,
      taskQueueType: row.task_queue_type,
      config: JSON.parse(row.config_json) as Record<string, unknown>,
      updatedAt: row.updated_at,
    } : undefined;
  }

  setTaskQueueConfig(record: TaskQueueConfigRecord): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(record.namespaceId);
      this.host.db.prepare(`INSERT INTO task_queue_configs(namespace_id, task_queue, task_queue_type, config_json, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, task_queue, task_queue_type) DO UPDATE SET
          config_json = excluded.config_json, updated_at = excluded.updated_at`)
        .run(record.namespaceId, record.taskQueue, record.taskQueueType, JSON.stringify(record.config), record.updatedAt);
      this.host.queueNamespaceReplicationInsideTransaction(record.namespaceId);
    })();
  }

  countQueuedTasks(namespaceId: string, taskQueue: string, kind: NewTask['kind']): number {
    const row = this.host.db.prepare(`
      SELECT COUNT(*) AS count FROM tasks
      WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ? AND state = 'queued'
    `).get(namespaceId, taskQueue, kind) as { count: number };
    return row.count;
  }

  hasQueuedWorkflowTask(key: WorkflowKey): boolean {
    const row = this.host.db.prepare(`
      SELECT 1 FROM tasks
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND task_kind = 'workflow' AND state = 'queued'
      LIMIT 1
    `).get(key.namespaceId, key.workflowId, key.runId);
    return row !== undefined;
  }

  clearWorkflowStickyTaskQueue(key: WorkflowKey): boolean {
    const transaction = this.host.db.transaction(() => this.host.clearStickyTaskQueueInsideTransaction(key));
    return transaction();
  }

  clearStaleStickyWorkflowTasks(
    namespaceId: string,
    taskQueue: string,
    shouldRedirect: (workflow: WorkflowRecord) => boolean,
  ): number {
    const transaction = this.host.db.transaction(() => {
      const rows = this.host.db.prepare(`SELECT execution.* FROM workflow_executions AS execution
        WHERE execution.namespace_id = ? AND execution.task_queue = ? AND execution.sticky_task_queue <> ''
          AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = execution.namespace_id
            AND tasks.workflow_id = execution.workflow_id AND tasks.run_id = execution.run_id
            AND tasks.task_kind = 'workflow' AND tasks.task_queue = execution.sticky_task_queue
            AND tasks.state = 'queued')
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = execution.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)`)
        .all(namespaceId, taskQueue, this.host.localClusterName) as WorkflowRow[];
      let redirected = 0;
      for (const row of rows) {
        const workflow = workflowRecord(row);
        if (shouldRedirect(workflow) && this.host.clearStickyTaskQueueInsideTransaction(workflow)) redirected++;
      }
      return redirected;
    });
    return transaction();
  }

  listStaleStickyWorkflowTasks(namespaceId: string, taskQueue: string): WorkflowRecord[] {
    const rows = this.host.db.prepare(`SELECT execution.* FROM workflow_executions AS execution
      WHERE execution.namespace_id = ? AND execution.task_queue = ? AND execution.sticky_task_queue <> ''
        AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = execution.namespace_id
          AND tasks.workflow_id = execution.workflow_id AND tasks.run_id = execution.run_id
          AND tasks.task_kind = 'workflow' AND tasks.task_queue = execution.sticky_task_queue
          AND tasks.state = 'queued')
        AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = execution.namespace_id
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)`)
      .all(namespaceId, taskQueue, this.host.localClusterName) as WorkflowRow[];
    return rows.map(workflowRecord);
  }

  listStaleStickyWorkflowTasksPage(
    namespaceId: string,
    taskQueue: string,
    pageSize: number,
    pageToken?: string,
  ): StaleStickyWorkflowTaskPage {
    if (!taskQueue) return { records: [] };
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new RangeError('Stale sticky workflow page size must be between 1 and 1000');
    }
    const cursor = decodeStaleStickyWorkflowTaskCursor(pageToken, namespaceId, taskQueue);
    const rows = this.host.db.prepare(`SELECT execution.* FROM workflow_executions AS execution
      WHERE execution.namespace_id = ? AND execution.task_queue = ? AND execution.sticky_task_queue <> ''
        ${cursor ? 'AND (execution.workflow_id, execution.run_id) > (?, ?)' : ''}
        AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = execution.namespace_id
          AND tasks.workflow_id = execution.workflow_id AND tasks.run_id = execution.run_id
          AND tasks.task_kind = 'workflow' AND tasks.task_queue = execution.sticky_task_queue
          AND tasks.state = 'queued')
        AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = execution.namespace_id
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
      ORDER BY execution.workflow_id, execution.run_id LIMIT ?`)
      .all(namespaceId, taskQueue, ...(cursor ? [cursor.workflowId, cursor.runId] : []),
        this.host.localClusterName, pageSize + 1) as WorkflowRow[];
    const records = rows.slice(0, pageSize).map(workflowRecord);
    const last = rows[pageSize - 1];
    return {
      records,
      ...(rows.length > pageSize && last ? {
        nextPageToken: encodeStaleStickyWorkflowTaskCursor(namespaceId, taskQueue, {
          workflowId: last.workflow_id,
          runId: last.run_id,
        }),
      } : {}),
    };
  }

  clearStaleStickyWorkflowTask(key: WorkflowKey, expectedStickyTaskQueue: string): boolean {
    if (!expectedStickyTaskQueue) return false;
    return this.host.db.transaction(() => {
      const queued = this.host.db.prepare(`SELECT 1 FROM workflow_executions AS execution
        WHERE execution.namespace_id = ? AND execution.workflow_id = ? AND execution.run_id = ?
          AND execution.sticky_task_queue = ?
          AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = execution.namespace_id
            AND tasks.workflow_id = execution.workflow_id AND tasks.run_id = execution.run_id
            AND tasks.task_kind = 'workflow' AND tasks.task_queue = execution.sticky_task_queue
            AND tasks.state = 'queued')
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = execution.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)`)
        .get(key.namespaceId, key.workflowId, key.runId, expectedStickyTaskQueue, this.host.localClusterName);
      if (!queued) return false;
      return this.host.clearStickyTaskQueueInsideTransaction(key, expectedStickyTaskQueue);
    })();
  }

  shutdownWorkerStickyTaskQueue(namespaceId: string, stickyTaskQueue: string): number {
    if (!stickyTaskQueue) return 0;
    const transaction = this.host.db.transaction(() => {
      const executions = this.host.db.prepare(`SELECT workflow_id, run_id FROM workflow_executions
        WHERE namespace_id = ? AND sticky_task_queue = ?`).all(namespaceId, stickyTaskQueue) as Array<{ workflow_id: string; run_id: string }>;
      let cleared = 0;
      for (const execution of executions) {
        if (this.host.clearStickyTaskQueueInsideTransaction({ namespaceId, workflowId: execution.workflow_id, runId: execution.run_id }, stickyTaskQueue)) cleared++;
      }
      return cleared;
    });
    return transaction();
  }

  rescheduleSessionWorkerLossTimeouts(namespaceId: string, workerQueue: string, availableAt: number): number {
    if (!workerQueue) return 0;
    const transaction = this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const updated = this.host.db.prepare(`UPDATE tasks SET available_at = ?
        WHERE namespace_id = ? AND task_kind = 'timeout' AND timeout_type = 'session-worker-loss'
          AND state = 'queued' AND EXISTS (
            SELECT 1 FROM workflow_executions AS execution
            WHERE execution.namespace_id = tasks.namespace_id AND execution.workflow_id = tasks.workflow_id
              AND execution.run_id = tasks.run_id AND execution.sticky_task_queue = ?
          ) RETURNING workflow_id, run_id`)
        .all(availableAt, namespaceId, workerQueue) as Array<{ workflow_id: string; run_id: string }>;
      const workflows = new Map(updated.map(workflow => [`${workflow.workflow_id}\u0000${workflow.run_id}`, workflow]));
      for (const workflow of workflows.values()) this.host.queueWorkflowReplicationInsideTransaction({
        namespaceId,
        workflowId: workflow.workflow_id,
        runId: workflow.run_id,
      });
      return updated.length;
    });
    return transaction();
  }

  fallbackStickyWorkflowTask(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    expectedNextEventId: number,
    events: Uint8Array[],
    retryTask: NewTask,
  ): StickyWorkflowTaskFallbackResult {
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const transaction = this.host.db.transaction(() => {
      const timeout = this.host.db.prepare(`SELECT id FROM tasks WHERE task_token = ? AND state = 'leased'
          AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'timeout'
          AND scheduled_event_id = ? AND timeout_type = 'workflow-sticky-schedule-to-start'`)
        .get(taskToken, key.namespaceId, key.workflowId, key.runId, scheduledEventId);
      if (!timeout) return 'stale' as const;
      const namespaceProgress = this.host.assertNamespaceCanProgress(key.namespaceId);
      const workflow = this.host.getWorkflow(key);
      if (!workflow || (workflow.status !== 'running' && workflow.status !== 'paused')) return 'stale' as const;
      if (workflow.nextEventId !== expectedNextEventId) return 'retry' as const;
      if (!workflow.stickyTaskQueue) return 'stale' as const;
      const queued = this.host.db.prepare(`SELECT id FROM tasks WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND task_kind = 'workflow' AND scheduled_event_id = ? AND task_queue = ? AND state = 'queued' LIMIT 1`)
        .get(key.namespaceId, key.workflowId, key.runId, scheduledEventId, workflow.stickyTaskQueue);
      if (!queued) return 'stale' as const;
      this.host.updateStickyTaskQueueInsideTransaction(key, null);
      historyLimitExceeded = this.host.appendHistoryInsideTransaction(
        key, events, [retryTask], undefined, undefined, undefined, undefined, { namespaceProgress },
      );
      this.host.invalidateTasksInsideTransaction(key, {
        kind: 'workflow', scheduledEventId, includeQueued: true,
      });
      return 'requeued' as const;
    }).immediate();
    if (historyLimitExceeded) throw historyLimitExceeded;
    return transaction;
  }

  taskQueueRateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
  ): { tokens: number; updatedAt: number } {
    const row = this.host.db.prepare(`SELECT tokens, updated_at FROM task_queue_rate_limit_buckets
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket_scope = ? AND fairness_key = ?`)
      .get(namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey) as { tokens: number; updated_at: number } | undefined;
    const capacity = Math.max(1, requestsPerSecond);
    if (!row) return { tokens: requestsPerSecond === 0 ? 0 : capacity, updatedAt: now };
    const updatedAt = Math.max(now, row.updated_at);
    const replenished = row.tokens + Math.max(0, now - row.updated_at) / 1000 * requestsPerSecond;
    return { tokens: requestsPerSecond === 0 ? 0 : Math.min(capacity, replenished), updatedAt };
  }

  consumeTaskQueueRateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    state: { tokens: number; updatedAt: number },
    now: number,
  ): void {
    this.host.db.prepare(`INSERT INTO task_queue_rate_limit_buckets
      (namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key, tokens, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      DO UPDATE SET tokens = excluded.tokens, updated_at = excluded.updated_at`)
      .run(namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey,
        Math.max(0, state.tokens - 1), Math.max(now, state.updatedAt));
  }
}
