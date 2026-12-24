/**
 * Task queue state: queue statistics, configuration and rate-limit buckets, queued-task counts,
 * sticky task queue maintenance, the matching task outbox, and task priority resolution for new
 * tasks.
 *
 * Invariants:
 * - Sticky maintenance that touches several workflows selects candidates first, then runs in
 *   withActiveShardLeasesTransaction for their shards after assertNamespaceCanProgress;
 *   single-workflow changes run in withOwnedWorkflowTransaction.
 * - The matching task outbox is written by database triggers when they are enabled
 *   (host.matchingTaskOutboxTriggersEnabled); otherwise writeMatchingTaskSnapshot writes it from
 *   the caller's transaction. Claims only take rows of shards this host leases, with FOR UPDATE
 *   SKIP LOCKED and a lease; complete and retry match the row's revision.
 * - Rate buckets and metric events are updated inside the caller's transaction (taskPriority,
 *   consumeTaskQueueRateBucketInsideTransaction, recordTaskQueueMetricEvent).
 */
import type { PoolClient } from 'pg';
import {
  type WorkflowHistoryLimitExceededError,
  parseMatchingTaskSnapshotCursor,
  type MatchingTaskOutboxRecord,
  type MatchingTaskKind,
  type MatchingTaskSnapshot,
  type NewTask,
  type WorkflowKey,
  type WorkflowRecord,
} from '../domain.js';
import { eventAttributes } from '../history/events.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { matchingTaskFairnessWeight } from '../matching/matching-task-store.js';
import { withPostgresTransaction } from './postgres.js';
import type {
  TaskQueueStatsRecord,
  TaskQueueConfigRecord,
  StickyWorkflowTaskFallbackResult,
  StaleStickyWorkflowTaskPage,
  AsyncTaskEligibility,
} from './store.js';
import { decodeStaleStickyWorkflowTaskCursor, encodeStaleStickyWorkflowTaskCursor } from './sticky-workflow-task-cursor.js';
import {
  type TaskRow,
  jsonValue,
  priorityValues,
  type WorkflowRow,
  workflowRecord,
  leasedTask,
  type TaskQueueRateBucketState,
  matchingKinds,
} from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

const taskQueueMetricCleanupBatchSize = 1_000;

export interface MatchingTaskOutboxRow {
  task_id: string;
  revision: string | number;
  payload_json: Omit<MatchingTaskSnapshot, 'revision'>;
  attempts: number;
}

export function taskSnapshot(row: TaskRow, state = row.state): MatchingTaskSnapshot {
  const snapshot: MatchingTaskSnapshot = {
    id: row.id,
    temporalTaskId: String(row.temporal_task_id),
    historyShardId: Number(row.history_shard_id),
    namespaceId: row.namespace_id,
    pollNamespaceId: row.poll_namespace_id,
    workflowId: row.workflow_id,
    runId: row.run_id,
    kind: row.task_kind as MatchingTaskKind,
    taskQueue: row.task_queue,
    scheduledEventId: Number(row.scheduled_event_id),
    availableAt: Number(row.available_at),
    attempt: Number(row.attempt),
    priorityKey: Number(row.priority_key),
    fairnessKey: row.fairness_key,
    fairnessWeight: Number(row.fairness_weight),
    createdAt: Number(row.created_at),
    state,
    revision: 1,
    versioningRevisionNumber: Number(row.versioning_revision_number),
  };
  if (row.task_token !== null) snapshot.taskToken = row.task_token;
  if (row.lease_owner !== null) snapshot.leaseOwner = row.lease_owner;
  if (row.lease_until !== null) snapshot.leaseUntil = Number(row.lease_until);
  if (row.started_event_id !== null) snapshot.startedEventId = Number(row.started_event_id);
  if (row.timeout_type !== null) snapshot.timeoutType = row.timeout_type;
  if (row.trigger_event_id !== null) snapshot.triggerEventId = Number(row.trigger_event_id);
  if (row.query_id !== null) snapshot.queryId = row.query_id;
  if (row.callback_delivery_id !== null) snapshot.callbackDeliveryId = row.callback_delivery_id;
  if (row.callback_delivery_attempt !== null) snapshot.callbackDeliveryAttempt = row.callback_delivery_attempt;
  return snapshot;
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresTaskQueueStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'localClusterName' | 'matchingTaskOutboxEnabled' | 'matchingTaskOutboxTriggersEnabled'
  | 'coordinator' | 'pool' | 'appendHistoryInsideTransaction' | 'queueNamespaceReplicationInsideTransaction'
  | 'queueWorkflowReplicationInsideTransaction' | 'invalidateTasksInsideTransaction'
  | 'updateStickyTaskQueueInsideTransaction' | 'taskStartTransactionContext' | 'insertTasks'
  | 'assertNamespaceCanProgress' | 'withOwnedWorkflowTransaction' | 'withOwnedWorkflowKeysTransaction'
  | 'assertStarted'
>;

export class PostgresTaskQueueStore {
  private lastTaskQueueMetricCleanupAt = 0;

  constructor(private readonly host: PostgresTaskQueueStoreHost) {}

  async getTaskQueueStats(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
  ): Promise<TaskQueueStatsRecord> {
    const priorities = Object.values(await this.getTaskQueueStatsByPriority(namespaceId, taskQueue, kinds, now, windowMs));
    return priorities.reduce((total, stats) => ({
      approximateBacklogCount: total.approximateBacklogCount + stats.approximateBacklogCount,
      approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, stats.approximateBacklogAgeMs),
      tasksAddRate: total.tasksAddRate + stats.tasksAddRate,
      tasksDispatchRate: total.tasksDispatchRate + stats.tasksDispatchRate,
    }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
  }

  async getTaskQueueConfig(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<TaskQueueConfigRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; task_queue: string; task_queue_type: number; config_json: unknown; updated_at: string | number;
    }>(`SELECT * FROM task_queue_configs WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3`,
    [namespaceId, taskQueue, taskQueueType]);
    const row = result.rows[0];
    return row ? {
      namespaceId: row.namespace_id,
      taskQueue: row.task_queue,
      taskQueueType: Number(row.task_queue_type),
      config: jsonValue(row.config_json as string | Record<string, unknown>),
      updatedAt: Number(row.updated_at),
    } : undefined;
  }

  async setTaskQueueConfig(record: TaskQueueConfigRecord): Promise<void> {
    this.host.assertStarted();
    await withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, record.namespaceId);
      await client.query(`INSERT INTO task_queue_configs(namespace_id, task_queue, task_queue_type, config_json, updated_at)
        VALUES ($1, $2, $3, $4::jsonb, $5)
        ON CONFLICT(namespace_id, task_queue, task_queue_type) DO UPDATE SET
          config_json = EXCLUDED.config_json, updated_at = EXCLUDED.updated_at`,
      [record.namespaceId, record.taskQueue, record.taskQueueType, JSON.stringify(record.config), record.updatedAt]);
      await this.host.queueNamespaceReplicationInsideTransaction(client, record.namespaceId);
    });
  }

  async countQueuedTasks(namespaceId: string, taskQueue: string, kind: NewTask['kind']): Promise<number> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ count: string | number }>(`SELECT COUNT(*) AS count FROM tasks
      WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = $3 AND state = 'queued'`,
    [namespaceId, taskQueue, kind]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async hasQueuedWorkflowTask(key: WorkflowKey): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`SELECT 1 FROM tasks
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND task_kind = 'workflow' AND state = 'queued'
      LIMIT 1`, [key.namespaceId, key.workflowId, key.runId]);
    return result.rows.length > 0;
  }

  async enqueueTask(task: NewTask): Promise<string> {
    this.host.assertStarted();
    return this.host.withOwnedWorkflowTransaction(task, async client => {
      await this.host.assertNamespaceCanProgress(client, task.namespaceId);
      const workflow = await client.query<{
        priority_key: string | number; fairness_key: string; fairness_weight: string | number;
      }>(`SELECT priority_key, fairness_key, fairness_weight FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [task.namespaceId, task.workflowId, task.runId]);
      const ids = await this.host.insertTasks(client, [task], workflow.rows[0]
        ? priorityValues(workflow.rows[0]) : priorityValues(undefined));
      if (!ids[0]) throw new Error('Task insert did not return its generated ID');
      await this.host.queueWorkflowReplicationInsideTransaction(client, task);
      return ids[0];
    });
  }

  async clearWorkflowStickyTaskQueue(key: WorkflowKey): Promise<boolean> {
    this.host.assertStarted();
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      const execution = await client.query<{ sticky_task_queue: string }>(`SELECT sticky_task_queue FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`, [key.namespaceId, key.workflowId, key.runId]);
      if (!execution.rows[0]?.sticky_task_queue) return false;
      await this.host.updateStickyTaskQueueInsideTransaction(client, key, null);
      return true;
    });
  }

  async listStaleStickyWorkflowTasks(namespaceId: string, taskQueue: string): Promise<WorkflowRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<WorkflowRow>(`SELECT executions.* FROM workflow_executions AS executions
      WHERE executions.namespace_id = $1 AND executions.task_queue = $2 AND executions.sticky_task_queue <> ''
        AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = executions.namespace_id
          AND tasks.workflow_id = executions.workflow_id AND tasks.run_id = executions.run_id
          AND tasks.task_kind = 'workflow' AND tasks.task_queue = executions.sticky_task_queue AND tasks.state = 'queued')
        AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = executions.namespace_id
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $3)`,
    [namespaceId, taskQueue, this.host.localClusterName]);
    return result.rows.map(workflowRecord);
  }

  async listStaleStickyWorkflowTasksPage(
    namespaceId: string,
    taskQueue: string,
    pageSize: number,
    pageToken?: string,
  ): Promise<StaleStickyWorkflowTaskPage> {
    this.host.assertStarted();
    if (!taskQueue) return { records: [] };
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new RangeError('Stale sticky workflow page size must be between 1 and 1000');
    }
    const cursor = decodeStaleStickyWorkflowTaskCursor(pageToken, namespaceId, taskQueue);
    const values: Array<string | number> = [namespaceId, taskQueue];
    const cursorClause = cursor
      ? `AND (executions.workflow_id, executions.run_id) > ($${values.push(cursor.workflowId)}, $${values.push(cursor.runId)})`
      : '';
    values.push(this.host.localClusterName);
    const activeClusterValue = `$${values.length}`;
    values.push(pageSize + 1);
    const pageSizeValue = `$${values.length}`;
    const result = await this.host.pool.query<WorkflowRow>(`SELECT executions.* FROM workflow_executions AS executions
      WHERE executions.namespace_id = $1 AND executions.task_queue = $2 AND executions.sticky_task_queue <> ''
        ${cursorClause}
        AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = executions.namespace_id
          AND tasks.workflow_id = executions.workflow_id AND tasks.run_id = executions.run_id
          AND tasks.task_kind = 'workflow' AND tasks.task_queue = executions.sticky_task_queue AND tasks.state = 'queued')
        AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = executions.namespace_id
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ${activeClusterValue})
      ORDER BY executions.workflow_id, executions.run_id LIMIT ${pageSizeValue}`, values);
    const records = result.rows.slice(0, pageSize).map(workflowRecord);
    const last = result.rows[pageSize - 1];
    return {
      records,
      ...(result.rows.length > pageSize && last ? {
        nextPageToken: encodeStaleStickyWorkflowTaskCursor(namespaceId, taskQueue, {
          workflowId: last.workflow_id,
          runId: last.run_id,
        }),
      } : {}),
    };
  }

  async clearStaleStickyWorkflowTask(key: WorkflowKey, expectedStickyTaskQueue: string): Promise<boolean> {
    this.host.assertStarted();
    if (!expectedStickyTaskQueue) return false;
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      const queued = await client.query(`SELECT 1 FROM workflow_executions AS executions
        WHERE executions.namespace_id = $1 AND executions.workflow_id = $2 AND executions.run_id = $3
          AND executions.sticky_task_queue = $4
          AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = executions.namespace_id
            AND tasks.workflow_id = executions.workflow_id AND tasks.run_id = executions.run_id
            AND tasks.task_kind = 'workflow' AND tasks.task_queue = executions.sticky_task_queue AND tasks.state = 'queued')
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = executions.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $5)`,
      [key.namespaceId, key.workflowId, key.runId, expectedStickyTaskQueue, this.host.localClusterName]);
      if (!queued.rowCount) return false;
      await this.host.updateStickyTaskQueueInsideTransaction(client, key, null);
      return true;
    });
  }

  async clearStaleStickyWorkflowTasks(
    namespaceId: string,
    taskQueue: string,
    shouldRedirect: (workflow: WorkflowRecord) => boolean,
  ): Promise<number> {
    this.host.assertStarted();
    const candidates = await this.host.pool.query<WorkflowRow>(`SELECT executions.* FROM workflow_executions AS executions
        WHERE executions.namespace_id = $1 AND executions.task_queue = $2 AND executions.sticky_task_queue <> ''
          AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = executions.namespace_id
            AND tasks.workflow_id = executions.workflow_id AND tasks.run_id = executions.run_id
            AND tasks.task_kind = 'workflow' AND tasks.task_queue = executions.sticky_task_queue AND tasks.state = 'queued')
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = executions.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $3)`,
    [namespaceId, taskQueue, this.host.localClusterName]);
    const keys = candidates.rows.map(row => ({
      namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
    }));
    if (keys.length === 0) return 0;
    const shardIds = keys.map(key => workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount));
    return this.host.coordinator.withActiveShardLeasesTransaction(shardIds, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      let redirected = 0;
      for (const key of keys) {
        const current = await client.query<WorkflowRow>(`SELECT executions.* FROM workflow_executions AS executions
          WHERE executions.namespace_id = $1 AND executions.workflow_id = $2 AND executions.run_id = $3
            AND executions.task_queue = $4 AND executions.sticky_task_queue <> ''
            AND EXISTS (SELECT 1 FROM tasks WHERE tasks.namespace_id = executions.namespace_id
              AND tasks.workflow_id = executions.workflow_id AND tasks.run_id = executions.run_id
              AND tasks.task_kind = 'workflow' AND tasks.task_queue = executions.sticky_task_queue AND tasks.state = 'queued')
            AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = executions.namespace_id
              AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $5)
          FOR UPDATE OF executions`, [key.namespaceId, key.workflowId, key.runId, taskQueue, this.host.localClusterName]);
        const row = current.rows[0];
        if (!row) continue;
        const workflow = workflowRecord(row);
        if (shouldRedirect(workflow)) {
          await this.host.updateStickyTaskQueueInsideTransaction(client, key, null);
          redirected++;
        }
      }
      return redirected;
    });
  }

  async shutdownWorkerStickyTaskQueue(namespaceId: string, stickyTaskQueue: string): Promise<number> {
    this.host.assertStarted();
    if (!stickyTaskQueue) return 0;
    const candidates = await this.host.pool.query<{ workflow_id: string; run_id: string }>(`SELECT workflow_id, run_id
      FROM workflow_executions WHERE namespace_id = $1 AND sticky_task_queue = $2`,
    [namespaceId, stickyTaskQueue]);
    const keys = candidates.rows.map(row => ({ namespaceId, workflowId: row.workflow_id, runId: row.run_id }));
    if (keys.length === 0) return 0;
    const shardIds = keys.map(key => workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount));
    return this.host.coordinator.withActiveShardLeasesTransaction(shardIds, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      let cleared = 0;
      for (const key of keys) {
        const execution = await client.query(`SELECT 1 FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND sticky_task_queue = $4 FOR UPDATE`,
        [namespaceId, key.workflowId, key.runId, stickyTaskQueue]);
        if (execution.rowCount) {
          await this.host.updateStickyTaskQueueInsideTransaction(client, key, null);
          cleared++;
        }
      }
      return cleared;
    });
  }

  async rescheduleSessionWorkerLossTimeouts(
    namespaceId: string,
    workerQueue: string,
    availableAt: number,
  ): Promise<number> {
    this.host.assertStarted();
    if (!workerQueue) return 0;
    const candidates = await this.host.pool.query<{ workflow_id: string; run_id: string }>(`SELECT DISTINCT tasks.workflow_id, tasks.run_id
      FROM tasks JOIN workflow_executions AS execution
        ON execution.namespace_id = tasks.namespace_id AND execution.workflow_id = tasks.workflow_id
          AND execution.run_id = tasks.run_id
      WHERE tasks.namespace_id = $1 AND tasks.task_kind = 'timeout' AND tasks.timeout_type = 'session-worker-loss'
        AND tasks.state = 'queued' AND execution.sticky_task_queue = $2`, [namespaceId, workerQueue]);
    const keys = candidates.rows.map(row => ({ namespaceId, workflowId: row.workflow_id, runId: row.run_id }));
    if (keys.length === 0) return 0;
    const shardIds = keys.map(key => workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount));
    return this.host.coordinator.withActiveShardLeasesTransaction(shardIds, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      let updatedCount = 0;
      for (const key of keys) {
        const updated = await client.query(`UPDATE tasks SET available_at = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4
            AND task_kind = 'timeout' AND timeout_type = 'session-worker-loss'
            AND state = 'queued' AND EXISTS (
              SELECT 1 FROM workflow_executions AS execution
              WHERE execution.namespace_id = tasks.namespace_id AND execution.workflow_id = tasks.workflow_id
                AND execution.run_id = tasks.run_id AND execution.sticky_task_queue = $5
            )`, [availableAt, namespaceId, key.workflowId, key.runId, workerQueue]);
        if (updated.rowCount) {
          updatedCount += updated.rowCount;
          await this.host.queueWorkflowReplicationInsideTransaction(client, key);
        }
      }
      return updatedCount;
    });
  }

  async fallbackStickyWorkflowTask(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    expectedNextEventId: number,
    events: Uint8Array[],
    retryTask: NewTask,
  ): Promise<StickyWorkflowTaskFallbackResult> {
    this.host.assertStarted();
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const result = await this.host.withOwnedWorkflowKeysTransaction([key, retryTask], async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const locked = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      const workflowRow = locked.rows[0];
      if (!workflowRow?.sticky_task_queue) return 'stale' as const;
      const workflow = workflowRecord(workflowRow);
      const timeout = await client.query<TaskRow>(`SELECT * FROM tasks WHERE task_token = $1 AND state = 'leased'
        AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND task_kind = 'timeout'
        AND scheduled_event_id = $5 AND timeout_type = 'workflow-sticky-schedule-to-start' FOR UPDATE`,
      [taskToken, key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
      if (!timeout.rowCount) return 'stale' as const;
      const queued = await client.query(`SELECT id FROM tasks WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND task_kind = 'workflow' AND scheduled_event_id = $4 AND task_queue = $5 AND state = 'queued'
        LIMIT 1 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId, scheduledEventId, workflowRow.sticky_task_queue]);
      if (!queued.rowCount) return 'stale' as const;
      if (workflow.status !== 'running' && workflow.status !== 'paused') return 'stale' as const;
      if (workflow.nextEventId !== expectedNextEventId) return 'retry' as const;
      await this.host.updateStickyTaskQueueInsideTransaction(client, key, null, false);
      historyLimitExceeded = await this.host.appendHistoryInsideTransaction(client, key, events, [retryTask]);
      await this.host.invalidateTasksInsideTransaction(client, key, {
        kind: 'workflow', scheduledEventId, includeQueued: true,
      });
      await client.query(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE task_token = $1 AND state = 'leased'`, [taskToken]);
      return 'requeued' as const;
    });
    if (historyLimitExceeded) throw historyLimitExceeded;
    return result;
  }

  async getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
    eligibility?: AsyncTaskEligibility,
  ): Promise<Record<number, TaskQueueStatsRecord>> {
    this.host.assertStarted();
    if (kinds.length === 0) return {};
    const safeWindowMs = Math.max(1, windowMs);
    const queueTypes = [...new Set(kinds.map(kind =>
      kind === 'workflow' || kind === 'workflow-query'
        ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW
        : kind === 'activity' ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY
          : kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback'
            ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS : undefined)
      .filter((type): type is number => type !== undefined))];
    const cutoff = now - Math.max(5 * 60_000, safeWindowMs);
    const stats: Record<number, TaskQueueStatsRecord> = {};
    const ensureStats = (priorityKey: number): TaskQueueStatsRecord =>
      stats[priorityKey] ??= {
        approximateBacklogCount: 0,
        approximateBacklogAgeMs: 0,
        tasksAddRate: 0,
        tasksDispatchRate: 0,
      };
    const addRates = async (client: PoolClient): Promise<void> => {
      await client.query(`DELETE FROM task_queue_metric_events WHERE event_time < $1`, [cutoff]);
      if (queueTypes.length === 0) return;
      const rates = await client.query<{
        priority_key: number; event_type: 'add' | 'dispatch'; count: string | number;
      }>(`SELECT priority_key, event_type, COUNT(*) AS count FROM task_queue_metric_events
        WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = ANY($3::integer[])
          AND event_time >= $4 AND event_time <= $5
        GROUP BY priority_key, event_type`,
      [namespaceId, taskQueue, queueTypes, now - safeWindowMs, now]);
      for (const row of rates.rows) {
        const current = ensureStats(Number(row.priority_key));
        const rate = Number(row.count) * 1000 / safeWindowMs;
        if (row.event_type === 'add') current.tasksAddRate = rate;
        else current.tasksDispatchRate = rate;
      }
    };

    if (!eligibility) {
      const backlog = await this.host.pool.query<{
        priority_key: number; backlog_count: string | number; oldest_backlog_at: string | number | null;
      }>(`SELECT priority_key, COUNT(*) AS backlog_count, MIN(created_at) AS oldest_backlog_at
        FROM tasks WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = ANY($3::text[])
          AND ((state = 'queued' AND available_at <= $4) OR
            (state = 'leased' AND lease_until <= $4 AND available_at <= $4
              AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
        GROUP BY priority_key`,
      [namespaceId, taskQueue, kinds, now]);
      for (const row of backlog.rows) {
        const current = ensureStats(Number(row.priority_key));
        current.approximateBacklogCount = Number(row.backlog_count);
        current.approximateBacklogAgeMs = row.oldest_backlog_at === null
          ? 0 : Math.max(0, now - Number(row.oldest_backlog_at));
      }
      await withPostgresTransaction(this.host.pool, addRates);
      return stats;
    }

    const [taskCandidates, metricTaskCandidates] = await Promise.all([
      this.host.pool.query<{ id: string; history_shard_id: string | number }>(`SELECT id, history_shard_id FROM tasks
        WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = ANY($3::text[])
          AND ((state = 'queued' AND available_at <= $4) OR
            (state = 'leased' AND lease_until <= $4 AND available_at <= $4
              AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))`,
      [namespaceId, taskQueue, kinds, now]),
      queueTypes.length === 0
        ? Promise.resolve({ rows: [] as Array<{ id: string; history_shard_id: string | number }> })
        : this.host.pool.query<{ id: string; history_shard_id: string | number }>(`SELECT DISTINCT tasks.id, tasks.history_shard_id
            FROM task_queue_metric_events AS metric JOIN tasks ON tasks.id = metric.task_id
            WHERE metric.namespace_id = $1 AND metric.task_queue = $2
              AND metric.task_queue_type = ANY($3::integer[])
              AND metric.event_time >= $4 AND metric.event_time <= $5`,
        [namespaceId, taskQueue, queueTypes, now - safeWindowMs, now]),
    ]);
    const taskIds = [...new Set([
      ...taskCandidates.rows.map(row => row.id),
      ...metricTaskCandidates.rows.map(row => row.id),
    ])];
    const shardIds = [...new Set([
      ...taskCandidates.rows.map(row => Number(row.history_shard_id)),
      ...metricTaskCandidates.rows.map(row => Number(row.history_shard_id)),
    ])];
    if (shardIds.length === 0) return stats;
    return this.host.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      const transaction = this.host.taskStartTransactionContext(client);
      await client.query(`DELETE FROM task_queue_metric_events WHERE event_time < $1`, [cutoff]);
      const lockedTasks = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = ANY($1::text[])
        ORDER BY id FOR UPDATE`, [taskIds]);
      const tasksById = new Map(lockedTasks.rows.map(row => [row.id, row]));
      const eligibleCache = new Map<string, boolean>();
      const isEligible = async (row: TaskRow): Promise<boolean> => {
        const cached = eligibleCache.get(row.id);
        if (cached !== undefined) return cached;
        const task = leasedTask({
          ...row,
          task_token: row.task_token ?? 'queue-stats',
          lease_owner: row.lease_owner ?? 'queue-stats',
          lease_until: row.lease_until ?? now + 1,
        });
        if (!task) return false;
        const execution = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [task.namespaceId, task.workflowId, task.runId]);
        const workflow = execution.rows[0] ? workflowRecord(execution.rows[0]) : undefined;
        const value = Boolean(workflow && await eligibility(task, workflow, transaction));
        eligibleCache.set(row.id, value);
        return value;
      };
      for (const row of lockedTasks.rows) {
        if (row.poll_namespace_id !== namespaceId || row.task_queue !== taskQueue ||
          !kinds.includes(row.task_kind) || Number(row.available_at) > now ||
          !(row.state === 'queued' || row.state === 'leased' && row.lease_until !== null &&
            Number(row.lease_until) <= now &&
            !((row.task_kind === 'workflow' || row.task_kind === 'activity') && row.started_event_id !== null))) continue;
        if (!await isEligible(row)) continue;
        const current = ensureStats(Number(row.priority_key));
        current.approximateBacklogCount++;
        current.approximateBacklogAgeMs = Math.max(current.approximateBacklogAgeMs, now - Number(row.created_at));
      }
      if (queueTypes.length === 0 || metricTaskCandidates.rows.length === 0) return stats;
      const rates = await client.query<{
        metric_priority_key: number; metric_event_type: 'add' | 'dispatch';
        task_id: string;
      }>(`SELECT metric.priority_key AS metric_priority_key, metric.event_type AS metric_event_type, tasks.id AS task_id
        FROM task_queue_metric_events AS metric JOIN tasks ON tasks.id = metric.task_id
        WHERE metric.namespace_id = $1 AND metric.task_queue = $2
          AND metric.task_queue_type = ANY($3::integer[])
          AND metric.event_time >= $4 AND metric.event_time <= $5
          AND tasks.id = ANY($6::text[])`,
      [namespaceId, taskQueue, queueTypes, now - safeWindowMs, now, taskIds]);
      for (const rate of rates.rows) {
        const taskRow = tasksById.get(rate.task_id);
        if (!taskRow || !await isEligible(taskRow)) continue;
        const current = ensureStats(Number(rate.metric_priority_key));
        if (rate.metric_event_type === 'add') current.tasksAddRate += 1000 / safeWindowMs;
        else current.tasksDispatchRate += 1000 / safeWindowMs;
      }
      return stats;
    });
  }

  async claimMatchingTaskOutbox(now: number, leaseMs: number, limit: number): Promise<MatchingTaskOutboxRecord[]> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<MatchingTaskOutboxRow>(`SELECT outbox.task_id, outbox.revision,
          outbox.payload_json, outbox.attempts
        FROM matching_task_outbox AS outbox
        JOIN history_shards AS shard
          ON shard.shard_id::text = (outbox.payload_json ->> 'historyShardId')
          AND shard.owner_id = $3 AND shard.lease_until > $1
        WHERE outbox.sent_revision < outbox.revision AND outbox.available_at <= $1
          AND (outbox.lease_until IS NULL OR outbox.lease_until <= $1)
        ORDER BY outbox.available_at, outbox.task_id LIMIT $2 FOR UPDATE OF outbox SKIP LOCKED`,
      [now, Math.max(1, Math.min(500, limit)), this.host.coordinator.hostId]);
      const outbox: MatchingTaskOutboxRecord[] = [];
      const leaseUntil = now + leaseMs;
      for (const row of result.rows) {
        const revision = Number(row.revision);
        const claimed = await client.query(`UPDATE matching_task_outbox SET lease_until = $1
          WHERE task_id = $2 AND revision = $3 AND sent_revision < revision
            AND (lease_until IS NULL OR lease_until <= $4)`, [leaseUntil, row.task_id, revision, now]);
        if (claimed.rowCount !== 1) continue;
        outbox.push({
          snapshot: { ...row.payload_json, revision } as MatchingTaskSnapshot,
          attempts: Number(row.attempts),
          leaseUntil,
        });
      }
      return outbox;
    });
  }

  async listMatchingTaskOutboxSnapshots(afterTaskId: string, limit: number): Promise<MatchingTaskSnapshot[]> {
    this.host.assertStarted();
    const cursor = parseMatchingTaskSnapshotCursor(afterTaskId);
    if (afterTaskId && !cursor) throw new Error('Matching task snapshot cursor is invalid');
    const temporalTaskId = cursor?.temporalTaskId ?? '0';
    const taskId = cursor?.taskId ?? '';
    const result = await this.host.pool.query<MatchingTaskOutboxRow>(`SELECT task_id, revision, payload_json, attempts
      FROM matching_task_outbox
      WHERE (COALESCE((payload_json ->> 'temporalTaskId')::bigint, 0), task_id) > ($1::bigint, $2::text)
      ORDER BY COALESCE((payload_json ->> 'temporalTaskId')::bigint, 0), task_id LIMIT $3`,
    [temporalTaskId, taskId, Math.max(1, Math.min(5000, limit))]);
    return result.rows.map(row => ({
      ...row.payload_json,
      revision: Number(row.revision),
    } as MatchingTaskSnapshot));
  }

  async completeMatchingTaskOutbox(
    taskId: string,
    revision: number,
    leaseUntil: number,
    undeliverableError?: string,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`UPDATE matching_task_outbox SET sent_revision = GREATEST(sent_revision, $1),
      lease_until = NULL, last_error = $3 WHERE task_id = $2 AND revision >= $1 AND lease_until = $4
        AND sent_revision < revision`,
    [revision, taskId, undeliverableError?.slice(0, 2000) ?? null, leaseUntil]);
    return result.rowCount === 1;
  }

  async retryMatchingTaskOutbox(
    taskId: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`UPDATE matching_task_outbox SET attempts = attempts + 1, available_at = $1,
      lease_until = NULL, last_error = $2 WHERE task_id = $3 AND revision = $4 AND lease_until = $5
        AND sent_revision < revision`,
    [availableAt, error.slice(0, 2000), taskId, revision, leaseUntil]);
    return result.rowCount === 1;
  }

  async taskQueueRateBucketInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
  ): Promise<TaskQueueRateBucketState> {
    const result = await client.query<{ tokens: string | number; updated_at: string | number }>(`SELECT tokens, updated_at
      FROM task_queue_rate_limit_buckets
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
        AND bucket_scope = $4 AND fairness_key = $5 FOR UPDATE`,
    [namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey]);
    const previous = result.rows[0];
    const capacity = Math.max(1, requestsPerSecond);
    if (!previous) return { tokens: requestsPerSecond === 0 ? 0 : capacity, updatedAt: now };
    const previousUpdatedAt = Number(previous.updated_at);
    const updatedAt = Math.max(now, previousUpdatedAt);
    const replenished = Number(previous.tokens) + Math.max(0, now - previousUpdatedAt) / 1000 * requestsPerSecond;
    return {
      tokens: requestsPerSecond === 0 ? 0 : Math.min(capacity, replenished),
      updatedAt,
    };
  }

  async consumeTaskQueueRateBucketInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    state: TaskQueueRateBucketState,
    now: number,
  ): Promise<void> {
    await client.query(`INSERT INTO task_queue_rate_limit_buckets(
        namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key, tokens, updated_at
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      DO UPDATE SET tokens = EXCLUDED.tokens, updated_at = EXCLUDED.updated_at`, [
      namespaceId,
      taskQueue,
      taskQueueType,
      bucketScope,
      fairnessKey,
      Math.max(0, state.tokens - 1),
      Math.max(now, state.updatedAt),
    ]);
  }

  async taskPriority(
    client: PoolClient,
    task: NewTask,
    fallback: { priorityKey: number; fairnessKey: string; fairnessWeight: number },
    rejectOversizedFairnessKey = true,
  ): Promise<{ priorityKey: number; fairnessKey: string; fairnessWeight: number }> {
    if (task.kind !== 'activity' || task.scheduledEventId <= 0) return fallback;
    const event = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id = $4`,
    [task.namespaceId, task.workflowId, task.runId, task.scheduledEventId]);
    const attributes = event.rows[0]
      ? eventAttributes(event.rows[0].event_data, 'activityTaskScheduledEventAttributes')
      : undefined;
    const requested = attributes?.priority as Record<string, unknown> | undefined;
    const scheduledOptions = await client.query<{ options_data: Buffer }>(`SELECT options_data FROM scheduled_activity_options
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
    [task.namespaceId, task.workflowId, task.runId, task.scheduledEventId]);
    const workflowOptions = scheduledOptions.rows[0] ? undefined : await client.query<{ options_data: Buffer }>(
      `SELECT options_data FROM activity_execution_options
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [task.namespaceId, task.workflowId, task.runId]);
    const optionsData = scheduledOptions.rows[0]?.options_data ?? workflowOptions?.rows[0]?.options_data;
    const optionPriority = optionsData
      ? temporal.api.activity.v1.ActivityOptions.decode(optionsData).priority as Record<string, unknown> | undefined
      : undefined;
    const priorityKey = Number(optionPriority?.priorityKey ?? 0) ||
      Number(requested?.priorityKey ?? 0) || fallback.priorityKey;
    let fairnessKey = String(optionPriority?.fairnessKey || requested?.fairnessKey || fallback.fairnessKey);
    const fairnessWeight = Number(optionPriority?.fairnessWeight ?? 0) ||
      Number(requested?.fairnessWeight ?? 0) || fallback.fairnessWeight;
    if (Buffer.byteLength(fairnessKey, 'utf8') > 64) {
      if (rejectOversizedFairnessKey) throw new Error('Task fairness keys are limited to 64 bytes');
      fairnessKey = '';
    }
    return {
      priorityKey: Math.max(1, Math.min(5, Math.trunc(priorityKey))),
      fairnessKey,
      fairnessWeight: matchingTaskFairnessWeight(fairnessWeight),
    };
  }

  async recordTaskQueueMetricEvent(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    eventType: 'add' | 'dispatch',
    eventTime: number,
    priorityKey: number,
    taskId?: string,
  ): Promise<void> {
    if (!taskQueue) return;
    const queueType = kind === 'workflow' || kind === 'workflow-query'
      ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW
      : kind === 'activity'
        ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY
        : kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback'
          ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS
          : undefined;
    if (queueType === undefined) return;
    await client.query(`INSERT INTO task_queue_metric_events(
        namespace_id, task_queue, task_queue_type, priority_key, event_type, event_time, task_id
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
    [namespaceId, taskQueue, queueType, priorityKey, eventType, eventTime, taskId ?? null]);
    await this.cleanupTaskQueueMetricEvents(client, Date.now());
  }

  /** Prunes old metric events at most once a minute, in batches so that no task write waits for a long delete. */
  private async cleanupTaskQueueMetricEvents(client: PoolClient, now: number): Promise<void> {
    if (now - this.lastTaskQueueMetricCleanupAt < 60_000) return;
    this.lastTaskQueueMetricCleanupAt = now;
    const expired = await client.query<{ id: string | number }>(`SELECT id FROM task_queue_metric_events
      WHERE event_time < $1 ORDER BY event_time LIMIT ${taskQueueMetricCleanupBatchSize} FOR UPDATE SKIP LOCKED`,
    [now - 5 * 60_000]);
    if (expired.rows.length === 0) return;
    await client.query('DELETE FROM task_queue_metric_events WHERE id = ANY($1::bigint[])', [expired.rows.map(row => row.id)]);
    if (expired.rows.length === taskQueueMetricCleanupBatchSize) this.lastTaskQueueMetricCleanupAt = 0;
  }

  async writeMatchingTaskSnapshot(client: PoolClient, row: TaskRow, state = row.state): Promise<void> {
    if (!this.host.matchingTaskOutboxEnabled || this.host.matchingTaskOutboxTriggersEnabled) return;
    const snapshot = taskSnapshot(row, state);
    const execution = await client.query<{ versioning_behavior: number }>(`SELECT versioning_behavior
      FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [row.namespace_id, row.workflow_id, row.run_id]);
    if (execution.rows[0]) snapshot.versioningBehavior = Number(execution.rows[0].versioning_behavior);
    const payload = Object.fromEntries(Object.entries(snapshot).filter(([key]) => key !== 'revision'));
    await client.query(`INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at)
      VALUES ($1, 1, $2::jsonb, $3)
      ON CONFLICT(task_id) DO UPDATE SET revision = matching_task_outbox.revision + 1,
        payload_json = EXCLUDED.payload_json, available_at = EXCLUDED.available_at,
        lease_until = NULL, attempts = 0, last_error = NULL`,
    [row.id, JSON.stringify(payload), row.created_at]);
  }

  async completeOutstandingMatchingTasks(client: PoolClient, key: WorkflowKey): Promise<void> {
    const result = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state IN ('queued', 'leased')
        AND task_kind NOT IN ('child-close', 'parent-close', 'worker-command') RETURNING *`,
    [key.namespaceId, key.workflowId, key.runId]);
    for (const row of result.rows) {
      if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
        await this.writeMatchingTaskSnapshot(client, row, 'completed');
      }
    }
  }
}
