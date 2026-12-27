/**
 * The life of a task after it is queued: leasing (alone or together with the started event),
 * starting, completing (with or without appending history), requeueing expired leases, and reading
 * task state by token.
 *
 * Invariants:
 * - leaseTaskAndAppendHistory takes a transaction-scoped advisory lock on (namespace, task queue,
 *   task queue type), so leases on one queue are serialized, and verifies ownership of the chosen
 *   task's shard (coordinator.assertShardOwnership) in the same transaction before appending the
 *   started event.
 * - leaseTask, starting and completing tasks run in owned-shard transactions for every workflow
 *   they touch, so the started or completed event and the task change commit together or not at
 *   all.
 * - Workflow execution rows are locked before their query and task rows, matching retention's
 *   parent-to-child delete order.
 * - The task start transaction context exposes the same client to the callbacks that build the
 *   started event.
 */
import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import { type ActivityCommitCondition, assertActivityAttempt, needsActivityStateCheck } from './activity-commit.js';
import { postgresWorkflowHistoryReadVersion } from './relational-history-read-version.js';
import {
  type ActivityExecutionStateRecord,
  type LeasedTask,
  type WorkflowHistoryLimitExceededError,
  type MatchingTaskKind,
  type NewTask,
  type WorkflowKey,
  type WorkflowRecord,
  type TaskStartInfo,
  type TaskStateRecord,
  ActivityTimeoutConflictError,
  HistoryShardOwnershipLostError,
  WorkflowBufferedEventsConflictError,
  assertWorkflowVersion,
  deferredActivityTimeoutAt,
} from '../domain.js';
import { byteArrayListsEqual, decodeHistoryEvent, historyEventId } from '../history/events.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { compareStringsOrdinal } from '../string-order.js';
import { temporal } from '../temporal-proto.js';
import {
  matchingTaskFairnessFinish,
  matchingTaskFairnessVirtualTime,
  matchingTaskFairnessVirtualTimeKey,
  matchingTaskFairnessWeight,
} from '../matching/matching-task-store.js';
import { systemSearchAttributes } from '../search-attributes.js';
import { withPostgresTransaction } from './postgres.js';
import type {
  AsyncTaskLeaseDuration,
  AsyncStartedEventFactory,
  AsyncTaskEligibility,
  LeasedTaskStartResult,
  AsyncTaskStartTransactionContext,
  WorkflowQueryRecord,
  WorkerVersioningRulesRecord,
  CompleteSpeculativeWorkflowTaskOptions,
  CompleteTaskOptions,
} from './store.js';
import {
  type TaskRow,
  matchingKinds,
  jsonValue,
  type WorkflowRow,
  workflowRecord,
  leasedTask,
  type TaskQueueRateBucketState,
  normalizeEventTimes,
  type NamespaceRow,
  namespaceRecord,
} from './postgres-history-rows.js';
import { postgresWorkflowFilterSql } from './postgres-history-visibility.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

type CompletionWorkflowRow = Pick<WorkflowRow, 'next_event_id' | 'state_transition_count'>;

/**
 * Mirrors the candidate query's task queue filter: internal tasks such as timers use the empty
 * queue, and an empty-queue lease of worker commands accepts every worker-command queue.
 */
export function leasedTaskQueueMatches(rowTaskQueue: string, taskQueue: string, kind: string): boolean {
  return rowTaskQueue === taskQueue || (taskQueue === '' && kind === 'worker-command');
}

export function taskStartInfo(row: TaskRow): TaskStartInfo {
  return {
    id: row.id,
    namespaceId: row.namespace_id,
    workflowId: row.workflow_id,
    runId: row.run_id,
    kind: row.task_kind,
    taskQueue: row.task_queue,
    ...(row.poll_namespace_id !== row.namespace_id ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
    scheduledEventId: Number(row.scheduled_event_id),
    availableAt: Number(row.available_at),
    attempt: Number(row.attempt),
    ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type }),
    ...(row.trigger_event_id === null ? {} : { triggerEventId: Number(row.trigger_event_id) }),
    ...(row.trigger_attempt === null ? {} : { triggerAttempt: Number(row.trigger_attempt) }),
    ...(row.query_id === null ? {} : { queryId: row.query_id }),
    ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
    ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: row.callback_delivery_attempt }),
    ...(row.worker_command_task_token == null ? {} : { workerCommandTaskToken: row.worker_command_task_token }),
    ...(row.reset_attempt ? { resetAttempt: true } : {}),
    ...(row.started_event_id === null ? {} : { startedEventId: Number(row.started_event_id) }),
  };
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresTaskLifecycleStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'localClusterName' | 'clusterSearchAttributesEnabled' | 'coordinator' | 'pool'
  | 'isHistoryShardOwner' | 'hasOwnedHistoryShards' | 'clusterSearchAttributesInsideTransaction'
  | 'recordWorkflowRuleApplicationInsideTransaction' | 'setActivityPauseInsideTransaction'
  | 'clearActivityExecutionStateInsideTransaction' | 'setActivityExecutionStateInsideTransaction'
  | 'getActivityExecutionStateInsideTransaction' | 'appendHistoryInsideTransaction'
  | 'queueWorkflowReplicationInsideTransaction' | 'workflowStartTasks' | 'insertWorkflowInsideTransaction'
  | 'invalidateTasksInsideTransaction' | 'rollbackTransientWorkflowTaskInsideTransaction'
  | 'updateStickyTaskQueueInsideTransaction' | 'carryWorkflowCallbacksInsideTransaction'
  | 'replaceSearchAttribute' | 'insertTasks' | 'taskQueueRateBucketInsideTransaction'
  | 'consumeTaskQueueRateBucketInsideTransaction' | 'recordTaskQueueMetricEvent' | 'writeMatchingTaskSnapshot'
  | 'assertNamespaceCanProgress' | 'assertStarted'
>;

export class PostgresTaskLifecycleStore {
  constructor(private readonly host: PostgresTaskLifecycleStoreHost) {}

  async leaseTaskAndAppendHistory(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: AsyncTaskLeaseDuration,
    buildStartedEvent: AsyncStartedEventFactory,
    canLease?: AsyncTaskEligibility,
    appendStartedEvent = true,
    queueConfigOverrides: Record<string, unknown> = {},
  ): Promise<{ task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined> {
    this.host.assertStarted();
    if (!namespaceId || !taskQueue || !owner || !await this.host.isHistoryShardOwner()) return undefined;
    const now = Date.now();
    const taskQueueType = kind === 'activity'
      ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY
      : kind === 'workflow' || kind === 'workflow-query'
        ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW
        : kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback' || kind === 'nexus-external'
          ? temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS : 0;
    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const result = await withPostgresTransaction(this.host.pool, async client => {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        JSON.stringify([namespaceId, taskQueue, taskQueueType]),
      ]);
      const namespaceResult = await client.query<{ state: number; active_cluster_name: string }>(`SELECT state, active_cluster_name
        FROM namespaces WHERE id = $1 FOR SHARE`, [namespaceId]);
      const namespace = namespaceResult.rows[0];
      if (namespace && (namespace.state === 1 || namespace.state === 2) &&
        namespace.active_cluster_name === this.host.localClusterName) {
        if (kind === 'workflow') {
          await client.query(`UPDATE workflow_queries SET state = 'expired'
            WHERE namespace_id = $1 AND state = 'pending' AND expires_at <= $2`, [namespaceId, now]);
          const expiredQueryTaskShards = await client.query<{ history_shard_id: number | string }>(`SELECT DISTINCT task.history_shard_id
            FROM tasks AS task
            JOIN history_shards AS shard ON shard.shard_id = task.history_shard_id
            WHERE task.poll_namespace_id = $1 AND task.task_kind = 'workflow-query' AND task.state = 'queued'
              AND task.query_id IN (SELECT query_id FROM workflow_queries WHERE namespace_id = $1
                AND workflow_id = task.workflow_id AND run_id = task.run_id AND state <> 'pending')
              AND shard.owner_id = $2 AND shard.lease_until > $3
            ORDER BY task.history_shard_id`, [namespaceId, this.host.coordinator.hostId, Date.now()]);
          const ownedExpiredQueryShardIds: number[] = [];
          for (const shard of expiredQueryTaskShards.rows) {
            const shardId = Number(shard.history_shard_id);
            try {
              await this.host.coordinator.assertShardOwnership(client, shardId);
              ownedExpiredQueryShardIds.push(shardId);
            } catch (error) {
              if (!(error instanceof HistoryShardOwnershipLostError)) throw error;
            }
          }
          if (ownedExpiredQueryShardIds.length > 0) {
            const expiredQueryTaskIds = await client.query<{ id: string }>(`SELECT task.id FROM tasks AS task
              CROSS JOIN LATERAL (
                SELECT query.query_id FROM workflow_queries AS query
                WHERE query.query_id = task.query_id AND query.namespace_id = task.namespace_id
                  AND query.workflow_id = task.workflow_id AND query.run_id = task.run_id AND query.state <> 'pending'
                LIMIT 1
              ) AS non_pending_query
              WHERE task.poll_namespace_id = $1 AND task.task_kind = 'workflow-query' AND task.state = 'queued'
                AND task.history_shard_id = ANY($2::integer[])`, [namespaceId, ownedExpiredQueryShardIds]);
            const expiredQueryTasks = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', task_token = NULL,
                lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
              WHERE id = ANY($1::text[]) AND task_kind = 'workflow-query' AND state = 'queued'
              RETURNING *`, [expiredQueryTaskIds.rows.map(row => row.id)]);
            for (const row of expiredQueryTasks.rows) {
              if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
                await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
              }
            }
          }
        }
      }
      const configured = taskQueueType
        ? await client.query<{ config_json: unknown }>(`SELECT config_json FROM task_queue_configs
            WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3`,
        [namespaceId, taskQueue, taskQueueType])
        : undefined;
      const queueConfig = {
        ...(configured?.rows[0]
        ? jsonValue(configured.rows[0].config_json as string | Record<string, unknown>)
        : {}),
        ...queueConfigOverrides,
      // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged from postgres-history-execution-store.ts (on the explicit-any allowlist)
      } as Record<string, any>;
      const fairnessEnabled = queueConfig.fairnessEnabled === true;
      const configuredConcurrency = Number(queueConfig.queueConcurrencyLimit?.concurrencyLimit?.concurrentTasks);
      if (taskQueueType && Number.isFinite(configuredConcurrency)) {
        const countKinds = taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW
          ? ['workflow', 'workflow-query']
          : taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY
            ? ['activity'] : ['nexus', 'nexus-cancel', 'nexus-handler-callback', 'nexus-external'];
        const active = await client.query<{ count: string | number }>(`SELECT COUNT(*) AS count FROM tasks
          WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = ANY($3::text[])
            AND state = 'leased' AND (lease_until > $4 OR
              (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))`,
        [namespaceId, taskQueue, countKinds, now]);
        if (Number(active.rows[0]?.count ?? 0) >= Math.max(0, configuredConcurrency)) return undefined;
      }
      const queueRate = queueConfig.queueRateLimit?.rateLimit?.requestsPerSecond;
      const queueRateState = taskQueueType && typeof queueRate === 'number' && Number.isFinite(queueRate)
        ? await this.host.taskQueueRateBucketInsideTransaction(client, namespaceId, taskQueue, taskQueueType,
          0, '', Math.max(0, queueRate), now)
        : undefined;
      if (queueRateState && queueRateState.tokens < 1) return undefined;

      type FairnessGroup = { priority_key: number; fairness_key: string; firstPage?: TaskRow[] };
      const selectPriorityPage = async (afterPriorityKey?: number): Promise<TaskRow[]> => {
        const priorityFilter = afterPriorityKey === undefined ? '' : 'AND priority_key > $7';
        const priorityParams = afterPriorityKey === undefined ? [] : [afterPriorityKey];
        const result = await client.query<TaskRow>(`WITH next_priority AS (
            SELECT MIN(priority_key) AS priority_key FROM tasks
            WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = $3
              AND ((state = 'queued' AND available_at <= $4) OR
                (state = 'leased' AND lease_until <= $4
                  AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
              AND EXISTS (SELECT 1 FROM history_shards AS shard
                WHERE shard.shard_id = tasks.history_shard_id AND shard.owner_id = $6 AND shard.lease_until > $4)
              AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
                AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $5)
              ${priorityFilter}
          )
          SELECT * FROM tasks
          WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = $3
            AND priority_key = (SELECT priority_key FROM next_priority)
            AND ((state = 'queued' AND available_at <= $4) OR
              (state = 'leased' AND lease_until <= $4
                AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
            AND EXISTS (SELECT 1 FROM history_shards AS shard
              WHERE shard.shard_id = tasks.history_shard_id AND shard.owner_id = $6 AND shard.lease_until > $4)
            AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
              AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $5)
          ORDER BY created_at, id LIMIT 64`, [namespaceId, taskQueue, kind, now, this.host.localClusterName,
          this.host.coordinator.hostId, ...priorityParams]);
        return result.rows;
      };
      let fairnessGroups: FairnessGroup[];
      if (fairnessEnabled) {
        const result = await client.query<{ priority_key: string | number; fairness_key: string }>(`SELECT DISTINCT priority_key, fairness_key
          FROM tasks WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = $3
            AND ((state = 'queued' AND available_at <= $4) OR
              (state = 'leased' AND lease_until <= $4
                AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
            AND EXISTS (SELECT 1 FROM history_shards AS shard
              WHERE shard.shard_id = tasks.history_shard_id AND shard.owner_id = $6 AND shard.lease_until > $4)
            AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
              AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $5)
          ORDER BY priority_key, fairness_key`, [namespaceId, taskQueue, kind, now, this.host.localClusterName,
          this.host.coordinator.hostId]);
        fairnessGroups = result.rows.map(group => ({ ...group, priority_key: Number(group.priority_key) }));
      } else {
        const firstPage = await selectPriorityPage();
        fairnessGroups = firstPage.length
          ? [{ priority_key: Number(firstPage[0]!.priority_key), fairness_key: '', firstPage }]
          : [];
      }
      const eligible: Array<{ row: TaskRow; workflow: WorkflowRecord }> = [];
      const transaction = this.taskStartTransactionContext(client);
      const completeStaleTask = async (candidate: TaskRow): Promise<void> => {
        await this.host.coordinator.assertShardOwnership(client, Number(candidate.history_shard_id));
        const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', task_token = NULL,
            lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
          WHERE id = $1 AND history_shard_id = $2
            AND (state = 'queued' OR (state = 'leased' AND lease_until <= $3
              AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
          RETURNING *`, [candidate.id, candidate.history_shard_id, now]);
        for (const row of completed.rows) {
          if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
            await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
          }
        }
      };
      for (let groupIndex = 0; groupIndex < fairnessGroups.length; groupIndex++) {
        const group = fairnessGroups[groupIndex]!;
        let firstPage = group.firstPage;
        let afterCreatedAt = -1;
        let afterId = '';
        let found: { row: TaskRow; workflow: WorkflowRecord } | undefined;
        while (!found) {
          const rows = firstPage ? { rows: firstPage } : await client.query<TaskRow>(`SELECT * FROM tasks
            WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = $3
              AND priority_key = $4 AND (NOT $11::boolean OR fairness_key = $5)
              AND ((state = 'queued' AND available_at <= $6) OR
                (state = 'leased' AND lease_until <= $6
                  AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
              AND EXISTS (SELECT 1 FROM history_shards AS shard
                WHERE shard.shard_id = tasks.history_shard_id AND shard.owner_id = $10 AND shard.lease_until > $6)
              AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
                AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $7)
              AND (created_at > $8 OR (created_at = $8 AND id > $9))
            ORDER BY created_at, id LIMIT 64`, [namespaceId, taskQueue, kind, group.priority_key,
            group.fairness_key, now, this.host.localClusterName, afterCreatedAt, afterId, this.host.coordinator.hostId,
            fairnessEnabled]);
          firstPage = undefined;
          if (!rows.rows.length) break;
          for (const row of rows.rows) {
            afterCreatedAt = Number(row.created_at);
            afterId = row.id;
            const workflowResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
              WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
            [row.namespace_id, row.workflow_id, row.run_id]);
            const workflowRow = workflowResult.rows[0];
            if (!workflowRow) {
              await completeStaleTask(row);
              continue;
            }
            const workflow = workflowRecord(workflowRow);
            if ((kind === 'workflow' || kind === 'workflow-query' || kind === 'activity') && workflow.status === 'paused') continue;
            if (kind === 'activity' && workflow.versioningTransitionActive) continue;
            if ((kind === 'workflow' || kind === 'activity') &&
              workflow.status !== 'running' && workflow.status !== 'paused') {
              await completeStaleTask(row);
              continue;
            }
            if (kind === 'workflow-query') {
              const query = row.query_id ? await client.query<{ state: string; expires_at: string | number }>(`SELECT state, expires_at
                FROM workflow_queries WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
              [row.query_id, row.namespace_id, row.workflow_id, row.run_id]) : undefined;
              const queryRow = query?.rows[0];
              if (!queryRow || queryRow.state !== 'pending' || Number(queryRow.expires_at) <= now) {
                if (queryRow?.state === 'pending') {
                  await client.query(`UPDATE workflow_queries SET state = 'expired'
                    WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
                      AND state = 'pending'`, [row.query_id, row.namespace_id, row.workflow_id, row.run_id]);
                }
                await completeStaleTask(row);
                continue;
              }
            }
            const provisional = leasedTask({
              ...row,
              state: 'leased',
              task_token: 'eligibility-check',
              lease_owner: owner,
              lease_until: now + 60_000,
              attempt: Number(row.attempt) + 1,
            });
            if (!provisional || canLease && !await canLease(provisional, workflow, transaction)) continue;
            found = { row, workflow };
            break;
          }
          if (found || rows.rows.length < 64) break;
        }
        if (found) eligible.push(found);
        else if (!fairnessEnabled) {
          const nextPage = await selectPriorityPage(group.priority_key);
          if (nextPage.length) {
            fairnessGroups.push({ priority_key: Number(nextPage[0]!.priority_key), fairness_key: '', firstPage: nextPage });
          }
        }
      }
      if (!eligible.length) return undefined;

      const weightOverrides = (queueConfig.fairnessWeightOverrides ?? {}) as Record<string, number>;
      const fairnessRate = fairnessEnabled
        ? queueConfig.fairnessKeysRateLimitDefault?.rateLimit?.requestsPerSecond
        : undefined;
      const recentVirtualFinish = async (priority: number, fairnessKey: string): Promise<number | undefined> => {
        if (!taskQueueType) return undefined;
        const state = await client.query<{ virtual_finish: string | number }>(`SELECT virtual_finish
          FROM task_queue_fairness_state
          WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
            AND priority_key = $4 AND fairness_key = $5 AND updated_at >= $6`,
        [namespaceId, taskQueue, taskQueueType, priority, fairnessKey, now - 60_000]);
        return state.rows[0] && Number(state.rows[0].virtual_finish);
      };
      const candidatesByPriority = new Map<number, Array<{
        row: TaskRow;
        workflow: WorkflowRecord;
        fairnessKey: string;
        fairnessWeight: number;
        virtualFinish: number;
        hasFairnessState: boolean;
      }>>();
      for (const item of eligible) {
        const priority = Number(item.row.priority_key);
        const candidates = candidatesByPriority.get(priority) ?? [];
        const fairnessKey = fairnessEnabled ? item.row.fairness_key : '';
        const fairnessWeight = fairnessEnabled
          ? matchingTaskFairnessWeight(Number(weightOverrides[item.row.fairness_key] ?? item.row.fairness_weight))
          : 1;
        const virtualFinish = await recentVirtualFinish(priority, fairnessKey);
        candidates.push({
          ...item,
          fairnessKey,
          fairnessWeight,
          virtualFinish: virtualFinish ?? 0,
          hasFairnessState: virtualFinish !== undefined,
        });
        candidatesByPriority.set(priority, candidates);
      }
      let selected: (typeof eligible)[number] & { fairnessKey: string; fairnessWeight: number; virtualFinish: number } | undefined;
      let fairnessRateState: TaskQueueRateBucketState | undefined;
      for (const priority of [...candidatesByPriority.keys()].sort((left, right) => left - right)) {
        const candidates = candidatesByPriority.get(priority)!;
        const activeVirtualTime = matchingTaskFairnessVirtualTime(candidates.map(candidate => ({
          hasFairnessState: candidate.hasFairnessState, virtualFinish: candidate.virtualFinish, weight: candidate.fairnessWeight,
        })), fairnessEnabled ? await recentVirtualFinish(priority, matchingTaskFairnessVirtualTimeKey) : undefined);
        const scored = candidates.map(candidate => ({
          ...candidate,
          virtualFinish: matchingTaskFairnessFinish(activeVirtualTime,
            { virtualFinish: candidate.virtualFinish, weight: candidate.fairnessWeight }),
        })).sort((left, right) => left.virtualFinish - right.virtualFinish ||
          compareStringsOrdinal(left.fairnessKey, right.fairnessKey) ||
          Number(left.row.created_at) - Number(right.row.created_at) || compareStringsOrdinal(left.row.id, right.row.id));
        for (const candidate of scored) {
          if (taskQueueType && typeof fairnessRate === 'number' && Number.isFinite(fairnessRate)) {
            fairnessRateState = await this.host.taskQueueRateBucketInsideTransaction(client, namespaceId, taskQueue,
              taskQueueType, 1, candidate.fairnessKey,
              Math.max(0, fairnessRate) * candidate.fairnessWeight, now);
            if (fairnessRateState.tokens < 1) continue;
          } else {
            fairnessRateState = undefined;
          }
          selected = candidate;
          break;
        }
        if (selected) break;
      }
      if (!selected) return undefined;

      await this.host.coordinator.assertShardOwnership(client, Number(selected.row.history_shard_id));
      const key = {
        namespaceId: selected.row.namespace_id,
        workflowId: selected.row.workflow_id,
        runId: selected.row.run_id,
      };
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const workflowResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      const workflowRow = workflowResult.rows[0];
      if (!workflowRow) {
        await completeStaleTask(selected.row);
        return undefined;
      }
      const workflow = workflowRecord(workflowRow);
      if ((kind === 'workflow' || kind === 'workflow-query' || kind === 'activity') && workflow.status === 'paused') return undefined;
      if (kind === 'activity' && workflow.versioningTransitionActive) return undefined;
      if ((kind === 'workflow' || kind === 'activity') &&
        workflow.status !== 'running' && workflow.status !== 'paused') {
        await completeStaleTask(selected.row);
        return undefined;
      }
      let queryExpiresAt: number | undefined;
      if (kind === 'workflow-query') {
        const query = selected.row.query_id ? await client.query<{ state: string; expires_at: string | number }>(`SELECT state, expires_at
          FROM workflow_queries WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4 FOR UPDATE`,
        [selected.row.query_id, selected.row.namespace_id, selected.row.workflow_id, selected.row.run_id]) : undefined;
        const queryRow = query?.rows[0];
        if (!queryRow || queryRow.state !== 'pending' || Number(queryRow.expires_at) <= Date.now()) {
          if (queryRow?.state === 'pending') {
            await client.query(`UPDATE workflow_queries SET state = 'expired'
              WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
                AND state = 'pending'`, [selected.row.query_id, selected.row.namespace_id,
              selected.row.workflow_id, selected.row.run_id]);
          }
          await completeStaleTask(selected.row);
          return undefined;
        }
        queryExpiresAt = Number(queryRow.expires_at);
      }
      const selectedTask = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1 FOR UPDATE`, [selected.row.id]);
      let row = selectedTask.rows[0];
      if (row?.state === 'leased' && row.lease_until !== null && Number(row.lease_until) <= now) {
        const requeued = await client.query<TaskRow>(`UPDATE tasks SET state = 'queued', task_token = NULL,
            lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
          WHERE id = $1 AND state = 'leased' AND lease_until <= $2
            AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL) RETURNING *`, [row.id, now]);
        row = requeued.rows[0];
      }
      if (!row || row.state !== 'queued' || Number(row.available_at) > now ||
        row.poll_namespace_id !== namespaceId || row.task_queue !== taskQueue || row.task_kind !== kind ||
        row.namespace_id !== key.namespaceId || row.workflow_id !== key.workflowId || row.run_id !== key.runId ||
        row.query_id !== selected.row.query_id) return undefined;
      const provisional = leasedTask({
        ...row,
        state: 'leased',
        task_token: 'eligibility-check',
        lease_owner: owner,
        lease_until: now + 60_000,
        attempt: Number(row.attempt) + 1,
      });
      if (!provisional) return undefined;
      const requestedLease = typeof leaseMs === 'function'
        ? await leaseMs(provisional, workflow, transaction) : leaseMs;
      if (!Number.isFinite(requestedLease)) throw new Error(`Invalid task lease duration ${requestedLease}`);
      const leaseUntil = Math.min(
        Date.now() + Math.max(1_000, requestedLease), queryExpiresAt ?? Number.POSITIVE_INFINITY,
      );
      if (queryExpiresAt !== undefined && leaseUntil <= Date.now()) {
        if (queryExpiresAt <= Date.now()) {
          await client.query(`UPDATE workflow_queries SET state = 'expired'
            WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
              AND state = 'pending'`, [selected.row.query_id, selected.row.namespace_id,
            selected.row.workflow_id, selected.row.run_id]);
          await completeStaleTask(selected.row);
        }
        return undefined;
      }
      const token = randomUUID();
      const update = await client.query<TaskRow>(`UPDATE tasks SET state = 'leased', task_token = $1,
          lease_owner = $2, lease_until = $3, attempt = attempt + 1,
          started_event_id = NULL, start_request_id = ''
        WHERE id = $4 AND state = 'queued' RETURNING *`, [token, owner, leaseUntil, row.id]);
      const leasedRow = update.rows[0];
      const task = leasedRow ? leasedTask(leasedRow) : undefined;
      if (!leasedRow || !task) return undefined;
      if (queueRateState) await this.host.consumeTaskQueueRateBucketInsideTransaction(client, namespaceId, taskQueue,
        taskQueueType, 0, '', queueRateState, now);
      if (fairnessRateState) await this.host.consumeTaskQueueRateBucketInsideTransaction(client, namespaceId, taskQueue,
        taskQueueType, 1, selected.fairnessKey, fairnessRateState, now);
      if (taskQueueType) await client.query(`INSERT INTO task_queue_fairness_state(
          namespace_id, task_queue, task_queue_type, priority_key, fairness_key, virtual_finish, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)${fairnessEnabled ? ', ($1, $2, $3, $4, $8, $6, $7)' : ''}
        ON CONFLICT(namespace_id, task_queue, task_queue_type, priority_key, fairness_key)
        DO UPDATE SET virtual_finish = EXCLUDED.virtual_finish, updated_at = EXCLUDED.updated_at`,
      [namespaceId, taskQueue, taskQueueType, Number(leasedRow.priority_key), selected.fairnessKey,
        selected.virtualFinish, now, ...(fairnessEnabled ? [matchingTaskFairnessVirtualTimeKey] : [])]);
      await this.host.recordTaskQueueMetricEvent(client, namespaceId, taskQueue, kind,
        'dispatch', now, Number(leasedRow.priority_key), leasedRow.id);
      if (kind === 'workflow-query' || kind === 'nexus' || kind === 'nexus-cancel' ||
        kind === 'nexus-handler-callback' || kind === 'nexus-external' || !appendStartedEvent) {
        if (matchingKinds.has(kind as MatchingTaskKind)) await this.host.writeMatchingTaskSnapshot(client, leasedRow, 'leased');
        return { task, workflow, eventId: 0, eventData: new Uint8Array() };
      }
      return this.startLeasedTaskInsideTransaction(client, leasedRow, randomUUID(), buildStartedEvent, historyLimit, {
        workflowRow,
        namespaceCanProgressChecked: true,
      });
    });
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  async leaseTask(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number,
  ): Promise<LeasedTask | undefined> {
    this.host.assertStarted();
    if (!namespaceId || !owner || !Number.isFinite(leaseMs) || leaseMs <= 0 ||
      !await this.host.hasOwnedHistoryShards()) return undefined;
    const candidateNow = Date.now();
    const order = kind === 'timer' || kind === 'timeout'
      ? 'available_at, created_at, temporal_task_id, id'
      : 'created_at, id';
    const candidates = await this.host.pool.query<{ id: string; namespace_id: string; history_shard_id: string | number }>(`SELECT id, namespace_id, history_shard_id
      FROM tasks WHERE poll_namespace_id = $1 AND (task_queue = $2 OR ($2 = '' AND task_kind = 'worker-command'))
        AND task_kind = $3
        AND EXISTS (SELECT 1 FROM history_shards AS shard
          WHERE shard.shard_id = tasks.history_shard_id AND shard.owner_id = $6 AND shard.lease_until > $4)
        AND ((state = 'queued' AND available_at <= $4) OR
          (state = 'leased' AND lease_until <= $4
            AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
        AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $5)
      ORDER BY ${order} LIMIT 250`,
    [namespaceId, taskQueue, kind, candidateNow, this.host.localClusterName, this.host.coordinator.hostId]);
    for (const candidate of candidates.rows) {
      let task: LeasedTask | undefined;
      try {
        task = await this.host.coordinator.withOwnedShardTransaction(Number(candidate.history_shard_id), async client => {
        const candidateTask = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1`, [candidate.id]);
        const candidateRow = candidateTask.rows[0];
        if (!candidateRow) return undefined;
        await this.host.assertNamespaceCanProgress(client, candidateRow.namespace_id);
        const selected = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1 FOR UPDATE`, [candidate.id]);
        let row = selected.rows[0];
        if (!row || row.namespace_id !== candidateRow.namespace_id) return undefined;
        const leaseNow = Math.max(candidateNow, Date.now());
        if (row.state === 'leased' && row.lease_until !== null && Number(row.lease_until) <= leaseNow) {
          const requeued = await client.query<TaskRow>(`UPDATE tasks SET state = 'queued', task_token = NULL,
              lease_owner = NULL, lease_until = NULL
            WHERE id = $1 AND state = 'leased' AND lease_until <= $2
              AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL) RETURNING *`, [row.id, leaseNow]);
          row = requeued.rows[0];
        }
        if (!row || row.state !== 'queued' || Number(row.available_at) > leaseNow ||
          row.poll_namespace_id !== namespaceId || !leasedTaskQueueMatches(row.task_queue, taskQueue, kind) ||
          row.task_kind !== kind) return undefined;
        const workflowResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [row.namespace_id, row.workflow_id, row.run_id]);
        const workflow = workflowResult.rows[0] ? workflowRecord(workflowResult.rows[0]) : undefined;
        if (!workflow || ((kind === 'workflow' || kind === 'workflow-query' || kind === 'activity') &&
          workflow.status === 'paused')) return undefined;
        const acquisitionTime = Math.max(leaseNow, Date.now());
        const token = randomUUID();
        const leaseUntil = acquisitionTime + Math.max(1_000, leaseMs);
        const update = await client.query<TaskRow>(`UPDATE tasks SET state = 'leased', task_token = $1,
            lease_owner = $2, lease_until = $3, attempt = attempt + 1,
            started_event_id = NULL, start_request_id = ''
          WHERE id = $4 AND state = 'queued' RETURNING *`,
        [token, owner, leaseUntil, row.id]);
        const leasedRow = update.rows[0];
        const leased = leasedRow ? leasedTask(leasedRow) : undefined;
        if (!leasedRow || !leased) return undefined;
        await this.host.recordTaskQueueMetricEvent(client, namespaceId, taskQueue, kind,
          'dispatch', acquisitionTime, Number(leasedRow.priority_key), leasedRow.id);
        if (matchingKinds.has(kind as MatchingTaskKind)) {
          await this.host.writeMatchingTaskSnapshot(client, leasedRow, 'leased');
        }
        return leased;
        });
      } catch (error) {
        if (error instanceof HistoryShardOwnershipLostError) continue;
        throw error;
      }
      if (task) return task;
    }
    return undefined;
  }

  async requeueExpiredTasks(now: number): Promise<number> {
    this.host.assertStarted();
    const candidates = await this.host.pool.query<{ id: string; history_shard_id: string | number }>(`SELECT id, history_shard_id
      FROM tasks WHERE state = 'leased' AND lease_until <= $1
        AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL) ORDER BY history_shard_id, id`, [now]);
    const shardIds = [...new Set(candidates.rows.map(row => Number(row.history_shard_id)))];
    if (shardIds.length === 0) return 0;
    const taskIds = candidates.rows.map(row => row.id);
    return this.host.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      const requeued = await client.query<TaskRow>(`UPDATE tasks SET state = 'queued', task_token = NULL,
          lease_owner = NULL, lease_until = NULL
        WHERE id = ANY($1::text[]) AND state = 'leased' AND lease_until <= $2
          AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL) RETURNING *`,
      [taskIds, now]);
      for (const row of requeued.rows) {
        if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
          await this.host.writeMatchingTaskSnapshot(client, row, 'queued');
        }
      }
      return requeued.rowCount ?? 0;
    });
  }

  async getTaskState(
    key: WorkflowKey,
    scheduledEventId: number,
    kind: NewTask['kind'],
    timeoutType?: NewTask['timeoutType'],
  ): Promise<TaskStateRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      state: TaskStateRecord['state']; attempt: number;
      available_at: string | number; trigger_event_id: string | number | null;
    }>(`SELECT state, attempt, available_at, trigger_event_id FROM tasks
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND task_kind = $4 AND scheduled_event_id = $5
        AND ($6::text IS NULL OR timeout_type = $6)
      ORDER BY CASE state WHEN 'queued' THEN 0 WHEN 'leased' THEN 1 ELSE 2 END, created_at DESC LIMIT 1`,
    [key.namespaceId, key.workflowId, key.runId, kind, scheduledEventId, timeoutType ?? null]);
    const row = result.rows[0];
    return row ? {
      state: row.state,
      attempt: Number(row.attempt),
      availableAt: Number(row.available_at),
      ...(row.trigger_event_id === null ? {} : { triggerEventId: Number(row.trigger_event_id) }),
    } : undefined;
  }

  async getLeasedActivityTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<TaskRow>(`SELECT * FROM tasks
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND task_kind = 'activity' AND scheduled_event_id = $4 AND state = 'leased'
      ORDER BY attempt DESC, created_at DESC LIMIT 1`,
    [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    return result.rows[0] ? leasedTask(result.rows[0]) : undefined;
  }

  async getLeasedWorkflowTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<TaskRow>(`SELECT * FROM tasks
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND task_kind = 'workflow' AND scheduled_event_id = $4 AND state = 'leased'
      ORDER BY attempt DESC, created_at DESC LIMIT 1`,
    [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    return result.rows[0] ? leasedTask(result.rows[0]) : undefined;
  }

  async completeTask(taskToken: string): Promise<void> {
    this.host.assertStarted();
    const candidate = await this.host.pool.query<{ history_shard_id: string | number }>(
      `SELECT history_shard_id FROM tasks WHERE task_token = $1 AND state = 'leased'
        AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))`,
      [taskToken, Date.now()]);
    const shardId = candidate.rows[0] ? Number(candidate.rows[0].history_shard_id) : undefined;
    if (shardId === undefined) return;
    await this.host.coordinator.withOwnedShardTransaction(shardId, async client => {
      const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed',
          lease_owner = NULL, lease_until = NULL
        WHERE task_token = $1 AND state = 'leased'
          AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL)) RETURNING *`,
      [taskToken, Date.now()]);
      const row = completed.rows[0];
      if (row && matchingKinds.has(row.task_kind as MatchingTaskKind)) {
        await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
      }
    });
  }

  private async lockWorkflowForCompletion(client: PoolClient, key: WorkflowKey): Promise<CompletionWorkflowRow | undefined> {
    const result = await client.query<CompletionWorkflowRow>(
      `SELECT next_event_id, state_transition_count FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
    return result.rows[0];
  }

  private async checkActivityCondition(
    client: PoolClient,
    key: WorkflowKey,
    workflow: CompletionWorkflowRow,
    condition: ActivityCommitCondition,
  ): Promise<void> {
    const nextEventId = Number(workflow.next_event_id);
    const count = workflow.state_transition_count === null ? undefined : Number(workflow.state_transition_count);
    if (!needsActivityStateCheck(condition, nextEventId, count)) return;
    for (const [id, expected] of condition.attempts ?? []) {
      assertActivityAttempt(nextEventId, id, expected, await this.host.getActivityExecutionStateInsideTransaction(client, key, id));
    }
  }

  async completeTaskAndAppendHistory(
    taskToken: string,
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteTaskOptions = {},
  ): Promise<boolean> {
    const {
      newTasks = [], status, invalidateTasks, successorWorkflow, queryCompletions = [],
      replaceActivityTimeoutsForScheduledEventId, stickyTaskQueueUpdate, versioningRevisionNumber, versioningTransition,
      activityExecutionStateUpdate, reportedProblemsUpdate, workflowTaskAttemptsSinceLastSuccessUpdate,
      mutation, workflowTaskHeartbeatStartedAtUpdate, clearBufferedWorkflowEvents, expectedBufferedWorkflowEvents,
    } = options;
    const taskKey = options.taskKey ?? key;
    const taskKeyDiffers = taskKey.namespaceId !== key.namespaceId || taskKey.workflowId !== key.workflowId ||
      taskKey.runId !== key.runId;
    this.host.assertStarted();
    const candidate = await this.host.pool.query<{
      namespace_id: string; workflow_id: string; run_id: string; history_shard_id: string | number;
      task_kind: TaskRow['task_kind']; query_id: string | null;
    }>(`SELECT namespace_id, workflow_id, run_id, history_shard_id, task_kind, query_id FROM tasks
      WHERE task_token = $1 AND state = 'leased'
        AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL) OR
          (task_kind = 'workflow-query' AND EXISTS (
            SELECT 1 FROM workflow_queries AS query
            WHERE query.query_id = tasks.query_id AND query.namespace_id = tasks.namespace_id
              AND query.workflow_id = tasks.workflow_id AND query.run_id = tasks.run_id
              AND query.state = 'pending' AND query.expires_at > $2
          )))`,
    [taskToken, Date.now()]);
    const taskInfo = candidate.rows[0];
    if (!taskInfo || taskInfo.namespace_id !== taskKey.namespaceId || taskInfo.workflow_id !== taskKey.workflowId ||
      taskInfo.run_id !== taskKey.runId || (taskKeyDiffers && taskInfo.task_kind !== 'child-close')) return false;
    const successorTasks = successorWorkflow ? this.host.workflowStartTasks(successorWorkflow) : [];
    const shardIds = [
      Number(taskInfo.history_shard_id),
      workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
      ...newTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.host.historyShardCount)),
      ...successorTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.host.historyShardCount)),
    ];
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const completionResult = await this.host.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const workflow = await this.lockWorkflowForCompletion(client, key);
      if (!workflow) return false;
      if (taskInfo.task_kind === 'workflow-query' && !taskInfo.query_id) return false;
      const queryIds = [...new Set([
        ...(taskInfo.task_kind === 'workflow-query' && taskInfo.query_id ? [taskInfo.query_id] : []),
        ...queryCompletions.map(query => query.queryId),
      ])].sort();
      let lockedQueryRows: Array<{
        query_id: string; namespace_id: string; workflow_id: string; run_id: string;
        state: string; expires_at: string | number;
      }> = [];
      if (queryIds.length > 0) {
        const lockedQueries = await client.query<{
          query_id: string; namespace_id: string; workflow_id: string; run_id: string;
          state: string; expires_at: string | number;
        }>(`SELECT query_id, namespace_id, workflow_id, run_id, state, expires_at
          FROM workflow_queries WHERE query_id = ANY($1::text[]) ORDER BY query_id FOR UPDATE`, [queryIds]);
        lockedQueryRows = lockedQueries.rows;
        if (lockedQueries.rows.some(query => query.namespace_id !== key.namespaceId ||
          query.workflow_id !== key.workflowId || query.run_id !== key.runId)) return false;
        if (taskInfo.task_kind === 'workflow-query' && (!taskInfo.query_id ||
          !lockedQueries.rows.some(query => query.query_id === taskInfo.query_id && query.state === 'pending' &&
            Number(query.expires_at) > Date.now()))) {
          return false;
        }
      } else if (taskInfo.task_kind === 'workflow-query') {
        return false;
      }
      const activeQueryCompletions = queryCompletions.filter(completion => lockedQueryRows.some(query =>
        query.query_id === completion.queryId && query.state === 'pending' && Number(query.expires_at) > Date.now()));
      const lockedNow = Date.now();
      const locked = await client.query<TaskRow>(`SELECT * FROM tasks
        WHERE task_token = $1 AND state = 'leased'
          AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL) OR
            (task_kind = 'workflow-query' AND EXISTS (
              SELECT 1 FROM workflow_queries AS query
              WHERE query.query_id = tasks.query_id AND query.namespace_id = tasks.namespace_id
                AND query.workflow_id = tasks.workflow_id AND query.run_id = tasks.run_id
                AND query.state = 'pending' AND query.expires_at > $2
            ))) FOR UPDATE`,
      [taskToken, lockedNow]);
      const task = locked.rows[0];
      if (!task || task.namespace_id !== taskKey.namespaceId ||
        task.workflow_id !== taskKey.workflowId || task.run_id !== taskKey.runId ||
        task.task_kind !== taskInfo.task_kind || task.query_id !== taskInfo.query_id) return false;
      if (options.expectedWorkflowVersion) {
        assertWorkflowVersion(options.expectedWorkflowVersion, {
          nextEventId: Number(workflow.next_event_id),
          stateTransitionCount: Number(workflow.state_transition_count),
        });
      }
      const check = options.activityTimeoutCheck;
      if (check?.kind === 'unstarted' && (await this.host.getActivityExecutionStateInsideTransaction(
        client, key, Number(task.scheduled_event_id),
      ))?.state === 'started') throw new ActivityTimeoutConflictError();
      if (check?.kind === 'heartbeat') {
        const result = await client.query<{ updated_at: string | number }>(`SELECT updated_at FROM activity_heartbeats
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, task.scheduled_event_id]);
        const row = result.rows[0];
        if ((row ? Number(row.updated_at) : undefined) !== check.updatedAt) throw new ActivityTimeoutConflictError();
      }
      if (options.activityCondition) await this.checkActivityCondition(client, key, workflow, options.activityCondition);
      if (expectedBufferedWorkflowEvents !== undefined) {
        const bufferedRows = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_buffered_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY sequence_id`,
        [key.namespaceId, key.workflowId, key.runId]);
        const currentBufferedWorkflowEvents = bufferedRows.rows.map(row => new Uint8Array(row.event_data));
        if (!byteArrayListsEqual(expectedBufferedWorkflowEvents, currentBufferedWorkflowEvents)) {
          throw new WorkflowBufferedEventsConflictError(
            expectedBufferedWorkflowEvents.length, currentBufferedWorkflowEvents.length,
          );
        }
      }
      if (task.task_kind === 'workflow' && task.transient_history_json && events.length === 0) {
        await this.host.rollbackTransientWorkflowTaskInsideTransaction(
          client, key, Number(task.scheduled_event_id),
          task.started_event_id === null ? undefined : Number(task.started_event_id), Number(task.attempt),
        );
      }
      if (replaceActivityTimeoutsForScheduledEventId !== undefined) {
        const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND task_kind = 'timeout'
            AND scheduled_event_id = $4 AND state IN ('queued', 'leased') RETURNING *`,
        [key.namespaceId, key.workflowId, key.runId, replaceActivityTimeoutsForScheduledEventId]);
        for (const row of completed.rows) {
          if (matchingKinds.has(row.task_kind as MatchingTaskKind)) await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
        }
      }
      if (stickyTaskQueueUpdate !== undefined) {
        await this.host.updateStickyTaskQueueInsideTransaction(client, key, stickyTaskQueueUpdate, false);
      }
      historyLimitExceeded = await this.host.appendHistoryInsideTransaction(client, key, events, newTasks, status,
        versioningRevisionNumber, versioningTransition, true, expectedBufferedWorkflowEvents !== undefined);
      if (clearBufferedWorkflowEvents) await client.query(`DELETE FROM workflow_buffered_events
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (activityExecutionStateUpdate === null) {
        await this.host.clearActivityExecutionStateInsideTransaction(client, key, Number(task.scheduled_event_id));
      } else if (activityExecutionStateUpdate && !historyLimitExceeded) {
        await this.host.setActivityExecutionStateInsideTransaction(client, activityExecutionStateUpdate);
      }
      if (workflowTaskAttemptsSinceLastSuccessUpdate !== undefined && !historyLimitExceeded) {
        const updated = await client.query(`UPDATE workflow_executions
          SET workflow_task_attempts_since_last_success = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
        [workflowTaskAttemptsSinceLastSuccessUpdate, key.namespaceId, key.workflowId, key.runId]);
        if (updated.rowCount !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (workflowTaskHeartbeatStartedAtUpdate !== undefined && !historyLimitExceeded) {
        const updated = await client.query(`UPDATE workflow_executions
          SET workflow_task_heartbeat_started_at = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
        [workflowTaskHeartbeatStartedAtUpdate, key.namespaceId, key.workflowId, key.runId]);
        if (updated.rowCount !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (reportedProblemsUpdate !== undefined && !historyLimitExceeded) {
        const updated = await client.query(`UPDATE workflow_executions SET reported_problems_json = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
        [JSON.stringify(reportedProblemsUpdate), key.namespaceId, key.workflowId, key.runId]);
        if (updated.rowCount !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
        await this.host.replaceSearchAttribute(client, key, 'TemporalReportedProblems',
          systemSearchAttributes.TemporalReportedProblems!,
          reportedProblemsUpdate.length ? reportedProblemsUpdate : null);
      }
      if (!historyLimitExceeded && mutation?.clearActivityExecutionRequestData) {
        await client.query(`DELETE FROM activity_execution_requests
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
        [key.namespaceId, key.workflowId, key.runId,
          mutation.clearActivityExecutionRequestData.requestType,
          mutation.clearActivityExecutionRequestData.requestId]);
      }
      if (!historyLimitExceeded && mutation?.activityPauseUpdate) {
        await this.host.setActivityPauseInsideTransaction(client, mutation.activityPauseUpdate, false);
      }
      if (!historyLimitExceeded && mutation?.clearActivityHeartbeatScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearActivityHeartbeatScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity heartbeat clear event ID must be a positive safe integer');
        }
        const deleted = await client.query(`DELETE FROM activity_heartbeats
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        if (deleted.rowCount) await client.query(`UPDATE workflow_executions
          SET state_transition_count = state_transition_count + 1
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
        [key.namespaceId, key.workflowId, key.runId]);
      }
      if (!historyLimitExceeded && mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearScheduledActivityOptionsScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options clear event ID must be a positive safe integer');
        }
        const deleted = await client.query(`DELETE FROM scheduled_activity_options
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        if (deleted.rowCount) await client.query(`UPDATE workflow_executions
          SET state_transition_count = state_transition_count + 1
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
        [key.namespaceId, key.workflowId, key.runId]);
      }
      if (!historyLimitExceeded && mutation?.workflowRuleApplicationUpdates) {
        for (const application of mutation.workflowRuleApplicationUpdates) {
          await this.host.recordWorkflowRuleApplicationInsideTransaction(
            client, key.namespaceId, application.ruleId, key, application.scheduledEventId, false,
          );
        }
      }
      if (activityExecutionStateUpdate !== undefined || reportedProblemsUpdate !== undefined ||
        workflowTaskAttemptsSinceLastSuccessUpdate !== undefined || workflowTaskHeartbeatStartedAtUpdate !== undefined ||
        !historyLimitExceeded && (mutation?.activityPauseUpdate !== undefined ||
          mutation?.clearActivityHeartbeatScheduledEventId !== undefined ||
          mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined ||
          Boolean(mutation?.workflowRuleApplicationUpdates?.length))) {
        await this.host.queueWorkflowReplicationInsideTransaction(client, key);
      }
      if (!historyLimitExceeded && successorWorkflow &&
        !await this.host.insertWorkflowInsideTransaction(client, successorWorkflow)) {
        throw new Error(`Workflow ${successorWorkflow.workflowId} already has a running execution`);
      }
      if (!historyLimitExceeded && successorWorkflow) await this.host.carryWorkflowCallbacksInsideTransaction(client, key, {
        namespaceId: successorWorkflow.namespaceId,
        workflowId: successorWorkflow.workflowId,
        runId: successorWorkflow.runId,
      });
      for (const query of activeQueryCompletions) {
        await client.query(`UPDATE workflow_queries SET state = 'completed', result_data = $1
          WHERE query_id = $2 AND namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND state = 'pending'`,
        [Buffer.from(query.resultData), query.queryId, key.namespaceId, key.workflowId, key.runId]);
        const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed',
            lease_owner = NULL, lease_until = NULL
          WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
            AND task_kind = 'workflow-query' AND state IN ('queued', 'leased') RETURNING *`,
        [query.queryId, key.namespaceId, key.workflowId, key.runId]);
        for (const row of completed.rows) {
          if (matchingKinds.has(row.task_kind as MatchingTaskKind)) await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
        }
      }
      await this.host.invalidateTasksInsideTransaction(client, key, invalidateTasks);
      const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed',
          lease_owner = NULL, lease_until = NULL
        WHERE id = $1 AND state = 'leased' RETURNING *`, [task.id]);
      if (completed.rows[0] && matchingKinds.has(task.task_kind as MatchingTaskKind)) {
        await this.host.writeMatchingTaskSnapshot(client, completed.rows[0]!, 'completed');
      }
      return true;
    });
    if (historyLimitExceeded) throw historyLimitExceeded;
    return completionResult;
  }

  async completeSpeculativeWorkflowTaskAndAppendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteSpeculativeWorkflowTaskOptions = {},
  ): Promise<boolean> {
    const {
      newTasks = [], status, successorWorkflow, stickyTaskQueueUpdate, invalidateTasks, versioningRevisionNumber,
      versioningTransition, reportedProblemsUpdate, workflowTaskAttemptsSinceLastSuccessUpdate,
      workflowTaskHeartbeatStartedAtUpdate,
    } = options;
    this.host.assertStarted();
    const successorTasks = successorWorkflow ? this.host.workflowStartTasks(successorWorkflow) : [];
    const shardIds = [
      workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
      ...newTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.host.historyShardCount)),
      ...successorTasks.map(task => workflowHistoryShardId(task.namespaceId, task.workflowId, this.host.historyShardCount)),
    ];
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const completionResult = await this.host.coordinator.withOwnedShardsTransaction(shardIds, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      if (options.activityCondition) {
        const workflow = await this.lockWorkflowForCompletion(client, key);
        if (!workflow) return false;
        await this.checkActivityCondition(client, key, workflow, options.activityCondition);
      }
      if (stickyTaskQueueUpdate !== undefined) {
        await this.host.updateStickyTaskQueueInsideTransaction(client, key, stickyTaskQueueUpdate, false);
      }
      historyLimitExceeded = await this.host.appendHistoryInsideTransaction(client, key, events, newTasks, status,
        versioningRevisionNumber, versioningTransition);
      if (workflowTaskAttemptsSinceLastSuccessUpdate !== undefined && !historyLimitExceeded) {
        const updated = await client.query(`UPDATE workflow_executions
          SET workflow_task_attempts_since_last_success = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
        [workflowTaskAttemptsSinceLastSuccessUpdate, key.namespaceId, key.workflowId, key.runId]);
        if (updated.rowCount !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (workflowTaskHeartbeatStartedAtUpdate !== undefined && !historyLimitExceeded) {
        const updated = await client.query(`UPDATE workflow_executions
          SET workflow_task_heartbeat_started_at = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
        [workflowTaskHeartbeatStartedAtUpdate, key.namespaceId, key.workflowId, key.runId]);
        if (updated.rowCount !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (reportedProblemsUpdate !== undefined && !historyLimitExceeded) {
        const updated = await client.query(`UPDATE workflow_executions SET reported_problems_json = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4`,
        [JSON.stringify(reportedProblemsUpdate), key.namespaceId, key.workflowId, key.runId]);
        if (updated.rowCount !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
        await this.host.replaceSearchAttribute(client, key, 'TemporalReportedProblems',
          systemSearchAttributes.TemporalReportedProblems!,
          reportedProblemsUpdate.length ? reportedProblemsUpdate : null);
      }
      if (workflowTaskAttemptsSinceLastSuccessUpdate !== undefined || reportedProblemsUpdate !== undefined ||
        workflowTaskHeartbeatStartedAtUpdate !== undefined) {
        await this.host.queueWorkflowReplicationInsideTransaction(client, key);
      }
      await this.host.invalidateTasksInsideTransaction(client, key, invalidateTasks);
      if (!historyLimitExceeded && successorWorkflow &&
        !await this.host.insertWorkflowInsideTransaction(client, successorWorkflow)) {
        throw new Error(`Workflow ${successorWorkflow.workflowId} already has a running execution`);
      }
      if (!historyLimitExceeded && successorWorkflow) await this.host.carryWorkflowCallbacksInsideTransaction(client, key, {
        namespaceId: successorWorkflow.namespaceId,
        workflowId: successorWorkflow.workflowId,
        runId: successorWorkflow.runId,
      });
      return true;
    });
    if (historyLimitExceeded) throw historyLimitExceeded;
    return completionResult;
  }

  async getTaskStartInfo(taskId: string): Promise<TaskStartInfo | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1`, [taskId]);
    return result.rows[0] ? taskStartInfo(result.rows[0]) : undefined;
  }

  async getTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    this.host.assertStarted();
    const now = Date.now();
    const result = await this.host.pool.query<TaskRow>(
      `SELECT * FROM tasks WHERE task_token = $1 AND state = 'leased'
        AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL) OR
          (task_kind = 'workflow-query' AND EXISTS (
            SELECT 1 FROM workflow_queries AS query
            WHERE query.query_id = tasks.query_id AND query.namespace_id = tasks.namespace_id
              AND query.workflow_id = tasks.workflow_id AND query.run_id = tasks.run_id
              AND query.state = 'pending' AND query.expires_at > $2
          )))`, [taskToken, now]);
    return result.rows[0] ? leasedTask(result.rows[0]) : undefined;
  }

  async getNexusTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<TaskRow>(`SELECT * FROM tasks
      WHERE task_token = $1 AND task_kind IN ('nexus', 'nexus-external', 'nexus-handler-callback')
        AND (state = 'completed' OR (state = 'leased' AND lease_until > $2))`, [taskToken, Date.now()]);
    return result.rows[0] ? leasedTask(result.rows[0], true) : undefined;
  }

  async startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined> {
    this.host.assertStarted();
    if (!taskToken || !requestId) return undefined;
    const candidate = await this.host.pool.query<{ history_shard_id: string | number }>(
      `SELECT history_shard_id FROM tasks WHERE task_token = $1 AND state = 'leased'
        AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))`,
      [taskToken, Date.now()]);
    const shardId = candidate.rows[0] ? Number(candidate.rows[0].history_shard_id) : undefined;
    if (shardId === undefined) return undefined;
    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const result = await this.host.coordinator.withOwnedShardTransaction(shardId, async client => {
      const candidate = await client.query<TaskRow>(
        `SELECT * FROM tasks WHERE task_token = $1 AND state = 'leased'
          AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))`,
        [taskToken, Date.now()]);
      const candidateRow = candidate.rows[0];
      if (!candidateRow) return undefined;
      await client.query('SELECT id FROM namespaces WHERE id = $1 FOR SHARE', [candidateRow.namespace_id]);
      const workflowResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [candidateRow.namespace_id, candidateRow.workflow_id, candidateRow.run_id]);
      const workflowRow = workflowResult.rows[0];
      if (!workflowRow) return undefined;
      const result = await client.query<TaskRow>(`SELECT * FROM tasks
        WHERE task_token = $1 AND state = 'leased'
          AND (lease_until > $2 OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL)) FOR UPDATE`,
      [taskToken, Date.now()]);
      const row = result.rows[0];
      if (!row || row.namespace_id !== candidateRow.namespace_id ||
        row.workflow_id !== candidateRow.workflow_id || row.run_id !== candidateRow.run_id) return undefined;
      return this.startLeasedTaskInsideTransaction(client, row, requestId, buildStartedEvent, historyLimit, { workflowRow });
    });
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  private async startLeasedTaskInsideTransaction(
    client: PoolClient,
    row: TaskRow,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
    historyLimit: { exceeded?: WorkflowHistoryLimitExceededError },
    context: { workflowRow?: WorkflowRow; namespaceCanProgressChecked?: boolean } = {},
  ): Promise<LeasedTaskStartResult | undefined> {
    const task = leasedTask(row);
    if (!task || (task.kind !== 'workflow' && task.kind !== 'activity')) return undefined;
    const key = { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
    if (Number(row.history_shard_id) !== workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount)) {
      throw new Error(`Task ${task.id} is stored on the wrong History shard`);
    }
    const workflowRow = context.workflowRow ?? (await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId])).rows[0];
    if (!workflowRow) return undefined;
    const workflow = workflowRecord(workflowRow);

    if (row.started_event_id !== null) {
      if (row.start_request_id !== requestId) return undefined;
      if (Number(row.started_event_id) === 0 && task.kind === 'activity') {
        const state = await this.host.getActivityExecutionStateInsideTransaction(client, key, task.scheduledEventId);
        if (state?.requestId === requestId && state.state === 'started') {
          return { task, workflow, eventId: 0, eventData: new Uint8Array() };
        }
      }
      const event = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id = $4`,
      [key.namespaceId, key.workflowId, key.runId, row.started_event_id]);
      if (!event.rows[0] && !row.transient_history_json) return undefined;
      return {
        task,
        workflow,
        eventId: Number(row.started_event_id),
        eventData: event.rows[0] ? new Uint8Array(event.rows[0].event_data) : new Uint8Array(),
      };
    }
    if (row.start_request_id) return undefined;
    if (!context.namespaceCanProgressChecked) await this.host.assertNamespaceCanProgress(client, key.namespaceId);

    const eventId = workflow.nextEventId;
    const built = await buildStartedEvent(task, workflow, eventId, Date.now(), this.taskStartTransactionContext(client));
    const eventData = built instanceof Uint8Array ? built : built.eventData;
    const transientHistoryEvents = built instanceof Uint8Array ? undefined : built.transientHistoryEvents;
    const deferHistoryEvent = built instanceof Uint8Array ? false : built.deferHistoryEvent === true;
    const activityExecutionStateUpdate = built instanceof Uint8Array ? undefined : built.activityExecutionStateUpdate;
    const startedEventId = built instanceof Uint8Array ? eventId : built.startedEventId ?? eventId;
    const additionalTasks = built instanceof Uint8Array ? [] : (built.tasks ?? []);
    const versioningRevisionNumber = built instanceof Uint8Array ? undefined : built.versioningRevisionNumber;
    const versioningTransition = built instanceof Uint8Array ? undefined : built.versioningTransition;
    if (versioningRevisionNumber !== undefined &&
      (!Number.isSafeInteger(versioningRevisionNumber) || versioningRevisionNumber < 0)) {
      throw new Error(`Invalid workflow versioning revision number ${versioningRevisionNumber}`);
    }
    for (const additionalTask of additionalTasks) {
      if (additionalTask.namespaceId !== key.namespaceId || additionalTask.workflowId !== key.workflowId ||
        additionalTask.runId !== key.runId) {
        throw new Error('Task-start callbacks may only schedule tasks for the workflow execution being started');
      }
    }

    if (deferHistoryEvent) {
      if (!activityExecutionStateUpdate || task.kind !== 'activity') {
        throw new Error(`Task ${task.id} deferred a history event without activity execution state`);
      }
      return this.recordDeferredActivityStartInsideTransaction(client, task, workflow,
        String(activityExecutionStateUpdate.requestId ?? requestId), activityExecutionStateUpdate, additionalTasks, {
          priorityKey: Number(workflowRow.priority_key),
          fairnessKey: workflowRow.fairness_key,
          fairnessWeight: Number(workflowRow.fairness_weight),
        });
    }

    if (transientHistoryEvents?.length) {
      if (task.kind !== 'workflow' || transientHistoryEvents.length !== 2 ||
        historyEventId(transientHistoryEvents[0]!) !== task.scheduledEventId ||
        historyEventId(transientHistoryEvents[1]!) !== startedEventId ||
        startedEventId !== task.scheduledEventId + 1) {
        throw new Error(`Task ${task.id} returned an invalid transient workflow task history suffix`);
      }
      if (additionalTasks.length) await this.host.insertTasks(client, additionalTasks, {
        priorityKey: Number(workflowRow.priority_key),
        fairnessKey: workflowRow.fairness_key,
        fairnessWeight: Number(workflowRow.fairness_weight),
      });
      const transientState = {
        scheduledEventId: task.scheduledEventId,
        startedEventId,
        attempt: task.attempt,
      };
      const nextEventId = Math.max(workflow.nextEventId, startedEventId + 1);
      const transientHistoryJson = JSON.stringify(transientHistoryEvents.map(event => Buffer.from(event).toString('base64')));
      const started = await client.query<TaskRow>(`UPDATE tasks SET started_event_id = $1, start_request_id = $2,
          transient_history_json = $3, versioning_revision_number = COALESCE($4, versioning_revision_number)
        WHERE id = $5 AND task_token = $6 AND state = 'leased' AND started_event_id IS NULL AND lease_until > $7 RETURNING *`,
      [startedEventId, requestId, transientHistoryJson, versioningRevisionNumber ?? null, task.id, task.taskToken, Date.now()]);
      const startedRow = started.rows[0];
      if (!startedRow) throw new Error(`Task ${task.id} changed before its transient start was recorded`);
      await client.query(`UPDATE workflow_executions SET next_event_id = $1, transient_workflow_task_json = $2::jsonb,
          state_transition_count = state_transition_count + 1,
          versioning_transition_active = CASE WHEN $3 THEN true ELSE versioning_transition_active END,
          versioning_transition_target = CASE WHEN $3 THEN $4::jsonb ELSE versioning_transition_target END
        WHERE namespace_id = $5 AND workflow_id = $6 AND run_id = $7`,
      [nextEventId, JSON.stringify(transientState), Boolean(versioningTransition?.active),
        versioningTransition?.target == null ? null : JSON.stringify(versioningTransition.target),
        key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
      if (matchingKinds.has(startedRow.task_kind as MatchingTaskKind)) {
        await this.host.writeMatchingTaskSnapshot(client, startedRow);
      }
      return {
        task: leasedTask(startedRow)!,
        workflow: {
          ...workflow,
          nextEventId,
          transientWorkflowTask: transientState,
          ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
          ...(versioningTransition?.active ? {
            versioningTransitionActive: true,
            versioningTransitionTarget: versioningTransition.target ?? null,
          } : {}),
        },
        eventId: startedEventId,
        eventData: new Uint8Array(),
      };
    }

    const previous = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id DESC LIMIT 1`,
    [key.namespaceId, key.workflowId, key.runId]);
    const previousTime = previous.rows[0]
      ? (() => {
          const event = decodeHistoryEvent(previous.rows[0]!.event_data);
          return Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
        })()
      : 0;
    const [storedEvent] = normalizeEventTimes([eventData], previousTime);
    if (!storedEvent) throw new Error(`Task ${task.id} start event is empty`);
    const historyLimitExceeded = await this.host.appendHistoryInsideTransaction(client, key, [storedEvent], additionalTasks,
      undefined, versioningRevisionNumber, versioningTransition);
    if (historyLimitExceeded) {
      historyLimit.exceeded = historyLimitExceeded;
      return undefined;
    }
    const started = await client.query<TaskRow>(`UPDATE tasks SET started_event_id = $1, start_request_id = $2,
        versioning_revision_number = COALESCE($3, versioning_revision_number)
      WHERE id = $4 AND task_token = $5 AND state = 'leased' AND started_event_id IS NULL AND lease_until > $6
      RETURNING *`,
    [startedEventId, requestId, versioningRevisionNumber ?? null, task.id, task.taskToken, Date.now()]);
    const startedRow = started.rows[0];
    if (!startedRow) throw new Error(`Task ${task.id} changed while its start event was recorded`);
    if (matchingKinds.has(startedRow.task_kind as MatchingTaskKind)) {
      await this.host.writeMatchingTaskSnapshot(client, startedRow);
    }
    return {
      task: leasedTask(startedRow)!,
      workflow: {
        ...workflow,
        nextEventId: eventId + 1,
        ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
        ...(versioningTransition?.active ? {
          versioningTransitionActive: true,
          versioningTransitionTarget: versioningTransition.target ?? null,
        } : {}),
      },
      eventId: startedEventId,
      eventData: new Uint8Array(storedEvent),
    };
  }

  private async recordDeferredActivityStartInsideTransaction(
    client: PoolClient,
    task: LeasedTask,
    workflow: WorkflowRecord,
    requestId: string,
    state: ActivityExecutionStateRecord,
    additionalTasks: NewTask[],
    priority: { priorityKey: number; fairnessKey: string; fairnessWeight: number },
  ): Promise<LeasedTaskStartResult> {
    if (task.kind !== 'activity' || !requestId || state.scheduledEventId !== task.scheduledEventId) {
      throw new Error(`Task ${task.id} returned invalid deferred activity start state`);
    }
    for (const additionalTask of additionalTasks) {
      if (additionalTask.namespaceId !== task.namespaceId || additionalTask.workflowId !== task.workflowId ||
        additionalTask.runId !== task.runId) {
        throw new Error('Activity-start callbacks may only schedule tasks for the workflow execution being started');
      }
    }
    if (additionalTasks.length) await this.host.insertTasks(client, additionalTasks, priority);
    await this.host.setActivityExecutionStateInsideTransaction(client, state);
    const updated = await client.query<TaskRow>(`UPDATE tasks SET started_event_id = 0, start_request_id = $1
      WHERE id = $2 AND task_token = $3 AND state = 'leased' AND started_event_id IS NULL AND lease_until > $4 RETURNING *`,
    [requestId, task.id, task.taskToken, Date.now()]);
    const row = updated.rows[0];
    if (!row) throw new Error(`Task ${task.id} changed before its deferred start was recorded`);
    await client.query(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
    [task.namespaceId, task.workflowId, task.runId]);
    if (matchingKinds.has(row.task_kind as MatchingTaskKind)) await this.host.writeMatchingTaskSnapshot(client, row);
    await this.host.queueWorkflowReplicationInsideTransaction(client, task);
    return {
      task: leasedTask(row)!,
      workflow,
      eventId: 0,
      eventData: new Uint8Array(),
    };
  }

  async startQueuedTaskAndAppendHistory(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
    expectedMatchingRevision: number,
  ): Promise<LeasedTaskStartResult | undefined> {
    this.host.assertStarted();
    const now = Date.now();
    if (!taskId || !taskToken || !requestId ||
      !Number.isSafeInteger(attempt) || attempt < 1 || !Number.isSafeInteger(leaseUntil) ||
      !Number.isSafeInteger(expectedMatchingRevision) || expectedMatchingRevision < 1) return undefined;
    const candidate = await this.host.pool.query<{ history_shard_id: string | number }>(
      `SELECT history_shard_id FROM tasks WHERE id = $1`, [taskId]);
    const shardId = candidate.rows[0] ? Number(candidate.rows[0].history_shard_id) : undefined;
    if (shardId === undefined) return undefined;

    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const result = await this.host.coordinator.withOwnedShardTransaction(shardId, async client => {
      const candidate = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1`, [taskId]);
      const candidateRow = candidate.rows[0];
      if (!candidateRow || (candidateRow.task_kind !== 'workflow' && candidateRow.task_kind !== 'activity')) return undefined;
      await client.query('SELECT id FROM namespaces WHERE id = $1 FOR SHARE', [candidateRow.namespace_id]);
      const workflowResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [candidateRow.namespace_id, candidateRow.workflow_id, candidateRow.run_id]);
      const workflowRow = workflowResult.rows[0];
      if (!workflowRow) return undefined;
      const result = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1 FOR UPDATE`, [taskId]);
      const row = result.rows[0];
      if (!row || row.namespace_id !== candidateRow.namespace_id ||
        row.workflow_id !== candidateRow.workflow_id || row.run_id !== candidateRow.run_id ||
        (row.task_kind !== 'workflow' && row.task_kind !== 'activity')) return undefined;
      if (row.state === 'leased' && row.task_token === taskToken) {
        if (row.start_request_id && row.start_request_id !== requestId) return undefined;
        if (row.lease_until === null || (Number(row.lease_until) <= Date.now() &&
          !((row.task_kind === 'workflow' || row.task_kind === 'activity') && row.started_event_id !== null))) return undefined;
        return this.startLeasedTaskInsideTransaction(client, row, requestId, buildStartedEvent, historyLimit, { workflowRow });
      }
      const matching = await client.query<{ revision: string | number }>(
        `SELECT revision FROM matching_task_outbox WHERE task_id = $1`, [taskId]);
      if (Number(matching.rows[0]?.revision) !== expectedMatchingRevision) return undefined;
      if (leaseUntil <= now) return undefined;

      if (row.state === 'leased') {
        if (row.started_event_id !== null || row.lease_until === null || Number(row.lease_until) > now) return undefined;
      } else if (row.state !== 'queued') {
        return undefined;
      }
      const updateNow = Date.now();
      if (leaseUntil <= updateNow) return undefined;
      const leased = await client.query<TaskRow>(`UPDATE tasks SET state = 'leased', task_token = $1,
          lease_owner = 'matching-service', lease_until = $2, attempt = $3,
          started_event_id = NULL, start_request_id = ''
        WHERE id = $4 AND (state = 'queued' OR (state = 'leased' AND lease_until <= $5)) AND $2 > $5
        RETURNING *`,
      [taskToken, leaseUntil, Math.max(Number(row.attempt) + 1, attempt), taskId, updateNow]);
      if (!leased.rows[0]) return undefined;
      const started = await this.startLeasedTaskInsideTransaction(
        client, leased.rows[0]!, requestId, buildStartedEvent, historyLimit, { workflowRow },
      );
      if (started) {
        await this.host.recordTaskQueueMetricEvent(client, row.poll_namespace_id, row.task_queue, row.task_kind,
          'dispatch', now, Number(row.priority_key), row.id);
      }
      return started;
    });
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  async leaseQueuedMatchingTask(
    taskId: string,
    expectedKind: Extract<MatchingTaskKind, 'workflow-query' | 'nexus' | 'nexus-cancel' | 'nexus-handler-callback'>,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    expectedMatchingRevision: number,
  ): Promise<LeasedTask | undefined> {
    this.host.assertStarted();
    const now = Date.now();
    if (!taskId || !taskToken || !requestId ||
      !Number.isSafeInteger(attempt) || attempt < 1 || !Number.isSafeInteger(leaseUntil) ||
      !Number.isSafeInteger(expectedMatchingRevision) || expectedMatchingRevision < 1 || leaseUntil <= now) return undefined;
    const candidate = await this.host.pool.query<{ history_shard_id: string | number }>(
      `SELECT history_shard_id FROM tasks WHERE id = $1 AND task_kind = $2`, [taskId, expectedKind]);
    const shardId = candidate.rows[0] ? Number(candidate.rows[0].history_shard_id) : undefined;
    if (shardId === undefined) return undefined;

    return this.host.coordinator.withOwnedShardTransaction(shardId, async client => {
      const candidate = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1 AND task_kind = $2`,
      [taskId, expectedKind]);
      const candidateRow = candidate.rows[0];
      if (!candidateRow) return undefined;
      await this.host.assertNamespaceCanProgress(client, candidateRow.namespace_id);
      let queryExpiresAt: number | undefined;
      if (expectedKind === 'workflow-query') {
        const workflow = await client.query<{ status: string }>(`SELECT status FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
        [candidateRow.namespace_id, candidateRow.workflow_id, candidateRow.run_id]);
        if (!workflow.rows[0] || workflow.rows[0].status === 'paused') return undefined;
        const query = candidateRow.query_id ? await client.query<{ state: string; expires_at: string | number }>(`SELECT state, expires_at
          FROM workflow_queries WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4 FOR UPDATE`,
        [candidateRow.query_id, candidateRow.namespace_id, candidateRow.workflow_id, candidateRow.run_id]) : undefined;
        const queryRow = query?.rows[0];
        if (!queryRow || queryRow.state !== 'pending' || Number(queryRow.expires_at) <= Date.now()) {
          if (queryRow?.state === 'pending') await client.query(`UPDATE workflow_queries SET state = 'expired'
            WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
              AND state = 'pending'`, [candidateRow.query_id, candidateRow.namespace_id,
            candidateRow.workflow_id, candidateRow.run_id]);
          const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', task_token = NULL,
              lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
            WHERE id = $1 AND state IN ('queued', 'leased') RETURNING *`, [taskId]);
          for (const completedRow of completed.rows) {
            await this.host.writeMatchingTaskSnapshot(client, completedRow, 'completed');
          }
          return undefined;
        }
        queryExpiresAt = Number(queryRow.expires_at);
      }
      const result = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1 AND task_kind = $2 FOR UPDATE`,
      [taskId, expectedKind]);
      const row = result.rows[0];
      if (!row || row.namespace_id !== candidateRow.namespace_id ||
        row.workflow_id !== candidateRow.workflow_id || row.run_id !== candidateRow.run_id ||
        row.query_id !== candidateRow.query_id) return undefined;
      const effectiveLeaseUntil = Math.min(leaseUntil, queryExpiresAt ?? Number.POSITIVE_INFINITY);
      if (expectedKind === 'workflow-query' && effectiveLeaseUntil <= Date.now()) {
        if (queryExpiresAt !== undefined && queryExpiresAt <= Date.now()) {
          await client.query(`UPDATE workflow_queries SET state = 'expired'
            WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
              AND state = 'pending'`, [row.query_id, row.namespace_id, row.workflow_id, row.run_id]);
          const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', task_token = NULL,
              lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
            WHERE id = $1 AND state IN ('queued', 'leased') RETURNING *`, [taskId]);
          for (const completedRow of completed.rows) {
            await this.host.writeMatchingTaskSnapshot(client, completedRow, 'completed');
          }
        }
        return undefined;
      }
      if (row.state === 'leased' && row.task_token === taskToken && row.start_request_id === requestId) {
        if (row.lease_until === null || (Number(row.lease_until) <= Date.now() &&
          !((row.task_kind === 'workflow' || row.task_kind === 'activity') && row.started_event_id !== null))) return undefined;
        const idempotentLeaseUntil = Math.min(
          queryExpiresAt ?? Number.POSITIVE_INFINITY, Math.max(Number(row.lease_until), leaseUntil),
        );
        if (idempotentLeaseUntil !== Number(row.lease_until)) {
          const refreshed = await client.query<TaskRow>(`UPDATE tasks SET lease_until = $1
            WHERE id = $2 AND state = 'leased' AND task_token = $3 AND start_request_id = $4
              AND lease_until = $5 RETURNING *`, [idempotentLeaseUntil, taskId, taskToken, requestId, row.lease_until]);
          const refreshedRow = refreshed.rows[0];
          if (!refreshedRow) return undefined;
          const refreshedTask = leasedTask(refreshedRow);
          if (refreshedTask && matchingKinds.has(refreshedRow.task_kind as MatchingTaskKind)) {
            await this.host.writeMatchingTaskSnapshot(client, refreshedRow);
          }
          return refreshedTask;
        }
        return leasedTask(row);
      }
      if (row.state === 'leased' && (row.lease_until === null || Number(row.lease_until) > now)) return undefined;
      if (row.state !== 'queued' && row.state !== 'leased') return undefined;
      const matching = await client.query<{ revision: string | number }>(
        `SELECT revision FROM matching_task_outbox WHERE task_id = $1`, [taskId]);
      if (Number(matching.rows[0]?.revision) !== expectedMatchingRevision) return undefined;
      const updateNow = Date.now();
      if (effectiveLeaseUntil <= updateNow) return undefined;
      const leased = await client.query<TaskRow>(`UPDATE tasks SET state = 'leased', task_token = $1,
          lease_owner = 'matching-service', lease_until = $2, attempt = $3,
          started_event_id = NULL, start_request_id = $4
        WHERE id = $5 AND (state = 'queued' OR (state = 'leased' AND lease_until <= $6)) AND $2 > $6
        RETURNING *`,
      [taskToken, effectiveLeaseUntil, Math.max(Number(row.attempt) + 1, attempt), requestId, taskId, updateNow]);
      const leasedRow = leased.rows[0];
      if (!leasedRow) return undefined;
      const task = leasedTask(leasedRow);
      if (task && matchingKinds.has(leasedRow.task_kind as MatchingTaskKind)) {
        await this.host.writeMatchingTaskSnapshot(client, leasedRow);
      }
      await this.host.recordTaskQueueMetricEvent(client, row.poll_namespace_id, row.task_queue, row.task_kind,
        'dispatch', now, Number(row.priority_key), row.id);
      return task;
    });
  }

  taskStartTransactionContext(client: PoolClient): AsyncTaskStartTransactionContext {
    return {
      listHistory: async key => {
        const result = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
        [key.namespaceId, key.workflowId, key.runId]);
        return result.rows.map(row => new Uint8Array(row.event_data));
      },
      listHistoryPage: async (key, afterEventId, pageSize) => {
        const result = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id > $4
          ORDER BY event_id LIMIT $5`,
        [key.namespaceId, key.workflowId, key.runId, afterEventId, pageSize]);
        return result.rows.map(row => new Uint8Array(row.event_data));
      },
      getWorkflowHistoryReadVersion: key => postgresWorkflowHistoryReadVersion(client, key),
      getNamespaceById: async namespaceId => {
        const result = await client.query<NamespaceRow>(`SELECT * FROM namespaces WHERE id = $1`, [namespaceId]);
        return result.rows[0] ? namespaceRecord(result.rows[0]) : undefined;
      },
      getWorkerDeployment: async (namespaceId, name) => {
        const result = await client.query<{
          namespace_id: string; deployment_name: string; info_data: Buffer;
          conflict_version: string | number; create_request_id: string; created_at: string | number;
        }>(`SELECT * FROM worker_deployments WHERE namespace_id = $1 AND deployment_name = $2`, [namespaceId, name]);
        const row = result.rows[0];
        return row ? {
          namespaceId: row.namespace_id, name: row.deployment_name, infoData: new Uint8Array(row.info_data),
          conflictVersion: Number(row.conflict_version), createRequestId: row.create_request_id, createdAt: Number(row.created_at),
        } : undefined;
      },
      listWorkerDeployments: async (namespaceId, pageSize, offset) => {
        const result = await client.query<{
          namespace_id: string; deployment_name: string; info_data: Buffer;
          conflict_version: string | number; create_request_id: string; created_at: string | number;
        }>(`SELECT * FROM worker_deployments WHERE namespace_id = $1
          ORDER BY deployment_name LIMIT $2 OFFSET $3`, [namespaceId, pageSize, offset]);
        return result.rows.map(row => ({
          namespaceId: row.namespace_id, name: row.deployment_name, infoData: new Uint8Array(row.info_data),
          conflictVersion: Number(row.conflict_version), createRequestId: row.create_request_id, createdAt: Number(row.created_at),
        }));
      },
      listWorkerDeploymentsPage: async (namespaceId, pageSize, cursor) => {
        if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000 ||
          (cursor !== undefined && (!cursor.deploymentName || typeof cursor.deploymentName !== 'string'))) {
          throw new RangeError('Worker Deployment page size or cursor is invalid');
        }
        const result = cursor
          ? await client.query<{
            namespace_id: string; deployment_name: string; info_data: Buffer;
            conflict_version: string | number; create_request_id: string; created_at: string | number;
          }>(`SELECT * FROM worker_deployments WHERE namespace_id = $1 AND deployment_name > $2
            ORDER BY deployment_name LIMIT $3`, [namespaceId, cursor.deploymentName, pageSize + 1])
          : await client.query<{
            namespace_id: string; deployment_name: string; info_data: Buffer;
            conflict_version: string | number; create_request_id: string; created_at: string | number;
          }>(`SELECT * FROM worker_deployments WHERE namespace_id = $1
            ORDER BY deployment_name LIMIT $2`, [namespaceId, pageSize + 1]);
        const hasMore = result.rows.length > pageSize;
        const records = result.rows.slice(0, pageSize).map(row => ({
          namespaceId: row.namespace_id, name: row.deployment_name, infoData: new Uint8Array(row.info_data),
          conflictVersion: Number(row.conflict_version), createRequestId: row.create_request_id, createdAt: Number(row.created_at),
        }));
        const nextCursor = hasMore && records.length ? { deploymentName: records.at(-1)!.name } : undefined;
        return { records, hasMore, ...(nextCursor ? { nextCursor } : {}) };
      },
      countWorkerDeployments: async namespaceId => {
        const result = await client.query<{ count: string | number }>(
          `SELECT COUNT(*) AS count FROM worker_deployments WHERE namespace_id = $1`, [namespaceId]);
        return Number(result.rows[0]?.count ?? 0);
      },
      listWorkerDeploymentVersions: async (namespaceId, deploymentName) => {
        const result = await client.query<{
          namespace_id: string; deployment_name: string; build_id: string; info_data: Buffer;
          create_request_id: string; created_at: string | number;
        }>(`SELECT * FROM worker_deployment_versions WHERE namespace_id = $1 AND deployment_name = $2
          ORDER BY created_at DESC, build_id`, [namespaceId, deploymentName]);
        return result.rows.map(row => ({
          namespaceId: row.namespace_id, deploymentName: row.deployment_name, buildId: row.build_id,
          infoData: new Uint8Array(row.info_data), createRequestId: row.create_request_id, createdAt: Number(row.created_at),
        }));
      },
      listWorkerDeploymentPollers: async (namespaceId, deploymentName, buildId) => {
        const result = await client.query<{
          namespace_id: string; deployment_name: string; build_id: string; task_queue: string;
          task_queue_type: number; identity: string; worker_instance_key: string; last_poll_time: string | number;
        }>(`SELECT * FROM worker_deployment_pollers
          WHERE namespace_id = $1 AND deployment_name = $2 AND build_id = $3
          ORDER BY task_queue, worker_instance_key`, [namespaceId, deploymentName, buildId]);
        return result.rows.map(row => ({
          namespaceId: row.namespace_id, deploymentName: row.deployment_name, buildId: row.build_id,
          taskQueue: row.task_queue, taskQueueType: Number(row.task_queue_type), identity: row.identity,
          workerInstanceKey: row.worker_instance_key, lastPollTime: Number(row.last_poll_time),
        }));
      },
      getActivityExecutionOptions: async key => {
        const result = await client.query<{ options_data: Buffer }>(`SELECT options_data FROM activity_execution_options
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
        return result.rows[0] ? new Uint8Array(result.rows[0].options_data) : undefined;
      },
      getScheduledActivityOptions: async (key, scheduledEventId) => {
        const result = await client.query<{ options_data: Buffer }>(`SELECT options_data FROM scheduled_activity_options
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        return result.rows[0] ? new Uint8Array(result.rows[0].options_data) : undefined;
      },
      getActivityPause: async (key, scheduledEventId) => {
        const result = await client.query<{
          namespace_id: string; workflow_id: string; run_id: string; scheduled_event_id: string | number;
          paused: boolean; reset_attempts: boolean; paused_at: string | number;
          identity: string; reason: string; updated_at: string | number;
        }>(`SELECT * FROM activity_pause_states
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        const row = result.rows[0];
        return row ? {
          namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
          scheduledEventId: Number(row.scheduled_event_id), paused: row.paused, resetAttempts: row.reset_attempts,
          pausedAt: Number(row.paused_at), identity: row.identity, reason: row.reason, updatedAt: Number(row.updated_at),
        } : undefined;
      },
      getWorkflowQuery: async queryId => {
        const result = await client.query<{
          query_id: string; query_data: Buffer; result_data: Buffer | null;
          state: WorkflowQueryRecord['state']; expires_at: string | number;
        }>(`SELECT query_id, query_data, result_data, state, expires_at FROM workflow_queries WHERE query_id = $1`, [queryId]);
        const row = result.rows[0];
        return row ? {
          queryId: row.query_id, queryData: new Uint8Array(row.query_data),
          ...(row.result_data ? { resultData: new Uint8Array(row.result_data) } : {}),
          state: row.state, expiresAt: Number(row.expires_at),
        } : undefined;
      },
      expireWorkflowQuery: async queryId => {
        const query = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(
          `SELECT namespace_id, workflow_id, run_id FROM workflow_queries WHERE query_id = $1`, [queryId]);
        const owner = query.rows[0];
        if (!owner) return;
        await client.query(`UPDATE workflow_queries SET state = 'expired'
          WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND state = 'pending'`,
        [queryId, owner.namespace_id, owner.workflow_id, owner.run_id]);
        const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
          WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
            AND task_kind = 'workflow-query' AND state IN ('queued', 'leased') RETURNING *`,
        [queryId, owner.namespace_id, owner.workflow_id, owner.run_id]);
        for (const row of completed.rows) {
          if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
            await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
          }
        }
      },
      setActivityPause: async pause => {
        await this.host.assertNamespaceCanProgress(client, pause.namespaceId);
        await client.query(`INSERT INTO activity_pause_states(
            namespace_id, workflow_id, run_id, scheduled_event_id, paused, reset_attempts,
            paused_at, identity, reason, updated_at
          ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
          ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
            paused = EXCLUDED.paused, reset_attempts = EXCLUDED.reset_attempts,
            paused_at = CASE WHEN EXCLUDED.paused THEN EXCLUDED.paused_at ELSE activity_pause_states.paused_at END,
            identity = EXCLUDED.identity, reason = EXCLUDED.reason, updated_at = EXCLUDED.updated_at`,
        [pause.namespaceId, pause.workflowId, pause.runId, pause.scheduledEventId, pause.paused, pause.resetAttempts,
          pause.pausedAt, pause.identity, pause.reason, pause.updatedAt]);
        if (pause.paused) {
          await client.query(`UPDATE tasks SET state = 'queued', task_token = NULL, lease_owner = NULL, lease_until = NULL,
              available_at = $1, started_event_id = NULL
            WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND scheduled_event_id = $5
              AND task_kind = 'timeout' AND timeout_type LIKE 'activity-%' AND state IN ('queued', 'leased')`,
          [deferredActivityTimeoutAt(pause), pause.namespaceId, pause.workflowId,
            pause.runId, pause.scheduledEventId]);
        }
      },
      countWorkflowRules: async namespaceId => {
        const result = await client.query<{ count: string | number }>(
          `SELECT COUNT(*) AS count FROM workflow_rules WHERE namespace_id = $1`, [namespaceId]);
        return Number(result.rows[0]?.count ?? 0);
      },
      hasWorkflowRuleApplication: async (namespaceId, ruleId, key, scheduledEventId) => {
        const result = await client.query(`SELECT 1 FROM workflow_rule_applications
          WHERE namespace_id = $1 AND rule_id = $2 AND workflow_id = $3 AND run_id = $4 AND scheduled_event_id = $5`,
        [namespaceId, ruleId, key.workflowId, key.runId, scheduledEventId]);
        return result.rowCount === 1;
      },
      getWorkerBuildIdCompatibility: async (namespaceId, taskQueue) => {
        const result = await client.query<{ sets_json: string[][] | string }>(
          `SELECT sets_json FROM worker_build_id_compatibility WHERE namespace_id = $1 AND task_queue = $2`,
        [namespaceId, taskQueue]);
        return result.rows[0] ? jsonValue(result.rows[0].sets_json) : [];
      },
      getWorkerVersioningRules: async (namespaceId, taskQueue) => {
        const result = await client.query<{
          namespace_id: string; task_queue: string; assignment_rules_json: unknown;
          compatible_redirect_rules_json: unknown; conflict_version: string | number; updated_at: string | number;
        }>(`SELECT * FROM worker_versioning_rules WHERE namespace_id = $1 AND task_queue = $2`, [namespaceId, taskQueue]);
        const row = result.rows[0];
        return row ? {
          namespaceId: row.namespace_id, taskQueue: row.task_queue,
          assignmentRules: jsonValue(row.assignment_rules_json as string | WorkerVersioningRulesRecord['assignmentRules']),
          compatibleRedirectRules: jsonValue(row.compatible_redirect_rules_json as string | WorkerVersioningRulesRecord['compatibleRedirectRules']),
          conflictVersion: Number(row.conflict_version), updatedAt: Number(row.updated_at),
        } : { namespaceId, taskQueue, assignmentRules: [], compatibleRedirectRules: [], conflictVersion: 0, updatedAt: 0 };
      },
      listCustomSearchAttributes: async namespaceId => {
        const result = await client.query<{ attribute_name: string; indexed_value_type: number }>(
          `SELECT attribute_name, indexed_value_type FROM custom_search_attributes
            WHERE namespace_id = $1 ORDER BY attribute_name`, [namespaceId]);
        const namespaceAttributes = Object.fromEntries(result.rows.map(row => [row.attribute_name, Number(row.indexed_value_type)]));
        if (!this.host.clusterSearchAttributesEnabled) return namespaceAttributes;
        const cluster = await this.host.clusterSearchAttributesInsideTransaction(client);
        return { ...cluster.attributes, ...namespaceAttributes };
      },
      listWorkerBuildIdPollers: async (namespaceId, taskQueue, buildId) => {
        const result = await client.query<{
          namespace_id: string; task_queue: string; build_id: string; task_queue_type: number;
          identity: string; worker_instance_key: string; last_poll_time: string | number;
        }>(`SELECT * FROM worker_build_id_pollers WHERE namespace_id = $1
            AND ($2::text IS NULL OR task_queue = $2)
            AND ($3::text IS NULL OR build_id = $3)
          ORDER BY task_queue, build_id, task_queue_type, worker_instance_key`,
        [namespaceId, taskQueue ?? null, buildId ?? null]);
        return result.rows.map(row => ({
          namespaceId: row.namespace_id, taskQueue: row.task_queue, buildId: row.build_id,
          taskQueueType: Number(row.task_queue_type), identity: row.identity,
          workerInstanceKey: row.worker_instance_key, lastPollTime: Number(row.last_poll_time),
        }));
      },
      hasWorkerBuildIdPoller: async (namespaceId, taskQueue, buildId) => {
        const result = await client.query(
          `SELECT 1 FROM worker_build_id_pollers
            WHERE namespace_id = $1 AND task_queue = $2 AND build_id = $3 LIMIT 1`,
          [namespaceId, taskQueue, buildId],
        );
        return result.rowCount === 1;
      },
      listWorkflowRules: async (namespaceId, pageSize, offset) => {
        const result = await client.query<{
          namespace_id: string; rule_id: string; rule_data: Buffer;
          create_request_id: string; scan_job_id: string; created_at: string | number;
          expiration_time: string | number | null;
        }>(`SELECT * FROM workflow_rules WHERE namespace_id = $1
          ORDER BY created_at, rule_id LIMIT $2 OFFSET $3`, [namespaceId, pageSize, offset]);
        return result.rows.map(row => ({
          namespaceId: row.namespace_id, ruleId: row.rule_id, ruleData: new Uint8Array(row.rule_data),
          createRequestId: row.create_request_id, scanJobId: row.scan_job_id, createdAt: Number(row.created_at),
          expirationTime: row.expiration_time === null ? null : Number(row.expiration_time),
        }));
      },
      recordWorkflowRuleApplication: async (namespaceId, ruleId, key, scheduledEventId) => {
        await this.host.assertNamespaceCanProgress(client, namespaceId);
        await client.query(`INSERT INTO workflow_rule_applications(
            namespace_id, rule_id, workflow_id, run_id, scheduled_event_id, applied_at
          ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
        [namespaceId, ruleId, key.workflowId, key.runId, scheduledEventId, Date.now()]);
      },
      countWorkflows: async (namespaceId, filter) => {
        const compiled = postgresWorkflowFilterSql(namespaceId, filter);
        const result = await client.query<{ count: string | number }>(
          `SELECT COUNT(*) AS count FROM workflow_executions AS executions WHERE ${compiled.sql}`, compiled.values);
        return Number(result.rows[0]?.count ?? 0);
      },
      getActivityExecutionState: async (key, scheduledEventId) => {
        const result = await client.query<{ state_json: ActivityExecutionStateRecord | string }>(`SELECT state_json
          FROM activity_execution_states
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
        const value = result.rows[0]?.state_json;
        return typeof value === 'string' ? JSON.parse(value) as ActivityExecutionStateRecord : value;
      },
      getTaskQueueConfig: async (namespaceId, taskQueue, taskQueueType) => {
        const result = await client.query<{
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
      },
    };
  }
}
