/**
 * The life of a task after it is queued: leasing (alone or together with the started event),
 * starting, completing (with or without appending history), requeueing expired leases, reading task
 * state by token, and the async variants used through asyncifySQLiteEventStore.
 *
 * Invariants:
 * - Task-start operations return undefined unless this process owns every History shard
 *   (isHistoryShardOwner).
 * - The synchronous variants run in one db.transaction. The async variants run in
 *   withAsyncSqliteTransaction (BEGIN IMMEDIATE ... COMMIT, rolled back on any error) because their
 *   started-event factories may await. leaseTaskAndAppendHistory's body is a generator driven by
 *   runGeneratorSynchronously or runGeneratorAsynchronously, so its two variants share one
 *   implementation.
 * - The transaction context handed to started-event factories is the store itself
 *   (host.eventStore), wrapped by asyncTaskStartTransactionContext for the async variants.
 */
import { randomBytes } from 'node:crypto';
import { ActivityTimeoutConflictError, assertWorkflowVersion, WorkflowBufferedEventsConflictError } from '../domain.js';
import { type ActivityCommitCondition, assertActivityAttempt, needsActivityStateCheck } from './activity-commit.js';
import { byteArrayListsEqual, eventAttributes, historyEventId } from '../history/events.js';
import {
  matchingTaskFairnessFinish,
  matchingTaskFairnessVirtualTime,
  matchingTaskFairnessVirtualTimeKey,
  matchingTaskFairnessWeight,
} from '../matching/matching-task-store.js';
import { compareStringsOrdinal } from '../string-order.js';
import type {
  LeasedTask,
  MatchingTaskKind,
  NewTask,
  TaskStartInfo,
  WorkflowKey,
  WorkflowRecord,
  TaskStateRecord,
  WorkflowVersioningTransitionUpdate,
  ActivityExecutionStateRecord,
  WorkflowHistoryLimitExceededError,
} from '../domain.js';
import {
  type TaskStartTransactionContext,
  type StartedEventFactory,
  type TaskEligibility,
  type AsyncTaskLeaseDuration,
  type AsyncStartedEventFactory,
  type AsyncTaskEligibility,
  asyncTaskStartTransactionContext,
  type AsyncTaskStartTransactionContext,
  type StartedEventResult,
  type LeasedTaskStartResult,
  type CompleteSpeculativeWorkflowTaskOptions,
  type CompleteTaskOptions,
} from './store.js';
import { type TaskRow, leasedTask } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export function runGeneratorSynchronously<T>(generator: Generator<unknown, T, unknown>): T {
  let step = generator.next();
  while (!step.done) {
    const yielded = step.value;
    if (yielded !== null && (typeof yielded === 'object' || typeof yielded === 'function') &&
      typeof (yielded as { then?: unknown }).then === 'function') {
      throw new Error('A synchronous SQLite transaction callback returned a promise');
    }
    step = generator.next(yielded);
  }
  return step.value;
}

export async function runGeneratorAsynchronously<T>(generator: Generator<unknown, T, unknown>): Promise<T> {
  let step = generator.next();
  while (!step.done) step = generator.next(await step.value);
  return step.value;
}

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteTaskLifecycleStoreHost = Pick<SQLiteEventStoreHost,
  'eventStore' | 'db' | 'statement' | 'localClusterName' | 'isHistoryShardOwner' | 'recordTaskQueueMetricEvent'
  | 'getTaskQueueConfig' | 'recordWorkflowRuleApplicationInsideTransaction' | 'getWorkflow'
  | 'assertNamespaceCanProgress'
  | 'invalidateTasksInsideTransaction' | 'updateWorkflowReportedProblemsInsideTransaction'
  | 'rollbackTransientWorkflowTaskInsideTransaction' | 'setActivityPauseInsideTransaction'
  | 'getActivityExecutionState' | 'clearActivityExecutionStateInsideTransaction'
  | 'setActivityExecutionStateInsideTransaction' | 'queueWorkflowReplicationInsideTransaction' | 'insertTask'
  | 'taskQueueRateBucket' | 'consumeTaskQueueRateBucket' | 'updateStickyTaskQueueInsideTransaction'
  | 'insertWorkflowInsideTransaction' | 'appendHistoryInsideTransaction'
  | 'carryWorkflowCallbacksInsideTransaction'
>;

export class SQLiteTaskLifecycleStore {
  private lastLeasedUnroutedTask: { namespaceId: string; kind: NewTask['kind'] } | undefined;

  constructor(private readonly host: SQLiteTaskLifecycleStoreHost) {}

  leaseTask(namespaceId: string, taskQueue: string, kind: NewTask['kind'], owner: string, leaseMs: number): LeasedTask | undefined {
    if (!this.host.isHistoryShardOwner()) return undefined;
    const unrouted = taskQueue === '' && kind !== 'worker-command';
    const recentlyLeased = unrouted && this.lastLeasedUnroutedTask?.namespaceId === namespaceId &&
      this.lastLeasedUnroutedTask.kind === kind;
    if (unrouted && !recentlyLeased) {
      // Avoid taking a write lock for empty background queues. The transaction still selects
      // and validates the task whenever this read finds a possible lease.
      const now = Date.now();
      // Search leases by expiry so unexpired leases do not require scanning the queue.
      const due = this.host.statement(`SELECT 1 FROM tasks AS task
        WHERE task.poll_namespace_id = ? AND task.task_queue = '' AND task.task_kind = ?
          AND task.state = 'queued' AND task.available_at <= ?
        UNION ALL
        SELECT 1 FROM tasks AS task INDEXED BY tasks_queue_leases
        WHERE task.poll_namespace_id = ? AND task.task_queue = '' AND task.task_kind = ?
          AND task.state = 'leased' AND task.lease_until <= ? AND task.available_at <= ?
          AND (task.task_kind NOT IN ('workflow', 'activity') OR task.started_event_id IS NULL)
        LIMIT 1`).get(namespaceId, kind, now, namespaceId, kind, now, now);
      if (!due) return undefined;
    }
    const transaction = this.host.db.transaction(() => {
      const now = Date.now();
      const isUnroutedWorkerCommand = taskQueue === '' && kind === 'worker-command';
      const queuePredicate = isUnroutedWorkerCommand
        ? "task.task_kind = 'worker-command'"
        : 'task.task_queue = ? AND task.task_kind = ?';
      const queueValues = isUnroutedWorkerCommand ? [namespaceId, now, now, now, this.host.localClusterName]
        : [namespaceId, taskQueue, kind, now, now, now, this.host.localClusterName];
      const pausedWorkflowPredicate = kind === 'workflow' || kind === 'workflow-query' || kind === 'activity'
        ? `AND NOT EXISTS (
            SELECT 1 FROM workflow_executions AS execution
            WHERE execution.namespace_id = task.namespace_id
              AND execution.workflow_id = task.workflow_id
              AND execution.run_id = task.run_id
              AND execution.status = 'paused'
          )`
        : '';
      const token = randomBytes(32).toString('base64url');
      const leaseUntil = now + leaseMs;
      const order = kind === 'timer' || kind === 'timeout'
        ? 'task.available_at ASC, task.created_at ASC, task.temporal_task_id ASC, task.id ASC'
        : 'task.created_at ASC, task.id ASC';
      const leased = this.host.statement(`
        UPDATE tasks
        SET state = 'leased', task_token = ?, lease_owner = ?, lease_until = ?, attempt = attempt + 1,
          started_event_id = NULL, start_request_id = ''
        WHERE id = (
          SELECT task.id FROM tasks AS task
          WHERE task.poll_namespace_id = ? AND ${queuePredicate}
            AND ((task.state = 'queued' AND task.available_at <= ?) OR
              (task.state = 'leased' AND task.lease_until <= ? AND task.available_at <= ?
                AND (task.task_kind NOT IN ('workflow', 'activity') OR task.started_event_id IS NULL)))
            AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = task.namespace_id
              AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
            ${pausedWorkflowPredicate}
          ORDER BY ${order}
          LIMIT 1
        ) AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?
          AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
        RETURNING *
      `).get(token, owner, leaseUntil, ...queueValues, now) as TaskRow | undefined;
      if (!leased) return undefined;
      this.host.recordTaskQueueMetricEvent(namespaceId, taskQueue, kind, 'dispatch', now, leased.priority_key, leased.id);
      return leasedTask(leased);
    });
    const leased = transaction.immediate();
    if (unrouted) {
      // Consecutive leases from the same queue can skip the read until a lease finds no work.
      if (!leased) this.lastLeasedUnroutedTask = undefined;
      else if (!recentlyLeased) this.lastLeasedUnroutedTask = { namespaceId, kind };
    }
    return leased;
  }

  leaseTaskAndAppendHistory(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number | ((task: LeasedTask, workflow: WorkflowRecord, transaction?: TaskStartTransactionContext) => number),
    buildStartedEvent: StartedEventFactory,
    canLease?: TaskEligibility,
    appendStartedEvent = true,
    queueConfigOverrides: Record<string, unknown> = {},
  ): { task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined {
    if (!this.host.isHistoryShardOwner()) return undefined;
    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const transaction = this.host.db.transaction(() => runGeneratorSynchronously(
      this.leaseTaskAndAppendHistoryOperation(
        namespaceId, taskQueue, kind, owner, leaseMs, buildStartedEvent, canLease, appendStartedEvent,
        queueConfigOverrides, this.host.eventStore,
        historyLimit,
      ),
    ));
    const result = transaction();
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  async leaseTaskAndAppendHistoryAsync(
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
    if (!this.host.isHistoryShardOwner()) return undefined;
    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const result = await this.withAsyncSqliteTransaction(() => runGeneratorAsynchronously(
      this.leaseTaskAndAppendHistoryOperation(
        namespaceId,
        taskQueue,
        kind,
        owner,
        leaseMs,
        buildStartedEvent,
        canLease,
        appendStartedEvent,
        queueConfigOverrides,
        asyncTaskStartTransactionContext(this.host.eventStore),
        historyLimit,
      ),
    ));
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  private *leaseTaskAndAppendHistoryOperation(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: AsyncTaskLeaseDuration | ((task: LeasedTask, workflow: WorkflowRecord, transaction?: TaskStartTransactionContext) => number),
    buildStartedEvent: StartedEventFactory | AsyncStartedEventFactory,
    canLease: TaskEligibility | AsyncTaskEligibility | undefined,
    appendStartedEvent: boolean,
    queueConfigOverrides: Record<string, unknown>,
    transactionContext: TaskStartTransactionContext | AsyncTaskStartTransactionContext,
    historyLimit: { exceeded?: WorkflowHistoryLimitExceededError },
  ): Generator<unknown, { task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined, unknown> {
    const now = Date.now();
    if (kind === 'workflow') {
      this.host.statement(`
        UPDATE workflow_queries SET state = 'expired'
        WHERE namespace_id = ? AND state = 'pending' AND expires_at <= ?
      `).run(namespaceId, now);
      this.host.statement(`
        UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE id IN (
          SELECT task.id FROM tasks AS task INDEXED BY tasks_query_cleanup_by_namespace
          JOIN workflow_queries AS query ON query.query_id = task.query_id
          WHERE task.namespace_id = ? AND query.namespace_id = task.namespace_id
            AND query.workflow_id = task.workflow_id AND query.run_id = task.run_id AND query.state <> 'pending'
            AND task.task_kind = 'workflow-query' AND task.state = 'queued'
        )
      `).run(namespaceId);
    }
    const taskQueueType = kind === 'activity' ? 2
      : (kind === 'workflow' || kind === 'workflow-query') ? 1
        : (kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback' || kind === 'nexus-external') ? 3 : 0;
    const queueConfig = {
      ...(taskQueueType ? (this.host.getTaskQueueConfig(namespaceId, taskQueue, taskQueueType)?.config ?? {}) : {}),
      ...queueConfigOverrides,
      // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged from sqlite-store.ts (on the explicit-any allowlist)
      } as Record<string, any>;
      const fairnessEnabled = queueConfig.fairnessEnabled === true;
      const configuredConcurrency = Number(queueConfig.queueConcurrencyLimit?.concurrencyLimit?.concurrentTasks);
      if (taskQueueType && Number.isFinite(configuredConcurrency)) {
        const countKinds = taskQueueType === 1 ? ['workflow', 'workflow-query']
          : taskQueueType === 2 ? ['activity'] : ['nexus', 'nexus-cancel', 'nexus-handler-callback', 'nexus-external'];
        const active = this.host.statement(`SELECT COUNT(*) AS count FROM tasks
          WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${countKinds.map(() => '?').join(', ')})
            AND state = 'leased' AND (lease_until > ? OR
              (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))`)
          .get(namespaceId, taskQueue, ...countKinds, now) as { count: number };
        if (active.count >= Math.max(0, configuredConcurrency)) return undefined;
      }
      const queueRate = queueConfig.queueRateLimit?.rateLimit?.requestsPerSecond;
      const queueRateState = taskQueueType && typeof queueRate === 'number' && Number.isFinite(queueRate)
        ? this.host.taskQueueRateBucket(namespaceId, taskQueue, taskQueueType, 0, '', Math.max(0, queueRate), now)
        : undefined;
      if (queueRateState && queueRateState.tokens < 1) return undefined;

      const initialTaskPageSize = 8;
      const taskPageSize = 64;
      type FairnessGroup = {
        priority_key: number;
        fairness_key: string;
        firstPage?: TaskRow[];
        firstPageSize?: number;
      };
      const selectPriorityPage = (afterPriorityKey?: number, pageSize = taskPageSize): TaskRow[] => {
        const priorityFilter = afterPriorityKey === undefined ? '' : 'AND priority_key > ?';
        const priorityParams = afterPriorityKey === undefined ? [] : [afterPriorityKey];
        return this.host.statement(`WITH next_priority AS (
            SELECT MIN(priority_key) AS priority_key FROM tasks
            WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ?
              AND ((state = 'queued' AND available_at <= ?) OR
                (state = 'leased' AND lease_until <= ? AND available_at <= ?
                  AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
              AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
                AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
              ${priorityFilter}
          )
          SELECT * FROM tasks
          WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ?
            AND priority_key = (SELECT priority_key FROM next_priority)
            AND ((state = 'queued' AND available_at <= ?) OR
              (state = 'leased' AND lease_until <= ? AND available_at <= ?
                AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
            AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
              AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
          ORDER BY created_at ASC, id ASC LIMIT ${pageSize}`).all(namespaceId, taskQueue, kind, now,
          now, now, this.host.localClusterName, ...priorityParams,
        namespaceId, taskQueue, kind, now, now, now, this.host.localClusterName) as TaskRow[];
      };
      let fairnessGroups: FairnessGroup[];
      if (fairnessEnabled) {
        fairnessGroups = this.host.statement(`SELECT DISTINCT priority_key, fairness_key FROM tasks
          WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ?
            AND ((state = 'queued' AND available_at <= ?) OR
              (state = 'leased' AND lease_until <= ? AND available_at <= ?
                AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
            AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
              AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
          ORDER BY priority_key, fairness_key`).all(namespaceId, taskQueue, kind, now,
          now, now, this.host.localClusterName) as FairnessGroup[];
      } else {
        const firstPage = selectPriorityPage(undefined, initialTaskPageSize);
        fairnessGroups = firstPage.length
          ? [{ priority_key: firstPage[0]!.priority_key, fairness_key: '', firstPage,
            firstPageSize: initialTaskPageSize }]
          : [];
      }
      const eligible: Array<{ row: TaskRow; workflow: WorkflowRecord }> = [];
      for (let groupIndex = 0; groupIndex < fairnessGroups.length; groupIndex++) {
        const group = fairnessGroups[groupIndex]!;
        let firstPage = group.firstPage;
        let nextPageSize = group.firstPageSize ?? initialTaskPageSize;
        let afterCreatedAt = -1;
        let afterId = '';
        let found: { row: TaskRow; workflow: WorkflowRecord } | undefined;
        while (!found) {
          const rows = firstPage ?? this.host.statement(`SELECT * FROM tasks
            WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ?
              AND priority_key = ? AND (? = 0 OR fairness_key = ?)
              AND ((state = 'queued' AND available_at <= ?) OR
                (state = 'leased' AND lease_until <= ? AND available_at <= ?
                  AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
              AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id
                AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
              AND (created_at > ? OR (created_at = ? AND id > ?))
            ORDER BY created_at ASC, id ASC LIMIT ${nextPageSize}`)
            .all(namespaceId, taskQueue, kind, group.priority_key, fairnessEnabled ? 1 : 0, group.fairness_key,
              now, now, now, this.host.localClusterName, afterCreatedAt, afterCreatedAt, afterId) as TaskRow[];
          firstPage = undefined;
          if (!rows.length) break;
          for (const row of rows) {
            afterCreatedAt = row.created_at;
            afterId = row.id;
            const provisional = leasedTask({
              ...row,
              task_token: 'eligibility-check',
              lease_owner: owner,
              lease_until: now + 60_000,
              attempt: row.attempt + 1,
            });
            if (!provisional) continue;
            const candidateWorkflow = this.host.getWorkflow(provisional);
            if (!candidateWorkflow) {
              this.host.statement(`UPDATE tasks SET state = 'completed', task_token = NULL,
                lease_owner = NULL, lease_until = NULL
                WHERE id = ? AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?
                  AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))`)
                .run(row.id, now);
              continue;
            }
            if ((kind === 'workflow' || kind === 'workflow-query' || kind === 'activity') && candidateWorkflow.status === 'paused') continue;
            if (kind === 'activity' && candidateWorkflow.versioningTransitionActive) continue;
            if ((kind === 'workflow' || kind === 'activity') &&
              candidateWorkflow.status !== 'running' && candidateWorkflow.status !== 'paused') {
              this.host.statement(`UPDATE tasks SET state = 'completed', task_token = NULL,
                lease_owner = NULL, lease_until = NULL
                WHERE id = ? AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?
                  AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))`)
                .run(row.id, now);
              continue;
            }
            // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged from sqlite-store.ts (on the explicit-any allowlist)
            if (canLease && !(yield (canLease as (...args: any[]) => unknown)(provisional, candidateWorkflow, transactionContext))) continue;
            found = { row, workflow: candidateWorkflow };
            break;
          }
          if (found || rows.length < nextPageSize) break;
          nextPageSize = taskPageSize;
        }
        if (found) {
          eligible.push(found);
          if (!fairnessEnabled) break;
        } else if (!fairnessEnabled) {
          const nextPage = selectPriorityPage(group.priority_key, taskPageSize);
          if (nextPage.length) {
            fairnessGroups.push({ priority_key: nextPage[0]!.priority_key, fairness_key: '',
              firstPage: nextPage, firstPageSize: taskPageSize });
          }
        }
      }
      if (!eligible.length) return undefined;

      type FairnessCandidate = {
        row: TaskRow;
        workflow: WorkflowRecord;
        fairnessKey: string;
        fairnessWeight: number;
        virtualFinish: number;
        hasFairnessState: boolean;
      };
      let selected: { row: TaskRow; workflow: WorkflowRecord; fairnessKey: string;
        fairnessWeight: number; virtualFinish: number } | undefined;
      let fairnessRateState: { tokens: number; updatedAt: number } | undefined;
      if (!fairnessEnabled) {
        const item = eligible[0]!;
        selected = { ...item, fairnessKey: '', fairnessWeight: 1, virtualFinish: 1 };
      } else {
        const weightOverrides = (queueConfig.fairnessWeightOverrides ?? {}) as Record<string, number>;
        const fairnessRate = queueConfig.fairnessKeysRateLimitDefault?.rateLimit?.requestsPerSecond;
        const recentVirtualFinish = (priority: number, fairnessKey: string): number | undefined =>
          (this.host.statement(`SELECT virtual_finish FROM task_queue_fairness_state
            WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?
              AND priority_key = ? AND fairness_key = ? AND updated_at >= ?`)
            .get(namespaceId, taskQueue, taskQueueType, priority, fairnessKey, now - 60_000) as
            { virtual_finish: number } | undefined)?.virtual_finish;
        const candidatesByPriority = new Map<number, FairnessCandidate[]>();
        for (const item of eligible) {
          const priority = item.row.priority_key;
          const groups = candidatesByPriority.get(priority) ?? [];
          const fairnessKey = item.row.fairness_key;
          const weight = matchingTaskFairnessWeight(Number(weightOverrides[fairnessKey] ?? item.row.fairness_weight));
          const virtualFinish = recentVirtualFinish(priority, fairnessKey);
          groups.push({ ...item, fairnessKey, fairnessWeight: weight,
            virtualFinish: virtualFinish ?? 0, hasFairnessState: virtualFinish !== undefined });
          candidatesByPriority.set(priority, groups);
        }
        const priorityKeys = [...candidatesByPriority.keys()].sort((left, right) => left - right);
        for (const priority of priorityKeys) {
          const candidates = candidatesByPriority.get(priority)!;
          const activeVirtualTime = matchingTaskFairnessVirtualTime(candidates.map(candidate => ({
            hasFairnessState: candidate.hasFairnessState, virtualFinish: candidate.virtualFinish, weight: candidate.fairnessWeight,
          })), recentVirtualFinish(priority, matchingTaskFairnessVirtualTimeKey));
          const scored = candidates.map(candidate => ({
            ...candidate,
            virtualFinish: matchingTaskFairnessFinish(activeVirtualTime,
              { virtualFinish: candidate.virtualFinish, weight: candidate.fairnessWeight }),
          })).sort((left, right) => left.virtualFinish - right.virtualFinish ||
            compareStringsOrdinal(left.fairnessKey, right.fairnessKey) || left.row.created_at - right.row.created_at);
          for (const candidate of scored) {
            if (taskQueueType && typeof fairnessRate === 'number' && Number.isFinite(fairnessRate)) {
              fairnessRateState = this.host.taskQueueRateBucket(namespaceId, taskQueue, taskQueueType, 1,
                candidate.fairnessKey, Math.max(0, fairnessRate) * candidate.fairnessWeight, now);
              if (fairnessRateState.tokens < 1) continue;
            } else {
              fairnessRateState = undefined;
            }
            selected = candidate;
            break;
          }
          if (selected) break;
        }
      }
      if (!selected) return undefined;
      if (queueRateState) this.host.consumeTaskQueueRateBucket(namespaceId, taskQueue, taskQueueType, 0, '', queueRateState, now);
      if (fairnessRateState) this.host.consumeTaskQueueRateBucket(namespaceId, taskQueue, taskQueueType, 1,
        selected.fairnessKey, fairnessRateState, now);
      if (taskQueueType) {
        if (fairnessEnabled) {
          for (const fairnessKey of [selected.fairnessKey, matchingTaskFairnessVirtualTimeKey]) {
            this.host.statement(`INSERT INTO task_queue_fairness_state
              (namespace_id, task_queue, task_queue_type, priority_key, fairness_key, virtual_finish, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT(namespace_id, task_queue, task_queue_type, priority_key, fairness_key)
              DO UPDATE SET virtual_finish = excluded.virtual_finish, updated_at = excluded.updated_at`)
              .run(namespaceId, taskQueue, taskQueueType, selected.row.priority_key,
                fairnessKey, selected.virtualFinish, now);
          }
        } else this.host.statement(`INSERT INTO task_queue_fairness_state
          (namespace_id, task_queue, task_queue_type, priority_key, fairness_key, virtual_finish, updated_at)
          VALUES (?, ?, ?, ?, '', 1, ?)
          ON CONFLICT(namespace_id, task_queue, task_queue_type, priority_key, fairness_key)
          DO UPDATE SET virtual_finish = CASE WHEN task_queue_fairness_state.updated_at >= ?
            THEN task_queue_fairness_state.virtual_finish + 1 ELSE 1 END, updated_at = excluded.updated_at`)
          .run(namespaceId, taskQueue, taskQueueType, selected.row.priority_key, now, now - 60_000);
      }
      const candidate = selected.row;
      const workflow = selected.workflow;
      const token = randomBytes(32).toString('base64url');
      const provisional = leasedTask({
        ...candidate,
        task_token: token,
        lease_owner: owner,
        lease_until: now + 60_000,
        attempt: candidate.attempt + 1,
      });
      if (!provisional) throw new Error(`Task ${candidate.id} could not be prepared for leasing`);
      const requestedLease = (typeof leaseMs === 'function'
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged from sqlite-store.ts (on the explicit-any allowlist)
        ? yield (leaseMs as (...args: any[]) => unknown)(provisional, workflow, transactionContext)
        : leaseMs) as number;
      const leaseNow = Date.now();
      let leaseUntil = leaseNow + Math.max(1_000, requestedLease);
      if (kind === 'workflow-query') {
        const query = candidate.query_id ? this.host.statement(`SELECT state, expires_at FROM workflow_queries
          WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .get(candidate.query_id, candidate.namespace_id, candidate.workflow_id, candidate.run_id) as
            { state: string; expires_at: number } | undefined : undefined;
        if (!query || query.state !== 'pending' || query.expires_at <= leaseNow) {
          if (query?.state === 'pending') {
            this.host.statement(`UPDATE workflow_queries SET state = 'expired'
              WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending'`)
              .run(candidate.query_id, candidate.namespace_id, candidate.workflow_id, candidate.run_id);
          }
          this.host.statement(`UPDATE tasks SET state = 'completed', task_token = NULL,
            lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
            WHERE id = ? AND state IN ('queued', 'leased')`)
            .run(candidate.id);
          return undefined;
        }
        leaseUntil = Math.min(leaseUntil, query.expires_at);
        if (leaseUntil <= Date.now()) {
          if (query.expires_at <= Date.now()) {
            this.host.statement(`UPDATE workflow_queries SET state = 'expired'
              WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending'`)
              .run(candidate.query_id, candidate.namespace_id, candidate.workflow_id, candidate.run_id);
            this.host.statement(`UPDATE tasks SET state = 'completed', task_token = NULL,
              lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
              WHERE id = ? AND state IN ('queued', 'leased')`)
              .run(candidate.id);
          }
          return undefined;
        }
      }
      const leasedUpdate = this.host.statement(`
        UPDATE tasks
        SET state = 'leased', task_token = ?, lease_owner = ?, lease_until = ?, attempt = attempt + 1,
          started_event_id = NULL, start_request_id = ''
        WHERE id = ? AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?
          AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)))
        RETURNING *
      `).get(token, owner, leaseUntil, candidate.id, now) as TaskRow | undefined;
      if (leasedUpdate) this.host.recordTaskQueueMetricEvent(namespaceId, taskQueue, kind, 'dispatch', now, candidate.priority_key, candidate.id);
      const leased = leasedUpdate ?? this.host.statement('SELECT * FROM tasks WHERE id = ?').get(candidate.id) as TaskRow;
      const task = leasedTask(leased);
      if (!task) throw new Error(`Task ${candidate.id} could not be leased`);
      if (kind === 'workflow-query') {
        return { task, workflow, eventId: 0, eventData: new Uint8Array() };
      }
      if (kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback') {
        return { task, workflow, eventId: 0, eventData: new Uint8Array() };
      }
      if (!appendStartedEvent) return { task, workflow, eventId: 0, eventData: new Uint8Array() };
      const eventId = workflow.nextEventId;
      // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged from sqlite-store.ts (on the explicit-any allowlist)
      const built = (yield (buildStartedEvent as (...args: any[]) => unknown)(task, workflow, eventId, now, transactionContext)) as Uint8Array | StartedEventResult;
      const eventData = built instanceof Uint8Array ? built : (built as StartedEventResult).eventData;
      const transientHistoryEvents = built instanceof Uint8Array ? undefined : (built as StartedEventResult).transientHistoryEvents;
      const startedEventId = built instanceof Uint8Array ? eventId : ((built as StartedEventResult).startedEventId ?? eventId);
      const startedRequestId = String(eventAttributes(
        transientHistoryEvents?.[1] ?? eventData, 'workflowTaskStartedEventAttributes',
      )?.requestId ?? '');
      const additionalTasks = built instanceof Uint8Array ? [] : ((built as StartedEventResult).tasks ?? []);
      const deferHistoryEvent = built instanceof Uint8Array ? false : (built as StartedEventResult).deferHistoryEvent === true;
      const activityExecutionStateUpdate = built instanceof Uint8Array
        ? undefined : (built as StartedEventResult).activityExecutionStateUpdate;
      const versioningRevisionNumber = built instanceof Uint8Array
        ? undefined
        : (built as StartedEventResult).versioningRevisionNumber;
      const versioningTransition = built instanceof Uint8Array
        ? undefined
        : (built as StartedEventResult).versioningTransition;
      if (deferHistoryEvent) {
        if (!activityExecutionStateUpdate || task.kind !== 'activity') {
          throw new Error(`Task ${task.id} deferred a history event without activity execution state`);
        }
        return this.recordDeferredActivityStartInsideTransaction(task, workflow,
          String(activityExecutionStateUpdate.requestId ?? ''), activityExecutionStateUpdate, additionalTasks);
      }
      if (versioningRevisionNumber !== undefined) {
        if (!Number.isSafeInteger(versioningRevisionNumber) || versioningRevisionNumber < 0) {
          throw new Error(`Invalid workflow versioning revision number ${versioningRevisionNumber}`);
        }
        const revisionUpdate = this.host.statement(`UPDATE tasks SET versioning_revision_number = ?
          WHERE id = ? AND task_token = ? AND state = 'leased' AND lease_until > ?`)
          .run(versioningRevisionNumber, task.id, task.taskToken, Date.now());
        if (revisionUpdate.changes !== 1) throw new Error(`Task ${task.id} changed before its routing revision was persisted`);
        task.versioningRevisionNumber = versioningRevisionNumber;
      }
      if (transientHistoryEvents?.length) {
        if (task.kind !== 'workflow' || transientHistoryEvents.length !== 2 ||
          !transientHistoryEvents.every((event, index) => historyEventId(event) ===
            task.scheduledEventId + index)) {
          throw new Error(`Task ${task.id} returned an invalid transient workflow task history suffix`);
        }
        const transientState = {
          scheduledEventId: task.scheduledEventId,
          startedEventId,
          attempt: task.attempt,
        };
        const nextEventId = Math.max(workflow.nextEventId, startedEventId + 1);
        for (const additionalTask of additionalTasks) this.host.insertTask(additionalTask);
        const updated = this.host.statement(`UPDATE tasks SET started_event_id = ?, start_request_id = ?,
            transient_history_json = ?, versioning_revision_number = COALESCE(?, versioning_revision_number)
          WHERE id = ? AND task_token = ? AND state = 'leased' AND started_event_id IS NULL AND lease_until > ?`)
          .run(startedEventId, startedRequestId, JSON.stringify(transientHistoryEvents.map(event => Buffer.from(event).toString('base64'))),
            versioningRevisionNumber ?? null, task.id, task.taskToken, Date.now());
        if (updated.changes !== 1) throw new Error(`Task ${task.id} changed before its transient start was recorded`);
        this.host.statement(`UPDATE workflow_executions SET next_event_id = ?, transient_workflow_task_json = ?,
            state_transition_count = state_transition_count + 1,
            versioning_transition_active = CASE WHEN ? THEN 1 ELSE versioning_transition_active END,
            versioning_transition_target_json = CASE WHEN ? THEN ? ELSE versioning_transition_target_json END
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(nextEventId, JSON.stringify(transientState), versioningTransition?.active ? 1 : 0,
            versioningTransition?.active ? 1 : 0, versioningTransition?.target == null
              ? null : JSON.stringify(versioningTransition.target), task.namespaceId, task.workflowId, task.runId);
        const startedTask = leasedTask({
          ...leased,
          started_event_id: startedEventId,
          start_request_id: startedRequestId,
          transient_history_json: JSON.stringify(transientHistoryEvents.map(event => Buffer.from(event).toString('base64'))),
          versioning_revision_number: versioningRevisionNumber ?? leased.versioning_revision_number,
        });
        if (!startedTask) throw new Error(`Task ${task.id} could not be prepared after transient start`);
        this.host.queueWorkflowReplicationInsideTransaction(task);
        return {
          task: startedTask,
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
      const exceeded = this.host.appendHistoryInsideTransaction(task, [eventData], additionalTasks, undefined, undefined,
        versioningRevisionNumber, versioningTransition, { existingWorkflow: workflow });
      if (exceeded) {
        historyLimit.exceeded = exceeded;
        return undefined;
      }
      this.host.statement('UPDATE tasks SET started_event_id = ?, start_request_id = ? WHERE id = ?')
        .run(startedEventId, startedRequestId, task.id);
      return {
        task: { ...task, startedEventId },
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
        eventData,
      };
  }

  startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: StartedEventFactory,
    historyLimit?: { exceeded?: WorkflowHistoryLimitExceededError },
  ): LeasedTaskStartResult | undefined {
    const now = Date.now();
    const postCommitHistoryLimit = historyLimit ?? {};
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare(`SELECT * FROM tasks
        WHERE task_token = ? AND state = 'leased'
          AND (lease_until > ? OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))`)
        .get(taskToken, now) as TaskRow | undefined;
      if (!row) return undefined;
      const task = leasedTask(row);
      if (!task || (task.kind !== 'workflow' && task.kind !== 'activity')) return undefined;
      const workflow = this.host.getWorkflow(task);
      if (!workflow) return undefined;

      if (row.started_event_id !== null) {
        if (row.start_request_id !== requestId) return undefined;
        if (row.started_event_id === 0 && task.kind === 'activity') {
          const state = this.host.getActivityExecutionState(task, task.scheduledEventId);
          if (state?.requestId === requestId && state.state === 'started') {
            return { task, workflow, eventId: 0, eventData: new Uint8Array() };
          }
        }
        const event = this.host.db.prepare(`SELECT event_data FROM workflow_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
          .get(task.namespaceId, task.workflowId, task.runId, row.started_event_id) as { event_data: Buffer } | undefined;
        if (!event && !row.transient_history_json) return undefined;
        return {
          task,
          workflow,
          eventId: row.started_event_id,
          eventData: event ? new Uint8Array(event.event_data) : new Uint8Array(),
        };
      }
      if (row.start_request_id) return undefined;

      const built = buildStartedEvent(task, workflow, workflow.nextEventId, now, this.host.eventStore);
      const eventData = built instanceof Uint8Array ? built : (built as StartedEventResult).eventData;
      const additionalTasks = built instanceof Uint8Array ? [] : ((built as StartedEventResult).tasks ?? []);
      const versioningRevisionNumber = built instanceof Uint8Array
        ? undefined
        : (built as StartedEventResult).versioningRevisionNumber;
      const versioningTransition = built instanceof Uint8Array
        ? undefined
        : (built as StartedEventResult).versioningTransition;
      const transientHistoryEvents = built instanceof Uint8Array
        ? undefined : (built as StartedEventResult).transientHistoryEvents;
      const deferHistoryEvent = built instanceof Uint8Array ? false : (built as StartedEventResult).deferHistoryEvent === true;
      const activityExecutionStateUpdate = built instanceof Uint8Array
        ? undefined : (built as StartedEventResult).activityExecutionStateUpdate;
      const startedEventId = built instanceof Uint8Array
        ? workflow.nextEventId : (built as StartedEventResult).startedEventId ?? workflow.nextEventId;
      if (versioningRevisionNumber !== undefined) {
        if (!Number.isSafeInteger(versioningRevisionNumber) || versioningRevisionNumber < 0) {
          throw new Error(`Invalid workflow versioning revision number ${versioningRevisionNumber}`);
        }
        const revisionUpdate = this.host.db.prepare(`UPDATE tasks SET versioning_revision_number = ?
          WHERE id = ? AND task_token = ? AND state = 'leased' AND started_event_id IS NULL AND lease_until > ?`)
          .run(versioningRevisionNumber, task.id, taskToken, Date.now());
        if (revisionUpdate.changes !== 1) return undefined;
        task.versioningRevisionNumber = versioningRevisionNumber;
      }
      if (deferHistoryEvent) {
        if (!activityExecutionStateUpdate || task.kind !== 'activity') {
          throw new Error(`Task ${task.id} deferred a history event without activity execution state`);
        }
        return this.recordDeferredActivityStartInsideTransaction(task, workflow, requestId,
          activityExecutionStateUpdate, additionalTasks);
      }
      if (transientHistoryEvents?.length) {
        return this.recordTransientWorkflowTaskStart(task, workflow, requestId, startedEventId,
          transientHistoryEvents, additionalTasks, versioningRevisionNumber, versioningTransition);
      }
      const eventId = workflow.nextEventId;
      const exceeded = this.host.appendHistoryInsideTransaction(task, [eventData], additionalTasks, undefined, undefined,
        versioningRevisionNumber, versioningTransition);
      if (exceeded) {
        if (historyLimit) historyLimit.exceeded = exceeded;
        else postCommitHistoryLimit.exceeded = exceeded;
        return undefined;
      }
      const startedUpdate = this.host.db.prepare(`UPDATE tasks SET started_event_id = ?, start_request_id = ?
        WHERE id = ? AND task_token = ? AND state = 'leased' AND started_event_id IS NULL AND lease_until > ?`)
        .run(eventId, requestId, task.id, taskToken, Date.now());
      if (startedUpdate.changes !== 1) throw new Error(`Task ${task.id} changed while its start event was recorded`);
      const storedEvent = this.host.db.prepare(`SELECT event_data FROM workflow_events
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
        .get(task.namespaceId, task.workflowId, task.runId, eventId) as { event_data: Buffer } | undefined;
      if (!storedEvent) throw new Error(`Task ${task.id} start event ${eventId} was not persisted`);
      return {
        task: { ...task, startedEventId: eventId },
        workflow: {
          ...workflow,
          nextEventId: eventId + 1,
          ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
          ...(versioningTransition?.active ? {
            versioningTransitionActive: true,
            versioningTransitionTarget: versioningTransition.target ?? null,
          } : {}),
        },
        eventId,
        eventData: new Uint8Array(storedEvent.event_data),
      };
    });
    const result = transaction();
    if (!historyLimit && postCommitHistoryLimit.exceeded) throw postCommitHistoryLimit.exceeded;
    return result;
  }

  private recordTransientWorkflowTaskStart(
    task: LeasedTask,
    workflow: WorkflowRecord,
    requestId: string,
    startedEventId: number,
    events: Uint8Array[],
    additionalTasks: NewTask[],
    versioningRevisionNumber?: number,
    versioningTransition?: WorkflowVersioningTransitionUpdate,
  ): LeasedTaskStartResult {
    if (task.kind !== 'workflow' || events.length !== 2 ||
      historyEventId(events[0]!) !== task.scheduledEventId ||
      historyEventId(events[1]!) !== startedEventId ||
      startedEventId !== task.scheduledEventId + 1) {
      throw new Error(`Task ${task.id} returned an invalid transient workflow task history suffix`);
    }
    for (const additionalTask of additionalTasks) this.host.insertTask(additionalTask);
    const transientState = { scheduledEventId: task.scheduledEventId, startedEventId, attempt: task.attempt };
    const nextEventId = Math.max(workflow.nextEventId, startedEventId + 1);
    const transientHistoryJson = JSON.stringify(events.map(event => Buffer.from(event).toString('base64')));
    const updated = this.host.db.prepare(`UPDATE tasks SET started_event_id = ?, start_request_id = ?,
        transient_history_json = ?, versioning_revision_number = COALESCE(?, versioning_revision_number)
      WHERE id = ? AND task_token = ? AND state = 'leased' AND started_event_id IS NULL AND lease_until > ?`)
      .run(startedEventId, requestId, transientHistoryJson, versioningRevisionNumber ?? null, task.id, task.taskToken, Date.now());
    if (updated.changes !== 1) throw new Error(`Task ${task.id} changed before its transient start was recorded`);
    this.host.db.prepare(`UPDATE workflow_executions SET next_event_id = ?, transient_workflow_task_json = ?,
        state_transition_count = state_transition_count + 1,
        versioning_transition_active = CASE WHEN ? THEN 1 ELSE versioning_transition_active END,
        versioning_transition_target_json = CASE WHEN ? THEN ? ELSE versioning_transition_target_json END
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(nextEventId, JSON.stringify(transientState), versioningTransition?.active ? 1 : 0,
        versioningTransition?.active ? 1 : 0, versioningTransition?.target == null
          ? null : JSON.stringify(versioningTransition.target), task.namespaceId, task.workflowId, task.runId);
    this.host.queueWorkflowReplicationInsideTransaction(task);
    return {
      task: {
        ...task,
        startedEventId,
        transientHistory: events,
        ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
      },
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

  private recordDeferredActivityStartInsideTransaction(
    task: LeasedTask,
    workflow: WorkflowRecord,
    requestId: string,
    state: ActivityExecutionStateRecord,
    additionalTasks: NewTask[],
  ): LeasedTaskStartResult {
    if (task.kind !== 'activity' || !requestId || state.scheduledEventId !== task.scheduledEventId) {
      throw new Error(`Task ${task.id} returned invalid deferred activity start state`);
    }
    for (const additionalTask of additionalTasks) {
      if (additionalTask.namespaceId !== task.namespaceId || additionalTask.workflowId !== task.workflowId ||
        additionalTask.runId !== task.runId) {
        throw new Error('Activity-start callbacks may only schedule tasks for the workflow execution being started');
      }
      this.host.insertTask(additionalTask);
    }
    this.host.setActivityExecutionStateInsideTransaction(state);
    const updated = this.host.db.prepare(`UPDATE tasks SET started_event_id = 0, start_request_id = ?
      WHERE id = ? AND task_token = ? AND state = 'leased' AND started_event_id IS NULL AND lease_until > ?`)
      .run(requestId, task.id, task.taskToken, Date.now());
    if (updated.changes !== 1) throw new Error(`Task ${task.id} changed before its deferred start was recorded`);
    this.host.db.prepare(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
      .run(task.namespaceId, task.workflowId, task.runId);
    this.host.queueWorkflowReplicationInsideTransaction(task);
    return {
      task: { ...task, startedEventId: 0 },
      workflow,
      eventId: 0,
      eventData: new Uint8Array(),
    };
  }

  async startLeasedTaskAndAppendHistoryAsync(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined> {
    if (!this.host.isHistoryShardOwner()) return undefined;
    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const result = await this.withAsyncSqliteTransaction(() => this.startLeasedTaskAndAppendHistoryInTransactionAsync(
      taskToken,
      requestId,
      buildStartedEvent,
      asyncTaskStartTransactionContext(this.host.eventStore),
      historyLimit,
    ));
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  private async startLeasedTaskAndAppendHistoryInTransactionAsync(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
    transaction: AsyncTaskStartTransactionContext,
    historyLimit: { exceeded?: WorkflowHistoryLimitExceededError },
  ): Promise<LeasedTaskStartResult | undefined> {
    const now = Date.now();
    const row = this.host.db.prepare(`SELECT * FROM tasks
      WHERE task_token = ? AND state = 'leased'
          AND (lease_until > ? OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))`)
      .get(taskToken, now) as TaskRow | undefined;
    if (!row) return undefined;
    const task = leasedTask(row);
    if (!task || (task.kind !== 'workflow' && task.kind !== 'activity')) return undefined;
    const workflow = this.host.getWorkflow(task);
    if (!workflow) return undefined;

    if (row.started_event_id !== null) {
      if (row.start_request_id !== requestId) return undefined;
      if (row.started_event_id === 0 && task.kind === 'activity') {
        const state = await transaction.getActivityExecutionState(task, task.scheduledEventId);
        if (state?.requestId === requestId && state.state === 'started') {
          return { task, workflow, eventId: 0, eventData: new Uint8Array() };
        }
      }
      const event = this.host.db.prepare(`SELECT event_data FROM workflow_events
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
        .get(task.namespaceId, task.workflowId, task.runId, row.started_event_id) as { event_data: Buffer } | undefined;
      if (!event && !row.transient_history_json) return undefined;
      return {
        task,
        workflow,
        eventId: row.started_event_id,
        eventData: event ? new Uint8Array(event.event_data) : new Uint8Array(),
      };
    }
    if (row.start_request_id) return undefined;

    const built = await buildStartedEvent(task, workflow, workflow.nextEventId, now, transaction);
    const eventData = built instanceof Uint8Array ? built : built.eventData;
    const transientHistoryEvents = built instanceof Uint8Array ? undefined : built.transientHistoryEvents;
    const startedEventId = built instanceof Uint8Array ? workflow.nextEventId : built.startedEventId ?? workflow.nextEventId;
    const additionalTasks = built instanceof Uint8Array ? [] : (built.tasks ?? []);
    const deferHistoryEvent = built instanceof Uint8Array ? false : built.deferHistoryEvent === true;
    const activityExecutionStateUpdate = built instanceof Uint8Array ? undefined : built.activityExecutionStateUpdate;
    const versioningRevisionNumber = built instanceof Uint8Array ? undefined : built.versioningRevisionNumber;
    const versioningTransition = built instanceof Uint8Array ? undefined : built.versioningTransition;
    if (versioningRevisionNumber !== undefined) {
      if (!Number.isSafeInteger(versioningRevisionNumber) || versioningRevisionNumber < 0) {
        throw new Error(`Invalid workflow versioning revision number ${versioningRevisionNumber}`);
      }
      const revisionUpdate = this.host.db.prepare(`UPDATE tasks SET versioning_revision_number = ?
        WHERE id = ? AND task_token = ? AND state = 'leased' AND started_event_id IS NULL AND lease_until > ?`)
        .run(versioningRevisionNumber, task.id, taskToken, Date.now());
      if (revisionUpdate.changes !== 1) return undefined;
      task.versioningRevisionNumber = versioningRevisionNumber;
    }
    if (deferHistoryEvent) {
      if (!activityExecutionStateUpdate || task.kind !== 'activity') {
        throw new Error(`Task ${task.id} deferred a history event without activity execution state`);
      }
      return this.recordDeferredActivityStartInsideTransaction(task, workflow, requestId,
        activityExecutionStateUpdate, additionalTasks);
    }
    if (transientHistoryEvents?.length) {
      return this.recordTransientWorkflowTaskStart(task, workflow, requestId, startedEventId,
        transientHistoryEvents, additionalTasks, versioningRevisionNumber, versioningTransition);
    }
    const eventId = workflow.nextEventId;
    const exceeded = this.host.appendHistoryInsideTransaction(task, [eventData], additionalTasks, undefined, undefined,
      versioningRevisionNumber, versioningTransition);
    if (exceeded) {
      historyLimit.exceeded = exceeded;
      return undefined;
    }
    const startedUpdate = this.host.db.prepare(`UPDATE tasks SET started_event_id = ?, start_request_id = ?
      WHERE id = ? AND task_token = ? AND state = 'leased' AND started_event_id IS NULL AND lease_until > ?`)
      .run(eventId, requestId, task.id, taskToken, Date.now());
    if (startedUpdate.changes !== 1) throw new Error(`Task ${task.id} changed while its start event was recorded`);
    const storedEvent = this.host.db.prepare(`SELECT event_data FROM workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id = ?`)
      .get(task.namespaceId, task.workflowId, task.runId, eventId) as { event_data: Buffer } | undefined;
    if (!storedEvent) throw new Error(`Task ${task.id} start event ${eventId} was not persisted`);
    return {
      task: { ...task, startedEventId: eventId },
      workflow: {
        ...workflow,
        nextEventId: eventId + 1,
        ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
        ...(versioningTransition?.active ? {
          versioningTransitionActive: true,
          versioningTransitionTarget: versioningTransition.target ?? null,
        } : {}),
      },
      eventId,
      eventData: new Uint8Array(storedEvent.event_data),
    };
  }

  async startQueuedTaskAndAppendHistoryAsync(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
    expectedMatchingRevision: number,
  ): Promise<LeasedTaskStartResult | undefined> {
    if (!this.host.isHistoryShardOwner()) return undefined;
    if (!taskId || !taskToken || !requestId || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(leaseUntil) || leaseUntil <= Date.now() ||
      !Number.isSafeInteger(expectedMatchingRevision) || expectedMatchingRevision < 1) return undefined;

    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const result = await this.withAsyncSqliteTransaction(async () => {
      const row = this.host.db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId) as TaskRow | undefined;
      if (!row || (row.task_kind !== 'workflow' && row.task_kind !== 'activity')) return undefined;
      if (row.state === 'leased') {
        if (row.task_token === taskToken) {
          if (row.start_request_id && row.start_request_id !== requestId) return undefined;
          if (row.lease_until === null || (row.lease_until <= Date.now() &&
            !((row.task_kind === 'workflow' || row.task_kind === 'activity') && row.started_event_id !== null))) return undefined;
          return this.startLeasedTaskAndAppendHistoryInTransactionAsync(
            taskToken, requestId, buildStartedEvent, asyncTaskStartTransactionContext(this.host.eventStore), historyLimit,
          );
        }
        if (!this.matchingTaskRevisionMatches(taskId, expectedMatchingRevision)) return undefined;
        if (row.started_event_id !== null || row.lease_until === null || row.lease_until > Date.now() || leaseUntil <= Date.now()) return undefined;
        const reclaimed = this.host.db.prepare(`UPDATE tasks SET task_token = ?, lease_owner = ?, lease_until = ?,
          attempt = ?, start_request_id = '' WHERE id = ? AND state = 'leased' AND started_event_id IS NULL
            AND lease_until <= ?`)
          .run(taskToken, 'matching-service', leaseUntil, Math.max(row.attempt + 1, attempt), taskId, Date.now());
        if (reclaimed.changes !== 1) return undefined;
        const started = await this.startLeasedTaskAndAppendHistoryInTransactionAsync(
          taskToken, requestId, buildStartedEvent, asyncTaskStartTransactionContext(this.host.eventStore), historyLimit,
        );
        if (started) this.host.recordTaskQueueMetricEvent(row.poll_namespace_id, row.task_queue, row.task_kind,
          'dispatch', Date.now(), row.priority_key, row.id);
        return started;
      }
      if (!this.matchingTaskRevisionMatches(taskId, expectedMatchingRevision)) return undefined;
      if (row.state !== 'queued' || leaseUntil <= Date.now()) return undefined;
      const leased = this.host.db.prepare(`UPDATE tasks SET state = 'leased', task_token = ?, lease_owner = ?,
        lease_until = ?, attempt = ?, started_event_id = NULL, start_request_id = ''
        WHERE id = ? AND state = 'queued'`)
        .run(taskToken, 'matching-service', leaseUntil, Math.max(row.attempt + 1, attempt), taskId);
      if (leased.changes !== 1) return undefined;
      const started = await this.startLeasedTaskAndAppendHistoryInTransactionAsync(
        taskToken, requestId, buildStartedEvent, asyncTaskStartTransactionContext(this.host.eventStore), historyLimit,
      );
      if (started) this.host.recordTaskQueueMetricEvent(row.poll_namespace_id, row.task_queue, row.task_kind,
        'dispatch', Date.now(), row.priority_key, row.id);
      return started;
    });
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  getTaskStartInfo(taskId: string): TaskStartInfo | undefined {
    const row = this.host.db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId) as TaskRow | undefined;
    if (!row) return undefined;
    return {
      id: row.id,
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      kind: row.task_kind,
      taskQueue: row.task_queue,
      ...(row.poll_namespace_id !== row.namespace_id ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
      scheduledEventId: row.scheduled_event_id,
      availableAt: row.available_at,
      attempt: row.attempt,
      ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type }),
      ...(row.trigger_event_id === null ? {} : { triggerEventId: row.trigger_event_id }),
      ...(row.trigger_attempt === null ? {} : { triggerAttempt: row.trigger_attempt }),
      ...(row.query_id === null ? {} : { queryId: row.query_id }),
      ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
      ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: row.callback_delivery_attempt }),
      ...(row.reset_attempt ? { resetAttempt: true } : {}),
      ...(row.started_event_id === null ? {} : { startedEventId: row.started_event_id }),
    };
  }

  private matchingTaskRevisionMatches(taskId: string, expectedRevision: number): boolean {
    if (!Number.isSafeInteger(expectedRevision) || expectedRevision < 1) return false;
    const row = this.host.db.prepare('SELECT revision FROM matching_task_outbox WHERE task_id = ?')
      .get(taskId) as { revision: number } | undefined;
    return row?.revision === expectedRevision;
  }

  async withAsyncSqliteTransaction<T>(operation: () => Promise<T>): Promise<T> {
    this.host.db.exec('BEGIN IMMEDIATE');
    try {
      const result = await operation();
      this.host.db.exec('COMMIT');
      return result;
    } catch (error) {
      try {
        this.host.db.exec('ROLLBACK');
      } catch (rollbackError) {
        throw new AggregateError([error, rollbackError], 'SQLite transaction failed and rollback could not complete', { cause: rollbackError });
      }
      throw error;
    }
  }

  startQueuedTaskAndAppendHistory(
    taskId: string,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    buildStartedEvent: StartedEventFactory,
    expectedMatchingRevision: number,
  ): LeasedTaskStartResult | undefined {
    if (!this.host.isHistoryShardOwner()) return undefined;
    if (!taskId || !taskToken || !requestId || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(leaseUntil) || leaseUntil <= Date.now() ||
      !Number.isSafeInteger(expectedMatchingRevision) || expectedMatchingRevision < 1) return undefined;
    const historyLimit: { exceeded?: WorkflowHistoryLimitExceededError } = {};
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId) as TaskRow | undefined;
      if (!row || (row.task_kind !== 'workflow' && row.task_kind !== 'activity')) return undefined;
      if (row.state === 'leased') {
        if (row.task_token === taskToken) {
          if (row.start_request_id && row.start_request_id !== requestId) return undefined;
          if (row.lease_until === null || (row.lease_until <= Date.now() &&
            !((row.task_kind === 'workflow' || row.task_kind === 'activity') && row.started_event_id !== null))) return undefined;
          return this.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent, historyLimit);
        }
        if (!this.matchingTaskRevisionMatches(taskId, expectedMatchingRevision)) return undefined;
        if (row.started_event_id !== null || row.lease_until === null || row.lease_until > Date.now() || leaseUntil <= Date.now()) return undefined;
        const reclaimed = this.host.db.prepare(`UPDATE tasks SET task_token = ?, lease_owner = ?, lease_until = ?,
          attempt = ?, start_request_id = '' WHERE id = ? AND state = 'leased' AND started_event_id IS NULL
            AND lease_until <= ?`)
          .run(taskToken, 'matching-service', leaseUntil, Math.max(row.attempt + 1, attempt), taskId, Date.now());
        if (reclaimed.changes !== 1) return undefined;
        const started = this.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent, historyLimit);
        if (started) this.host.recordTaskQueueMetricEvent(row.poll_namespace_id, row.task_queue, row.task_kind,
          'dispatch', Date.now(), row.priority_key, row.id);
        return started;
      }
      if (!this.matchingTaskRevisionMatches(taskId, expectedMatchingRevision)) return undefined;
      if (row.state !== 'queued' || leaseUntil <= Date.now()) return undefined;
      const leased = this.host.db.prepare(`UPDATE tasks SET state = 'leased', task_token = ?, lease_owner = ?,
        lease_until = ?, attempt = ?, started_event_id = NULL, start_request_id = ''
        WHERE id = ? AND state = 'queued'`)
        .run(taskToken, 'matching-service', leaseUntil, Math.max(row.attempt + 1, attempt), taskId);
      if (leased.changes !== 1) return undefined;
      const started = this.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent, historyLimit);
      if (started) this.host.recordTaskQueueMetricEvent(row.poll_namespace_id, row.task_queue, row.task_kind,
        'dispatch', Date.now(), row.priority_key, row.id);
      return started;
    });
    const result = transaction.immediate();
    if (historyLimit.exceeded) throw historyLimit.exceeded;
    return result;
  }

  leaseQueuedMatchingTask(
    taskId: string,
    expectedKind: Extract<MatchingTaskKind, 'workflow-query' | 'nexus' | 'nexus-cancel' | 'nexus-handler-callback'>,
    taskToken: string,
    attempt: number,
    leaseUntil: number,
    requestId: string,
    expectedMatchingRevision: number,
  ): LeasedTask | undefined {
    if (!this.host.isHistoryShardOwner()) return undefined;
    if (!taskId || !taskToken || !requestId || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(leaseUntil) || leaseUntil <= Date.now() ||
      !Number.isSafeInteger(expectedMatchingRevision) || expectedMatchingRevision < 1) return undefined;
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare('SELECT * FROM tasks WHERE id = ? AND task_kind = ?')
        .get(taskId, expectedKind) as TaskRow | undefined;
      if (!row) return undefined;
      this.host.assertNamespaceCanProgress(row.namespace_id);
      let queryExpiresAt: number | undefined;
      if (expectedKind === 'workflow-query') {
        const workflow = this.host.getWorkflow({
          namespaceId: row.namespace_id,
          workflowId: row.workflow_id,
          runId: row.run_id,
        });
        if (!workflow || workflow.status === 'paused') return undefined;
        const query = row.query_id ? this.host.db.prepare(`SELECT state, expires_at FROM workflow_queries
          WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .get(row.query_id, row.namespace_id, row.workflow_id, row.run_id) as
            { state: string; expires_at: number } | undefined : undefined;
        if (!query || query.state !== 'pending' || query.expires_at <= Date.now()) {
          if (query?.state === 'pending') {
            this.host.db.prepare(`UPDATE workflow_queries SET state = 'expired'
              WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending'`)
              .run(row.query_id, row.namespace_id, row.workflow_id, row.run_id);
          }
          this.host.db.prepare(`UPDATE tasks SET state = 'completed', task_token = NULL,
            lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
            WHERE id = ? AND state IN ('queued', 'leased')`).run(taskId);
          return undefined;
        }
        queryExpiresAt = query.expires_at;
      }
      const effectiveLeaseUntil = Math.min(leaseUntil, queryExpiresAt ?? Number.POSITIVE_INFINITY);
      if (effectiveLeaseUntil <= Date.now()) {
        if (queryExpiresAt !== undefined && queryExpiresAt <= Date.now() && row.query_id) {
          this.host.db.prepare(`UPDATE workflow_queries SET state = 'expired'
            WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending'`)
            .run(row.query_id, row.namespace_id, row.workflow_id, row.run_id);
          this.host.db.prepare(`UPDATE tasks SET state = 'completed', task_token = NULL,
            lease_owner = NULL, lease_until = NULL, started_event_id = NULL, start_request_id = ''
            WHERE id = ? AND state IN ('queued', 'leased')`).run(taskId);
        }
        return undefined;
      }
      if (row.state === 'leased') {
        if (row.task_token === taskToken && row.start_request_id === requestId) {
          if (row.lease_until === null || row.lease_until <= Date.now()) return undefined;
          const idempotentLeaseUntil = Math.min(
            queryExpiresAt ?? Number.POSITIVE_INFINITY, Math.max(row.lease_until, leaseUntil),
          );
          if (idempotentLeaseUntil !== row.lease_until) {
            const update = this.host.db.prepare(`UPDATE tasks SET lease_until = ?
              WHERE id = ? AND state = 'leased' AND task_token = ? AND start_request_id = ? AND lease_until = ?`)
              .run(idempotentLeaseUntil, taskId, taskToken, requestId, row.lease_until);
            if (update.changes !== 1) return undefined;
            const refreshed = this.host.db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId) as TaskRow;
            return leasedTask(refreshed);
          }
          return leasedTask(row);
        }
        if (row.lease_until === null || row.lease_until > Date.now()) return undefined;
      } else if (row.state !== 'queued') {
        return undefined;
      }
      if (!this.matchingTaskRevisionMatches(taskId, expectedMatchingRevision)) return undefined;
      if (effectiveLeaseUntil <= Date.now()) return undefined;
      const update = this.host.db.prepare(`UPDATE tasks SET state = 'leased', task_token = ?, lease_owner = ?,
        lease_until = ?, attempt = ?, started_event_id = NULL, start_request_id = ?
        WHERE id = ? AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?))`)
        .run(taskToken, 'matching-service', effectiveLeaseUntil, Math.max(row.attempt + 1, attempt), requestId, taskId, Date.now());
      if (update.changes !== 1) return undefined;
      const leased = this.host.db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId) as TaskRow;
      const task = leasedTask(leased);
      if (task) this.host.recordTaskQueueMetricEvent(row.poll_namespace_id, row.task_queue, row.task_kind,
        'dispatch', Date.now(), row.priority_key, row.id);
      return task;
    });
    return transaction.immediate();
  }

  getTaskByToken(taskToken: string): LeasedTask | undefined {
    const now = Date.now();
    const row = this.host.db.prepare(`
      SELECT * FROM tasks WHERE task_token = ? AND state = 'leased'
        AND (lease_until > ? OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL) OR
          (task_kind = 'workflow-query' AND EXISTS (
            SELECT 1 FROM workflow_queries AS query
            WHERE query.query_id = tasks.query_id AND query.namespace_id = tasks.namespace_id
              AND query.workflow_id = tasks.workflow_id AND query.run_id = tasks.run_id
              AND query.state = 'pending' AND query.expires_at > ?
          )))
    `).get(taskToken, now, now) as TaskRow | undefined;
    return row ? leasedTask(row) : undefined;
  }

  getNexusTaskByToken(taskToken: string): LeasedTask | undefined {
    const row = this.host.db.prepare(`
      SELECT * FROM tasks WHERE task_token = ? AND task_kind IN
        ('nexus', 'nexus-external', 'nexus-handler-callback') AND
        (state = 'completed' OR (state = 'leased' AND lease_until > ?))
    `).get(taskToken, Date.now()) as TaskRow | undefined;
    return row ? leasedTask(row, true) : undefined;
  }

  getTaskState(
    key: WorkflowKey,
    scheduledEventId: number,
    kind: NewTask['kind'],
    timeoutType?: NewTask['timeoutType'],
  ): TaskStateRecord | undefined {
    const row = this.host.db.prepare(`
      SELECT state, attempt, available_at, trigger_event_id FROM tasks
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND task_kind = ? AND scheduled_event_id = ?
        AND (? IS NULL OR timeout_type = ?)
      ORDER BY CASE state WHEN 'queued' THEN 0 WHEN 'leased' THEN 1 ELSE 2 END, created_at DESC
      LIMIT 1
    `).get(key.namespaceId, key.workflowId, key.runId, kind, scheduledEventId,
      timeoutType ?? null, timeoutType ?? null) as {
      state: TaskStateRecord['state'];
      attempt: number;
      available_at: number;
      trigger_event_id: number | null;
    } | undefined;
    return row ? {
      state: row.state,
      attempt: row.attempt,
      availableAt: row.available_at,
      ...(row.trigger_event_id === null ? {} : { triggerEventId: row.trigger_event_id }),
    } : undefined;
  }

  getLeasedActivityTask(key: WorkflowKey, scheduledEventId: number): LeasedTask | undefined {
    const row = this.host.db.prepare(`
      SELECT * FROM tasks
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND task_kind = 'activity' AND scheduled_event_id = ? AND state = 'leased'
      ORDER BY attempt DESC, created_at DESC
      LIMIT 1
    `).get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as TaskRow | undefined;
    return row ? leasedTask(row) : undefined;
  }

  getLeasedWorkflowTask(key: WorkflowKey, scheduledEventId: number): LeasedTask | undefined {
    const row = this.host.db.prepare(`
      SELECT * FROM tasks
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND task_kind = 'workflow' AND scheduled_event_id = ? AND state = 'leased'
      ORDER BY attempt DESC, created_at DESC
      LIMIT 1
    `).get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as TaskRow | undefined;
    return row ? leasedTask(row) : undefined;
  }

  completeTask(taskToken: string): void {
    this.host.db.prepare(`
      UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
      WHERE task_token = ? AND state = 'leased'
        AND (lease_until > ? OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL))
    `).run(taskToken, Date.now());
  }

  private checkActivityCondition(key: WorkflowKey, condition: ActivityCommitCondition): void {
    const workflow = this.host.getWorkflow(key);
    if (!workflow) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
    if (!needsActivityStateCheck(condition, workflow.nextEventId, workflow.stateTransitionCount)) return;
    for (const [id, expected] of condition.attempts ?? []) {
      assertActivityAttempt(workflow.nextEventId, id, expected, this.host.getActivityExecutionState(key, id));
    }
  }

  completeTaskAndAppendHistory(
    taskToken: string,
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteTaskOptions = {},
  ): boolean {
    const {
      newTasks = [], status, invalidateTasks, successorWorkflow, queryCompletions = [],
      replaceActivityTimeoutsForScheduledEventId, stickyTaskQueueUpdate, versioningRevisionNumber, versioningTransition,
      activityExecutionStateUpdate, reportedProblemsUpdate, workflowTaskAttemptsSinceLastSuccessUpdate,
      mutation, workflowTaskHeartbeatStartedAtUpdate, clearBufferedWorkflowEvents, expectedBufferedWorkflowEvents,
    } = options;
    const taskKey = options.taskKey ?? key;
    const taskKeyDiffers = taskKey.namespaceId !== key.namespaceId || taskKey.workflowId !== key.workflowId ||
      taskKey.runId !== key.runId;
    const timeoutInvalidation = invalidateTasks === undefined ? undefined
      : Array.isArray(invalidateTasks)
        ? invalidateTasks.length === 1 ? invalidateTasks[0] : undefined
        : invalidateTasks;
    const combineTimeoutInvalidation = timeoutInvalidation?.kind === 'timeout' &&
      timeoutInvalidation.includeQueued === true && timeoutInvalidation.timeoutType === undefined &&
      timeoutInvalidation.startedEventId === undefined && timeoutInvalidation.attempt === undefined;
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const transaction = this.host.db.transaction(() => {
      const taskLookupNow = Date.now();
      const task = this.host.statement(`
        SELECT * FROM tasks WHERE task_token = ? AND state = 'leased'
          AND (lease_until > ? OR (task_kind IN ('workflow', 'activity') AND started_event_id IS NOT NULL) OR
            (task_kind = 'workflow-query' AND EXISTS (
              SELECT 1 FROM workflow_queries AS query
              WHERE query.query_id = tasks.query_id AND query.namespace_id = tasks.namespace_id
                AND query.workflow_id = tasks.workflow_id AND query.run_id = tasks.run_id
                AND query.state = 'pending' AND query.expires_at > ?
            )))
      `).get(taskToken, taskLookupNow, taskLookupNow) as TaskRow | undefined;
      if (!task || task.namespace_id !== taskKey.namespaceId || task.workflow_id !== taskKey.workflowId ||
        task.run_id !== taskKey.runId || (taskKeyDiffers && task.task_kind !== 'child-close')) return false;
      if (options.expectedWorkflowVersion) {
        const workflow = this.host.getWorkflow(key);
        if (!workflow) return false;
        assertWorkflowVersion(options.expectedWorkflowVersion, workflow);
      }
      const check = options.activityTimeoutCheck;
      if (check?.kind === 'unstarted' &&
        this.host.getActivityExecutionState(key, task.scheduled_event_id)?.state === 'started') {
        throw new ActivityTimeoutConflictError();
      }
      if (check?.kind === 'heartbeat') {
        const row = this.host.statement(`SELECT updated_at FROM activity_heartbeats
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId, task.scheduled_event_id) as { updated_at: number } | undefined;
        if (row?.updated_at !== check.updatedAt) throw new ActivityTimeoutConflictError();
      }
      const queryIdsToComplete = new Set(queryCompletions.map(query => query.queryId));
      if (task.task_kind === 'workflow-query') {
        if (!task.query_id) return false;
        queryIdsToComplete.add(task.query_id);
      }
      const activeQueryIds = new Set<string>();
      for (const queryId of queryIdsToComplete) {
        const query = this.host.statement(`SELECT namespace_id, workflow_id, run_id, state, expires_at
          FROM workflow_queries WHERE query_id = ?`)
          .get(queryId) as {
            namespace_id: string; workflow_id: string; run_id: string; state: string; expires_at: number;
          } | undefined;
        const isTaskQuery = task.task_kind === 'workflow-query' && queryId === task.query_id;
        if (!query) {
          if (isTaskQuery) return false;
          continue;
        }
        if (query.namespace_id !== key.namespaceId || query.workflow_id !== key.workflowId || query.run_id !== key.runId) {
          return false;
        }
        if (query.state === 'pending' && query.expires_at > Date.now()) activeQueryIds.add(queryId);
      }
      if (task.task_kind === 'workflow-query' && !activeQueryIds.has(task.query_id!)) return false;
      const activeQueryCompletions = queryCompletions.filter(query => activeQueryIds.has(query.queryId));
      if (task.task_kind === 'workflow-query' || activeQueryCompletions.length > 0) {
        const workflow = this.host.getWorkflow(key);
        if (!workflow) return false;
      }
      if (options.activityCondition) this.checkActivityCondition(key, options.activityCondition);
      if (expectedBufferedWorkflowEvents !== undefined) {
        const bufferedRows = this.host.statement(`SELECT event_data FROM workflow_buffered_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY sequence_id`)
          .all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
        const currentBufferedWorkflowEvents = bufferedRows.map(row => new Uint8Array(row.event_data));
        if (!byteArrayListsEqual(expectedBufferedWorkflowEvents, currentBufferedWorkflowEvents)) {
          throw new WorkflowBufferedEventsConflictError(
            expectedBufferedWorkflowEvents.length, currentBufferedWorkflowEvents.length,
          );
        }
      }
      if (task.task_kind === 'workflow' && task.transient_history_json && events.length === 0) {
        this.host.rollbackTransientWorkflowTaskInsideTransaction(
          key, task.scheduled_event_id, task.started_event_id ?? undefined, task.attempt,
        );
      }
      if (replaceActivityTimeoutsForScheduledEventId !== undefined) {
        this.host.statement(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'timeout'
            AND scheduled_event_id = ? AND state IN ('queued', 'leased')`)
          .run(key.namespaceId, key.workflowId, key.runId, replaceActivityTimeoutsForScheduledEventId);
      }
      if (stickyTaskQueueUpdate !== undefined) this.host.updateStickyTaskQueueInsideTransaction(key, stickyTaskQueueUpdate);
      historyLimitExceeded = this.host.appendHistoryInsideTransaction(key, events, newTasks, status, successorWorkflow,
        versioningRevisionNumber, versioningTransition, {
          bufferedEventsAlreadyIncluded: expectedBufferedWorkflowEvents !== undefined,
        });
      if (clearBufferedWorkflowEvents) {
        this.host.statement(`DELETE FROM workflow_buffered_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId);
      }
      if (activityExecutionStateUpdate === null) {
        this.host.clearActivityExecutionStateInsideTransaction(key, task.scheduled_event_id);
      } else if (activityExecutionStateUpdate && !historyLimitExceeded) {
        this.host.setActivityExecutionStateInsideTransaction(activityExecutionStateUpdate);
      }
      if (workflowTaskAttemptsSinceLastSuccessUpdate !== undefined && !historyLimitExceeded) {
        const updated = this.host.statement(`UPDATE workflow_executions
          SET workflow_task_attempts_since_last_success = ?
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(workflowTaskAttemptsSinceLastSuccessUpdate, key.namespaceId, key.workflowId, key.runId);
        if (updated.changes !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (workflowTaskHeartbeatStartedAtUpdate !== undefined && !historyLimitExceeded) {
        const updated = this.host.statement(`UPDATE workflow_executions
          SET workflow_task_heartbeat_started_at = ?
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(workflowTaskHeartbeatStartedAtUpdate, key.namespaceId, key.workflowId, key.runId);
        if (updated.changes !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (reportedProblemsUpdate !== undefined && !historyLimitExceeded) {
        this.host.updateWorkflowReportedProblemsInsideTransaction(key, reportedProblemsUpdate);
      }
      if (!historyLimitExceeded && mutation?.clearActivityExecutionRequestData) {
        this.host.statement(`DELETE FROM activity_execution_requests
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId,
            mutation.clearActivityExecutionRequestData.requestType,
            mutation.clearActivityExecutionRequestData.requestId);
      }
      if (!historyLimitExceeded && mutation?.activityPauseUpdate) {
        this.host.setActivityPauseInsideTransaction(mutation.activityPauseUpdate, false);
      }
      if (!historyLimitExceeded && mutation?.clearActivityHeartbeatScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearActivityHeartbeatScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Activity heartbeat clear event ID must be a positive safe integer');
        }
        const deleted = this.host.statement(`DELETE FROM activity_heartbeats
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId);
        if (deleted.changes) this.host.statement(`UPDATE workflow_executions
          SET state_transition_count = state_transition_count + 1
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
          .run(key.namespaceId, key.workflowId, key.runId);
      }
      if (!historyLimitExceeded && mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined) {
        const scheduledEventId = mutation.clearScheduledActivityOptionsScheduledEventId;
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Scheduled Activity options clear event ID must be a positive safe integer');
        }
        const deleted = this.host.statement(`DELETE FROM scheduled_activity_options
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId);
        if (deleted.changes) this.host.statement(`UPDATE workflow_executions
          SET state_transition_count = state_transition_count + 1
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
          .run(key.namespaceId, key.workflowId, key.runId);
      }
      if (!historyLimitExceeded && mutation?.workflowRuleApplicationUpdates) {
        for (const application of mutation.workflowRuleApplicationUpdates) {
          this.host.recordWorkflowRuleApplicationInsideTransaction(
            key.namespaceId, application.ruleId, key, application.scheduledEventId, false,
          );
        }
      }
      if (activityExecutionStateUpdate !== undefined || reportedProblemsUpdate !== undefined ||
        workflowTaskAttemptsSinceLastSuccessUpdate !== undefined || workflowTaskHeartbeatStartedAtUpdate !== undefined ||
        !historyLimitExceeded && (mutation?.activityPauseUpdate !== undefined ||
          mutation?.clearActivityHeartbeatScheduledEventId !== undefined ||
          mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined ||
          Boolean(mutation?.workflowRuleApplicationUpdates?.length))) {
        this.host.queueWorkflowReplicationInsideTransaction(key);
      }
      if (!historyLimitExceeded && successorWorkflow && !this.host.insertWorkflowInsideTransaction(successorWorkflow)) {
        throw new Error(`Workflow ${successorWorkflow.workflowId} already has a running execution`);
      }
      if (!historyLimitExceeded && successorWorkflow) this.host.carryWorkflowCallbacksInsideTransaction(key, successorWorkflow);
      if (activeQueryCompletions.length > 0) {
        const completeQuery = this.host.statement(`
          UPDATE workflow_queries SET state = 'completed', result_data = ?
          WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending'
        `);
        const completeQueryTask = this.host.statement(`
          UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
          WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND task_kind = 'workflow-query' AND state IN ('queued', 'leased')
        `);
        for (const query of activeQueryCompletions) {
          completeQuery.run(Buffer.from(query.resultData), query.queryId,
            key.namespaceId, key.workflowId, key.runId);
          completeQueryTask.run(query.queryId, key.namespaceId, key.workflowId, key.runId);
        }
      }
      if (combineTimeoutInvalidation && timeoutInvalidation) {
        this.host.statement(`
          UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL,
            transient_history_json = CASE
              WHEN namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'timeout'
                AND scheduled_event_id = ? THEN NULL
              ELSE transient_history_json
            END
          WHERE (id = ? AND state = 'leased') OR
            (namespace_id = ? AND workflow_id = ? AND run_id = ? AND task_kind = 'timeout'
              AND scheduled_event_id = ? AND state IN ('queued', 'leased'))
        `).run(key.namespaceId, key.workflowId, key.runId, timeoutInvalidation.scheduledEventId,
          task.id, key.namespaceId, key.workflowId, key.runId, timeoutInvalidation.scheduledEventId);
      } else {
        this.host.invalidateTasksInsideTransaction(key, invalidateTasks);
        this.host.statement(`
          UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
          WHERE id = ? AND state = 'leased'
        `).run(task.id);
      }
      return true;
    });
    const committed = transaction.immediate();
    if (historyLimitExceeded) throw historyLimitExceeded;
    return committed;
  }

  completeSpeculativeWorkflowTaskAndAppendHistory(
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteSpeculativeWorkflowTaskOptions = {},
  ): boolean {
    const {
      newTasks = [], status, successorWorkflow, stickyTaskQueueUpdate, invalidateTasks, versioningRevisionNumber,
      versioningTransition, reportedProblemsUpdate, workflowTaskAttemptsSinceLastSuccessUpdate,
      workflowTaskHeartbeatStartedAtUpdate,
    } = options;
    let historyLimitExceeded: WorkflowHistoryLimitExceededError | undefined;
    const transaction = this.host.db.transaction(() => {
      if (options.activityCondition) this.checkActivityCondition(key, options.activityCondition);
      if (stickyTaskQueueUpdate !== undefined) this.host.updateStickyTaskQueueInsideTransaction(key, stickyTaskQueueUpdate);
      historyLimitExceeded = this.host.appendHistoryInsideTransaction(key, events, newTasks, status, successorWorkflow,
        versioningRevisionNumber, versioningTransition);
      if (workflowTaskAttemptsSinceLastSuccessUpdate !== undefined && !historyLimitExceeded) {
        const updated = this.host.db.prepare(`UPDATE workflow_executions
          SET workflow_task_attempts_since_last_success = ?
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(workflowTaskAttemptsSinceLastSuccessUpdate, key.namespaceId, key.workflowId, key.runId);
        if (updated.changes !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (workflowTaskHeartbeatStartedAtUpdate !== undefined && !historyLimitExceeded) {
        const updated = this.host.db.prepare(`UPDATE workflow_executions
          SET workflow_task_heartbeat_started_at = ?
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(workflowTaskHeartbeatStartedAtUpdate, key.namespaceId, key.workflowId, key.runId);
        if (updated.changes !== 1) throw new Error(`Workflow ${key.workflowId}/${key.runId} was not found`);
      }
      if (reportedProblemsUpdate !== undefined && !historyLimitExceeded) {
        this.host.updateWorkflowReportedProblemsInsideTransaction(key, reportedProblemsUpdate);
      }
      if (workflowTaskAttemptsSinceLastSuccessUpdate !== undefined || reportedProblemsUpdate !== undefined ||
        workflowTaskHeartbeatStartedAtUpdate !== undefined) {
        this.host.queueWorkflowReplicationInsideTransaction(key);
      }
      this.host.invalidateTasksInsideTransaction(key, invalidateTasks);
      if (!historyLimitExceeded && successorWorkflow && !this.host.insertWorkflowInsideTransaction(successorWorkflow)) {
        throw new Error(`Workflow ${successorWorkflow.workflowId} already has a running execution`);
      }
      if (!historyLimitExceeded && successorWorkflow) this.host.carryWorkflowCallbacksInsideTransaction(key, successorWorkflow);
      return true;
    });
    const committed = transaction();
    if (historyLimitExceeded) throw historyLimitExceeded;
    return committed;
  }

  requeueExpiredTasks(now: number): number {
    const result = this.host.db.prepare(`
      UPDATE tasks
      SET state = 'queued', task_token = NULL, lease_owner = NULL, lease_until = NULL
      WHERE state = 'leased' AND lease_until <= ?
        AND (task_kind NOT IN ('workflow', 'activity') OR started_event_id IS NULL)
    `).run(now);
    return result.changes;
  }

}
