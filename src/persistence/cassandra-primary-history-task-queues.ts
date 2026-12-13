/**
 * Task queue state: statistics, queued-task counts, enqueueing and updating queued tasks, and
 * sticky task queue maintenance (clearing, falling back and shutting down sticky queues,
 * rescheduling session timeouts).
 *
 * Invariants: changes to a workflow's sticky queue or tasks run under withWorkflowWriteLock and
 * check that the namespace can make progress in this cluster.
 */
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { forEachConcurrent } from '../async-concurrency.js';
import type { AsyncTaskEligibility, StaleStickyWorkflowTaskPage, TaskQueueStatsRecord } from './store.js';
import { matchingTaskQueueType } from '../matching/matching-task-store.js';
import {
  type NewTask,
  type MatchingTaskKind,
  type WorkflowKey,
  type MatchingTaskSnapshot,
  type WorkflowRecord,
  WorkflowHistoryConflictError,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { encodeCassandraWorkflowStartTask } from './cassandra-history-task-codec.js';
import {
  isMatchingTaskKind,
  workflowVersionAtEvent,
  reviseMatchingTaskSnapshot,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

export async function forEachWorkflowLimit<T>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T) => Promise<void>,
): Promise<void> {
  await forEachConcurrent(values, concurrency, operation);
}

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryTaskQueuesHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'namespaces' | 'workflowVisibility' | 'localClusterName' | 'taskIds' | 'historyTasks' | 'matchingOutbox'
  | 'matchingTaskStartReader' | 'connection' | 'historyShardCount' | 'getTaskByToken'
  | 'completeTaskAndAppendHistory' | 'taskStartTransactionContext' | 'appendWorkflowHistory'
  | 'getWorkflowRecord' | 'getWorkflow' | 'withWorkflowWriteLock' | 'requiredRangeId'
>;

export class CassandraPrimaryTaskQueues {
  constructor(private readonly host: CassandraPrimaryTaskQueuesHost) {}

  async getTaskQueueStatsByPriority(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    _windowMs: number,
    eligibility?: AsyncTaskEligibility,
  ): Promise<Record<number, TaskQueueStatsRecord>> {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra Matching task stats time is invalid');
    if (kinds.length === 0) return {};
    const matchingKinds = [...new Set(kinds.filter(isMatchingTaskKind))];
    if (matchingKinds.length === 0) return {};
    const stats: Record<number, TaskQueueStatsRecord> = {};
    const queueTypes = [...new Set(matchingKinds.map(matchingTaskQueueType))];
    const getBacklogStats = this.host.matchingTaskStartReader?.getTaskQueueBacklogStatsByPriority;
    const listBacklogCandidates = this.host.matchingTaskStartReader?.listTaskQueueBacklogCandidates;
    if (this.host.matchingTaskStartReader && eligibility && !listBacklogCandidates) {
      throw new Error('Cassandra Matching task stats require full backlog candidates when eligibility is configured');
    }
    if (listBacklogCandidates && (eligibility || !getBacklogStats)) {
      const candidates = await listBacklogCandidates.call(
        this.host.matchingTaskStartReader, namespaceId, taskQueue, matchingKinds, now,
      );
      const seen = new Set<string>();
      for (const candidate of candidates) {
        const { task, createdAt } = candidate;
        const availableAt = task.availableAt ?? now;
        if (seen.has(task.id) || !matchingKinds.includes(task.kind as MatchingTaskKind) || availableAt > now) continue;
        seen.add(task.id);
        if (eligibility) {
          const workflow = await this.host.getWorkflow(task);
          if (!workflow || !await eligibility(task, workflow, this.host.taskStartTransactionContext())) continue;
        }
        const priorityKey = task.priorityKey ?? 0;
        const current = stats[priorityKey] ??= {
          approximateBacklogCount: 0,
          approximateBacklogAgeMs: 0,
          tasksAddRate: 0,
          tasksDispatchRate: 0,
        };
        current.approximateBacklogCount += 1;
        current.approximateBacklogAgeMs = Math.max(current.approximateBacklogAgeMs, now - createdAt);
      }
    } else if (!eligibility && getBacklogStats) {
      const backlogByPriority = await getBacklogStats.call(
        this.host.matchingTaskStartReader, namespaceId, taskQueue, queueTypes, now,
      );
      for (const [priorityKey, backlog] of Object.entries(backlogByPriority)) {
        stats[Number(priorityKey)] = {
          ...backlog,
          tasksAddRate: 0,
          tasksDispatchRate: 0,
        };
      }
    } else if (this.host.matchingTaskStartReader) {
      throw new Error('Cassandra Matching task stats require getTaskQueueBacklogStatsByPriority or listTaskQueueBacklogCandidates; bounded listCandidates cannot report complete backlog counts');
    }

    const safeWindowMs = Math.max(1, Math.floor(_windowMs));
    if (!Number.isSafeInteger(safeWindowMs)) throw new RangeError('Cassandra Matching task stats window is invalid');
    if (eligibility) {
      const listMetricEvents = this.host.matchingTaskStartReader?.listTaskQueueMetricEvents;
      const getTaskForMetrics = this.host.matchingTaskStartReader?.getTaskForQueueMetrics;
      if (listMetricEvents && getTaskForMetrics) {
        const events = await listMetricEvents.call(
          this.host.matchingTaskStartReader, namespaceId, taskQueue, queueTypes, now, safeWindowMs,
        );
        const eligibleByTask = new Map<string, boolean>();
        for (const event of events) {
          let isEligible = eligibleByTask.get(event.taskId);
          if (isEligible === undefined) {
            const task = await getTaskForMetrics.call(this.host.matchingTaskStartReader, event.taskId, now);
            if (!task) {
              isEligible = false;
            } else {
              const workflow = await this.host.getWorkflow(task);
              isEligible = Boolean(workflow && await eligibility(task, workflow, this.host.taskStartTransactionContext()));
            }
            eligibleByTask.set(event.taskId, isEligible);
          }
          if (!isEligible) continue;
          const current = stats[event.priorityKey] ??= {
            approximateBacklogCount: 0,
            approximateBacklogAgeMs: 0,
            tasksAddRate: 0,
            tasksDispatchRate: 0,
          };
          const rate = 1_000 / safeWindowMs;
          if (event.eventType === 'add') current.tasksAddRate += rate;
          else current.tasksDispatchRate += rate;
        }
      }
    } else {
      const getMetricRates = this.host.matchingTaskStartReader?.getTaskQueueMetricRates;
      if (getMetricRates) {
        const ratesByPriority = await getMetricRates.call(
          this.host.matchingTaskStartReader, namespaceId, taskQueue, queueTypes, now, safeWindowMs,
        );
        for (const [priorityKey, rates] of Object.entries(ratesByPriority)) {
          const current = stats[Number(priorityKey)] ??= {
            approximateBacklogCount: 0,
            approximateBacklogAgeMs: 0,
            tasksAddRate: 0,
            tasksDispatchRate: 0,
          };
          current.tasksAddRate = rates.tasksAddRate;
          current.tasksDispatchRate = rates.tasksDispatchRate;
        }
      }
    }
    return stats;
  }

  async getTaskQueueStats(
    namespaceId: string,
    taskQueue: string,
    kinds: NewTask['kind'][],
    now: number,
    windowMs: number,
  ): Promise<TaskQueueStatsRecord> {
    const priorities = Object.values(await this.getTaskQueueStatsByPriority(
      namespaceId, taskQueue, kinds, now, windowMs,
    ));
    return priorities.reduce((total, current) => ({
      approximateBacklogCount: total.approximateBacklogCount + current.approximateBacklogCount,
      approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, current.approximateBacklogAgeMs),
      tasksAddRate: total.tasksAddRate + current.tasksAddRate,
      tasksDispatchRate: total.tasksDispatchRate + current.tasksDispatchRate,
    }), {
      approximateBacklogCount: 0,
      approximateBacklogAgeMs: 0,
      tasksAddRate: 0,
      tasksDispatchRate: 0,
    });
  }

  async hasQueuedWorkflowTask(key: WorkflowKey): Promise<boolean> {
    const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
    if (!listSnapshots) throw new Error('Cassandra Matching workflow task snapshot reader is not configured');
    const snapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
    return snapshots.some(snapshot => snapshot.kind === 'workflow' && snapshot.state === 'queued');
  }

  async countQueuedTasks(namespaceId: string, taskQueue: string, kind: NewTask['kind']): Promise<number> {
    if (!isMatchingTaskKind(kind)) return 0;
    const reader = this.host.matchingTaskStartReader;
    if (!reader) return 0;
    const countQueuedTasks = reader.countQueuedTasks;
    if (!countQueuedTasks) {
      throw new Error('Cassandra Matching task reader must provide exact queued task counts');
    }
    return countQueuedTasks.call(reader, namespaceId, taskQueue, kind);
  }

  async enqueueTask(task: NewTask): Promise<string> {
    const shardId = workflowHistoryShardId(task.namespaceId, task.workflowId, this.host.historyShardCount);
    const key = { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
    return this.host.withWorkflowWriteLock(key, async () => {
      const rangeId = await this.host.requiredRangeId({ ...key, shardId });
      const workflow = await this.host.getWorkflowRecord({ ...key, shardId });
      if (!workflow) throw new Error(`Unknown workflow execution ${task.workflowId}/${task.runId}`);

      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      const taskVersion = workflowVersionAtEvent(workflow, task.scheduledEventId, new Map(), 0n);
      const persistedTask = encodeCassandraWorkflowStartTask(task, taskId, taskVersion, Date.now());
      await this.host.historyTasks.addTasks(shardId, rangeId, [persistedTask]);
      return `cassandra-${shardId}-${taskId}`;
    });
  }

  async updateQueuedActivityTask(
    key: WorkflowKey,
    scheduledEventId: number,
    taskQueue?: string,
    availableAt?: number,
    attempt?: number,
  ): Promise<void> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
      throw new RangeError('Cassandra Activity task scheduled event ID must be positive');
    }
    if (taskQueue !== undefined && (typeof taskQueue !== 'string' || taskQueue.length === 0)) {
      throw new TypeError('Cassandra Activity task queue must not be empty');
    }
    if (availableAt !== undefined &&
      (!Number.isSafeInteger(availableAt) || !Number.isFinite(new Date(availableAt).getTime()))) {
      throw new RangeError('Cassandra Activity task availability time must be a valid safe timestamp');
    }
    if (attempt !== undefined && (!Number.isSafeInteger(attempt) || attempt < 0 || attempt > 2_147_483_647)) {
      throw new RangeError('Cassandra Activity task attempt must be a non-negative int32');
    }

    await this.host.withWorkflowWriteLock(key, async () => {
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      const rangeId = await this.host.requiredRangeId({ ...key, shardId });
      const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
      if (!listSnapshots) {
        throw new Error('Cassandra Activity task updates require a Matching task snapshot reader');
      }
      const snapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
      const updates = snapshots.flatMap(snapshot => {
        if (snapshot.kind !== 'activity' || snapshot.scheduledEventId !== scheduledEventId || snapshot.state !== 'queued') {
          return [];
        }
        const update: Partial<MatchingTaskSnapshot> = {};
        if (taskQueue !== undefined) update.taskQueue = taskQueue;
        if (availableAt !== undefined) update.availableAt = availableAt;
        if (attempt !== undefined) update.attempt = attempt;
        return [reviseMatchingTaskSnapshot(snapshot, update)];
      });
      if (updates.length === 0) return;
      const applied = await commitCassandraHistoryShardBatch(
        this.host.connection,
        shardId,
        rangeId,
        this.host.matchingOutbox.statements(shardId, updates),
      );
      if (!applied) throw new Error('Cassandra Activity task update failed its shard ownership fence');
    });
  }

  async clearWorkflowStickyTaskQueue(key: WorkflowKey): Promise<boolean> {
    return this.host.withWorkflowWriteLock(key, async () => {
      const workflow = await this.host.getWorkflow(key);
      if (!workflow?.stickyTaskQueue) return false;
      const result = await this.host.appendWorkflowHistory(
        key,
        [],
        [],
        undefined,
        undefined,
        [],
        [],
        undefined,
        { stickyTaskQueueUpdate: null },
      );
      return result === 'appended';
    });
  }

  async isLocalActiveNamespace(namespaceId: string): Promise<boolean> {
    const namespace = await this.host.namespaces.getNamespaceById(namespaceId);
    return Boolean(namespace && (namespace.state === 1 || namespace.state === 2) &&
      namespace.replicationConfig.activeClusterName === this.host.localClusterName);
  }

  private async hasQueuedWorkflowTaskSnapshot(key: WorkflowKey, taskQueue: string): Promise<boolean> {
    const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
    if (!listSnapshots) {
      throw new Error('Cassandra sticky task queue operations require a Matching task snapshot reader');
    }
    const snapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
    return snapshots.some(snapshot => snapshot.kind === 'workflow' && snapshot.state === 'queued' &&
      snapshot.taskQueue === taskQueue);
  }

  private async clearStickyTaskQueueIfMatches(
    key: WorkflowKey,
    expectedStickyTaskQueue?: string,
    requireQueuedWorkflowTask = false,
  ): Promise<boolean> {
    return this.host.withWorkflowWriteLock(key, async () => {
      const workflow = await this.host.getWorkflow(key);
      if (!workflow?.stickyTaskQueue || expectedStickyTaskQueue !== undefined &&
        workflow.stickyTaskQueue !== expectedStickyTaskQueue) return false;
      if (requireQueuedWorkflowTask &&
        !await this.hasQueuedWorkflowTaskSnapshot(key, workflow.stickyTaskQueue)) return false;
      const result = await this.host.appendWorkflowHistory(
        key,
        [],
        [],
        undefined,
        undefined,
        [],
        [],
        undefined,
        { stickyTaskQueueUpdate: null },
      );
      return result === 'appended';
    });
  }

  async listStaleStickyWorkflowTasks(namespaceId: string, taskQueue: string): Promise<WorkflowRecord[]> {
    if (!taskQueue || !await this.isLocalActiveNamespace(namespaceId)) return [];
    const candidates = await this.host.workflowVisibility.listStickyQueueWorkflows(namespaceId, taskQueue, false);
    const stale: WorkflowRecord[] = [];
    await forEachWorkflowLimit(candidates, 16, async candidate => {
      const key = { namespaceId: candidate.namespaceId, workflowId: candidate.workflowId, runId: candidate.runId };
      const workflow = await this.host.getWorkflow(key);
      if (!workflow || workflow.taskQueue !== taskQueue || !workflow.stickyTaskQueue ||
        !await this.hasQueuedWorkflowTaskSnapshot(key, workflow.stickyTaskQueue)) return;
      stale.push({ ...workflow });
    });
    return stale;
  }

  async listStaleStickyWorkflowTasksPage(
    namespaceId: string,
    taskQueue: string,
    pageSize: number,
    pageToken?: string,
  ): Promise<StaleStickyWorkflowTaskPage> {
    if (!taskQueue || !await this.isLocalActiveNamespace(namespaceId)) return { records: [] };
    const candidates = await this.host.workflowVisibility.listStickyQueueWorkflowsPage(
      namespaceId, taskQueue, false, pageSize, pageToken,
    );
    const records: WorkflowRecord[] = [];
    await forEachWorkflowLimit(candidates.records, 16, async candidate => {
      const key = { namespaceId: candidate.namespaceId, workflowId: candidate.workflowId, runId: candidate.runId };
      const workflow = await this.host.getWorkflow(key);
      if (!workflow || workflow.taskQueue !== taskQueue || !workflow.stickyTaskQueue ||
        !await this.hasQueuedWorkflowTaskSnapshot(key, workflow.stickyTaskQueue)) return;
      records.push({ ...workflow });
    });
    return {
      records,
      ...(candidates.nextPageToken ? { nextPageToken: candidates.nextPageToken } : {}),
    };
  }

  async clearStaleStickyWorkflowTask(key: WorkflowKey, expectedStickyTaskQueue: string): Promise<boolean> {
    if (!expectedStickyTaskQueue) return false;
    await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
    return this.clearStickyTaskQueueIfMatches(key, expectedStickyTaskQueue, true);
  }

  async clearStaleStickyWorkflowTasks(
    namespaceId: string,
    taskQueue: string,
    shouldRedirect: (workflow: WorkflowRecord) => boolean,
  ): Promise<number> {
    if (!taskQueue) return 0;
    await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
    const candidates = await this.host.workflowVisibility.listStickyQueueWorkflows(namespaceId, taskQueue, false);
    let redirected = 0;
    await forEachWorkflowLimit(candidates, 8, async candidate => {
      const key = { namespaceId: candidate.namespaceId, workflowId: candidate.workflowId, runId: candidate.runId };
      const workflow = await this.host.getWorkflow(key);
      if (!workflow || workflow.taskQueue !== taskQueue || !workflow.stickyTaskQueue ||
        !shouldRedirect(workflow) ||
        !await this.clearStickyTaskQueueIfMatches(key, workflow.stickyTaskQueue, true)) return;
      redirected += 1;
    });
    return redirected;
  }

  async shutdownWorkerStickyTaskQueue(namespaceId: string, stickyTaskQueue: string): Promise<number> {
    if (!stickyTaskQueue) return 0;
    await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
    const candidates = await this.host.workflowVisibility.listStickyQueueWorkflows(namespaceId, stickyTaskQueue, true);
    let cleared = 0;
    await forEachWorkflowLimit(candidates, 8, async candidate => {
      const key = { namespaceId: candidate.namespaceId, workflowId: candidate.workflowId, runId: candidate.runId };
      if (await this.clearStickyTaskQueueIfMatches(key, stickyTaskQueue)) cleared += 1;
    });
    return cleared;
  }

  async fallbackStickyWorkflowTask(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    expectedNextEventId: number,
    events: Uint8Array[],
    retryTask: NewTask,
  ): Promise<'requeued' | 'retry' | 'stale'> {
    const timeout = await this.host.getTaskByToken(taskToken);
    if (!timeout || timeout.kind !== 'timeout' || timeout.timeoutType !== 'workflow-sticky-schedule-to-start' ||
      timeout.namespaceId !== key.namespaceId || timeout.workflowId !== key.workflowId || timeout.runId !== key.runId ||
      timeout.scheduledEventId !== scheduledEventId) return 'stale';
    const workflow = await this.host.getWorkflow(key);
    if (!workflow?.stickyTaskQueue || workflow.status !== 'running' && workflow.status !== 'paused') return 'stale';
    if (workflow.nextEventId !== expectedNextEventId) return 'retry';
    if (retryTask.namespaceId !== key.namespaceId || retryTask.workflowId !== key.workflowId ||
      retryTask.runId !== key.runId || retryTask.kind !== 'workflow') {
      throw new TypeError('Cassandra sticky workflow fallback retry task does not match its workflow');
    }
    const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
    if (!listSnapshots) throw new Error('Cassandra Matching workflow task snapshot reader is not configured');
    const snapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
    if (!snapshots.some(snapshot => snapshot.kind === 'workflow' && snapshot.state === 'queued' &&
      snapshot.scheduledEventId === scheduledEventId && snapshot.taskQueue === workflow.stickyTaskQueue)) return 'stale';
    try {
      const saved = await this.host.completeTaskAndAppendHistory(taskToken, key, events, {
        newTasks: [retryTask],
        invalidateTasks: { kind: 'workflow', scheduledEventId, includeQueued: true },
        queryCompletions: [],
        stickyTaskQueueUpdate: null,
      });
      return saved ? 'requeued' : 'stale';
    } catch (error) {
      if (error instanceof WorkflowHistoryConflictError) return 'retry';
      throw error;
    }
  }

  async rescheduleSessionWorkerLossTimeouts(
    namespaceId: string,
    workerQueue: string,
    availableAt: number,
  ): Promise<number> {
    if (!workerQueue) return 0;
    if (!Number.isSafeInteger(availableAt) || availableAt < 0) {
      throw new RangeError('Cassandra session worker loss reschedule time must be a non-negative safe integer');
    }
    await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
    const candidates = await this.host.workflowVisibility.listStickyQueueWorkflows(namespaceId, workerQueue, true);
    let rescheduled = 0;
    await forEachWorkflowLimit(candidates, 8, async candidate => {
      const key = { namespaceId: candidate.namespaceId, workflowId: candidate.workflowId, runId: candidate.runId };
      await this.host.withWorkflowWriteLock(key, async () => {
        const workflow = await this.host.getWorkflow(key);
        if (!workflow || workflow.stickyTaskQueue !== workerQueue) return;
        const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
        const timerTasks = (await this.host.historyTasks.getTasksForWorkflow(shardId, key)).filter(task =>
          task.kind === 'timer' && task.lookup?.taskKind === 'timeout' &&
          task.lookup.timeoutType === 'session-worker-loss');
        if (!timerTasks.length) return;
        const replacementTasks: NewTask[] = timerTasks.map(task => ({
          ...key,
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId: task.lookup!.scheduledEventId!,
          ...(task.lookup!.triggerEventId === undefined ? {} : { triggerEventId: task.lookup!.triggerEventId }),
          ...(task.lookup!.triggerAttempt === undefined ? {} : { triggerAttempt: task.lookup!.triggerAttempt }),
          attempt: task.lookup!.attempt ?? 0,
          timeoutType: 'session-worker-loss',
          availableAt,
        }));
        const result = await this.host.appendWorkflowHistory(
          key, [], replacementTasks, undefined, undefined, timerTasks,
        );
        if (result === 'appended') rescheduled += timerTasks.length;
      });
    });
    return rescheduled;
  }
}
