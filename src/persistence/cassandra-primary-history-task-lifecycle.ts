/**
 * The life of a task after it is queued: reading leased tasks, leasing (alone or together with the
 * started event), starting queued matching tasks, completing tasks (with or without appending
 * history), and reading task state by token.
 *
 * Invariants: operations that append history run under withWorkflowWriteLock for the task's
 * workflow and go through the runtime's fenced workflow update; reads and starts of a task on a
 * shard this host does not own (ownsHistoryShard) return nothing. taskStartTransactionContext
 * builds the context handed to lease eligibility checks and started-event factories.
 */
import { randomUUID } from 'node:crypto';
import { cassandraInt64, type CassandraStatement } from './cassandra.js';
import { cassandraHistoryTaskDeletionStatements } from './cassandra-history-tasks.js';
import {
  CASSANDRA_HISTORY_TASK_TOKEN_PREFIX,
  parseCassandraHistoryTaskLeaseToken,
  type CassandraHistoryTaskLease,
} from './cassandra-history-task-leases.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import type {
  AsyncStartedEventFactory,
  AsyncTaskEligibility,
  AsyncTaskLeaseDuration,
  AsyncTaskStartTransactionContext,
  LeasedTaskStartResult,
  StartedEventResult,
  CompleteSpeculativeWorkflowTaskOptions,
  CompleteTaskOptions,
} from './store.js';
import { matchingTaskQueueType } from '../matching/matching-task-store.js';
import {
  type TaskStartInfo,
  type WorkflowKey,
  type LeasedTask,
  type MatchingTaskSnapshot,
  type NewTask,
  type TaskStateRecord,
  type WorkflowRecord,
  ActivityTimeoutConflictError,
  assertWorkflowVersion,
  HistoryShardOwnershipLostError,
  WorkflowHistoryConflictError,
  type MatchingTaskKind,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import {
  EventType,
  eventAttributes,
  historyEventId,
  historyEventType,
} from '../history/events.js';
import { compareStringsOrdinal } from '../string-order.js';
import {
  isMatchingTaskKind,
  completedMatchingTaskSnapshot,
  type CassandraWorkflowHistoryMutableStateUpdate,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';
import type { CassandraDecodedWorkflowRecord } from './cassandra-workflow-record-codec.js';

const queryCompletionLookupConcurrency = 16;
const taskStateLeaseLookupConcurrency = 16;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryTaskLifecycleHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'activityMetadata' | 'historyTasks' | 'historyTaskLeases' | 'workflowQueries' | 'matchingOutbox' | 'namespaces'
  | 'matchingTaskStartReader' | 'connection' | 'historyShardCount' | 'ownsHistoryShard' | 'getWorkflowQuery'
  | 'expireWorkflowQuery' | 'prepareTaskInvalidationMutations' | 'prepareActivityPauseCompletionMutation'
  | 'workflowQueryCompletionStatements' | 'appendWorkflowHistory' | 'getWorkflow'
  | 'getActivityExecutionState' | 'listHistory' | 'listHistoryPage' | 'getWorkflowHistoryReadVersion'
  | 'listHistoryPageReverse' | 'getHistoryEvent' | 'getLeasedHistoryTask'
  | 'leasedHistoryTask' | 'historyTaskAvailableAt' | 'getNamespaceById' | 'listCustomSearchAttributes'
  | 'countWorkflows' | 'getTaskQueueConfig' | 'getWorkerDeployment' | 'listWorkerDeployments'
  | 'listWorkerDeploymentsPage' | 'countWorkerDeployments' | 'listWorkerDeploymentVersions' | 'listWorkerDeploymentPollers'
  | 'getWorkerBuildIdCompatibility' | 'getWorkerVersioningRules' | 'hasWorkerBuildIdPoller' | 'listWorkerBuildIdPollers'
  | 'listWorkflowRules' | 'countWorkflowRules' | 'hasWorkflowRuleApplication'
  | 'recordWorkflowRuleApplication' | 'getActivityExecutionOptions' | 'getScheduledActivityOptions'
  | 'getActivityPause' | 'setActivityPause' | 'withWorkflowWriteLock' | 'withNamespaceReadLock'
  | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryTaskLifecycle {
  constructor(private readonly host: CassandraPrimaryTaskLifecycleHost) {}

  private async isCurrentStartedActivityAttempt(task: LeasedTask, taskToken: string): Promise<boolean> {
    const scheduledEventId = task.scheduledEventId;
    if (task.kind !== 'activity' || typeof scheduledEventId !== 'number' ||
      !Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
      return false;
    }
    const executionState = await this.host.getActivityExecutionState(task, scheduledEventId);
    return Boolean(executionState && executionState.state === 'started' &&
      executionState.attempt === task.attempt &&
      (executionState.workerTaskToken === undefined || executionState.workerTaskToken === taskToken));
  }

  private activityResetStateStatements(
    key: WorkflowKey,
    mutation: CompleteTaskOptions['mutation'],
  ): CassandraStatement[] {
    const statements: CassandraStatement[] = [];
    if (mutation?.clearActivityHeartbeatScheduledEventId !== undefined) {
      const scheduledEventId = mutation.clearActivityHeartbeatScheduledEventId;
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new RangeError('Activity heartbeat clear event ID must be a positive safe integer');
      }
      statements.push(this.host.activityMetadata.clearActivityHeartbeatStatement(key, scheduledEventId));
    }
    if (mutation?.clearScheduledActivityOptionsScheduledEventId !== undefined) {
      const scheduledEventId = mutation.clearScheduledActivityOptionsScheduledEventId;
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new RangeError('Scheduled Activity options clear event ID must be a positive safe integer');
      }
      statements.push(this.host.activityMetadata.clearScheduledActivityOptionsStatement(key, scheduledEventId));
    }
    return statements;
  }

  async getTaskStartInfo(taskId: string): Promise<TaskStartInfo | undefined> {
    if (!this.host.matchingTaskStartReader?.getTaskStartInfo) {
      throw new Error('Cassandra Matching task start info reader is not configured');
    }
    const task = await this.host.matchingTaskStartReader.getTaskStartInfo(taskId);
    if (!task) return undefined;
    const shardId = workflowHistoryShardId(task.namespaceId, task.workflowId, this.host.historyShardCount);
    return await this.host.ownsHistoryShard(shardId) ? task : undefined;
  }

  async getLeasedActivityTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
      throw new RangeError('Cassandra Matching Activity scheduled event ID must be a positive safe integer');
    }
    const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
    const getLeasedTask = this.host.matchingTaskStartReader?.getLeasedTaskForStart;
    if (!listSnapshots || !getLeasedTask) {
      throw new Error('Cassandra Matching Activity task reader is not configured');
    }
    const snapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
    const candidates = snapshots.filter(snapshot => snapshot.kind === 'activity' &&
      snapshot.scheduledEventId === scheduledEventId && snapshot.state === 'leased' && snapshot.taskToken)
      .sort((left, right) => (right.attempt ?? 0) - (left.attempt ?? 0) ||
        compareStringsOrdinal(right.id, left.id));
    for (const snapshot of candidates) {
      const task = await getLeasedTask.call(this.host.matchingTaskStartReader, snapshot.id, snapshot.taskToken!,
        snapshot.revision, Date.now());
      if (task && task.namespaceId === key.namespaceId && task.workflowId === key.workflowId &&
        task.runId === key.runId && task.kind === 'activity' && task.scheduledEventId === scheduledEventId) {
        return task;
      }
    }
    return undefined;
  }

  async getLeasedWorkflowTask(key: WorkflowKey, scheduledEventId: number): Promise<LeasedTask | undefined> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
      throw new RangeError('Cassandra Matching Workflow scheduled event ID must be a positive safe integer');
    }
    const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
    const getLeasedTask = this.host.matchingTaskStartReader?.getLeasedTaskForStart;
    if (!listSnapshots || !getLeasedTask) {
      throw new Error('Cassandra Matching Workflow task reader is not configured');
    }
    const snapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
    const candidates = snapshots.filter(snapshot => snapshot.kind === 'workflow' &&
      snapshot.scheduledEventId === scheduledEventId && snapshot.state === 'leased' && snapshot.taskToken)
      .sort((left, right) => (right.attempt ?? 0) - (left.attempt ?? 0) ||
        compareStringsOrdinal(right.id, left.id));
    for (const snapshot of candidates) {
      const task = await getLeasedTask.call(this.host.matchingTaskStartReader, snapshot.id, snapshot.taskToken!,
        snapshot.revision, Date.now());
      if (task && task.namespaceId === key.namespaceId && task.workflowId === key.workflowId &&
        task.runId === key.runId && task.kind === 'workflow' && task.scheduledEventId === scheduledEventId) {
        return this.withTransientWorkflowTaskHistory(task);
      }
    }
    return undefined;
  }

  async getLeasedMatchingTaskForStart(
    taskId: string,
    taskToken: string,
    expectedHistoryRevision: number,
    now = Date.now(),
  ): Promise<LeasedTask | undefined> {
    if (!this.host.matchingTaskStartReader) {
      throw new Error('Cassandra Matching task start reader is not configured');
    }
    const task = await this.host.matchingTaskStartReader.getLeasedTaskForStart(
      taskId, taskToken, expectedHistoryRevision, now,
    );
    if (!task || task.historyShardId === undefined || !await this.host.ownsHistoryShard(task.historyShardId)) return undefined;
    return task;
  }

  async getLeasedMatchingTaskSnapshotForStart(
    taskId: string,
    taskToken: string,
    expectedHistoryRevision: number,
    now = Date.now(),
  ): Promise<{ task: LeasedTask; snapshot: MatchingTaskSnapshot } | undefined> {
    if (!this.host.matchingTaskStartReader?.getLeasedTaskSnapshotForStart) {
      throw new Error('Cassandra Matching task start snapshot reader is not configured');
    }
    const started = await this.host.matchingTaskStartReader.getLeasedTaskSnapshotForStart(
      taskId, taskToken, expectedHistoryRevision, now,
    );
    if (!started || started.task.historyShardId === undefined ||
      !await this.host.ownsHistoryShard(started.task.historyShardId)) return undefined;
    return started;
  }

  async completeTask(taskToken: string): Promise<void> {
    if (!taskToken) return;
    if (taskToken.startsWith(CASSANDRA_HISTORY_TASK_TOKEN_PREFIX)) {
      const locator = parseCassandraHistoryTaskLeaseToken(taskToken);
      if (!locator) return;
      const lease = await this.host.historyTaskLeases.getByToken(taskToken);
      if (!lease) return;
      await this.host.withWorkflowWriteLock(lease, async () => {
        await this.host.namespaces.assertNamespaceCanProgress(lease.namespaceId);
        const currentLease = await this.host.historyTaskLeases.getByToken(taskToken);
        if (!currentLease) return;
        const rangeId = await this.host.requiredOwnedShardRangeId(locator.historyShardId);
        const task = await this.host.getLeasedHistoryTask(currentLease);
        const applied = await commitCassandraHistoryShardBatch(this.host.connection, locator.historyShardId, rangeId, [
          ...(task ? cassandraHistoryTaskDeletionStatements([task]) : []),
          this.host.historyTaskLeases.deleteStatement(currentLease),
        ]);
        if (!applied) throw new HistoryShardOwnershipLostError(locator.historyShardId);
      });
      return;
    }
    const completeTaskByToken = this.host.matchingTaskStartReader?.completeTaskByToken;
    if (!completeTaskByToken) throw new Error('Cassandra Matching task completion writer is not configured');
    await completeTaskByToken.call(this.host.matchingTaskStartReader, taskToken);
  }

  async getTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    if (!taskToken) return undefined;
    if (taskToken.startsWith(CASSANDRA_HISTORY_TASK_TOKEN_PREFIX)) {
      const lease = await this.host.historyTaskLeases.getByToken(taskToken);
      if (!lease) return undefined;
      const task = await this.host.getLeasedHistoryTask(lease);
      return task ? this.host.leasedHistoryTask(lease, task) : undefined;
    }
    const reader = this.host.matchingTaskStartReader?.getLeasedTaskSnapshotForStartByToken;
    if (!reader) return undefined;
    const leased = await reader.call(this.host.matchingTaskStartReader, taskToken, Date.now(), true, true);
    if (!leased) return undefined;
    if (leased.task.kind === 'activity' && leased.task.leaseUntil <= Date.now() &&
      !(await this.isCurrentStartedActivityAttempt(leased.task, taskToken))) return undefined;
    if (leased.task.kind === 'workflow') return this.withTransientWorkflowTaskHistory(leased.task);
    if (leased.task.kind !== 'workflow-query') return leased.task;
    const query = leased.task.queryId ? await this.host.getWorkflowQuery(leased.task.queryId) : undefined;
    if (!query || query.state !== 'pending' || query.expiresAt <= Date.now() ||
      query.namespaceId !== leased.task.namespaceId || query.workflowId !== leased.task.workflowId ||
      query.runId !== leased.task.runId ||
      query.historyShardId !== leased.snapshot.historyShardId || !leased.snapshot.temporalTaskId ||
      await this.host.matchingOutbox.hasNewerSnapshot(
        query.historyShardId, leased.snapshot.temporalTaskId, leased.snapshot.revision,
      )) return undefined;
    return leased.task;
  }

  private async withTransientWorkflowTaskHistory(task: LeasedTask): Promise<LeasedTask> {
    const workflow = await this.host.getWorkflow(task);
    const transient = workflow?.transientWorkflowTask;
    const events = workflow?.transientWorkflowTaskHistory;
    return transient?.scheduledEventId === task.scheduledEventId && events
      ? { ...task, startedEventId: transient.startedEventId, transientHistory: events } : task;
  }

  async getNexusTaskByToken(taskToken: string): Promise<LeasedTask | undefined> {
    const task = await this.getTaskByToken(taskToken);
    return task && (task.kind === 'nexus' || task.kind === 'nexus-external' ||
      task.kind === 'nexus-handler-callback') ? task : undefined;
  }

  async getTaskState(
    key: WorkflowKey,
    scheduledEventId: number,
    kind: NewTask['kind'],
    timeoutType?: NewTask['timeoutType'],
  ): Promise<TaskStateRecord | undefined> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 0) return undefined;
    if (isMatchingTaskKind(kind)) {
      const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
      if (!listSnapshots) return undefined;
      const snapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
      const matches = snapshots.filter(snapshot => snapshot.kind === kind &&
        snapshot.scheduledEventId === scheduledEventId && snapshot.state !== 'deleted')
        .sort((left, right) => {
          const stateOrder = (state: MatchingTaskSnapshot['state']): number =>
            state === 'queued' ? 0 : state === 'leased' ? 1 : 2;
          return stateOrder(left.state) - stateOrder(right.state) ||
            (right.attempt ?? 0) - (left.attempt ?? 0) || right.createdAt - left.createdAt;
        });
      const task = matches[0];
      return task ? {
        state: task.state === 'deleted' ? 'completed' : task.state,
        attempt: task.attempt ?? 0,
        availableAt: task.availableAt ?? task.createdAt,
        ...(task.triggerEventId === undefined ? {} : { triggerEventId: task.triggerEventId }),
      } : undefined;
    }

    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    if (!await this.host.ownsHistoryShard(shardId)) return undefined;
    const tasks = await this.host.historyTasks.getTasksForWorkflow(shardId, key);
    const matches = tasks.filter(task => task.lookup?.taskKind === kind &&
      task.lookup.scheduledEventId === scheduledEventId &&
      (timeoutType === undefined || task.lookup.timeoutType === timeoutType));
    if (matches.length === 0) return undefined;
    const states: Array<{ task: (typeof matches)[number]; lease: CassandraHistoryTaskLease | undefined }> = [];
    const lookupNow = Date.now();
    for (let offset = 0; offset < matches.length; offset += taskStateLeaseLookupConcurrency) {
      const batch = matches.slice(offset, offset + taskStateLeaseLookupConcurrency);
      states.push(...await Promise.all(batch.map(async task => ({
        task,
        lease: await this.host.historyTaskLeases.getByTask(task, lookupNow),
      }))));
    }
    states.sort((left, right) => {
      const leftState = left.lease ? 1 : 0;
      const rightState = right.lease ? 1 : 0;
      return leftState - rightState ||
        (right.lease?.attempt ?? right.task.lookup?.attempt ?? 0) -
          (left.lease?.attempt ?? left.task.lookup?.attempt ?? 0) ||
        (left.task.taskId > right.task.taskId ? -1 : left.task.taskId < right.task.taskId ? 1 : 0);
    });
    const selected = states[0]!;
    return {
      state: selected.lease ? 'leased' : 'queued',
      attempt: selected.lease?.attempt ?? selected.task.lookup?.attempt ?? 0,
      availableAt: this.host.historyTaskAvailableAt(selected.task),
      ...(selected.task.lookup?.triggerEventId === undefined
        ? {} : { triggerEventId: selected.task.lookup.triggerEventId }),
    };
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
    if (!taskToken) return false;
    if (taskToken.startsWith(CASSANDRA_HISTORY_TASK_TOKEN_PREFIX)) {
      const locator = parseCassandraHistoryTaskLeaseToken(taskToken);
      if (!locator) return false;
      const lease = await this.host.historyTaskLeases.getByToken(taskToken);
      if (!lease || lease.historyShardId !== locator.historyShardId ||
        lease.namespaceId !== taskKey.namespaceId || lease.workflowId !== taskKey.workflowId || lease.runId !== taskKey.runId ||
        (taskKeyDiffers && lease.kind !== 'child-close')) {
        return false;
      }
      return this.completeHistoryTaskAndAppendHistory(lease, key, events, options);
    }
    if (taskKeyDiffers) return false;
    const reader = this.host.matchingTaskStartReader?.getLeasedTaskSnapshotForStartByToken;
    if (!reader) throw new Error('Cassandra Matching task completion snapshot reader is not configured');
    const leased = await reader.call(this.host.matchingTaskStartReader, taskToken, Date.now(), true, true);
    if (!leased || leased.task.taskToken !== taskToken || leased.snapshot.state !== 'leased' ||
      leased.task.namespaceId !== key.namespaceId || leased.task.workflowId !== key.workflowId ||
      leased.task.runId !== key.runId) return false;

    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    if (leased.task.historyShardId !== shardId || leased.snapshot.historyShardId !== shardId ||
      leased.snapshot.namespaceId !== key.namespaceId || leased.snapshot.workflowId !== key.workflowId ||
      leased.snapshot.runId !== key.runId || !leased.snapshot.temporalTaskId) return false;
    const temporalTaskId = cassandraInt64(leased.snapshot.temporalTaskId, 'Temporal task ID');
    if (temporalTaskId < 1n) return false;

    return this.host.withWorkflowWriteLock(key, async () => {
      const currentLease = await reader.call(
        this.host.matchingTaskStartReader, taskToken, Date.now(),
        leased.task.kind === 'workflow-query', leased.task.kind === 'activity',
      );
      if (!currentLease || currentLease.task.taskToken !== taskToken || currentLease.task.kind !== leased.task.kind) {
        return false;
      }
      if (currentLease.task.namespaceId !== key.namespaceId || currentLease.task.workflowId !== key.workflowId ||
        currentLease.task.runId !== key.runId || currentLease.task.queryId !== leased.task.queryId) return false;
      if (currentLease.task.kind === 'activity' && currentLease.task.leaseUntil <= Date.now() &&
        !(await this.isCurrentStartedActivityAttempt(currentLease.task, taskToken))) return false;
      if (await this.host.matchingOutbox.hasCompletedSnapshot(shardId, temporalTaskId)) return false;
      if (leased.task.kind === 'workflow-query' && await this.host.matchingOutbox.hasNewerSnapshot(
        shardId, temporalTaskId, currentLease.snapshot.revision,
      )) return false;
      const workflow = await this.host.getWorkflow(key);
      if (!workflow) return false;
      if (options.expectedWorkflowVersion) assertWorkflowVersion(options.expectedWorkflowVersion, workflow);
      if (leased.task.kind === 'workflow-query') {
        const queryId = leased.task.queryId;
        if (!queryId || queryCompletions.length !== 1 || queryCompletions[0]?.queryId !== queryId) return false;
        const query = await this.host.workflowQueries.get(queryId);
        if (!query || query.state !== 'pending' || query.expiresAt <= Date.now() ||
          query.namespaceId !== key.namespaceId || query.workflowId !== key.workflowId || query.runId !== key.runId ||
          query.historyShardId !== shardId) return false;
      }

      const invalidations = invalidateTasks === undefined
        ? [] : Array.isArray(invalidateTasks) ? [...invalidateTasks] : [invalidateTasks];
      if (replaceActivityTimeoutsForScheduledEventId !== undefined) {
        invalidations.push({
          kind: 'timeout',
          scheduledEventId: replaceActivityTimeoutsForScheduledEventId,
          includeQueued: true,
        });
      }
      const invalidationMutations = await this.host.prepareTaskInvalidationMutations(
        key,
        invalidations,
        [completedMatchingTaskSnapshot(currentLease.snapshot)],
      );
      const activityPauseMutation = await this.host.prepareActivityPauseCompletionMutation(key, mutation);
      const mutableStateUpdate: CassandraWorkflowHistoryMutableStateUpdate = {
        activityCondition: options.activityCondition,
        ...(leased.task.kind === 'workflow' && currentLease.task.scheduledEventId === workflow.transientWorkflowTask?.scheduledEventId
          ? { transientWorkflowTaskHistory: null } : {}),
        ...(successorWorkflow === undefined ? {} : { successorWorkflow }),
        ...(stickyTaskQueueUpdate === undefined ? {} : { stickyTaskQueueUpdate }),
        ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
        ...(versioningTransition === undefined ? {} : { versioningTransition }),
        ...(workflowTaskAttemptsSinceLastSuccessUpdate === undefined ? {} : {
          workflowTaskAttemptsSinceLastSuccess: workflowTaskAttemptsSinceLastSuccessUpdate,
        }),
        ...(workflowTaskHeartbeatStartedAtUpdate === undefined ? {} : {
          workflowTaskHeartbeatStartedAt: workflowTaskHeartbeatStartedAtUpdate,
        }),
        ...(activityExecutionStateUpdate === undefined ? {} : { activityExecutionStateUpdate }),
        ...(activityExecutionStateUpdate === null ? {
          activityExecutionStateClearScheduledEventId: leased.task.scheduledEventId,
        } : {}),
        ...(reportedProblemsUpdate === undefined ? {} : { reportedProblemsUpdate }),
        ...(expectedBufferedWorkflowEvents === undefined ? {} : { expectedBufferedWorkflowEvents }),
        ...(clearBufferedWorkflowEvents ? { clearBufferedWorkflowEvents: true } : {}),
      };
      const activityExecutionRequestDataStatements = mutation?.clearActivityExecutionRequestData
        ? [this.host.activityMetadata.clearActivityExecutionRequestDataStatement(
          key,
          mutation.clearActivityExecutionRequestData.requestType,
          mutation.clearActivityExecutionRequestData.requestId,
        )]
        : [];
      const activityResetStateStatements = this.activityResetStateStatements(key, mutation);

      for (let attempt = 0; attempt < 3; attempt += 1) {
        if (leased.task.kind === 'workflow-query') {
          const query = await this.host.workflowQueries.get(leased.task.queryId!);
          if (!query || query.state !== 'pending') return false;
        }
        const queryStatements = await this.host.workflowQueryCompletionStatements(key, queryCompletions);
        if (leased.task.kind === 'workflow-query' && queryStatements.length === 0) return false;
        try {
          const additionalStatements = [
            ...queryStatements,
            ...activityExecutionRequestDataStatements,
            ...activityResetStateStatements,
            ...(activityPauseMutation?.statements ?? []),
          ];
          const result = await this.host.appendWorkflowHistory(
            key,
            events,
            newTasks,
            status,
            undefined,
            [...invalidationMutations.deleteTasks, ...(activityPauseMutation?.deleteTasks ?? [])],
            invalidationMutations.matchingTaskSnapshots,
            activityExecutionStateUpdate,
            {
              ...mutableStateUpdate,
              ...(additionalStatements.length > 0
                ? { additionalStatements }
                : {}),
            },
          );
          return result === 'appended';
        } catch (error) {
          if (!(error instanceof WorkflowHistoryConflictError)) throw error;
          if (await this.host.matchingOutbox.hasCompletedSnapshot(shardId, temporalTaskId)) return false;
          if (attempt >= 2 || queryCompletions.length === 0) throw error;
          let terminalQueryWonRace = false;
          for (let offset = 0; offset < queryCompletions.length; offset += queryCompletionLookupConcurrency) {
            const batch = queryCompletions.slice(offset, offset + queryCompletionLookupConcurrency);
            const results = await Promise.all(batch.map(async completion => {
              const query = await this.host.workflowQueries.get(completion.queryId);
              return !query || query.state !== 'pending';
            }));
            if (results.some(Boolean)) {
              terminalQueryWonRace = true;
              break;
            }
          }
          if (!terminalQueryWonRace) throw error;
          if (leased.task.kind === 'workflow-query') return false;
        }
      }
      return false;
    });
  }

  private async completeHistoryTaskAndAppendHistory(
    lease: CassandraHistoryTaskLease,
    key: WorkflowKey,
    events: Uint8Array[],
    options: CompleteTaskOptions,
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
    return this.host.withWorkflowWriteLock(key, async () => {
      const currentLease = await this.host.historyTaskLeases.getByToken(lease.taskToken);
      if (!currentLease || currentLease.namespaceId !== taskKey.namespaceId ||
        currentLease.workflowId !== taskKey.workflowId || currentLease.runId !== taskKey.runId ||
        (taskKeyDiffers && currentLease.kind !== 'child-close')) return false;
      const leasedTask = await this.host.getLeasedHistoryTask(currentLease);
      const lookup = leasedTask?.lookup;
      if (!leasedTask || !lookup || (lookup.namespaceId !== taskKey.namespaceId || lookup.workflowId !== taskKey.workflowId ||
        lookup.runId !== taskKey.runId) || (taskKeyDiffers && lookup.taskKind !== 'child-close')) return false;
      const workflow = await this.host.getWorkflow(key);
      if (!workflow) return false;
      if (options.expectedWorkflowVersion) assertWorkflowVersion(options.expectedWorkflowVersion, workflow);
      const check = options.activityTimeoutCheck;
      if (check) {
        if (lookup.scheduledEventId === undefined) return false;
        if (check.kind === 'unstarted') {
          const state = await this.host.getActivityExecutionState(key, lookup.scheduledEventId);
          if (state?.state === 'started') throw new ActivityTimeoutConflictError();
        } else {
          const heartbeat = await this.host.activityMetadata.getActivityHeartbeat(key, lookup.scheduledEventId);
          if (heartbeat?.updatedAt !== check.updatedAt) throw new ActivityTimeoutConflictError();
        }
      }
      const invalidations = invalidateTasks === undefined
        ? [] : Array.isArray(invalidateTasks) ? [...invalidateTasks] : [invalidateTasks];
      if (replaceActivityTimeoutsForScheduledEventId !== undefined) {
        invalidations.push({
          kind: 'timeout',
          scheduledEventId: replaceActivityTimeoutsForScheduledEventId,
          includeQueued: true,
        });
      }
      const invalidationMutations = await this.host.prepareTaskInvalidationMutations(key, invalidations);
      const activityPauseMutation = await this.host.prepareActivityPauseCompletionMutation(key, mutation);
      const queryStatements = await this.host.workflowQueryCompletionStatements(key, queryCompletions);
      if (queryCompletions.length > 0 && queryStatements.length === 0) return false;
      const activityExecutionRequestDataStatements = mutation?.clearActivityExecutionRequestData
        ? [this.host.activityMetadata.clearActivityExecutionRequestDataStatement(
          key,
          mutation.clearActivityExecutionRequestData.requestType,
          mutation.clearActivityExecutionRequestData.requestId,
        )]
        : [];
      const activityResetStateStatements = this.activityResetStateStatements(key, mutation);
      const mutableStateUpdate: CassandraWorkflowHistoryMutableStateUpdate = {
        activityCondition: options.activityCondition,
        ...(lookup.taskKind === 'timeout' && lookup.timeoutType === 'workflow-task' &&
          workflow.transientWorkflowTask?.startedEventId === lookup.triggerEventId ? { transientWorkflowTaskHistory: null } : {}),
        ...(successorWorkflow === undefined ? {} : { successorWorkflow }),
        ...(stickyTaskQueueUpdate === undefined ? {} : { stickyTaskQueueUpdate }),
        ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
        ...(versioningTransition === undefined ? {} : { versioningTransition }),
        ...(workflowTaskAttemptsSinceLastSuccessUpdate === undefined ? {} : {
          workflowTaskAttemptsSinceLastSuccess: workflowTaskAttemptsSinceLastSuccessUpdate,
        }),
        ...(workflowTaskHeartbeatStartedAtUpdate === undefined ? {} : {
          workflowTaskHeartbeatStartedAt: workflowTaskHeartbeatStartedAtUpdate,
        }),
        ...(activityExecutionStateUpdate === undefined ? {} : { activityExecutionStateUpdate }),
        ...(reportedProblemsUpdate === undefined ? {} : { reportedProblemsUpdate }),
        ...(expectedBufferedWorkflowEvents === undefined ? {} : { expectedBufferedWorkflowEvents }),
        ...(clearBufferedWorkflowEvents ? { clearBufferedWorkflowEvents: true } : {}),
        ...(taskKeyDiffers ? {} : { taskLeaseCompletion: currentLease }),
        additionalStatements: [
          ...queryStatements,
          ...activityExecutionRequestDataStatements,
          ...activityResetStateStatements,
          ...(activityPauseMutation?.statements ?? []),
        ],
      };
      if (activityExecutionStateUpdate === null) {
        const scheduledEventId = leasedTask.lookup?.scheduledEventId;
        if (typeof scheduledEventId !== 'number' || !Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new TypeError('Cassandra ActivityInfo clear requires a positive scheduled event ID');
        }
        mutableStateUpdate.activityExecutionStateClearScheduledEventId = scheduledEventId;
      }
      const result = await this.host.appendWorkflowHistory(
        key,
        events,
        newTasks,
        status,
        undefined,
        [...(taskKeyDiffers ? [] : [leasedTask]), ...invalidationMutations.deleteTasks,
          ...(activityPauseMutation?.deleteTasks ?? [])],
        invalidationMutations.matchingTaskSnapshots,
        activityExecutionStateUpdate,
        mutableStateUpdate,
      );
      if (result !== 'appended') return false;
      if (taskKeyDiffers) await this.completeTask(currentLease.taskToken);
      return true;
    });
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
    return this.host.withWorkflowWriteLock(key, async () => {
      const invalidationMutations = await this.host.prepareTaskInvalidationMutations(key, invalidateTasks);
      const mutableStateUpdate: CassandraWorkflowHistoryMutableStateUpdate = {
        activityCondition: options.activityCondition,
        ...(successorWorkflow === undefined ? {} : { successorWorkflow }),
        ...(stickyTaskQueueUpdate === undefined ? {} : { stickyTaskQueueUpdate }),
        ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
        ...(versioningTransition === undefined ? {} : { versioningTransition }),
        ...(reportedProblemsUpdate === undefined ? {} : { reportedProblemsUpdate }),
        ...(workflowTaskAttemptsSinceLastSuccessUpdate === undefined ? {} : {
          workflowTaskAttemptsSinceLastSuccess: workflowTaskAttemptsSinceLastSuccessUpdate,
        }),
        ...(workflowTaskHeartbeatStartedAtUpdate === undefined ? {} : {
          workflowTaskHeartbeatStartedAt: workflowTaskHeartbeatStartedAtUpdate,
        }),
      };
      const result = await this.host.appendWorkflowHistory(
        key,
        events,
        newTasks,
        status,
        undefined,
        invalidationMutations.deleteTasks,
        invalidationMutations.matchingTaskSnapshots,
        undefined,
        mutableStateUpdate,
      );
      return result === 'appended';
    });
  }

  async startLeasedTaskAndAppendHistory(
    taskToken: string,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined> {
    if (!taskToken || !requestId) return undefined;
    const reader = this.host.matchingTaskStartReader?.getLeasedTaskSnapshotForStartByToken;
    if (!reader) throw new Error('Cassandra Matching task-token start reader is not configured');
    const leased = await reader.call(this.host.matchingTaskStartReader, taskToken, Date.now());
    if (!leased) return undefined;
    return this.startMatchingTask(leased.task, leased.snapshot, requestId, buildStartedEvent);
  }

  async leaseTaskAndAppendHistory(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: AsyncTaskLeaseDuration,
    buildStartedEvent: AsyncStartedEventFactory,
    canLease?: AsyncTaskEligibility,
    appendStartedEvent = true,
    queueConfigOverrides?: Record<string, unknown>,
  ): Promise<{ task: LeasedTask; workflow: WorkflowRecord; eventId: number; eventData: Uint8Array } | undefined> {
    const matchingReader = this.host.matchingTaskStartReader;
    if (!isMatchingTaskKind(kind) || !matchingReader?.leaseTask ||
      !matchingReader.getLeasedTaskSnapshotForStart) return undefined;
    const taskLeaseMs = typeof leaseMs === 'number' ? leaseMs : 60_000;
    const leaseTask = matchingReader.leaseTask;
    const eligible = async (task: LeasedTask): Promise<{ eligible: boolean; leaseMs?: number }> => {
      if (task.historyShardId === undefined || !await this.host.ownsHistoryShard(task.historyShardId)) {
        return { eligible: false };
      }
      const workflow = await this.host.getWorkflow(task);
      if (!workflow) return { eligible: false };
      let queryExpiresAt: number | undefined;
      if (task.kind === 'workflow-query') {
        const query = task.queryId ? await this.host.getWorkflowQuery(task.queryId) : undefined;
        if (!query || query.state !== 'pending') return { eligible: false };
        if (query.expiresAt <= Date.now()) {
          await this.host.expireWorkflowQuery(query.queryId);
          return { eligible: false };
        }
        if (query.namespaceId !== task.namespaceId || query.workflowId !== task.workflowId ||
          query.runId !== task.runId || query.historyShardId !== task.historyShardId || !task.temporalTaskId ||
          task.matchingTaskRevision === undefined || await this.host.matchingOutbox.hasNewerSnapshot(
            query.historyShardId, task.temporalTaskId, task.matchingTaskRevision,
          )) return { eligible: false };
        queryExpiresAt = query.expiresAt;
      }
      const transaction = this.taskStartTransactionContext();
      const accepted = canLease ? await canLease(task, workflow, transaction) : true;
      if (!accepted) return { eligible: false };
      const duration = typeof leaseMs === 'number' ? leaseMs : await leaseMs(task, workflow, transaction);
      if (!Number.isFinite(duration) || duration <= 0) {
        throw new RangeError('Cassandra Matching task lease duration must be positive');
      }
      return { eligible: true, leaseMs: queryExpiresAt === undefined
        ? duration : Math.min(duration, Math.max(1, queryExpiresAt - Date.now())) };
    };
    const leasedTask = await leaseTask.call(this.host.matchingTaskStartReader, {
      namespaceId,
      taskQueue,
      kind,
      owner,
      leaseMs: taskLeaseMs,
      taskQueueType: matchingTaskQueueType(kind),
      queueConfig: queueConfigOverrides ?? {},
      eligibleAsync: eligible,
    });
    if (!leasedTask || !leasedTask.taskToken || leasedTask.matchingTaskRevision === undefined) return undefined;
    if (leasedTask.kind === 'workflow-query') {
      if (!leasedTask.queryId || leasedTask.historyShardId === undefined || !leasedTask.temporalTaskId) return undefined;
      const key = { namespaceId: leasedTask.namespaceId, workflowId: leasedTask.workflowId, runId: leasedTask.runId };
      const getLeasedTask = matchingReader.getLeasedTaskForStart;
      let expiredQueryId: string | undefined;
      const queryLease = await this.host.withWorkflowWriteLock(key, async () => {
        await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
        const current = await getLeasedTask.call(
          matchingReader, leasedTask.id, leasedTask.taskToken, leasedTask.matchingTaskRevision!, Date.now(),
        );
        if (!current || current.kind !== 'workflow-query' || current.queryId !== leasedTask.queryId ||
          current.taskToken !== leasedTask.taskToken || current.matchingTaskRevision !== leasedTask.matchingTaskRevision ||
          current.temporalTaskId !== leasedTask.temporalTaskId || current.historyShardId !== leasedTask.historyShardId ||
          current.namespaceId !== key.namespaceId || current.workflowId !== key.workflowId || current.runId !== key.runId) {
          return undefined;
        }
        const query = await this.host.getWorkflowQuery(current.queryId!);
        if (!query || query.state !== 'pending' || query.namespaceId !== current.namespaceId ||
          query.workflowId !== current.workflowId || query.runId !== current.runId ||
          query.historyShardId !== current.historyShardId) return undefined;
        if (query.expiresAt <= Date.now()) {
          expiredQueryId = query.queryId;
          return undefined;
        }
        if (await this.host.matchingOutbox.hasNewerSnapshot(
          query.historyShardId, current.temporalTaskId!, current.matchingTaskRevision!,
        )) {
          await matchingReader.completeTaskByToken?.call(matchingReader, current.taskToken);
          return undefined;
        }
        const effectiveLeaseUntil = Math.min(current.leaseUntil, query.expiresAt);
        if (effectiveLeaseUntil <= Date.now()) {
          if (query.expiresAt <= Date.now()) expiredQueryId = query.queryId;
          return undefined;
        }
        const setLeaseUntil = matchingReader.setWorkflowQueryTaskLeaseUntil;
        if (effectiveLeaseUntil !== current.leaseUntil && (!setLeaseUntil || !await setLeaseUntil.call(
          matchingReader, current.taskToken, query.queryId, effectiveLeaseUntil,
        ))) {
          if (query.expiresAt <= Date.now()) expiredQueryId = query.queryId;
          return undefined;
        }
        const leased = await matchingReader.getLeasedTaskSnapshotForStart!.call(
          matchingReader, current.id, current.taskToken, current.matchingTaskRevision!, Date.now(),
        );
        if (!leased) return undefined;
        const workflow = await this.host.getWorkflow(leased.task);
        if (!workflow) return undefined;
        return { task: leased.task, workflow, eventId: 0, eventData: new Uint8Array() };
      });
      if (expiredQueryId) await this.host.expireWorkflowQuery(expiredQueryId);
      return queryLease;
    }
    const leased = await matchingReader.getLeasedTaskSnapshotForStart.call(
      matchingReader,
      leasedTask.id,
      leasedTask.taskToken,
      leasedTask.matchingTaskRevision,
      Date.now(),
    );
    if (!leased) return undefined;
    if (!appendStartedEvent) {
      const workflow = await this.host.getWorkflow(leased.task);
      return workflow ? {
        task: leased.task,
        workflow,
        eventId: leased.task.startedEventId ?? 0,
        eventData: new Uint8Array(),
      } : undefined;
    }
    return this.startMatchingTask(leased.task, leased.snapshot, randomUUID(), buildStartedEvent);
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
    const now = Date.now();
    if (!taskId || !taskToken || !requestId || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(leaseUntil) || leaseUntil <= now || !Number.isSafeInteger(expectedMatchingRevision) ||
      expectedMatchingRevision < 1) return undefined;
    const getLeasedTask = this.host.matchingTaskStartReader?.getLeasedTaskForStart;
    if (!getLeasedTask) throw new Error('Cassandra Matching task start reader is not configured');
    const task = await getLeasedTask.call(
      this.host.matchingTaskStartReader, taskId, taskToken, expectedMatchingRevision, now,
    );
    if (!task || task.kind !== expectedKind || task.attempt < attempt ||
      task.historyShardId === undefined || !await this.host.ownsHistoryShard(task.historyShardId)) return undefined;
    await this.host.namespaces.assertNamespaceCanProgress(task.namespaceId);
    if (expectedKind !== 'workflow-query') return task;
    const initialQuery = task.queryId ? await this.host.getWorkflowQuery(task.queryId) : undefined;
    if (!initialQuery || initialQuery.state !== 'pending' || initialQuery.namespaceId !== task.namespaceId ||
      initialQuery.workflowId !== task.workflowId || initialQuery.runId !== task.runId ||
      initialQuery.historyShardId !== task.historyShardId) return undefined;
    if (initialQuery.expiresAt <= now) {
      await this.host.expireWorkflowQuery(initialQuery.queryId);
      return undefined;
    }
    const key = { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
    let expiredQueryId: string | undefined;
    const queryLease = await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const current = await getLeasedTask.call(
        this.host.matchingTaskStartReader, taskId, taskToken, expectedMatchingRevision, Date.now(),
      );
      if (!current || current.kind !== 'workflow-query' || current.queryId !== task.queryId ||
        current.matchingTaskRevision !== expectedMatchingRevision || !current.temporalTaskId ||
        current.historyShardId !== task.historyShardId || current.namespaceId !== key.namespaceId ||
        current.workflowId !== key.workflowId || current.runId !== key.runId) return undefined;
      const query = await this.host.getWorkflowQuery(current.queryId!);
      if (!query || query.state !== 'pending' || query.namespaceId !== current.namespaceId ||
        query.workflowId !== current.workflowId || query.runId !== current.runId ||
        query.historyShardId !== current.historyShardId) return undefined;
      if (query.expiresAt <= Date.now()) {
        expiredQueryId = query.queryId;
        return undefined;
      }
      if (await this.host.matchingOutbox.hasNewerSnapshot(
        query.historyShardId, current.temporalTaskId, current.matchingTaskRevision!,
      )) {
        await this.host.matchingTaskStartReader?.completeTaskByToken?.call(
          this.host.matchingTaskStartReader, taskToken,
        );
        return undefined;
      }
      const effectiveLeaseUntil = Math.min(leaseUntil, current.leaseUntil, query.expiresAt);
      if (effectiveLeaseUntil <= Date.now()) {
        if (query.expiresAt <= Date.now()) expiredQueryId = query.queryId;
        return undefined;
      }
      if (effectiveLeaseUntil !== current.leaseUntil) {
        const setLeaseUntil = this.host.matchingTaskStartReader?.setWorkflowQueryTaskLeaseUntil;
        if (!setLeaseUntil || !await setLeaseUntil.call(
          this.host.matchingTaskStartReader, taskToken, query.queryId, effectiveLeaseUntil, now,
        )) {
          if (query.expiresAt <= Date.now()) expiredQueryId = query.queryId;
          return undefined;
        }
      }
      return { ...current, leaseUntil: effectiveLeaseUntil };
    });
    if (expiredQueryId) await this.host.expireWorkflowQuery(expiredQueryId);
    return queryLease;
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
    if (!taskId || !taskToken || !requestId || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(leaseUntil) || leaseUntil <= Date.now() ||
      !Number.isSafeInteger(expectedMatchingRevision) || expectedMatchingRevision < 1) return undefined;
    const reader = this.host.matchingTaskStartReader?.getLeasedTaskSnapshotForStart;
    if (!reader) throw new Error('Cassandra Matching task-start snapshot reader is not configured');
    const leased = await reader.call(this.host.matchingTaskStartReader,
      taskId, taskToken, expectedMatchingRevision, Date.now());
    if (!leased) return undefined;
    return this.startMatchingTask(leased.task, leased.snapshot, requestId, buildStartedEvent);
  }

  private async startMatchingTask(
    task: LeasedTask,
    matchingSnapshot: MatchingTaskSnapshot,
    requestId: string,
    buildStartedEvent: AsyncStartedEventFactory,
  ): Promise<LeasedTaskStartResult | undefined> {
    if ((task.kind !== 'workflow' && task.kind !== 'activity') || task.historyShardId === undefined ||
      matchingSnapshot.id !== task.id || matchingSnapshot.historyShardId !== task.historyShardId ||
      matchingSnapshot.namespaceId !== task.namespaceId || matchingSnapshot.workflowId !== task.workflowId ||
      matchingSnapshot.runId !== task.runId || matchingSnapshot.state !== 'leased' ||
      !matchingSnapshot.temporalTaskId || cassandraInt64(matchingSnapshot.temporalTaskId, 'Temporal task ID') < 1n) {
      return undefined;
    }
    const key = { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
    if (workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount) !== task.historyShardId) {
      return undefined;
    }
    return this.host.withWorkflowWriteLock(key, async () => {
      const workflow = await this.host.getWorkflow(key);
      if (!workflow) return undefined;
      const transaction = this.taskStartTransactionContext();
      const alreadyStarted = await this.readAlreadyStartedTaskResult(
        task, matchingSnapshot, workflow, requestId, transaction,
      );
      if (alreadyStarted !== undefined) return alreadyStarted ?? undefined;
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);

      const taskStartReader = this.host.matchingTaskStartReader;
      const reserveTaskStart = taskStartReader?.reserveTaskStart;
      if (!reserveTaskStart) throw new Error('Cassandra Matching task-start reservation is not configured');
      const reservation = await reserveTaskStart.call(
        taskStartReader, task.id, task.taskToken, matchingSnapshot.revision, Date.now(),
      );
      if (!reservation) return undefined;
      let startedTask = reservation.task;
      let currentSnapshot = reservation.snapshot;

      const eventId = workflow.nextEventId;
      const built = await buildStartedEvent(startedTask, workflow, eventId, Date.now(), transaction);
      const result: StartedEventResult = built instanceof Uint8Array ? { eventData: built } : built;
      const deferHistoryEvent = result.deferHistoryEvent === true;
      const activityState = result.activityExecutionStateUpdate ?? undefined;
      if (deferHistoryEvent && (!activityState || startedTask.kind !== 'activity' ||
        result.startedEventId !== 0 || result.eventData.byteLength !== 0)) {
        throw new Error(`Cassandra task ${startedTask.id} returned an invalid deferred Activity start`);
      }
      if (!deferHistoryEvent && activityState) {
        throw new Error(`Cassandra task ${startedTask.id} returned Activity state without a deferred start`);
      }

      const historyEvents = result.transientHistoryEvents ?? (deferHistoryEvent ? [] : [result.eventData]);
      const startedEventId = result.startedEventId ?? eventId;
      if (!deferHistoryEvent && historyEvents.length === 0) {
        throw new Error(`Cassandra task ${startedTask.id} returned no start History event`);
      }
      if (result.transientHistoryEvents) {
        if (startedTask.kind !== 'workflow' || result.transientHistoryEvents.length !== 2 ||
          historyEventId(result.transientHistoryEvents[0]!) !== eventId ||
          historyEventId(result.transientHistoryEvents[1]!) !== startedEventId ||
          startedEventId !== eventId + 1) {
          throw new Error(`Cassandra task ${startedTask.id} returned an invalid transient Workflow Task suffix`);
        }
      } else if (!deferHistoryEvent &&
        (startedEventId !== eventId || historyEventId(result.eventData) !== startedEventId)) {
        throw new Error(`Cassandra task ${startedTask.id} returned a start event with an unexpected event ID`);
      }
      for (const additionalTask of result.tasks ?? []) {
        if (additionalTask.namespaceId !== key.namespaceId || additionalTask.workflowId !== key.workflowId ||
          additionalTask.runId !== key.runId) {
          throw new Error('Cassandra task-start callbacks may only schedule tasks for the workflow being started');
        }
      }
      if (activityState && (activityState.scheduledEventId !== startedTask.scheduledEventId ||
        activityState.requestId !== requestId || activityState.state !== 'started')) {
        throw new Error(`Cassandra task ${startedTask.id} returned mismatched Activity start state`);
      }
      const finalReservation = await reserveTaskStart.call(
        taskStartReader, startedTask.id, startedTask.taskToken, currentSnapshot.revision, Date.now(),
      );
      if (!finalReservation) return undefined;
      startedTask = finalReservation.task;
      currentSnapshot = finalReservation.snapshot;

      const nextRevision = currentSnapshot.revision + 1;
      if (!Number.isSafeInteger(nextRevision) || nextRevision < 1) {
        throw new RangeError('Cassandra Matching task revision exceeded the safe integer range');
      }
      const startedSnapshotWithEvent: MatchingTaskSnapshot = {
        ...currentSnapshot,
        state: 'leased',
        startedEventId,
        revision: nextRevision,
        ...(result.versioningRevisionNumber === undefined
          ? {} : { versioningRevisionNumber: result.versioningRevisionNumber }),
      };
      const appended = await this.host.appendWorkflowHistory(
        key, result.transientHistoryEvents ? [] : historyEvents, result.tasks ?? [], undefined, undefined, [],
        [startedSnapshotWithEvent], activityState,
        {
          ...(result.transientHistoryEvents ? {
            transientWorkflowTaskHistory: { attempt: startedTask.attempt, events: result.transientHistoryEvents },
          } : {}),
          ...(result.versioningRevisionNumber === undefined
            ? {} : { versioningRevisionNumber: result.versioningRevisionNumber }),
          ...(result.versioningTransition === undefined ? {} : { versioningTransition: result.versioningTransition }),
        },
      );
      if (appended !== 'appended') return undefined;
      const eventData = deferHistoryEvent || result.transientHistoryEvents ? new Uint8Array()
        : await this.host.getHistoryEvent(key, startedEventId);
      if (!deferHistoryEvent && !result.transientHistoryEvents && !eventData) {
        throw new Error(`Cassandra task ${startedTask.id} start event ${startedEventId} was not persisted`);
      }
      return {
        task: { ...startedTask, startedEventId, matchingTaskRevision: nextRevision,
          ...(result.transientHistoryEvents ? { transientHistory: result.transientHistoryEvents } : {}) },
        workflow: { ...workflow, nextEventId: workflow.nextEventId + historyEvents.length,
          ...(result.transientHistoryEvents ? { transientWorkflowTask: {
            scheduledEventId: startedTask.scheduledEventId, startedEventId, attempt: startedTask.attempt,
          } } : {}) },
        eventId: startedEventId,
        eventData: eventData ?? new Uint8Array(),
      };
    });
  }

  private async readAlreadyStartedTaskResult(
    task: LeasedTask,
    matchingSnapshot: MatchingTaskSnapshot,
    workflow: CassandraDecodedWorkflowRecord,
    requestId: string,
    transaction: AsyncTaskStartTransactionContext,
  ): Promise<LeasedTaskStartResult | null | undefined> {
    if (task.kind === 'activity') {
      const state = await transaction.getActivityExecutionState(task, task.scheduledEventId);
      if (state?.state === 'started') {
        return state.requestId === requestId
          ? { task, workflow, eventId: 0, eventData: new Uint8Array() }
          : null;
      }
      return task.startedEventId === undefined ? undefined : null;
    }

    if (workflow.transientWorkflowTask?.scheduledEventId === task.scheduledEventId && workflow.transientWorkflowTaskHistory) {
      const started = workflow.transientWorkflowTaskHistory[1]!;
      if (eventAttributes(started, 'workflowTaskStartedEventAttributes')?.requestId !== requestId) return null;
      return {
        task: { ...task, startedEventId: workflow.transientWorkflowTask.startedEventId,
          matchingTaskRevision: matchingSnapshot.revision, transientHistory: workflow.transientWorkflowTaskHistory },
        workflow, eventId: workflow.transientWorkflowTask.startedEventId, eventData: started,
      };
    }
    const eventData = await this.latestWorkflowTaskLifecycleEvent(task, workflow);
    if (!eventData) {
      return task.startedEventId === undefined && task.scheduledEventId === 1 ? undefined : null;
    }
    const eventType = historyEventType(eventData);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      const attributes = eventAttributes(eventData, 'workflowTaskStartedEventAttributes');
      if (Number(attributes?.scheduledEventId ?? 0) !== task.scheduledEventId ||
        attributes?.requestId !== requestId) return null;
      const startedEventId = historyEventId(eventData);
      if (!Number.isSafeInteger(startedEventId) || startedEventId < 1 ||
        (task.startedEventId !== undefined && task.startedEventId !== startedEventId)) return null;
      return {
        task: { ...task, startedEventId, matchingTaskRevision: matchingSnapshot.revision },
        workflow,
        eventId: startedEventId,
        eventData,
      };
    }
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) {
      return historyEventId(eventData) === task.scheduledEventId && task.startedEventId === undefined
        ? undefined : null;
    }
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) {
      const attributeName = eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED
        ? 'workflowTaskCompletedEventAttributes'
        : eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED
          ? 'workflowTaskFailedEventAttributes' : 'workflowTaskTimedOutEventAttributes';
      const outcomeScheduledEventId = Number(eventAttributes(eventData, attributeName)?.scheduledEventId ?? 0);
      const retryingTransientTask = task.attempt > 1 && task.startedEventId === undefined &&
        Number.isSafeInteger(outcomeScheduledEventId) && outcomeScheduledEventId > 0 &&
        outcomeScheduledEventId !== task.scheduledEventId && (
          workflow.transientWorkflowTask?.scheduledEventId === task.scheduledEventId ||
          task.scheduledEventId === workflow.nextEventId
        );
      return retryingTransientTask ? undefined : null;
    }
    return null;
  }

  private async latestWorkflowTaskLifecycleEvent(
    task: LeasedTask,
    workflow: WorkflowRecord,
  ): Promise<Uint8Array | undefined> {
    if (!Number.isSafeInteger(workflow.nextEventId) || workflow.nextEventId < 2) {
      throw new RangeError('Cassandra workflow next event ID is invalid while starting a Workflow Task');
    }
    let beforeEventId = workflow.nextEventId;
    let pageSize = 64;
    while (beforeEventId > 1) {
      const page = await this.host.listHistoryPageReverse(task, beforeEventId, pageSize);
      if (page.length === 0) {
        throw new Error(`Cassandra workflow ${task.workflowId} History ended before event ${beforeEventId - 1}`);
      }
      for (const eventData of page) {
        const eventType = historyEventType(eventData);
        if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED ||
          eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED ||
          eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
          eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
          eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) return eventData;
      }
      const oldestEventId = historyEventId(page[page.length - 1]!);
      if (!Number.isSafeInteger(oldestEventId) || oldestEventId < 1 || oldestEventId >= beforeEventId) {
        throw new Error(`Cassandra workflow ${task.workflowId} returned an invalid reverse History page`);
      }
      beforeEventId = oldestEventId;
      pageSize = Math.min(pageSize * 2, 512);
    }
    return undefined;
  }

  taskStartTransactionContext(): AsyncTaskStartTransactionContext {
    const activityStateReads = new Map<string, Promise<Awaited<ReturnType<
      CassandraPrimaryTaskLifecycleHost['getActivityExecutionState']>>>>();
    const workflowReadKey = (key: WorkflowKey): string => JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    const getActivityExecutionState: AsyncTaskStartTransactionContext['getActivityExecutionState'] =
      (key, scheduledEventId) => {
        const readKey = `${workflowReadKey(key)}:${scheduledEventId}`;
        let state = activityStateReads.get(readKey);
        if (!state) {
          state = this.host.getActivityExecutionState(key, scheduledEventId);
          activityStateReads.set(readKey, state);
        }
        return state;
      };
    return {
      listHistory: key => this.host.listHistory(key),
      listHistoryPage: (key, afterEventId, pageSize) => this.host.listHistoryPage(key, afterEventId, pageSize),
      getWorkflowHistoryReadVersion: key => this.host.getWorkflowHistoryReadVersion(key),
      getNamespaceById: namespaceId => this.host.getNamespaceById(namespaceId),
      getWorkerDeployment: (namespaceId, name) => this.host.getWorkerDeployment(namespaceId, name),
      listWorkerDeployments: (namespaceId, pageSize, offset) =>
        this.host.listWorkerDeployments(namespaceId, pageSize, offset),
      listWorkerDeploymentsPage: (namespaceId, pageSize, cursor) =>
        this.host.listWorkerDeploymentsPage(namespaceId, pageSize, cursor),
      countWorkerDeployments: namespaceId => this.host.countWorkerDeployments(namespaceId),
      listWorkerDeploymentVersions: (namespaceId, deploymentName) =>
        this.host.listWorkerDeploymentVersions(namespaceId, deploymentName),
      listWorkerDeploymentPollers: (namespaceId, deploymentName, buildId) =>
        this.host.listWorkerDeploymentPollers(namespaceId, deploymentName, buildId),
      getTaskQueueConfig: (namespaceId, taskQueue, taskQueueType) =>
        this.host.getTaskQueueConfig(namespaceId, taskQueue, taskQueueType),
      getActivityExecutionOptions: key => this.host.getActivityExecutionOptions(key),
      getActivityExecutionState,
      getScheduledActivityOptions: (key, scheduledEventId) => this.host.getScheduledActivityOptions(key, scheduledEventId),
      getActivityPause: (key, scheduledEventId) => this.host.getActivityPause(key, scheduledEventId),
      getWorkflowQuery: queryId => this.host.getWorkflowQuery(queryId),
      expireWorkflowQuery: queryId => this.host.expireWorkflowQuery(queryId),
      setActivityPause: pause => this.host.setActivityPause(pause),
      countWorkflowRules: namespaceId => this.host.countWorkflowRules(namespaceId),
      hasWorkflowRuleApplication: (namespaceId, ruleId, key, scheduledEventId) =>
        this.host.hasWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId),
      getWorkerBuildIdCompatibility: (namespaceId, taskQueue) =>
        this.host.getWorkerBuildIdCompatibility(namespaceId, taskQueue),
      getWorkerVersioningRules: (namespaceId, taskQueue) => this.host.getWorkerVersioningRules(namespaceId, taskQueue),
      hasWorkerBuildIdPoller: (namespaceId, taskQueue, buildId) =>
        this.host.hasWorkerBuildIdPoller(namespaceId, taskQueue, buildId),
      listCustomSearchAttributes: namespaceId => this.host.listCustomSearchAttributes(namespaceId),
      listWorkerBuildIdPollers: (namespaceId, taskQueue, buildId) =>
        this.host.listWorkerBuildIdPollers(namespaceId, taskQueue, buildId),
      listWorkflowRules: (namespaceId, pageSize, offset) => this.host.listWorkflowRules(namespaceId, pageSize, offset),
      recordWorkflowRuleApplication: (namespaceId, ruleId, key, scheduledEventId) =>
        this.host.recordWorkflowRuleApplication(namespaceId, ruleId, key, scheduledEventId),
      countWorkflows: (namespaceId, filter) => this.host.countWorkflows(namespaceId, filter),
    };
  }
}
