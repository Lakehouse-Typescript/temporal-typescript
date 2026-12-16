/**
 * Persistence of workflow queries waiting for a worker, and the query outbox that hands them to
 * Matching.
 *
 * Invariants: enqueue, expire and requeue run under withWorkflowWriteLock and require ownership of
 * the query's shard (requiredOwnedShardRangeId); the outbox batch walks owned shards round-robin
 * (workflowQueryOutboxShardCursor) and requires each shard's range ID before reading it.
 */
import type { CassandraStatement } from './cassandra.js';
import { cassandraHistoryTaskDeletionStatements } from './cassandra-history-tasks.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import type { CassandraStoredWorkflowQuery, CassandraWorkflowQueryOutboxResult } from './cassandra-workflow-queries.js';
import type { WorkflowQueryCompletion, WorkflowQueryEnqueueResult, WorkflowQueryTaskCreation } from './store.js';
import type { WorkflowKey, MatchingTaskSnapshot } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { completedMatchingTaskSnapshot } from './cassandra-primary-history-helpers.js';
import type { WorkflowQueryTaskPolicySummary } from '../history/events.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';
import {
  shouldCreateStandaloneWorkflowQueryTask,
  shouldCreateStandaloneWorkflowQueryTaskFromSummary,
  WorkflowQueryTaskHistoryScanner,
} from './workflow-query-task-policy.js';

// Rotate through empty shards without blocking transfer delivery.
const maxWorkflowQueryOutboxShardsPerPass = 32;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryWorkflowQueriesHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'namespaces' | 'taskIds' | 'historyTasks' | 'workflowQueries' | 'matchingOutbox' | 'matchingTaskStartReader'
  | 'shardCoordinator' | 'connection' | 'historyShardCount' | 'appendWorkflowHistory' | 'getWorkflow'
  | 'listHistory' | 'listHistoryPageReverse' | 'withWorkflowWriteLock' | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryWorkflowQueries {
  private workflowQueryOutboxShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryWorkflowQueriesHost) {}

  async enqueueWorkflowQuery(
    key: WorkflowKey,
    taskQueue: string,
    queryId: string,
    queryData: Uint8Array,
    expiresAt: number,
    createQueryTask: WorkflowQueryTaskCreation = true,
    historySummary?: WorkflowQueryTaskPolicySummary,
    allowTerminated = false,
  ): Promise<WorkflowQueryEnqueueResult> {
    if (!taskQueue || !queryId || !(queryData instanceof Uint8Array) ||
      !Number.isSafeInteger(expiresAt) || expiresAt < 0) {
      throw new TypeError('Cassandra Workflow Query request fields are invalid');
    }
    if (createQueryTask === true && !this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots) {
      throw new Error('Cassandra Workflow Query enqueue requires a Matching task snapshot reader');
    }
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    return this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const workflow = await this.host.getWorkflow(key);
      if (!workflow) {
        throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      }
      if (workflow.status === 'terminated' && !allowTerminated) return 'workflow-terminated';
      const currentHistory = workflow.historyVersionHistories?.histories[
        workflow.historyVersionHistories.currentVersionHistoryIndex
      ];
      const lastEventId = currentHistory?.items.at(-1)?.eventId;
      const currentHistoryReadVersion = currentHistory && workflow.currentHistoryBranchToken && lastEventId !== undefined
        ? `${Buffer.from(workflow.currentHistoryBranchToken).toString('hex')}:${lastEventId}`
        : undefined;
      const cachedSummaryIsCurrent = createQueryTask === 'when-needed' && workflow.status === 'running' &&
        historySummary !== undefined && historySummary.throughEventId === workflow.nextEventId - 1 &&
        currentHistoryReadVersion !== undefined && historySummary.historyReadVersion === currentHistoryReadVersion;
      let createStandaloneTask: boolean;
      if (createQueryTask !== 'when-needed' || workflow.status !== 'running') {
        createStandaloneTask = shouldCreateStandaloneWorkflowQueryTask(createQueryTask, workflow.status, []);
      } else if (cachedSummaryIsCurrent) {
        createStandaloneTask = shouldCreateStandaloneWorkflowQueryTaskFromSummary(
          createQueryTask, workflow.status, historySummary,
        );
      } else {
        const scanner = new WorkflowQueryTaskHistoryScanner(workflow.nextEventId - 1);
        while (!scanner.complete) {
          const page = await this.host.listHistoryPageReverse(key, scanner.beforeEventId, scanner.pageSize);
          scanner.acceptPage(page);
        }
        if (scanner.decision !== undefined) {
          createStandaloneTask = scanner.decision;
        } else {
          createStandaloneTask = shouldCreateStandaloneWorkflowQueryTask(
            createQueryTask, workflow.status, await this.host.listHistory(key),
          );
        }
      }
      if (createStandaloneTask && !this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots) {
        throw new Error('Cassandra Workflow Query enqueue requires a Matching task snapshot reader');
      }
      let record = await this.host.workflowQueries.get(queryId);
      if (record && (record.namespaceId !== key.namespaceId || record.workflowId !== key.workflowId ||
        record.runId !== key.runId || record.taskQueue !== taskQueue ||
        Buffer.compare(Buffer.from(record.queryData), Buffer.from(queryData)) !== 0)) {
        throw new Error(`Cassandra Workflow Query ${queryId} already exists with different request data`);
      }
      if (!record) {
        const outboxTaskId = await this.host.taskIds.allocate(shardId, rangeId);
        record = await this.host.workflowQueries.create({
          key,
          historyShardId: shardId,
          taskQueue,
          queryId,
          queryData,
          expiresAt,
          createdAt: Date.now(),
          outboxTaskId,
        });
      }
      if (record.state !== 'pending') return 'enqueued';
      if (!await this.host.workflowQueries.ensurePendingState(record, rangeId)) return 'enqueued';
      record = await this.host.workflowQueries.get(queryId);
      if (!record || record.state !== 'pending') return 'enqueued';

      if (!createStandaloneTask) return 'enqueued';

      const [historyTasks, matchingSnapshots] = await Promise.all([
        this.host.historyTasks.getTasksForWorkflow(shardId, key),
        this.host.matchingTaskStartReader!.listWorkflowTaskSnapshots!.call(this.host.matchingTaskStartReader, key),
      ]);
      const taskAlreadyQueued = historyTasks.some(task => task.lookup?.queryId === queryId) ||
        matchingSnapshots.some(snapshot => snapshot.kind === 'workflow-query' && snapshot.queryId === queryId &&
          (snapshot.state === 'queued' || snapshot.state === 'leased'));
      if (taskAlreadyQueued) return 'enqueued';

      const appended = await this.host.appendWorkflowHistory(key, [], [{
        ...key,
        kind: 'workflow-query',
        taskQueue,
        scheduledEventId: 0,
        queryId,
      }], undefined, undefined, [], [], undefined, {
        additionalStatements: [this.host.workflowQueries.pendingStateGuardStatement(record)],
      });
      if (appended !== 'appended') throw new Error('Cassandra Workflow Query enqueue unexpectedly requested a retry');
      return 'enqueued';
    });
  }

  async listPendingWorkflowQueries(key: WorkflowKey): Promise<CassandraStoredWorkflowQuery[]> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const now = Date.now();
    const queries = await this.host.workflowQueries.list(key, shardId);
    for (const query of queries) {
      if (query.state === 'pending' && query.expiresAt <= now) await this.expireWorkflowQuery(query.queryId);
    }
    return queries.filter(query => query.state === 'pending' && query.expiresAt > now);
  }

  async countPendingWorkflowQueries(key: WorkflowKey): Promise<number> {
    return (await this.listPendingWorkflowQueries(key)).length;
  }

  async getWorkflowQuery(queryId: string): Promise<CassandraStoredWorkflowQuery | undefined> {
    return this.host.workflowQueries.get(queryId);
  }

  async expireWorkflowQuery(queryId: string): Promise<void> {
    const initial = await this.host.workflowQueries.get(queryId);
    if (!initial || initial.state !== 'pending') return;
    const key = { namespaceId: initial.namespaceId, workflowId: initial.workflowId, runId: initial.runId };
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      let query = await this.host.workflowQueries.get(queryId);
      if (!query || query.state !== 'pending') return;
      const rangeId = await this.host.requiredOwnedShardRangeId(query.historyShardId);
      if (!await this.host.workflowQueries.ensurePendingState(query, rangeId)) return;
      query = await this.host.workflowQueries.get(queryId);
      if (!query || query.state !== 'pending') return;
      const [historyTasks, matchingSnapshots] = await Promise.all([
        this.host.historyTasks.getTasksForWorkflow(query.historyShardId, key),
        this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots
          ? this.host.matchingTaskStartReader.listWorkflowTaskSnapshots.call(this.host.matchingTaskStartReader, key)
          : Promise.resolve([]),
      ]);
      const snapshotsToComplete = matchingSnapshots
        .filter(snapshot => snapshot.kind === 'workflow-query' && snapshot.queryId === queryId &&
          (snapshot.state === 'queued' || snapshot.state === 'leased'))
        .map(completedMatchingTaskSnapshot);
      const matchingTaskStatements = this.host.matchingOutbox.statements(query.historyShardId, snapshotsToComplete);
      const queryTasks = historyTasks.filter(task => task.lookup?.queryId === queryId);
      const statements = [
        ...cassandraHistoryTaskDeletionStatements(queryTasks),
        ...matchingTaskStatements,
        ...this.host.workflowQueries.terminalStatements(query, 'expired'),
      ];
      const applied = await commitCassandraHistoryShardBatch(
        this.host.connection,
        query.historyShardId,
        rangeId,
        statements,
      );
      if (!applied && (await this.host.workflowQueries.get(queryId))?.state === 'pending') {
        throw new Error(`Cassandra Workflow Query ${queryId} expiration failed its conditional write`);
      }
    });
  }

  async requeueWorkflowQuery(taskToken: string): Promise<boolean> {
    if (!taskToken) return false;
    const reader = this.host.matchingTaskStartReader?.getLeasedTaskSnapshotForStartByToken;
    if (!reader) throw new Error('Cassandra Workflow Query requeue requires a Matching task-token reader');
    const initial = await reader.call(this.host.matchingTaskStartReader, taskToken, Date.now(), true);
    if (!initial || initial.task.kind !== 'workflow-query' || !initial.task.queryId ||
      initial.task.taskToken !== taskToken) return false;
    const key = { namespaceId: initial.task.namespaceId, workflowId: initial.task.workflowId, runId: initial.task.runId };
    return this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const leased = await reader.call(this.host.matchingTaskStartReader, taskToken, Date.now(), true);
      if (!leased || leased.task.kind !== 'workflow-query' || !leased.task.queryId ||
        leased.task.taskToken !== taskToken || !leased.snapshot.temporalTaskId ||
        leased.task.namespaceId !== key.namespaceId || leased.task.workflowId !== key.workflowId ||
        leased.task.runId !== key.runId || leased.snapshot.namespaceId !== key.namespaceId ||
        leased.snapshot.workflowId !== key.workflowId || leased.snapshot.runId !== key.runId) return false;
      const query = await this.host.workflowQueries.get(leased.task.queryId);
      if (!query || query.state !== 'pending' || query.expiresAt <= Date.now() ||
        query.namespaceId !== leased.task.namespaceId || query.workflowId !== leased.task.workflowId ||
        query.runId !== leased.task.runId ||
        query.historyShardId !== leased.snapshot.historyShardId) return false;
      const rangeId = await this.host.requiredOwnedShardRangeId(query.historyShardId);
      if (!await this.host.workflowQueries.ensurePendingState(query, rangeId)) return false;
      const currentQuery = await this.host.workflowQueries.get(query.queryId);
      if (!currentQuery || currentQuery.state !== 'pending' || currentQuery.expiresAt <= Date.now() ||
        currentQuery.namespaceId !== leased.task.namespaceId ||
        currentQuery.workflowId !== leased.task.workflowId || currentQuery.runId !== leased.task.runId ||
        await this.host.matchingOutbox.hasCompletedSnapshot(query.historyShardId, leased.snapshot.temporalTaskId) ||
        await this.host.matchingOutbox.hasNewerSnapshot(
          query.historyShardId, leased.snapshot.temporalTaskId, leased.snapshot.revision,
        )) {
        return false;
      }
      if (!Number.isSafeInteger(leased.snapshot.revision) || leased.snapshot.revision >= Number.MAX_SAFE_INTEGER) {
        throw new RangeError(`Cassandra Workflow Query task ${leased.snapshot.id} revision cannot advance`);
      }
      const { taskToken: _taskToken, leaseOwner: _leaseOwner, leaseUntil: _leaseUntil,
        startedEventId: _startedEventId, ...queued } = leased.snapshot;
      const snapshot: MatchingTaskSnapshot = {
        ...queued,
        state: 'queued',
        revision: leased.snapshot.revision + 1,
        availableAt: Date.now(),
      };
      return commitCassandraHistoryShardBatch(
        this.host.connection,
        query.historyShardId,
        rangeId,
        [
          this.host.workflowQueries.pendingStateGuardStatement(query),
          ...this.host.matchingOutbox.statements(query.historyShardId, [snapshot]),
        ],
      );
    });
  }

  async processWorkflowQueryOutboxBatch(now: number, limit = 50): Promise<CassandraWorkflowQueryOutboxResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra Workflow Query outbox processing time and limit are invalid');
    }
    const result: CassandraWorkflowQueryOutboxResult = { processed: 0, failures: 0, scanned: 0 };
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return result;
    const firstShard = this.workflowQueryOutboxShardCursor % ownedShards.length;
    const shardScanLimit = Math.min(maxWorkflowQueryOutboxShardsPerPass, ownedShards.length);
    for (let offset = 0; offset < shardScanLimit && result.scanned < limit; offset += 1) {
      const shardIndex = (firstShard + offset) % ownedShards.length;
      const shardId = ownedShards[shardIndex]!;
      this.workflowQueryOutboxShardCursor = (shardIndex + 1) % ownedShards.length;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const batch = await this.host.workflowQueries.processShard(shardId, rangeId, limit - result.scanned);
      result.processed += batch.processed;
      result.failures += batch.failures;
      result.scanned += batch.scanned;
    }
    return result;
  }

  async workflowQueryCompletionStatements(
    key: WorkflowKey,
    completions: readonly WorkflowQueryCompletion[],
  ): Promise<CassandraStatement[]> {
    const statements: CassandraStatement[] = [];
    for (const completion of completions) {
      const query = await this.host.workflowQueries.get(completion.queryId);
      if (!query || query.state !== 'pending' || query.expiresAt <= Date.now()) continue;
      if (query.namespaceId !== key.namespaceId || query.workflowId !== key.workflowId || query.runId !== key.runId) {
        throw new TypeError(`Workflow Query ${completion.queryId} belongs to another workflow execution`);
      }
      const rangeId = await this.host.requiredOwnedShardRangeId(query.historyShardId);
      if (!await this.host.workflowQueries.ensurePendingState(query, rangeId)) continue;
      const current = await this.host.workflowQueries.get(completion.queryId);
      if (!current || current.state !== 'pending' || current.expiresAt <= Date.now()) continue;
      statements.push(...this.host.workflowQueries.terminalStatements(current, 'completed', completion.resultData));
    }
    return statements;
  }
}
