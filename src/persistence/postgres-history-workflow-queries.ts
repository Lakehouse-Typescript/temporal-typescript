/**
 * Persistence of workflow queries waiting for a worker: enqueue, list, count, read, expire,
 * requeue.
 *
 * Invariants: mutations run in withOwnedWorkflowTransaction for the queried workflow after
 * assertNamespaceCanProgress; requeueing locks the leased query task FOR UPDATE before changing it.
 */
import type { MatchingTaskKind, WorkflowKey, WorkflowStatus } from '../domain.js';
import type { PoolClient } from 'pg';
import { postgresWorkflowHistoryReadVersion } from './relational-history-read-version.js';
import type { WorkflowQueryTaskPolicySummary } from '../history/events.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import type { WorkflowQueryEnqueueResult, WorkflowQueryRecord, WorkflowQueryTaskCreation } from './store.js';
import { priorityValues, type TaskRow, matchingKinds } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';
import {
  shouldCreateStandaloneWorkflowQueryTask,
  shouldCreateStandaloneWorkflowQueryTaskFromSummary,
  WorkflowQueryTaskHistoryScanner,
} from './workflow-query-task-policy.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresWorkflowQueryStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'pool' | 'cassandraHistoryStore' | 'insertTasks' | 'writeMatchingTaskSnapshot' | 'assertNamespaceCanProgress'
  | 'withOwnedWorkflowTransaction' | 'withOwnedWorkflowKeysTransaction' | 'assertStarted'
>;

export class PostgresWorkflowQueryStore {
  constructor(private readonly host: PostgresWorkflowQueryStoreHost) {}

  private async expirePendingWorkflowQueries(client: PoolClient, key: WorkflowKey, now: number): Promise<void> {
    const expired = await client.query<{ query_id: string }>(`UPDATE workflow_queries SET state = 'expired'
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state = 'pending' AND expires_at <= $4
      RETURNING query_id`, [key.namespaceId, key.workflowId, key.runId, now]);
    if (!expired.rows.length) return;
    const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND task_kind = 'workflow-query' AND query_id = ANY($4::text[])
        AND state IN ('queued', 'leased') RETURNING *`,
    [key.namespaceId, key.workflowId, key.runId, expired.rows.map(row => row.query_id)]);
    for (const row of completed.rows) {
      if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
        await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
      }
    }
  }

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
    this.host.assertStarted();
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const workflow = await client.query<{
        status: WorkflowStatus;
        next_event_id: string | number;
        priority_key: number;
        fairness_key: string;
        fairness_weight: number;
      }>(`SELECT status, next_event_id, priority_key, fairness_key, fairness_weight FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (!workflow.rows[0]) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (workflow.rows[0].status === 'terminated' && !allowTerminated) return 'workflow-terminated';
      let createStandaloneTask = createQueryTask !== false;
      if (createQueryTask === 'when-needed' && workflow.rows[0].status === 'running') {
        const nextEventId = Number(workflow.rows[0].next_event_id);
        const expectedHistoryReadVersion = this.host.cassandraHistoryStore
          ? `${Buffer.from(this.host.cassandraHistoryStore.runBranchToken(key.runId)).toString('hex')}:${nextEventId - 1}`
          : historySummary?.historyReadVersion !== undefined && historySummary.throughEventId === nextEventId - 1
            ? await postgresWorkflowHistoryReadVersion(client, key) : undefined;
        const historyVersionIsCurrent = historySummary?.historyReadVersion !== undefined &&
          historySummary.historyReadVersion === expectedHistoryReadVersion;
        const cachedSummaryIsCurrent = historySummary !== undefined && Number.isSafeInteger(nextEventId) &&
          historySummary.throughEventId === nextEventId - 1 && historyVersionIsCurrent;
        if (cachedSummaryIsCurrent) {
          createStandaloneTask = shouldCreateStandaloneWorkflowQueryTaskFromSummary(
            createQueryTask, workflow.rows[0].status, historySummary,
          );
        } else {
          const scanner = new WorkflowQueryTaskHistoryScanner(nextEventId - 1);
          while (!scanner.complete) {
            const page = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
              WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id < $4
              ORDER BY event_id DESC LIMIT $5`,
            [key.namespaceId, key.workflowId, key.runId, scanner.beforeEventId, scanner.pageSize]);
            scanner.acceptPage(page.rows.map(row => new Uint8Array(row.event_data)));
          }
          if (scanner.decision !== undefined) {
            createStandaloneTask = scanner.decision;
          } else {
            const history = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
              WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
            [key.namespaceId, key.workflowId, key.runId]);
            createStandaloneTask = shouldCreateStandaloneWorkflowQueryTask(
              createQueryTask,
              workflow.rows[0].status,
              history.rows.map(row => new Uint8Array(row.event_data)),
            );
          }
        }
      }
      const existing = allowTerminated ? await client.query<{
        namespace_id: string; workflow_id: string; run_id: string; query_data: Buffer; state: string;
      }>(`SELECT namespace_id, workflow_id, run_id, query_data, state FROM workflow_queries WHERE query_id = $1 FOR UPDATE`, [queryId]) : undefined;
      const query = existing?.rows[0];
      if (query && (query.namespace_id !== key.namespaceId || query.workflow_id !== key.workflowId ||
        query.run_id !== key.runId || !query.query_data.equals(Buffer.from(queryData)))) {
        throw new Error(`Workflow Query ${queryId} already exists with different request data`);
      }
      if (query && query.state !== 'pending') return 'enqueued';
      if (!query) {
        await client.query(`INSERT INTO workflow_queries(
            query_id, namespace_id, workflow_id, run_id, query_data, expires_at, created_at
          ) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        [queryId, key.namespaceId, key.workflowId, key.runId, Buffer.from(queryData), expiresAt, Date.now()]);
      }
      const queued = query && createStandaloneTask && await client.query(`SELECT 1 FROM tasks
        WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
          AND task_kind = 'workflow-query' AND state IN ('queued', 'leased') LIMIT 1`,
      [queryId, key.namespaceId, key.workflowId, key.runId]);
      if (createStandaloneTask && (!queued || !queued.rows.length)) {
        await this.host.insertTasks(client, [{ ...key, kind: 'workflow-query', taskQueue, scheduledEventId: 0, queryId }],
          priorityValues(workflow.rows[0]));
      }
      return 'enqueued';
    });
  }

  async listPendingWorkflowQueries(key: WorkflowKey): Promise<WorkflowQueryRecord[]> {
    this.host.assertStarted();
    const now = Date.now();
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.expirePendingWorkflowQueries(client, key, now);
      const result = await client.query<{
        query_id: string; query_data: Buffer; result_data: Buffer | null;
        state: WorkflowQueryRecord['state']; expires_at: string | number;
      }>(`SELECT query_id, query_data, result_data, state, expires_at FROM workflow_queries
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state = 'pending' AND expires_at > $4
        ORDER BY created_at ASC`, [key.namespaceId, key.workflowId, key.runId, now]);
      return result.rows.map(row => ({
        queryId: row.query_id,
        queryData: new Uint8Array(row.query_data),
        ...(row.result_data ? { resultData: new Uint8Array(row.result_data) } : {}),
        state: row.state,
        expiresAt: Number(row.expires_at),
      }));
    });
  }

  async countPendingWorkflowQueries(key: WorkflowKey): Promise<number> {
    this.host.assertStarted();
    const now = Date.now();
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.expirePendingWorkflowQueries(client, key, now);
      const result = await client.query<{ count: string }>(`SELECT COUNT(*)::text AS count FROM workflow_queries
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state = 'pending' AND expires_at > $4`,
      [key.namespaceId, key.workflowId, key.runId, now]);
      return Number(result.rows[0]?.count ?? 0);
    });
  }

  async getWorkflowQuery(queryId: string): Promise<WorkflowQueryRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      query_id: string; query_data: Buffer; result_data: Buffer | null;
      state: WorkflowQueryRecord['state']; expires_at: string | number;
    }>('SELECT query_id, query_data, result_data, state, expires_at FROM workflow_queries WHERE query_id = $1', [queryId]);
    const row = result.rows[0];
    return row ? {
      queryId: row.query_id,
      queryData: new Uint8Array(row.query_data),
      ...(row.result_data ? { resultData: new Uint8Array(row.result_data) } : {}),
      state: row.state,
      expiresAt: Number(row.expires_at),
    } : undefined;
  }

  async expireWorkflowQuery(queryId: string): Promise<void> {
    this.host.assertStarted();
    const candidates = await this.host.pool.query<{
      namespace_id: string; workflow_id: string; run_id: string;
    }>(`SELECT namespace_id, workflow_id, run_id FROM workflow_queries WHERE query_id = $1`, [queryId]);
    const keys = candidates.rows.map(row => ({
      namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
    }));
    if (keys.length === 0) return;
    await this.host.withOwnedWorkflowKeysTransaction(keys, async client => {
      for (const key of keys) await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const key = keys[0]!;
      await client.query(`UPDATE workflow_queries SET state = 'expired'
        WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND state = 'pending'`,
      [queryId, key.namespaceId, key.workflowId, key.runId]);
      const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE query_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4
          AND task_kind = 'workflow-query' AND state IN ('queued', 'leased') AND EXISTS (
          SELECT 1 FROM workflow_queries AS query WHERE query.query_id = tasks.query_id
            AND query.namespace_id = tasks.namespace_id AND query.workflow_id = tasks.workflow_id
            AND query.run_id = tasks.run_id AND query.state = 'expired'
        ) RETURNING *`, [queryId, key.namespaceId, key.workflowId, key.runId]);
      for (const row of completed.rows) {
        if (matchingKinds.has(row.task_kind as MatchingTaskKind)) {
          await this.host.writeMatchingTaskSnapshot(client, row, 'completed');
        }
      }
    });
  }

  async requeueWorkflowQuery(taskToken: string): Promise<boolean> {
    this.host.assertStarted();
    const candidate = await this.host.pool.query<{
      namespace_id: string; workflow_id: string; run_id: string; history_shard_id: string | number;
      query_id: string | null;
    }>(`SELECT namespace_id, workflow_id, run_id, history_shard_id, query_id FROM tasks
      WHERE task_token = $1 AND task_kind = 'workflow-query' AND state = 'leased'`, [taskToken]);
    const row = candidate.rows[0];
    if (!row) return false;
    const key = { namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id };
    if (Number(row.history_shard_id) !== workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount)) {
      throw new Error(`Workflow query task is stored on the wrong History shard`);
    }
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      const candidateTask = await client.query<TaskRow>(`SELECT * FROM tasks
        WHERE task_token = $1 AND task_kind = 'workflow-query' AND state = 'leased'`, [taskToken]);
      const candidate = candidateTask.rows[0];
      if (!candidate) return false;
      await this.host.assertNamespaceCanProgress(client, candidate.namespace_id);
      if (!candidate.query_id) return false;
      const queryResult = await client.query<{
        namespace_id: string; workflow_id: string; run_id: string; state: string; expires_at: string | number;
      }>(`SELECT namespace_id, workflow_id, run_id, state, expires_at
        FROM workflow_queries WHERE query_id = $1 FOR UPDATE`, [candidate.query_id]);
      const query = queryResult.rows[0];
      if (!query || query.namespace_id !== candidate.namespace_id || query.workflow_id !== candidate.workflow_id ||
        query.run_id !== candidate.run_id || query.state !== 'pending' || Number(query.expires_at) <= Date.now()) return false;
      const selected = await client.query<TaskRow>(`SELECT * FROM tasks
        WHERE task_token = $1 AND task_kind = 'workflow-query' AND state = 'leased' FOR UPDATE`, [taskToken]);
      const task = selected.rows[0];
      if (!task || task.namespace_id !== candidate.namespace_id ||
        task.workflow_id !== candidate.workflow_id || task.run_id !== candidate.run_id ||
        task.query_id !== candidate.query_id) return false;
      const now = Date.now();
      const updated = await client.query<TaskRow>(`UPDATE tasks SET state = 'queued', task_token = NULL,
          lease_owner = NULL, lease_until = NULL, started_event_id = NULL, available_at = $1
        WHERE id = $2 AND task_kind = 'workflow-query' AND state = 'leased' AND EXISTS (
          SELECT 1 FROM workflow_queries AS query
          WHERE query.query_id = tasks.query_id AND query.namespace_id = tasks.namespace_id
            AND query.workflow_id = tasks.workflow_id AND query.run_id = tasks.run_id
            AND query.state = 'pending' AND query.expires_at > $3
        ) RETURNING *`, [now, task.id, now]);
      const row = updated.rows[0];
      if (!row) return false;
      await this.host.writeMatchingTaskSnapshot(client, row);
      return true;
    });
  }
}
