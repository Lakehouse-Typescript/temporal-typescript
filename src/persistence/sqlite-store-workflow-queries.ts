/**
 * Persistence of workflow queries waiting for a worker: enqueue, list, count, read, expire,
 * requeue. Mutations run in a transaction; enqueueing first checks assertNamespaceCanProgress.
 */
import type { WorkflowKey } from '../domain.js';
import type { WorkflowQueryTaskPolicySummary } from '../history/events.js';
import type { WorkflowQueryEnqueueResult, WorkflowQueryRecord, WorkflowQueryTaskCreation } from './store.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';
import {
  shouldCreateStandaloneWorkflowQueryTask,
  shouldCreateStandaloneWorkflowQueryTaskFromSummary,
  WorkflowQueryTaskHistoryScanner,
} from './workflow-query-task-policy.js';

export interface WorkflowQueryRow {
  query_id: string;
  query_data: Buffer;
  result_data: Buffer | null;
  state: WorkflowQueryRecord['state'];
  expires_at: number;
}

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteWorkflowQueryStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'statement' | 'assertNamespaceCanProgress' | 'insertTask' | 'getWorkflow' | 'listHistoryPageReverse' | 'statements' | 'eventStore'
>;

export class SQLiteWorkflowQueryStore {
  constructor(private readonly host: SQLiteWorkflowQueryStoreHost) {}

  enqueueWorkflowQuery(
    key: WorkflowKey,
    taskQueue: string,
    queryId: string,
    queryData: Uint8Array,
    expiresAt: number,
    createQueryTask: WorkflowQueryTaskCreation = true,
    historySummary?: WorkflowQueryTaskPolicySummary,
    allowTerminated = false,
  ): WorkflowQueryEnqueueResult {
    this.host.assertNamespaceCanProgress(key.namespaceId);
    return this.host.db.transaction((): WorkflowQueryEnqueueResult => {
      const workflow = this.host.getWorkflow(key);
      if (!workflow) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
      if (workflow.status === 'terminated' && !allowTerminated) return 'workflow-terminated';
      let createStandaloneTask = createQueryTask === true;
      if (createQueryTask === 'when-needed') {
        if (workflow.status !== 'running') {
          createStandaloneTask = true;
        } else {
          const cachedSummaryIsCurrent = historySummary !== undefined &&
            historySummary.throughEventId === workflow.nextEventId - 1 &&
            historySummary.historyReadVersion !== undefined &&
            historySummary.historyReadVersion === this.host.eventStore.getWorkflowHistoryReadVersion(key);
          if (cachedSummaryIsCurrent) {
            createStandaloneTask = shouldCreateStandaloneWorkflowQueryTaskFromSummary(
              createQueryTask, workflow.status, historySummary,
            );
          } else {
            const scanner = new WorkflowQueryTaskHistoryScanner(workflow.nextEventId - 1);
            while (!scanner.complete) {
              scanner.acceptPage(this.host.listHistoryPageReverse(key, scanner.beforeEventId, scanner.pageSize));
            }
            if (scanner.decision !== undefined) {
              createStandaloneTask = scanner.decision;
            } else {
              const history = (this.host.statements.eventsForWorkflow.all(key.namespaceId, key.workflowId, key.runId) as
                Array<{ event_data: Buffer }>).map(row => new Uint8Array(row.event_data));
              createStandaloneTask = shouldCreateStandaloneWorkflowQueryTask(createQueryTask, workflow.status, history);
            }
          }
        }
      }
      const existing = allowTerminated ? this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id, query_data, state
        FROM workflow_queries WHERE query_id = ?`).get(queryId) as {
          namespace_id: string; workflow_id: string; run_id: string; query_data: Buffer; state: string;
        } | undefined : undefined;
      if (existing && (existing.namespace_id !== key.namespaceId || existing.workflow_id !== key.workflowId ||
        existing.run_id !== key.runId || !existing.query_data.equals(Buffer.from(queryData)))) {
        throw new Error(`Workflow Query ${queryId} already exists with different request data`);
      }
      if (existing && existing.state !== 'pending') return 'enqueued';
      if (!existing) {
        this.host.db.prepare(`
          INSERT INTO workflow_queries(query_id, namespace_id, workflow_id, run_id, query_data, expires_at, created_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)
        `).run(queryId, key.namespaceId, key.workflowId, key.runId, Buffer.from(queryData), expiresAt, Date.now());
      }
      const queued = existing && createStandaloneTask && this.host.db.prepare(`SELECT 1 FROM tasks
        WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND task_kind = 'workflow-query' AND state IN ('queued', 'leased') LIMIT 1`)
        .get(queryId, key.namespaceId, key.workflowId, key.runId);
      if (createStandaloneTask && !queued) {
        this.host.insertTask({ ...key, kind: 'workflow-query', taskQueue, scheduledEventId: 0, queryId });
      }
      return 'enqueued';
    }).immediate();
  }

  listPendingWorkflowQueries(key: WorkflowKey): WorkflowQueryRecord[] {
    const now = Date.now();
    this.host.statement(`
      UPDATE workflow_queries SET state = 'expired'
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending' AND expires_at <= ?
    `).run(key.namespaceId, key.workflowId, key.runId, now);
    const rows = this.host.statement(`
      SELECT query_id, query_data, result_data, state, expires_at FROM workflow_queries
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending' AND expires_at > ?
      ORDER BY created_at ASC
    `).all(key.namespaceId, key.workflowId, key.runId, now) as WorkflowQueryRow[];
    return rows.map(row => ({
      queryId: row.query_id,
      queryData: new Uint8Array(row.query_data),
      ...(row.result_data ? { resultData: new Uint8Array(row.result_data) } : {}),
      state: row.state,
      expiresAt: row.expires_at,
    }));
  }

  countPendingWorkflowQueries(key: WorkflowKey): number {
    const now = Date.now();
    this.host.db.prepare(`UPDATE workflow_queries SET state = 'expired'
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending' AND expires_at <= ?`)
      .run(key.namespaceId, key.workflowId, key.runId, now);
    const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM workflow_queries
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending' AND expires_at > ?`)
      .get(key.namespaceId, key.workflowId, key.runId, now) as { count: number };
    return row.count;
  }

  getWorkflowQuery(queryId: string): WorkflowQueryRecord | undefined {
    const row = this.host.db.prepare(`
      SELECT query_id, query_data, result_data, state, expires_at FROM workflow_queries WHERE query_id = ?
    `).get(queryId) as WorkflowQueryRow | undefined;
    return row ? {
      queryId: row.query_id,
      queryData: new Uint8Array(row.query_data),
      ...(row.result_data ? { resultData: new Uint8Array(row.result_data) } : {}),
      state: row.state,
      expiresAt: row.expires_at,
    } : undefined;
  }

  expireWorkflowQuery(queryId: string): void {
    this.host.db.transaction(() => {
      const query = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id
        FROM workflow_queries WHERE query_id = ?`).get(queryId) as
          { namespace_id: string; workflow_id: string; run_id: string } | undefined;
      if (!query) return;
      this.host.db.prepare(`
        UPDATE workflow_queries SET state = 'expired'
        WHERE query_id = ? AND state = 'pending'
      `).run(queryId);
      this.host.db.prepare(`
        UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE query_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND task_kind = 'workflow-query' AND state IN ('queued', 'leased')
      `).run(queryId, query.namespace_id, query.workflow_id, query.run_id);
    })();
  }

  requeueWorkflowQuery(taskToken: string): boolean {
    const now = Date.now();
    const result = this.host.db.prepare(`
      UPDATE tasks
      SET state = 'queued', task_token = NULL, lease_owner = NULL, lease_until = NULL,
          started_event_id = NULL, available_at = ?
      WHERE task_token = ? AND task_kind = 'workflow-query' AND state = 'leased'
        AND EXISTS (SELECT 1 FROM workflow_queries AS query
          WHERE query.query_id = tasks.query_id AND query.namespace_id = tasks.namespace_id
            AND query.workflow_id = tasks.workflow_id AND query.run_id = tasks.run_id
            AND query.state = 'pending' AND query.expires_at > ?)
    `).run(now, taskToken, now);
    return result.changes > 0;
  }
}
