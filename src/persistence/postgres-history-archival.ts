/**
 * Archived workflows (closed runs moved out of workflow_executions when they are deleted): moving a
 * workflow into the archive tables, and reading, listing and counting archived workflows.
 *
 * Invariants: archiveWorkflowInsideTransaction runs on the caller's owned-shard transaction and
 * locks the workflow row FOR UPDATE before copying it; reads are plain queries on the pool.
 */
import type { PoolClient } from 'pg';
import type {
  WorkflowKey,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowSortValue,
  WorkflowFilter,
} from '../domain.js';
import { workflowCursorAfterSql, workflowSortValue } from './workflow-visibility.js';
import { type WorkflowRow, workflowRecord } from './postgres-history-rows.js';
import { postgresWorkflowFilterSql, postgresWorkflowOrderSql } from './postgres-history-visibility.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

export interface ArchivedWorkflowRow extends WorkflowRow {
  archived_at: string | number;
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresArchivedWorkflowStoreHost = Pick<PostgresHistoryStoreHost, 'pool' | 'assertStarted'>;

export class PostgresArchivedWorkflowStore {
  constructor(private readonly host: PostgresArchivedWorkflowStoreHost) {}

  async getArchivedWorkflow(key: WorkflowKey, includeHistory = true): Promise<import('./store.js').ArchivedWorkflowExecutionRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ArchivedWorkflowRow>(`SELECT * FROM archived_workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    const row = result.rows[0];
    if (!row) return undefined;
    const history = includeHistory
      ? await this.host.pool.query<{ event_data: Buffer }>(`SELECT event_data FROM archived_workflow_events
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
      [key.namespaceId, key.workflowId, key.runId])
      : { rows: [] };
    return {
      workflow: workflowRecord(row),
      history: history.rows.map(event => new Uint8Array(event.event_data)),
      archivedAt: Number(row.archived_at),
    };
  }

  /**
   * Builds archived records for a listing page, reading the events of every row with one query
   * rather than one query per row.
   */
  private async archivedWorkflowRecords(
    rows: ArchivedWorkflowRow[],
  ): Promise<import('./store.js').ArchivedWorkflowExecutionRecord[]> {
    const histories = new Map<string, Uint8Array[]>();
    const historyKey = (namespaceId: string, workflowId: string, runId: string): string =>
      JSON.stringify([namespaceId, workflowId, runId]);
    if (rows.length > 0) {
      const values: unknown[] = [];
      const keys = rows.map(row => {
        values.push(row.namespace_id, row.workflow_id, row.run_id);
        return `($${values.length - 2}, $${values.length - 1}, $${values.length})`;
      });
      const events = await this.host.pool.query<{
        namespace_id: string; workflow_id: string; run_id: string; event_data: Buffer;
      }>(`SELECT namespace_id, workflow_id, run_id, event_data FROM archived_workflow_events
        WHERE (namespace_id, workflow_id, run_id) IN (${keys.join(', ')})
        ORDER BY namespace_id, workflow_id, run_id, event_id`, values);
      for (const event of events.rows) {
        const key = historyKey(event.namespace_id, event.workflow_id, event.run_id);
        const history = histories.get(key) ?? [];
        history.push(new Uint8Array(event.event_data));
        histories.set(key, history);
      }
    }
    return rows.map(row => ({
      workflow: workflowRecord(row),
      history: histories.get(historyKey(row.namespace_id, row.workflow_id, row.run_id)) ?? [],
      archivedAt: Number(row.archived_at),
    }));
  }

  async listArchivedWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<import('./store.js').ArchivedWorkflowExecutionRecord[]> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(namespaceId, filter, true);
    const ordering = postgresWorkflowOrderSql(filter, compiled.values.length + 1, true);
    const limitParameter = compiled.values.length + ordering.values.length + 1;
    const result = await this.host.pool.query<ArchivedWorkflowRow>(`SELECT * FROM archived_workflow_executions AS executions
      WHERE ${compiled.sql} ORDER BY ${ordering.sql} LIMIT $${limitParameter} OFFSET $${limitParameter + 1}`,
    [...compiled.values, ...ordering.values, pageSize, offset]);
    const records = await this.archivedWorkflowRecords(result.rows);
    return records;
  }

  async listArchivedWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<import('./store.js').ArchivedWorkflowExecutionRecord>> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    const compiled = postgresWorkflowFilterSql(namespaceId, filter, true);
    const ordering = postgresWorkflowOrderSql(filter, compiled.values.length + 1, true);
    const cursorValues: WorkflowSortValue[] = [];
    let nextParameter = compiled.values.length + ordering.values.length + 1;
    const cursorWhere = cursor
      ? workflowCursorAfterSql(ordering.expressions.map((entry, index) => ({
        ...entry,
        expression: `__visibility_cursor_${index}`,
      })), cursor, value => {
        cursorValues.push(value);
        return `$${nextParameter++}`;
      }, 'IS NOT DISTINCT FROM')
      : 'TRUE';
    const selections = ordering.expressions.map((entry, index) =>
      `${entry.expression} AS __visibility_cursor_${index}`).join(', ');
    const orderSql = ordering.expressions.map((entry, index) =>
      `__visibility_cursor_${index} ${entry.direction} NULLS ${entry.nulls}`).join(', ');
    const result = await this.host.pool.query<ArchivedWorkflowRow & Record<string, unknown>>(`WITH matched AS (
      SELECT * FROM archived_workflow_executions AS executions WHERE ${compiled.sql}
    ),
    sorted AS (
      SELECT executions.*, ${selections} FROM matched AS executions
    ) SELECT * FROM sorted
      WHERE ${cursorWhere} ORDER BY ${orderSql} LIMIT $${nextParameter}`,
    [...compiled.values, ...ordering.values, ...cursorValues, pageSize]);
    const records = await this.archivedWorkflowRecords(result.rows);
    return {
      records,
      cursors: result.rows.map(row => ({ sortValues: ordering.expressions.map((_, index) =>
        workflowSortValue(row[`__visibility_cursor_${index}`])) })),
    };
  }

  async countArchivedWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(namespaceId, filter, true);
    const result = await this.host.pool.query<{ count: string | number }>(
      `SELECT COUNT(*) AS count FROM archived_workflow_executions AS executions WHERE ${compiled.sql}`,
      compiled.values);
    return Number(result.rows[0]?.count ?? 0);
  }

  async archiveWorkflowInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void> {
    const selected = await client.query(`SELECT 1 FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId]);
    if (selected.rowCount !== 1) return;
    await client.query(`INSERT INTO archived_workflow_executions(
        namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
        sticky_schedule_to_start_timeout_ms, priority_key, fairness_key, fairness_weight, request_id,
        status, next_event_id, start_time, execution_time, close_time, archived_at,
        start_failover_version,
        versioning_revision_number, versioning_transition_active, versioning_transition_target,
        history_size_bytes, state_transition_count, reported_problems_json,
        workflow_task_attempts_since_last_success
      ) SELECT namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
        sticky_schedule_to_start_timeout_ms, priority_key, fairness_key, fairness_weight, request_id,
        status, next_event_id, start_time, execution_time, close_time, COALESCE(close_time, start_time),
        start_failover_version,
        versioning_revision_number, versioning_transition_active, versioning_transition_target,
        history_size_bytes, state_transition_count, reported_problems_json, workflow_task_attempts_since_last_success
      FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND status NOT IN ('running', 'paused') ON CONFLICT DO NOTHING`,
    [key.namespaceId, key.workflowId, key.runId]);
    await client.query(`INSERT INTO archived_workflow_events(namespace_id, workflow_id, run_id, event_id, event_data)
      SELECT events.namespace_id, events.workflow_id, events.run_id, events.event_id, events.event_data
      FROM workflow_events AS events JOIN archived_workflow_executions AS archived
        USING (namespace_id, workflow_id, run_id)
      WHERE events.namespace_id = $1 AND events.workflow_id = $2 AND events.run_id = $3
      ON CONFLICT DO NOTHING`, [key.namespaceId, key.workflowId, key.runId]);
    await client.query(`INSERT INTO archived_workflow_history_batches(
        namespace_id, workflow_id, run_id, first_event_id, last_event_id
      ) SELECT batches.namespace_id, batches.workflow_id, batches.run_id,
        batches.first_event_id, batches.last_event_id
      FROM workflow_history_batches AS batches JOIN archived_workflow_executions AS archived
        USING (namespace_id, workflow_id, run_id)
      WHERE batches.namespace_id = $1 AND batches.workflow_id = $2 AND batches.run_id = $3
      ON CONFLICT DO NOTHING`, [key.namespaceId, key.workflowId, key.runId]);
    await client.query(`INSERT INTO archived_workflow_search_attribute_values(
        namespace_id, workflow_id, run_id, attribute_name, attribute_type, value_index,
        value_text, text_token, number_value, bool_value
      ) SELECT values_to_copy.namespace_id, values_to_copy.workflow_id, values_to_copy.run_id,
        values_to_copy.attribute_name, values_to_copy.attribute_type, values_to_copy.value_index,
        values_to_copy.value_text, values_to_copy.text_token, values_to_copy.number_value, values_to_copy.bool_value
      FROM workflow_search_attribute_values AS values_to_copy JOIN archived_workflow_executions AS archived
        USING (namespace_id, workflow_id, run_id)
      WHERE values_to_copy.namespace_id = $1 AND values_to_copy.workflow_id = $2 AND values_to_copy.run_id = $3
      ON CONFLICT DO NOTHING`, [key.namespaceId, key.workflowId, key.runId]);
  }
}
