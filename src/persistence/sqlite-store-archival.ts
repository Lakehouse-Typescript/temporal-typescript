/**
 * Archived workflows (closed runs moved out of workflow_executions when they are deleted): moving a
 * workflow into the archive tables, and reading, listing and counting archived workflows.
 * archiveWorkflowInsideTransaction runs inside the caller's transaction.
 */
import type {
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowSortValue,
} from '../domain.js';
import { workflowCursorAfterSql, workflowSortValue } from './workflow-visibility.js';
import { type WorkflowRow, workflowRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface ArchivedWorkflowRow extends WorkflowRow {
  archived_at: number;
}

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteArchivedWorkflowStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'statement' | 'workflowFilterSql' | 'workflowOrderSql'
>;

export class SQLiteArchivedWorkflowStore {
  constructor(private readonly host: SQLiteArchivedWorkflowStoreHost) {}

  getArchivedWorkflow(key: WorkflowKey, includeHistory = true): import('./store.js').ArchivedWorkflowExecutionRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM archived_workflow_executions
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId) as ArchivedWorkflowRow | undefined;
    if (!row) return undefined;
    if (!includeHistory) return { workflow: workflowRecord(row), history: [], archivedAt: row.archived_at };
    return { workflow: workflowRecord(row), history: this.archivedWorkflowHistory(key), archivedAt: row.archived_at };
  }

  private archivedWorkflowHistory(key: WorkflowKey): Uint8Array[] {
    const events = this.host.statement(`SELECT event_data FROM archived_workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
    return events.map(event => new Uint8Array(event.event_data));
  }

  /**
   * Archived listings return many executions, and several callers (admin describe, force delete,
   * the paged listing's cursor bookkeeping) never look at their events. The history is therefore
   * read on first access of `history` and then kept, instead of once per listed row up front.
   */
  private lazyArchivedWorkflowRecord(row: ArchivedWorkflowRow): import('./store.js').ArchivedWorkflowExecutionRecord {
    const key = { namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id };
    const record: import('./store.js').ArchivedWorkflowExecutionRecord = {
      workflow: workflowRecord(row),
      history: [],
      archivedAt: row.archived_at,
    };
    let history: Uint8Array[] | undefined;
    Object.defineProperty(record, 'history', {
      enumerable: true,
      configurable: true,
      get: () => history ??= this.archivedWorkflowHistory(key),
      set: (value: Uint8Array[]) => { history = value; },
    });
    return record;
  }

  listArchivedWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): import('./store.js').ArchivedWorkflowExecutionRecord[] {
    const { where, values } = this.host.workflowFilterSql(namespaceId, filter, true);
    const ordering = this.host.workflowOrderSql(filter, 'archived_workflow_search_attribute_values', 'executions');
    const rows = this.host.db.prepare(`SELECT * FROM archived_workflow_executions AS executions WHERE ${where}
      ORDER BY ${ordering.sql} LIMIT ? OFFSET ?`)
      .all(...values, ...ordering.values, pageSize, offset) as ArchivedWorkflowRow[];
    return rows.map(row => this.lazyArchivedWorkflowRecord(row));
  }

  listArchivedWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<import('./store.js').ArchivedWorkflowExecutionRecord> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    const { where, values } = this.host.workflowFilterSql(namespaceId, filter, true);
    const ordering = this.host.workflowOrderSql(filter, 'archived_workflow_search_attribute_values', 'executions');
    const cursorValues: WorkflowSortValue[] = [];
    const cursorWhere = cursor
      ? workflowCursorAfterSql(ordering.expressions.map((entry, index) => ({
        ...entry,
        expression: `__visibility_cursor_${index}`,
      })), cursor, value => {
        cursorValues.push(value);
        return '?';
      }, 'IS')
      : '1 = 1';
    const selections = ordering.expressions.map((entry, index) =>
      `${entry.expression} AS __visibility_cursor_${index}`).join(', ');
    const orderSql = ordering.expressions.map((entry, index) =>
      `__visibility_cursor_${index} ${entry.direction} NULLS ${entry.nulls}`).join(', ');
    const rows = this.host.db.prepare(`WITH matched AS (
      SELECT * FROM archived_workflow_executions AS executions WHERE ${where}
    ) SELECT executions.*, ${selections} FROM matched AS executions
      WHERE ${cursorWhere} ORDER BY ${orderSql} LIMIT ?`)
      .all(...values, ...ordering.values, ...cursorValues, pageSize) as Array<ArchivedWorkflowRow & Record<string, unknown>>;
    return {
      records: rows.map(row => this.lazyArchivedWorkflowRecord(row)),
      cursors: rows.map(row => ({ sortValues: ordering.expressions.map((_, index) =>
        workflowSortValue(row[`__visibility_cursor_${index}`])) })),
    };
  }

  countArchivedWorkflows(namespaceId: string, filter: WorkflowFilter): number {
    const { where, values } = this.host.workflowFilterSql(namespaceId, filter, true);
    const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM archived_workflow_executions AS executions WHERE ${where}`)
      .get(...values) as { count: number };
    return row.count;
  }

  archiveWorkflowInsideTransaction(key: WorkflowKey): void {
    this.host.statement(`INSERT OR IGNORE INTO archived_workflow_executions(
        namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
        sticky_schedule_to_start_timeout_ms, priority_key, fairness_key, fairness_weight,
        request_id, status, next_event_id, start_time, start_failover_version, execution_time, close_time, archived_at, versioning_revision_number,
        versioning_transition_active, versioning_transition_target_json, history_size_bytes, state_transition_count,
        reported_problems_json, workflow_task_attempts_since_last_success
      ) SELECT namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
        sticky_schedule_to_start_timeout_ms, priority_key, fairness_key, fairness_weight,
        request_id, status, next_event_id, start_time, start_failover_version, execution_time, close_time, COALESCE(close_time, start_time),
        versioning_revision_number, versioning_transition_active, versioning_transition_target_json,
        history_size_bytes, state_transition_count, reported_problems_json, workflow_task_attempts_since_last_success
      FROM workflow_executions WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND status NOT IN ('running', 'paused')`)
      .run(key.namespaceId, key.workflowId, key.runId);
    this.host.statement(`INSERT OR IGNORE INTO archived_workflow_events(namespace_id, workflow_id, run_id, event_id, event_data)
      SELECT events.namespace_id, events.workflow_id, events.run_id, events.event_id, events.event_data
      FROM workflow_events AS events JOIN archived_workflow_executions AS archived
        ON archived.namespace_id = events.namespace_id AND archived.workflow_id = events.workflow_id
        AND archived.run_id = events.run_id
      WHERE events.namespace_id = ? AND events.workflow_id = ? AND events.run_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId);
    this.host.statement(`INSERT OR IGNORE INTO archived_workflow_history_batches(
        namespace_id, workflow_id, run_id, first_event_id, last_event_id
      ) SELECT batches.namespace_id, batches.workflow_id, batches.run_id,
        batches.first_event_id, batches.last_event_id
      FROM workflow_history_batches AS batches JOIN archived_workflow_executions AS archived
        ON archived.namespace_id = batches.namespace_id AND archived.workflow_id = batches.workflow_id
        AND archived.run_id = batches.run_id
      WHERE batches.namespace_id = ? AND batches.workflow_id = ? AND batches.run_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId);
    this.host.statement(`DELETE FROM archived_workflow_search_attribute_values
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId);
    this.host.statement(`INSERT INTO archived_workflow_search_attribute_values(
      namespace_id, workflow_id, run_id, attribute_name, attribute_type, value_index,
      value_text, text_token, number_value, bool_value
    ) SELECT values_to_copy.namespace_id, values_to_copy.workflow_id, values_to_copy.run_id,
      values_to_copy.attribute_name, values_to_copy.attribute_type, values_to_copy.value_index,
      values_to_copy.value_text, values_to_copy.text_token, values_to_copy.number_value, values_to_copy.bool_value
      FROM workflow_search_attribute_values AS values_to_copy JOIN archived_workflow_executions AS archived
        USING (namespace_id, workflow_id, run_id)
      WHERE values_to_copy.namespace_id = ? AND values_to_copy.workflow_id = ? AND values_to_copy.run_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId);
  }
}
