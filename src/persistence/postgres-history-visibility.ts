/**
 * Workflow visibility: list and count queries compiled from the visibility query language, search
 * attribute indexing from history events, and the visibility projection outbox.
 *
 * Invariants:
 * - List and count are read-only queries on the pool.
 * - Writers that change a workflow rebuild its search attribute rows in their own transaction
 *   (rebuildWorkflowSearchAttributeValuesInsideTransaction), so the index commits with the change.
 * - When the projection outbox is enabled, queueWorkflowVisibilityProjectionInsideTransaction
 *   records the change in the caller's transaction; claims use FOR UPDATE SKIP LOCKED and a lease;
 *   complete and retry match the row's revision.
 */
import type { PoolClient } from 'pg';
import type {
  WorkflowKey,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowRecord,
  WorkflowSortValue,
  WorkflowStatus,
  WorkflowFilter,
} from '../domain.js';
import { decodeHistoryEvent, historyEventType } from '../history/events.js';
import {
  isWorkflowVersioningSearchAttributeEvent,
  workflowVersioningSearchAttributesFromHistory,
  workflowVersioningSearchAttributesFromStartedTask,
  workflowVersioningSearchAttributeNames,
  type WorkflowVersioningSearchAttributes,
} from '../history/workflow-versioning-search-attributes.js';
import { temporal } from '../temporal-proto.js';
import { parseDateTimeString } from '../datetime.js';
import { systemSearchAttributes } from '../search-attributes.js';
import { isVisibilityMembershipType, negateVisibilityQueryExpression, tokenizeText } from '../visibility-query.js';
import { temporalNamespaceDivisionSql } from '../chasm/archetypes.js';
import {
  workflowCursorAfterSql,
  workflowSortValue,
  workflowVisibilityDocument,
  type WorkflowSearchAttributeValueRow,
  type WorkflowSortExpression,
} from './workflow-visibility.js';
import { withPostgresTransaction } from './postgres.js';
import { postgresOrdinalText } from './postgres-string-order.js';
import type {
  WorkflowVisibilityProjectionClaimResult,
  WorkflowVisibilityProjectionOutboxItem,
} from './store.js';
import { integerColumnParameter, type WorkflowRow, workflowRecord } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';
import {
  sameVersioningSearchAttributeLimits,
  VersioningSearchAttributeFoldCache,
  type AppendedHistoryBatch,
  type StoredHistoryEvent,
  type VersioningSearchAttributeLimits,
} from './versioning-search-attribute-folds.js';

export function postgresWorkflowFilterSql(
  namespaceId: string | undefined,
  filter: WorkflowFilter,
  archived = false,
): { sql: string; values: unknown[] } {
  const values: unknown[] = [];
  const predicates: string[] = [];
  const parameter = (value: unknown): string => {
    values.push(value);
    return '$' + values.length;
  };
  const columnParameter = (value: unknown): string => integerColumnParameter(parameter(value), value);
  const alias = 'executions';
  const searchAttributeTable = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
  if (namespaceId !== undefined) predicates.push(alias + '.namespace_id = ' + parameter(namespaceId));
  if (!filter.includeInternal) {
    predicates.push(alias + `.workflow_type NOT IN ('__temporal_standalone_activity__',
      '__temporal_nexus_http__', '__temporal_standalone_nexus_operation__')`);
  }
  if (filter.status) predicates.push(alias + '.status = ' + parameter(filter.status));
  if (filter.openOnly) predicates.push(alias + `.status IN ('running', 'paused')`);
  if (filter.excludeRunning) predicates.push(alias + `.status NOT IN ('running', 'paused')`);
  if (filter.workflowId !== undefined) predicates.push(alias + '.workflow_id = ' + parameter(filter.workflowId));
  if (filter.runId !== undefined) predicates.push(alias + '.run_id = ' + parameter(filter.runId));
  if (filter.workflowType !== undefined) predicates.push(alias + '.workflow_type = ' + parameter(filter.workflowType));
  if (filter.taskQueue !== undefined) predicates.push(alias + '.task_queue = ' + parameter(filter.taskQueue));
  if (filter.startTimeAfter !== undefined) predicates.push(alias + '.start_time >= ' + columnParameter(filter.startTimeAfter));
  if (filter.startTimeBefore !== undefined) predicates.push(alias + '.start_time <= ' + columnParameter(filter.startTimeBefore));
  if (filter.closeTimeAfter !== undefined) predicates.push(alias + '.close_time >= ' + columnParameter(filter.closeTimeAfter));
  if (filter.closeTimeBefore !== undefined) predicates.push(alias + '.close_time <= ' + columnParameter(filter.closeTimeBefore));

  const directColumns: Record<string, string> = {
    WorkflowId: alias + '.workflow_id',
    RunId: alias + '.run_id',
    WorkflowType: alias + '.workflow_type',
    TaskQueue: alias + '.task_queue',
    ExecutionStatus: `CASE ${alias}.status
      WHEN 'running' THEN 'Running' WHEN 'completed' THEN 'Completed' WHEN 'failed' THEN 'Failed'
      WHEN 'canceled' THEN 'Canceled' WHEN 'terminated' THEN 'Terminated'
      WHEN 'continued-as-new' THEN 'ContinuedAsNew' WHEN 'timed-out' THEN 'TimedOut'
      WHEN 'paused' THEN 'Paused' ELSE NULL END`,
    StartTime: alias + '.start_time',
    CloseTime: alias + '.close_time',
    ExecutionTime: alias + '.execution_time',
    TemporalNamespaceDivision: temporalNamespaceDivisionSql(alias + '.workflow_type'),
    ExecutionDuration: `CASE WHEN ${alias}.close_time IS NOT NULL
      THEN (${alias}.close_time - ${alias}.execution_time) * 1000000 ELSE NULL END`,
    HistoryLength: `CASE WHEN ${alias}.status NOT IN ('running', 'paused')
      THEN ${alias}.next_event_id - 1 ELSE NULL END`,
    HistorySizeBytes: alias + '.history_size_bytes',
    StateTransitionCount: `CASE WHEN ${alias}.status NOT IN ('running', 'paused')
      THEN ${alias}.state_transition_count ELSE NULL END`,
  };
  const compileExpression = (expression: NonNullable<WorkflowFilter['visibilityQuery']>): string => {
    if (expression.kind === 'and' || expression.kind === 'or') {
      return '(' + compileExpression(expression.left) + ' ' + expression.kind.toUpperCase() + ' ' +
        compileExpression(expression.right) + ')';
    }
    if (expression.kind === 'not') return compileExpression(negateVisibilityQueryExpression(expression.expression));
    if (expression.kind !== 'predicate') throw new Error('Visibility query expression is invalid');
    const column = directColumns[expression.attributeName];
    const operator = expression.operator;
    if (column) {
      if (operator === 'IS NULL' || operator === 'IS NOT NULL') return column + ' ' + operator;
      const indexedValueType = temporal.api.enums.v1.IndexedValueType;
      const isKeyword = expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD ||
        expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
      const comparisonColumn = isKeyword && (operator === 'BETWEEN' ||
        operator === '<' || operator === '<=' || operator === '>' || operator === '>=')
        ? postgresOrdinalText(column) : column;
      if (operator === 'BETWEEN') {
        return comparisonColumn + ' BETWEEN ' + columnParameter(expression.values[0]) + ' AND ' + columnParameter(expression.values[1]);
      }
      if (operator === 'IN' || operator === 'NOT IN') {
        if (expression.values.length === 0) return operator === 'IN' ? 'FALSE' : 'TRUE';
        return comparisonColumn + ' ' + operator + ' (' + expression.values.map(columnParameter).join(', ') + ')';
      }
      if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
        const prefix = String(expression.values[0] ?? '');
        const matches = 'left((' + comparisonColumn + ')::text, char_length(' + parameter(prefix) + ')) = ' + parameter(prefix);
        return operator === 'STARTS_WITH' ? matches : '(' + column + ' IS NOT NULL AND NOT (' + matches + '))';
      }
      const comparison = comparisonColumn + ' ' + operator + ' ' + columnParameter(expression.values[0]);
      return operator === '!=' ? '(' + column + ' IS NOT NULL AND ' + comparison + ')' : comparison;
    }
    const base = 'attribute_values.namespace_id = ' + alias + '.namespace_id AND ' +
      'attribute_values.workflow_id = ' + alias + '.workflow_id AND ' +
      'attribute_values.run_id = ' + alias + '.run_id AND ' +
      'attribute_values.attribute_name = ' + parameter(expression.attributeName) + ' AND ' +
      'attribute_values.attribute_type = ' + parameter(expression.attributeType);
    const exists = (condition = '') => `EXISTS (SELECT 1 FROM ${searchAttributeTable} AS attribute_values ` +
      'WHERE ' + base + (condition ? ' AND ' + condition : '') + ')';
    if (operator === 'IS NULL') return 'NOT ' + exists();
    if (operator === 'IS NOT NULL') return exists();
    const valueType = temporal.api.enums.v1.IndexedValueType;
    if (expression.attributeType === valueType.INDEXED_VALUE_TYPE_TEXT) {
      const tokens = expression.values.flatMap(value => tokenizeText(String(value)));
      if (tokens.length === 0) return operator === '!=' ? 'TRUE' : 'FALSE';
      const matches = exists('attribute_values.text_token IN (' + tokens.map(parameter).join(', ') + ')');
      return operator === '!=' ? 'NOT (' + matches + ')' : matches;
    }
    const valueColumn = expression.attributeType === valueType.INDEXED_VALUE_TYPE_BOOL
      ? 'attribute_values.bool_value'
      : expression.attributeType === valueType.INDEXED_VALUE_TYPE_INT ||
        expression.attributeType === valueType.INDEXED_VALUE_TYPE_DOUBLE ||
        expression.attributeType === valueType.INDEXED_VALUE_TYPE_DATETIME
        ? 'attribute_values.number_value' : 'attribute_values.value_text';
    const isKeyword = expression.attributeType === valueType.INDEXED_VALUE_TYPE_KEYWORD ||
      expression.attributeType === valueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
    const comparisonColumn = isKeyword && (operator === 'BETWEEN' ||
      operator === '<' || operator === '<=' || operator === '>' || operator === '>=')
      ? postgresOrdinalText(valueColumn) : valueColumn;
    const queryValues = expression.values;
    if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
      const prefix = String(queryValues[0] ?? '');
      const condition = 'left((' + comparisonColumn + ')::text, char_length(' + parameter(prefix) + ')) = ' + parameter(prefix);
      return exists(operator === 'STARTS_WITH' ? condition : 'NOT (' + condition + ')');
    }
    let condition: string;
    if (operator === 'BETWEEN') {
      condition = comparisonColumn + ' BETWEEN ' + parameter(queryValues[0]) + ' AND ' + parameter(queryValues[1]);
    } else if (operator === 'IN' || operator === 'NOT IN') {
      if (queryValues.length === 0) return operator === 'IN' ? 'FALSE' : 'TRUE';
      condition = comparisonColumn + ' IN (' + queryValues.map(parameter).join(', ') + ')';
    } else {
      condition = comparisonColumn + ' ' + (operator === '!=' ? '=' : operator) + ' ' + parameter(queryValues[0]);
    }
    const matches = exists(condition);
    return operator === '!=' || operator === 'NOT IN'
      ? isVisibilityMembershipType(expression.attributeType) ? 'NOT (' + matches + ')' : exists('NOT (' + condition + ')')
      : matches;
  };
  if (filter.visibilityQuery) predicates.push(compileExpression(filter.visibilityQuery));
  if (predicates.length === 0) predicates.push('TRUE');
  return { sql: predicates.join(' AND '), values };
}

export function postgresWorkflowOrderSql(
  filter: WorkflowFilter,
  firstParameterNumber: number,
  archived = false,
  includeNamespaceTieBreaker = false,
): { sql: string; values: unknown[]; expressions: WorkflowSortExpression[] } {
  const alias = 'executions';
  if (!filter.orderBy?.length) {
    const expressions: WorkflowSortExpression[] = filter.visibilityQuerySpecified
      ? [
        { expression: `${alias}.close_time`, direction: 'DESC', nulls: 'FIRST' },
        { expression: `${alias}.start_time`, direction: 'DESC', nulls: 'FIRST' },
        { expression: postgresOrdinalText(`${alias}.run_id`), direction: 'ASC', nulls: 'LAST' },
        ...(includeNamespaceTieBreaker
          ? [{ expression: postgresOrdinalText(`${alias}.namespace_id`), direction: 'ASC' as const, nulls: 'LAST' as const }]
          : []),
        { expression: postgresOrdinalText(`${alias}.workflow_id`), direction: 'ASC', nulls: 'LAST' },
      ]
      : [
        { expression: `${alias}.start_time`, direction: 'DESC', nulls: 'FIRST' },
        { expression: postgresOrdinalText(`${alias}.workflow_id`), direction: 'ASC', nulls: 'LAST' },
        ...(includeNamespaceTieBreaker
          ? [{ expression: postgresOrdinalText(`${alias}.namespace_id`), direction: 'ASC' as const, nulls: 'LAST' as const }]
          : []),
        { expression: postgresOrdinalText(`${alias}.run_id`), direction: 'ASC', nulls: 'LAST' },
      ];
    return {
      sql: expressions.map(entry => `${entry.expression} ${entry.direction} NULLS ${entry.nulls}`).join(', '),
      values: [],
      expressions,
    };
  }
  const directColumns: Record<string, string> = {
    WorkflowId: alias + '.workflow_id',
    RunId: alias + '.run_id',
    WorkflowType: alias + '.workflow_type',
    TaskQueue: alias + '.task_queue',
    ExecutionStatus: `CASE ${alias}.status
      WHEN 'running' THEN 'Running' WHEN 'completed' THEN 'Completed' WHEN 'failed' THEN 'Failed'
      WHEN 'canceled' THEN 'Canceled' WHEN 'terminated' THEN 'Terminated'
      WHEN 'continued-as-new' THEN 'ContinuedAsNew' WHEN 'timed-out' THEN 'TimedOut'
      WHEN 'paused' THEN 'Paused' ELSE NULL END`,
    StartTime: alias + '.start_time',
    CloseTime: alias + '.close_time',
    ExecutionTime: alias + '.execution_time',
    TemporalNamespaceDivision: temporalNamespaceDivisionSql(alias + '.workflow_type'),
    ExecutionDuration: `CASE WHEN ${alias}.close_time IS NOT NULL
      THEN (${alias}.close_time - ${alias}.execution_time) * 1000000 ELSE NULL END`,
    HistoryLength: `CASE WHEN ${alias}.status NOT IN ('running', 'paused')
      THEN ${alias}.next_event_id - 1 ELSE NULL END`,
    HistorySizeBytes: alias + '.history_size_bytes',
    StateTransitionCount: `CASE WHEN ${alias}.status NOT IN ('running', 'paused')
      THEN ${alias}.state_transition_count ELSE NULL END`,
  };
  const values: unknown[] = [];
  const searchAttributeTable = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
  const parameter = (value: unknown): string => {
    values.push(value);
    return '$' + (firstParameterNumber + values.length - 1);
  };
  const expressions: WorkflowSortExpression[] = filter.orderBy.map(order => {
    const direction = order.direction === 'ASC' ? 'ASC' : 'DESC';
    const column = directColumns[order.attributeName];
    if (column) return {
      expression: order.attributeType === temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD
        ? postgresOrdinalText(column) : column,
      direction,
      nulls: direction === 'ASC' ? 'LAST' : 'FIRST',
    };
    const valueType = temporal.api.enums.v1.IndexedValueType;
    const valueColumn = order.attributeType === valueType.INDEXED_VALUE_TYPE_BOOL
      ? 'bool_value'
      : order.attributeType === valueType.INDEXED_VALUE_TYPE_INT ||
        order.attributeType === valueType.INDEXED_VALUE_TYPE_DOUBLE ||
        order.attributeType === valueType.INDEXED_VALUE_TYPE_DATETIME
        ? 'number_value' : 'value_text';
    const scalar = `(SELECT sort_value.${valueColumn} FROM ${searchAttributeTable} AS sort_value
      WHERE sort_value.namespace_id = ${alias}.namespace_id
        AND sort_value.workflow_id = ${alias}.workflow_id
        AND sort_value.run_id = ${alias}.run_id
        AND sort_value.attribute_name = ${parameter(order.attributeName)}
        AND sort_value.attribute_type = ${parameter(order.attributeType)}
      ORDER BY sort_value.value_index ASC LIMIT 1)`;
    return {
      expression: order.attributeType === temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD
        ? postgresOrdinalText(scalar) : scalar,
      direction,
      nulls: direction === 'ASC' ? 'LAST' : 'FIRST',
    };
  });
  expressions.push({ expression: postgresOrdinalText(`${alias}.run_id`), direction: 'ASC', nulls: 'LAST' });
  if (includeNamespaceTieBreaker) {
    expressions.push({ expression: postgresOrdinalText(`${alias}.namespace_id`), direction: 'ASC', nulls: 'LAST' });
  }
  expressions.push({ expression: postgresOrdinalText(`${alias}.workflow_id`), direction: 'ASC', nulls: 'LAST' });
  return {
    sql: expressions.map(entry => `${entry.expression} ${entry.direction} NULLS ${entry.nulls}`).join(', '),
    values,
    expressions,
  };
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresWorkflowVisibilityStoreHost = Pick<PostgresHistoryStoreHost,
  'workflowVisibilityOutboxEnabled' | 'workflowVisibilityOutboxTarget' | 'clusterSearchAttributesEnabled'
  | 'searchAttributeValueSizeLimitProvider' | 'autoResetPointsLimitProvider' | 'pool'
  | 'clusterSearchAttributesInsideTransaction' | 'assertStarted'
>;

export class PostgresWorkflowVisibilityStore {
  /** Per-run versioning search attribute folds, so appends fold only their own events; see the module. */
  readonly versioningFolds = new VersioningSearchAttributeFoldCache();

  constructor(private readonly host: PostgresWorkflowVisibilityStoreHost) {}

  async listWorkflows(namespaceId: string, filter: WorkflowFilter, pageSize: number, offset: number): Promise<WorkflowRecord[]> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(namespaceId, filter);
    const ordering = postgresWorkflowOrderSql(filter, compiled.values.length + 1);
    const limitParameter = compiled.values.length + ordering.values.length + 1;
    const result = await this.host.pool.query<WorkflowRow>(`SELECT * FROM workflow_executions AS executions
      WHERE ${compiled.sql} ORDER BY ${ordering.sql} LIMIT $${limitParameter} OFFSET $${limitParameter + 1}`,
    [...compiled.values, ...ordering.values, pageSize, offset]);
    return result.rows.map(workflowRecord);
  }

  async listWorkflowsAcrossNamespaces(filter: WorkflowFilter, pageSize: number, offset: number): Promise<WorkflowRecord[]> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(undefined, filter);
    const ordering = postgresWorkflowOrderSql(filter, compiled.values.length + 1, false, true);
    const limitParameter = compiled.values.length + ordering.values.length + 1;
    const result = await this.host.pool.query<WorkflowRow>(`SELECT * FROM workflow_executions AS executions
      WHERE ${compiled.sql} ORDER BY ${ordering.sql} LIMIT $${limitParameter} OFFSET $${limitParameter + 1}`,
    [...compiled.values, ...ordering.values, pageSize, offset]);
    return result.rows.map(workflowRecord);
  }

  async listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    return this.listWorkflowsCursorPage(namespaceId, filter, pageSize, cursor);
  }

  async listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    return this.listWorkflowsCursorPage(undefined, filter, pageSize, cursor);
  }

  private async listWorkflowsCursorPage(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    const compiled = postgresWorkflowFilterSql(namespaceId, filter);
    const ordering = postgresWorkflowOrderSql(filter, compiled.values.length + 1, false, namespaceId === undefined);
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
    const limitParameter = nextParameter;
    const result = await this.host.pool.query<WorkflowRow & Record<string, unknown>>(`WITH matched AS (
      SELECT * FROM workflow_executions AS executions WHERE ${compiled.sql}
    ),
    sorted AS (
      SELECT executions.*, ${selections} FROM matched AS executions
    ) SELECT * FROM sorted
      WHERE ${cursorWhere} ORDER BY ${orderSql} LIMIT $${limitParameter}`,
    [...compiled.values, ...ordering.values, ...cursorValues, pageSize]);
    return {
      records: result.rows.map(workflowRecord),
      cursors: result.rows.map(row => ({ sortValues: ordering.expressions.map((_, index) =>
        workflowSortValue(row[`__visibility_cursor_${index}`])) })),
    };
  }

  async countWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(namespaceId, filter);
    const result = await this.host.pool.query<{ count: string | number }>(
      `SELECT COUNT(*) AS count FROM workflow_executions AS executions WHERE ${compiled.sql}`, compiled.values);
    return Number(result.rows[0]?.count ?? 0);
  }

  async countWorkflowsAcrossNamespaces(filter: WorkflowFilter): Promise<number> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(undefined, filter);
    const result = await this.host.pool.query<{ count: string | number }>(
      `SELECT COUNT(*) AS count FROM workflow_executions AS executions WHERE ${compiled.sql}`, compiled.values);
    return Number(result.rows[0]?.count ?? 0);
  }

  async countWorkflowsByStatus(
    namespaceId: string,
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(namespaceId, filter);
    const result = await this.host.pool.query<{ status: WorkflowStatus; count: string | number }>(`
      SELECT executions.status, COUNT(*) AS count FROM workflow_executions AS executions
      WHERE ${compiled.sql} GROUP BY executions.status`, compiled.values);
    return result.rows.map(row => ({ status: row.status, count: Number(row.count) }));
  }

  async countWorkflowsAcrossNamespacesByStatus(
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(undefined, filter);
    const result = await this.host.pool.query<{ status: WorkflowStatus; count: string | number }>(`
      SELECT executions.status, COUNT(*) AS count FROM workflow_executions AS executions
      WHERE ${compiled.sql} GROUP BY executions.status`, compiled.values);
    return result.rows.map(row => ({ status: row.status, count: Number(row.count) }));
  }

  async countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    this.host.assertStarted();
    const compiled = postgresWorkflowFilterSql(namespaceId, filter);
    if (attributeName === 'TemporalNamespaceDivision') {
      const expression = postgresOrdinalText(temporalNamespaceDivisionSql('executions.workflow_type'));
      const result = await this.host.pool.query<{ value: string | null; count: string | number }>(`
        SELECT ${expression} AS value, COUNT(*) AS count FROM workflow_executions AS executions
        WHERE ${compiled.sql} GROUP BY ${expression}`, compiled.values);
      return result.rows.map(row => ({ value: row.value ?? '', count: Number(row.count) }));
    }

    const attributeNameParameter = compiled.values.length + 1;
    const attributeTypeParameter = compiled.values.length + 2;
    const keywordType = temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    const result = await this.host.pool.query<{ value: string | null; count: string | number }>(`
      SELECT grouped_values.value_text COLLATE "C" AS value, COUNT(*) AS count
      FROM (
        SELECT DISTINCT executions.namespace_id, executions.workflow_id, executions.run_id,
          group_values.value_text COLLATE "C" AS value_text
        FROM workflow_executions AS executions
        JOIN workflow_search_attribute_values AS group_values
          ON group_values.namespace_id = executions.namespace_id
          AND group_values.workflow_id = executions.workflow_id
          AND group_values.run_id = executions.run_id
        WHERE ${compiled.sql}
          AND group_values.attribute_name = $${attributeNameParameter}
          AND group_values.attribute_type = $${attributeTypeParameter}
      ) AS grouped_values
      GROUP BY grouped_values.value_text COLLATE "C"`, [...compiled.values, attributeName, keywordType]);
    return result.rows.flatMap(row => row.value === null ? [] : [{ value: row.value, count: Number(row.count) }]);
  }

  async initializeWorkflowVisibilityProjectionOutbox(): Promise<void> {
    await withPostgresTransaction(this.host.pool, async client => {
      const marker = await client.query(`INSERT INTO workflow_visibility_projection_state(state_key)
        VALUES ($1) ON CONFLICT(state_key) DO NOTHING`,
      [`workflow-visibility-backfill-v1:${this.host.workflowVisibilityOutboxTarget}`]);
      if (marker.rowCount !== 1) return;
      await client.query(`INSERT INTO workflow_visibility_projection_outbox(
          namespace_id, workflow_id, run_id, revision, available_at
        ) SELECT namespace_id, workflow_id, run_id, 1, $1 FROM workflow_executions
        ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
          revision = workflow_visibility_projection_outbox.revision + 1,
          available_at = EXCLUDED.available_at,
          lease_until = NULL,
          attempts = 0,
          sent_revision = 0,
          last_error = NULL`, [Date.now()]);
    });
  }

  async queueWorkflowVisibilityProjectionInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
  ): Promise<void> {
    if (!this.host.workflowVisibilityOutboxEnabled) return;
    await client.query(`INSERT INTO workflow_visibility_projection_outbox(
        namespace_id, workflow_id, run_id, revision, available_at
      ) VALUES ($1, $2, $3, 1, $4)
      ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
        revision = workflow_visibility_projection_outbox.revision + 1,
        available_at = EXCLUDED.available_at, lease_until = NULL, attempts = 0, last_error = NULL`,
    [key.namespaceId, key.workflowId, key.runId, Date.now()]);
  }

  async claimWorkflowVisibilityProjectionOutboxWithDiagnostics(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkflowVisibilityProjectionClaimResult> {
    this.host.assertStarted();
    if (!this.host.workflowVisibilityOutboxEnabled) return { items: [], failures: 0 };
    return withPostgresTransaction(this.host.pool, async client => {
      const rows = await client.query<{
        namespace_id: string;
        workflow_id: string;
        run_id: string;
        revision: string | number;
        attempts: number;
      }>(`SELECT namespace_id, workflow_id, run_id, revision, attempts
        FROM workflow_visibility_projection_outbox
        WHERE sent_revision < revision AND available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)
        ORDER BY available_at, namespace_id, workflow_id, run_id LIMIT $2 FOR UPDATE SKIP LOCKED`,
      [now, Math.max(1, Math.min(500, limit))]);
      const items: WorkflowVisibilityProjectionOutboxItem[] = [];
      const leaseUntil = now + leaseMs;
      for (const row of rows.rows) {
        const revision = Number(row.revision);
        const claim = await client.query(`UPDATE workflow_visibility_projection_outbox SET lease_until = $1
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND revision = $5
            AND sent_revision < revision AND (lease_until IS NULL OR lease_until <= $6)`,
        [leaseUntil, row.namespace_id, row.workflow_id, row.run_id, revision, now]);
        if (claim.rowCount !== 1) continue;
        items.push({
          namespaceId: row.namespace_id,
          workflowId: row.workflow_id,
          runId: row.run_id,
          revision,
          attempts: Number(row.attempts),
          leaseUntil,
        });
      }
      return { items, failures: 0 };
    });
  }

  async claimWorkflowVisibilityProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkflowVisibilityProjectionClaimResult['items']> {
    return (await this.claimWorkflowVisibilityProjectionOutboxWithDiagnostics(now, leaseMs, limit)).items;
  }

  async completeWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    this.host.assertStarted();
    if (!this.host.workflowVisibilityOutboxEnabled) return false;
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{ revision: string | number; sent_revision: string | number }>(
        `UPDATE workflow_visibility_projection_outbox
          SET sent_revision = GREATEST(sent_revision, $1), lease_until = NULL, last_error = NULL
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND revision >= $1 AND lease_until = $5
            AND sent_revision < revision
          RETURNING revision, sent_revision`,
        [revision, key.namespaceId, key.workflowId, key.runId, leaseUntil],
      );
      const completed = result.rows[0];
      if (!completed) return false;
      const completedRevision = Number(completed.revision);
      if (Number(completed.sent_revision) >= completedRevision) {
        await client.query(`DELETE FROM workflow_visibility_projection_outbox
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND revision = $4
            AND sent_revision >= revision`,
        [key.namespaceId, key.workflowId, key.runId, completedRevision]);
      }
      return true;
    });
  }

  async retryWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    this.host.assertStarted();
    if (!this.host.workflowVisibilityOutboxEnabled) return false;
    const result = await this.host.pool.query(`UPDATE workflow_visibility_projection_outbox
      SET attempts = attempts + 1, available_at = $1, lease_until = NULL, last_error = $2
      WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND revision = $6 AND lease_until = $7
        AND sent_revision < revision`,
    [availableAt, error.slice(0, 2000), key.namespaceId, key.workflowId, key.runId, revision, leaseUntil]);
    return result.rowCount === 1;
  }

  async getWorkflowVisibilitySnapshot(key: WorkflowKey): Promise<import('./workflow-visibility.js').WorkflowVisibilityDocument | undefined> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const workflowResult = await client.query<WorkflowRow>(`SELECT * FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
      const workflow = workflowResult.rows[0];
      if (!workflow) return undefined;
      const attributes = await client.query<WorkflowSearchAttributeValueRow>(`SELECT attribute_name, attribute_type,
          value_index, value_text, text_token, number_value, bool_value
        FROM workflow_search_attribute_values WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        ORDER BY attribute_name, value_index`, [key.namespaceId, key.workflowId, key.runId]);
      return workflowVisibilityDocument(workflowRecord(workflow), attributes.rows);
    });
  }

  async rebuildWorkflowSearchAttributeValuesInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    archived: boolean,
  ): Promise<void> {
    const indexTable = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
    const historyTable = archived ? 'archived_workflow_events' : 'workflow_events';
    await client.query(`DELETE FROM ${indexTable} WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
    const events = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM ${historyTable}
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
    [key.namespaceId, key.workflowId, key.runId]);
    for (const event of events.rows) await this.indexSearchAttributeEvent(client, key, event.event_data, archived);
  }

  /**
   * Indexes one event's search attributes. `batch`, when the caller has just appended the event as part of it (after
   * writing every event of the batch), lets the versioning attributes be computed from the run's cached fold.
   */
  async indexSearchAttributeEvent(
    client: PoolClient,
    key: WorkflowKey,
    eventData: Uint8Array,
    archived = false,
    batch?: AppendedHistoryBatch,
  ): Promise<void> {
    const event = decodeHistoryEvent(eventData);
    const eventTypes = temporal.api.enums.v1.EventType;
    const isStart = event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED;
    const isUpsert = event.eventType === eventTypes.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES;
    if (isStart || isUpsert) {
      const started = event.workflowExecutionStartedEventAttributes;
      const attributes = isStart ? started : event.upsertWorkflowSearchAttributesEventAttributes;
      const indexedFields = attributes?.searchAttributes?.indexedFields as Record<string, unknown> | undefined;
      const customResult = await client.query<{ attribute_name: string; indexed_value_type: number }>(
        `SELECT attribute_name, indexed_value_type FROM custom_search_attributes WHERE namespace_id = $1`,
      [key.namespaceId]);
      const namespaceCustomTypes = Object.fromEntries(customResult.rows.map(row =>
        [row.attribute_name, Number(row.indexed_value_type)]));
      const customTypes = this.host.clusterSearchAttributesEnabled
        ? { ...(await this.host.clusterSearchAttributesInsideTransaction(client, 'share')).attributes, ...namespaceCustomTypes }
        : namespaceCustomTypes;
      for (const [name, payload] of Object.entries(indexedFields ?? {})) {
        if ((workflowVersioningSearchAttributeNames as readonly string[]).includes(name)) continue;
        const type = systemSearchAttributes[name] ?? customTypes[name];
        if (type === undefined) continue;
        const decoded = this.decodeVisibilityPayload(payload);
        if (!decoded.ok) continue;
        await this.replaceSearchAttribute(client, key, name, type, decoded.value, archived);
      }
      if (isStart) {
        const parent = started?.parentWorkflowExecution as Record<string, unknown> | undefined;
        const root = started?.rootWorkflowExecution as Record<string, unknown> | undefined;
        for (const [name, value] of [
          ['ParentWorkflowId', parent?.workflowId],
          ['ParentRunId', parent?.runId],
          ['RootWorkflowId', root?.workflowId ?? key.workflowId],
          ['RootRunId', root?.runId ?? key.runId],
        ] as Array<[string, unknown]>) {
          if (typeof value === 'string' && value) {
            const type = systemSearchAttributes[name];
            if (type !== undefined) await this.replaceSearchAttribute(client, key, name, type, value, archived);
          }
        }
      }
    }

    if (isWorkflowVersioningSearchAttributeEvent(eventData)) {
      await this.indexWorkflowVersioningSearchAttributes(client, key, eventData, archived, archived ? undefined : batch);
    }
  }

  private async indexWorkflowVersioningSearchAttributes(
    client: PoolClient,
    key: WorkflowKey,
    eventData: Uint8Array,
    archived: boolean,
    batch: AppendedHistoryBatch | undefined,
  ): Promise<void> {
    const table = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
    const historyTable = archived ? 'archived_workflow_events' : 'workflow_events';
    const eventType = historyEventType(eventData);
    const eventTypes = temporal.api.enums.v1.EventType;
    const namespace = await client.query<{ name: string }>('SELECT name FROM namespaces WHERE id = $1', [key.namespaceId]);
    const namespaceName = namespace.rows[0]?.name ?? key.namespaceId;
    const maximumSearchAttributeValueSizeBytes = this.host.searchAttributeValueSizeLimitProvider(namespaceName);
    const maximumAutoResetPoints = this.host.autoResetPointsLimitProvider(namespaceName);
    let attributes: ReturnType<typeof workflowVersioningSearchAttributesFromHistory>;
    if (eventType === eventTypes.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      const previous = await client.query<{ attribute_name: string; value_text: string | null }>(`SELECT attribute_name, value_text FROM ${table}
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
          AND attribute_name IN ('BuildIds', 'TemporalWorkerDeploymentVersion',
            'TemporalWorkflowVersioningBehavior') ORDER BY attribute_name, value_index`,
      [key.namespaceId, key.workflowId, key.runId]);
      const previousBuildIds = previous.rows.flatMap(row =>
        row.attribute_name === 'BuildIds' && row.value_text ? [row.value_text] : []);
      const previousCurrent = Object.fromEntries(previous.rows.flatMap(row =>
        row.attribute_name === 'TemporalWorkerDeploymentVersion' ||
          row.attribute_name === 'TemporalWorkflowVersioningBehavior'
          ? [[row.attribute_name, row.value_text]] : []));
      attributes = workflowVersioningSearchAttributesFromStartedTask(
        eventData,
        previousBuildIds,
        previousCurrent,
        maximumSearchAttributeValueSizeBytes,
      );
      if (Object.hasOwn(attributes, 'BuildIds')) {
        await this.replaceSearchAttribute(
          client, key, 'BuildIds', systemSearchAttributes.BuildIds!, attributes.BuildIds ?? null, archived,
        );
      }
      return;
    }
    if (eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED ||
      eventType === eventTypes.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
      eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED ||
      eventType === eventTypes.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES) {
      if (batch) {
        attributes = await this.versioningAttributesForAppendedBatch(client, key, {
          maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
        }, batch);
      } else {
        const events = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM ${historyTable}
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
        [key.namespaceId, key.workflowId, key.runId]);
        attributes = workflowVersioningSearchAttributesFromHistory(
          events.rows.map(row => row.event_data), maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
        );
      }
    } else {
      attributes = workflowVersioningSearchAttributesFromHistory(
        [eventData], maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
      );
    }
    for (const name of workflowVersioningSearchAttributeNames) {
      const type = systemSearchAttributes[name];
      if (type === undefined) continue;
      await this.replaceSearchAttribute(client, key, name, type, attributes[name] ?? null, archived);
    }
  }

  /**
   * workflowVersioningSearchAttributesFromHistory over every stored event of the run, which `batch` ends: from the
   * run's cached fold and the rows from its last batch onward when possible, otherwise from the whole History. The
   * result is shared by every index call of the batch, since each would read the same stored events.
   */
  private async versioningAttributesForAppendedBatch(
    client: PoolClient,
    key: WorkflowKey,
    limits: VersioningSearchAttributeLimits,
    batch: AppendedHistoryBatch,
  ): Promise<WorkflowVersioningSearchAttributes> {
    if (batch.versioning && sameVersioningSearchAttributeLimits(batch.versioning.limits, limits)) {
      return batch.versioning.attributes;
    }
    const start = this.versioningFolds.continuationStart(key, limits, batch);
    const attributes = (start === undefined
      ? undefined
      : this.versioningFolds.continueFold(key, limits, batch, await this.storedHistoryEvents(client, key, start))) ??
      this.versioningFolds.foldWholeHistory(key, limits, batch, await this.storedHistoryEvents(client, key));
    batch.versioning = { limits, attributes };
    return attributes;
  }

  /** The run's stored events in event ID order, all of them or those from `fromEventId` on. */
  private async storedHistoryEvents(
    client: PoolClient,
    key: WorkflowKey,
    fromEventId?: number,
  ): Promise<StoredHistoryEvent[]> {
    const result = fromEventId === undefined
      ? await client.query<{ event_id: string | number; event_data: Buffer }>(`SELECT event_id, event_data
          FROM workflow_events WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
      [key.namespaceId, key.workflowId, key.runId])
      : await client.query<{ event_id: string | number; event_data: Buffer }>(`SELECT event_id, event_data
          FROM workflow_events WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id >= $4
          ORDER BY event_id`,
      [key.namespaceId, key.workflowId, key.runId, fromEventId]);
    return result.rows.map(row => ({ eventId: Number(row.event_id), eventData: row.event_data }));
  }

  private decodeVisibilityPayload(payload: unknown): { ok: true; value: unknown } | { ok: false } {
    if (!payload || typeof payload !== 'object') return { ok: false };
    const record = payload as Record<string, unknown>;
    const data = record.data;
    if (!(data instanceof Uint8Array) || data.byteLength === 0) return { ok: true, value: null };
    const metadata = record.metadata && typeof record.metadata === 'object'
      ? record.metadata as Record<string, unknown> : {};
    const rawEncoding = metadata.encoding;
    const encoding = rawEncoding instanceof Uint8Array
      ? Buffer.from(rawEncoding).toString('utf8') : String(rawEncoding ?? '');
    const serialized = Buffer.from(data).toString('utf8');
    try {
      if (encoding === 'json/plain') return { ok: true, value: JSON.parse(serialized) as unknown };
      if (encoding === 'binary/plain') return { ok: true, value: serialized };
    } catch {
      return { ok: false };
    }
    return { ok: false };
  }

  async replaceSearchAttribute(
    client: PoolClient,
    key: WorkflowKey,
    name: string,
    type: number,
    value: unknown,
    archived = false,
  ): Promise<void> {
    const table = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
    const valueType = temporal.api.enums.v1.IndexedValueType;
    if (value === null) {
      await client.query(`DELETE FROM ${table}
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND attribute_name = $4`,
      [key.namespaceId, key.workflowId, key.runId, name]);
      return;
    }
    const list = type === valueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
    const values = Array.isArray(value) ? value : [value];
    if (list && !Array.isArray(value)) return;
    const normalized: Array<{
      text: string | null; token: string | null; number: number | null; bool: boolean | null;
    }> = [];
    for (const item of values) {
      if (type === valueType.INDEXED_VALUE_TYPE_KEYWORD || list) {
        if (typeof item !== 'string') return;
        normalized.push({ text: item, token: null, number: null, bool: null });
      } else if (type === valueType.INDEXED_VALUE_TYPE_TEXT) {
        if (typeof item !== 'string') return;
        const tokens = tokenizeText(item);
        if (!tokens.length) normalized.push({ text: item, token: null, number: null, bool: null });
        else for (const token of tokens) normalized.push({ text: item, token, number: null, bool: null });
      } else if (type === valueType.INDEXED_VALUE_TYPE_INT || type === valueType.INDEXED_VALUE_TYPE_DOUBLE) {
        if (typeof item !== 'number' || !Number.isFinite(item) ||
          (type === valueType.INDEXED_VALUE_TYPE_INT && !Number.isInteger(item))) return;
        normalized.push({ text: null, token: null, number: item, bool: null });
      } else if (type === valueType.INDEXED_VALUE_TYPE_BOOL) {
        if (typeof item !== 'boolean') return;
        normalized.push({ text: null, token: null, number: null, bool: item });
      } else if (type === valueType.INDEXED_VALUE_TYPE_DATETIME) {
        const milliseconds = typeof item === 'string' ? parseDateTimeString(item)
          : typeof item === 'number' ? item / 1_000_000 : Number.NaN;
        if (!Number.isFinite(milliseconds)) return;
        normalized.push({ text: null, token: null, number: milliseconds, bool: null });
      } else return;
    }
    await client.query(`DELETE FROM ${table}
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND attribute_name = $4`,
    [key.namespaceId, key.workflowId, key.runId, name]);
    for (let index = 0; index < normalized.length; index++) {
      const item = normalized[index]!;
      await client.query(`INSERT INTO ${table}(
          namespace_id, workflow_id, run_id, attribute_name, attribute_type, value_index,
          value_text, text_token, number_value, bool_value
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
      [key.namespaceId, key.workflowId, key.runId, name, type, index,
        item.text, item.token, item.number, item.bool]);
    }
  }
}
