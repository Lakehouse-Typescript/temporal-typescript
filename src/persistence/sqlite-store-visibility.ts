/**
 * Workflow visibility: list and count queries compiled from the visibility query language, search
 * attribute indexing from history events, and the visibility projection outbox.
 *
 * Invariants: list and count are reads. Search attribute rows and visibility outbox rows are
 * written by the *InsideTransaction methods inside the transaction that changes the workflow.
 */
import { decodeHistoryEvent, historyEventType } from '../history/events.js';
import {
  isWorkflowVersioningSearchAttributeEventType,
  workflowVersioningSearchAttributesFromHistory,
  workflowVersioningSearchAttributesFromStartedTask,
  workflowVersioningSearchAttributeNames,
  type WorkflowVersioningSearchAttributes,
} from '../history/workflow-versioning-search-attributes.js';
import { temporal } from '../temporal-proto.js';
import { parseDateTimeString } from '../datetime.js';
import type {
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowRecord,
  WorkflowSortValue,
  WorkflowStatus,
  VisibilityQueryExpression,
  VisibilityQueryOperator,
  VisibilityQueryValue,
} from '../domain.js';
import type {
  WorkflowVisibilityProjectionClaimResult,
  WorkflowVisibilityProjectionOutboxItem,
} from './store.js';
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
import { isRecord } from './sql-replication-rows.js';
import { type WorkflowRow, workflowRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';
import {
  sameVersioningSearchAttributeLimits,
  VersioningSearchAttributeFoldCache,
  type AppendedHistoryBatch,
  type StoredHistoryEvent,
  type VersioningSearchAttributeLimits,
} from './versioning-search-attribute-folds.js';

export interface WorkflowVisibilityProjectionOutboxRow {
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  revision: number;
  attempts: number;
}

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteWorkflowVisibilityStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'workflowVisibilityOutboxEnabled' | 'workflowVisibilityOutboxTarget'
  | 'searchAttributeValueSizeLimitProvider' | 'autoResetPointsLimitProvider' | 'statements' | 'statement'
  | 'getNamespaceById' | 'listCustomSearchAttributes'
>;

export class SQLiteWorkflowVisibilityStore {
  /** Per-run versioning search attribute folds, so appends fold only their own events; see the module. */
  readonly versioningFolds = new VersioningSearchAttributeFoldCache();

  constructor(private readonly host: SQLiteWorkflowVisibilityStoreHost) {}

  initializeWorkflowVisibilityProjectionOutbox(): void {
    this.host.db.transaction(() => {
      const marker = this.host.db.prepare(`INSERT OR IGNORE INTO workflow_visibility_projection_state(state_key)
        VALUES (?)`).run(`workflow-visibility-backfill-v1:${this.host.workflowVisibilityOutboxTarget}`);
      if (!marker.changes) return;
      this.host.db.prepare(`INSERT INTO workflow_visibility_projection_outbox(
          namespace_id, workflow_id, run_id, revision, available_at
        ) SELECT namespace_id, workflow_id, run_id, 1, ? FROM workflow_executions WHERE true
        ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
          revision = workflow_visibility_projection_outbox.revision + 1,
          available_at = excluded.available_at,
          lease_until = NULL,
          attempts = 0,
          sent_revision = 0,
          last_error = NULL`).run(Date.now());
    }).immediate();
  }

  rebuildWorkflowSearchAttributeValuesInsideTransaction(key: WorkflowKey, archived: boolean): void {
    const indexTable = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
    const historyTable = archived ? 'archived_workflow_events' : 'workflow_events';
    this.host.db.prepare(`DELETE FROM ${indexTable} WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId);
    const events = this.host.db.prepare(`SELECT event_data FROM ${historyTable}
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
    for (const { event_data: eventData } of events) {
      this.indexWorkflowSearchAttributeEventInsideTransaction(key, eventData, archived);
    }
  }

  /**
   * Indexes one event's search attributes. `batch`, when the caller has just appended the event as part of it (after
   * writing every event of the batch), lets the versioning attributes be computed from the run's cached fold.
   */
  indexWorkflowSearchAttributeEventInsideTransaction(
    key: WorkflowKey,
    eventData: Uint8Array,
    archived = false,
    batch?: AppendedHistoryBatch,
  ): void {
    const eventTypeValue = historyEventType(eventData);
    const eventTypes = temporal.api.enums.v1.EventType;
    const isStart = eventTypeValue === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED;
    const isUpsert = eventTypeValue === eventTypes.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES;
    const table = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
    if (isStart || isUpsert) {
      const event = decodeHistoryEvent(eventData);
      const started = event.workflowExecutionStartedEventAttributes;
      const attributes = isStart ? started : event.upsertWorkflowSearchAttributesEventAttributes;
      const indexedFields = attributes?.searchAttributes?.indexedFields as Record<string, unknown> | undefined;
      const customTypes = this.host.listCustomSearchAttributes(key.namespaceId);
      for (const [name, payload] of Object.entries(indexedFields ?? {})) {
        if ((workflowVersioningSearchAttributeNames as readonly string[]).includes(name)) continue;
        const attributeType = systemSearchAttributes[name] ?? customTypes[name];
        if (attributeType === undefined) continue;
        const decoded = this.decodeVisibilityPayload(payload);
        if (!decoded.ok) continue;
        this.replaceWorkflowSearchAttributeInsideTransaction(
          key, table, name, attributeType, decoded.value,
        );
      }
      if (isStart) {
        const parent = started?.parentWorkflowExecution as Record<string, unknown> | undefined;
        const root = started?.rootWorkflowExecution as Record<string, unknown> | undefined;
        for (const [name, value] of [
          ['ParentWorkflowId', parent?.workflowId], ['ParentRunId', parent?.runId],
          ['RootWorkflowId', root?.workflowId ?? key.workflowId], ['RootRunId', root?.runId ?? key.runId],
        ] as Array<[string, unknown]>) {
          if (typeof value !== 'string' || !value) continue;
          this.replaceWorkflowSearchAttributeInsideTransaction(
            key, table, name, systemSearchAttributes[name]!, value,
          );
        }
      }
    }

    if (isWorkflowVersioningSearchAttributeEventType(eventTypeValue)) {
      this.indexWorkflowVersioningSearchAttributesInsideTransaction(key, eventData, table, archived ? undefined : batch);
    }
  }

  private indexWorkflowVersioningSearchAttributesInsideTransaction(
    key: WorkflowKey,
    eventData: Uint8Array,
    table: 'workflow_search_attribute_values' | 'archived_workflow_search_attribute_values',
    batch: AppendedHistoryBatch | undefined,
  ): void {
    const eventType = historyEventType(eventData);
    const eventTypes = temporal.api.enums.v1.EventType;
    const namespaceName = this.host.getNamespaceById(key.namespaceId)?.name ?? key.namespaceId;
    const maximumSearchAttributeValueSizeBytes = this.host.searchAttributeValueSizeLimitProvider(namespaceName);
    const maximumAutoResetPoints = this.host.autoResetPointsLimitProvider(namespaceName);
    let attributes: ReturnType<typeof workflowVersioningSearchAttributesFromHistory>;
    if (eventType === eventTypes.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      const previous = this.host.db.prepare(`SELECT attribute_name, value_text FROM ${table}
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND attribute_name IN ('BuildIds', 'TemporalWorkerDeploymentVersion',
            'TemporalWorkflowVersioningBehavior') ORDER BY attribute_name, value_index`)
        .all(key.namespaceId, key.workflowId, key.runId) as Array<{
          attribute_name: string;
          value_text: string | null;
        }>;
      const previousBuildIds = previous.flatMap(row =>
        row.attribute_name === 'BuildIds' && row.value_text ? [row.value_text] : []);
      const previousCurrent = Object.fromEntries(previous.flatMap(row =>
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
        this.replaceWorkflowSearchAttributeInsideTransaction(
          key, table, 'BuildIds', systemSearchAttributes.BuildIds!, attributes.BuildIds ?? null,
        );
      }
      return;
    }
    if (eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED ||
      eventType === eventTypes.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
      eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED ||
      eventType === eventTypes.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES) {
      if (batch) {
        attributes = this.versioningAttributesForAppendedBatch(key, {
          maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
        }, batch);
      } else {
        const historyTable = table === 'archived_workflow_search_attribute_values'
          ? 'archived_workflow_events' : 'workflow_events';
        const events = this.host.db.prepare(`SELECT event_data FROM ${historyTable}
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`)
          .all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
        attributes = workflowVersioningSearchAttributesFromHistory(
          events.map(row => row.event_data), maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
        );
      }
    } else {
      attributes = workflowVersioningSearchAttributesFromHistory(
        [eventData], maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
      );
    }
    // Clear absent values together, preserving values for the remaining attributes.
    const absent = workflowVersioningSearchAttributeNames.filter(name =>
      systemSearchAttributes[name] !== undefined && (attributes[name] ?? null) === null);
    if (absent.length) {
      this.host.statement(`DELETE FROM ${table} WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND attribute_name IN (${absent.map(() => '?').join(', ')})`)
        .run(key.namespaceId, key.workflowId, key.runId, ...absent);
    }
    for (const name of workflowVersioningSearchAttributeNames) {
      const type = systemSearchAttributes[name];
      const value = attributes[name];
      if (type === undefined || value === undefined || value === null) continue;
      this.replaceWorkflowSearchAttributeInsideTransaction(
        key, table, name, type, value,
      );
    }
  }

  /**
   * workflowVersioningSearchAttributesFromHistory over every stored event of the run, which `batch` ends: from the
   * run's cached fold and the rows from its last batch onward when possible, otherwise from the whole History. The
   * result is shared by every index call of the batch, since each would read the same stored events.
   */
  private versioningAttributesForAppendedBatch(
    key: WorkflowKey,
    limits: VersioningSearchAttributeLimits,
    batch: AppendedHistoryBatch,
  ): WorkflowVersioningSearchAttributes {
    if (batch.versioning && sameVersioningSearchAttributeLimits(batch.versioning.limits, limits)) {
      return batch.versioning.attributes;
    }
    const start = this.versioningFolds.continuationStart(key, limits, batch);
    const attributes = (start === undefined
      ? undefined
      : this.versioningFolds.continueFold(key, limits, batch, this.storedHistoryEvents(key, start))) ??
      this.versioningFolds.foldWholeHistory(key, limits, batch, this.storedHistoryEvents(key));
    batch.versioning = { limits, attributes };
    return attributes;
  }

  /** The run's stored events in event ID order, all of them or those from `fromEventId` on. */
  private storedHistoryEvents(key: WorkflowKey, fromEventId?: number): StoredHistoryEvent[] {
    const rows = (fromEventId === undefined
      ? this.host.statement(`SELECT event_id, event_data FROM workflow_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`)
        .all(key.namespaceId, key.workflowId, key.runId)
      : this.host.statement(`SELECT event_id, event_data FROM workflow_events
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND event_id >= ? ORDER BY event_id`)
        .all(key.namespaceId, key.workflowId, key.runId, fromEventId)) as Array<{ event_id: number; event_data: Buffer }>;
    return rows.map(row => ({ eventId: Number(row.event_id), eventData: row.event_data }));
  }

  private decodeVisibilityPayload(payload: unknown): { ok: true; value: unknown } | { ok: false } {
    if (!isRecord(payload)) return { ok: false };
    const data = payload.data;
    // The Temporal API uses a default/empty Payload to remove a Search Attribute.
    if (!(data instanceof Uint8Array) || data.byteLength === 0) return { ok: true, value: null };
    const metadata = isRecord(payload.metadata) ? payload.metadata : {};
    const encodingValue = metadata.encoding;
    const encoding = encodingValue instanceof Uint8Array
      ? Buffer.from(encodingValue).toString('utf8')
      : String(encodingValue ?? '');
    const serialized = Buffer.from(data).toString('utf8');
    try {
      if (encoding === 'json/plain') return { ok: true, value: JSON.parse(serialized) as unknown };
      if (encoding === 'binary/plain') return { ok: true, value: serialized };
    } catch {
      return { ok: false };
    }
    return { ok: false };
  }

  replaceWorkflowSearchAttributeInsideTransaction(
    key: WorkflowKey,
    table: 'workflow_search_attribute_values' | 'archived_workflow_search_attribute_values',
    name: string,
    type: number,
    value: unknown,
  ): void {
    const decodedValues = this.normalizeVisibilityAttributeValues(type, value);
    if (decodedValues === undefined) return;
    this.host.db.prepare(`DELETE FROM ${table} WHERE namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND attribute_name = ?`)
      .run(key.namespaceId, key.workflowId, key.runId, name);
    if (decodedValues.length === 0) return;
    const insert = this.host.db.prepare(`INSERT INTO ${table}(
      namespace_id, workflow_id, run_id, attribute_name, attribute_type, value_index,
      value_text, text_token, number_value, bool_value
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
    decodedValues.forEach((entry, valueIndex) => insert.run(
      key.namespaceId, key.workflowId, key.runId, name, type, valueIndex,
      entry.text, entry.token, entry.number, entry.bool,
    ));
  }

  private normalizeVisibilityAttributeValues(
    type: number,
    value: unknown,
  ): Array<{ text: string | null; token: string | null; number: number | null; bool: number | null }> | undefined {
    if (value === null) return [];
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    const isListType = type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
    const values = Array.isArray(value) ? value : [value];
    if (isListType && !Array.isArray(value)) return undefined;
    if (isListType && values.length === 0) return [];
    const result: Array<{ text: string | null; token: string | null; number: number | null; bool: number | null }> = [];
    for (const item of values) {
      if (type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD || isListType) {
        if (typeof item !== 'string') return undefined;
        result.push({ text: item, token: null, number: null, bool: null });
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
        if (typeof item !== 'string') return undefined;
        const tokens = tokenizeText(item);
        if (tokens.length === 0) result.push({ text: item, token: null, number: null, bool: null });
        else for (const token of tokens) result.push({ text: item, token, number: null, bool: null });
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_INT || type === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE) {
        if (typeof item !== 'number' || !Number.isFinite(item) ||
          (type === indexedValueType.INDEXED_VALUE_TYPE_INT && !Number.isInteger(item))) return undefined;
        result.push({ text: null, token: null, number: item, bool: null });
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_BOOL) {
        if (typeof item !== 'boolean') return undefined;
        result.push({ text: null, token: null, number: null, bool: item ? 1 : 0 });
      } else if (type === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) {
        const milliseconds = typeof item === 'string' ? parseDateTimeString(item)
          : typeof item === 'number' ? item / 1_000_000 : Number.NaN;
        if (!Number.isFinite(milliseconds)) return undefined;
        result.push({ text: null, token: null, number: milliseconds, bool: null });
      } else return undefined;
    }
    return result;
  }

  claimWorkflowVisibilityProjectionOutboxWithDiagnostics(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkflowVisibilityProjectionClaimResult {
    if (!this.host.workflowVisibilityOutboxEnabled) return { items: [], failures: 0 };
    return this.host.db.transaction(() => {
      const rows = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id, revision, attempts
        FROM workflow_visibility_projection_outbox
        WHERE sent_revision < revision AND available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)
        ORDER BY available_at, namespace_id, workflow_id, run_id LIMIT ?`)
        .all(now, now, Math.max(1, Math.min(500, limit))) as WorkflowVisibilityProjectionOutboxRow[];
      const claim = this.host.db.prepare(`UPDATE workflow_visibility_projection_outbox SET lease_until = ?
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND revision = ? AND sent_revision < revision
          AND (lease_until IS NULL OR lease_until <= ?)`);
      const items: WorkflowVisibilityProjectionOutboxItem[] = [];
      const leaseUntil = now + leaseMs;
      for (const row of rows) {
        if (claim.run(leaseUntil, row.namespace_id, row.workflow_id, row.run_id, row.revision, now).changes !== 1) {
          continue;
        }
        items.push({
          namespaceId: row.namespace_id,
          workflowId: row.workflow_id,
          runId: row.run_id,
          revision: row.revision,
          attempts: row.attempts,
          leaseUntil,
        });
      }
      return { items, failures: 0 };
    })();
  }

  claimWorkflowVisibilityProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): WorkflowVisibilityProjectionClaimResult['items'] {
    return this.claimWorkflowVisibilityProjectionOutboxWithDiagnostics(now, leaseMs, limit).items;
  }

  completeWorkflowVisibilityProjectionOutbox(key: WorkflowKey, revision: number, leaseUntil: number): boolean {
    if (!this.host.workflowVisibilityOutboxEnabled) return false;
    return this.host.db.transaction(() => {
      const completed = this.host.db.prepare(`UPDATE workflow_visibility_projection_outbox
        SET sent_revision = MAX(sent_revision, ?), lease_until = NULL, last_error = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND revision >= ? AND lease_until = ?
          AND sent_revision < revision`)
        .run(revision, key.namespaceId, key.workflowId, key.runId, revision, leaseUntil).changes > 0;
      if (!completed) return false;
      this.host.db.prepare(`DELETE FROM workflow_visibility_projection_outbox
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND revision = ? AND sent_revision >= revision`)
        .run(key.namespaceId, key.workflowId, key.runId, revision);
      return true;
    })();
  }

  retryWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean {
    if (!this.host.workflowVisibilityOutboxEnabled) return false;
    return this.host.db.prepare(`UPDATE workflow_visibility_projection_outbox
      SET attempts = attempts + 1, available_at = ?, lease_until = NULL, last_error = ?
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND revision = ? AND lease_until = ?
        AND sent_revision < revision`)
      .run(availableAt, error.slice(0, 2000), key.namespaceId, key.workflowId, key.runId, revision, leaseUntil).changes > 0;
  }

  getWorkflowVisibilitySnapshot(key: WorkflowKey): import('./workflow-visibility.js').WorkflowVisibilityDocument | undefined {
    const row = this.host.statements.getWorkflow.get(key.namespaceId, key.workflowId, key.runId) as WorkflowRow | undefined;
    if (!row) return undefined;
    const attributes = this.host.db.prepare(`SELECT attribute_name, attribute_type, value_index, value_text,
        text_token, number_value, bool_value
      FROM workflow_search_attribute_values WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
      ORDER BY attribute_name, value_index`).all(key.namespaceId, key.workflowId, key.runId) as
      WorkflowSearchAttributeValueRow[];
    return workflowVisibilityDocument(workflowRecord(row), attributes);
  }

  queueWorkflowVisibilityProjectionInsideTransaction(key: WorkflowKey): void {
    if (!this.host.workflowVisibilityOutboxEnabled) return;
    this.host.db.prepare(`INSERT INTO workflow_visibility_projection_outbox(
        namespace_id, workflow_id, run_id, revision, available_at
      ) VALUES (?, ?, ?, 1, ?)
      ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
        revision = workflow_visibility_projection_outbox.revision + 1,
        available_at = excluded.available_at, lease_until = NULL, attempts = 0, last_error = NULL`)
      .run(key.namespaceId, key.workflowId, key.runId, Date.now());
  }

  queueWorkflowVisibilityProjectionBatchInsideTransaction(
    namespaceId: string,
    limit: number,
    availableAt = Date.now(),
  ): void {
    if (!this.host.workflowVisibilityOutboxEnabled) return;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
      throw new RangeError('Workflow visibility projection batch size must be between 1 and 500');
    }
    this.host.db.prepare(`INSERT INTO workflow_visibility_projection_outbox(
        namespace_id, workflow_id, run_id, revision, available_at
      ) SELECT namespace_id, workflow_id, run_id, 1, ? FROM workflow_executions
        WHERE namespace_id = ? ORDER BY workflow_id, run_id LIMIT ?
      ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
        revision = workflow_visibility_projection_outbox.revision + 1,
        available_at = excluded.available_at, lease_until = NULL, attempts = 0, last_error = NULL`)
      .run(availableAt, namespaceId, limit);
  }

  listWorkflows(namespaceId: string, filter: WorkflowFilter, pageSize: number, offset: number): WorkflowRecord[] {
    const { where, values } = this.workflowFilterSql(namespaceId, filter);
    const ordering = this.workflowOrderSql(filter, 'workflow_search_attribute_values', 'executions');
    const rows = this.host.db.prepare(`
      SELECT * FROM workflow_executions AS executions
      WHERE ${where}
      ORDER BY ${ordering.sql}
      LIMIT ? OFFSET ?
    `).all(...values, ...ordering.values, pageSize, offset) as WorkflowRow[];
    return rows.map(workflowRecord);
  }

  listWorkflowsAcrossNamespaces(filter: WorkflowFilter, pageSize: number, offset: number): WorkflowRecord[] {
    const { where, values } = this.workflowFilterSql(undefined, filter);
    const ordering = this.workflowOrderSql(filter, 'workflow_search_attribute_values', 'executions', true);
    const rows = this.host.db.prepare(`
      SELECT * FROM workflow_executions AS executions
      WHERE ${where}
      ORDER BY ${ordering.sql}
      LIMIT ? OFFSET ?
    `).all(...values, ...ordering.values, pageSize, offset) as WorkflowRow[];
    return rows.map(workflowRecord);
  }

  listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<WorkflowRecord> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    const { where, values } = this.workflowFilterSql(namespaceId, filter);
    const ordering = this.workflowOrderSql(filter, 'workflow_search_attribute_values', 'executions');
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
      SELECT * FROM workflow_executions AS executions WHERE ${where}
    ) SELECT executions.*, ${selections} FROM matched AS executions
      WHERE ${cursorWhere} ORDER BY ${orderSql} LIMIT ?`)
      .all(...values, ...ordering.values, ...cursorValues, pageSize) as Array<WorkflowRow & Record<string, unknown>>;
    return {
      records: rows.map(workflowRecord),
      cursors: rows.map(row => ({ sortValues: ordering.expressions.map((_, index) =>
        workflowSortValue(row[`__visibility_cursor_${index}`])) })),
    };
  }

  listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): WorkflowListPage<WorkflowRecord> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    const { where, values } = this.workflowFilterSql(undefined, filter);
    const ordering = this.workflowOrderSql(filter, 'workflow_search_attribute_values', 'executions', true);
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
      SELECT * FROM workflow_executions AS executions WHERE ${where}
    ) SELECT executions.*, ${selections} FROM matched AS executions
      WHERE ${cursorWhere} ORDER BY ${orderSql} LIMIT ?`)
      .all(...values, ...ordering.values, ...cursorValues, pageSize) as Array<WorkflowRow & Record<string, unknown>>;
    return {
      records: rows.map(workflowRecord),
      cursors: rows.map(row => ({ sortValues: ordering.expressions.map((_, index) =>
        workflowSortValue(row[`__visibility_cursor_${index}`])) })),
    };
  }

  countWorkflows(namespaceId: string, filter: WorkflowFilter): number {
    const { where, values } = this.workflowFilterSql(namespaceId, filter);
    const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM workflow_executions AS executions WHERE ${where}`).get(...values) as { count: number };
    return row.count;
  }

  countWorkflowsAcrossNamespaces(filter: WorkflowFilter): number {
    const { where, values } = this.workflowFilterSql(undefined, filter);
    const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM workflow_executions AS executions WHERE ${where}`).get(...values) as { count: number };
    return row.count;
  }

  countWorkflowsByStatus(namespaceId: string, filter: WorkflowFilter): Array<{ status: WorkflowStatus; count: number }> {
    const { where, values } = this.workflowFilterSql(namespaceId, filter);
    const rows = this.host.db.prepare(`SELECT executions.status, COUNT(*) AS count FROM workflow_executions AS executions
      WHERE ${where} GROUP BY executions.status`).all(...values) as Array<{ status: WorkflowStatus; count: number }>;
    return rows;
  }

  countWorkflowsAcrossNamespacesByStatus(filter: WorkflowFilter): Array<{ status: WorkflowStatus; count: number }> {
    const { where, values } = this.workflowFilterSql(undefined, filter);
    const rows = this.host.db.prepare(`SELECT executions.status, COUNT(*) AS count FROM workflow_executions AS executions
      WHERE ${where} GROUP BY executions.status`).all(...values) as Array<{ status: WorkflowStatus; count: number }>;
    return rows;
  }

  countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Array<{ value: string; count: number }> {
    const { where, values } = this.workflowFilterSql(namespaceId, filter);
    if (attributeName === 'TemporalNamespaceDivision') {
      const expression = temporalNamespaceDivisionSql('executions.workflow_type');
      const rows = this.host.db.prepare(`SELECT ${expression} AS value, COUNT(*) AS count
        FROM workflow_executions AS executions WHERE ${where} GROUP BY value`)
        .all(...values) as Array<{ value: string | null; count: number }>;
      return rows.map(row => ({ value: row.value ?? '', count: row.count }));
    }

    const keywordType = temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    const rows = this.host.db.prepare(`SELECT grouped_values.value_text AS value, COUNT(*) AS count
      FROM (
        SELECT DISTINCT executions.namespace_id, executions.workflow_id, executions.run_id, group_values.value_text
        FROM workflow_executions AS executions
        JOIN workflow_search_attribute_values AS group_values
          ON group_values.namespace_id = executions.namespace_id
          AND group_values.workflow_id = executions.workflow_id
          AND group_values.run_id = executions.run_id
        WHERE ${where} AND group_values.attribute_name = ? AND group_values.attribute_type = ?
      ) AS grouped_values
      GROUP BY grouped_values.value_text`)
      .all(...values, attributeName, keywordType) as Array<{ value: string | null; count: number }>;
    return rows.flatMap(row => row.value === null ? [] : [{ value: row.value, count: row.count }]);
  }

  workflowFilterSql(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    archived = false,
  ): { where: string; values: unknown[] } {
    const alias = 'executions';
    const predicates: string[] = [];
    const values: unknown[] = [];
    if (namespaceId !== undefined) {
      predicates.push(`${alias}.namespace_id = ?`);
      values.push(namespaceId);
    }
    if (!filter.includeInternal) predicates.push(`${alias}.workflow_type NOT IN ('__temporal_standalone_activity__', '__temporal_nexus_http__', '__temporal_standalone_nexus_operation__')`);
    if (filter.status) {
      predicates.push(`${alias}.status = ?`);
      values.push(filter.status);
    }
    if (filter.openOnly) predicates.push(`${alias}.status IN ('running', 'paused')`);
    if (filter.excludeRunning) predicates.push(`${alias}.status NOT IN ('running', 'paused')`);
    if (filter.workflowId !== undefined) {
      predicates.push(`${alias}.workflow_id = ?`);
      values.push(filter.workflowId);
    }
    if (filter.runId !== undefined) {
      predicates.push(`${alias}.run_id = ?`);
      values.push(filter.runId);
    }
    if (filter.workflowType !== undefined) {
      predicates.push(`${alias}.workflow_type = ?`);
      values.push(filter.workflowType);
    }
    if (filter.taskQueue !== undefined) {
      predicates.push(`${alias}.task_queue = ?`);
      values.push(filter.taskQueue);
    }
    if (filter.startTimeAfter !== undefined) {
      predicates.push(`${alias}.start_time >= ?`);
      values.push(filter.startTimeAfter);
    }
    if (filter.startTimeBefore !== undefined) {
      predicates.push(`${alias}.start_time <= ?`);
      values.push(filter.startTimeBefore);
    }
    if (filter.closeTimeAfter !== undefined) {
      predicates.push(`${alias}.close_time >= ?`);
      values.push(filter.closeTimeAfter);
    }
    if (filter.closeTimeBefore !== undefined) {
      predicates.push(`${alias}.close_time <= ?`);
      values.push(filter.closeTimeBefore);
    }
    if (filter.visibilityQuery) {
      const indexTable = archived ? 'archived_workflow_search_attribute_values' : 'workflow_search_attribute_values';
      const query = this.compileVisibilityQuerySql(filter.visibilityQuery, indexTable, alias);
      predicates.push(query.sql);
      values.push(...query.values);
    }
    if (predicates.length === 0) predicates.push('1 = 1');
    return { where: predicates.join(' AND '), values };
  }

  workflowOrderSql(
    filter: WorkflowFilter,
    indexTable: 'workflow_search_attribute_values' | 'archived_workflow_search_attribute_values',
    outerAlias: string,
    includeNamespaceTieBreaker = false,
  ): { sql: string; values: unknown[]; expressions: WorkflowSortExpression[] } {
    if (!filter.orderBy?.length) {
      // Null placement matches PostgreSQL (ASC NULLS LAST, DESC NULLS FIRST). Only close_time is
      // nullable here; the NOT NULL columns keep SQLite's native placement, which orders the same
      // rows identically and lets SQLite read them in index order instead of sorting.
      const expressions: WorkflowSortExpression[] = filter.visibilityQuerySpecified
        ? [
          { expression: `${outerAlias}.close_time`, direction: 'DESC', nulls: 'FIRST' },
          { expression: `${outerAlias}.start_time`, direction: 'DESC', nulls: 'LAST' },
          { expression: `${outerAlias}.run_id`, direction: 'ASC', nulls: 'FIRST' },
          ...(includeNamespaceTieBreaker
            ? [{ expression: `${outerAlias}.namespace_id`, direction: 'ASC' as const, nulls: 'FIRST' as const }]
            : []),
          { expression: `${outerAlias}.workflow_id`, direction: 'ASC', nulls: 'FIRST' },
        ]
        : [
          { expression: `${outerAlias}.start_time`, direction: 'DESC', nulls: 'LAST' },
          { expression: `${outerAlias}.workflow_id`, direction: 'ASC', nulls: 'FIRST' },
          ...(includeNamespaceTieBreaker
            ? [{ expression: `${outerAlias}.namespace_id`, direction: 'ASC' as const, nulls: 'FIRST' as const }]
            : []),
          { expression: `${outerAlias}.run_id`, direction: 'ASC', nulls: 'FIRST' },
        ];
      return {
        sql: expressions.map(entry => `${entry.expression} ${entry.direction} NULLS ${entry.nulls}`).join(', '),
        values: [],
        expressions,
      };
    }

    const directColumns: Record<string, string> = {
      WorkflowId: `${outerAlias}.workflow_id`,
      RunId: `${outerAlias}.run_id`,
      WorkflowType: `${outerAlias}.workflow_type`,
      TaskQueue: `${outerAlias}.task_queue`,
      ExecutionStatus: `CASE ${outerAlias}.status
        WHEN 'running' THEN 'Running' WHEN 'completed' THEN 'Completed' WHEN 'failed' THEN 'Failed'
        WHEN 'canceled' THEN 'Canceled' WHEN 'terminated' THEN 'Terminated'
        WHEN 'continued-as-new' THEN 'ContinuedAsNew' WHEN 'timed-out' THEN 'TimedOut'
        WHEN 'paused' THEN 'Paused' ELSE NULL END`,
      StartTime: `${outerAlias}.start_time`,
      CloseTime: `${outerAlias}.close_time`,
      ExecutionTime: `${outerAlias}.execution_time`,
      TemporalNamespaceDivision: temporalNamespaceDivisionSql(`${outerAlias}.workflow_type`),
      ExecutionDuration: `CASE WHEN ${outerAlias}.close_time IS NOT NULL
        THEN (${outerAlias}.close_time - ${outerAlias}.execution_time) * 1000000 ELSE NULL END`,
      HistoryLength: `CASE WHEN ${outerAlias}.status NOT IN ('running', 'paused')
        THEN ${outerAlias}.next_event_id - 1 ELSE NULL END`,
      HistorySizeBytes: `${outerAlias}.history_size_bytes`,
      StateTransitionCount: `CASE WHEN ${outerAlias}.status NOT IN ('running', 'paused')
        THEN ${outerAlias}.state_transition_count ELSE NULL END`,
    };
    // PostgreSQL sorts nulls last for ASC and first for DESC; SQLite sorts them lowest. Nullable
    // sort keys request the PostgreSQL placement explicitly. NOT NULL columns keep SQLite's native
    // placement: the order is identical and SQLite can still walk an index instead of sorting.
    const nonNullSortAttributes = new Set([
      'WorkflowId', 'RunId', 'WorkflowType', 'TaskQueue', 'StartTime', 'ExecutionTime', 'HistorySizeBytes',
    ]);
    const postgresNulls = (direction: 'ASC' | 'DESC'): 'FIRST' | 'LAST' => direction === 'ASC' ? 'LAST' : 'FIRST';
    const sqliteNativeNulls = (direction: 'ASC' | 'DESC'): 'FIRST' | 'LAST' => direction === 'ASC' ? 'FIRST' : 'LAST';
    const values: unknown[] = [];
    const expressions: WorkflowSortExpression[] = filter.orderBy.map(order => {
      const column = directColumns[order.attributeName];
      if (column) return {
        expression: column,
        direction: order.direction,
        nulls: nonNullSortAttributes.has(order.attributeName)
          ? sqliteNativeNulls(order.direction)
          : postgresNulls(order.direction),
      };
      const indexedValueType = temporal.api.enums.v1.IndexedValueType;
      const valueColumn = order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL
        ? 'bool_value'
        : order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
          order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
          order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME
          ? 'number_value'
          : 'value_text';
      values.push(order.attributeName, order.attributeType);
      return {
        expression: `(SELECT sort_value.${valueColumn} FROM ${indexTable} AS sort_value
        WHERE sort_value.namespace_id = ${outerAlias}.namespace_id
          AND sort_value.workflow_id = ${outerAlias}.workflow_id
          AND sort_value.run_id = ${outerAlias}.run_id
          AND sort_value.attribute_name = ? AND sort_value.attribute_type = ?
        ORDER BY sort_value.value_index ASC LIMIT 1)`,
        direction: order.direction,
        nulls: postgresNulls(order.direction),
      };
    });
    expressions.push({ expression: `${outerAlias}.run_id`, direction: 'ASC', nulls: 'FIRST' });
    if (includeNamespaceTieBreaker) {
      expressions.push({ expression: `${outerAlias}.namespace_id`, direction: 'ASC', nulls: 'FIRST' });
    }
    expressions.push({ expression: `${outerAlias}.workflow_id`, direction: 'ASC', nulls: 'FIRST' });
    return {
      sql: expressions.map(entry => `${entry.expression} ${entry.direction} NULLS ${entry.nulls}`).join(', '),
      values,
      expressions,
    };
  }

  private compileVisibilityQuerySql(
    expression: VisibilityQueryExpression,
    indexTable: 'workflow_search_attribute_values' | 'archived_workflow_search_attribute_values',
    outerAlias: string,
  ): { sql: string; values: unknown[] } {
    if (expression.kind === 'and' || expression.kind === 'or') {
      const left = this.compileVisibilityQuerySql(expression.left, indexTable, outerAlias);
      const right = this.compileVisibilityQuerySql(expression.right, indexTable, outerAlias);
      return { sql: `(${left.sql} ${expression.kind.toUpperCase()} ${right.sql})`, values: [...left.values, ...right.values] };
    }
    if (expression.kind === 'not') {
      return this.compileVisibilityQuerySql(negateVisibilityQueryExpression(expression.expression), indexTable, outerAlias);
    }
    if (expression.kind !== 'predicate') throw new Error('Visibility query expression is invalid');

    const { attributeName, attributeType, operator, values } = expression;
    const directColumns: Record<string, string> = {
      WorkflowId: `${outerAlias}.workflow_id`,
      RunId: `${outerAlias}.run_id`,
      WorkflowType: `${outerAlias}.workflow_type`,
      TaskQueue: `${outerAlias}.task_queue`,
      ExecutionStatus: `CASE ${outerAlias}.status
        WHEN 'running' THEN 'Running' WHEN 'completed' THEN 'Completed' WHEN 'failed' THEN 'Failed'
        WHEN 'canceled' THEN 'Canceled' WHEN 'terminated' THEN 'Terminated'
        WHEN 'continued-as-new' THEN 'ContinuedAsNew' WHEN 'timed-out' THEN 'TimedOut'
        WHEN 'paused' THEN 'Paused' ELSE NULL END`,
      StartTime: `${outerAlias}.start_time`,
      CloseTime: `${outerAlias}.close_time`,
      ExecutionTime: `${outerAlias}.execution_time`,
      TemporalNamespaceDivision: temporalNamespaceDivisionSql(`${outerAlias}.workflow_type`),
      ExecutionDuration: `CASE WHEN ${outerAlias}.close_time IS NOT NULL
        THEN (${outerAlias}.close_time - ${outerAlias}.execution_time) * 1000000 ELSE NULL END`,
      HistoryLength: `CASE WHEN ${outerAlias}.status NOT IN ('running', 'paused')
        THEN ${outerAlias}.next_event_id - 1 ELSE NULL END`,
      HistorySizeBytes: `${outerAlias}.history_size_bytes`,
      StateTransitionCount: `CASE WHEN ${outerAlias}.status NOT IN ('running', 'paused')
        THEN ${outerAlias}.state_transition_count ELSE NULL END`,
    };
    const column = directColumns[attributeName];
    if (column) return this.compileVisibilityColumnPredicate(column, operator, values);

    const base = `attribute_values.namespace_id = ${outerAlias}.namespace_id
      AND attribute_values.workflow_id = ${outerAlias}.workflow_id
      AND attribute_values.run_id = ${outerAlias}.run_id
      AND attribute_values.attribute_name = ?
      AND attribute_values.attribute_type = ?`;
    const baseValues = [attributeName, attributeType];
    const exists = (condition = '') => `EXISTS (SELECT 1 FROM ${indexTable} AS attribute_values
      WHERE ${base}${condition ? ` AND ${condition}` : ''})`;
    const hasAttribute = exists();
    if (operator === 'IS NULL') return { sql: `NOT ${hasAttribute}`, values: baseValues };
    if (operator === 'IS NOT NULL') return { sql: hasAttribute, values: baseValues };
    const notMatching = (matching: string, matchingValues: unknown[]) => ({
      sql: `NOT (${matching})`,
      values: matchingValues,
    });

    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
      const tokens = values.flatMap(value => tokenizeText(String(value)));
      if (tokens.length === 0) return operator === '!='
        ? { sql: 'TRUE', values: [] }
        : { sql: 'FALSE', values: [] };
      const placeholders = tokens.map(() => '?').join(', ');
      const matching = exists(`attribute_values.text_token IN (${placeholders})`);
      const matchingValues = [...baseValues, ...tokens];
      if (operator === '=') return { sql: matching, values: matchingValues };
      if (operator === '!=') {
        return notMatching(matching, matchingValues);
      }
      throw new Error(`Unsupported Text Search Attribute operator ${operator}`);
    }

    const valueColumn = attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL
      ? 'attribute_values.bool_value'
      : attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
        attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
        attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME
        ? 'attribute_values.number_value'
        : 'attribute_values.value_text';
    const queryValues = values.map(value => typeof value === 'boolean' ? Number(value) : value);
    let condition: string;
    if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
      condition = `substr(${valueColumn}, 1, length(?)) = ?`;
      const matching = exists(condition);
      const matchingValues = [...baseValues, String(queryValues[0]), String(queryValues[0])];
      if (operator === 'STARTS_WITH') return { sql: matching, values: matchingValues };
      return { sql: exists(`NOT (${condition})`), values: matchingValues };
    }
    if (operator === 'BETWEEN') condition = `${valueColumn} BETWEEN ? AND ?`;
    else if (operator === 'IN' || operator === 'NOT IN') {
      if (queryValues.length === 0) return operator === 'NOT IN'
        ? { sql: 'TRUE', values: [] }
        : { sql: 'FALSE', values: [] };
      condition = `${valueColumn} IN (${queryValues.map(() => '?').join(', ')})`;
    } else {
      condition = `${valueColumn} ${operator === '!=' ? '=' : operator} ?`;
    }

    const matching = exists(condition);
    const matchingValues = [...baseValues, ...queryValues];
    if (operator === '!=' || operator === 'NOT IN') {
      return isVisibilityMembershipType(attributeType)
        ? notMatching(matching, matchingValues)
        : { sql: exists(`NOT (${condition})`), values: matchingValues };
    }
    return { sql: matching, values: matchingValues };
  }

  compileVisibilityColumnPredicate(
    column: string,
    operator: VisibilityQueryOperator,
    values: VisibilityQueryValue[],
  ): { sql: string; values: unknown[] } {
    if (operator === 'IS NULL') return { sql: `${column} IS NULL`, values: [] };
    if (operator === 'IS NOT NULL') return { sql: `${column} IS NOT NULL`, values: [] };
    if (operator === 'BETWEEN') return { sql: `${column} BETWEEN ? AND ?`, values };
    if (operator === 'IN' || operator === 'NOT IN') {
      return { sql: `${column} ${operator} (${values.map(() => '?').join(', ')})`, values };
    }
    if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
      const prefix = String(values[0]);
      const matching = `substr(${column}, 1, length(?)) = ?`;
      return operator === 'STARTS_WITH'
        ? { sql: matching, values: [prefix, prefix] }
        : { sql: `(${column} IS NOT NULL AND NOT (${matching}))`, values: [prefix, prefix] };
    }
    const comparison = `${column} ${operator} ?`;
    if (operator === '!=') return { sql: `(${column} IS NOT NULL AND ${comparison})`, values };
    return { sql: comparison, values };
  }
}
