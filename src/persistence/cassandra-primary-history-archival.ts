/**
 * Archived workflows: archiving a workflow's record and history before deletion, and reading,
 * listing and counting archived workflows through the archive key and sort indexes.
 *
 * Invariants: archiveWorkflowForDeletion requires ownership of the workflow's shard
 * (requiredOwnedShardRangeId) and archives only closed workflows. Listing uses the archive sort
 * index and initializes it for a namespace on first use
 * (ensureArchivedVisibilitySortIndexInitialized).
 */
import { types } from 'cassandra-driver';
import { cassandraInt64, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import {
  visibilitySortIndexKey,
  sortableVisibilityAttributeTypes,
  workflowVisibilityOrderValue,
  workflowVisibilitySortIndexBucket,
  type WorkflowVisibilityAttributeOrder,
  type WorkflowVisibilitySortIndexCandidate,
  WorkflowVisibilityHistoryDocumentBuilder,
  workflowVisibilityMatchesFilter,
  workflowVisibilitySearchAttributeConflictVersion,
} from './cassandra-workflow-visibility.js';
import type { WorkflowVisibilityDocument } from './workflow-visibility.js';
import type { ArchivedWorkflowExecutionRecord } from './store.js';
import {
  type WorkflowRecord,
  type WorkflowKey,
  type WorkflowFilter,
  type WorkflowListCursor,
  type WorkflowListPage,
  HistoryShardOwnershipLostError,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import {
  validateWorkflowVisibilityPage,
  listWorkflowVisibilityAtOffset,
  archivedWorkflowRowKey,
  archivedWorkflowRowType,
  archivedWorkflowEventRowType,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

const ARCHIVED_WORKFLOW_READ_CONCURRENCY = 8;
const ARCHIVED_VISIBILITY_SORT_INDEX_VERSION = 4;

export interface CassandraArchivedWorkflowPayload {
  formatVersion: 1;
  complete: boolean;
  archivedAt: number;
  eventCount: number;
  workflow: WorkflowRecord;
  document: WorkflowVisibilityDocument;
  indexedAttributeTypes?: Record<string, number>;
}

export function archivedWorkflowKeyIndexInsertStatement(key: WorkflowKey): CassandraStatement {
  return {
    query: `INSERT INTO ts_workflow_archived_keys_by_namespace_bucket(
        namespace_id, bucket, workflow_id, run_id
      ) VALUES (?, ?, ?, ?)`,
    parameters: [
      types.Uuid.fromString(key.namespaceId),
      workflowVisibilitySortIndexBucket(key),
      key.workflowId,
      types.Uuid.fromString(key.runId),
    ],
  };
}

export function archivedWorkflowKeyIndexDeleteStatement(key: WorkflowKey): CassandraStatement {
  return {
    query: `DELETE FROM ts_workflow_archived_keys_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND workflow_id = ? AND run_id = ?`,
    parameters: [
      types.Uuid.fromString(key.namespaceId),
      workflowVisibilitySortIndexBucket(key),
      key.workflowId,
      types.Uuid.fromString(key.runId),
    ],
  };
}

export function decodeCassandraArchivedWorkflowPayload(
  payload: unknown,
  encoding: unknown,
): CassandraArchivedWorkflowPayload {
  if (encoding !== 'json/plain' || !(payload instanceof Uint8Array)) {
    throw new TypeError('Cassandra archived workflow metadata has an invalid encoding or payload');
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(Buffer.from(payload).toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra archived workflow metadata is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra archived workflow metadata is not an object');
  }
  const value = decoded as Record<string, unknown>;
  const workflow = value.workflow;
  const document = value.document;
  const eventCount = Number(value.eventCount);
  const archivedAt = Number(value.archivedAt);
  if (value.formatVersion !== 1 || typeof value.complete !== 'boolean' ||
    !Number.isSafeInteger(archivedAt) || archivedAt < 0 || !Number.isSafeInteger(eventCount) || eventCount < 0 ||
    !workflow || typeof workflow !== 'object' || Array.isArray(workflow) ||
    !document || typeof document !== 'object' || Array.isArray(document)) {
    throw new TypeError('Cassandra archived workflow metadata has invalid fields');
  }
  const record = workflow as WorkflowRecord;
  if (typeof record.namespaceId !== 'string' || typeof record.workflowId !== 'string' ||
    typeof record.runId !== 'string' || !Number.isSafeInteger(record.nextEventId) ||
    Number(record.nextEventId) !== eventCount + 1) {
    throw new TypeError('Cassandra archived workflow metadata has an invalid workflow record');
  }
  let indexedAttributeTypes: Record<string, number> | undefined;
  if (value.indexedAttributeTypes !== undefined) {
    if (!value.indexedAttributeTypes || typeof value.indexedAttributeTypes !== 'object' ||
      Array.isArray(value.indexedAttributeTypes)) {
      throw new TypeError('Cassandra archived workflow metadata has invalid Search Attribute types');
    }
    indexedAttributeTypes = {};
    for (const [name, type] of Object.entries(value.indexedAttributeTypes)) {
      if (!name || !Number.isSafeInteger(type) || Number(type) < 1) {
        throw new TypeError('Cassandra archived workflow metadata has invalid Search Attribute types');
      }
      indexedAttributeTypes[name] = Number(type);
    }
  }
  return {
    formatVersion: 1,
    complete: value.complete,
    archivedAt,
    eventCount,
    workflow: record,
    document: document as WorkflowVisibilityDocument,
    ...(indexedAttributeTypes ? { indexedAttributeTypes } : {}),
  };
}

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryArchivalHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'workflowVisibility' | 'clusterSearchAttributesEnabled' | 'connection' | 'historyShardCount'
  | 'getWorkflowRecord' | 'readWorkflowHistoryPage' | 'listCustomSearchAttributes'
  | 'requiredOwnedShardRangeId'
>;

const maximumHistoryPageFetchSize = 10_001;

export class CassandraPrimaryArchival {
  constructor(private readonly host: CassandraPrimaryArchivalHost) {}

  async getArchivedWorkflow(
    key: WorkflowKey,
    includeHistory = true,
  ): Promise<ArchivedWorkflowExecutionRecord | undefined> {
    const payload = await this.getArchivedWorkflowPayload(key);
    if (!payload?.complete) return undefined;
    return {
      workflow: payload.workflow,
      history: includeHistory ? await this.readArchivedWorkflowHistory(key, payload) : [],
      archivedAt: payload.archivedAt,
    };
  }

  async listArchivedWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<ArchivedWorkflowExecutionRecord[]> {
    validateWorkflowVisibilityPage(pageSize, offset);
    const documents = await listWorkflowVisibilityAtOffset(pageSize, offset, (size, cursor) =>
      this.listArchivedWorkflowVisibilityDocumentsPage(namespaceId, filter, size, cursor));
    const selected: Array<ArchivedWorkflowExecutionRecord | undefined> = [];
    for (let offset = 0; offset < documents.length; offset += ARCHIVED_WORKFLOW_READ_CONCURRENCY) {
      const batch = documents.slice(offset, offset + ARCHIVED_WORKFLOW_READ_CONCURRENCY);
      const results = await Promise.allSettled(batch.map(async document => {
        const key = { namespaceId, workflowId: document.workflowId, runId: document.runId };
        const payload = await this.getArchivedWorkflowPayload(key);
        if (!payload?.complete) return undefined;
        return {
          workflow: payload.workflow,
          history: await this.readArchivedWorkflowHistory(key, payload),
          archivedAt: payload.archivedAt,
        };
      }));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        selected.push(result.value);
      }
    }
    return selected.filter((item): item is ArchivedWorkflowExecutionRecord => Boolean(item));
  }

  async listArchivedWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<ArchivedWorkflowExecutionRecord>> {
    const page = await this.listArchivedWorkflowVisibilityDocumentsPage(namespaceId, filter, pageSize, cursor);
    const selected: Array<{ cursor: WorkflowListCursor; record: ArchivedWorkflowExecutionRecord } | undefined> = [];
    for (let offset = 0; offset < page.records.length; offset += ARCHIVED_WORKFLOW_READ_CONCURRENCY) {
      const batch = page.records.slice(offset, offset + ARCHIVED_WORKFLOW_READ_CONCURRENCY);
      const results = await Promise.allSettled(batch.map(async (document, batchIndex) => {
        const index = offset + batchIndex;
        const key = { namespaceId, workflowId: document.workflowId, runId: document.runId };
        const payload = await this.getArchivedWorkflowPayload(key);
        if (!payload?.complete) return undefined;
        return {
          cursor: page.cursors[index]!,
          record: {
            workflow: payload.workflow,
            history: await this.readArchivedWorkflowHistory(key, payload),
            archivedAt: payload.archivedAt,
          },
        };
      }));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        selected.push(result.value);
      }
    }
    const ready = selected.filter((item): item is NonNullable<typeof item> => Boolean(item));
    const nextCursor = page.cursors.at(-1);
    return {
      records: ready.map(item => item.record),
      cursors: ready.map(item => item.cursor),
      ...(nextCursor ? { nextCursor } : {}),
    };
  }

  private listArchivedWorkflowVisibilityDocumentsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowVisibilityDocument>> {
    return this.host.workflowVisibility.listIndexedVisibilityDocumentsPage(
      [namespaceId],
      filter,
      pageSize,
      cursor,
      false,
      1,
      value => this.ensureArchivedVisibilitySortIndexInitialized(value),
      (candidate, order) => this.readArchivedVisibilitySortIndexDocument(candidate, order),
    );
  }

  private async ensureArchivedVisibilitySortIndexInitialized(namespaceIdValue: string): Promise<void> {
    const namespaceId = types.Uuid.fromString(namespaceIdValue);
    const attributeVersionResult = await this.host.connection.execute(`SELECT conflict_version
      FROM ts_custom_search_attributes_by_namespace WHERE namespace_id = ?`, [namespaceId]);
    const attributeVersionRow = attributeVersionResult.rows[0] as { conflict_version?: unknown } | undefined;
    const attributeVersion = attributeVersionRow
      ? cassandraInt64(attributeVersionRow.conflict_version, 'Search Attributes conflict version')
      : 0n;
    const clusterRegistry = this.host.clusterSearchAttributesEnabled
      ? await this.host.workflowVisibility.listClusterCustomSearchAttributes()
      : { attributes: {}, conflictVersion: 0 };
    const attributeConflictVersion = workflowVisibilitySearchAttributeConflictVersion(
      attributeVersion,
      BigInt(clusterRegistry.conflictVersion),
    );
    const stateResult = await this.host.connection.execute(`SELECT index_version, attribute_conflict_version
      FROM ts_workflow_archived_visibility_sort_index_state WHERE namespace_id = ?`, [namespaceId]);
    const state = stateResult.rows[0] as {
      index_version?: unknown;
      attribute_conflict_version?: unknown;
    } | undefined;
    if (state && Number(state.index_version) >= ARCHIVED_VISIBILITY_SORT_INDEX_VERSION &&
      cassandraInt64(state.attribute_conflict_version, 'archived Visibility index attribute version') === attributeConflictVersion) {
      return;
    }
    await this.host.workflowVisibility.withVisibilitySortIndexMutationLock(
      namespaceIdValue,
      assertLockHeld => this.ensureArchivedVisibilitySortIndexInitializedWhileLocked(
        namespaceId, namespaceIdValue, assertLockHeld,
      ),
    );
  }

  private async ensureArchivedVisibilitySortIndexInitializedWhileLocked(
    namespaceId: types.Uuid,
    namespaceIdValue: string,
    assertLockHeld: () => void,
  ): Promise<void> {
    assertLockHeld();
    const attributeVersionResult = await this.host.connection.execute(`SELECT conflict_version
      FROM ts_custom_search_attributes_by_namespace WHERE namespace_id = ?`, [namespaceId]);
    const attributeVersionRow = attributeVersionResult.rows[0] as { conflict_version?: unknown } | undefined;
    const attributeVersion = attributeVersionRow
      ? cassandraInt64(attributeVersionRow.conflict_version, 'Search Attributes conflict version')
      : 0n;
    const clusterRegistry = this.host.clusterSearchAttributesEnabled
      ? await this.host.workflowVisibility.listClusterCustomSearchAttributes()
      : { attributes: {}, conflictVersion: 0 };
    const attributeConflictVersion = workflowVisibilitySearchAttributeConflictVersion(
      attributeVersion,
      BigInt(clusterRegistry.conflictVersion),
    );
    const stateResult = await this.host.connection.execute(`SELECT index_version, attribute_conflict_version
      FROM ts_workflow_archived_visibility_sort_index_state WHERE namespace_id = ?`, [namespaceId]);
    const state = stateResult.rows[0] as {
      index_version?: unknown;
      attribute_conflict_version?: unknown;
    } | undefined;
    if (state && Number(state.index_version) >= ARCHIVED_VISIBILITY_SORT_INDEX_VERSION &&
      cassandraInt64(state.attribute_conflict_version, 'archived Visibility index attribute version') === attributeConflictVersion) {
      return;
    }

    const customTypes = await this.host.listCustomSearchAttributes(namespaceIdValue);
    const attributeTypes = sortableVisibilityAttributeTypes(customTypes);
    try {
      await this.forEachArchivedWorkflowPayloadLegacy(namespaceIdValue, true, async item => {
        assertLockHeld();
        const indexStatement = archivedWorkflowKeyIndexInsertStatement(item.key);
        await this.host.connection.execute(indexStatement.query, indexStatement.parameters ?? []);
        if (item.payload.complete) {
          await this.host.workflowVisibility.projectArchivedVisibilitySortIndex(
            item.key, item.payload.document, customTypes, false,
          );
        }
      });
      await this.host.workflowVisibility.removeLegacyKeywordVisibilitySortIndexEntries(
        namespaceIdValue, 1, attributeTypes, assertLockHeld,
      );
    } finally {
      if (Object.keys(customTypes).length) {
        await this.host.workflowVisibility.removeObsoleteVisibilitySortIndexEntriesWhileLocked(
          namespaceIdValue, customTypes, assertLockHeld,
        );
      }
    }

    for (let attempt = 0; attempt < 32; attempt += 1) {
      assertLockHeld();
      const selected = await this.host.connection.execute(`SELECT index_version, attribute_conflict_version
        FROM ts_workflow_archived_visibility_sort_index_state WHERE namespace_id = ?`, [namespaceId]);
      const current = selected.rows[0] as {
        index_version?: unknown;
        attribute_conflict_version?: unknown;
      } | undefined;
      if (!current) {
        const inserted = await this.host.connection.execute(`INSERT INTO ts_workflow_archived_visibility_sort_index_state(
            namespace_id, index_version, attribute_conflict_version
          ) VALUES (?, ?, ?) IF NOT EXISTS`, [
          namespaceId,
          ARCHIVED_VISIBILITY_SORT_INDEX_VERSION,
          attributeConflictVersion,
        ], this.host.connection.conditionalOptions());
        if (inserted.wasApplied()) return;
        continue;
      }
      const currentVersion = Number(current.index_version);
      const currentAttributeVersion = cassandraInt64(
        current.attribute_conflict_version, 'archived Visibility index attribute version',
      );
      if (!Number.isSafeInteger(currentVersion) || currentVersion < 0) {
        throw new TypeError('Cassandra archived Visibility index version is invalid');
      }
      if (currentVersion >= ARCHIVED_VISIBILITY_SORT_INDEX_VERSION &&
        currentAttributeVersion === attributeConflictVersion) return;
      const updated = await this.host.connection.execute(`UPDATE ts_workflow_archived_visibility_sort_index_state
          SET index_version = ?, attribute_conflict_version = ? WHERE namespace_id = ?
            IF index_version = ? AND attribute_conflict_version = ?`, [
        ARCHIVED_VISIBILITY_SORT_INDEX_VERSION,
        attributeConflictVersion,
        namespaceId,
        current.index_version,
        current.attribute_conflict_version,
      ], this.host.connection.conditionalOptions());
      if (updated.wasApplied()) return;
    }
    throw new Error(`Cassandra archived Visibility index state for ${namespaceIdValue} changed too often`);
  }

  private async readArchivedVisibilitySortIndexDocument(
    candidate: WorkflowVisibilitySortIndexCandidate,
    order: WorkflowVisibilityAttributeOrder,
  ): Promise<WorkflowVisibilityDocument | undefined> {
    if (candidate.deleted) return undefined;
    const key = {
      namespaceId: candidate.namespaceId,
      workflowId: candidate.workflowId,
      runId: candidate.runId,
    };
    const payload = await this.getArchivedWorkflowPayload(key);
    if (!payload?.complete || BigInt(payload.workflow.nextEventId) < candidate.revision) return undefined;
    const document = payload.document;
    if (document.namespaceId !== key.namespaceId || document.workflowId !== key.workflowId ||
      document.runId !== key.runId || visibilitySortIndexKey(
        workflowVisibilityOrderValue(document, order), order.attributeType,
      ) !== candidate.sortValue) return undefined;
    return document;
  }

  async countArchivedWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    let count = 0;
    await this.forEachArchivedWorkflowPayload(namespaceId, false, item => {
      if (workflowVisibilityMatchesFilter(item.payload.document, namespaceId, filter)) count += 1;
    });
    return count;
  }

  async getArchivedWorkflowPayload(key: WorkflowKey): Promise<CassandraArchivedWorkflowPayload | undefined> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const result = await this.host.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    archivedWorkflowRowKey(shardId, key, archivedWorkflowRowType, 0n));
    const row = result.rows[0] as { task_data?: unknown; task_encoding?: unknown } | undefined;
    return row ? decodeCassandraArchivedWorkflowPayload(row.task_data, row.task_encoding) : undefined;
  }

  async removeArchivedWorkflowSortIndex(
    key: WorkflowKey,
    payload: CassandraArchivedWorkflowPayload,
  ): Promise<void> {
    const customTypes = {
      ...(payload.indexedAttributeTypes ?? {}),
      ...Object.fromEntries(payload.document.visibilitySearchAttributes.map(attribute => [attribute.name, attribute.type])),
      ...await this.host.listCustomSearchAttributes(key.namespaceId),
    };
    await this.host.workflowVisibility.deleteArchivedVisibilitySortIndex(key, payload.document, customTypes);
  }

  async removeArchivedWorkflowKeyIndex(key: WorkflowKey): Promise<void> {
    const statement = archivedWorkflowKeyIndexDeleteStatement(key);
    await this.host.connection.execute(statement.query, statement.parameters ?? []);
  }

  async forEachArchivedWorkflowPayload(
    namespaceId: string,
    includeIncomplete: boolean,
    operation: (item: { key: WorkflowKey; payload: CassandraArchivedWorkflowPayload }) => void | boolean | Promise<void | boolean>,
  ): Promise<void> {
    await this.ensureArchivedVisibilitySortIndexInitialized(namespaceId);
    const normalizedNamespaceId = types.Uuid.fromString(namespaceId);
    for (let bucket = 0; bucket < 16; bucket += 1) {
      let pageState: Buffer | undefined;
      do {
        const page = await this.host.connection.execute(`SELECT workflow_id, run_id
          FROM ts_workflow_archived_keys_by_namespace_bucket WHERE namespace_id = ? AND bucket = ?`, [
          normalizedNamespaceId, bucket,
        ], {
          fetchSize: 200,
          ...(pageState ? { pageState } : {}),
        });
        for (const row of page.rows) {
          if (typeof row.workflow_id !== 'string' || row.workflow_id.length === 0 || row.run_id === undefined) {
            throw new TypeError('Cassandra archived workflow key index row is invalid');
          }
          const key = {
            namespaceId: normalizedNamespaceId.toString(),
            workflowId: row.workflow_id,
            runId: types.Uuid.fromString(String(row.run_id)).toString(),
          };
          const payload = await this.getArchivedWorkflowPayload(key);
          if (payload && (payload.complete || includeIncomplete) && await operation({ key, payload }) === false) return;
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
    }
  }

  private async forEachArchivedWorkflowPayloadLegacy(
    namespaceId: string,
    includeIncomplete: boolean,
    operation: (item: { key: WorkflowKey; payload: CassandraArchivedWorkflowPayload }) => void | Promise<void>,
  ): Promise<void> {
    const normalizedNamespaceId = types.Uuid.fromString(namespaceId).toString();
    const readShard = async (shardId: number): Promise<void> => {
      let pageState: Buffer | undefined;
      do {
        const page = await this.host.connection.execute(`SELECT namespace_id, workflow_id, run_id, task_data, task_encoding
          FROM executions WHERE shard_id = ? AND type = ?`, [shardId, archivedWorkflowRowType], {
          fetchSize: 200,
          ...(pageState ? { pageState } : {}),
        });
        for (const value of page.rows as unknown as Array<Record<string, unknown>>) {
          if (value.namespace_id === undefined || String(value.namespace_id) !== normalizedNamespaceId ||
            typeof value.workflow_id !== 'string' || value.run_id === undefined) continue;
          const key = {
            namespaceId,
            workflowId: value.workflow_id,
            runId: types.Uuid.fromString(String(value.run_id)).toString(),
          };
          const payload = decodeCassandraArchivedWorkflowPayload(value.task_data, value.task_encoding);
          if (payload.complete || includeIncomplete) await operation({ key, payload });
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
    };
    for (let start = 1; start <= this.host.historyShardCount; start += 8) {
      const shardIds = Array.from({ length: Math.min(8, this.host.historyShardCount - start + 1) }, (_, index) => start + index);
      await Promise.all(shardIds.map(readShard));
    }
  }

  private async readArchivedWorkflowHistory(
    key: WorkflowKey,
    payload: CassandraArchivedWorkflowPayload,
  ): Promise<Uint8Array[]> {
    const events: Uint8Array[] = [];
    while (events.length < payload.eventCount) {
      const next = await this.readArchivedWorkflowHistoryPage(key, payload, events.length, Math.min(1000, payload.eventCount - events.length));
      if (next.length === 0) throw new Error(`Cassandra archived workflow ${key.workflowId} History is incomplete`);
      events.push(...next);
    }
    return events;
  }

  private async readArchivedWorkflowHistoryPage(
    key: WorkflowKey,
    payload: CassandraArchivedWorkflowPayload,
    afterEventId: number,
    pageSize: number,
  ): Promise<Uint8Array[]> {
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0 ||
      !Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > maximumHistoryPageFetchSize) {
      throw new RangeError('Cassandra archived History page request is invalid');
    }
    if (afterEventId >= payload.eventCount) return [];
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const result = await this.host.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id > ? LIMIT ?`, [
      ...archivedWorkflowRowKey(shardId, key, archivedWorkflowEventRowType, BigInt(afterEventId)),
      pageSize,
    ]);
    const rows = result.rows as unknown as Array<Record<string, unknown>>;
    const events: Uint8Array[] = [];
    for (let index = 0; index < rows.length; index += 1) {
      const row = rows[index]!;
      if (!(row.task_data instanceof Uint8Array) || row.task_encoding !== 'binary/plain') {
        throw new TypeError('Cassandra archived History event has an invalid encoding or payload');
      }
      const eventId = cassandraInt64(row.task_id, 'archived History event ID');
      const expected = BigInt(afterEventId + index + 1);
      if (eventId !== expected) throw new Error(`Cassandra archived workflow ${key.workflowId} History is missing event ${expected}`);
      const event = temporal.api.history.v1.HistoryEvent.decode(row.task_data);
      if (cassandraInt64(event.eventId, 'archived History event ID') !== eventId) {
        throw new TypeError('Cassandra archived History event ID does not match its row');
      }
      events.push(Uint8Array.from(row.task_data));
    }
    return events;
  }

  async readArchivedWorkflowHistoryPageForKey(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
  ): Promise<Uint8Array[]> {
    const payload = await this.getArchivedWorkflowPayload(key);
    if (!payload?.complete) return [];
    return this.readArchivedWorkflowHistoryPage(key, payload, afterEventId, pageSize);
  }

  async archiveWorkflowForDeletion(key: WorkflowKey): Promise<void> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    const workflow = await this.host.getWorkflowRecord({ ...key, shardId });
    if (!workflow || workflow.status === 'running' || workflow.status === 'paused') return;
    const existing = await this.getArchivedWorkflowPayload(key);
    if (existing?.complete) {
      const customTypes = await this.host.listCustomSearchAttributes(key.namespaceId);
      const indexStatement = archivedWorkflowKeyIndexInsertStatement(key);
      await this.host.connection.execute(indexStatement.query, indexStatement.parameters ?? []);
      await this.host.workflowVisibility.projectArchivedVisibilitySortIndex(key, existing.document, customTypes);
      return;
    }
    const eventCount = workflow.nextEventId - 1;
    const currentVersionHistory = workflow.historyVersionHistories?.histories[
      workflow.historyVersionHistories.currentVersionHistoryIndex
    ];
    const persistedTailEventId = currentVersionHistory?.items.at(-1)?.eventId;
    if (!Number.isSafeInteger(eventCount) || eventCount < 1 || persistedTailEventId === undefined ||
      persistedTailEventId !== BigInt(eventCount)) {
      throw new Error(`Cassandra workflow ${key.workflowId} History has an invalid event count for archival`);
    }
    const customTypes = await this.host.listCustomSearchAttributes(key.namespaceId);
    const documentBuilder = new WorkflowVisibilityHistoryDocumentBuilder(customTypes);
    const archivedAt = workflow.closeTime ?? workflow.startTime;
    if (!Number.isSafeInteger(archivedAt) || archivedAt < 0) {
      throw new RangeError('Cassandra archived workflow timestamp is invalid');
    }
    const metadata = (complete: boolean, document: WorkflowVisibilityDocument): CassandraArchivedWorkflowPayload => ({
      formatVersion: 1,
      complete,
      archivedAt,
      eventCount,
      workflow,
      document,
      indexedAttributeTypes: customTypes,
    });
    const metadataStatement = (payload: CassandraArchivedWorkflowPayload): CassandraStatement => ({
      query: `INSERT INTO executions(
          shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      parameters: [
        ...archivedWorkflowRowKey(shardId, key, archivedWorkflowRowType, 0n),
        Buffer.from(JSON.stringify(payload), 'utf8'),
        'json/plain',
      ],
    });
    const indexStatement = archivedWorkflowKeyIndexInsertStatement(key);
    await this.host.connection.execute(indexStatement.query, indexStatement.parameters ?? []);
    let metadataStarted = false;
    let afterEventId = 0;
    while (afterEventId < eventCount) {
      const historyPage = await this.host.readWorkflowHistoryPage(
        key, afterEventId, Math.min(1_000, eventCount - afterEventId),
      );
      if (historyPage.length === 0) {
        throw new Error(`Cassandra workflow ${key.workflowId} History ended before event ${afterEventId + 1}`);
      }
      const statements: CassandraStatement[] = [];
      for (let index = 0; index < historyPage.length; index += 1) {
        const eventData = historyPage[index]!;
        const eventId = cassandraInt64(
          temporal.api.history.v1.HistoryEvent.decode(eventData).eventId,
          'History event ID',
        );
        const expectedEventId = BigInt(afterEventId + index + 1);
        if (eventId !== expectedEventId) {
          throw new Error(`Cassandra workflow ${key.workflowId} History ended before event ${expectedEventId}`);
        }
        documentBuilder.appendEvent(eventData);
        statements.push({
          query: `INSERT INTO executions(
              shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          parameters: [
            ...archivedWorkflowRowKey(shardId, key, archivedWorkflowEventRowType, eventId),
            Buffer.from(eventData),
            'binary/plain',
          ],
        });
      }
      if (!metadataStarted) {
        const incomplete = metadata(false, documentBuilder.build(workflow));
        const created = await commitCassandraHistoryShardBatch(
          this.host.connection, shardId, rangeId, [metadataStatement(incomplete)],
        );
        if (!created) throw new HistoryShardOwnershipLostError(shardId);
        metadataStarted = true;
      }
      for (let index = 0; index < statements.length; index += 100) {
        const stored = await commitCassandraHistoryShardBatch(
          this.host.connection, shardId, rangeId, statements.slice(index, index + 100),
        );
        if (!stored) throw new HistoryShardOwnershipLostError(shardId);
      }
      afterEventId += historyPage.length;
    }
    if (!metadataStarted || afterEventId !== eventCount) {
      throw new Error(`Cassandra workflow ${key.workflowId} History is incomplete for archival`);
    }
    const document = documentBuilder.build(workflow);
    const completed = await commitCassandraHistoryShardBatch(
      this.host.connection, shardId, rangeId, [metadataStatement(metadata(true, document))],
    );
    if (!completed) throw new HistoryShardOwnershipLostError(shardId);
    await this.host.workflowVisibility.projectArchivedVisibilitySortIndex(key, document, customTypes);
  }
}
