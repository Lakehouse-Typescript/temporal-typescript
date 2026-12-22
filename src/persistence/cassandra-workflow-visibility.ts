import { randomUUID } from 'node:crypto';
import { types } from 'cassandra-driver';
import { forEachConcurrent } from '../async-concurrency.js';
import { parseCassandraUuid, requireCassandraShardId } from './cassandra-shared.js';
import type {
  VisibilityQueryExpression,
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowRecord,
  WorkflowSortValue,
  WorkflowStatus,
} from '../domain.js';
import { decodeHistoryEvent } from '../history/events.js';
import {
  DEFAULT_MAX_AUTO_RESET_POINTS,
  DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  workflowVersioningSearchAttributesFromHistory,
} from '../history/workflow-versioning-search-attributes.js';
import {
  isSupportedSearchAttributeType,
  isValidCustomSearchAttributeDefinition,
  systemSearchAttributes,
} from '../search-attributes.js';
import { temporal } from '../temporal-proto.js';
import { parseDateTimeString } from '../datetime.js';
import { isVisibilityMembershipType, negateVisibilityQueryExpression, tokenizeText } from '../visibility-query.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { leaseRefreshIntervalMs } from '../timers.js';
import type { CassandraDecodedWorkflowRecord } from './cassandra-workflow-record-codec.js';
import type {
  StaleStickyWorkflowTaskPage,
  WorkflowVisibilityProjectionClaimResult,
  WorkflowVisibilityProjectionOutboxItem,
} from './store.js';
import {
  workflowVisibilityDocument,
  type WorkflowSearchAttributeValueRow,
  type WorkflowVisibilityDocument,
} from './workflow-visibility.js';
import { CassandraRowType } from './cassandra-row-types.js';
import { assertSearchAttributeTypeLimits } from '../search-attributes.js';
import { compareVisibilityStrings } from '../visibility-order.js';

const indexedValueType = temporal.api.enums.v1.IndexedValueType;
const getAttributesQuery = `SELECT attributes_json, conflict_version FROM ts_custom_search_attributes_by_namespace
  WHERE namespace_id = ?`;
const getClusterAttributesQuery = `SELECT attributes_json, conflict_version FROM ts_custom_search_attributes_by_cluster
  WHERE cluster_id = ?`;
const clusterSearchAttributeRegistryId = 'global';
// Projection items are keyed by the Workflow key and record revision under their own row type. The
// shard's sentinel lane under the legacy type holds the backfill marker (task ID 0) and items written
// before the per-Workflow layout existed, which are still claimed, retried and completed.
const visibilityOutboxRowType = CassandraRowType.visibilityOutboxV2;
const legacyVisibilityOutboxRowType = CassandraRowType.visibilityOutbox;
const visibilityOutboxNamespaceId = types.Uuid.fromString('10000000-a000-f000-f000-000000000000');
const visibilityOutboxWorkflowId = '__typescript_visibility_projection_outbox__';
const visibilityOutboxRunId = types.Uuid.fromString('30000000-a000-f000-f000-000000000000');
const visibilityOutboxTime = new Date(Date.UTC(2000, 0, 1));
const visibilityOutboxEncoding = 'json';
const visibilityIndexBucketCount = 64;
const stickyQueuePageBucketCount = 8;
const visibilitySortIndexBucketCount = 16;
const visibilitySortIndexMutationLeaseMs = 30_000;
const visibilitySortIndexMutationWaitMs = 60_000;
const visibilityIndexUpdateAttempts = 32;
const visibilitySortIndexVersion = 4;
const visibilitySortIndexKeywordPrefix =
  `v${String(visibilitySortIndexVersion).padStart(8, '0')}:`;
const visibilitySortIndexKeywordPrefixEnd =
  `v${String(visibilitySortIndexVersion + 1).padStart(8, '0')}:`;
const visibilitySortIndexNullValue = 'g';
const workflowVisibilitySortDataset = 0;
const archivedWorkflowVisibilitySortDataset = 1;

interface VisibilityProjectionPayload {
  formatVersion: 1;
  kind?: 'initialized';
  namespaceId?: string;
  workflowId?: string;
  runId?: string;
  revision: number;
  availableAt: number;
  attempts: number;
  leaseUntil?: number;
  lastError?: string;
}

interface VisibilityProjectionRow {
  task_id: unknown;
  task_data: unknown;
  task_encoding: unknown;
}

interface ParsedVisibilityProjection {
  taskId: bigint;
  payloadBytes: Buffer;
  payload: VisibilityProjectionPayload;
  /** The row's full primary key: a per-Workflow item or the shard's legacy sentinel lane. */
  rowKey: unknown[];
}

interface StickyQueueWorkflowPageCursor {
  formatVersion: 1;
  namespaceId: string;
  queueName: string;
  queueKind: 0 | 1;
  pageSize: number;
  nextBucket: number;
  pageStates: Array<string | null | false>;
}

function encodeStickyQueueWorkflowPageCursor(cursor: StickyQueueWorkflowPageCursor): string {
  return Buffer.from(JSON.stringify(cursor), 'utf8').toString('base64url');
}

function decodeStickyQueueWorkflowPageCursor(
  token: string | undefined,
  namespaceId: string,
  queueName: string,
  queueKind: 0 | 1,
  pageSize: number,
): StickyQueueWorkflowPageCursor {
  if (token === undefined) {
    return {
      formatVersion: 1,
      namespaceId,
      queueName,
      queueKind,
      pageSize,
      nextBucket: 0,
      pageStates: Array.from({ length: visibilityIndexBucketCount }, () => null),
    };
  }
  let value: unknown;
  try {
    const decoded = Buffer.from(token, 'base64url');
    if (!token || decoded.toString('base64url') !== token) throw new TypeError();
    value = JSON.parse(decoded.toString('utf8')) as unknown;
  } catch {
    throw new TypeError('Cassandra sticky queue page token is invalid');
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Cassandra sticky queue page token is invalid');
  }
  const cursor = value as Record<string, unknown>;
  const pageStates = cursor.pageStates;
  if (cursor.formatVersion !== 1 || cursor.namespaceId !== namespaceId || cursor.queueName !== queueName ||
    cursor.queueKind !== queueKind || cursor.pageSize !== pageSize || !Number.isSafeInteger(cursor.nextBucket) ||
    Number(cursor.nextBucket) < 0 || Number(cursor.nextBucket) >= visibilityIndexBucketCount ||
    Number(cursor.nextBucket) % stickyQueuePageBucketCount !== 0 || !Array.isArray(pageStates) ||
    pageStates.length !== visibilityIndexBucketCount || pageStates.some(state => state !== null && state !== false &&
      (typeof state !== 'string' || !/^(?:[0-9a-f]{2})+$/i.test(state)))) {
    throw new TypeError('Cassandra sticky queue page token is invalid');
  }
  return {
    formatVersion: 1,
    namespaceId,
    queueName,
    queueKind,
    pageSize,
    nextBucket: Number(cursor.nextBucket),
    pageStates: pageStates as Array<string | null | false>,
  };
}

/** A row of the shard's legacy sentinel lane: the backfill marker (task ID 0) or a legacy item. */
function legacyVisibilityOutboxKey(shardId: number, taskId: bigint): unknown[] {
  return [
    shardId,
    legacyVisibilityOutboxRowType,
    visibilityOutboxNamespaceId,
    visibilityOutboxWorkflowId,
    visibilityOutboxRunId,
    visibilityOutboxTime,
    cassandraInt64(taskId, 'visibility projection task ID'),
  ];
}

/** The projection item of one Workflow revision. */
function visibilityOutboxKey(shardId: number, key: WorkflowKey, revision: number): unknown[] {
  return [
    shardId,
    visibilityOutboxRowType,
    uuid(key.namespaceId),
    key.workflowId,
    uuid(key.runId),
    visibilityOutboxTime,
    cassandraInt64(revision, 'visibility projection task ID'),
  ];
}

function visibilityOutboxPayloadBytes(payload: VisibilityProjectionPayload): Buffer {
  return Buffer.from(JSON.stringify(payload), 'utf8');
}

function parseVisibilityProjectionRow(
  row: VisibilityProjectionRow,
  rowKey: (taskId: bigint, payload: VisibilityProjectionPayload) => unknown[],
): ParsedVisibilityProjection {
  if (row.task_encoding !== visibilityOutboxEncoding || !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra Visibility projection outbox row has an invalid encoding or payload');
  }
  const taskId = cassandraInt64(row.task_id, 'visibility projection task ID');
  const payloadBytes = Buffer.from(row.task_data);
  let decoded: unknown;
  try {
    decoded = JSON.parse(payloadBytes.toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Visibility projection outbox payload is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Visibility projection outbox payload is invalid');
  }
  const payload = decoded as VisibilityProjectionPayload;
  if (payload.formatVersion !== 1 || !Number.isSafeInteger(payload.revision) || payload.revision < 0 ||
    !Number.isSafeInteger(payload.availableAt) || payload.availableAt < 0 ||
    !Number.isSafeInteger(payload.attempts) || payload.attempts < 0 ||
    (taskId === 0n && payload.kind !== 'initialized') ||
    (taskId > 0n && (taskId > BigInt(Number.MAX_SAFE_INTEGER) || payload.kind !== undefined ||
      payload.revision !== Number(taskId) ||
      typeof payload.namespaceId !== 'string' || typeof payload.workflowId !== 'string' ||
      typeof payload.runId !== 'string'))) {
    throw new TypeError('Cassandra Visibility projection outbox payload does not match its row key');
  }
  if (taskId < 0n) throw new RangeError('Cassandra Visibility projection task ID must be non-negative');
  if (taskId > 0n) {
    uuid(payload.namespaceId!);
    uuid(payload.runId!);
    if (!payload.workflowId) throw new TypeError('Cassandra Visibility projection workflow ID must not be empty');
    if (payload.leaseUntil !== undefined && (!Number.isSafeInteger(payload.leaseUntil) || payload.leaseUntil < 0)) {
      throw new TypeError('Cassandra Visibility projection lease is invalid');
    }
  }
  return { taskId, payloadBytes, payload, rowKey: rowKey(taskId, payload) };
}

/** Parses a per-Workflow item, whose row key must name the Workflow in its payload. */
function parseVisibilityProjectionItem(shardId: number, row: VisibilityProjectionRow & {
  namespace_id: unknown;
  workflow_id: unknown;
  run_id: unknown;
}): ParsedVisibilityProjection {
  const parsed = parseVisibilityProjectionRow(row, (taskId, payload) => taskId === 0n
    ? [] : visibilityOutboxKey(shardId, payload as WorkflowKey, payload.revision));
  if (parsed.taskId === 0n || String(row.namespace_id) !== parsed.payload.namespaceId ||
    row.workflow_id !== parsed.payload.workflowId || String(row.run_id) !== parsed.payload.runId) {
    throw new TypeError('Cassandra Visibility projection outbox payload does not match its row key');
  }
  return parsed;
}

function parseLegacyVisibilityProjectionRow(shardId: number, row: VisibilityProjectionRow): ParsedVisibilityProjection {
  return parseVisibilityProjectionRow(row, taskId => legacyVisibilityOutboxKey(shardId, taskId));
}

interface CustomSearchAttributesRow {
  attributes_json: unknown;
  conflict_version: unknown;
}

interface WorkflowVisibilityIndexRow {
  namespace_id: unknown;
  bucket: unknown;
  workflow_id: unknown;
  run_id: unknown;
  revision: unknown;
  deleted: unknown;
  document_json: unknown;
}

interface WorkflowVisibilitySortIndexRow {
  namespace_id: unknown;
  dataset: unknown;
  bucket: unknown;
  workflow_id: unknown;
  run_id: unknown;
  revision: unknown;
  deleted: unknown;
  sort_value: unknown;
}

interface WorkflowVisibilitySortIndexStateRow {
  index_version: unknown;
  attribute_conflict_version: unknown;
}

interface WorkflowVisibilitySortIndexLockRow {
  lock_owner: unknown;
  lease_until: unknown;
}

export interface WorkflowVisibilityAttributeOrder {
  attributeName: string;
  attributeType: number;
  direction: 'ASC' | 'DESC';
}

export interface WorkflowVisibilitySortIndexCandidate {
  namespaceId: string;
  workflowId: string;
  runId: string;
  sortValue: string;
  revision: bigint;
  deleted: boolean;
}

interface WorkflowStickyQueueIndexRow {
  workflow_id: unknown;
  run_id: unknown;
  revision: unknown;
  deleted: unknown;
  workflow_record_json: unknown;
}

interface WorkflowStickyQueueIndexEntry {
  queueKind: 0 | 1;
  queueName: string;
}

function uuid(value: string): types.Uuid {
  return parseCassandraUuid(value, 'Cassandra Search Attributes namespace ID must be a UUID');
}

function visibilityBucket(key: WorkflowKey): number {
  const value = `${key.workflowId}\0${key.runId}`;
  let hash = 2_166_136_261;
  for (let index = 0; index < value.length; index += 1) {
    hash = Math.imul(hash ^ value.charCodeAt(index), 16_777_619);
  }
  return (hash >>> 0) % visibilityIndexBucketCount;
}

function indexedVisibilityDocument(row: WorkflowVisibilityIndexRow): WorkflowVisibilityDocument | undefined {
  const namespaceId = uuid(String(row.namespace_id ?? '')).toString();
  const workflowId = String(row.workflow_id ?? '');
  const runId = uuid(String(row.run_id ?? '')).toString();
  const revision = cassandraInt64(row.revision, 'visibility index revision');
  const deleted = row.deleted === true;
  if (!workflowId || revision < 1n || revision > BigInt(Number.MAX_SAFE_INTEGER) ||
    typeof row.document_json !== 'string' || deleted && row.document_json !== '') {
    throw new TypeError('Cassandra Workflow Visibility index row is invalid');
  }
  if (deleted) return undefined;
  let decoded: unknown;
  try {
    decoded = JSON.parse(row.document_json) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Workflow Visibility index document is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Workflow Visibility index document must be an object');
  }
  const document = decoded as Partial<WorkflowVisibilityDocument>;
  const statuses = new Set<WorkflowStatus>([
    'running', 'paused', 'completed', 'failed', 'canceled', 'terminated', 'continued-as-new', 'timed-out',
  ]);
  if (document.namespaceId !== namespaceId || document.workflowId !== workflowId || document.runId !== runId ||
    typeof document.workflowType !== 'string' || typeof document.taskQueue !== 'string' ||
    !statuses.has(document.status!) || !Number.isSafeInteger(document.nextEventId) || document.nextEventId! < 1 ||
    !Number.isSafeInteger(document.startTime) || document.startTime! < 0 ||
    document.closeTime !== null && (!Number.isSafeInteger(document.closeTime) || document.closeTime! < 0) ||
    !Array.isArray(document.visibilitySearchAttributes)) {
    throw new TypeError('Cassandra Workflow Visibility index document contains invalid fields');
  }
  return document as WorkflowVisibilityDocument;
}

function stickyQueueIndexEntries(document: WorkflowVisibilityDocument | undefined): WorkflowStickyQueueIndexEntry[] {
  if (!document?.stickyTaskQueue) return [];
  return [
    { queueKind: 0, queueName: document.taskQueue },
    { queueKind: 1, queueName: document.stickyTaskQueue },
  ];
}

function workflowRecordFromVisibilityDocument(document: WorkflowVisibilityDocument): WorkflowRecord {
  return {
    namespaceId: document.namespaceId,
    workflowId: document.workflowId,
    runId: document.runId,
    ...(document.historyShardId === undefined ? {} : { historyShardId: document.historyShardId }),
    workflowType: document.workflowType,
    taskQueue: document.taskQueue,
    stickyTaskQueue: document.stickyTaskQueue,
    stickyScheduleToStartTimeoutMs: document.stickyScheduleToStartTimeoutMs,
    status: document.status,
    nextEventId: document.nextEventId,
    startTime: document.startTime,
    ...(document.executionTime === undefined ? {} : { executionTime: document.executionTime }),
    closeTime: document.closeTime,
    ...(document.historySizeBytes === undefined ? {} : { historySizeBytes: document.historySizeBytes }),
    ...(document.stateTransitionCount === undefined ? {} : { stateTransitionCount: document.stateTransitionCount }),
    ...(document.workflowTaskAttemptsSinceLastSuccess === undefined ? {} : {
      workflowTaskAttemptsSinceLastSuccess: document.workflowTaskAttemptsSinceLastSuccess,
    }),
    ...(document.reportedProblems === undefined ? {} : { reportedProblems: document.reportedProblems }),
    ...(document.versioningRevisionNumber === undefined ? {} : {
      versioningRevisionNumber: document.versioningRevisionNumber,
    }),
    ...(document.versioningTransitionActive === undefined ? {} : {
      versioningTransitionActive: document.versioningTransitionActive,
    }),
    ...(document.versioningTransitionTarget === undefined ? {} : {
      versioningTransitionTarget: document.versioningTransitionTarget,
    }),
    ...(document.transientWorkflowTask === undefined ? {} : { transientWorkflowTask: document.transientWorkflowTask }),
  };
}

function workflowRecordFromStickyQueueIndex(
  row: WorkflowStickyQueueIndexRow,
  namespaceId: string,
  queueKind: 0 | 1,
  queueName: string,
): WorkflowRecord | undefined {
  const workflowId = String(row.workflow_id ?? '');
  const runId = uuid(String(row.run_id ?? '')).toString();
  const revision = cassandraInt64(row.revision, 'sticky queue index revision');
  if (!workflowId || revision < 0n || revision > BigInt(Number.MAX_SAFE_INTEGER) ||
    typeof row.workflow_record_json !== 'string' || row.deleted !== true && !row.workflow_record_json ||
    row.deleted === true && row.workflow_record_json !== '') {
    throw new TypeError('Cassandra Workflow sticky queue index row is invalid');
  }
  if (row.deleted === true) return undefined;
  let decoded: unknown;
  try {
    decoded = JSON.parse(row.workflow_record_json) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Workflow sticky queue index record is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Workflow sticky queue index record must be an object');
  }
  const record = decoded as Partial<WorkflowRecord>;
  const statuses = new Set<WorkflowStatus>([
    'running', 'paused', 'completed', 'failed', 'canceled', 'terminated', 'continued-as-new', 'timed-out',
  ]);
  if (record.namespaceId !== namespaceId || record.workflowId !== workflowId || record.runId !== runId ||
    typeof record.workflowType !== 'string' || typeof record.taskQueue !== 'string' ||
    typeof record.stickyTaskQueue !== 'string' || !record.stickyTaskQueue || !statuses.has(record.status!) ||
    !Number.isSafeInteger(record.nextEventId) || record.nextEventId! < 1 ||
    !Number.isSafeInteger(record.startTime) || record.startTime! < 0 ||
    record.closeTime !== null && (!Number.isSafeInteger(record.closeTime) || record.closeTime! < 0) ||
    (queueKind === 0 ? record.taskQueue : record.stickyTaskQueue) !== queueName) {
    throw new TypeError('Cassandra Workflow sticky queue index record contains invalid fields');
  }
  return record as WorkflowRecord;
}

export function workflowVisibilityOrderValue(
  document: WorkflowVisibilityDocument,
  order: NonNullable<WorkflowFilter['orderBy']>[number],
): unknown {
  const direct: Record<string, unknown> = {
    WorkflowId: document.workflowId,
    RunId: document.runId,
    WorkflowType: document.workflowType,
    TaskQueue: document.taskQueue,
    ExecutionStatus: document.executionStatus,
    StartTime: document.startTime,
    CloseTime: document.closeTime,
    ExecutionTime: document.executionTime,
    TemporalNamespaceDivision: document.temporalNamespaceDivision,
    ExecutionDuration: document.executionDurationNs,
    HistoryLength: document.historyLength,
    HistorySizeBytes: document.historySizeBytes,
    StateTransitionCount: document.stateTransitionCountForVisibility,
  };
  if (Object.hasOwn(direct, order.attributeName)) return direct[order.attributeName];
  const attribute = document.visibilitySearchAttributes.find(item => item.name === order.attributeName);
  if (!attribute) return undefined;
  if (order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL) return attribute.sortBool;
  if (order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
    order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
    order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) return attribute.sortNumber;
  return attribute.sortText;
}

function workflowVisibilityAttributeOrder(filter: WorkflowFilter): WorkflowVisibilityAttributeOrder {
  if (filter.orderBy?.length) return filter.orderBy[0]!;
  const attributeName = filter.visibilityQuerySpecified ? 'CloseTime' : 'StartTime';
  return {
    attributeName,
    attributeType: systemSearchAttributes[attributeName]!,
    direction: 'DESC',
  };
}

export function sortableVisibilityAttributeTypes(customTypes: Record<string, number>): Record<string, number> {
  const result = { ...systemSearchAttributes, ...customTypes };
  for (const [name, type] of Object.entries(result)) {
    if (type === temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_TEXT ||
      type === temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST) {
      delete result[name];
    }
  }
  return result;
}

export function visibilitySortIndexKey(value: unknown, type: number): string {
  if (value === null || value === undefined) {
    return type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD
      ? `${visibilitySortIndexKeywordPrefix}${visibilitySortIndexNullValue}`
      : visibilitySortIndexNullValue;
  }
  if (type === indexedValueType.INDEXED_VALUE_TYPE_BOOL) {
    if (typeof value !== 'boolean') throw new TypeError('Workflow visibility boolean sort value is invalid');
    return value ? '1' : '0';
  }
  if (type === indexedValueType.INDEXED_VALUE_TYPE_INT ||
    type === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
    type === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) {
    if (typeof value !== 'number' || !Number.isFinite(value)) {
      throw new TypeError('Workflow visibility numeric sort value is invalid');
    }
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeDoubleBE(Object.is(value, -0) ? 0 : value);
    if ((bytes[0]! & 0x80) !== 0) {
      for (let index = 0; index < bytes.length; index += 1) bytes[index] = bytes[index]! ^ 0xff;
    } else {
      bytes[0] = bytes[0]! ^ 0x80;
    }
    return bytes.toString('hex');
  }
  if (type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD) {
    if (typeof value !== 'string') throw new TypeError('Workflow visibility keyword sort value is invalid');
    return `${visibilitySortIndexKeywordPrefix}0${Buffer.from(value, 'utf8').toString('hex')}`;
  }
  throw new TypeError(`Workflow visibility sort type ${type} is not supported`);
}

export function workflowVisibilitySortIndexBucket(key: WorkflowKey): number {
  return visibilityBucket(key) % visibilitySortIndexBucketCount;
}

function scalarOrder(left: unknown, right: unknown): number {
  if (typeof left === 'number' && typeof right === 'number') return left < right ? -1 : left > right ? 1 : 0;
  if (typeof left === 'boolean' && typeof right === 'boolean') return Number(left) - Number(right);
  if (typeof left === 'string' && typeof right === 'string') return compareVisibilityStrings(left, right);
  const leftText = String(left);
  const rightText = String(right);
  return leftText < rightText ? -1 : leftText > rightText ? 1 : 0;
}

function orderedValue(left: unknown, right: unknown, direction: 'ASC' | 'DESC'): number {
  const leftMissing = left === undefined || left === null;
  const rightMissing = right === undefined || right === null;
  if (leftMissing || rightMissing) {
    if (leftMissing && rightMissing) return 0;
    const missingFirst = direction === 'DESC';
    return leftMissing === missingFirst ? -1 : 1;
  }
  const result = scalarOrder(left, right);
  return direction === 'ASC' ? result : -result;
}

export function workflowVisibilitySortValues(
  document: WorkflowVisibilityDocument,
  filter: WorkflowFilter,
  includeNamespaceTieBreaker: boolean,
): WorkflowSortValue[] {
  if (filter.orderBy?.length) {
    return [
      ...filter.orderBy.map((order): WorkflowSortValue => {
        const value = workflowVisibilityOrderValue(document, order);
        if (value === undefined || value === null) return null;
        if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return value;
        throw new TypeError('Workflow visibility sort value is not serializable');
      }),
      document.runId,
      ...(includeNamespaceTieBreaker ? [document.namespaceId] : []),
      document.workflowId,
    ];
  }
  if (filter.visibilityQuerySpecified) {
    return [document.closeTime, document.startTime, document.runId,
      ...(includeNamespaceTieBreaker ? [document.namespaceId] : []), document.workflowId];
  }
  return [document.startTime, document.workflowId,
    ...(includeNamespaceTieBreaker ? [document.namespaceId] : []), document.runId];
}

export function compareWorkflowVisibilitySortValues(
  left: readonly WorkflowSortValue[],
  right: readonly WorkflowSortValue[],
  filter: WorkflowFilter,
  includeNamespaceTieBreaker: boolean,
): number {
  let directions: Array<'ASC' | 'DESC'>;
  if (filter.orderBy?.length) {
    directions = [...filter.orderBy.map(order => order.direction), 'ASC',
      ...(includeNamespaceTieBreaker ? ['ASC' as const] : []), 'ASC'];
  } else if (filter.visibilityQuerySpecified) {
    directions = ['DESC', 'DESC', 'ASC', ...(includeNamespaceTieBreaker ? ['ASC' as const] : []), 'ASC'];
  } else {
    directions = ['DESC', 'ASC', ...(includeNamespaceTieBreaker ? ['ASC' as const] : []), 'ASC'];
  }
  if (left.length !== directions.length || right.length !== directions.length) {
    throw new TypeError('Workflow visibility cursor does not match the current sort order');
  }
  for (let index = 0; index < directions.length; index++) {
    const difference = index < (filter.orderBy?.length ?? (filter.visibilityQuerySpecified ? 2 : 1))
      ? orderedValue(left[index], right[index], directions[index]!)
      : scalarOrder(left[index], right[index]);
    if (difference) return difference;
  }
  return 0;
}

export function validateWorkflowVisibilityCursor(
  cursor: WorkflowListCursor,
  filter: WorkflowFilter,
  includeNamespaceTieBreaker: boolean,
): void {
  const sortValueCount = filter.orderBy?.length
    ? filter.orderBy.length + 2 + Number(includeNamespaceTieBreaker)
    : (filter.visibilityQuerySpecified ? 4 : 3) + Number(includeNamespaceTieBreaker);
  if (cursor.sortValues.length !== sortValueCount) {
    throw new TypeError('Workflow visibility cursor does not match the current sort order');
  }
}

export function compareWorkflowVisibilityCursor(
  document: WorkflowVisibilityDocument,
  cursor: WorkflowListCursor,
  filter: WorkflowFilter,
  includeNamespaceTieBreaker: boolean,
): number {
  validateWorkflowVisibilityCursor(cursor, filter, includeNamespaceTieBreaker);
  return compareWorkflowVisibilitySortValues(
    workflowVisibilitySortValues(document, filter, includeNamespaceTieBreaker),
    cursor.sortValues,
    filter,
    includeNamespaceTieBreaker,
  );
}

export function sortWorkflowVisibilityDocuments(
  documents: WorkflowVisibilityDocument[],
  filter: WorkflowFilter,
  includeNamespaceTieBreaker: boolean,
): WorkflowVisibilityDocument[] {
  return documents.sort((left, right) => {
    return compareWorkflowVisibilitySortValues(
      workflowVisibilitySortValues(left, filter, includeNamespaceTieBreaker),
      workflowVisibilitySortValues(right, filter, includeNamespaceTieBreaker),
      filter,
      includeNamespaceTieBreaker,
    );
  });
}

export function retainTopOrderedCandidate<T>(
  heap: T[],
  candidate: T,
  limit: number,
  compare: (left: T, right: T) => number,
): void {
  if (heap.length < limit) {
    let index = heap.length;
    heap.push(candidate);
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2);
      if (compare(heap[parent]!, candidate) >= 0) break;
      heap[index] = heap[parent]!;
      index = parent;
    }
    heap[index] = candidate;
    return;
  }
  if (compare(candidate, heap[0]!) >= 0) return;
  let index = 0;
  while (true) {
    const left = index * 2 + 1;
    if (left >= heap.length) break;
    const right = left + 1;
    const laterChild = right < heap.length && compare(heap[right]!, heap[left]!) > 0 ? right : left;
    if (compare(heap[laterChild]!, candidate) <= 0) break;
    heap[index] = heap[laterChild]!;
    index = laterChild;
  }
  heap[index] = candidate;
}

function positiveShardId(value: number): number {
  return requireCassandraShardId(value, 'Cassandra Visibility projection shard ID must be a positive Cassandra int');
}

function safeRevision(value: bigint | number): number {
  const revision = cassandraInt64(value, 'visibility projection revision');
  if (revision < 1n || revision > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new RangeError('Cassandra Visibility projection revision must be a positive safe integer');
  }
  return Number(revision);
}

function safeInteger(value: unknown, field: string): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result)) throw new RangeError(`Cassandra Search Attributes ${field} is invalid`);
  return result;
}

/**
 * The conflict version a local change stores, as the BigInt the driver requires for the bigint column.
 * Version 0 is a registry replicated from a cluster that had none (an empty registry), so it advances to 1.
 */
function nextConflictVersion(value: unknown): bigint {
  const current = safeInteger(value, 'conflict version');
  if (current < 0 || current >= Number.MAX_SAFE_INTEGER) {
    throw new RangeError('Cassandra Search Attributes conflict version cannot advance');
  }
  return BigInt(current + 1);
}

function customAttributes(row: CustomSearchAttributesRow | undefined): Record<string, number> {
  if (!row) return {};
  if (typeof row.attributes_json !== 'string') {
    throw new TypeError('Cassandra Search Attributes registry must contain JSON text');
  }
  let value: unknown;
  try {
    value = JSON.parse(row.attributes_json) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Search Attributes registry JSON is invalid', { cause: error });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Cassandra Search Attributes registry must be an object');
  }
  const result = Object.create(null) as Record<string, number>;
  for (const [name, type] of Object.entries(value)) {
    if (!name || !Number.isSafeInteger(type) || !isSupportedSearchAttributeType(Number(type))) {
      throw new TypeError('Cassandra Search Attributes registry contains an invalid entry');
    }
    result[name] = Number(type);
  }
  return result;
}

export function workflowVisibilitySearchAttributeConflictVersion(
  namespaceVersion: bigint,
  clusterVersion: bigint,
): bigint {
  if (namespaceVersion < 0n || clusterVersion < 0n) {
    throw new RangeError('Cassandra Search Attributes conflict versions must be non-negative');
  }
  const mask = (1n << 63n) - 1n;
  let hash = 1_469_598_103_934_665_603n;
  for (const version of [namespaceVersion, clusterVersion]) {
    let remaining = version;
    for (let byte = 0; byte < 8; byte += 1) {
      hash ^= remaining & 0xffn;
      hash = (hash * 1_099_511_628_211n) & mask;
      remaining >>= 8n;
    }
  }
  return hash;
}

export class CassandraWorkflowVisibilityStore {
  private readonly initializedOutboxRanges = new Map<number, bigint>();
  private clusterSearchAttributesEnabled = false;

  constructor(private readonly connection: CassandraConnection) {}

  setCustomSearchAttributesClusterScoped(enabled: boolean): void {
    this.clusterSearchAttributesEnabled = enabled;
  }

  async withVisibilitySortIndexMutationLock<T>(
    namespaceIdValue: string,
    operation: (assertLockHeld: () => void) => Promise<T>,
  ): Promise<T> {
    const namespaceId = uuid(namespaceIdValue);
    await this.connection.execute(`INSERT INTO ts_workflow_visibility_sort_index_locks_by_namespace(
        namespace_id, lock_owner, lease_until
      ) VALUES (?, '', 0) IF NOT EXISTS`, [namespaceId], this.connection.conditionalOptions());

    const owner = randomUUID();
    const waitUntil = Date.now() + visibilitySortIndexMutationWaitMs;
    let retryDelayMs = 25;
    let leaseUntil = 0;
    while (Date.now() < waitUntil) {
      const selected = await this.connection.execute(`SELECT lock_owner, lease_until
        FROM ts_workflow_visibility_sort_index_locks_by_namespace WHERE namespace_id = ?`, [namespaceId]);
      const current = selected.rows[0] as WorkflowVisibilitySortIndexLockRow | undefined;
      if (!current) throw new Error(`Cassandra Visibility sort-index lock for ${namespaceId} disappeared`);
      if (typeof current.lock_owner !== 'string') {
        throw new TypeError('Cassandra Visibility sort-index lock owner is invalid');
      }
      const currentLeaseUntil = cassandraInt64(current.lease_until, 'Visibility sort-index lock lease');
      if (currentLeaseUntil <= BigInt(Date.now())) {
        const requestedLeaseUntil = Date.now() + visibilitySortIndexMutationLeaseMs;
        const acquired = await this.connection.execute(`UPDATE ts_workflow_visibility_sort_index_locks_by_namespace
          SET lock_owner = ?, lease_until = ? WHERE namespace_id = ?
            IF lock_owner = ? AND lease_until = ?`, [
          owner,
          cassandraInt64(requestedLeaseUntil, 'Visibility sort-index lock lease'),
          namespaceId,
          current.lock_owner,
          cassandraInt64(currentLeaseUntil, 'Visibility sort-index lock lease'),
        ], this.connection.conditionalOptions());
        if (acquired.wasApplied()) {
          leaseUntil = requestedLeaseUntil;
          break;
        }
      }
      const jitterMs = Math.floor(Math.random() * 25);
      await new Promise(resolve => setTimeout(resolve, retryDelayMs + jitterMs));
      retryDelayMs = Math.min(250, retryDelayMs * 2);
    }
    if (!leaseUntil || leaseUntil <= Date.now()) {
      throw new Error(`Timed out acquiring the Cassandra Visibility sort-index lock for ${namespaceId}`);
    }

    let lostLock = false;
    let renewal = Promise.resolve();
    const renew = (): void => {
      renewal = renewal.then(async () => {
        if (lostLock) return;
        const nextLeaseUntil = Date.now() + visibilitySortIndexMutationLeaseMs;
        const result = await this.connection.execute(`UPDATE ts_workflow_visibility_sort_index_locks_by_namespace
          SET lease_until = ? WHERE namespace_id = ? IF lock_owner = ? AND lease_until = ?`, [
          cassandraInt64(nextLeaseUntil, 'Visibility sort-index lock lease'),
          namespaceId,
          owner,
          cassandraInt64(leaseUntil, 'Visibility sort-index lock lease'),
        ], this.connection.conditionalOptions());
        if (!result.wasApplied()) lostLock = true;
        else leaseUntil = nextLeaseUntil;
      }).catch(() => { lostLock = true; });
    };
    const renewalTimer = setInterval(renew, leaseRefreshIntervalMs(visibilitySortIndexMutationLeaseMs));
    renewalTimer.unref();
    const assertLockHeld = (): void => {
      if (lostLock || Date.now() >= leaseUntil) {
        throw new Error(`Cassandra Visibility sort-index lock for ${namespaceId} was lost`);
      }
    };
    try {
      const result = await operation(assertLockHeld);
      await renewal;
      assertLockHeld();
      return result;
    } finally {
      clearInterval(renewalTimer);
      await renewal;
      await this.connection.execute(`UPDATE ts_workflow_visibility_sort_index_locks_by_namespace
          SET lock_owner = '', lease_until = 0 WHERE namespace_id = ? IF lock_owner = ?`, [namespaceId, owner],
      this.connection.conditionalOptions()).catch(() => undefined);
    }
  }

  private async forEachVisibilityDocument(
    namespaceId: types.Uuid,
    operation: (document: WorkflowVisibilityDocument, revision: bigint) => Promise<void>,
  ): Promise<void> {
    const readBucket = async (bucket: number): Promise<void> => {
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT namespace_id, bucket, workflow_id, run_id,
            revision, deleted, document_json FROM ts_workflow_visibility_by_namespace_bucket
          WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket], {
          fetchSize: 200,
          ...(pageState ? { pageState } : {}),
        });
        await forEachConcurrent(page.rows, 4, async row => {
          const indexedRow = row as unknown as WorkflowVisibilityIndexRow;
          const document = indexedVisibilityDocument(indexedRow);
          if (document) await operation(document, cassandraInt64(indexedRow.revision, 'visibility index revision'));
        });
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
    };
    for (let start = 0; start < visibilityIndexBucketCount; start += 8) {
      const buckets = Array.from({ length: Math.min(8, visibilityIndexBucketCount - start) }, (_, index) => start + index);
      await Promise.all(buckets.map(readBucket));
    }
  }

  private async forEachVisibilityDocumentAcrossNamespaces(
    namespaceIds: readonly string[],
    operation: (document: WorkflowVisibilityDocument, revision: bigint) => Promise<void>,
  ): Promise<void> {
    const uniqueNamespaceIds = [...new Set(namespaceIds)];
    for (let start = 0; start < uniqueNamespaceIds.length; start += 8) {
      const page = uniqueNamespaceIds.slice(start, start + 8);
      await Promise.all(page.map(namespaceId =>
        this.forEachVisibilityDocument(uuid(namespaceId), operation)));
    }
  }

  private async writeVisibilitySortIndexEntry(
    key: WorkflowKey,
    dataset: 0 | 1,
    order: WorkflowVisibilityAttributeOrder,
    sortValue: string,
    revision: bigint,
    deleted: boolean,
  ): Promise<void> {
    const namespaceId = uuid(key.namespaceId);
    const runId = uuid(key.runId);
    const bucket = workflowVisibilitySortIndexBucket(key);
    const rowKey = [namespaceId, dataset, order.attributeName, order.attributeType, bucket, sortValue, key.workflowId, runId];
    for (let attempt = 0; attempt < visibilityIndexUpdateAttempts; attempt += 1) {
      const selected = await this.connection.execute(`SELECT revision FROM ts_workflow_visibility_sort_by_attribute_bucket_v2
        WHERE namespace_id = ? AND dataset = ? AND attribute_name = ? AND attribute_type = ? AND bucket = ?
          AND sort_value = ? AND workflow_id = ? AND run_id = ?`, rowKey);
      const current = selected.rows[0] as { revision?: unknown } | undefined;
      if (current) {
        const currentRevision = cassandraInt64(current.revision, 'visibility sort index revision');
        if (currentRevision >= revision) return;
        const updated = await this.connection.execute(`UPDATE ts_workflow_visibility_sort_by_attribute_bucket_v2
          SET revision = ?, deleted = ?
          WHERE namespace_id = ? AND dataset = ? AND attribute_name = ? AND attribute_type = ? AND bucket = ?
            AND sort_value = ? AND workflow_id = ? AND run_id = ? IF revision = ?`, [
          cassandraInt64(revision, 'visibility sort index revision'), deleted,
          ...rowKey, current.revision,
        ], this.connection.conditionalOptions());
        if (updated.wasApplied()) return;
        continue;
      }
      const inserted = await this.connection.execute(`INSERT INTO ts_workflow_visibility_sort_by_attribute_bucket_v2(
          namespace_id, dataset, attribute_name, attribute_type, bucket, sort_value, workflow_id, run_id, revision, deleted
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
        ...rowKey,
        cassandraInt64(revision, 'visibility sort index revision'),
        deleted,
      ], this.connection.conditionalOptions());
      if (inserted.wasApplied()) {
        return;
      }
    }
    throw new Error(`Cassandra Workflow Visibility sort index for ${key.workflowId}/${key.runId} changed too often`);
  }

  private async projectVisibilitySortIndexTransition(
    key: WorkflowKey,
    dataset: 0 | 1,
    previous: WorkflowVisibilityDocument | undefined,
    next: WorkflowVisibilityDocument | undefined,
    revision: bigint,
    attributeTypes: Record<string, number>,
  ): Promise<void> {
    const attributes = Object.entries(attributeTypes);
    await forEachConcurrent(attributes, 2, async ([attributeName, attributeType]) => {
      const order: WorkflowVisibilityAttributeOrder = { attributeName, attributeType, direction: 'ASC' };
      const previousValue = previous ? visibilitySortIndexKey(workflowVisibilityOrderValue(previous, order), attributeType) : undefined;
      const nextValue = next ? visibilitySortIndexKey(workflowVisibilityOrderValue(next, order), attributeType) : undefined;
      if (previousValue !== undefined && previousValue !== nextValue) {
        await this.writeVisibilitySortIndexEntry(key, dataset, order, previousValue, revision, true);
      }
      if (nextValue !== undefined && nextValue !== previousValue) {
        await this.writeVisibilitySortIndexEntry(key, dataset, order, nextValue, revision, false);
      }
    });
  }

  async removeLegacyKeywordVisibilitySortIndexEntries(
    namespaceIdValue: string,
    dataset: 0 | 1,
    attributeTypes: Record<string, number>,
    assertLockHeld?: () => void,
  ): Promise<void> {
    const namespaceId = uuid(namespaceIdValue);
    const keywordType = indexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    const partitions = Object.entries(attributeTypes)
      .filter(([, attributeType]) => attributeType === keywordType)
      .flatMap(([attributeName, attributeType]) => Array.from(
        { length: visibilitySortIndexBucketCount },
        (_, bucket) => ({ attributeName, attributeType, bucket }),
      ));
    await forEachConcurrent(partitions, 8, async ({ attributeName, attributeType, bucket }) => {
      assertLockHeld?.();
      await this.connection.execute(`DELETE FROM ts_workflow_visibility_sort_by_attribute_bucket_v2
        WHERE namespace_id = ? AND dataset = ? AND attribute_name = ? AND attribute_type = ? AND bucket = ?
          AND sort_value < ?`, [
        namespaceId,
        dataset,
        attributeName,
        attributeType,
        bucket,
        visibilitySortIndexKeywordPrefix,
      ]);
    });
  }

  async removeObsoleteVisibilitySortIndexEntries(
    namespaceIdValue: string,
    removedAttributeTypes: Record<string, number>,
  ): Promise<void> {
    const sortableTypes = Object.entries(removedAttributeTypes).filter(([, type]) =>
      type !== indexedValueType.INDEXED_VALUE_TYPE_TEXT &&
      type !== indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST);
    if (!sortableTypes.length) return;
    const currentAttributeTypes = await this.listCustomSearchAttributes(namespaceIdValue);
    if (!sortableTypes.some(([name, type]) => currentAttributeTypes[name] !== type)) return;
    await this.withVisibilitySortIndexMutationLock(namespaceIdValue, assertLockHeld =>
      this.removeObsoleteVisibilitySortIndexEntriesWhileLocked(
        namespaceIdValue, removedAttributeTypes, assertLockHeld,
      ));
  }

  async removeObsoleteVisibilitySortIndexEntriesWhileLocked(
    namespaceIdValue: string,
    removedAttributeTypes: Record<string, number>,
    assertLockHeld: () => void,
  ): Promise<void> {
    assertLockHeld();
    const namespaceId = uuid(namespaceIdValue);
    const sortableTypes = Object.entries(removedAttributeTypes).filter(([, type]) =>
      type !== indexedValueType.INDEXED_VALUE_TYPE_TEXT &&
      type !== indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST);
    if (!sortableTypes.length) return;
    const currentAttributeTypes = await this.listCustomSearchAttributes(namespaceIdValue);
    assertLockHeld();
    const obsoleteTypes = sortableTypes.filter(([name, type]) => currentAttributeTypes[name] !== type);
    const partitions = ([workflowVisibilitySortDataset, archivedWorkflowVisibilitySortDataset] as const)
      .flatMap(dataset => obsoleteTypes.flatMap(([attributeName, attributeType]) => Array.from(
        { length: visibilitySortIndexBucketCount },
        (_, bucket) => ({ dataset, attributeName, attributeType, bucket }),
      )));
    await forEachConcurrent(partitions, 8, async ({ dataset, attributeName, attributeType, bucket }) => {
      assertLockHeld();
      await this.connection.execute(`DELETE FROM ts_workflow_visibility_sort_by_attribute_bucket_v2
        WHERE namespace_id = ? AND dataset = ? AND attribute_name = ? AND attribute_type = ? AND bucket = ?`, [
        namespaceId, dataset, attributeName, attributeType, bucket,
      ]);
    });
  }

  private async ensureVisibilitySortIndexInitialized(namespaceId: types.Uuid): Promise<void> {
    if (await this.visibilitySortIndexIsCurrent(namespaceId)) return;
    await this.withVisibilitySortIndexMutationLock(namespaceId.toString(), assertLockHeld =>
      this.ensureVisibilitySortIndexInitializedWhileLocked(namespaceId, assertLockHeld));
  }

  private async visibilitySortIndexIsCurrent(namespaceId: types.Uuid): Promise<boolean> {
    const attributeResult = await this.connection.execute(getAttributesQuery, [namespaceId]);
    const attributeRow = attributeResult.rows[0] as CustomSearchAttributesRow | undefined;
    const attributeConflictVersion = attributeRow
      ? safeInteger(attributeRow.conflict_version, 'conflict version')
      : 0;
    if (attributeConflictVersion < 0) throw new RangeError('Cassandra Search Attributes conflict version is invalid');
    const clusterRegistry = this.clusterSearchAttributesEnabled
      ? await this.listClusterCustomSearchAttributes()
      : { attributes: {}, conflictVersion: 0 };
    const attributeConflictVersionValue = workflowVisibilitySearchAttributeConflictVersion(
      BigInt(attributeConflictVersion), BigInt(clusterRegistry.conflictVersion),
    );
    const stateResult = await this.connection.execute(`SELECT index_version, attribute_conflict_version
      FROM ts_workflow_visibility_sort_index_state WHERE namespace_id = ?`, [namespaceId]);
    const state = stateResult.rows[0] as WorkflowVisibilitySortIndexStateRow | undefined;
    return Boolean(state && safeInteger(state.index_version, 'visibility sort index version') >= visibilitySortIndexVersion &&
      cassandraInt64(state.attribute_conflict_version, 'visibility sort index attribute version') ===
        attributeConflictVersionValue);
  }

  private async ensureVisibilitySortIndexInitializedWhileLocked(
    namespaceId: types.Uuid,
    assertLockHeld: () => void,
  ): Promise<void> {
    assertLockHeld();
    const attributeResult = await this.connection.execute(getAttributesQuery, [namespaceId]);
    const attributeRow = attributeResult.rows[0] as CustomSearchAttributesRow | undefined;
    const namespaceCustomTypes = customAttributes(attributeRow);
    const attributeConflictVersion = attributeRow
      ? safeInteger(attributeRow.conflict_version, 'conflict version')
      : 0;
    if (attributeConflictVersion < 0) throw new RangeError('Cassandra Search Attributes conflict version is invalid');
    const clusterRegistry = this.clusterSearchAttributesEnabled
      ? await this.listClusterCustomSearchAttributes()
      : { attributes: {}, conflictVersion: 0 };
    const customTypes = { ...clusterRegistry.attributes, ...namespaceCustomTypes };
    const attributeConflictVersionValue = workflowVisibilitySearchAttributeConflictVersion(
      BigInt(attributeConflictVersion), BigInt(clusterRegistry.conflictVersion),
    );
    const stateResult = await this.connection.execute(`SELECT index_version, attribute_conflict_version
      FROM ts_workflow_visibility_sort_index_state WHERE namespace_id = ?`, [namespaceId]);
    const state = stateResult.rows[0] as WorkflowVisibilitySortIndexStateRow | undefined;
    const currentIndexVersion = state ? safeInteger(state.index_version, 'visibility sort index version') : 0;
    const currentAttributeVersion = state
      ? cassandraInt64(state.attribute_conflict_version, 'visibility sort index attribute version')
      : 0n;
    if (currentIndexVersion >= visibilitySortIndexVersion &&
      currentAttributeVersion === attributeConflictVersionValue) return;

    const attributeTypes = sortableVisibilityAttributeTypes(customTypes);
    try {
      await this.forEachVisibilityDocument(namespaceId, async (document, revision) => {
        assertLockHeld();
        const key = { namespaceId: document.namespaceId, workflowId: document.workflowId, runId: document.runId };
        await this.projectVisibilitySortIndexTransition(
          key, workflowVisibilitySortDataset, undefined, document, revision, attributeTypes,
        );
      });
      await this.removeLegacyKeywordVisibilitySortIndexEntries(
        namespaceId.toString(), workflowVisibilitySortDataset, attributeTypes, assertLockHeld,
      );
    } finally {
      if (Object.keys(customTypes).length) {
        await this.removeObsoleteVisibilitySortIndexEntriesWhileLocked(
          namespaceId.toString(), customTypes, assertLockHeld,
        );
      }
    }

    for (let attempt = 0; attempt < visibilityIndexUpdateAttempts; attempt += 1) {
      assertLockHeld();
      const selected = await this.connection.execute(`SELECT index_version, attribute_conflict_version
        FROM ts_workflow_visibility_sort_index_state WHERE namespace_id = ?`, [namespaceId]);
      const current = selected.rows[0] as WorkflowVisibilitySortIndexStateRow | undefined;
      if (!current) {
        const inserted = await this.connection.execute(`INSERT INTO ts_workflow_visibility_sort_index_state(
            namespace_id, index_version, attribute_conflict_version
        ) VALUES (?, ?, ?) IF NOT EXISTS`, [namespaceId, visibilitySortIndexVersion, attributeConflictVersionValue],
        this.connection.conditionalOptions());
        if (inserted.wasApplied()) return;
        continue;
      }
      const currentVersion = safeInteger(current.index_version, 'visibility sort index version');
      const currentAttributeVersion = cassandraInt64(
        current.attribute_conflict_version, 'visibility sort index attribute version',
      );
      if (currentVersion >= visibilitySortIndexVersion &&
        currentAttributeVersion === attributeConflictVersionValue) return;
      const updated = await this.connection.execute(`UPDATE ts_workflow_visibility_sort_index_state
          SET index_version = ?, attribute_conflict_version = ? WHERE namespace_id = ?
            IF index_version = ? AND attribute_conflict_version = ?`, [
        visibilitySortIndexVersion,
        attributeConflictVersionValue,
        namespaceId,
        current.index_version,
        current.attribute_conflict_version,
      ], this.connection.conditionalOptions());
      if (updated.wasApplied()) return;
    }
    throw new Error(`Cassandra Workflow Visibility sort index state for ${namespaceId} changed too often`);
  }

  async projectArchivedVisibilitySortIndex(
    key: WorkflowKey,
    document: WorkflowVisibilityDocument,
    customTypes: Record<string, number>,
    cleanupObsoleteAttributes = true,
  ): Promise<void> {
    if (document.namespaceId !== uuid(key.namespaceId).toString() || document.workflowId !== key.workflowId ||
      document.runId !== uuid(key.runId).toString()) {
      throw new TypeError('Cassandra archived Workflow Visibility index key does not match its snapshot');
    }
    try {
      await this.projectVisibilitySortIndexTransition(
        key,
        archivedWorkflowVisibilitySortDataset,
        undefined,
        document,
        BigInt(document.nextEventId),
        sortableVisibilityAttributeTypes(customTypes),
      );
    } finally {
      if (cleanupObsoleteAttributes && Object.keys(customTypes).length) {
        await this.removeObsoleteVisibilitySortIndexEntries(key.namespaceId, customTypes);
      }
    }
  }

  async deleteArchivedVisibilitySortIndex(
    key: WorkflowKey,
    document: WorkflowVisibilityDocument,
    customTypes: Record<string, number>,
  ): Promise<void> {
    if (document.namespaceId !== uuid(key.namespaceId).toString() || document.workflowId !== key.workflowId ||
      document.runId !== uuid(key.runId).toString()) {
      throw new TypeError('Cassandra archived Workflow Visibility index deletion key does not match its snapshot');
    }
    const namespaceId = uuid(key.namespaceId);
    const runId = uuid(key.runId);
    const bucket = workflowVisibilitySortIndexBucket(key);
    try {
      await forEachConcurrent(Object.entries(sortableVisibilityAttributeTypes(customTypes)), 8,
        async ([attributeName, attributeType]) => {
          const order: WorkflowVisibilityAttributeOrder = { attributeName, attributeType, direction: 'ASC' };
          const sortValue = visibilitySortIndexKey(workflowVisibilityOrderValue(document, order), attributeType);
          await this.connection.execute(`DELETE FROM ts_workflow_visibility_sort_by_attribute_bucket_v2
            WHERE namespace_id = ? AND dataset = ? AND attribute_name = ? AND attribute_type = ? AND bucket = ?
              AND sort_value = ? AND workflow_id = ? AND run_id = ?`, [
            namespaceId,
            archivedWorkflowVisibilitySortDataset,
            attributeName,
            attributeType,
            bucket,
            sortValue,
            key.workflowId,
            runId,
          ]);
        });
    } finally {
      if (Object.keys(customTypes).length) {
        await this.removeObsoleteVisibilitySortIndexEntries(key.namespaceId, customTypes);
      }
    }
  }

  private async readCurrentVisibilitySortIndexDocument(
    candidate: WorkflowVisibilitySortIndexCandidate,
    order: WorkflowVisibilityAttributeOrder,
  ): Promise<WorkflowVisibilityDocument | undefined> {
    if (candidate.deleted) return undefined;
    const namespaceId = uuid(candidate.namespaceId);
    const workflowId = candidate.workflowId;
    const runId = uuid(candidate.runId);
    const bucket = visibilityBucket({ namespaceId: namespaceId.toString(), workflowId, runId: runId.toString() });
    const revision = candidate.revision;
    if (revision < 1n || revision > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError('Cassandra Workflow Visibility sort index revision is invalid');
    }
    const selected = await this.connection.execute(`SELECT revision, deleted, document_json
      FROM ts_workflow_visibility_by_namespace_bucket
      WHERE namespace_id = ? AND bucket = ? AND workflow_id = ? AND run_id = ?`, [
      namespaceId, bucket, workflowId, runId,
    ]);
    const current = selected.rows[0] as {
      revision?: unknown;
      deleted?: unknown;
      document_json?: unknown;
    } | undefined;
    if (!current || cassandraInt64(current.revision, 'visibility index revision') < revision) return undefined;
    const document = indexedVisibilityDocument({
      namespace_id: namespaceId,
      bucket,
      workflow_id: workflowId,
      run_id: runId,
      revision: current.revision,
      deleted: current.deleted,
      document_json: current.document_json,
    });
    if (!document || visibilitySortIndexKey(workflowVisibilityOrderValue(document, order), order.attributeType) !== candidate.sortValue) {
      return undefined;
    }
    return document;
  }

  async listVisibilityDocumentsPage(
    namespaceIds: readonly string[],
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
    includeNamespaceTieBreaker = false,
  ): Promise<WorkflowListPage<WorkflowVisibilityDocument>> {
    return this.listIndexedVisibilityDocumentsPage(
      namespaceIds,
      filter,
      pageSize,
      cursor,
      includeNamespaceTieBreaker,
      workflowVisibilitySortDataset,
      namespaceId => this.ensureVisibilitySortIndexInitialized(uuid(namespaceId)),
      (candidate, order) => this.readCurrentVisibilitySortIndexDocument(candidate, order),
    );
  }

  async listIndexedVisibilityDocumentsPage(
    namespaceIds: readonly string[],
    filter: WorkflowFilter,
    pageSize: number,
    cursor: WorkflowListCursor | undefined,
    includeNamespaceTieBreaker: boolean,
    dataset: 0 | 1,
    ensureNamespace: (namespaceId: string) => Promise<void>,
    readDocument: (
      candidate: WorkflowVisibilitySortIndexCandidate,
      order: WorkflowVisibilityAttributeOrder,
    ) => Promise<WorkflowVisibilityDocument | undefined>,
  ): Promise<WorkflowListPage<WorkflowVisibilityDocument>> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    if (cursor) validateWorkflowVisibilityCursor(cursor, filter, includeNamespaceTieBreaker);
    const uniqueNamespaceIds = [...new Set(namespaceIds)];
    if (uniqueNamespaceIds.length === 0) return { records: [], cursors: [] };
    await forEachConcurrent(uniqueNamespaceIds, 8, namespaceId =>
      ensureNamespace(namespaceId));
    const order = workflowVisibilityAttributeOrder(filter);
    const cursorSortValue = cursor
      ? visibilitySortIndexKey(cursor.sortValues[0], order.attributeType)
      : undefined;
    const direction = order.direction;
    const keywordSortRange = order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    const sortValuePredicate = keywordSortRange
      ? `AND sort_value >= ? AND sort_value ${cursorSortValue !== undefined && direction === 'DESC' ? '<=' : '<'} ?`
      : cursorSortValue === undefined
        ? ''
        : direction === 'ASC' ? 'AND sort_value >= ?' : 'AND sort_value <= ?';
    const sortValueParameters = keywordSortRange
      ? direction === 'ASC' && cursorSortValue !== undefined
        ? [cursorSortValue, visibilitySortIndexKeywordPrefixEnd]
        : direction === 'DESC' && cursorSortValue !== undefined
          ? [visibilitySortIndexKeywordPrefix, cursorSortValue]
          : [visibilitySortIndexKeywordPrefix, visibilitySortIndexKeywordPrefixEnd]
      : cursorSortValue === undefined ? [] : [cursorSortValue];
    type SortIndexIterator = {
      peek(): Promise<WorkflowVisibilitySortIndexRow | undefined>;
      take(): Promise<WorkflowVisibilitySortIndexRow | undefined>;
    };
    const iterators: SortIndexIterator[] = [];
    for (const namespaceIdValue of uniqueNamespaceIds) {
      const namespaceId = uuid(namespaceIdValue);
      for (let bucket = 0; bucket < visibilitySortIndexBucketCount; bucket += 1) {
        let pageState: Buffer | undefined;
        let rows: WorkflowVisibilitySortIndexRow[] = [];
        let rowIndex = 0;
        let exhausted = false;
        let hasPeeked = false;
        let peeked: WorkflowVisibilitySortIndexRow | undefined;
        const pull = async (): Promise<WorkflowVisibilitySortIndexRow | undefined> => {
          while (rowIndex >= rows.length) {
            if (exhausted) return undefined;
            const page = await this.connection.execute(`SELECT namespace_id, dataset, bucket, workflow_id, run_id,
                revision, deleted, sort_value FROM ts_workflow_visibility_sort_by_attribute_bucket_v2
              WHERE namespace_id = ? AND dataset = ? AND attribute_name = ? AND attribute_type = ? AND bucket = ?
                ${sortValuePredicate}
              ORDER BY sort_value ${direction}`, [
              namespaceId,
              dataset,
              order.attributeName,
              order.attributeType,
              bucket,
              ...sortValueParameters,
            ], { fetchSize: 32, ...(pageState ? { pageState } : {}) });
            rows = page.rows as unknown as WorkflowVisibilitySortIndexRow[];
            rowIndex = 0;
            pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
            exhausted = pageState === undefined;
            if (rows.length === 0 && exhausted) return undefined;
          }
          return rows[rowIndex++];
        };
        const peek = async (): Promise<WorkflowVisibilitySortIndexRow | undefined> => {
          if (!hasPeeked) {
            peeked = await pull();
            hasPeeked = true;
          }
          return peeked;
        };
        const take = async (): Promise<WorkflowVisibilitySortIndexRow | undefined> => {
          const row = await peek();
          hasPeeked = false;
          peeked = undefined;
          return row;
        };
        iterators.push({ peek, take });
      }
    }
    await forEachConcurrent(iterators, 32, async iterator => { await iterator.peek(); });
    const selected: WorkflowVisibilityDocument[] = [];
    const compare = (left: WorkflowVisibilityDocument, right: WorkflowVisibilityDocument): number =>
      compareWorkflowVisibilitySortValues(
        workflowVisibilitySortValues(left, filter, includeNamespaceTieBreaker),
        workflowVisibilitySortValues(right, filter, includeNamespaceTieBreaker),
        filter,
        includeNamespaceTieBreaker,
      );
    const compareSortIndexValue = (left: string, right: string): number =>
      direction === 'ASC' ? left < right ? -1 : left > right ? 1 : 0 : left > right ? -1 : left < right ? 1 : 0;
    while (selected.length < pageSize) {
      let groupValue: string | undefined;
      for (const iterator of iterators) {
        const row = await iterator.peek();
        if (!row) continue;
        if (typeof row.sort_value !== 'string') throw new TypeError('Cassandra Workflow Visibility sort value is invalid');
        if (groupValue === undefined || compareSortIndexValue(row.sort_value, groupValue) < 0) groupValue = row.sort_value;
      }
      if (groupValue === undefined) break;

      const group: WorkflowVisibilityDocument[] = [];
      const groupLimit = pageSize - selected.length;
      while (true) {
        const batch: WorkflowVisibilitySortIndexRow[] = [];
        for (const iterator of iterators) {
          while (batch.length < 16) {
            const head = await iterator.peek();
            if (!head) break;
            if (typeof head.sort_value !== 'string') {
              throw new TypeError('Cassandra Workflow Visibility sort value is invalid');
            }
            if (head.sort_value !== groupValue) break;
            const row = await iterator.take();
            if (row) batch.push(row);
          }
          if (batch.length >= 16) break;
        }
        if (batch.length === 0) break;
        await forEachConcurrent(batch, 16, async row => {
          const rowNamespaceId = uuid(String(row.namespace_id ?? '')).toString();
          const workflowId = String(row.workflow_id ?? '');
          const runId = uuid(String(row.run_id ?? '')).toString();
          const rowDataset = safeInteger(row.dataset, 'visibility sort index dataset');
          const bucket = safeInteger(row.bucket, 'visibility sort index bucket');
          const revision = cassandraInt64(row.revision, 'visibility sort index revision');
          if (!workflowId || rowDataset !== dataset || bucket < 0 || bucket >= visibilitySortIndexBucketCount ||
            typeof row.sort_value !== 'string' || revision < 1n || revision > BigInt(Number.MAX_SAFE_INTEGER)) {
            throw new TypeError('Cassandra Workflow Visibility sort index key is invalid');
          }
          const candidate: WorkflowVisibilitySortIndexCandidate = {
            namespaceId: rowNamespaceId,
            workflowId,
            runId,
            sortValue: row.sort_value,
            revision,
            deleted: row.deleted === true,
          };
          const document = await readDocument(candidate, order);
          const matches = document && workflowVisibilityMatchesFilter(document, document.namespaceId, filter);
          const afterCursor = document && (!cursor || compareWorkflowVisibilityCursor(document, cursor, filter, includeNamespaceTieBreaker) > 0);
          if (!document || !matches || !afterCursor) return;
          retainTopOrderedCandidate(group, document, groupLimit, compare);
        });
      }
      group.sort(compare);
      selected.push(...group);
    }
    return {
      records: selected,
      cursors: selected.map(document => ({
        sortValues: workflowVisibilitySortValues(document, filter, includeNamespaceTieBreaker),
      })),
    };
  }

  async countVisibilityDocuments(namespaceIds: readonly string[], filter: WorkflowFilter): Promise<number> {
    let count = 0;
    await this.forEachVisibilityDocumentAcrossNamespaces(namespaceIds, async document => {
      if (workflowVisibilityMatchesFilter(document, document.namespaceId, filter)) count += 1;
    });
    return count;
  }

  async countVisibilityDocumentsByStatus(
    namespaceIds: readonly string[],
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    const counts = new Map<WorkflowStatus, number>();
    await this.forEachVisibilityDocumentAcrossNamespaces(namespaceIds, async document => {
      if (!workflowVisibilityMatchesFilter(document, document.namespaceId, filter)) return;
      counts.set(document.status, (counts.get(document.status) ?? 0) + 1);
    });
    return [...counts].map(([status, count]) => ({ status, count }))
      .sort((left, right) => left.status < right.status ? -1 : left.status > right.status ? 1 : 0);
  }

  async countVisibilityDocumentsBySearchAttribute(
    namespaceIds: readonly string[],
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    const counts = new Map<string, number>();
    const keywordType = indexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    await this.forEachVisibilityDocumentAcrossNamespaces(namespaceIds, async document => {
      if (!workflowVisibilityMatchesFilter(document, document.namespaceId, filter)) return;
      const values = attributeName === 'TemporalNamespaceDivision'
        ? [document.temporalNamespaceDivision ?? '']
        : document.visibilitySearchAttributes.find(attribute =>
          attribute.name === attributeName && attribute.type === keywordType)?.textValues ?? [];
      for (const value of new Set(values)) counts.set(value, (counts.get(value) ?? 0) + 1);
    });
    return [...counts].map(([value, count]) => ({ value, count }))
      .sort((left, right) => left.value < right.value ? -1 : left.value > right.value ? 1 : 0);
  }

  private async writeStickyQueueIndexEntry(
    key: WorkflowKey,
    entry: WorkflowStickyQueueIndexEntry,
    record: WorkflowRecord | undefined,
    revision: bigint,
  ): Promise<void> {
    const namespaceId = uuid(key.namespaceId);
    const runId = uuid(key.runId);
    const bucket = visibilityBucket(key);
    const deleted = record === undefined;
    const recordJson = deleted ? '' : JSON.stringify(record);
    for (let attempt = 0; attempt < visibilityIndexUpdateAttempts; attempt += 1) {
      const selected = await this.connection.execute(`SELECT revision FROM ts_workflow_sticky_queues_by_namespace_bucket
        WHERE namespace_id = ? AND queue_kind = ? AND queue_name = ? AND bucket = ?
          AND workflow_id = ? AND run_id = ?`, [
        namespaceId, entry.queueKind, entry.queueName, bucket, key.workflowId, runId,
      ]);
      const current = selected.rows[0] as { revision?: unknown } | undefined;
      if (current) {
        const currentRevision = cassandraInt64(current.revision, 'sticky queue index revision');
        if (currentRevision >= revision) return;
        const updated = await this.connection.execute(`UPDATE ts_workflow_sticky_queues_by_namespace_bucket
          SET revision = ?, deleted = ?, workflow_record_json = ?
          WHERE namespace_id = ? AND queue_kind = ? AND queue_name = ? AND bucket = ?
            AND workflow_id = ? AND run_id = ? IF revision = ?`, [
          cassandraInt64(revision, 'sticky queue index revision'), deleted, recordJson,
          namespaceId, entry.queueKind, entry.queueName, bucket, key.workflowId, runId, current.revision,
        ], this.connection.conditionalOptions());
        if (updated.wasApplied()) return;
        continue;
      }
      const inserted = await this.connection.execute(`INSERT INTO ts_workflow_sticky_queues_by_namespace_bucket(
          namespace_id, queue_kind, queue_name, bucket, workflow_id, run_id, revision, deleted, workflow_record_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
        namespaceId,
        entry.queueKind,
        entry.queueName,
        bucket,
        key.workflowId,
        runId,
        cassandraInt64(revision, 'sticky queue index revision'),
        deleted,
        recordJson,
      ], this.connection.conditionalOptions());
      if (inserted.wasApplied()) return;
    }
    throw new Error(`Cassandra sticky queue index for ${key.workflowId}/${key.runId} changed too often`);
  }

  private async projectStickyQueueIndexTransition(
    key: WorkflowKey,
    previous: WorkflowVisibilityDocument | undefined,
    next: WorkflowVisibilityDocument | undefined,
    revision: bigint,
  ): Promise<void> {
    const previousEntries = new Map(stickyQueueIndexEntries(previous).map(entry => [
      `${entry.queueKind}\0${entry.queueName}`, entry,
    ]));
    const nextEntries = new Map(stickyQueueIndexEntries(next).map(entry => [
      `${entry.queueKind}\0${entry.queueName}`, entry,
    ]));
    for (const [identity, entry] of previousEntries) {
      if (!nextEntries.has(identity)) await this.writeStickyQueueIndexEntry(key, entry, undefined, revision);
    }
    const record = next ? workflowRecordFromVisibilityDocument(next) : undefined;
    for (const entry of nextEntries.values()) {
      await this.writeStickyQueueIndexEntry(key, entry, record, revision);
    }
  }

  private async ensureStickyQueueIndexInitialized(namespaceIdValue: string): Promise<void> {
    const namespaceId = uuid(namespaceIdValue);
    const selected = await this.connection.execute(`SELECT index_version FROM ts_workflow_sticky_queue_index_state
      WHERE namespace_id = ?`, [namespaceId]);
    const currentVersion = Number(selected.rows[0]?.index_version ?? 0);
    if (currentVersion >= 1) return;

    await this.forEachVisibilityDocument(namespaceId, async document => {
      const key = { namespaceId: document.namespaceId, workflowId: document.workflowId, runId: document.runId };
      await Promise.all(stickyQueueIndexEntries(document).map(entry => this.writeStickyQueueIndexEntry(
        key, entry, workflowRecordFromVisibilityDocument(document), 0n,
      )));
    });
    const inserted = await this.connection.execute(`INSERT INTO ts_workflow_sticky_queue_index_state(
        namespace_id, index_version
      ) VALUES (?, 1) IF NOT EXISTS`, [namespaceId], this.connection.conditionalOptions());
    if (!inserted.wasApplied()) {
      const latest = await this.connection.execute(`SELECT index_version FROM ts_workflow_sticky_queue_index_state
        WHERE namespace_id = ?`, [namespaceId]);
      if (Number(latest.rows[0]?.index_version ?? 0) < 1) {
        throw new Error(`Cassandra sticky queue index for namespace ${namespaceId} was not initialized`);
      }
    }
  }

  async listStickyQueueWorkflowsPage(
    namespaceIdValue: string,
    queueName: string,
    stickyQueue: boolean,
    pageSize: number,
    pageToken?: string,
  ): Promise<StaleStickyWorkflowTaskPage> {
    if (!queueName) return { records: [] };
    if (!Number.isSafeInteger(pageSize) || pageSize < stickyQueuePageBucketCount || pageSize > 1_000) {
      throw new RangeError('Cassandra sticky queue page size must be between 8 and 1000');
    }
    const namespaceId = uuid(namespaceIdValue).toString();
    const queueKind: 0 | 1 = stickyQueue ? 1 : 0;
    await this.ensureStickyQueueIndexInitialized(namespaceId);
    const cursor = decodeStickyQueueWorkflowPageCursor(pageToken, namespaceId, queueName, queueKind, pageSize);
    const rowsPerBucket = Math.floor(pageSize / stickyQueuePageBucketCount);
    const buckets = Array.from({ length: stickyQueuePageBucketCount }, (_, index) =>
      (cursor.nextBucket + index) % visibilityIndexBucketCount,
    ).filter(bucket => cursor.pageStates[bucket] !== false);
    const results = await Promise.all(buckets.map(async bucket => {
      const pageState = cursor.pageStates[bucket];
      const page = await this.connection.execute(`SELECT workflow_id, run_id, revision, deleted, workflow_record_json
        FROM ts_workflow_sticky_queues_by_namespace_bucket
        WHERE namespace_id = ? AND queue_kind = ? AND queue_name = ? AND bucket = ?`, [
        uuid(namespaceId), queueKind, queueName, bucket,
      ], {
        fetchSize: rowsPerBucket,
        ...(typeof pageState === 'string' ? { pageState: Buffer.from(pageState, 'hex') } : {}),
      });
      return {
        bucket,
        records: page.rows.map(row => workflowRecordFromStickyQueueIndex(
          row as unknown as WorkflowStickyQueueIndexRow, namespaceId, queueKind, queueName,
        )).filter((record): record is WorkflowRecord => record !== undefined),
        pageState: page.pageState?.length ? String(page.pageState) : undefined,
      };
    }));
    const records: WorkflowRecord[] = [];
    for (const result of results) {
      records.push(...result.records);
      cursor.pageStates[result.bucket] = result.pageState ?? false;
    }
    cursor.nextBucket = (cursor.nextBucket + stickyQueuePageBucketCount) % visibilityIndexBucketCount;
    return {
      records,
      ...(cursor.pageStates.every(state => state === false)
        ? {} : { nextPageToken: encodeStickyQueueWorkflowPageCursor(cursor) }),
    };
  }

  async listStickyQueueWorkflows(
    namespaceIdValue: string,
    queueName: string,
    stickyQueue: boolean,
  ): Promise<WorkflowRecord[]> {
    if (!queueName) return [];
    const namespaceId = uuid(namespaceIdValue);
    const queueKind: 0 | 1 = stickyQueue ? 1 : 0;
    await this.ensureStickyQueueIndexInitialized(namespaceId.toString());
    const readBucket = async (bucket: number): Promise<WorkflowRecord[]> => {
      const records: WorkflowRecord[] = [];
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT workflow_id, run_id, revision, deleted, workflow_record_json
          FROM ts_workflow_sticky_queues_by_namespace_bucket
          WHERE namespace_id = ? AND queue_kind = ? AND queue_name = ? AND bucket = ?`, [
          namespaceId, queueKind, queueName, bucket,
        ], { fetchSize: 200, ...(pageState ? { pageState } : {}) });
        for (const row of page.rows) {
          const record = workflowRecordFromStickyQueueIndex(
            row as unknown as WorkflowStickyQueueIndexRow, namespaceId.toString(), queueKind, queueName,
          );
          if (record) records.push(record);
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
      return records;
    };

    const records: WorkflowRecord[] = [];
    for (let start = 0; start < visibilityIndexBucketCount; start += 8) {
      const buckets = Array.from({ length: Math.min(8, visibilityIndexBucketCount - start) }, (_, index) => start + index);
      const results = await Promise.all(buckets.map(readBucket));
      for (const result of results) records.push(...result);
    }
    return records;
  }

  outboxStatement(
    shardId: number,
    key: WorkflowKey,
    revisionValue: bigint | number,
    availableAt = Date.now(),
  ): CassandraStatement {
    const revision = safeRevision(revisionValue);
    if (!Number.isSafeInteger(availableAt) || availableAt < 0) {
      throw new RangeError('Cassandra Visibility projection availability time is invalid');
    }
    return {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [
        ...visibilityOutboxKey(shardId, key, revision),
        visibilityOutboxPayloadBytes({
          formatVersion: 1,
          namespaceId: uuid(key.namespaceId).toString(),
          workflowId: key.workflowId,
          runId: uuid(key.runId).toString(),
          revision,
          availableAt,
          attempts: 0,
        }),
        visibilityOutboxEncoding,
      ],
    };
  }

  async initializeShardOutbox(shardId: number, rangeId: bigint): Promise<void> {
    const safeShardId = positiveShardId(shardId);
    const safeRangeId = cassandraInt64(rangeId, 'History shard range ID');
    if (this.initializedOutboxRanges.get(safeShardId) === safeRangeId) return;
    const marker = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, legacyVisibilityOutboxKey(safeShardId, 0n));
    if (marker.rows[0]) {
      parseLegacyVisibilityProjectionRow(safeShardId, marker.rows[0] as unknown as VisibilityProjectionRow);
      this.initializedOutboxRanges.set(safeShardId, safeRangeId);
      return;
    }

    let pageState: Buffer | undefined;
    let batch: CassandraStatement[] = [];
    do {
      const page = await this.connection.execute(`SELECT namespace_id, workflow_id, run_id, db_record_version
        FROM executions WHERE shard_id = ? AND type = ?`, [safeShardId, 1],
      { fetchSize: 200, ...(pageState ? { pageState } : {}) });
      for (const row of page.rows) {
        if (row.db_record_version === null || row.db_record_version === undefined) continue;
        const namespaceId = types.Uuid.fromString(String(row.namespace_id)).toString();
        const workflowId = String(row.workflow_id ?? '');
        const runId = types.Uuid.fromString(String(row.run_id)).toString();
        const revision = safeRevision(cassandraInt64(row.db_record_version, 'database record version'));
        if (!workflowId || revision < 1) continue;
        const statement = this.outboxStatement(safeShardId, { namespaceId, workflowId, runId }, revision);
        batch.push({ ...statement, query: statement.query.replace(' IF NOT EXISTS', '') });
        if (batch.length >= 20) {
          await commitCassandraHistoryShardBatch(this.connection, safeShardId, safeRangeId, batch);
          batch = [];
        }
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    if (batch.length) await commitCassandraHistoryShardBatch(this.connection, safeShardId, safeRangeId, batch);

    const markerPayload = visibilityOutboxPayloadBytes({
      formatVersion: 1,
      kind: 'initialized',
      revision: 0,
      availableAt: Date.now(),
      attempts: 0,
    });
    const initialized = await commitCassandraHistoryShardBatch(this.connection, safeShardId, safeRangeId, [{
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [...legacyVisibilityOutboxKey(safeShardId, 0n), markerPayload, visibilityOutboxEncoding],
    }]);
    if (!initialized) {
      const existing = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`, legacyVisibilityOutboxKey(safeShardId, 0n));
      if (!existing.rows[0]) throw new Error(`Cassandra Visibility projection outbox marker for shard ${safeShardId} was not written`);
      parseLegacyVisibilityProjectionRow(safeShardId, existing.rows[0] as unknown as VisibilityProjectionRow);
    }
    this.initializedOutboxRanges.set(safeShardId, safeRangeId);
  }

  async claimShard(
    shardId: number,
    rangeId: bigint,
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkflowVisibilityProjectionClaimResult> {
    const safeShardId = positiveShardId(shardId);
    const safeRangeId = cassandraInt64(rangeId, 'History shard range ID');
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(now + leaseMs) || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra Visibility projection claim options are invalid');
    }
    const items: WorkflowVisibilityProjectionOutboxItem[] = [];
    const leaseUntil = now + leaseMs;
    let failures = 0;
    // Legacy items were queued first, so the sentinel lane is drained before the per-Workflow items.
    const lanes = [
      {
        query: `SELECT task_id, task_data, task_encoding FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ?`,
        parameters: [safeShardId, legacyVisibilityOutboxRowType, visibilityOutboxNamespaceId, visibilityOutboxWorkflowId,
          visibilityOutboxRunId, visibilityOutboxTime],
        parse: (row: Record<string, unknown>) =>
          parseLegacyVisibilityProjectionRow(safeShardId, row as unknown as VisibilityProjectionRow),
      },
      {
        query: `SELECT namespace_id, workflow_id, run_id, task_id, task_data, task_encoding FROM executions
          WHERE shard_id = ? AND type = ?`,
        parameters: [safeShardId, visibilityOutboxRowType],
        parse: (row: Record<string, unknown>) => parseVisibilityProjectionItem(safeShardId,
          row as unknown as Parameters<typeof parseVisibilityProjectionItem>[1]),
      },
    ];
    for (const lane of lanes) {
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(lane.query, lane.parameters,
          { fetchSize: Math.min(100, limit), ...(pageState ? { pageState } : {}) });
        for (const row of page.rows) {
          let parsed: ParsedVisibilityProjection;
          try {
            parsed = lane.parse(row as unknown as Record<string, unknown>);
          } catch (error) {
            failures += 1;
            console.error(JSON.stringify({
              level: 'error',
              component: 'cassandra-workflow-visibility-outbox',
              message: 'Visibility projection outbox row could not be decoded',
              shardId: safeShardId,
              taskId: String((row as Record<string, unknown>).task_id),
              error: error instanceof Error ? { name: error.name, message: error.message } : String(error),
            }));
            continue;
          }
          if (parsed.taskId === 0n || parsed.payload.availableAt > now ||
            (parsed.payload.leaseUntil !== undefined && parsed.payload.leaseUntil > now)) continue;
          const leasedPayload = visibilityOutboxPayloadBytes({ ...parsed.payload, leaseUntil });
          const applied = await commitCassandraHistoryShardBatch(this.connection, safeShardId, safeRangeId, [{
            query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
              AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
              IF task_data = ? AND task_encoding = ?`,
            parameters: [
              leasedPayload,
              visibilityOutboxEncoding,
              ...parsed.rowKey,
              parsed.payloadBytes,
              visibilityOutboxEncoding,
            ],
          }]);
          if (!applied) continue;
          items.push({
            namespaceId: parsed.payload.namespaceId!,
            workflowId: parsed.payload.workflowId!,
            runId: parsed.payload.runId!,
            revision: parsed.payload.revision,
            attempts: parsed.payload.attempts,
            leaseUntil,
          });
          if (items.length >= limit) return { items, failures };
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
    }
    return { items, failures };
  }

  async completeProjection(
    shardId: number,
    rangeId: bigint,
    key: WorkflowKey,
    revisionValue: number,
    leaseUntil: number,
  ): Promise<boolean> {
    const revision = safeRevision(revisionValue);
    const row = await this.readProjection(shardId, key, revision);
    if (!row || row.payload.leaseUntil !== leaseUntil) return false;
    return commitCassandraHistoryShardBatch(this.connection, shardId, rangeId, [{
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
      parameters: [...row.rowKey, row.payloadBytes, visibilityOutboxEncoding],
    }]);
  }

  async retryProjection(
    shardId: number,
    rangeId: bigint,
    key: WorkflowKey,
    revisionValue: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    const revision = safeRevision(revisionValue);
    if (!Number.isSafeInteger(availableAt) || availableAt < 0) {
      throw new RangeError('Cassandra Visibility projection retry time is invalid');
    }
    const row = await this.readProjection(shardId, key, revision);
    if (!row || row.payload.leaseUntil !== leaseUntil) return false;
    const attempts = Math.min(2_147_483_647, row.payload.attempts + 1);
    const { leaseUntil: _leaseUntil, ...retryPayload } = row.payload;
    const payload = visibilityOutboxPayloadBytes({
      ...retryPayload,
      attempts,
      availableAt,
      lastError: error.slice(0, 2_000),
    });
    return commitCassandraHistoryShardBatch(this.connection, shardId, rangeId, [{
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [
        payload,
        visibilityOutboxEncoding,
        ...row.rowKey,
        row.payloadBytes,
        visibilityOutboxEncoding,
      ],
    }]);
  }

  async projectVisibilitySnapshot(
    key: WorkflowKey,
    revisionValue: number,
    document: WorkflowVisibilityDocument | undefined,
  ): Promise<void> {
    const revision = safeRevision(revisionValue);
    const namespaceId = uuid(key.namespaceId);
    const runId = uuid(key.runId);
    const bucket = visibilityBucket(key);
    if (!key.workflowId || document && (
      document.namespaceId !== namespaceId.toString() || document.workflowId !== key.workflowId ||
      document.runId !== runId.toString()
    )) {
      throw new TypeError('Cassandra Workflow Visibility projection key does not match its snapshot');
    }
    const deleted = document === undefined;
    const documentJson = deleted ? '' : JSON.stringify(document);
    const customTypes = await this.listCustomSearchAttributes(namespaceId.toString());
    const attributeTypes = sortableVisibilityAttributeTypes(customTypes);

    try {
      for (let attempt = 0; attempt < visibilityIndexUpdateAttempts; attempt += 1) {
        const selected = await this.connection.execute(`SELECT revision, deleted, document_json
          FROM ts_workflow_visibility_by_namespace_bucket
          WHERE namespace_id = ? AND bucket = ? AND workflow_id = ? AND run_id = ?`,
        [namespaceId, bucket, key.workflowId, runId]);
        const current = selected.rows[0] as {
          revision?: unknown;
          deleted?: unknown;
          document_json?: unknown;
        } | undefined;
        const currentRevision = current
          ? cassandraInt64(current.revision, 'visibility index revision')
          : 0n;
        const currentDocument = current ? indexedVisibilityDocument({
          namespace_id: namespaceId,
          bucket,
          workflow_id: key.workflowId,
          run_id: runId,
          revision: current.revision,
          deleted: current.deleted,
          document_json: current.document_json,
        }) : undefined;
        if (current) {
          if (currentRevision >= BigInt(revision)) {
            if (currentDocument) {
              await this.projectStickyQueueIndexTransition(key, undefined, currentDocument, currentRevision);
              await this.projectVisibilitySortIndexTransition(
                key, workflowVisibilitySortDataset, undefined, currentDocument, currentRevision, attributeTypes,
              );
            }
            return;
          }
          await this.projectStickyQueueIndexTransition(key, currentDocument, document, BigInt(revision));
          await this.projectVisibilitySortIndexTransition(
            key, workflowVisibilitySortDataset, currentDocument, document, BigInt(revision), attributeTypes,
          );
          const updated = await this.connection.execute(`UPDATE ts_workflow_visibility_by_namespace_bucket
            SET revision = ?, deleted = ?, document_json = ?
            WHERE namespace_id = ? AND bucket = ? AND workflow_id = ? AND run_id = ? IF revision = ?`,
          [
            cassandraInt64(revision, 'visibility index revision'), deleted, documentJson,
            namespaceId, bucket, key.workflowId, runId, current.revision,
          ], this.connection.conditionalOptions());
          if (updated.wasApplied()) return;
          continue;
        }
        await this.projectStickyQueueIndexTransition(key, undefined, document, BigInt(revision));
        await this.projectVisibilitySortIndexTransition(
          key, workflowVisibilitySortDataset, undefined, document, BigInt(revision), attributeTypes,
        );
        const inserted = await this.connection.execute(`INSERT INTO ts_workflow_visibility_by_namespace_bucket(
            namespace_id, bucket, workflow_id, run_id, revision, deleted, document_json
          ) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
          namespaceId,
          bucket,
          key.workflowId,
          runId,
          cassandraInt64(revision, 'visibility index revision'),
          deleted,
          documentJson,
        ], this.connection.conditionalOptions());
        if (inserted.wasApplied()) return;
      }
      throw new Error(`Cassandra Workflow Visibility index for ${key.workflowId}/${key.runId} changed too often`);
    } finally {
      if (Object.keys(customTypes).length) {
        await this.removeObsoleteVisibilitySortIndexEntries(namespaceId.toString(), customTypes);
      }
    }
  }

  async listVisibilityDocuments(namespaceIdValue: string): Promise<WorkflowVisibilityDocument[]> {
    const namespaceId = uuid(namespaceIdValue);
    const documents: WorkflowVisibilityDocument[] = [];
    const readBucket = async (bucket: number): Promise<WorkflowVisibilityDocument[]> => {
      const found: WorkflowVisibilityDocument[] = [];
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT namespace_id, bucket, workflow_id, run_id,
            revision, deleted, document_json FROM ts_workflow_visibility_by_namespace_bucket
          WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket], {
          fetchSize: 200,
          ...(pageState ? { pageState } : {}),
        });
        for (const row of page.rows) {
          const document = indexedVisibilityDocument(row as unknown as WorkflowVisibilityIndexRow);
          if (document) found.push(document);
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
      return found;
    };

    for (let start = 0; start < visibilityIndexBucketCount; start += 8) {
      const buckets = Array.from({ length: Math.min(8, visibilityIndexBucketCount - start) }, (_, index) => start + index);
      const results = await Promise.all(buckets.map(readBucket));
      for (const result of results) documents.push(...result);
    }
    return documents;
  }

  /** The queued item of a Workflow revision: its per-Workflow row, else a legacy sentinel-lane row naming it. */
  private async readProjection(
    shardId: number,
    key: WorkflowKey,
    revision: number,
  ): Promise<ParsedVisibilityProjection | undefined> {
    const select = `SELECT namespace_id, workflow_id, run_id, task_id, task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`;
    const current = await this.connection.execute(select, visibilityOutboxKey(shardId, key, revision));
    if (current.rows[0]) {
      return parseVisibilityProjectionItem(shardId, current.rows[0] as unknown as Parameters<typeof parseVisibilityProjectionItem>[1]);
    }
    const legacy = await this.connection.execute(select, legacyVisibilityOutboxKey(shardId, BigInt(revision)));
    if (!legacy.rows[0]) return undefined;
    const parsed = parseLegacyVisibilityProjectionRow(shardId, legacy.rows[0] as unknown as VisibilityProjectionRow);
    return parsed.payload.namespaceId === uuid(key.namespaceId).toString() && parsed.payload.workflowId === key.workflowId &&
      parsed.payload.runId === uuid(key.runId).toString() ? parsed : undefined;
  }

  async listNamespaceCustomSearchAttributes(namespaceId: string): Promise<Record<string, number>> {
    const result = await this.connection.execute(getAttributesQuery, [uuid(namespaceId)]);
    return customAttributes(result.rows[0] as CustomSearchAttributesRow | undefined);
  }

  async listCustomSearchAttributes(namespaceId: string): Promise<Record<string, number>> {
    const namespaceAttributes = await this.listNamespaceCustomSearchAttributes(namespaceId);
    if (!this.clusterSearchAttributesEnabled) return namespaceAttributes;
    const cluster = await this.listClusterCustomSearchAttributes();
    return { ...cluster.attributes, ...namespaceAttributes };
  }

  async listClusterCustomSearchAttributes(): Promise<{ attributes: Record<string, number>; conflictVersion: number }> {
    const result = await this.connection.execute(getClusterAttributesQuery, [clusterSearchAttributeRegistryId]);
    const row = result.rows[0] as CustomSearchAttributesRow | undefined;
    const conflictVersion = row
      ? cassandraInt64(row.conflict_version, 'cluster Search Attributes conflict version')
      : 0n;
    if (conflictVersion > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError('Cassandra cluster Search Attributes conflict version exceeds the safe integer range');
    }
    return {
      attributes: customAttributes(row),
      conflictVersion: Number(conflictVersion),
    };
  }

  async addClusterCustomSearchAttributes(attributes: Record<string, number>): Promise<boolean> {
    const entries = Object.entries(attributes);
    if (!entries.length) return false;
    for (const [name, type] of entries) {
      if (!isValidCustomSearchAttributeDefinition(name, type)) {
        throw new TypeError('Cassandra Search Attribute names and indexed value types must be valid');
      }
    }
    for (let attempt = 0; attempt < 32; attempt++) {
      const result = await this.connection.execute(getClusterAttributesQuery, [clusterSearchAttributeRegistryId]);
      const row = result.rows[0] as CustomSearchAttributesRow | undefined;
      const current = customAttributes(row);
      if (entries.some(([name]) => Object.hasOwn(current, name))) return false;
      const next = Object.fromEntries([...Object.entries(current), ...entries]);
      const applied = row
        ? await this.connection.execute(`UPDATE ts_custom_search_attributes_by_cluster
            SET attributes_json = ?, conflict_version = ? WHERE cluster_id = ? IF conflict_version = ?`,
        [JSON.stringify(next), nextConflictVersion(row.conflict_version), clusterSearchAttributeRegistryId, row.conflict_version],
        this.connection.conditionalOptions())
        : await this.connection.execute(`INSERT INTO ts_custom_search_attributes_by_cluster(
            cluster_id, attributes_json, conflict_version
          ) VALUES (?, ?, 1) IF NOT EXISTS`, [clusterSearchAttributeRegistryId, JSON.stringify(next)],
        this.connection.conditionalOptions());
      if (applied.wasApplied()) return true;
    }
    throw new Error('Cassandra cluster Search Attributes registry changed too often');
  }

  async removeClusterCustomSearchAttributes(names: string[]): Promise<boolean> {
    return (await this.removeClusterCustomSearchAttributesWithTypes(names)) !== undefined;
  }

  async removeClusterCustomSearchAttributesWithTypes(
    names: string[],
  ): Promise<Record<string, number> | undefined> {
    if (!names.length) return undefined;
    for (let attempt = 0; attempt < 32; attempt++) {
      const result = await this.connection.execute(getClusterAttributesQuery, [clusterSearchAttributeRegistryId]);
      const row = result.rows[0] as CustomSearchAttributesRow | undefined;
      if (!row) return undefined;
      const current = customAttributes(row);
      if (names.some(name => !Object.hasOwn(current, name))) return undefined;
      const removed = Object.fromEntries(names.map(name => [name, current[name]!]));
      const next = { ...current };
      for (const name of names) delete next[name];
      const updated = await this.connection.execute(`UPDATE ts_custom_search_attributes_by_cluster
          SET attributes_json = ?, conflict_version = ? WHERE cluster_id = ? IF conflict_version = ?`,
      [JSON.stringify(next), nextConflictVersion(row.conflict_version), clusterSearchAttributeRegistryId, row.conflict_version],
      this.connection.conditionalOptions());
      if (updated.wasApplied()) return removed;
    }
    throw new Error('Cassandra cluster Search Attributes registry changed too often');
  }

  async applyReplicatedClusterCustomSearchAttributes(
    attributes: Record<string, number>,
    conflictVersion: number,
  ): Promise<Record<string, number>> {
    if (!Number.isSafeInteger(conflictVersion) || conflictVersion < 0) {
      throw new TypeError('Replicated cluster Search Attributes conflict version is invalid');
    }
    for (const [name, type] of Object.entries(attributes)) {
      if (!isValidCustomSearchAttributeDefinition(name, type)) {
        throw new TypeError('Replicated cluster Search Attributes contain an invalid entry');
      }
    }
    for (let attempt = 0; attempt < 32; attempt++) {
      const result = await this.connection.execute(getClusterAttributesQuery, [clusterSearchAttributeRegistryId]);
      const row = result.rows[0] as CustomSearchAttributesRow | undefined;
      const currentVersionValue = row ? cassandraInt64(row.conflict_version, 'cluster Search Attributes conflict version') : -1n;
      if (currentVersionValue > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new RangeError('Cassandra cluster Search Attributes conflict version exceeds the safe integer range');
      }
      const currentVersion = Number(currentVersionValue);
      if (conflictVersion <= currentVersion) return {};
      const removed = Object.fromEntries(Object.entries(customAttributes(row))
        .filter(([name, type]) => attributes[name] !== type));
      const applied = row
        ? await this.connection.execute(`UPDATE ts_custom_search_attributes_by_cluster
            SET attributes_json = ?, conflict_version = ? WHERE cluster_id = ? IF conflict_version = ?`,
        [JSON.stringify(attributes), BigInt(conflictVersion), clusterSearchAttributeRegistryId, row.conflict_version],
        this.connection.conditionalOptions())
        : await this.connection.execute(`INSERT INTO ts_custom_search_attributes_by_cluster(
            cluster_id, attributes_json, conflict_version
          ) VALUES (?, ?, ?) IF NOT EXISTS`, [clusterSearchAttributeRegistryId, JSON.stringify(attributes), BigInt(conflictVersion)],
        this.connection.conditionalOptions());
      if (applied.wasApplied()) return removed;
    }
    throw new Error('Cassandra replicated cluster Search Attributes registry changed too often');
  }

  async addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): Promise<boolean> {
    const entries = Object.entries(attributes);
    if (!entries.length) return false;
    for (const [name, type] of entries) {
      if (!isValidCustomSearchAttributeDefinition(name, type)) {
        throw new TypeError('Cassandra Search Attribute names and indexed value types must be valid');
      }
    }
    const id = uuid(namespaceId);
    for (let attempt = 0; attempt < 32; attempt++) {
      const result = await this.connection.execute(getAttributesQuery, [id]);
      const row = result.rows[0] as CustomSearchAttributesRow | undefined;
      const current = customAttributes(row);
      if (entries.some(([name]) => Object.hasOwn(current, name))) return false;
      if (typeLimits) assertSearchAttributeTypeLimits(current, attributes, typeLimits);
      const next = Object.fromEntries([...Object.entries(current), ...entries]);
      const encoded = JSON.stringify(next);
      const applied = row
        ? await this.connection.execute(`UPDATE ts_custom_search_attributes_by_namespace
            SET attributes_json = ?, conflict_version = ? WHERE namespace_id = ? IF conflict_version = ?`,
        [encoded, nextConflictVersion(row.conflict_version), id, row.conflict_version],
        this.connection.conditionalOptions())
        : await this.connection.execute(`INSERT INTO ts_custom_search_attributes_by_namespace(
            namespace_id, attributes_json, conflict_version
          ) VALUES (?, ?, 1) IF NOT EXISTS`, [id, encoded], this.connection.conditionalOptions());
      if (applied.wasApplied()) {
        await this.ensureVisibilitySortIndexInitialized(id);
        return true;
      }
    }
    throw new Error(`Cassandra Search Attributes registry for namespace ${namespaceId} changed too often`);
  }

  async removeCustomSearchAttributes(namespaceId: string, names: string[]): Promise<boolean> {
    if (!names.length) return false;
    const id = uuid(namespaceId);
    for (let attempt = 0; attempt < 32; attempt++) {
      const result = await this.connection.execute(getAttributesQuery, [id]);
      const row = result.rows[0] as CustomSearchAttributesRow | undefined;
      if (!row) return false;
      const current = customAttributes(row);
      if (names.some(name => !Object.hasOwn(current, name))) return false;
      const next = { ...current };
      for (const name of names) delete next[name];
      const updated = await this.connection.execute(`UPDATE ts_custom_search_attributes_by_namespace
          SET attributes_json = ?, conflict_version = ? WHERE namespace_id = ? IF conflict_version = ?`,
      [JSON.stringify(next), nextConflictVersion(row.conflict_version), id, row.conflict_version],
      this.connection.conditionalOptions());
      if (updated.wasApplied()) {
        await this.ensureVisibilitySortIndexInitialized(id);
        return true;
      }
    }
    throw new Error(`Cassandra Search Attributes registry for namespace ${namespaceId} changed too often`);
  }
}

export class WorkflowVisibilityHistoryDocumentBuilder {
  private readonly indexedTypes: Record<string, number>;
  private readonly indexedValues = new Map<string, WorkflowSearchAttributeValueRow[]>();

  constructor(customTypes: Record<string, number>) {
    this.indexedTypes = { ...systemSearchAttributes, ...customTypes };
  }

  private replace(name: string, value: unknown): void {
    const type = this.indexedTypes[name];
    if (type === undefined) return;
    const normalized = searchAttributeRows(name, type, value);
    if (normalized === undefined) return;
    if (normalized.length === 0) this.indexedValues.delete(name);
    else this.indexedValues.set(name, normalized);
  }

  appendEvent(eventData: Uint8Array): void {
    const event = decodeHistoryEvent(eventData);
    const start = event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED;
    const upsert = event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES;
    if (!start && !upsert) return;
    const started = event.workflowExecutionStartedEventAttributes;
    const attributes = start ? started : event.upsertWorkflowSearchAttributesEventAttributes;
    const fields = attributes?.searchAttributes?.indexedFields as Record<string, unknown> | Map<string, unknown> | undefined;
    const entries = fields instanceof Map ? fields.entries() : Object.entries(fields ?? {});
    for (const [name, payload] of entries) {
      const decoded = decodeSearchAttributePayload(payload);
      if (decoded.ok) this.replace(name, decoded.value);
    }
    if (!start) return;
    const parent = started?.parentWorkflowExecution as Record<string, unknown> | undefined;
    const root = started?.rootWorkflowExecution as Record<string, unknown> | undefined;
    for (const [name, value] of [
      ['ParentWorkflowId', parent?.workflowId],
      ['ParentRunId', parent?.runId],
      ['RootWorkflowId', root?.workflowId],
      ['RootRunId', root?.runId],
    ] as Array<[string, unknown]>) {
      if (typeof value === 'string' && value) this.replace(name, value);
    }
  }

  build(workflow: CassandraDecodedWorkflowRecord): WorkflowVisibilityDocument {
    if (!this.indexedValues.has('RootWorkflowId')) this.replace('RootWorkflowId', workflow.workflowId);
    if (!this.indexedValues.has('RootRunId')) this.replace('RootRunId', workflow.runId);
    const record = { ...workflow };
    delete record.currentHistoryBranchToken;
    delete record.historyVersionHistories;
    return workflowVisibilityDocument(record, [...this.indexedValues.values()].flat());
  }

  setSystemAttribute(name: string, value: unknown): void {
    this.replace(name, value);
  }
}

export function workflowVisibilityDocumentFromHistory(
  workflow: CassandraDecodedWorkflowRecord,
  history: readonly Uint8Array[],
  customTypes: Record<string, number>,
  maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  maximumAutoResetPoints = DEFAULT_MAX_AUTO_RESET_POINTS,
): WorkflowVisibilityDocument {
  const builder = new WorkflowVisibilityHistoryDocumentBuilder(customTypes);
  for (const eventData of history) builder.appendEvent(eventData);
  for (const name of [
    'BinaryChecksums',
    'BuildIds',
    'TemporalWorkerDeploymentVersion',
    'TemporalUsedWorkerDeploymentVersions',
    'TemporalWorkflowVersioningBehavior',
    'TemporalWorkerDeployment',
  ]) builder.setSystemAttribute(name, null);
  for (const [name, value] of Object.entries(
    workflowVersioningSearchAttributesFromHistory(
      history, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
    ),
  )) {
    builder.setSystemAttribute(name, value);
  }
  return builder.build(workflow);
}

function decodeSearchAttributePayload(payload: unknown): { ok: true; value: unknown } | { ok: false } {
  if (!payload || typeof payload !== 'object') return { ok: false };
  const record = payload as Record<string, unknown>;
  const data = record.data;
  if (!(data instanceof Uint8Array)) return { ok: false };
  if (data.byteLength === 0) return { ok: true, value: null };
  const metadata = record.metadata && typeof record.metadata === 'object'
    ? record.metadata as Record<string, unknown> : {};
  const rawEncoding = metadata instanceof Map ? metadata.get('encoding') : metadata.encoding;
  const encoding = rawEncoding instanceof Uint8Array ? Buffer.from(rawEncoding).toString('utf8') : String(rawEncoding ?? '');
  const serialized = Buffer.from(data).toString('utf8');
  try {
    if (encoding === 'json/plain') return { ok: true, value: JSON.parse(serialized) as unknown };
    if (encoding === 'binary/plain') return { ok: true, value: serialized };
  } catch {
    return { ok: false };
  }
  return { ok: false };
}

function searchAttributeRows(
  name: string,
  type: number,
  value: unknown,
): WorkflowSearchAttributeValueRow[] | undefined {
  if (value === null) return [];
  const values = Array.isArray(value) ? value : [value];
  if (type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST && !Array.isArray(value)) return undefined;
  const rows: WorkflowSearchAttributeValueRow[] = [];
  for (let index = 0; index < values.length; index++) {
    const item = values[index];
    const row = {
      attribute_name: name,
      attribute_type: type,
      value_index: index,
      value_text: null,
      text_token: null,
      number_value: null,
      bool_value: null,
    } satisfies WorkflowSearchAttributeValueRow;
    if (type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD ||
      type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST) {
      if (typeof item !== 'string') return undefined;
      rows.push({ ...row, value_text: item });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
      if (typeof item !== 'string') return undefined;
      const tokens = tokenizeText(item);
      if (!tokens.length) rows.push({ ...row, value_text: item });
      else for (const token of tokens) rows.push({ ...row, value_text: item, text_token: token });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_INT ||
      type === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE) {
      if (typeof item !== 'number' || !Number.isFinite(item) ||
        (type === indexedValueType.INDEXED_VALUE_TYPE_INT && !Number.isInteger(item))) return undefined;
      rows.push({ ...row, number_value: item });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_BOOL) {
      if (typeof item !== 'boolean') return undefined;
      rows.push({ ...row, bool_value: item });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) {
      const milliseconds = typeof item === 'string' ? parseDateTimeString(item)
        : typeof item === 'number' ? item / 1_000_000 : Number.NaN;
      if (!Number.isFinite(milliseconds)) return undefined;
      rows.push({ ...row, number_value: milliseconds });
    } else return undefined;
  }
  return rows;
}

export function workflowVisibilityMatchesFilter(
  workflow: WorkflowVisibilityDocument,
  namespaceId: string,
  filter: WorkflowFilter,
): boolean {
  if (workflow.namespaceId !== namespaceId) return false;
  if (!filter.includeInternal && [
    '__temporal_standalone_activity__', '__temporal_nexus_http__', '__temporal_standalone_nexus_operation__',
  ].includes(workflow.workflowType)) return false;
  if (filter.status !== undefined && workflow.status !== filter.status) return false;
  if (filter.openOnly && workflow.status !== 'running' && workflow.status !== 'paused') return false;
  if (filter.excludeRunning && (workflow.status === 'running' || workflow.status === 'paused')) return false;
  if (filter.workflowId !== undefined && workflow.workflowId !== filter.workflowId) return false;
  if (filter.runId !== undefined && workflow.runId !== filter.runId) return false;
  if (filter.workflowType !== undefined && workflow.workflowType !== filter.workflowType) return false;
  if (filter.taskQueue !== undefined && workflow.taskQueue !== filter.taskQueue) return false;
  if (filter.startTimeAfter !== undefined && workflow.startTime < filter.startTimeAfter) return false;
  if (filter.startTimeBefore !== undefined && workflow.startTime > filter.startTimeBefore) return false;
  if (filter.closeTimeAfter !== undefined && (workflow.closeTime === null || workflow.closeTime < filter.closeTimeAfter)) return false;
  if (filter.closeTimeBefore !== undefined && (workflow.closeTime === null || workflow.closeTime > filter.closeTimeBefore)) return false;
  return !filter.visibilityQuery || visibilityExpressionMatches(workflow, filter.visibilityQuery);
}

function visibilityExpressionMatches(workflow: WorkflowVisibilityDocument, expression: VisibilityQueryExpression): boolean {
  if (expression.kind === 'and') {
    return visibilityExpressionMatches(workflow, expression.left) && visibilityExpressionMatches(workflow, expression.right);
  }
  if (expression.kind === 'or') {
    return visibilityExpressionMatches(workflow, expression.left) || visibilityExpressionMatches(workflow, expression.right);
  }
  if (expression.kind === 'not') return visibilityExpressionMatches(workflow, negateVisibilityQueryExpression(expression.expression));
  if (expression.kind !== 'predicate') return false;
  const { values, attributeName, operator } = expression;
  const directValues = directSearchAttribute(workflow, attributeName);
  const isDirectAttribute = directValues !== undefined;
  const attribute = directValues === undefined
    ? workflow.visibilitySearchAttributes.find(item => item.name === attributeName)
    : undefined;
  const foundValues = directValues ?? (attribute
    ? expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT
      ? attribute.textTokens
      : expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL
        ? attribute.boolValues
        : expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
          expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
          expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME
          ? attribute.numberValues
          : attribute.textValues
    : undefined);
  const hasValue = isDirectAttribute
    ? Boolean(directValues?.length)
    : attribute !== undefined;
  if (operator === 'IS NULL') return !hasValue;
  if (operator === 'IS NOT NULL') return hasValue;
  if (!foundValues?.length) {
    return !isDirectAttribute && isVisibilityMembershipType(expression.attributeType) &&
      (operator === '!=' || operator === 'NOT IN' || operator === 'NOT STARTS_WITH');
  }
  if (expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
    const queryTokens = values.flatMap(value => tokenizeText(String(value)));
    const matches = foundValues.some(value => queryTokens.includes(String(value)));
    return operator === '!=' ? !matches : matches;
  }
  if (operator === '!=' || operator === 'NOT IN') {
    return !foundValues.some(found => values.some(value => comparable(found) === comparable(value)));
  }
  if (operator === 'NOT STARTS_WITH') {
    const prefix = String(values[0] ?? '');
    return !foundValues.some(found => String(found).startsWith(prefix));
  }
  if (operator === 'IN') return foundValues.some(found => values.some(value => compare(found, value, '=')));
  if (operator === 'STARTS_WITH') {
    const prefix = String(values[0] ?? '');
    return foundValues.some(found => String(found).startsWith(prefix));
  }
  if (operator === 'BETWEEN') {
    return foundValues.some(found => compare(found, values[0]!, '>=') && compare(found, values[1]!, '<='));
  }
  return foundValues.some(found => compare(found, values[0]!, operator));
}

function directSearchAttribute(workflow: WorkflowVisibilityDocument, name: string): unknown[] | undefined {
  const values: Record<string, unknown> = {
    WorkflowId: workflow.workflowId,
    RunId: workflow.runId,
    WorkflowType: workflow.workflowType,
    TaskQueue: workflow.taskQueue,
    ExecutionStatus: workflow.executionStatus,
    StartTime: workflow.startTime,
    CloseTime: workflow.closeTime,
    ExecutionTime: workflow.executionTime,
    TemporalNamespaceDivision: workflow.temporalNamespaceDivision,
    ExecutionDuration: workflow.executionDurationNs,
    HistoryLength: workflow.historyLength,
    HistorySizeBytes: workflow.historySizeBytes,
    StateTransitionCount: workflow.stateTransitionCountForVisibility,
  };
  return Object.hasOwn(values, name) ? values[name] == null ? [] : [values[name]] : undefined;
}

function comparable(value: unknown): string | number | boolean {
  if (typeof value === 'number' || typeof value === 'boolean') return value;
  return String(value);
}

function compare(
  left: unknown,
  right: string | number | boolean,
  operator: '=' | '>' | '>=' | '<' | '<=',
): boolean {
  if (operator === '=') return comparable(left) === comparable(right);
  if (typeof left === 'string' && typeof right === 'string') {
    if (operator === '>') return left > right;
    if (operator === '>=') return left >= right;
    if (operator === '<') return left < right;
    return left <= right;
  }
  const leftNumber = Number(left);
  const rightNumber = Number(right);
  if (!Number.isFinite(leftNumber) || !Number.isFinite(rightNumber)) return false;
  if (operator === '>') return leftNumber > rightNumber;
  if (operator === '>=') return leftNumber >= rightNumber;
  if (operator === '<') return leftNumber < rightNumber;
  return leftNumber <= rightNumber;
}

