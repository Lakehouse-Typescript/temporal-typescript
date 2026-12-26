import { createHash } from 'node:crypto';
import { temporal } from '../temporal-proto.js';
import type {
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowRecord,
  WorkflowStatus,
  VisibilityQueryExpression,
  VisibilityQueryOperator,
  VisibilityQueryValue,
} from '../domain.js';
import { isVisibilityMembershipType, negateVisibilityQueryExpression, tokenizeText } from '../visibility-query.js';
import type { WorkflowVisibilityProjectionOutboxItem } from './store.js';
import type { WorkflowVisibilityDocument } from './workflow-visibility.js';

const indexedValueType = temporal.api.enums.v1.IndexedValueType;
const maxSearchWindow = 10_000;
const deepPageSize = 1_000;
const maximumListPageSize = 1_001;
const defaultMaxResponseBytes = 64 * 1024 * 1024;

class VisibilityHttpError extends Error {
  constructor(readonly status: number, message: string, readonly errorType?: string) {
    super(message);
    this.name = 'VisibilityHttpError';
  }
}

/** Comparison operators rendered as an Elasticsearch `range` bound, as upstream's query converter does. */
const rangeBounds: Partial<Record<VisibilityQueryOperator, 'gt' | 'gte' | 'lt' | 'lte'>> = {
  '>': 'gt', '>=': 'gte', '<': 'lt', '<=': 'lte',
};

export interface WorkflowVisibilityReader {
  listWorkflows(namespaceId: string, filter: WorkflowFilter, pageSize: number, offset: number): Promise<WorkflowRecord[]>;
  listWorkflowsAcrossNamespaces(filter: WorkflowFilter, pageSize: number, offset: number): Promise<WorkflowRecord[]>;
  listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>>;
  listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>>;
  countWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number>;
  countWorkflowsAcrossNamespaces(filter: WorkflowFilter): Promise<number>;
  countWorkflowsByStatus(namespaceId: string, filter: WorkflowFilter): Promise<Array<{ status: WorkflowStatus; count: number }>>;
  countWorkflowsAcrossNamespacesByStatus(filter: WorkflowFilter): Promise<Array<{ status: WorkflowStatus; count: number }>>;
  countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>>;
}

export interface WorkflowVisibilityProjectionFailure {
  item: WorkflowVisibilityProjectionOutboxItem;
  error: string;
}

interface ElasticsearchVisibilityOptions {
  url: string;
  index: string;
  username?: string;
  password?: string;
  token?: string;
  requestTimeoutMs?: number;
  maxResponseBytes?: number;
}

interface SearchHit {
  _source: WorkflowVisibilityDocument;
  sort?: unknown[];
}

interface SearchResponse {
  hits?: { hits?: SearchHit[] };
  aggregations?: {
    statuses?: { buckets?: Array<{ key: string; doc_count: number }> };
    workflow_values?: { buckets?: Array<{ key: string; doc_count: number }> };
    search_attributes?: {
      keyword_attribute?: {
        values?: {
          buckets?: Array<{
            key: string;
            doc_count: number;
            workflows?: { doc_count: number };
          }>;
        };
      };
    };
  };
}

export class ElasticsearchVisibilityStore implements WorkflowVisibilityReader {
  private readonly baseUrl: string;
  private readonly indexPath: string;
  private readonly authorization: string | undefined;
  private readonly requestTimeoutMs: number;
  private readonly maxResponseBytes: number;

  constructor(private readonly options: ElasticsearchVisibilityOptions) {
    const parsed = new URL(options.url);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      throw new Error('TEMPORAL_VISIBILITY_URL must use http:// or https://');
    }
    if (!options.index.trim()) throw new Error('TEMPORAL_VISIBILITY_INDEX must not be empty');
    this.baseUrl = parsed.toString().replace(/\/+$/, '');
    this.indexPath = encodeURIComponent(options.index);
    this.authorization = options.token
      ? `Bearer ${options.token}`
      : options.username !== undefined
        ? `Basic ${Buffer.from(`${options.username}:${options.password ?? ''}`).toString('base64')}`
        : undefined;
    this.requestTimeoutMs = options.requestTimeoutMs ?? 10_000;
    this.maxResponseBytes = options.maxResponseBytes ?? defaultMaxResponseBytes;
  }

  async initialize(): Promise<void> {
    const head = await fetch(this.url(`/${this.indexPath}`), {
      method: 'HEAD',
      headers: this.headers(),
      redirect: 'error',
      signal: AbortSignal.timeout(this.requestTimeoutMs),
    });
    const mapping = {
      properties: {
        namespaceId: { type: 'keyword' },
        workflowId: { type: 'keyword' },
        runId: { type: 'keyword' },
        workflowType: { type: 'keyword' },
        taskQueue: { type: 'keyword' },
        status: { type: 'keyword' },
        executionStatus: { type: 'keyword' },
        startTime: { type: 'long' },
        executionTime: { type: 'long' },
        closeTime: { type: 'long' },
        executionDurationNs: { type: 'long' },
        historyLength: { type: 'long' },
        stateTransitionCountForVisibility: { type: 'long' },
        historySizeBytes: { type: 'long' },
        temporalNamespaceDivision: { type: 'keyword' },
        visibilitySearchAttributes: {
          type: 'nested',
          properties: {
            name: { type: 'keyword' },
            type: { type: 'integer' },
            textValues: { type: 'keyword' },
            textTokens: { type: 'keyword' },
            numberValues: { type: 'double' },
            boolValues: { type: 'boolean' },
            sortText: { type: 'keyword' },
            sortNumber: { type: 'double' },
            sortBool: { type: 'boolean' },
          },
        },
      },
    };
    if (head.status === 404) {
      try {
        await this.request(`/${this.indexPath}`, 'PUT', { mappings: mapping });
        return;
      } catch (error) {
        // Another History host may have created the index after our HEAD request.
        if (!(error instanceof VisibilityHttpError) || ![400, 409].includes(error.status) ||
          error.errorType !== 'resource_already_exists_exception') throw error;
      }
    } else if (!head.ok) {
      throw new Error(`Visibility index check returned HTTP ${head.status}`);
    }
    await this.request(`/${this.indexPath}/_mapping`, 'PUT', mapping);
  }

  async applyProjection(
    item: WorkflowVisibilityProjectionOutboxItem,
    document: WorkflowVisibilityDocument | undefined,
  ): Promise<void> {
    const failures = await this.applyProjections([{ item, document }]);
    if (failures[0]) throw new Error(failures[0].error);
  }

  async applyProjections(
    projections: Array<{ item: WorkflowVisibilityProjectionOutboxItem; document: WorkflowVisibilityDocument | undefined }>,
  ): Promise<WorkflowVisibilityProjectionFailure[]> {
    if (projections.length === 0) return [];
    const body = projections.map(({ item, document }) => {
      const operation = document ? 'index' : 'delete';
      const metadata = JSON.stringify({ [operation]: {
        _id: workflowDocumentId(item),
        version: item.revision,
        version_type: 'external_gte',
      } });
      return document ? `${metadata}\n${JSON.stringify(document)}\n` : `${metadata}\n`;
    }).join('');
    let response: unknown;
    try {
      response = await this.request(`/${this.indexPath}/_bulk`, 'POST', body, true);
    } catch (error) {
      if (!(error instanceof VisibilityHttpError) || error.status !== 413) throw error;
      if (projections.length === 1) {
        return [{ item: projections[0]!.item, error: error.message }];
      }
      const splitAt = Math.ceil(projections.length / 2);
      const firstFailures = await this.applyProjections(projections.slice(0, splitAt));
      const secondFailures = await this.applyProjections(projections.slice(splitAt));
      return [...firstFailures, ...secondFailures];
    }
    const result = response as { items?: Array<Record<string, { status?: number; error?: { type?: string; reason?: string } }>> };
    const outcomes = result.items ?? [];
    if (outcomes.length !== projections.length) {
      throw new Error(`Visibility bulk projection returned ${outcomes.length} results for ${projections.length} documents`);
    }
    const failures: WorkflowVisibilityProjectionFailure[] = [];
    for (const [index, entry] of outcomes.entries()) {
      const outcome = Object.values(entry)[0];
      if (!outcome) {
        const item = projections[index]!.item;
        failures.push({
          item,
          error: `Visibility projection for ${item.namespaceId}/${item.workflowId}/${item.runId} returned no result`,
        });
        continue;
      }
      if ((outcome.status ?? 0) >= 200 && (outcome.status ?? 0) < 300) continue;
      if (outcome.status === 409 || (!projections[index]!.document && outcome.status === 404)) continue;
      const item = projections[index]!.item;
      failures.push({
        item,
        error: `Visibility projection for ${item.namespaceId}/${item.workflowId}/${item.runId} failed: ` +
          `${outcome.error?.type ?? outcome.status}: ${outcome.error?.reason ?? 'unknown error'}`,
      });
    }
    return failures;
  }

  async listWorkflows(namespaceId: string, filter: WorkflowFilter, pageSize: number, offset: number): Promise<WorkflowRecord[]> {
    return this.list(filter, pageSize, offset, namespaceId);
  }

  async listWorkflowsAcrossNamespaces(filter: WorkflowFilter, pageSize: number, offset: number): Promise<WorkflowRecord[]> {
    return this.list(filter, pageSize, offset);
  }

  async listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    return this.listCursorPage(filter, pageSize, namespaceId, cursor);
  }

  async listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    return this.listCursorPage(filter, pageSize, undefined, cursor);
  }

  async countWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    return this.count(filter, namespaceId);
  }

  async countWorkflowsAcrossNamespaces(filter: WorkflowFilter): Promise<number> {
    return this.count(filter);
  }

  async countWorkflowsByStatus(namespaceId: string, filter: WorkflowFilter): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.countByStatus(filter, namespaceId);
  }

  async countWorkflowsAcrossNamespacesByStatus(filter: WorkflowFilter): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.countByStatus(filter);
  }

  async countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    const isDivision = attributeName === 'TemporalNamespaceDivision';
    const aggregations = isDivision
      ? {
          workflow_values: {
            terms: { field: 'temporalNamespaceDivision', size: 10_000, missing: '' },
          },
        }
      : {
          search_attributes: {
            nested: { path: 'visibilitySearchAttributes' },
            aggs: {
              keyword_attribute: {
                filter: { bool: { filter: [
                  { term: { 'visibilitySearchAttributes.name': attributeName } },
                  { term: { 'visibilitySearchAttributes.type': indexedValueType.INDEXED_VALUE_TYPE_KEYWORD } },
                ] } },
                aggs: {
                  values: {
                    terms: { field: 'visibilitySearchAttributes.textValues', size: 10_000 },
                    aggs: { workflows: { reverse_nested: {} } },
                  },
                },
              },
            },
          },
        };
    const result = await this.request(`/${this.indexPath}/_search?allow_partial_search_results=false`, 'POST', {
      query: this.query(filter, namespaceId),
      size: 0,
      aggs: aggregations,
    }) as SearchResponse;
    if (isDivision) {
      return (result.aggregations?.workflow_values?.buckets ?? []).map(bucket => ({
        value: bucket.key,
        count: Number(bucket.doc_count),
      })).sort((left, right) => left.value < right.value ? -1 : left.value > right.value ? 1 : 0);
    }
    return (result.aggregations?.search_attributes?.keyword_attribute?.values?.buckets ?? [])
      .map(bucket => ({ value: bucket.key, count: Number(bucket.workflows?.doc_count ?? bucket.doc_count) }))
      .sort((left, right) => left.value < right.value ? -1 : left.value > right.value ? 1 : 0);
  }

  private async list(
    filter: WorkflowFilter,
    requestedPageSize: number,
    requestedOffset: number,
    namespaceId?: string,
  ): Promise<WorkflowRecord[]> {
    const pageSize = Math.max(1, Math.min(maximumListPageSize, Math.trunc(requestedPageSize)));
    const offset = Math.max(0, Math.trunc(requestedOffset));
    const query = this.query(filter, namespaceId);
    const sort = this.sort(filter, namespaceId === undefined);
    if (offset + pageSize <= maxSearchWindow) {
      const response = await this.request(`/${this.indexPath}/_search?allow_partial_search_results=false`, 'POST', {
        query, sort, from: offset, size: pageSize,
      }) as SearchResponse;
      return (response.hits?.hits ?? []).map(hit => workflowRecord(hit._source));
    }

    let after: unknown[] | undefined;
    let remaining = offset;
    while (remaining > 0) {
      const size = Math.min(deepPageSize, remaining);
      const response = await this.searchPage(query, sort, size, after);
      const hits = response.hits?.hits ?? [];
      if (!hits.length) return [];
      after = hits[hits.length - 1]?.sort;
      remaining -= hits.length;
      if (hits.length < size) return [];
    }
    const response = await this.searchPage(query, sort, pageSize, after);
    return (response.hits?.hits ?? []).map(hit => workflowRecord(hit._source));
  }

  private async listCursorPage(
    filter: WorkflowFilter,
    requestedPageSize: number,
    namespaceId?: string,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    const pageSize = Math.max(1, Math.min(maximumListPageSize, Math.trunc(requestedPageSize)));
    const query = this.query(filter, namespaceId);
    const sort = this.sort(filter, namespaceId === undefined);
    const sortValues = cursor?.sortValues;
    if (sortValues && sortValues.length !== sort.length) {
      throw new TypeError('Workflow visibility cursor does not match the current sort order');
    }
    const response = await this.searchPage(query, sort, pageSize, sortValues);
    const hits = response.hits?.hits ?? [];
    return {
      records: hits.map(hit => workflowRecord(hit._source)),
      cursors: hits.map(hit => {
        if (!Array.isArray(hit.sort) || hit.sort.some(value =>
          value !== null && typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean')) {
          throw new Error('Visibility search response did not include a valid sort cursor');
        }
        return { sortValues: hit.sort as Array<string | number | boolean | null> };
      }),
    };
  }

  private async searchPage(
    query: Record<string, unknown>,
    sort: Array<Record<string, unknown>>,
    size: number,
    after?: unknown[],
  ): Promise<SearchResponse> {
    return await this.request(`/${this.indexPath}/_search?allow_partial_search_results=false`, 'POST', {
      query, sort, size, ...(after === undefined ? {} : { search_after: after }),
    }) as SearchResponse;
  }

  private async count(filter: WorkflowFilter, namespaceId?: string): Promise<number> {
    const result = await this.request(`/${this.indexPath}/_count`, 'POST', {
      query: this.query(filter, namespaceId),
    }) as { count?: number; _shards?: { failed?: number } };
    const failedShards = Number(result._shards?.failed ?? 0);
    if (failedShards > 0) throw new Error(`Visibility count returned failures from ${failedShards} search shards`);
    return Number(result.count ?? 0);
  }

  private async countByStatus(
    filter: WorkflowFilter,
    namespaceId?: string,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    const result = await this.request(`/${this.indexPath}/_search?allow_partial_search_results=false`, 'POST', {
      query: this.query(filter, namespaceId),
      size: 0,
      aggs: { statuses: { terms: { field: 'status', size: 16 } } },
    }) as SearchResponse;
    return (result.aggregations?.statuses?.buckets ?? [])
      .map(bucket => ({ status: bucket.key as WorkflowStatus, count: Number(bucket.doc_count) }));
  }

  private query(filter: WorkflowFilter, namespaceId?: string): Record<string, unknown> {
    const clauses: unknown[] = [];
    if (namespaceId !== undefined) clauses.push({ term: { namespaceId } });
    if (!filter.includeInternal) clauses.push({ bool: { must_not: [{ terms: { workflowType: [
      '__temporal_standalone_activity__', '__temporal_nexus_http__', '__temporal_standalone_nexus_operation__',
    ] } }] } });
    if (filter.status !== undefined) clauses.push({ term: { status: filter.status } });
    if (filter.openOnly) clauses.push({ terms: { status: ['running', 'paused'] } });
    if (filter.excludeRunning) clauses.push({ bool: { must_not: [{ terms: { status: ['running', 'paused'] } }] } });
    if (filter.workflowId !== undefined) clauses.push({ term: { workflowId: filter.workflowId } });
    if (filter.runId !== undefined) clauses.push({ term: { runId: filter.runId } });
    if (filter.workflowType !== undefined) clauses.push({ term: { workflowType: filter.workflowType } });
    if (filter.taskQueue !== undefined) clauses.push({ term: { taskQueue: filter.taskQueue } });
    if (filter.startTimeAfter !== undefined || filter.startTimeBefore !== undefined) {
      clauses.push({ range: { startTime: {
        ...(filter.startTimeAfter === undefined ? {} : { gte: filter.startTimeAfter }),
        ...(filter.startTimeBefore === undefined ? {} : { lte: filter.startTimeBefore }),
      } } });
    }
    if (filter.closeTimeAfter !== undefined || filter.closeTimeBefore !== undefined) {
      clauses.push({ range: { closeTime: {
        ...(filter.closeTimeAfter === undefined ? {} : { gte: filter.closeTimeAfter }),
        ...(filter.closeTimeBefore === undefined ? {} : { lte: filter.closeTimeBefore }),
      } } });
    }
    if (filter.visibilityQuery) clauses.push(this.expression(filter.visibilityQuery));
    return { bool: { filter: clauses } };
  }

  private expression(expression: VisibilityQueryExpression): Record<string, unknown> {
    if (expression.kind === 'and') return { bool: { filter: [this.expression(expression.left), this.expression(expression.right)] } };
    if (expression.kind === 'or') return { bool: { should: [this.expression(expression.left), this.expression(expression.right)], minimum_should_match: 1 } };
    if (expression.kind === 'not') return this.expression(negateVisibilityQueryExpression(expression.expression));
    if (expression.kind === 'predicate') {
      return this.attributePredicate(expression.attributeName, expression.attributeType, expression.operator, expression.values);
    }
    throw new Error(`Unsupported Visibility expression kind: ${expression.kind}`);
  }

  private attributePredicate(
    name: string,
    type: number,
    operator: VisibilityQueryOperator,
    values: VisibilityQueryValue[],
  ): Record<string, unknown> {
    const systemField = systemVisibilityField(name);
    const direct = systemField !== undefined;
    const nested = (predicate?: Record<string, unknown>): Record<string, unknown> => ({ nested: {
      path: 'visibilitySearchAttributes',
      query: { bool: { filter: [
        { term: { 'visibilitySearchAttributes.name': name } },
        { term: { 'visibilitySearchAttributes.type': type } },
        ...(predicate ? [predicate] : []),
      ] } },
    } });
    if (operator === 'IS NULL') {
      const exists = direct
        ? { exists: { field: systemField } }
        : nested();
      return { bool: { must_not: [exists] } };
    }
    if (operator === 'IS NOT NULL') return direct
      ? { exists: { field: systemField } }
      : nested();

    const text = type === indexedValueType.INDEXED_VALUE_TYPE_TEXT;
    const numeric = type === indexedValueType.INDEXED_VALUE_TYPE_INT ||
      type === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE || type === indexedValueType.INDEXED_VALUE_TYPE_DATETIME;
    const boolean = type === indexedValueType.INDEXED_VALUE_TYPE_BOOL;
    const valueField = direct ? systemField! : text ? 'visibilitySearchAttributes.textTokens'
      : numeric ? 'visibilitySearchAttributes.numberValues'
        : boolean ? 'visibilitySearchAttributes.boolValues' : 'visibilitySearchAttributes.textValues';
    // A Text value is compared token by token: like the SQL and Cassandra stores (and upstream's
    // `match` query), `=` holds when the attribute contains any of the value's tokens.
    const queryValues = text ? [...new Set(values.flatMap(value => tokenizeText(String(value))))] : values;
    const terms = (entries: VisibilityQueryValue[]): Record<string, unknown> => ({ terms: { [valueField]: entries } });
    const rangeBound = rangeBounds[operator];
    let match: Record<string, unknown>;
    if (operator === 'BETWEEN') {
      match = { range: { [valueField]: { gte: values[0], lte: values[1] } } };
    } else if (rangeBound !== undefined) {
      match = { range: { [valueField]: { [rangeBound]: values[0] } } };
    } else if (operator === 'IN' || operator === 'NOT IN') {
      if (!values.length) return operator === 'IN' ? { match_none: {} } : { match_all: {} };
      match = terms(queryValues);
    } else if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
      match = { prefix: { [direct ? valueField : 'visibilitySearchAttributes.textValues']: String(values[0] ?? '') } };
    } else if (text && queryValues.length !== 1) {
      match = terms(queryValues);
    } else {
      match = { term: { [valueField]: queryValues[0] ?? '' } };
    }

    if (operator === '!=' || operator === 'NOT IN' || operator === 'NOT STARTS_WITH') {
      if (direct) return { bool: { filter: [{ exists: { field: valueField } }], must_not: [match] } };
      // Missing attributes match negated membership, but a scalar comparison needs a value.
      if (isVisibilityMembershipType(type)) return { bool: { must_not: [nested(match)] } };
      return nested({ bool: { must_not: [match] } });
    }
    return direct ? match : nested(match);
  }

  private sort(filter: WorkflowFilter, crossNamespace: boolean): Array<Record<string, unknown>> {
    const sorts: Array<Record<string, unknown>> = [];
    if (filter.orderBy?.length) {
      for (const order of filter.orderBy) {
        const direction = order.direction.toLowerCase();
        const directField = systemVisibilityField(order.attributeName);
        if (directField) {
          sorts.push({ [directField]: { order: direction, missing: direction === 'asc' ? '_last' : '_first' } });
          continue;
        }
        const valueField = order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL ? 'sortBool'
          : order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
            order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE ||
            order.attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME ? 'sortNumber' : 'sortText';
        sorts.push({ [`visibilitySearchAttributes.${valueField}`]: {
          order: direction,
          missing: direction === 'asc' ? '_last' : '_first',
          nested: { path: 'visibilitySearchAttributes', filter: { bool: { filter: [
            { term: { 'visibilitySearchAttributes.name': order.attributeName } },
            { term: { 'visibilitySearchAttributes.type': order.attributeType } },
          ] } } },
        } });
      }
    } else if (filter.visibilityQuerySpecified) {
      sorts.push({ closeTime: { order: 'desc', missing: '_first' } });
      sorts.push({ startTime: { order: 'desc' } });
    } else {
      sorts.push({ startTime: { order: 'desc' } });
    }
    const appendStableSort = (field: string): void => {
      if (sorts.some(sortField => Object.prototype.hasOwnProperty.call(sortField, field))) return;
      sorts.push({ [field]: { order: 'asc' } });
    };
    if (!filter.orderBy?.length && !filter.visibilityQuerySpecified) {
      appendStableSort('workflowId');
      if (crossNamespace) appendStableSort('namespaceId');
      appendStableSort('runId');
    } else {
      appendStableSort('runId');
      if (crossNamespace) appendStableSort('namespaceId');
      appendStableSort('workflowId');
    }
    return sorts;
  }

  private headers(): HeadersInit {
    return {
      accept: 'application/json',
      ...(this.authorization ? { authorization: this.authorization } : {}),
    };
  }

  private url(path: string): string {
    return this.baseUrl + path;
  }

  private async request(path: string, method: string, body?: unknown, ndjson = false): Promise<unknown> {
    const response = await fetch(this.url(path), {
      method,
      headers: {
        ...this.headers(),
        ...(body === undefined ? {} : { 'content-type': ndjson ? 'application/x-ndjson' : 'application/json' }),
      },
      ...(body === undefined ? {} : { body: ndjson || typeof body === 'string' ? body as string : JSON.stringify(body) }),
      redirect: 'error',
      signal: AbortSignal.timeout(this.requestTimeoutMs),
    });
    const responseText = await readVisibilityResponseBody(response, this.maxResponseBytes);
    let parsed: unknown = {};
    if (responseText) {
      try { parsed = JSON.parse(responseText) as unknown; }
      catch { if (response.ok) throw new Error(`Visibility endpoint returned invalid JSON (HTTP ${response.status})`); }
    }
    if (!response.ok) {
      const error = typeof parsed === 'object' && parsed !== null && 'error' in parsed
        ? (parsed as { error: unknown }).error : undefined;
      const errorType = typeof error === 'object' && error !== null && 'type' in error && typeof error.type === 'string'
        ? error.type : undefined;
      const detail = error === undefined ? responseText : JSON.stringify(error);
      throw new VisibilityHttpError(response.status,
        `Visibility endpoint returned HTTP ${response.status}: ${detail.slice(0, 1000)}`, errorType);
    }
    return parsed;
  }
}

async function readVisibilityResponseBody(response: Response, maxBytes: number): Promise<string> {
  if (response.status === 204 || !response.body) return '';
  const contentLength = Number(response.headers.get('content-length'));
  if (Number.isFinite(contentLength) && contentLength > maxBytes) {
    await response.body.cancel().catch(() => undefined);
    throw new RangeError(`Visibility response exceeds ${maxBytes} byte limit`);
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new RangeError(`Visibility response exceeds ${maxBytes} byte limit`);
      }
      chunks.push(value);
    }
    return Buffer.concat(chunks, size).toString('utf8');
  } finally {
    reader.releaseLock();
  }
}

function workflowDocumentId(key: WorkflowKey): string {
  return createHash('sha256').update(`${key.namespaceId}\0${key.workflowId}\0${key.runId}`).digest('hex');
}

function workflowRecord(document: WorkflowVisibilityDocument): WorkflowRecord {
  const {
    executionStatus: _executionStatus,
    executionDurationNs: _executionDurationNs,
    historyLength: _historyLength,
    stateTransitionCountForVisibility: _stateTransitionCountForVisibility,
    temporalNamespaceDivision: _temporalNamespaceDivision,
    visibilitySearchAttributes: _visibilitySearchAttributes,
    ...record
  } = document;
  return {
    ...record,
    startTime: Number(record.startTime),
    ...(record.executionTime === undefined ? {} : { executionTime: Number(record.executionTime) }),
    closeTime: record.closeTime === null || record.closeTime === undefined ? null : Number(record.closeTime),
    nextEventId: Number(record.nextEventId),
    ...(record.historySizeBytes === undefined ? {} : { historySizeBytes: Number(record.historySizeBytes) }),
    ...(record.stateTransitionCount === undefined ? {} : { stateTransitionCount: Number(record.stateTransitionCount) }),
  };
}

function systemVisibilityField(name: string): string | undefined {
  const fields: Record<string, string> = {
    WorkflowId: 'workflowId',
    RunId: 'runId',
    WorkflowType: 'workflowType',
    TaskQueue: 'taskQueue',
    ExecutionStatus: 'executionStatus',
    StartTime: 'startTime',
    CloseTime: 'closeTime',
    ExecutionTime: 'executionTime',
    ExecutionDuration: 'executionDurationNs',
    HistoryLength: 'historyLength',
    HistorySizeBytes: 'historySizeBytes',
    StateTransitionCount: 'stateTransitionCountForVisibility',
    TemporalNamespaceDivision: 'temporalNamespaceDivision',
  };
  return fields[name];
}
