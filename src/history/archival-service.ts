import type { temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../temporal-proto.js';
import type {
  NamespaceRecord,
  WorkflowFilter,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowRecord,
  WorkflowSortValue,
  WorkflowStatus,
} from '../domain.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { eventAttributes, historyEventId } from './events.js';
import { type ApiRequest, RpcError } from '../transport/grpc.js';
import { boundedPageSize } from '../transport/page-size.js';
import { isOpenWorkflow } from './workflow-service-helpers.js';
import { assertArchivalUriAllowed, defaultArchivalUri, parseArchivalUri, validateArchivalUri } from './archival-uri.js';
import type { ArchiveObjectStoreProviderRegistry } from './archive-storage.js';
import { type HistoryArchiver, historyArchiverForUri } from './history-archival.js';
import {
  type ArchivedSearchAttribute,
  type ArchivedVisibilityExecution,
  type VisibilityArchiver,
  visibilityArchiverForUri,
} from './visibility-archival.js';
import { systemSearchAttributes } from '../search-attributes.js';
import { remapSearchAttributePayloads } from '../search-attribute-aliases.js';
import { isVisibilityMembershipType, negateVisibilityQueryExpression, tokenizeText } from '../visibility-query.js';
import { parseDateTimeString } from '../datetime.js';
import { compareVisibilityStrings, visibilitySortOrderVersion } from '../visibility-order.js';
import {
  activityArchetypeId,
  nexusOperationArchetypeId,
  syntheticWorkflowTypes,
  workflowArchetypeId,
} from '../chasm/archetypes.js';
import { isClearedSearchAttributePayload, workflowSearchAttributesFromHistory } from './workflow-execution-info.js';

const ArchivalState = temporal.api.enums.v1.ArchivalState;

/** The History-store operations the archival subsystem uses. */
export type ArchivalStore = Pick<NativeAsyncEventStore,
  | 'listArchivedWorkflows'
  | 'listArchivedWorkflowsPage'
  | 'listCustomSearchAttributes'
  | 'listHistoryPage'
>;

/** Pagination state decoded from a visibility list page token. */
export interface VisibilityListPageState {
  mode: 'cursor' | 'offset';
  offset: number;
  queryTime: number;
  cursor?: WorkflowListCursor;
  request?: string;
}

/**
 * Everything `ArchivalService` needs from the rest of the History service: namespace resolution,
 * visibility query/page-token parsing and the workflow execution info projection, which are shared
 * with live (non-archived) visibility and stay owned by `TemporalWorkflowService`.
 */
export interface ArchivalServiceDependencies {
  readonly store: ArchivalStore;
  /** Object-store providers for custom archival URI schemes. */
  readonly archiveObjectStoreProviders: ArchiveObjectStoreProviderRegistry;
  /** Resolves a request's namespace name (NOT_FOUND when it does not exist). */
  getNamespaceAsync(namespace: unknown): Promise<NamespaceRecord>;
  requireNamespaceByIdAsync(namespaceId: unknown): Promise<NamespaceRecord>;
  searchAttributeValueSizeLimitForNamespace(namespaceName: string): number;
  autoResetPointsLimitForNamespace(namespaceName: string): number;
  parseVisibilityQueryAsync(query: string, namespaceId: string, queryTime?: number): Promise<WorkflowFilter>;
  visibilityListPageState(
    token: Uint8Array | undefined,
    allowCursor?: boolean,
    requestIdentity?: string,
  ): VisibilityListPageState;
  workflowExecutionInfo(
    record: WorkflowRecord,
    history: Uint8Array[],
    historySizeBytes?: number,
    maximumSearchAttributeValueSizeBytes?: number,
    maximumAutoResetPoints?: number,
    aliases?: Record<string, string>,
  ): Record<string, unknown>;
}

/**
 * Service-side archival: picks the history and visibility archiver for a namespace from its archival
 * configuration, validates archival configuration when namespaces are registered or updated, reads a
 * closed workflow's History and projects its Search Attributes for archiving, and serves
 * ListArchivedWorkflowExecutions (from the namespace's visibility archiver when visibility archival is
 * enabled, otherwise from the store's archived-workflow records). The archivers themselves live in
 * `history-archival.ts` / `visibility-archival.ts`; URI parsing and policy in `archival-uri.ts`.
 *
 * Invariants:
 * - An archiver is only constructed for a URI that passed the operator allow-list
 *   (`assertArchivalUriAllowed`), and custom URI schemes must have a registered storage provider.
 * - An unspecified archival state resolves to ENABLED exactly when a default archival directory is
 *   configured, both at registration and when evaluating whether archival is enabled.
 * - Archived visibility pages are evaluated at the first page's query time, so later archives do not
 *   shift the result set of an in-progress listing.
 */
export class ArchivalService {
  constructor(private readonly deps: ArchivalServiceDependencies) {}

  archivalEnabled(state: number, uri: string, environmentVariable: string): boolean {
    if (state === ArchivalState.ARCHIVAL_STATE_ENABLED) return true;
    if (state === ArchivalState.ARCHIVAL_STATE_DISABLED) return false;
    return Boolean(uri.trim() || defaultArchivalUri(environmentVariable));
  }

  historyArchiverForNamespace(namespace: NamespaceRecord): HistoryArchiver {
    const uri = namespace.historyArchivalUri || defaultArchivalUri('TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY');
    assertArchivalUriAllowed(uri);
    return historyArchiverForUri(uri, this.deps.archiveObjectStoreProviders);
  }

  visibilityArchiverForNamespace(namespace: NamespaceRecord): VisibilityArchiver {
    const uri = namespace.visibilityArchivalUri || defaultArchivalUri('TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY');
    assertArchivalUriAllowed(uri);
    return visibilityArchiverForUri(uri, this.deps.archiveObjectStoreProviders);
  }

  private validateArchivalStorageUri(uri: string, required: boolean): string {
    const validated = validateArchivalUri(uri, required);
    if (!validated) return validated;
    assertArchivalUriAllowed(validated);
    const parsed = parseArchivalUri(validated);
    if (parsed.kind === 'custom' && !this.deps.archiveObjectStoreProviders.hasUri(validated)) {
      throw new Error(`Archival URI scheme ${parsed.scheme} has no registered storage provider`);
    }
    return validated;
  }

  namespaceArchivalConfig(
    requestedState: unknown,
    requestedUri: unknown,
    environmentVariable: string,
    fieldName: string,
  ): { state: number; uri: string } {
    const archivalState = temporal.api.enums.v1.ArchivalState;
    const providedState = Number(requestedState ?? archivalState.ARCHIVAL_STATE_UNSPECIFIED);
    if (![archivalState.ARCHIVAL_STATE_UNSPECIFIED, archivalState.ARCHIVAL_STATE_DISABLED,
      archivalState.ARCHIVAL_STATE_ENABLED].includes(providedState)) {
      throw new RpcError(status.INVALID_ARGUMENT, `${fieldName} archival state is invalid`);
    }
    const defaultUri = defaultArchivalUri(environmentVariable);
    const state = providedState === archivalState.ARCHIVAL_STATE_UNSPECIFIED
      ? defaultUri ? archivalState.ARCHIVAL_STATE_ENABLED : archivalState.ARCHIVAL_STATE_DISABLED
      : providedState;
    const uriValue = typeof requestedUri === 'string' ? requestedUri.trim() : '';
    const uri = uriValue || defaultUri;
    try {
      return { state, uri: this.validateArchivalStorageUri(uri, state === archivalState.ARCHIVAL_STATE_ENABLED) };
    } catch (error) {
      throw new RpcError(status.INVALID_ARGUMENT, error instanceof Error ? error.message : `${fieldName} archival URI is invalid`);
    }
  }

  updatedNamespaceArchivalConfig(
    currentState: number,
    currentUri: string,
    requestedState: unknown,
    requestedUri: unknown,
    environmentVariable: string,
    fieldName: string,
  ): { state: number; uri: string } {
    const archivalState = temporal.api.enums.v1.ArchivalState;
    const providedState = Number(requestedState ?? archivalState.ARCHIVAL_STATE_UNSPECIFIED);
    if (![archivalState.ARCHIVAL_STATE_UNSPECIFIED, archivalState.ARCHIVAL_STATE_DISABLED,
      archivalState.ARCHIVAL_STATE_ENABLED].includes(providedState)) {
      throw new RpcError(status.INVALID_ARGUMENT, `${fieldName} archival state is invalid`);
    }
    const state = providedState === archivalState.ARCHIVAL_STATE_UNSPECIFIED ? currentState : providedState;
    const suppliedUri = typeof requestedUri === 'string' ? requestedUri.trim() : '';
    const uri = suppliedUri || currentUri || defaultArchivalUri(environmentVariable);
    try {
      return { state, uri: this.validateArchivalStorageUri(uri, state === archivalState.ARCHIVAL_STATE_ENABLED) };
    } catch (error) {
      throw new RpcError(status.INVALID_ARGUMENT, error instanceof Error ? error.message : `${fieldName} archival URI is invalid`);
    }
  }

  async archivedSearchAttributes(
    namespaceId: string,
    history: Uint8Array[],
    reportedProblems?: string[],
    workflow?: Pick<WorkflowKey, 'workflowId' | 'runId'>,
  ): Promise<Record<string, ArchivedSearchAttribute>> {
    const [customTypes, namespace] = await Promise.all([
      this.deps.store.listCustomSearchAttributes(namespaceId),
      this.deps.requireNamespaceByIdAsync(namespaceId),
    ]);
    const types = { ...systemSearchAttributes, ...customTypes };
    const maximumSearchAttributeValueSizeBytes = this.deps.searchAttributeValueSizeLimitForNamespace(namespace.name);
    const maximumAutoResetPoints = this.deps.autoResetPointsLimitForNamespace(namespace.name);
    const indexedFields = workflowSearchAttributesFromHistory(
      history, reportedProblems, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
    )?.indexedFields as Record<string, unknown> | undefined;
    const result: Record<string, ArchivedSearchAttribute> = {};
    for (const [name, payloadValue] of Object.entries(indexedFields ?? {})) {
      const attributeType = types[name];
      if (attributeType === undefined || isClearedSearchAttributePayload(payloadValue)) continue;
      const payload = payloadValue as { data?: unknown; metadata?: Record<string, unknown> };
      if (!(payload.data instanceof Uint8Array)) continue;
      const rawEncoding = payload.metadata?.encoding;
      const encoding = rawEncoding instanceof Uint8Array
        ? Buffer.from(rawEncoding).toString('utf8') : String(rawEncoding ?? '');
      const serialized = Buffer.from(payload.data).toString('utf8');
      let decoded: unknown;
      try {
        if (encoding === 'json/plain') decoded = JSON.parse(serialized) as unknown;
        else if (encoding === 'binary/plain') decoded = serialized;
        else continue;
      } catch {
        continue;
      }
      const indexedValueType = temporal.api.enums.v1.IndexedValueType;
      let values: Array<string | number | boolean>;
      if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST) {
        if (!Array.isArray(decoded) || decoded.some(value => typeof value !== 'string')) continue;
        values = decoded as string[];
      } else if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD ||
        attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
        if (typeof decoded !== 'string') continue;
        values = [decoded];
      } else if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_BOOL) {
        if (typeof decoded !== 'boolean') continue;
        values = [decoded];
      } else if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT ||
        attributeType === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE) {
        if (typeof decoded !== 'number' || !Number.isFinite(decoded) ||
          (attributeType === indexedValueType.INDEXED_VALUE_TYPE_INT && !Number.isInteger(decoded))) continue;
        values = [decoded];
      } else if (attributeType === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) {
        const milliseconds = typeof decoded === 'string' ? parseDateTimeString(decoded)
          : typeof decoded === 'number' ? decoded / 1_000_000 : Number.NaN;
        if (!Number.isFinite(milliseconds)) continue;
        values = [milliseconds];
      } else continue;
      result[name] = { attributeType, values };
    }
    const startedEvent = history.find(data => historyEventId(data) === 1);
    const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    for (const [name, value] of [
      ['ParentWorkflowId', started?.parentWorkflowExecution?.workflowId],
      ['ParentRunId', started?.parentWorkflowExecution?.runId],
      ['RootWorkflowId', started?.rootWorkflowExecution?.workflowId ?? workflow?.workflowId],
      ['RootRunId', started?.rootWorkflowExecution?.runId ?? workflow?.runId],
    ] as Array<[string, unknown]>) {
      if (typeof value !== 'string' || !value || types[name] === undefined) continue;
      result[name] = { attributeType: types[name]!, values: [value] };
    }
    return result;
  }

  private archivedVisibilityValues(
    archived: ArchivedVisibilityExecution,
    attributeName: string,
  ): Array<string | number | boolean> | undefined {
    const workflow = archived.workflow;
    switch (attributeName) {
      case 'WorkflowId': return [workflow.workflowId];
      case 'RunId': return [workflow.runId];
      case 'WorkflowType': return [workflow.workflowType];
      case 'TaskQueue': return [workflow.taskQueue];
      case 'ExecutionStatus': {
        const values: Record<WorkflowStatus, string> = {
          running: 'Running', completed: 'Completed', failed: 'Failed', canceled: 'Canceled',
          terminated: 'Terminated', 'continued-as-new': 'ContinuedAsNew', 'timed-out': 'TimedOut', paused: 'Paused',
        };
        return [values[workflow.status]];
      }
      case 'StartTime': return [workflow.startTime];
      case 'CloseTime': return workflow.closeTime === null ? undefined : [workflow.closeTime];
      case 'ExecutionTime': return [workflow.executionTime ?? workflow.startTime];
      case 'ExecutionDuration': return workflow.closeTime === null ? undefined
        : [(workflow.closeTime - (workflow.executionTime ?? workflow.startTime)) * 1_000_000];
      case 'HistoryLength': return [workflow.nextEventId - 1];
      case 'HistorySizeBytes': return workflow.historySizeBytes === undefined
        ? undefined : [workflow.historySizeBytes];
      case 'StateTransitionCount': return workflow.stateTransitionCount === undefined
        ? undefined : [workflow.stateTransitionCount];
      case 'TemporalNamespaceDivision': {
        const division = workflow.workflowType === syntheticWorkflowTypes.standaloneActivity
          ? activityArchetypeId
          : workflow.workflowType === syntheticWorkflowTypes.internalNexusHttp ||
            workflow.workflowType === syntheticWorkflowTypes.standaloneNexusOperation
            ? nexusOperationArchetypeId : workflowArchetypeId;
        return [String(division)];
      }
      default: return archived.searchAttributes[attributeName]?.values;
    }
  }

  private archivedVisibilityMatches(
    archived: ArchivedVisibilityExecution,
    filter: WorkflowFilter,
  ): boolean {
    const workflow = archived.workflow;
    if (!filter.includeInternal && [
      syntheticWorkflowTypes.standaloneActivity,
      syntheticWorkflowTypes.internalNexusHttp,
      syntheticWorkflowTypes.standaloneNexusOperation,
    ].includes(workflow.workflowType as typeof syntheticWorkflowTypes[keyof typeof syntheticWorkflowTypes])) return false;
    if (filter.status && workflow.status !== filter.status) return false;
    if (filter.openOnly && !isOpenWorkflow(workflow.status)) return false;
    if (filter.excludeRunning && isOpenWorkflow(workflow.status)) return false;
    if (filter.workflowId !== undefined && workflow.workflowId !== filter.workflowId) return false;
    if (filter.runId !== undefined && workflow.runId !== filter.runId) return false;
    if (filter.workflowType !== undefined && workflow.workflowType !== filter.workflowType) return false;
    if (filter.taskQueue !== undefined && workflow.taskQueue !== filter.taskQueue) return false;
    if (filter.startTimeAfter !== undefined && workflow.startTime < filter.startTimeAfter) return false;
    if (filter.startTimeBefore !== undefined && workflow.startTime > filter.startTimeBefore) return false;
    return !filter.visibilityQuery || this.archivedVisibilityExpressionMatches(archived, filter.visibilityQuery);
  }

  private archivedVisibilityExpressionMatches(
    archived: ArchivedVisibilityExecution,
    expression: NonNullable<WorkflowFilter['visibilityQuery']>,
  ): boolean {
    if (expression.kind === 'and') {
      return this.archivedVisibilityExpressionMatches(archived, expression.left) &&
        this.archivedVisibilityExpressionMatches(archived, expression.right);
    }
    if (expression.kind === 'or') {
      return this.archivedVisibilityExpressionMatches(archived, expression.left) ||
        this.archivedVisibilityExpressionMatches(archived, expression.right);
    }
    if (expression.kind === 'not') {
      return this.archivedVisibilityExpressionMatches(archived, negateVisibilityQueryExpression(expression.expression));
    }
    if (expression.kind !== 'predicate') return false;
    const actual = this.archivedVisibilityValues(archived, expression.attributeName);
    const { operator, values, attributeType } = expression;
    if (operator === 'IS NULL') return !actual?.length;
    if (operator === 'IS NOT NULL') return Boolean(actual?.length);
    if (!actual?.length) return isVisibilityMembershipType(attributeType) &&
      (operator === '!=' || operator === 'NOT IN' || operator === 'NOT STARTS_WITH');
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    const textAttribute = attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT;
    const matchesAny = (predicate: (actualValue: string | number | boolean) => boolean): boolean =>
      actual.some(predicate);
    if (textAttribute && (operator === '=' || operator === '!=')) {
      const actualTokens = actual.flatMap(value => typeof value === 'string' ? tokenizeText(value) : []);
      const queryTokens = values.flatMap(value => tokenizeText(String(value)));
      const matches = actualTokens.some(value => queryTokens.includes(value));
      return operator === '!=' ? !matches : matches;
    }
    const equal = (left: string | number | boolean, right: string | number | boolean): boolean =>
      typeof left === 'number' && typeof right === 'number' ? left === right : String(left) === String(right);
    let matches: boolean;
    if (operator === '=') matches = matchesAny(item => values.some(value => equal(item, value)));
    else if (operator === '!=') matches = !matchesAny(item => values.some(value => equal(item, value)));
    else if (operator === 'IN') matches = matchesAny(item => values.some(value => equal(item, value)));
    else if (operator === 'NOT IN') matches = !matchesAny(item => values.some(value => equal(item, value)));
    else if (operator === 'BETWEEN') {
      const compare = (item: string | number | boolean, value: string | number | boolean): number =>
        typeof item === 'number' && typeof value === 'number'
          ? item - value
          : compareVisibilityStrings(String(item), String(value));
      matches = matchesAny(item => compare(item, values[0]!) >= 0 && compare(item, values[1]!) <= 0);
    }
    else if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
      const prefix = String(values[0] ?? '');
      const matching = matchesAny(item => String(item).startsWith(prefix));
      matches = operator === 'NOT STARTS_WITH' ? !matching : matching;
    } else {
      const compare = (item: string | number | boolean, value: string | number | boolean): number =>
        typeof item === 'number' && typeof value === 'number' ? item - value : compareVisibilityStrings(String(item), String(value));
      matches = matchesAny(item => {
        const order = compare(item, values[0]!);
        switch (operator) {
          case '>': return order > 0;
          case '>=': return order >= 0;
          case '<': return order < 0;
          case '<=': return order <= 0;
          default: return false;
        }
      });
    }
    return matches;
  }

  private archivedVisibilityOrderValue(
    archived: ArchivedVisibilityExecution,
    attributeName: string,
  ): string | number | boolean | undefined {
    return this.archivedVisibilityValues(archived, attributeName)?.[0];
  }

  private archivedVisibilitySortValues(
    archived: ArchivedVisibilityExecution,
    filter: WorkflowFilter,
  ): WorkflowSortValue[] {
    if (filter.orderBy?.length) {
      return [
        ...filter.orderBy.map(order => this.archivedVisibilityOrderValue(archived, order.attributeName) ?? null),
        archived.workflow.runId,
        archived.workflow.workflowId,
      ];
    }
    if (filter.visibilityQuerySpecified) {
      return [archived.workflow.closeTime, archived.workflow.startTime,
        archived.workflow.runId, archived.workflow.workflowId];
    }
    return [archived.workflow.startTime, archived.workflow.workflowId, archived.workflow.runId];
  }

  private compareArchivedVisibilityValues(
    left: readonly WorkflowSortValue[],
    right: readonly WorkflowSortValue[],
    filter: WorkflowFilter,
  ): number {
    const compare = (a: WorkflowSortValue, b: WorkflowSortValue): number => {
      if (a === null || b === null) return a === b ? 0 : a === null ? 1 : -1;
      return typeof a === 'number' && typeof b === 'number' ? a - b : compareVisibilityStrings(String(a), String(b));
    };
    if (filter.orderBy?.length) {
      if (left.length !== filter.orderBy.length + 2 || right.length !== left.length) {
        throw new TypeError('Workflow visibility cursor does not match the current sort order');
      }
      for (let index = 0; index < filter.orderBy.length; index++) {
        const order = filter.orderBy[index]!;
        const difference = compare(left[index]!, right[index]!);
        if (difference) return order.direction === 'ASC' ? difference : -difference;
      }
      return compare(left.at(-2)!, right.at(-2)!) || compare(left.at(-1)!, right.at(-1)!);
    }
    const expectedLength = filter.visibilityQuerySpecified ? 4 : 3;
    if (left.length !== expectedLength || right.length !== expectedLength) {
      throw new TypeError('Workflow visibility cursor does not match the current sort order');
    }
    if (filter.visibilityQuerySpecified) {
      const leftClose = left[0] === null ? Number.NEGATIVE_INFINITY : Number(left[0]);
      const rightClose = right[0] === null ? Number.NEGATIVE_INFINITY : Number(right[0]);
      return rightClose - leftClose || Number(right[1]) - Number(left[1]) ||
        compare(left[2]!, right[2]!) || compare(left[3]!, right[3]!);
    }
    return Number(right[0]) - Number(left[0]) || compare(left[1]!, right[1]!) || compare(left[2]!, right[2]!);
  }

  private compareArchivedVisibilityCursor(
    archived: ArchivedVisibilityExecution,
    cursor: WorkflowListCursor,
    filter: WorkflowFilter,
  ): number {
    return this.compareArchivedVisibilityValues(this.archivedVisibilitySortValues(archived, filter), cursor.sortValues, filter);
  }

  private compareArchivedVisibility(
    left: ArchivedVisibilityExecution,
    right: ArchivedVisibilityExecution,
    filter: WorkflowFilter,
  ): number {
    return this.compareArchivedVisibilityValues(
      this.archivedVisibilitySortValues(left, filter),
      this.archivedVisibilitySortValues(right, filter),
      filter,
    );
  }

  async readArchivedWorkflowHistory(key: WorkflowKey, eventCount: number): Promise<Uint8Array[]> {
    const history: Uint8Array[] = [];
    let afterEventId = 0;
    while (afterEventId < eventCount) {
      const page = await this.deps.store.listHistoryPage(
        key, afterEventId, Math.min(256, eventCount - afterEventId), true,
      );
      if (page.length === 0) {
        throw new Error(`Archived workflow ${key.workflowId}/${key.runId} History ended before event ${afterEventId + 1}`);
      }
      history.push(...page);
      afterEventId += page.length;
    }
    return history;
  }

  async listArchivedWorkflowExecutions(request: ApiRequest<Temporal.api.workflowservice.v1.IListArchivedWorkflowExecutionsRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const maximumSearchAttributeValueSizeBytes = this.deps.searchAttributeValueSizeLimitForNamespace(namespace.name);
    const query = String(request.query ?? '');
    const requestIdentity = JSON.stringify([namespace.id, 'archived', query, visibilitySortOrderVersion]);
    const page = this.deps.visibilityListPageState(
      request.nextPageToken as Uint8Array | undefined,
      true,
      requestIdentity,
    );
    const filter = await this.deps.parseVisibilityQueryAsync(query, namespace.id, page.queryTime);
    const pageSize = boundedPageSize(request.pageSize);
    if (this.archivalEnabled(namespace.visibilityArchivalState, namespace.visibilityArchivalUri,
      'TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY')) {
      const archived = await this.visibilityArchiverForNamespace(namespace).list(namespace.id);
      const filtered = archived.filter(record => record.archivedAt <= page.queryTime &&
        this.archivedVisibilityMatches(record, filter));
      filtered.sort((left, right) => this.compareArchivedVisibility(left, right, filter));
      const remaining = page.mode === 'cursor' && page.cursor
        ? filtered.filter(record => this.compareArchivedVisibilityCursor(record, page.cursor!, filter) > 0)
        : filtered.slice(page.offset);
      const records = remaining.slice(0, pageSize);
      const hasMore = remaining.length > pageSize;
      if (hasMore && page.mode === 'cursor' && records.length === 0) {
        throw new Error('Archived workflow visibility page is missing its cursor record');
      }
      const executions = records.map(record => ({
        ...record.executionInfo,
        searchAttributes: remapSearchAttributePayloads(
          record.executionInfo.searchAttributes,
          namespace.customSearchAttributeAliases,
          'to-alias',
        ),
      }));
      const nextOffset = page.offset + executions.length;
      return {
        executions,
        nextPageToken: hasMore
          ? page.mode === 'cursor'
            ? Buffer.from(JSON.stringify({
              version: 2,
              request: requestIdentity,
              cursor: { sortValues: this.archivedVisibilitySortValues(records.at(-1)!, filter) },
              queryTime: page.queryTime,
            }))
            : Buffer.from(JSON.stringify({ offset: nextOffset, queryTime: page.queryTime, request: requestIdentity }))
          : new Uint8Array(),
      };
    }
    const cursorPage = page.mode === 'cursor'
      ? await this.deps.store.listArchivedWorkflowsPage(namespace.id, filter, pageSize + 1, page.cursor)
      : undefined;
    const fetched = cursorPage?.records ?? await this.deps.store.listArchivedWorkflows(namespace.id, filter, pageSize + 1, page.offset);
    const hasMore = fetched.length > pageSize;
    const records = fetched.slice(0, pageSize);
    const nextOffset = page.offset + records.length;
    if (hasMore && page.mode === 'cursor' && !cursorPage?.cursors[records.length - 1]) {
      throw new Error('Archived workflow visibility page is missing its cursor record');
    }
    return {
      executions: records.map(record => this.deps.workflowExecutionInfo(
        record.workflow, record.history, undefined, maximumSearchAttributeValueSizeBytes,
        this.deps.autoResetPointsLimitForNamespace(namespace.name),
        namespace.customSearchAttributeAliases,
      )),
      nextPageToken: hasMore
        ? page.mode === 'cursor'
          ? Buffer.from(JSON.stringify({
            version: 2,
            request: requestIdentity,
            cursor: cursorPage!.cursors[records.length - 1],
            queryTime: page.queryTime,
          }))
          : Buffer.from(JSON.stringify({ offset: nextOffset, queryTime: page.queryTime, request: requestIdentity }))
        : new Uint8Array(),
    };
  }
}

/** Reads a forward page of archived History, using the archiver's paged read when it has one. */
export async function archivedHistoryPage(
  archiver: HistoryArchiver,
  key: WorkflowKey,
  afterEventId: number,
  pageSize: number,
): Promise<Uint8Array[]> {
  if (archiver.listHistoryPage) return archiver.listHistoryPage(key, afterEventId, pageSize);
  return (await archiver.get(key))?.events.slice(afterEventId, afterEventId + pageSize) ?? [];
}

/** Reads a page of archived History backwards from `beforeEventId` (exclusive). */
export async function archivedHistoryPageReverse(
  archiver: HistoryArchiver,
  key: WorkflowKey,
  beforeEventId: number,
  pageSize: number,
): Promise<Uint8Array[]> {
  if (archiver.listHistoryPageReverse) return archiver.listHistoryPageReverse(key, beforeEventId, pageSize);
  const events = (await archiver.get(key))?.events ?? [];
  const endIndex = Math.min(events.length, beforeEventId - 1);
  return events.slice(Math.max(0, endIndex - pageSize), endIndex).reverse();
}
