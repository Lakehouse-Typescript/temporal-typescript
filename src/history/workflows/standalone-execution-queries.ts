/**
 * Visibility queries over standalone activity and Nexus operation executions: query parsing, store-side candidate
 * filters and projections, local predicate evaluation, paging, counting and group-by.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: none; read-only.
 */
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type {
  WorkflowFilter,
  WorkflowListCursor,
  VisibilityOrder,
  VisibilityQueryExpression,
  VisibilityQueryValue,
  WorkflowRecord,
  WorkflowSortValue,
  WorkflowStatus,
} from '../../domain.js';
import { durationMilliseconds } from '../events.js';
import { compareVisibilityStrings } from '../../visibility-order.js';
import { RpcError } from '../../transport/grpc.js';
import { timestampMilliseconds, visibilityOrderByIndex } from '../workflow-service-helpers.js';
import { standaloneNexusWorkflowType } from '../nexus/nexus-history.js';
import { systemSearchAttributes } from '../../search-attributes.js';
import { remapVisibilityFilterAliases, searchAttributeTypesWithAliases } from '../../search-attribute-aliases.js';
import {
  isVisibilityMembershipType,
  negateVisibilityQueryExpression,
  parseVisibilityOrderBy,
  parseVisibilityQueryExpression,
  tokenizeText,
  VisibilityQueryError,
} from '../../visibility-query.js';
import {
  type StandaloneExecutionQueryOptions,
  type StandaloneExecutionQueryResult,
  activityExecutionQueryAttributes,
  nexusOperationQueryAttributes,
  standaloneActivityWorkflowType,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that StandaloneExecutionQueries uses; see WorkflowServiceHost. */
export type StandaloneExecutionQueriesHost = Pick<WorkflowServiceHost,
  | 'activityExecutionListInfos' | 'asyncStore' | 'countGroupByIndex' | 'listVisibilityWorkflowsPage'
  | 'standaloneActivityWorkflowId' | 'standaloneNexusOperationId' | 'standaloneNexusWorkflowId'
>;

export type StandaloneVisibilityValueReader = (
  info: Record<string, unknown>,
  attributeName: string,
  attributeType?: number,
) => VisibilityQueryValue | VisibilityQueryValue[] | undefined;

export class StandaloneExecutionQueries {
  constructor(private readonly host: StandaloneExecutionQueriesHost) {}

  async parseNexusOperationVisibilityQuery(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<WorkflowFilter> {
    const [customAttributeTypes, namespace] = await Promise.all([
      this.host.asyncStore.listCustomSearchAttributes(namespaceId),
      this.host.asyncStore.getNamespaceById(namespaceId),
    ]);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    const attributeTypes = searchAttributeTypesWithAliases(
      customAttributeTypes,
      namespace.customSearchAttributeAliases,
    );
    const reservedAttributes = [
      'OperationId', 'Endpoint', 'Service', 'Operation', 'RequestId', 'ExecutionStatus',
      'StartTime', 'CloseTime', 'ExecutionTime', 'ExecutionDuration', 'StateTransitionCount', 'StateSizeBytes',
    ];
    if (reservedAttributes.some(name => Object.hasOwn(customAttributeTypes, name) || Object.hasOwn(attributeTypes, name))) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Nexus operation query fields cannot be registered Search Attributes or aliases');
    }
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    const nexusSystemAttributeTypes = {
      ...systemSearchAttributes,
      OperationId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      Endpoint: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      Service: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      Operation: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      RequestId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      StateSizeBytes: indexedValueType.INDEXED_VALUE_TYPE_INT,
    };
    try {
      const orderByIndex = visibilityOrderByIndex(query);
      const filterQuery = orderByIndex === undefined ? query : query.slice(0, orderByIndex).trim();
      const visibilityQuery = parseVisibilityQueryExpression(
        filterQuery,
        attributeTypes,
        nexusSystemAttributeTypes,
        queryTime,
        { datetimeNumbersRequireIntegerNanoseconds: true, requireRfc3339DateString: true },
      );
      const orderBy = orderByIndex === undefined ? undefined : parseVisibilityOrderBy(
        query.slice(orderByIndex).replace(/^ORDER\s+BY\s+/i, ''),
        attributeTypes,
        nexusSystemAttributeTypes,
      );
      return remapVisibilityFilterAliases({
        ...(visibilityQuery ? { visibilityQuery } : {}),
        visibilityQuerySpecified: true,
        ...(orderBy ? { orderBy } : {}),
      }, namespace.customSearchAttributeAliases, 'to-field');
    } catch (error) {
      if (error instanceof VisibilityQueryError) throw new RpcError(status.INVALID_ARGUMENT, error.message);
      throw error;
    }
  }

  async parseNexusOperationCountQueryAsync(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<{ filter: WorkflowFilter; groupByAttribute?: string }> {
    const groupByIndex = this.host.countGroupByIndex(query);
    if (groupByIndex === undefined) {
      return { filter: await this.parseNexusOperationVisibilityQuery(query, namespaceId, queryTime) };
    }
    const groupBy = /^GROUP\s+BY\s+([A-Za-z_][A-Za-z0-9_]*)$/i.exec(query.slice(groupByIndex).trim());
    if (!groupBy) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Count queries support grouping by a single Search Attribute');
    }
    const suppliedName = groupBy[1]!;
    const canonicalName = suppliedName.toLowerCase() === 'executionstatus'
      ? 'ExecutionStatus'
      : suppliedName.toLowerCase() === 'temporalnamespacedivision'
        ? 'TemporalNamespaceDivision'
        : suppliedName;
    const [namespace, customAttributeTypes] = await Promise.all([
      this.host.asyncStore.getNamespaceById(namespaceId),
      this.host.asyncStore.listCustomSearchAttributes(namespaceId),
    ]);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    const fieldName = Object.entries(namespace.customSearchAttributeAliases ?? {})
      .find(([, alias]) => alias === canonicalName)?.[0] ?? canonicalName;
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    if (fieldName !== 'ExecutionStatus' && fieldName !== 'TemporalNamespaceDivision') {
      if (!fieldName.startsWith('TemporalLowCardinalityKeyword') ||
        customAttributeTypes[fieldName] !== indexedValueType.INDEXED_VALUE_TYPE_KEYWORD) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'Count queries support ExecutionStatus, TemporalNamespaceDivision, or registered TemporalLowCardinalityKeyword attributes registered as Keyword');
      }
    }
    return {
      filter: await this.parseNexusOperationVisibilityQuery(query.slice(0, groupByIndex).trim(), namespaceId, queryTime),
      groupByAttribute: fieldName,
    };
  }

  nexusOperationExecutionStatusGroupValue(value: WorkflowStatus): string | undefined {
    switch (value) {
      case 'running':
      case 'continued-as-new':
      case 'paused':
        return 'Running';
      case 'completed': return 'Completed';
      case 'failed': return 'Failed';
      case 'canceled': return 'Canceled';
      case 'terminated': return 'Terminated';
      case 'timed-out': return 'TimedOut';
    }
  }

  nexusOperationExecutionPageQuery(plan: WorkflowFilter): WorkflowFilter {
    const hasLocalPredicate = this.activityExecutionQueryHasLocalPredicate(
      plan.visibilityQuery,
      nexusOperationQueryAttributes,
    );
    const candidateFilter = hasLocalPredicate
      ? this.nexusOperationGuaranteedCandidateFilter(plan.visibilityQuery)
      : {};
    return this.standaloneExecutionPageQuery(
      plan,
      standaloneNexusWorkflowType,
      nexusOperationQueryAttributes,
      candidateFilter,
    );
  }

  private nexusOperationGuaranteedCandidateFilter(
    expression: VisibilityQueryExpression | undefined,
  ): Pick<WorkflowFilter, 'workflowId' | 'startTimeAfter' | 'startTimeBefore' | 'closeTimeAfter' | 'closeTimeBefore'> {
    let operationId: string | undefined;
    let startTimeAfter: number | undefined;
    let startTimeBefore: number | undefined;
    let closeTimeAfter: number | undefined;
    let closeTimeBefore: number | undefined;
    const collect = (candidate: VisibilityQueryExpression): void => {
      if (candidate.kind === 'and') {
        collect(candidate.left);
        collect(candidate.right);
        return;
      }
      if (candidate.kind !== 'predicate') return;
      if (candidate.attributeName === 'OperationId' &&
        (candidate.operator === '=' || candidate.operator === 'IN') && candidate.values.length > 0) {
        const values = [...new Set(candidate.values.map(String))];
        if (values.length === 1) operationId ??= values[0];
      }
      const timeValue = Number(candidate.values[0]);
      if (candidate.attributeName === 'StartTime') {
        if (candidate.operator === '>=' || candidate.operator === '>') {
          startTimeAfter = Math.max(startTimeAfter ?? Number.NEGATIVE_INFINITY, timeValue);
        } else if (candidate.operator === '<=' || candidate.operator === '<') {
          startTimeBefore = Math.min(startTimeBefore ?? Number.POSITIVE_INFINITY, timeValue);
        } else if (candidate.operator === 'BETWEEN') {
          startTimeAfter = Math.max(startTimeAfter ?? Number.NEGATIVE_INFINITY, timeValue);
          startTimeBefore = Math.min(startTimeBefore ?? Number.POSITIVE_INFINITY, Number(candidate.values[1]));
        }
      } else if (candidate.attributeName === 'CloseTime') {
        if (candidate.operator === '>=' || candidate.operator === '>') {
          closeTimeAfter = Math.max(closeTimeAfter ?? Number.NEGATIVE_INFINITY, timeValue);
        } else if (candidate.operator === '<=' || candidate.operator === '<') {
          closeTimeBefore = Math.min(closeTimeBefore ?? Number.POSITIVE_INFINITY, timeValue);
        } else if (candidate.operator === 'BETWEEN') {
          closeTimeAfter = Math.max(closeTimeAfter ?? Number.NEGATIVE_INFINITY, timeValue);
          closeTimeBefore = Math.min(closeTimeBefore ?? Number.POSITIVE_INFINITY, Number(candidate.values[1]));
        }
      }
    };
    if (expression) collect(expression);
    return {
      ...(operationId === undefined ? {} : { workflowId: this.host.standaloneNexusWorkflowId(operationId) }),
      ...(startTimeAfter === undefined ? {} : { startTimeAfter }),
      ...(startTimeBefore === undefined ? {} : { startTimeBefore }),
      ...(closeTimeAfter === undefined ? {} : { closeTimeAfter }),
      ...(closeTimeBefore === undefined ? {} : { closeTimeBefore }),
    };
  }

  nexusOperationExecutionQueryValue(
    info: Record<string, unknown>,
    record: WorkflowRecord,
    attributeName: string,
  ): string | number | undefined {
    switch (attributeName) {
      case 'OperationId': return typeof info.operationId === 'string' ? info.operationId : this.host.standaloneNexusOperationId(record);
      case 'Endpoint': return typeof info.endpoint === 'string' ? info.endpoint : undefined;
      case 'Service': return typeof info.service === 'string' ? info.service : undefined;
      case 'Operation': return typeof info.operation === 'string' ? info.operation : undefined;
      case 'RequestId': return typeof info.requestId === 'string' ? info.requestId : undefined;
      case 'ExecutionStatus': return this.nexusOperationExecutionStatusName(info.status);
      case 'StartTime': return timestampMilliseconds(info.scheduleTime as { seconds?: unknown; nanos?: number | null } | undefined);
      case 'CloseTime': return info.closeTime == null
        ? undefined
        : timestampMilliseconds(info.closeTime as { seconds?: unknown; nanos?: number | null });
      case 'ExecutionTime': return record.executionTime ?? record.startTime;
      case 'ExecutionDuration': return info.executionDuration == null
        ? undefined
        : durationMilliseconds(info.executionDuration as { seconds?: unknown; nanos?: number | null }) * 1_000_000;
      case 'StateTransitionCount': return info.stateTransitionCount == null ? undefined : Number(info.stateTransitionCount);
      case 'StateSizeBytes': return info.stateSizeBytes == null ? undefined : Number(info.stateSizeBytes);
      default: return undefined;
    }
  }

  nexusOperationExecutionStatusName(value: unknown): string | undefined {
    const statusValue = Number(value);
    const nexusStatus = temporal.api.enums.v1.NexusOperationExecutionStatus;
    const names: Record<number, string> = {
      [nexusStatus.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING]: 'Running',
      [nexusStatus.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED]: 'Completed',
      [nexusStatus.NEXUS_OPERATION_EXECUTION_STATUS_FAILED]: 'Failed',
      [nexusStatus.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED]: 'Canceled',
      [nexusStatus.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED]: 'Terminated',
      [nexusStatus.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT]: 'TimedOut',
    };
    return names[statusValue];
  }

  async parseActivityExecutionVisibilityQuery(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<WorkflowFilter> {
    const [customAttributeTypes, namespace] = await Promise.all([
      this.host.asyncStore.listCustomSearchAttributes(namespaceId),
      this.host.asyncStore.getNamespaceById(namespaceId),
    ]);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    if (Object.hasOwn(customAttributeTypes, 'ActivityId') || Object.hasOwn(customAttributeTypes, 'ActivityType')) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'ActivityId and ActivityType are reserved Search Attribute names in activity queries');
    }
    const attributeTypes = searchAttributeTypesWithAliases(
      customAttributeTypes,
      namespace.customSearchAttributeAliases,
    );
    if (Object.hasOwn(attributeTypes, 'ActivityId') || Object.hasOwn(attributeTypes, 'ActivityType')) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'ActivityId and ActivityType are reserved Search Attribute names in activity queries');
    }
    const keywordType = temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    const activitySystemAttributeTypes = {
      ...systemSearchAttributes,
      ActivityId: keywordType,
      ActivityType: keywordType,
    };
    try {
      const orderByIndex = visibilityOrderByIndex(query);
      const filterQuery = orderByIndex === undefined ? query : query.slice(0, orderByIndex).trim();
      const visibilityQuery = parseVisibilityQueryExpression(
        filterQuery,
        attributeTypes,
        activitySystemAttributeTypes,
        queryTime,
        { datetimeNumbersRequireIntegerNanoseconds: true, requireRfc3339DateString: true },
      );
      const orderBy = orderByIndex === undefined ? undefined : parseVisibilityOrderBy(
        query.slice(orderByIndex).replace(/^ORDER\s+BY\s+/i, ''),
        attributeTypes,
        activitySystemAttributeTypes,
      );
      return remapVisibilityFilterAliases({
        ...(visibilityQuery ? { visibilityQuery } : {}),
        visibilityQuerySpecified: true,
        ...(orderBy ? { orderBy } : {}),
      }, namespace.customSearchAttributeAliases, 'to-field');
    } catch (error) {
      if (error instanceof VisibilityQueryError) throw new RpcError(status.INVALID_ARGUMENT, error.message);
      throw error;
    }
  }

  async parseActivityExecutionCountQueryAsync(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<{ filter: WorkflowFilter; groupByStatus: boolean }> {
    const groupByIndex = this.host.countGroupByIndex(query);
    if (groupByIndex === undefined) {
      return {
        filter: await this.parseActivityExecutionVisibilityQuery(query, namespaceId, queryTime),
        groupByStatus: false,
      };
    }
    const groupBy = /^GROUP\s+BY\s+([A-Za-z_][A-Za-z0-9_]*)$/i.exec(query.slice(groupByIndex).trim());
    if (!groupBy || groupBy[1]!.toLowerCase() !== 'executionstatus') {
      throw new RpcError(status.INVALID_ARGUMENT, 'Activity count queries support grouping by ExecutionStatus');
    }
    return {
      filter: await this.parseActivityExecutionVisibilityQuery(query.slice(0, groupByIndex).trim(), namespaceId, queryTime),
      groupByStatus: true,
    };
  }

  activityExecutionQueryNeedsHistory(
    plan: WorkflowFilter,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): boolean {
    return this.activityExecutionQueryHasLocalPredicate(plan.visibilityQuery, localAttributes) ||
      Boolean(plan.orderBy?.some(order => this.isActivityExecutionQueryAttribute(order.attributeName, localAttributes)));
  }

  activityExecutionQueryHasLocalPredicate(
    expression: VisibilityQueryExpression | undefined,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): boolean {
    if (!expression) return false;
    if (expression.kind === 'predicate') return this.isActivityExecutionQueryAttribute(expression.attributeName, localAttributes);
    if (expression.kind === 'not') return this.activityExecutionQueryHasLocalPredicate(expression.expression, localAttributes);
    return this.activityExecutionQueryHasLocalPredicate(expression.left, localAttributes) ||
      this.activityExecutionQueryHasLocalPredicate(expression.right, localAttributes);
  }

  isActivityExecutionQueryAttribute(
    attributeName: string,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): boolean {
    return localAttributes.has(attributeName);
  }

  activityExecutionPageQuery(plan: WorkflowFilter): WorkflowFilter {
    const hasLocalPredicate = this.activityExecutionQueryHasLocalPredicate(plan.visibilityQuery);
    const candidateFilter = hasLocalPredicate
      ? this.activityExecutionGuaranteedCandidateFilter(plan.visibilityQuery)
      : {};
    return this.standaloneExecutionPageQuery(
      plan,
      standaloneActivityWorkflowType,
      activityExecutionQueryAttributes,
      candidateFilter,
    );
  }

  private standaloneExecutionPageQuery(
    plan: WorkflowFilter,
    workflowType: string,
    localAttributes: ReadonlySet<string>,
    candidateFilter: Pick<WorkflowFilter, 'workflowId' | 'startTimeAfter' | 'startTimeBefore' | 'closeTimeAfter' | 'closeTimeBefore' | 'openOnly' | 'status'> = {},
  ): WorkflowFilter {
    const hasLocalPredicate = this.activityExecutionQueryHasLocalPredicate(plan.visibilityQuery, localAttributes);
    const visibilityQuery = hasLocalPredicate
      ? this.activityExecutionStoreQueryProjection(plan.visibilityQuery, localAttributes)
      : plan.visibilityQuery;
    const orderBy = plan.orderBy?.filter(order => !this.isActivityExecutionQueryAttribute(order.attributeName, localAttributes));
    return {
      ...candidateFilter,
      workflowType,
      includeInternal: true,
      visibilityQuerySpecified: true,
      ...(visibilityQuery ? { visibilityQuery } : {}),
      ...(orderBy?.length ? { orderBy } : {}),
    };
  }

  private activityExecutionGuaranteedCandidateFilter(
    expression: VisibilityQueryExpression | undefined,
  ): Pick<WorkflowFilter, 'workflowId' | 'startTimeAfter' | 'startTimeBefore'> {
    let activityId: string | undefined;
    let startTimeAfter: number | undefined;
    let startTimeBefore: number | undefined;
    const collect = (candidate: VisibilityQueryExpression): void => {
      if (candidate.kind === 'and') {
        collect(candidate.left);
        collect(candidate.right);
        return;
      }
      if (candidate.kind !== 'predicate') return;
      if (candidate.attributeName === 'ActivityId' &&
        (candidate.operator === '=' || candidate.operator === 'IN') && candidate.values.length > 0) {
        const values = [...new Set(candidate.values.map(String))];
        if (values.length === 1) activityId ??= values[0];
      }
      if (candidate.attributeName !== 'StartTime') return;
      if (candidate.operator === '>=' || candidate.operator === '>') {
        startTimeAfter = Math.max(startTimeAfter ?? Number.NEGATIVE_INFINITY, Number(candidate.values[0]));
      } else if (candidate.operator === '<=' || candidate.operator === '<') {
        startTimeBefore = Math.min(startTimeBefore ?? Number.POSITIVE_INFINITY, Number(candidate.values[0]));
      } else if (candidate.operator === 'BETWEEN') {
        startTimeAfter = Math.max(startTimeAfter ?? Number.NEGATIVE_INFINITY, Number(candidate.values[0]));
        startTimeBefore = Math.min(startTimeBefore ?? Number.POSITIVE_INFINITY, Number(candidate.values[1]));
      }
    };
    if (expression) collect(expression);
    return {
      ...(activityId === undefined ? {} : { workflowId: this.host.standaloneActivityWorkflowId(activityId) }),
      ...(startTimeAfter === undefined ? {} : { startTimeAfter }),
      ...(startTimeBefore === undefined ? {} : { startTimeBefore }),
    };
  }

  private activityExecutionStoreQueryProjection(
    expression: VisibilityQueryExpression | undefined,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): VisibilityQueryExpression | undefined {
    if (!expression) return undefined;
    if (expression.kind === 'predicate') {
      return this.isActivityExecutionQueryAttribute(expression.attributeName, localAttributes) ? undefined : expression;
    }
    if (expression.kind === 'not') {
      return this.activityExecutionQueryHasLocalPredicate(expression.expression, localAttributes) ? undefined : expression;
    }
    const left = this.activityExecutionStoreQueryProjection(expression.left, localAttributes);
    const right = this.activityExecutionStoreQueryProjection(expression.right, localAttributes);
    if (expression.kind === 'and') {
      if (!left) return right;
      if (!right) return left;
      return { kind: 'and', left, right };
    }
    if (!left || !right) return undefined;
    return { kind: 'or', left, right };
  }

  private activityExecutionStoreQueryExpressions(
    expression: VisibilityQueryExpression,
    result = new Map<string, VisibilityQueryExpression>(),
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): Map<string, VisibilityQueryExpression> {
    if (!this.activityExecutionQueryHasLocalPredicate(expression, localAttributes)) {
      result.set(JSON.stringify(expression), expression);
      return result;
    }
    if (expression.kind === 'predicate') return result;
    if (expression.kind === 'not') {
      return this.activityExecutionStoreQueryExpressions(
        negateVisibilityQueryExpression(expression.expression), result, localAttributes,
      );
    }
    this.activityExecutionStoreQueryExpressions(expression.left, result, localAttributes);
    return this.activityExecutionStoreQueryExpressions(expression.right, result, localAttributes);
  }

  async activityExecutionStoreQueryMatchSets(
    namespaceId: string,
    expression: VisibilityQueryExpression,
    workflowType: string = standaloneActivityWorkflowType,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): Promise<Map<string, Set<string>>> {
    const matchSets = new Map<string, Set<string>>();
    const storeExpressions = this.activityExecutionStoreQueryExpressions(expression, new Map(), localAttributes);
    for (const [expressionKey, storeExpression] of storeExpressions) {
      const filter: WorkflowFilter = {
        workflowType,
        includeInternal: true,
        visibilityQuery: storeExpression,
        visibilityQuerySpecified: true,
      };
      const matches = new Set<string>();
      let cursor: WorkflowListCursor | undefined;
      const scanPageSize = 1_000;
      for (;;) {
        const page = await this.host.listVisibilityWorkflowsPage(namespaceId, filter, scanPageSize, cursor);
        for (const record of page.records) matches.add(this.activityExecutionRecordKey(record));
        if (page.records.length < scanPageSize) break;
        cursor = page.cursors.at(-1);
        if (!cursor) throw new Error('Activity visibility query page is missing its cursor record');
      }
      matchSets.set(expressionKey, matches);
    }
    return matchSets;
  }

  async activityExecutionQueryResults(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
  ): Promise<StandaloneExecutionQueryResult[]> {
    return this.standaloneExecutionQueryResults(namespaceId, plan, filter, {
      workflowType: standaloneActivityWorkflowType,
      localAttributes: activityExecutionQueryAttributes,
      listInfos: records => this.host.activityExecutionListInfos(records),
      queryValue: (info, _record, attributeName) => this.activityExecutionQueryValue(info, attributeName),
    });
  }

  async standaloneExecutionQueryResults(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
  ): Promise<StandaloneExecutionQueryResult[]> {
    const matches: StandaloneExecutionQueryResult[] = [];
    for await (const match of this.standaloneExecutionQueryMatches(namespaceId, plan, filter, options)) {
      matches.push({ record: match.record, info: match.info, sortValues: match.sortValues });
    }
    return matches;
  }

  async standaloneExecutionQueryCount(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
  ): Promise<number> {
    let count = 0;
    for await (const match of this.standaloneExecutionQueryMatches(namespaceId, plan, filter, options)) {
      if (match.record) count++;
    }
    return count;
  }

  async standaloneExecutionQueryGroupCounts(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
    groupValue: (match: StandaloneExecutionQueryResult) => string | undefined,
  ): Promise<Array<{ value: string; count: number }>> {
    const counts = new Map<string, number>();
    for await (const match of this.standaloneExecutionQueryMatches(namespaceId, plan, filter, options)) {
      const value = groupValue(match);
      if (value) counts.set(value, (counts.get(value) ?? 0) + 1);
    }
    return [...counts].map(([value, count]) => ({ value, count }));
  }

  async standaloneExecutionQueryPage(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    offset: number,
    pageSize: number,
    options: StandaloneExecutionQueryOptions,
    cursor?: WorkflowListCursor,
  ): Promise<{ executions: StandaloneExecutionQueryResult[]; hasMore: boolean; nextCursor?: WorkflowListCursor }> {
    const executions: StandaloneExecutionQueryResult[] = [];
    let skipped = 0;
    for await (const match of this.standaloneExecutionQueryMatches(namespaceId, plan, filter, options, cursor)) {
      if (skipped < offset) {
        skipped++;
        continue;
      }
      executions.push(match);
      if (executions.length > pageSize) {
        const returned = executions.slice(0, pageSize);
        const nextCursor = returned.at(-1)?.cursor;
        if (!nextCursor) throw new Error('Standalone execution visibility page is missing its cursor record');
        return { executions: returned, hasMore: true, nextCursor };
      }
    }
    return { executions, hasMore: false };
  }

  async *standaloneExecutionQueryMatches(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
    initialCursor?: WorkflowListCursor,
  ): AsyncGenerator<StandaloneExecutionQueryResult> {
    const expression = plan.visibilityQuery;
    const hasLocalPredicate = this.activityExecutionQueryHasLocalPredicate(expression, options.localAttributes);
    const matchSets = hasLocalPredicate && expression
      ? await this.activityExecutionStoreQueryMatchSets(
        namespaceId, expression, options.workflowType, options.localAttributes,
      )
      : new Map<string, Set<string>>();
    const orderBy = plan.orderBy ?? [];
    let cursor: WorkflowListCursor | undefined = initialCursor;
    const scanPageSize = 256;
    for (;;) {
      const page = await this.host.listVisibilityWorkflowsPage(namespaceId, filter, scanPageSize, cursor);
      if (page.records.length === 0) break;
      const infos = await options.listInfos(page.records);
      for (let index = 0; index < page.records.length; index++) {
        const record = page.records[index]!;
        const info = infos[index]!;
        const queryValue = (queryInfo: Record<string, unknown>, attributeName: string) =>
          options.queryValue(queryInfo, record, attributeName);
        if (hasLocalPredicate && expression && !this.activityExecutionVisibilityQueryMatches(
          expression,
          info,
          this.activityExecutionRecordKey(record),
          matchSets,
          options.localAttributes,
          queryValue,
        )) continue;
        const sortValues = new Map<string, WorkflowSortValue>();
        const recordCursor = page.cursors[index];
        if (!recordCursor) throw new Error('Standalone execution visibility page is missing its cursor record');
        let storeOrderIndex = 0;
        for (const order of orderBy) {
          if (this.isActivityExecutionQueryAttribute(order.attributeName, options.localAttributes)) {
            const value = options.queryValue(info, record, order.attributeName);
            sortValues.set(order.attributeName, value === undefined ? null : value);
          } else {
            sortValues.set(order.attributeName, page.cursors[index]?.sortValues[storeOrderIndex] ?? null);
            storeOrderIndex++;
          }
        }
        yield { record, info, sortValues, cursor: recordCursor };
      }
      if (page.records.length < scanPageSize) break;
      cursor = page.cursors.at(-1);
      if (!cursor) throw new Error('Activity visibility page is missing its cursor record');
    }
  }

  async activityExecutionQueryPage(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    offset: number,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<{ executions: Record<string, unknown>[]; hasMore: boolean; nextCursor?: WorkflowListCursor }> {
    if (!plan.visibilityQuery) return { executions: [], hasMore: false };
    const result = await this.standaloneExecutionQueryPage(namespaceId, plan, filter, offset, pageSize, {
      workflowType: standaloneActivityWorkflowType,
      localAttributes: activityExecutionQueryAttributes,
      listInfos: records => this.host.activityExecutionListInfos(records),
      queryValue: (info, _record, attributeName) => this.activityExecutionQueryValue(info, attributeName),
    }, cursor);
    return {
      executions: result.executions.map(match => match.info),
      hasMore: result.hasMore,
      ...(result.nextCursor ? { nextCursor: result.nextCursor } : {}),
    };
  }

  async activityExecutionQueryCount(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
  ): Promise<number> {
    const expression = plan.visibilityQuery;
    if (!expression) return 0;
    const matchSets = await this.activityExecutionStoreQueryMatchSets(namespaceId, expression);
    const scanFilter: WorkflowFilter = { ...filter };
    delete scanFilter.orderBy;
    let cursor: WorkflowListCursor | undefined;
    let count = 0;
    const scanPageSize = 256;
    for (;;) {
      const page = await this.host.listVisibilityWorkflowsPage(namespaceId, scanFilter, scanPageSize, cursor);
      if (page.records.length === 0) break;
      const infos = await this.host.activityExecutionListInfos(page.records);
      for (let index = 0; index < page.records.length; index++) {
        const record = page.records[index]!;
        if (this.activityExecutionVisibilityQueryMatches(
          expression,
          infos[index]!,
          this.activityExecutionRecordKey(record),
          matchSets,
        )) count++;
      }
      if (page.records.length < scanPageSize) break;
      cursor = page.cursors.at(-1);
      if (!cursor) throw new Error('Activity visibility page is missing its cursor record');
    }
    return count;
  }

  activityExecutionVisibilityQueryMatches(
    expression: VisibilityQueryExpression,
    info: Record<string, unknown>,
    recordKey: string,
    matchSets: Map<string, Set<string>>,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
    queryValue: StandaloneVisibilityValueReader =
      (activityInfo, attributeName) => this.activityExecutionQueryValue(activityInfo, attributeName),
  ): boolean {
    if (!this.activityExecutionQueryHasLocalPredicate(expression, localAttributes)) {
      return matchSets.get(JSON.stringify(expression))?.has(recordKey) ?? false;
    }
    if (expression.kind === 'predicate') return this.activityExecutionPredicateMatches(info, expression, queryValue);
    if (expression.kind === 'not') {
      return this.activityExecutionVisibilityQueryMatches(
        negateVisibilityQueryExpression(expression.expression), info, recordKey, matchSets, localAttributes, queryValue,
      );
    }
    if (expression.kind === 'and') {
      return this.activityExecutionVisibilityQueryMatches(
        expression.left, info, recordKey, matchSets, localAttributes, queryValue,
      ) && this.activityExecutionVisibilityQueryMatches(
        expression.right, info, recordKey, matchSets, localAttributes, queryValue,
      );
    }
    return this.activityExecutionVisibilityQueryMatches(
      expression.left, info, recordKey, matchSets, localAttributes, queryValue,
    ) || this.activityExecutionVisibilityQueryMatches(
      expression.right, info, recordKey, matchSets, localAttributes, queryValue,
    );
  }

  private activityExecutionPredicateMatches(
    info: Record<string, unknown>,
    expression: Extract<VisibilityQueryExpression, { kind: 'predicate' }>,
    queryValue: StandaloneVisibilityValueReader =
      (activityInfo, attributeName) => this.activityExecutionQueryValue(activityInfo, attributeName),
  ): boolean {
    const actual = queryValue(info, expression.attributeName, expression.attributeType);
    const actualValues = actual === undefined ? [] : Array.isArray(actual) ? actual : [actual];
    if (expression.operator === 'IS NULL') return actualValues.length === 0;
    if (expression.operator === 'IS NOT NULL') return actualValues.length !== 0;
    if (!actualValues.length) {
      return isVisibilityMembershipType(expression.attributeType) && (expression.operator === '!=' ||
        expression.operator === 'NOT IN' || expression.operator === 'NOT STARTS_WITH');
    }
    const compare = (left: string | number | boolean, right: string | number | boolean): number => {
      if (typeof left === 'number' && typeof right === 'number') return left - right;
      if (typeof left === 'boolean' && typeof right === 'boolean') return Number(left) - Number(right);
      return compareVisibilityStrings(String(left), String(right));
    };
    const equals = (left: string | number | boolean, right: string | number | boolean): boolean => left === right;
    const values = expression.attributeName === 'ExecutionStatus'
      ? expression.values.map(value => this.activityExecutionStatusQueryValue(value))
      : expression.values;
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    if (expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
      const tokens = actualValues.flatMap(value => tokenizeText(String(value)));
      const queryTokens = values.flatMap(value => tokenizeText(String(value)));
      const matches = tokens.some(token => queryTokens.includes(token));
      return expression.operator === '!=' ? !matches : matches;
    }
    switch (expression.operator) {
      case '=':
      case 'IN': return actualValues.some(actual => values.some(value => equals(actual, value)));
      case '!=':
      case 'NOT IN': return !actualValues.some(actual => values.some(value => equals(actual, value)));
      case '>': return actualValues.some(actual => compare(actual, values[0]!) > 0);
      case '>=': return actualValues.some(actual => compare(actual, values[0]!) >= 0);
      case '<': return actualValues.some(actual => compare(actual, values[0]!) < 0);
      case '<=': return actualValues.some(actual => compare(actual, values[0]!) <= 0);
      case 'BETWEEN': return actualValues.some(actual => compare(actual, values[0]!) >= 0 && compare(actual, values[1]!) <= 0);
      case 'STARTS_WITH': return actualValues.some(actual => String(actual).startsWith(String(values[0] ?? '')));
      case 'NOT STARTS_WITH': return !actualValues.some(actual => String(actual).startsWith(String(values[0] ?? '')));
      default: return false;
    }
  }

  activityExecutionQueryValue(
    info: Record<string, unknown>,
    attributeName: string,
  ): string | number | boolean | undefined {
    switch (attributeName) {
      case 'ActivityId': return typeof info.activityId === 'string' ? info.activityId : undefined;
      case 'RunId': return typeof info.runId === 'string' ? info.runId : undefined;
      case 'ActivityType': {
        const activityType = info.activityType as { name?: unknown } | undefined;
        return typeof activityType?.name === 'string' ? activityType.name : undefined;
      }
      case 'TaskQueue': return typeof info.taskQueue === 'string' ? info.taskQueue : undefined;
      case 'ExecutionStatus': return this.activityExecutionStatusName(info.status);
      case 'StartTime': return timestampMilliseconds(info.scheduleTime as { seconds?: unknown; nanos?: number | null } | undefined);
      case 'CloseTime':
      case 'ExecutionTime': {
        const value = attributeName === 'CloseTime' ? info.closeTime : info.executionTime;
        return value == null ? undefined : timestampMilliseconds(value as { seconds?: unknown; nanos?: number | null });
      }
      case 'StateTransitionCount': return info.stateTransitionCount == null ? undefined : Number(info.stateTransitionCount);
      case 'HistorySizeBytes': return info.stateSizeBytes == null ? undefined : Number(info.stateSizeBytes);
      case 'ExecutionDuration': return info.executionDuration == null ? undefined :
        durationMilliseconds(info.executionDuration as { seconds?: unknown; nanos?: number | null }) * 1_000_000;
      default: return undefined;
    }
  }

  activityExecutionStatusName(value: unknown): string | undefined {
    const statusValue = Number(value);
    const activityStatus = temporal.api.enums.v1.ActivityExecutionStatus;
    const names: Record<number, string> = {
      [activityStatus.ACTIVITY_EXECUTION_STATUS_RUNNING]: 'Running',
      [activityStatus.ACTIVITY_EXECUTION_STATUS_COMPLETED]: 'Completed',
      [activityStatus.ACTIVITY_EXECUTION_STATUS_FAILED]: 'Failed',
      [activityStatus.ACTIVITY_EXECUTION_STATUS_CANCELED]: 'Canceled',
      [activityStatus.ACTIVITY_EXECUTION_STATUS_TERMINATED]: 'Terminated',
      [activityStatus.ACTIVITY_EXECUTION_STATUS_TIMED_OUT]: 'TimedOut',
      [activityStatus.ACTIVITY_EXECUTION_STATUS_PAUSED]: 'Paused',
    };
    return names[statusValue];
  }

  activityExecutionStatusGroupValue(value: WorkflowStatus): string | undefined {
    switch (value) {
      case 'running':
      case 'continued-as-new':
        return 'Running';
      case 'completed': return 'Completed';
      case 'failed': return 'Failed';
      case 'canceled': return 'Canceled';
      case 'terminated': return 'Terminated';
      case 'timed-out': return 'TimedOut';
      case 'paused': return 'Paused';
    }
  }

  private activityExecutionStatusQueryValue(value: string | number | boolean): string | number | boolean {
    if (typeof value !== 'string') return value;
    const key = value.toLowerCase()
      .replace(/^activity\.execution\.status\./, '')
      .replace(/^activity_execution_status_/, '')
      .replaceAll('_', '-');
    const names: Record<string, string> = {
      running: 'Running',
      completed: 'Completed',
      failed: 'Failed',
      canceled: 'Canceled',
      cancelled: 'Canceled',
      terminated: 'Terminated',
      'timed-out': 'TimedOut',
      timedout: 'TimedOut',
      paused: 'Paused',
    };
    return names[key] ?? value;
  }

  compareStandaloneExecutionQueryResults(
    left: StandaloneExecutionQueryResult,
    right: StandaloneExecutionQueryResult,
    orderBy: VisibilityOrder[],
  ): number {
    const compare = (a: WorkflowSortValue, b: WorkflowSortValue): number => {
      if (a === null || b === null) return a === b ? 0 : a === null ? 1 : -1;
      if (typeof a === 'number' && typeof b === 'number') return a - b;
      if (typeof a === 'boolean' && typeof b === 'boolean') return Number(a) - Number(b);
      return compareVisibilityStrings(String(a), String(b));
    };
    for (const order of orderBy) {
      const leftValue = left.sortValues.get(order.attributeName) ?? null;
      const rightValue = right.sortValues.get(order.attributeName) ?? null;
      const difference = compare(leftValue, rightValue);
      if (difference !== 0) {
        return order.direction === 'ASC' ? difference : -difference;
      }
    }
    const compareIdentifiers = compareVisibilityStrings;
    return compareIdentifiers(left.record.runId, right.record.runId) ||
      compareIdentifiers(left.record.workflowId, right.record.workflowId);
  }

  activityExecutionRecordKey(record: WorkflowRecord): string {
    return `${record.workflowId}\u0000${record.runId}`;
  }
}
