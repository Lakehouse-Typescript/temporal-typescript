import type {
  ChasmExecutionFilter,
  ChasmExecutionListEntry,
  ChasmExecutionRecord,
  ChasmNodeRecord,
  ChasmTaskRecord,
  ChasmVisibilitySnapshot,
  VisibilityOrder,
  VisibilityQueryExpression,
} from '../domain.js';
import { normalizeChasmVisibilityValues } from '../chasm/visibility.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { compareStringsOrdinal } from '../string-order.js';
import { isVisibilityMembershipType, negateVisibilityQueryExpression, tokenizeText } from '../visibility-query.js';

export function validateExecution(record: ChasmExecutionRecord, expectedTransitionCount: number, shardCount: number): void {
  if (!record.namespaceId || !record.businessId || !record.runId ||
    !Number.isSafeInteger(record.archetypeId) || record.archetypeId <= 0 || record.archetypeId > 0xffff_ffff ||
    !Number.isSafeInteger(record.transitionCount) || record.transitionCount < 1 || record.transitionCount !== expectedTransitionCount ||
    !Number.isSafeInteger(record.startTime) || !Number.isSafeInteger(record.lastUpdateTime) ||
    !['running', 'paused', 'completed', 'failed'].includes(record.state) || !record.dataEncoding) {
    throw new TypeError('Cassandra CHASM execution identity, archetype, timestamps, or transition count is invalid');
  }
  if (record.historyShardId !== workflowHistoryShardId(record.namespaceId, record.businessId, shardCount)) {
    throw new TypeError('Cassandra CHASM execution History shard does not match its identity');
  }
  if ((record.state === 'running' || record.state === 'paused') && record.closeTime !== undefined ||
    (record.state === 'completed' || record.state === 'failed') && record.closeTime === undefined) {
    throw new TypeError('Cassandra CHASM execution close time does not match its lifecycle state');
  }
  if (record.closeTime !== undefined && !Number.isSafeInteger(record.closeTime)) {
    throw new TypeError('Cassandra CHASM execution close time must be a safe integer');
  }
  if (record.data !== undefined && !(record.data instanceof Uint8Array)) {
    throw new TypeError('Cassandra CHASM execution data must be a Uint8Array');
  }
}

export function validateNode(record: ChasmExecutionRecord, node: ChasmNodeRecord, transitionCount: number): void {
  if (node.namespaceId !== record.namespaceId || node.businessId !== record.businessId ||
    node.archetypeId !== record.archetypeId || node.runId !== record.runId ||
    !Number.isSafeInteger(node.typeId) || node.typeId <= 0 || node.typeId > 0xffff_ffff ||
    !Number.isSafeInteger(node.initialTransitionCount) || node.initialTransitionCount < 1 ||
    node.initialTransitionCount > transitionCount || node.lastUpdateTransitionCount !== transitionCount ||
    !Array.isArray(node.path) || node.path.some(segment => typeof segment !== 'string' || !segment) ||
    !['component', 'data', 'collection', 'pointer'].includes(node.kind) ||
    !node.metadataEncoding || !node.dataEncoding ||
    !(node.metadata instanceof Uint8Array) || node.data !== undefined && !(node.data instanceof Uint8Array)) {
    throw new TypeError('Cassandra CHASM node identity, type, path, or version is invalid');
  }
}

export function validateTask(record: ChasmExecutionRecord, task: ChasmTaskRecord, transitionCount: number): void {
  if (task.namespaceId !== record.namespaceId || task.businessId !== record.businessId ||
    task.archetypeId !== record.archetypeId || task.runId !== record.runId || task.transitionCount !== transitionCount) {
    throw new TypeError('Cassandra CHASM task identity, type, transition, or schedule is invalid');
  }
  validateTaskPayload(task);
}

export function validateTaskPayload(task: ChasmTaskRecord): void {
  if (!task.id || !task.namespaceId || !task.businessId || !task.runId ||
    !Number.isSafeInteger(task.archetypeId) || task.archetypeId <= 0 || task.archetypeId > 0xffff_ffff ||
    !Number.isSafeInteger(task.taskTypeId) || task.taskTypeId <= 0 || task.taskTypeId > 0xffff_ffff ||
    !Number.isSafeInteger(task.transitionCount) || task.transitionCount < 1 ||
    !Number.isSafeInteger(task.transitionOffset) || task.transitionOffset < 0 ||
    !Number.isSafeInteger(task.availableAt) || task.scheduledTime !== undefined && !Number.isSafeInteger(task.scheduledTime) ||
    !Number.isSafeInteger(task.attempt) || task.attempt < 0 || !Array.isArray(task.path) || task.path.some(segment => !segment) ||
    !['pure', 'side-effect', 'system'].includes(task.kind) ||
    !['queued', 'leased', 'completed'].includes(task.state) || !task.destination || !task.dataEncoding ||
    task.data !== undefined && !(task.data instanceof Uint8Array) ||
    task.state === 'leased' && (!task.leaseOwner || !Number.isSafeInteger(task.leaseUntil)) ||
    task.state !== 'leased' && (task.leaseOwner !== undefined || task.leaseUntil !== undefined)) {
    throw new TypeError('Cassandra CHASM task identity, type, transition, or schedule is invalid');
  }
}

function visibilityValues(record: ChasmExecutionListEntry): Record<string, number | string | boolean | Array<number | string | boolean> | undefined> {
  return {
    ...record.searchAttributes,
    BusinessId: record.businessId,
    RunId: record.runId,
    ArchetypeId: record.archetypeId,
    ChasmState: record.state,
    StartTime: record.startTime,
    CloseTime: record.closeTime,
    TransitionCount: record.transitionCount,
  };
}

function compareScalar(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return -1;
  if (right === undefined || right === null) return 1;
  if (typeof left === 'number' && typeof right === 'number') return left - right;
  if (typeof left === 'boolean' && typeof right === 'boolean') return Number(left) - Number(right);
  return compareStringsOrdinal(String(left), String(right));
}

function visibilityExpressionMatches(
  record: ChasmExecutionListEntry,
  typesByName: Record<string, number>,
  expression: VisibilityQueryExpression,
): boolean {
  if (expression.kind === 'and') {
    return visibilityExpressionMatches(record, typesByName, expression.left) &&
      visibilityExpressionMatches(record, typesByName, expression.right);
  }
  if (expression.kind === 'or') {
    return visibilityExpressionMatches(record, typesByName, expression.left) ||
      visibilityExpressionMatches(record, typesByName, expression.right);
  }
  if (expression.kind === 'not') {
    return visibilityExpressionMatches(record, typesByName, negateVisibilityQueryExpression(expression.expression));
  }
  if (expression.kind !== 'predicate') return false;
  const direct: Record<string, unknown> = {
    BusinessId: record.businessId,
    RunId: record.runId,
    ArchetypeId: record.archetypeId,
    ChasmState: record.state,
    StartTime: record.startTime,
    CloseTime: record.closeTime,
    TransitionCount: record.transitionCount,
  };
  const isDirect = Object.hasOwn(direct, expression.attributeName);
  const rawValue = isDirect ? direct[expression.attributeName] : record.searchAttributes[expression.attributeName];
  const storedAttributeType = isDirect ? expression.attributeType : typesByName[expression.attributeName];
  const values = rawValue === undefined || rawValue === null || storedAttributeType !== expression.attributeType ? []
    // Execution columns hold milliseconds; a number in a Datetime search attribute holds nanoseconds.
    : isDirect && typeof rawValue === 'number' ? [{ text: null, token: null, number: rawValue, bool: null }]
      : normalizeChasmVisibilityValues(expression.attributeType, rawValue);
  const rawScalars = values.flatMap(value => [value.text, value.number, value.bool].filter(item => item !== null));
  const { operator, values: queryValues } = expression;
  if (operator === 'IS NULL') return rawScalars.length === 0;
  if (operator === 'IS NOT NULL') return rawScalars.length > 0;
  if (rawScalars.length === 0) {
    if (isDirect) return false;
    return isVisibilityMembershipType(expression.attributeType) &&
      (operator === '!=' || operator === 'NOT IN' || operator === 'NOT STARTS_WITH');
  }
  const indexedValueType = temporal.api.enums.v1.IndexedValueType;
  if (expression.attributeType === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
    const tokens = values.flatMap(value => value.token ? [value.token] : value.text ? tokenizeText(value.text) : []);
    const queryTokens = queryValues.flatMap(value => tokenizeText(String(value)));
    const matches = tokens.some(token => queryTokens.includes(token));
    return operator === '!=' ? !matches : matches;
  }
  const matches = (value: unknown): boolean => {
    if (operator === '=' || operator === 'IN') return queryValues.some(query => compareScalar(value, query) === 0);
    if (operator === '!=' || operator === 'NOT IN') return queryValues.every(query => compareScalar(value, query) !== 0);
    if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
      const matchesPrefix = String(value).startsWith(String(queryValues[0] ?? ''));
      return operator === 'STARTS_WITH' ? matchesPrefix : !matchesPrefix;
    }
    if (operator === 'BETWEEN') return compareScalar(value, queryValues[0]) >= 0 && compareScalar(value, queryValues[1]) <= 0;
    const comparison = compareScalar(value, queryValues[0]);
    if (operator === '>') return comparison > 0;
    if (operator === '>=') return comparison >= 0;
    if (operator === '<') return comparison < 0;
    if (operator === '<=') return comparison <= 0;
    return false;
  };
  const isNegative = operator === '!=' || operator === 'NOT IN' || operator === 'NOT STARTS_WITH';
  return isNegative ? rawScalars.every(value => matches(value)) : rawScalars.some(value => matches(value));
}

export function matchesFilter(
  record: ChasmExecutionListEntry,
  filter: ChasmExecutionFilter,
  typesByName: Record<string, number>,
): boolean {
  if (record.namespaceId !== filter.namespaceId || record.archetypeId !== filter.archetypeId) return false;
  if (filter.businessId !== undefined && record.businessId !== filter.businessId) return false;
  if (filter.runId !== undefined && record.runId !== filter.runId) return false;
  if (filter.state !== undefined && record.state !== filter.state) return false;
  if (filter.startTimeAfter !== undefined && record.startTime < filter.startTimeAfter) return false;
  if (filter.startTimeBefore !== undefined && record.startTime > filter.startTimeBefore) return false;
  if (filter.closeTimeAfter !== undefined && (record.closeTime === undefined || record.closeTime < filter.closeTimeAfter)) return false;
  if (filter.closeTimeBefore !== undefined && (record.closeTime === undefined || record.closeTime > filter.closeTimeBefore)) return false;
  return !filter.visibilityQuery || visibilityExpressionMatches(record, typesByName, filter.visibilityQuery);
}

export function compareExecutions(left: ChasmExecutionListEntry, right: ChasmExecutionListEntry, orderBy?: VisibilityOrder[]): number {
  const leftValues = visibilityValues(left);
  const rightValues = visibilityValues(right);
  const orders = orderBy?.length ? [...orderBy, { attributeName: 'RunId', attributeType: 1, direction: 'ASC' as const }]
    : [
      { attributeName: 'StartTime', attributeType: 0, direction: 'DESC' as const },
      { attributeName: 'BusinessId', attributeType: 1, direction: 'ASC' as const },
      { attributeName: 'RunId', attributeType: 1, direction: 'ASC' as const },
    ];
  for (const order of orders) {
    const result = compareOrderValues(leftValues[order.attributeName], rightValues[order.attributeName]);
    if (result !== 0) return order.direction === 'DESC' ? -result : result;
  }
  return 0;
}

/** Order-by comparison where a missing value sorts after every value, as NULL does in PostgreSQL (NULLS LAST for
 * ASC, NULLS FIRST for DESC): an open run without CloseTime comes last ascending and first descending. */
function compareOrderValues(left: unknown, right: unknown): number {
  const leftMissing = left === undefined || left === null;
  const rightMissing = right === undefined || right === null;
  if (leftMissing || rightMissing) return Number(leftMissing) - Number(rightMissing);
  return compareScalar(left, right);
}

export function validateVisibility(visibility: ChasmVisibilitySnapshot): void {
  if (!visibility.searchAttributes || typeof visibility.searchAttributes !== 'object' || Array.isArray(visibility.searchAttributes) ||
    !visibility.searchAttributeTypes || typeof visibility.searchAttributeTypes !== 'object' || Array.isArray(visibility.searchAttributeTypes) ||
    visibility.memo !== undefined && !(visibility.memo instanceof Uint8Array)) {
    throw new TypeError('Cassandra CHASM visibility snapshot is invalid');
  }
  for (const name of Object.keys(visibility.searchAttributes)) {
    const type = visibility.searchAttributeTypes[name];
    if (type === undefined) throw new TypeError(`Cassandra CHASM visibility has unregistered search attribute ${name}`);
    normalizeChasmVisibilityValues(type, visibility.searchAttributes[name]);
  }
}
