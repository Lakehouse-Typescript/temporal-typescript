import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type {
  ActivityExecutionStateRecord,
  ActivityPauseRecord,
  LeasedTask,
  NamespaceRecord,
  VisibilityQueryExpression,
  WorkflowKey,
  WorkflowListCursor,
  WorkflowRecord,
  WorkflowRuleListCursor,
  WorkflowRuleExpirationUpdate,
  WorkflowRuleRecord,
  WorkflowTaskCompletionMutation,
} from '../../domain.js';
import type { AsyncTaskStartTransactionContext, NativeAsyncEventStore } from '../../persistence/store.js';
import { decodeHistoryEvent, EventType, timestamp } from '../events.js';
import {
  decodeOffsetPageToken,
  hashPageRequestIdentity,
} from '../../transport/page-offset-token.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import type { InternalWorkflowRuleScanJobIdField } from '../../transport/internal-request-fields.js';
import {
  decodeMessage,
  encodeMessage,
  isOpenWorkflow,
  required,
  timestampMilliseconds,
  timestampNanoseconds,
  validateProtobufTimestamp,
  workflowKey,
} from '../workflow-service-helpers.js';
import type { BatchOperationProgress } from '../batch-operations/batch-operation-service.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../workflow-task-completion-pagination.js';
import { syntheticWorkflowTypes } from '../../chasm/archetypes.js';
import type { ActivityRetryFailure, ActivityRetryPolicy } from '../workflows/activity-state.js';
import { WorkflowActivityHistoryIndex } from '../workflows/workflow-service-support.js';
import { systemSearchAttributes } from '../../search-attributes.js';
import { remapVisibilityFilterAliases, searchAttributeTypesWithAliases } from '../../search-attribute-aliases.js';
import { parseVisibilityQueryExpression, VisibilityQueryError } from '../../visibility-query.js';

const BatchOperationState = temporal.api.enums.v1.BatchOperationState;
const BatchOperationType = temporal.api.enums.v1.BatchOperationType;
const standaloneActivityWorkflowType = syntheticWorkflowTypes.standaloneActivity;
const maxActivityPredicateLength = 1_048_576;
const maxActivityPredicateTokens = 32_768;
const maxActivityPredicateNesting = 128;
const maxCachedActivityPredicateLength = 4_096;
const maxCachedActivityPredicates = 256;
const workflowRulePageTokenVersion = 1;
const workflowRulePageCursorVersion = 1;

const activityStatePredicateAliases: Readonly<Record<string, string>> = {
  PENDING_ACTIVITY_STATE_SCHEDULED: 'Scheduled',
  PENDING_ACTIVITY_STATE_STARTED: 'Started',
  PENDING_ACTIVITY_STATE_CANCEL_REQUESTED: 'CancelRequested',
  PENDING_ACTIVITY_STATE_PAUSED: 'Paused',
};

type WorkflowRule = Temporal.api.rules.v1.IWorkflowRule;
type WorkflowRuleSpec = Temporal.api.rules.v1.IWorkflowRuleSpec;

/** Attribute values an activity predicate is evaluated against (lower-cased attribute names). */
export type ActivityPredicateContext = Record<string, string | number | bigint>;
const compiledActivityPredicates = new Map<string, (context: ActivityPredicateContext) => boolean>();

class ActivityPredicateEvaluationError extends Error {}

interface WorkflowRulePagePosition {
  offset: number;
  cursor?: WorkflowRuleListCursor;
}

function encodeWorkflowRulePageToken(
  offset: number,
  cursor: WorkflowRuleListCursor,
  requestIdentity: string,
): Uint8Array {
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new RpcError(status.INTERNAL, 'Cannot encode an invalid workflow rule page offset');
  }
  return Buffer.from(JSON.stringify({
    version: workflowRulePageTokenVersion,
    cursorVersion: workflowRulePageCursorVersion,
    requestHash: hashPageRequestIdentity(requestIdentity),
    offset,
    cursor,
  }));
}

function decodeWorkflowRulePageToken(
  token: Uint8Array | null | undefined,
  requestIdentity: string,
): WorkflowRulePagePosition {
  if (!token?.byteLength) return { offset: 0 };
  try {
    const value = JSON.parse(Buffer.from(token).toString('utf8')) as unknown;
    if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
      const parsed = value as Record<string, unknown>;
      const cursor = parsed.cursor;
      if (parsed.version === workflowRulePageTokenVersion && parsed.cursorVersion === workflowRulePageCursorVersion &&
        parsed.requestHash === hashPageRequestIdentity(requestIdentity) &&
        Number.isSafeInteger(parsed.offset) && Number(parsed.offset) >= 0 &&
        cursor !== null && typeof cursor === 'object' && !Array.isArray(cursor)) {
        const fields = cursor as Record<string, unknown>;
        if (Number.isSafeInteger(fields.createdAt) && Number(fields.createdAt) >= 0 &&
          typeof fields.ruleId === 'string' && fields.ruleId.trim()) {
          return {
            offset: parsed.offset as number,
            cursor: { createdAt: fields.createdAt as number, ruleId: fields.ruleId },
          };
        }
      }
    }
  } catch {
    // Legacy numeric and offset tokens are decoded below.
  }
  return { offset: decodeOffsetPageToken(token, requestIdentity) };
}

/** The request of a workflow-rule scan batch job, as `startWorkflowRuleScan` stores it. */
export interface WorkflowRuleScanRequest {
  ruleId?: string;
  identity?: string;
  query?: string;
  maxOperationsPerSecond?: number;
  scanMode?: 'paged' | 'chunk';
  scanId?: string;
  parentJobId?: string;
  chunkIndex?: number;
  cursorAfter?: WorkflowListCursor;
}

/** True when the rule spec has an expiration time at or before `now`. */
export function workflowRuleSpecExpired(spec: WorkflowRuleSpec | null | undefined, now = Date.now()): boolean {
  return spec?.expirationTime != null && timestampMilliseconds(spec.expirationTime) <= now;
}

/** True when a stored rule's spec has expired. */
export function workflowRuleRecordExpired(record: WorkflowRuleRecord, now = Date.now()): boolean {
  const rule = decodeMessage<WorkflowRule>(temporal.api.rules.v1.WorkflowRule, record.ruleData);
  return workflowRuleSpecExpired(rule.spec, now);
}

/**
 * Compiles a workflow rule's activity-start predicate (a small SQL-like expression over activity
 * attributes) into a matcher. Throws INVALID_ARGUMENT for malformed predicates.
 */
export function compileActivityPredicate(query: string): (context: ActivityPredicateContext) => boolean {
  type PredicateToken = { kind: 'word' | 'literal' | 'operator' | 'left' | 'right'; value: string };
  type Literal = { value: string | number | bigint; raw: string };
  type Field = 'activitytype' | 'activityid' | 'activitystate' | 'attempts' |
    'backoffinterval' | 'lastfailure' | 'taskqueue' | 'startedtime';
  if (query.length > maxActivityPredicateLength) {
    throw new RpcError(status.INVALID_ARGUMENT,
      `Activity predicate exceeds the maximum length of ${maxActivityPredicateLength} characters`);
  }
  if (query.length <= maxCachedActivityPredicateLength) {
    const cached = compiledActivityPredicates.get(query);
    if (cached) {
      compiledActivityPredicates.delete(query);
      compiledActivityPredicates.set(query, cached);
      return cached;
    }
  }
  const tokens: PredicateToken[] = [];
  let nesting = 0;
  const pushToken = (token: PredicateToken): void => {
    if (tokens.length >= maxActivityPredicateTokens) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `Activity predicate exceeds the maximum of ${maxActivityPredicateTokens} tokens`);
    }
    if (token.kind === 'left') {
      nesting++;
      if (nesting > maxActivityPredicateNesting) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `Activity predicate nesting exceeds the maximum of ${maxActivityPredicateNesting}`);
      }
    } else if (token.kind === 'right') nesting = Math.max(0, nesting - 1);
    tokens.push(token);
  };
  const pattern = /\s*(>=|<=|!=|=|>|<|\(|\)|'(?:''|[^'])*'|"(?:""|[^"])*"|[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:ns|us|µs|ms|s|m|h)?|[A-Za-z_][A-Za-z0-9_]*)/gy;
  const whitespace = /\s/;
  let offset = 0;
  while (offset < query.length) {
    while (offset < query.length && whitespace.test(query[offset]!)) offset++;
    if (offset >= query.length) break;
    pattern.lastIndex = offset;
    const match = pattern.exec(query);
    if (!match) throw new RpcError(status.INVALID_ARGUMENT, `Invalid activity predicate near ${query.slice(offset)}`);
    offset = pattern.lastIndex;
    const value = match[1]!;
    if (value === '(') pushToken({ kind: 'left', value });
    else if (value === ')') pushToken({ kind: 'right', value });
    else if (/^(>=|<=|!=|=|>|<)$/.test(value)) pushToken({ kind: 'operator', value });
    else if (/^['"]/.test(value) || /^[+-]?(?:\d|\.)/.test(value)) pushToken({ kind: 'literal', value });
    else pushToken({ kind: 'word', value });
  }
  if (!tokens.length) return () => false;
  let cursor = 0;
  const peek = (): PredicateToken | undefined => tokens[cursor];
  const consume = (): PredicateToken => {
    const token = tokens[cursor++];
    if (!token) throw new RpcError(status.INVALID_ARGUMENT, 'Activity predicate ended unexpectedly');
    return token;
  };
  const keyword = (value: string): boolean => peek()?.kind === 'word' && peek()?.value.toUpperCase() === value;
  const acceptKeyword = (value: string): boolean => {
    if (!keyword(value)) return false;
    consume();
    return true;
  };
  const expectKeyword = (value: string): void => {
    if (!acceptKeyword(value)) throw new RpcError(status.INVALID_ARGUMENT, `Activity predicate expected ${value}`);
  };
  const resolveField = (name: string): Field => {
    const aliases: Record<string, Field> = {
      activitytype: 'activitytype',
      activityid: 'activityid',
      activitystate: 'activitystate',
      activitystatus: 'activitystate',
      status: 'activitystate',
      attempts: 'attempts',
      activityattempt: 'attempts',
      activityattempts: 'attempts',
      backoffinterval: 'backoffinterval',
      lastfailure: 'lastfailure',
      taskqueue: 'taskqueue',
      startedtime: 'startedtime',
    };
    const field = aliases[name.toLowerCase()];
    if (!field) throw new RpcError(status.INVALID_ARGUMENT, `Unsupported activity predicate field ${name}`);
    return field;
  };
  const literal = (field: Field): Literal => {
    const token = consume();
    if (token.kind !== 'literal' && token.kind !== 'word') {
      throw new RpcError(status.INVALID_ARGUMENT, `Activity predicate expected a value, got ${token.value}`);
    }
    let raw = token.value;
    let value: string | number | bigint = raw;
    if (token.kind === 'literal' && /^['"]/.test(token.value)) {
      const quote = token.value[0]!;
      raw = token.value.slice(1, -1).replaceAll(quote + quote, quote);
      value = raw;
    }
    if (field === 'startedtime') {
      if (token.kind !== 'literal') {
        throw new RpcError(status.INVALID_ARGUMENT, 'StartedTime values must be single-quoted timestamps or Unix nanoseconds');
      }
      if (token.value.startsWith('"')) {
        throw new RpcError(status.INVALID_ARGUMENT, 'StartedTime timestamps must use single quotes');
      }
      if (!token.value.startsWith("'")) {
        if (!/^[+-]?\d+$/.test(raw)) {
          throw new RpcError(status.INVALID_ARGUMENT, 'StartedTime values must be single-quoted timestamps or Unix nanoseconds');
        }
        const timestampNanos = BigInt(raw.startsWith('+') ? raw.slice(1) : raw);
        const minimumNanos = -(1n << 63n);
        const maximumNanos = (1n << 63n) - 1n;
        if (timestampNanos < minimumNanos || timestampNanos > maximumNanos) {
          throw new RpcError(status.INVALID_ARGUMENT, `Invalid StartedTime value ${raw}`);
        }
        return { raw, value: timestampNanos > 0n ? timestampNanos : 0n };
      }
      return { raw, value: predicateTimestampNanoseconds(raw) };
    }
    if (field === 'attempts') {
      if (token.kind !== 'literal' || !/^[+-]?\d+$/.test(raw)) {
        throw new RpcError(status.INVALID_ARGUMENT, `Expected an integer value for ${field}`);
      }
      const number = Number(raw);
      if (!Number.isSafeInteger(number)) throw new RpcError(status.INVALID_ARGUMENT, `Invalid integer value ${raw}`);
      return { raw, value: number };
    }
    if (field === 'backoffinterval') {
      if (token.kind !== 'literal' || !/^[+-]?\d+$/.test(raw)) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Expected an integer BackoffInterval value in seconds');
      }
      const number = Number(raw);
      if (!Number.isSafeInteger(number)) throw new RpcError(status.INVALID_ARGUMENT, `Invalid BackoffInterval value ${raw}`);
      return { raw, value: number };
    }
    if (token.kind !== 'literal' || !token.value.startsWith("'")) {
      throw new RpcError(status.INVALID_ARGUMENT, `Expected a single-quoted string value for ${field}`);
    }
    if (raw.length === 0 && field !== 'lastfailure') {
      throw new RpcError(status.INVALID_ARGUMENT, `String value for ${field} cannot be empty`);
    }
    return { raw, value };
  };
  const compare = (field: Field, operator: string, expected: Literal): (context: ActivityPredicateContext) => boolean => context => {
    const actual = context[field];
    if (actual === undefined) return false;
    if (field === 'lastfailure') {
      if (!actual) return false;
      if (operator !== 'CONTAINS') throw new ActivityPredicateEvaluationError('Unsupported LastFailure operator');
      return String(actual).includes(String(expected.value));
    }
    if (field === 'startedtime') {
      // A missing protobuf timestamp compares as the Unix epoch for scalar comparisons.
      const left = context.startedtimepresent === 0 ? 0n
        : typeof actual === 'bigint' ? actual : BigInt(Math.trunc(Number(actual) * 1_000_000));
      const right = typeof expected.value === 'bigint'
        ? expected.value : BigInt(Math.trunc(Number(expected.value) * 1_000_000));
      switch (operator) {
        case '=': return left === right;
        case '!=': return left !== right;
        case '>': return left > right;
        case '>=': return left >= right;
        case '<': return left < right;
        case '<=': return left <= right;
        default: return false;
      }
    }
    if (field === 'attempts' || field === 'backoffinterval') {
      const left = Number(actual);
      const right = Number(expected.value);
      switch (operator) {
        case '=': return left === right;
        case '!=': return left !== right;
        case '>': return left > right;
        case '>=': return left >= right;
        case '<': return left < right;
        case '<=': return left <= right;
        default: return false;
      }
    }
    const actualValue = String(actual);
    const expectedValue = String(expected.value);
    const normalizedActual = field === 'activitystate'
      ? activityStatePredicateAliases[actualValue] ?? actualValue
      : actualValue;
    const right = field === 'activitystate'
      ? activityStatePredicateAliases[expectedValue] ?? expectedValue
      : expectedValue;
    switch (operator) {
      case '=': return normalizedActual === right;
      case '!=': return normalizedActual !== right;
      case 'STARTS_WITH': return normalizedActual.startsWith(right);
      case 'NOT STARTS_WITH': return !normalizedActual.startsWith(right);
      case 'CONTAINS': return normalizedActual.includes(right);
      case 'NOT CONTAINS': return !normalizedActual.includes(right);
      default: return false;
    }
  };
  const validateOperator = (field: Field, operator: string): void => {
    const allowed = field === 'activitytype' || field === 'activityid' || field === 'taskqueue'
      ? ['=', '!=', 'STARTS_WITH', 'NOT STARTS_WITH']
      : field === 'activitystate' ? ['=', '!=']
        : field === 'attempts' || field === 'backoffinterval' || field === 'startedtime'
          ? ['=', '!=', '>', '>=', '<', '<=', 'BETWEEN', 'NOT BETWEEN']
            : ['=', '!=', 'STARTS_WITH', 'NOT STARTS_WITH', 'CONTAINS', 'NOT CONTAINS'];
    if (!allowed.includes(operator)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Unsupported activity predicate operator ${operator} for ${field}`);
    }
  };
  const evaluateRange = (
    field: Field,
    lowerValue: Literal,
    upperValue: Literal,
    negated: boolean,
  ): ((context: ActivityPredicateContext) => boolean) => {
    validateOperator(field, negated ? 'NOT BETWEEN' : 'BETWEEN');
    const lower = compare(field, '>=', lowerValue);
    const upper = compare(field, '<=', upperValue);
    return context => {
      if (field === 'startedtime' && context.startedtimepresent === 0) return negated;
      const withinRange = lower(context) && upper(context);
      return negated ? !withinRange : withinRange;
    };
  };
  const parseOr = (): ((context: ActivityPredicateContext) => boolean) => {
    const alternatives = [parseAnd()];
    while (keyword('OR')) {
      consume();
      alternatives.push(parseAnd());
    }
    if (alternatives.length === 1) return alternatives[0]!;
    return context => {
      for (const evaluate of alternatives) if (evaluate(context)) return true;
      return false;
    };
  };
  const parseAnd = (): ((context: ActivityPredicateContext) => boolean) => {
    const conjuncts = [parsePrimary()];
    while (keyword('AND')) {
      consume();
      conjuncts.push(parsePrimary());
    }
    if (conjuncts.length === 1) return conjuncts[0]!;
    return context => {
      for (const evaluate of conjuncts) if (!evaluate(context)) return false;
      return true;
    };
  };
  const parsePrimary = (): ((context: ActivityPredicateContext) => boolean) => {
    if (peek()?.kind === 'left') {
      consume();
      const evaluate = parseOr();
      if (peek()?.kind !== 'right') throw new RpcError(status.INVALID_ARGUMENT, 'Activity predicate is missing a closing parenthesis');
      consume();
      return evaluate;
    }
    const fieldToken = consume();
    if (fieldToken.kind !== 'word') throw new RpcError(status.INVALID_ARGUMENT, `Unsupported activity predicate field ${fieldToken.value}`);
    const field = resolveField(fieldToken.value);
    const negated = acceptKeyword('NOT');
    if (acceptKeyword('BETWEEN')) {
      const low = literal(field);
      expectKeyword('AND');
      const high = literal(field);
      return evaluateRange(field, low, high, negated);
    }
    if (acceptKeyword('STARTS_WITH')) {
      const operator = negated ? 'NOT STARTS_WITH' : 'STARTS_WITH';
      validateOperator(field, operator);
      return compare(field, operator, literal(field));
    }
    if (acceptKeyword('CONTAINS')) {
      const operator = negated ? 'NOT CONTAINS' : 'CONTAINS';
      validateOperator(field, operator);
      return compare(field, operator, literal(field));
    }
    if (negated) throw new RpcError(status.INVALID_ARGUMENT, 'NOT must precede BETWEEN, STARTS_WITH, or CONTAINS in an activity predicate');
    const operator = consume();
    if (operator.kind !== 'operator') throw new RpcError(status.INVALID_ARGUMENT, `Unsupported activity predicate operator ${operator.value}`);
    validateOperator(field, operator.value);
    return compare(field, operator.value, literal(field));
  };
  acceptKeyword('WHERE');
  const evaluate = parseOr();
  if (cursor !== tokens.length) throw new RpcError(status.INVALID_ARGUMENT, `Unexpected activity predicate token ${tokens[cursor]!.value}`);
  if (query.length <= maxCachedActivityPredicateLength) {
    compiledActivityPredicates.set(query, evaluate);
    if (compiledActivityPredicates.size > maxCachedActivityPredicates) {
      const leastRecentlyUsed = compiledActivityPredicates.keys().next().value;
      if (leastRecentlyUsed !== undefined) compiledActivityPredicates.delete(leastRecentlyUsed);
    }
  }
  return evaluate;
}

function predicateTimestampNanoseconds(value: string): bigint {
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})$/.exec(value);
  if (!match) throw new RpcError(status.INVALID_ARGUMENT, `Invalid StartedTime value ${value}`);
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  const daysPerMonth = [31, (year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0)) ? 29 : 28,
    31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  if (month < 1 || month > 12 || day < 1 || day > daysPerMonth[month - 1]! ||
    hour > 23 || minute > 59 || second > 59) {
    throw new RpcError(status.INVALID_ARGUMENT, `Invalid StartedTime value ${value}`);
  }
  const timezone = match[8]!;
  if (timezone !== 'Z') {
    const offsetHours = Number(timezone.slice(1, 3));
    const offsetMinutes = Number(timezone.slice(4, 6));
    if (offsetHours > 23 || offsetMinutes > 59) {
      throw new RpcError(status.INVALID_ARGUMENT, `Invalid StartedTime value ${value}`);
    }
  }
  const baseTimestamp = Date.parse(value.replace(/\.\d+(?=(?:Z|[+-]\d{2}:\d{2})$)/, ''));
  if (!Number.isFinite(baseTimestamp)) throw new RpcError(status.INVALID_ARGUMENT, `Invalid StartedTime value ${value}`);
  const fractionalNanoseconds = BigInt(((match[7] ?? '') + '000000000').slice(0, 9));
  return BigInt(baseTimestamp) * 1_000_000n + fractionalNanoseconds;
}

/** The retry backoff (ms) of a pending activity as reported by DescribeWorkflowExecution. */
export function pendingActivityBackoffInterval(activity: Record<string, unknown>): number | undefined {
  if (!activity.lastFailure || activity.scheduledTime == null || activity.lastAttemptCompleteTime == null) {
    return undefined;
  }
  try {
    const scheduledTime = timestampNanoseconds(
      activity.scheduledTime as { seconds?: unknown; nanos?: number | null },
    );
    const lastAttemptCompleteTime = timestampNanoseconds(
      activity.lastAttemptCompleteTime as { seconds?: unknown; nanos?: number | null },
    );
    const intervalSeconds = (scheduledTime - lastAttemptCompleteTime) / 1_000_000_000n;
    return Number(intervalSeconds > 0n ? intervalSeconds * 1000n : 0n);
  } catch {
    return undefined;
  }
}

/** Decodes the request of a workflow-rule scan batch job, or `undefined` for any other job kind. */
export function workflowRuleScanRequest(data: Uint8Array): WorkflowRuleScanRequest | undefined {
  try {
    // A batch job's stored request: a rule scan's is the JSON `startWorkflowRuleScan` writes.
    const value = JSON.parse(Buffer.from(data).toString('utf8')) as { workflowRuleScan?: WorkflowRuleScanRequest | null };
    return value.workflowRuleScan && typeof value.workflowRuleScan === 'object'
      ? value.workflowRuleScan
      : undefined;
  } catch {
    return undefined;
  }
}

/** Evaluate a rule's visibility predicate against the current execution state. */
export function workflowRuleMatchesWorkflow(record: WorkflowRecord, expression: VisibilityQueryExpression): boolean {
  const statusNames: Record<WorkflowRecord['status'], string> = {
    running: 'Running',
    completed: 'Completed',
    failed: 'Failed',
    canceled: 'Canceled',
    terminated: 'Terminated',
    'continued-as-new': 'ContinuedAsNew',
    'timed-out': 'TimedOut',
    paused: 'Paused',
  };
  const evaluate = (node: VisibilityQueryExpression): boolean | undefined => {
    if (node.kind === 'and' || node.kind === 'or') {
      const left = evaluate(node.left);
      if (left === undefined) return undefined;
      if ((node.kind === 'and' && !left) || (node.kind === 'or' && left)) return left;
      return evaluate(node.right);
    }
    if (node.kind === 'not') {
      if (node.expression.kind !== 'predicate' || node.expression.operator !== 'BETWEEN') return undefined;
      const value = evaluate(node.expression);
      return value === undefined ? undefined : !value;
    }
    if (node.kind !== 'predicate') return undefined;
    const { attributeName, operator, values } = node;
    const expected = values[0];
    if (attributeName === 'StartTime') {
      if (typeof expected !== 'number') return undefined;
      const actual = record.startTime;
      switch (operator) {
        case '=': return actual === expected;
        case '!=': return actual !== expected;
        case '>': return actual > expected;
        case '>=': return actual >= expected;
        case '<': return actual < expected;
        case '<=': return actual <= expected;
        case 'BETWEEN': return typeof values[1] === 'number' && actual >= expected && actual <= values[1];
        default: return undefined;
      }
    }
    const actual = attributeName === 'WorkflowId' ? record.workflowId
      : attributeName === 'WorkflowType' ? record.workflowType
        : attributeName === 'ExecutionStatus' ? statusNames[record.status] : undefined;
    if (!actual || typeof expected !== 'string' || (!expected && attributeName !== 'WorkflowType')) return undefined;
    switch (operator) {
      case '=': return actual === expected;
      case '!=': return actual !== expected;
      case 'STARTS_WITH':
      case 'NOT STARTS_WITH': {
        if (attributeName === 'ExecutionStatus') return undefined;
        // Temporal compares the WorkflowType literal against the execution's type as the prefix.
        const matches = attributeName === 'WorkflowType' ? expected.startsWith(actual) : actual.startsWith(expected);
        return operator === 'STARTS_WITH' ? matches : !matches;
      }
      default: return undefined;
    }
  };
  return evaluate(expression) === true;
}

/** The History-store operations the workflow rule subsystem uses. */
export type WorkflowRuleStore = Pick<NativeAsyncEventStore,
  | 'countWorkflowRules'
  | 'createBatchOperation'
  | 'createWorkflowRule'
  | 'deleteWorkflowRule'
  | 'getActivityExecutionState'
  | 'getActivityPause'
  | 'getBatchOperation'
  | 'getNamespaceById'
  | 'getWorkflowRule'
  | 'getWorkflowRuleByRequest'
  | 'hasWorkflowRuleApplication'
  | 'listCustomSearchAttributes'
  | 'listDueWorkflowRules'
  | 'listHistory'
  | 'listWorkflowRulesPage'
  | 'listNamespaces'
  | 'listWorkflowRules'
  | 'recordWorkflowRuleApplication'
  | 'setActivityPause'
  | 'setWorkflowRuleExpirations'
>;

/**
 * Everything `WorkflowRuleService` needs from the rest of the History service. Rules are evaluated
 * against pending-activity state (options, retry delay, attempt status), which the activity
 * implementation in `TemporalWorkflowService` derives from History; rules reach it through these
 * callbacks.
 */
export interface WorkflowRuleServiceDependencies {
  /** History store; the workflow service passes its observed store so append side effects still fire. */
  readonly store: WorkflowRuleStore;
  /** Dynamic configuration: Workflow Rules API access and per-namespace rule limits. */
  readonly config: Pick<WorkflowTaskCompletionPaginationConfigProvider,
    | 'workflowRulesApisEnabledForNamespace'
    | 'maxWorkflowRulesPerNamespace'
  >;
  /** This cluster's name: rule expiration only runs for global namespaces that are active here. */
  readonly clusterName: string;
  /** Selects the Cassandra-specific expiration-index backfill. */
  readonly clusterRuntimeInfo: { readonly persistenceStore: string };
  /** Resolves a request's namespace name (NOT_FOUND when it does not exist). */
  getNamespaceAsync(namespace: unknown): Promise<NamespaceRecord>;
  resolveExecutionAsync(request: {
    namespace: string;
    execution: Temporal.api.common.v1.IWorkflowExecution | null | undefined;
  }): Promise<{ namespace: NamespaceRecord; record: WorkflowRecord }>;
  pendingActivitiesAsync(
    history: Uint8Array[],
    key?: WorkflowKey,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<Record<string, unknown>[]>;
  activityOptionsForAsync(
    record: WorkflowRecord,
    scheduledEventId: number,
    scheduled: Temporal.api.history.v1.IActivityTaskScheduledEventAttributes,
    history: Uint8Array[],
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<{ retryPolicy?: ActivityRetryPolicy }>;
  activityRetryDelay(policy: ActivityRetryPolicy, attempt: number, failure?: ActivityRetryFailure): number;
  activityCancelRequested(
    history: Uint8Array[], scheduledEventId: number, historyIndex?: WorkflowActivityHistoryIndex,
  ): boolean;
  activityAttemptIsRunning(
    history: Uint8Array[], scheduledEventId: number, historyIndex?: WorkflowActivityHistoryIndex,
  ): boolean;
  activityRuleStartedTime(
    history: Uint8Array[],
    scheduledEventId: number,
    executionState?: ActivityExecutionStateRecord,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): { startedTime: bigint; startedTimePresent: boolean };
}

/**
 * Workflow Rules: the Create/Describe/Delete/List/TriggerWorkflowRule RPCs, the optional scan that
 * applies a new rule to already-running workflows (persisted as a batch job and driven by the batch
 * operation processor), applying rules when an activity attempt starts or is retried, and deleting
 * expired rules.
 *
 * Invariants:
 * - An expired rule is never applied or returned: reads treat expired rules as absent and delete
 *   them conditionally on their stored data, so a concurrently re-created rule is not removed.
 * - Scans record each application once. Activity transitions evaluate rules again, including after an unpause.
 * - Predicates and visibility queries are validated when a rule is created, so stored rules compile.
 */
export class WorkflowRuleService {
  constructor(private readonly deps: WorkflowRuleServiceDependencies) {}

  async backfillWorkflowRuleExpirationIndexes(): Promise<void> {
    const cassandraBackfillStore = this.deps.store as WorkflowRuleStore & {
      listWorkflowRulesForExpirationBackfill?: (
        namespaceId: string,
        pageSize: number,
        pageState?: Uint8Array,
      ) => Promise<{ records: WorkflowRuleRecord[]; pageState?: Uint8Array }>;
    };
    const indexRecords = async (records: WorkflowRuleRecord[], namespaceId: string): Promise<void> => {
      const updates: WorkflowRuleExpirationUpdate[] = [];
      for (const record of records) {
        if (record.expirationTime !== null) continue;
        const rule = decodeMessage<WorkflowRule>(temporal.api.rules.v1.WorkflowRule, record.ruleData);
        const spec = rule.spec;
        updates.push({
          ruleId: record.ruleId,
          expectedRuleData: record.ruleData,
          expirationTime: spec?.expirationTime == null ? 0 : timestampMilliseconds(spec.expirationTime),
        });
      }
      if (updates.length) await this.deps.store.setWorkflowRuleExpirations(namespaceId, updates);
    };
    for (const namespace of await this.deps.store.listNamespaces()) {
      if (namespace.state >= 3 || (namespace.isGlobalNamespace &&
        namespace.replicationConfig.activeClusterName !== this.deps.clusterName)) continue;
      const listCassandraBackfillPage = cassandraBackfillStore.listWorkflowRulesForExpirationBackfill;
      if (this.deps.clusterRuntimeInfo.persistenceStore === 'cassandra' && listCassandraBackfillPage) {
        let pageState: Uint8Array | undefined;
        do {
          const page = await listCassandraBackfillPage.call(cassandraBackfillStore, namespace.id, 500, pageState);
          await indexRecords(page.records, namespace.id);
          pageState = page.pageState;
        } while (pageState);
        continue;
      }
      const total = await this.deps.store.countWorkflowRules(namespace.id);
      let listed = 0;
      let cursor: WorkflowRuleListCursor | undefined;
      while (listed < total) {
        const pageSize = Math.min(500, total - listed);
        const page = await this.deps.store.listWorkflowRulesPage(namespace.id, pageSize, {
          offset: listed,
          ...(cursor ? { cursor } : {}),
        }, () => true);
        await indexRecords(page.records, namespace.id);
        listed += page.records.length;
        if (!page.hasMore) break;
        if (!page.nextCursor) throw new Error('Workflow Rule expiration backfill page cursor is missing');
        cursor = page.nextCursor;
      }
    }
  }

  async withWorkflowRulesApiEnabled(
    request: { namespace?: string | null | undefined },
    methodName: string,
    operation: () => Promise<unknown>,
  ): Promise<unknown> {
    const namespaceName = String(request.namespace ?? '');
    if (!this.deps.config.workflowRulesApisEnabledForNamespace(namespaceName)) {
      throw new RpcError(status.UNIMPLEMENTED, `method ${methodName} not supported`);
    }
    return operation();
  }

  async createWorkflowRule(request: ApiRequest<Temporal.api.workflowservice.v1.ICreateWorkflowRuleRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const spec = request.spec;
    if (!spec) throw new RpcError(status.INVALID_ARGUMENT, 'spec is required');
    const ruleId = required(spec.id, 'spec.id');
    await this.validateWorkflowRuleSpec(spec, true, namespace.id);
    if (workflowRuleSpecExpired(spec)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'spec.expirationTime must be in the future');
    }
    const requestId = String(request.requestId ?? '');
    const existingRequest = await this.getActiveWorkflowRuleByRequest(namespace.id, requestId);
    if (existingRequest) return this.workflowRuleCreationResponse(existingRequest);
    const forceScan = Boolean(request.forceScan);
    const now = Date.now();
    if (workflowRuleSpecExpired(spec, now)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'spec.expirationTime must be in the future');
    }
    const scanJobId = forceScan ? randomUUID() : '';
    const ruleData = encodeMessage(temporal.api.rules.v1.WorkflowRule, {
      createTime: timestamp(now),
      spec,
      createdByIdentity: String(request.identity ?? ''),
      description: String(request.description ?? ''),
    });
    const rule: WorkflowRuleRecord = {
      namespaceId: namespace.id,
      ruleId,
      ruleData,
      createRequestId: requestId,
      scanJobId,
      createdAt: now,
      expirationTime: spec.expirationTime == null ? 0 : timestampMilliseconds(spec.expirationTime),
    };
    const maxWorkflowRules = this.deps.config
      .maxWorkflowRulesPerNamespace(namespace.name);
    const createResult = await this.deps.store.createWorkflowRule(rule, maxWorkflowRules);
    if (createResult === 'max-rules') {
      throw new RpcError(status.INVALID_ARGUMENT, `Workflow Rule limit exceeded. Max: ${maxWorkflowRules}`);
    }
    if (createResult === 'already-exists') {
      const retried = await this.getActiveWorkflowRuleByRequest(namespace.id, requestId);
      if (retried) return this.workflowRuleCreationResponse(retried);
      if (!requestId && forceScan) {
        const existing = await this.getActiveWorkflowRule(namespace.id, ruleId);
        if (existing && this.matchesForceScanRetry(existing, spec, request)) {
          return this.workflowRuleCreationResponse(existing);
        }
      }
      throw new RpcError(status.ALREADY_EXISTS, `Workflow rule ${ruleId} already exists`);
    }
    return this.workflowRuleCreationResponse(rule);
  }

  private async workflowRuleCreationResponse(record: WorkflowRuleRecord): Promise<unknown> {
    if (record.scanJobId && !await this.deps.store.getBatchOperation(record.namespaceId, record.scanJobId)) {
      const storedRule = decodeMessage<WorkflowRule>(temporal.api.rules.v1.WorkflowRule, record.ruleData);
      if (!storedRule.spec) throw new Error(`Workflow rule ${record.ruleId} has no specification for its scan`);
      await this.startWorkflowRuleScan(record.namespaceId, record, storedRule.spec, {
        identity: String(storedRule.createdByIdentity ?? ''),
      });
    }
    return {
      rule: decodeMessage(temporal.api.rules.v1.WorkflowRule, record.ruleData),
      jobId: record.scanJobId,
    };
  }

  private matchesForceScanRetry(
    record: WorkflowRuleRecord,
    spec: WorkflowRuleSpec,
    request: ApiRequest<Temporal.api.workflowservice.v1.ICreateWorkflowRuleRequest>,
  ): boolean {
    if (!record.scanJobId || record.createRequestId) return false;
    const stored = decodeMessage<WorkflowRule>(temporal.api.rules.v1.WorkflowRule, record.ruleData);
    return Boolean(stored.spec) && Buffer.from(encodeMessage(temporal.api.rules.v1.WorkflowRuleSpec, stored.spec!))
      .equals(Buffer.from(encodeMessage(temporal.api.rules.v1.WorkflowRuleSpec, spec))) &&
      String(stored.createdByIdentity ?? '') === String(request.identity ?? '') &&
      String(stored.description ?? '') === String(request.description ?? '');
  }

  async describeWorkflowRule(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeWorkflowRuleRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const ruleId = required(request.ruleId, 'ruleId');
    const record = await this.getActiveWorkflowRule(namespace.id, ruleId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Workflow rule ${ruleId} was not found`);
    return { rule: decodeMessage(temporal.api.rules.v1.WorkflowRule, record.ruleData) };
  }

  async deleteWorkflowRule(request: ApiRequest<Temporal.api.workflowservice.v1.IDeleteWorkflowRuleRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const ruleId = required(request.ruleId, 'ruleId');
    if (!await this.deps.store.deleteWorkflowRule(namespace.id, ruleId)) {
      throw new RpcError(status.NOT_FOUND, `Workflow rule ${ruleId} was not found`);
    }
    return {};
  }

  async listWorkflowRules(request: ApiRequest<Temporal.api.workflowservice.v1.IListWorkflowRulesRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    // ListWorkflowRulesRequest has no page size field.
    const pageSize = 100;
    const requestIdentity = JSON.stringify(['ListWorkflowRules', namespace.id]);
    const position = decodeWorkflowRulePageToken(request.nextPageToken, requestIdentity);
    const now = Date.now();
    const page = await this.deps.store.listWorkflowRulesPage(namespace.id, pageSize, position,
      record => !workflowRuleRecordExpired(record, now));
    if (page.hasMore && !page.nextCursor) throw new RpcError(status.INTERNAL, 'Workflow Rule page cursor is missing');

    return {
      rules: page.records.map(record => decodeMessage(temporal.api.rules.v1.WorkflowRule, record.ruleData)),
      nextPageToken: page.hasMore
        ? encodeWorkflowRulePageToken(page.nextOffset, page.nextCursor!, requestIdentity)
        : new Uint8Array(),
    };
  }

  private async getActiveWorkflowRule(namespaceId: string, ruleId: string): Promise<WorkflowRuleRecord | undefined> {
    let record = await this.deps.store.getWorkflowRule(namespaceId, ruleId);
    for (let attempt = 0; record && workflowRuleRecordExpired(record) && attempt < 3; attempt++) {
      if (await this.deps.store.deleteWorkflowRule(namespaceId, ruleId, record.ruleData)) return undefined;
      record = await this.deps.store.getWorkflowRule(namespaceId, ruleId);
    }
    return record && !workflowRuleRecordExpired(record) ? record : undefined;
  }

  private async getActiveWorkflowRuleByRequest(
    namespaceId: string,
    requestId: string,
  ): Promise<WorkflowRuleRecord | undefined> {
    let record = await this.deps.store.getWorkflowRuleByRequest(namespaceId, requestId);
    for (let attempt = 0; record && workflowRuleRecordExpired(record) && attempt < 3; attempt++) {
      if (await this.deps.store.deleteWorkflowRule(namespaceId, record.ruleId, record.ruleData)) return undefined;
      record = await this.deps.store.getWorkflowRuleByRequest(namespaceId, requestId);
    }
    return record && !workflowRuleRecordExpired(record) ? record : undefined;
  }

  async triggerWorkflowRule(
    request: ApiRequest<Temporal.api.workflowservice.v1.ITriggerWorkflowRuleRequest> & InternalWorkflowRuleScanJobIdField,
  ): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const { record } = await this.deps.resolveExecutionAsync({ namespace: namespace.name, execution: request.execution });
    if (!isOpenWorkflow(record.status)) return { applied: false };
    let spec: WorkflowRuleSpec;
    let identity = String(request.identity ?? '');
    let ruleId = '';
    let ruleRecord: WorkflowRuleRecord | undefined;
    if (request.id) {
      ruleId = String(request.id);
      const stored = await this.getActiveWorkflowRule(namespace.id, ruleId);
      const expectedScanJobId = String(request.workflowRuleScanJobId ?? '');
      if (!stored) {
        if (expectedScanJobId) return { applied: false };
        throw new RpcError(status.NOT_FOUND, `Workflow rule ${ruleId} was not found`);
      }
      if (expectedScanJobId && stored.scanJobId !== expectedScanJobId) return { applied: false };
      ruleRecord = stored;
      const rule = decodeMessage<WorkflowRule>(temporal.api.rules.v1.WorkflowRule, stored.ruleData);
      // createWorkflowRule stores only rules that have a spec.
      spec = rule.spec!;
      identity ||= String(rule.createdByIdentity ?? '');
    } else {
      if (!request.spec) throw new RpcError(status.INVALID_ARGUMENT, 'Either id or spec is required');
      spec = request.spec;
      await this.validateWorkflowRuleSpec(spec, false, record.namespaceId);
      if (workflowRuleSpecExpired(spec)) return { applied: false };
    }
    const history = await this.deps.store.listHistory(workflowKey(record));
    const matches = await this.applyWorkflowRuleToActivitiesAsync(record, history, spec, {
      identity,
      reason: `Workflow rule ${ruleId || String(spec.id || 'triggered')}`,
    }, ruleRecord);
    return { applied: matches };
  }

  private async validateWorkflowRuleSpec(spec: WorkflowRuleSpec, requireId: boolean, namespaceId: string): Promise<void> {
    if (requireId) required(spec.id, 'spec.id');
    validateProtobufTimestamp(spec.expirationTime, 'spec.expirationTime');
    if (!spec.activityStart) throw new RpcError(status.INVALID_ARGUMENT, 'spec.activityStart is required');
    const actions = spec.actions;
    if (!Array.isArray(actions) || actions.length === 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'spec.actions must contain at least one action');
    }
    if (actions.some(action => !action?.activityPause)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Each workflow rule action must specify activityPause');
    }
    const predicate = String(spec.activityStart.predicate ?? '');
    if (!predicate.trim()) {
      throw new RpcError(status.INVALID_ARGUMENT, 'spec.activityStart.predicate is required');
    }
    compileActivityPredicate(predicate);
    await this.workflowRuleVisibilityFilterAsync(spec, namespaceId);
  }

  private async activityRuleContextAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    historyIndex: WorkflowActivityHistoryIndex,
    scheduledEventId: number,
    attempt: number,
    activityStatus?: string,
    taskAvailableAt?: number,
    transaction?: AsyncTaskStartTransactionContext,
    activityPauseOverride?: boolean,
    backoffIntervalOverride?: number,
  ): Promise<ActivityPredicateContext | undefined> {
    const scheduled = historyIndex.scheduledAttributes(scheduledEventId);
    if (!scheduled) return undefined;
    const store = transaction ?? this.deps.store;
    const latestFailure = historyIndex.latestActivityRetryEvent(scheduledEventId);
    const latestFailureEvent = latestFailure ? decodeHistoryEvent(latestFailure) : undefined;
    const [executionState, pause] = await Promise.all([
      store.getActivityExecutionState(workflowKey(record), scheduledEventId),
      store.getActivityPause(workflowKey(record), scheduledEventId),
    ]);
    const failureTime = latestFailureEvent ? timestampMilliseconds(latestFailureEvent.eventTime) : 0;
    const failureAttributes = latestFailureEvent
      ? latestFailureEvent.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
        ? latestFailureEvent.activityTaskFailedEventAttributes : latestFailureEvent.activityTaskTimedOutEventAttributes
      : undefined;
    const options = await this.deps.activityOptionsForAsync(record, scheduledEventId, scheduled, history, transaction);
    const scheduledAttemptTime = executionState?.nextAttemptScheduleTime ??
      executionState?.currentAttemptScheduledTime ?? taskAvailableAt;
    const persistedBackoffInterval = executionState?.lastFailure
      ? scheduledAttemptTime !== undefined && executionState.lastAttemptCompleteTime !== undefined
        ? Math.max(0, scheduledAttemptTime - executionState.lastAttemptCompleteTime)
        : this.deps.activityRetryDelay(options.retryPolicy, Math.max(1, executionState.attempt - 1), executionState.lastFailure)
      : undefined;
    const backoffInterval = backoffIntervalOverride ?? persistedBackoffInterval ?? (latestFailureEvent
        ? (taskAvailableAt !== undefined
          ? Math.max(0, taskAvailableAt - failureTime)
          : this.deps.activityRetryDelay(options.retryPolicy, Math.max(1, attempt - 1), failureAttributes?.failure))
        : 0);
    const paused = activityPauseOverride ?? pause?.paused ??
      (record.workflowType === standaloneActivityWorkflowType && record.status === 'paused');
    const cancelRequested = this.deps.activityCancelRequested(history, scheduledEventId, historyIndex);
    const attemptIsStarted = executionState
      ? executionState.state === 'started'
      : this.deps.activityAttemptIsRunning(history, scheduledEventId, historyIndex);
    const state = activityStatus ?? (paused ? 'Paused' : cancelRequested ? 'CancelRequested'
      : attemptIsStarted ? 'Started' : 'Scheduled');
    const { startedTime, startedTimePresent } = this.deps.activityRuleStartedTime(
      history, scheduledEventId, executionState, historyIndex,
    );
    const lastFailure = String(executionState?.lastFailure?.message ?? failureAttributes?.failure?.message ?? '');
    return {
      activitytype: String(scheduled.activityType?.name ?? ''),
      activityid: String(scheduled.activityId ?? ''),
      activityattempt: attempt,
      activitystate: state,
      activitystatus: state,
      attempts: attempt,
      ...(attempt >= 2 ? { backoffinterval: Math.trunc(Math.max(0, backoffInterval) / 1000) } : {}),
      ...(lastFailure ? { lastfailure: lastFailure } : {}),
      startedtime: startedTime,
      startedtimepresent: startedTimePresent ? 1 : 0,
      taskqueue: String(scheduled.taskQueue?.name ?? record.taskQueue),
    };
  }

  private async startWorkflowRuleScan(
    namespaceId: string,
    rule: WorkflowRuleRecord,
    spec: WorkflowRuleSpec,
    request: { identity?: string | null | undefined },
  ): Promise<void> {
    const now = Date.now();
    const scanRequest: { workflowRuleScan: WorkflowRuleScanRequest } = {
      workflowRuleScan: {
        ruleId: rule.ruleId,
        identity: String(request.identity ?? ''),
        query: String(spec.visibilityQuery ?? ''),
        maxOperationsPerSecond: 0,
        scanMode: 'paged',
        scanId: randomUUID(),
      },
    };
    const progress: BatchOperationProgress = {
      cursor: 0, completeCount: 0, failureCount: 0,
      inFlightIndexes: [], retryIndexes: [], lastOperationStartTime: 0,
      workflowRuleScanNextChunkIndex: 0,
      workflowRuleScanFinished: false,
    };
    await this.deps.store.createBatchOperation({
      namespaceId,
      jobId: rule.scanJobId,
      requestData: Buffer.from(JSON.stringify(scanRequest)),
      executionsData: Buffer.from('[]'),
      progressData: Buffer.from(JSON.stringify(progress)),
      operationType: BatchOperationType.BATCH_OPERATION_TYPE_UNSPECIFIED,
      state: BatchOperationState.BATCH_OPERATION_STATE_RUNNING,
      startTime: now,
      closeTime: null,
      nextActionTime: now,
      reason: '',
    });
  }

  private async workflowRuleVisibilityFilterAsync(
    spec: WorkflowRuleSpec,
    namespaceId: string,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<VisibilityQueryExpression | undefined> {
    const query = String(spec.visibilityQuery ?? '').trim();
    if (!query) return undefined;
    const context = transaction ?? this.deps.store;
    const [customAttributes, namespace] = await Promise.all([
      context.listCustomSearchAttributes(namespaceId),
      context.getNamespaceById(namespaceId),
    ]);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    try {
      const aliases = namespace.customSearchAttributeAliases;
      const expression = parseVisibilityQueryExpression(
        query, searchAttributeTypesWithAliases(customAttributes, aliases), systemSearchAttributes, Date.now(),
        {
          allowNotBetween: true, allowUnaryNot: false, allowNow: false,
          datetimeNumbersRequireIntegerNanoseconds: true, requireRfc3339DateString: true, normalizeWorkflowStatus: false,
        },
      );
      return expression ? remapVisibilityFilterAliases({ visibilityQuery: expression }, aliases, 'to-field').visibilityQuery : undefined;
    } catch (error) {
      if (error instanceof VisibilityQueryError) throw new RpcError(status.INVALID_ARGUMENT, error.message);
      throw error;
    }
  }

  private async applyWorkflowRuleToActivitiesAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    spec: WorkflowRuleSpec,
    action: { identity: string; reason: string },
    ruleRecord?: WorkflowRuleRecord,
    activityOnly?: {
      scheduledEventId: number;
      task: Pick<LeasedTask, 'attempt' | 'availableAt'>;
      activityStatus?: string;
      backoffInterval?: number;
    },
    transaction?: AsyncTaskStartTransactionContext,
    deferredMutation?: WorkflowTaskCompletionMutation,
    activityHistoryIndex?: WorkflowActivityHistoryIndex,
  ): Promise<boolean> {
    if (workflowRuleSpecExpired(spec)) return false;
    const store = transaction ?? this.deps.store;
    const filter = await this.workflowRuleVisibilityFilterAsync(spec, record.namespaceId, transaction);
    if (filter && !workflowRuleMatchesWorkflow(record, filter)) return false;
    const predicate = compileActivityPredicate(String(spec.activityStart?.predicate ?? ''));
    const candidates: Array<{
      scheduledEventId: number;
      attempt: number;
      taskAvailableAt?: number;
      activityStatus?: string;
      backoffInterval?: number;
    }> = activityOnly
      ? [{
        scheduledEventId: activityOnly.scheduledEventId,
        attempt: activityOnly.task.attempt,
        ...(activityOnly.task.availableAt !== undefined ? { taskAvailableAt: activityOnly.task.availableAt } : {}),
        ...(activityOnly.activityStatus !== undefined ? { activityStatus: activityOnly.activityStatus } : {}),
        ...(activityOnly.backoffInterval !== undefined ? { backoffInterval: activityOnly.backoffInterval } : {}),
      }]
      : (await this.deps.pendingActivitiesAsync(history, workflowKey(record), transaction)).map(activity => {
        const backoffInterval = pendingActivityBackoffInterval(activity);
        return {
          scheduledEventId: Number(activity.scheduledEventId ?? 0),
          attempt: Math.max(1, Number(activity.attempt ?? 1)),
          ...(backoffInterval !== undefined ? { backoffInterval } : {}),
        };
      });
    const historyIndex = activityHistoryIndex ?? new WorkflowActivityHistoryIndex(history);
    let applied = false;
    const key = workflowKey(record);
    for (const candidate of candidates) {
      if (!activityOnly && ruleRecord && await store.hasWorkflowRuleApplication(
        ruleRecord.namespaceId, ruleRecord.ruleId, key, candidate.scheduledEventId,
      )) continue;
      const previous = await store.getActivityPause(key, candidate.scheduledEventId);
      const pause = deferredMutation?.activityPauseUpdate;
      const context = await this.activityRuleContextAsync(
        record,
        history,
        historyIndex,
        candidate.scheduledEventId,
        candidate.attempt,
        candidate.activityStatus,
        candidate.taskAvailableAt,
        transaction,
        pause?.paused ?? previous?.paused ?? (record.workflowType === standaloneActivityWorkflowType && record.status === 'paused'),
        candidate.backoffInterval,
      );
      if (!context) continue;
      let matches: boolean;
      try {
        matches = predicate(context);
      } catch (error) {
        if (error instanceof ActivityPredicateEvaluationError) continue;
        throw error;
      }
      if (!matches) continue;
      if (!previous?.paused && !pause) {
        const now = Date.now();
        const activityPauseUpdate: ActivityPauseRecord = {
          ...key,
          scheduledEventId: candidate.scheduledEventId,
          paused: true,
          resetAttempts: false,
          pausedAt: now,
          identity: action.identity,
          reason: action.reason,
          updatedAt: now,
        };
        if (deferredMutation) deferredMutation.activityPauseUpdate = activityPauseUpdate;
        else await store.setActivityPause(activityPauseUpdate);
      }
      if (ruleRecord) {
        if (deferredMutation) {
          (deferredMutation.workflowRuleApplicationUpdates ??= []).push({
            ruleId: ruleRecord.ruleId,
            scheduledEventId: candidate.scheduledEventId,
            ...(ruleRecord.generation ? { generation: ruleRecord.generation } : {}),
          });
        } else await store.recordWorkflowRuleApplication(
          ruleRecord.namespaceId, ruleRecord.ruleId, key, candidate.scheduledEventId,
        );
      }
      applied = true;
    }
    return applied;
  }

  async applyActivityStartRulesAsync(
    namespaceId: string,
    task: Pick<LeasedTask, 'scheduledEventId' | 'attempt' | 'availableAt'>,
    record: WorkflowRecord,
    transaction?: AsyncTaskStartTransactionContext,
    triggerContext?: { activityStatus?: string; backoffInterval?: number },
    deferredMutation?: WorkflowTaskCompletionMutation,
    historySnapshot?: readonly Uint8Array[],
  ): Promise<boolean> {
    const store = transaction ?? this.deps.store;
    const key = workflowKey(record);
    let history: Uint8Array[] | undefined;
    let activityHistoryIndex: WorkflowActivityHistoryIndex | undefined;
    const loadHistory = async (): Promise<Uint8Array[]> => {
      history ??= historySnapshot === undefined ? await store.listHistory(key) : Array.from(historySnapshot);
      return history;
    };
    let applied = false;
    let offset = 0;
    let rules = await store.listWorkflowRules(namespaceId, 1000, 0);
    while (true) {
      for (const ruleRecord of rules) {
        const rule = decodeMessage<WorkflowRule>(temporal.api.rules.v1.WorkflowRule, ruleRecord.ruleData);
        const spec = rule.spec;
        if (!spec || (spec.expirationTime && timestampMilliseconds(spec.expirationTime) <= Date.now()) ||
          !Array.isArray(spec.actions) || !spec.actions.some(action => action.activityPause)) continue;
        const history = await loadHistory();
        activityHistoryIndex ??= new WorkflowActivityHistoryIndex(history);
        if (await this.applyWorkflowRuleToActivitiesAsync(record, history, spec, {
          identity: String(rule.createdByIdentity ?? ''),
          reason: rule.description || `Workflow rule ${ruleRecord.ruleId}`,
        }, ruleRecord, {
          scheduledEventId: task.scheduledEventId,
          task,
          ...triggerContext,
        }, transaction, deferredMutation, activityHistoryIndex)) applied = true;
      }
      if (rules.length < 1000) break;
      offset += rules.length;
      rules = await store.listWorkflowRules(namespaceId, 1000, offset);
    }
    return applied;
  }

  async processDueWorkflowRuleExpirations(limit = 1000): Promise<number> {
    const now = Date.now();
    let deleted = 0;
    const namespaceIds = (await this.deps.store.listNamespaces())
      .filter(namespace => namespace.state < 3 && (!namespace.isGlobalNamespace ||
        namespace.replicationConfig.activeClusterName === this.deps.clusterName))
      .map(namespace => namespace.id);
    for (const record of await this.deps.store.listDueWorkflowRules(now, limit, namespaceIds)) {
      if (!workflowRuleRecordExpired(record, now)) continue;
      if (await this.deps.store.deleteWorkflowRule(record.namespaceId, record.ruleId, record.ruleData)) deleted++;
    }
    return deleted;
  }
}
