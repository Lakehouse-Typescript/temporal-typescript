import { temporal } from './temporal-proto.js';
import { SearchAttributeTypeLimitExceededError } from './domain.js';

const indexedValueType = temporal.api.enums.v1.IndexedValueType;
const supportedIndexedValueTypes = new Set(Object.values(indexedValueType).filter(
  (value): value is number => typeof value === 'number' && value > 0,
));

export const systemSearchAttributes: Record<string, number> = {
  WorkflowId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  WorkflowType: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  TaskQueue: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  ExecutionStatus: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  StartTime: indexedValueType.INDEXED_VALUE_TYPE_DATETIME,
  CloseTime: indexedValueType.INDEXED_VALUE_TYPE_DATETIME,
  ExecutionTime: indexedValueType.INDEXED_VALUE_TYPE_DATETIME,
  ExecutionDuration: indexedValueType.INDEXED_VALUE_TYPE_INT,
  HistoryLength: indexedValueType.INDEXED_VALUE_TYPE_INT,
  HistorySizeBytes: indexedValueType.INDEXED_VALUE_TYPE_INT,
  RunId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  StateTransitionCount: indexedValueType.INDEXED_VALUE_TYPE_INT,
  ParentWorkflowId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  ParentRunId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  RootWorkflowId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  RootRunId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  BatcherNamespace: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  BatcherUser: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  BinaryChecksums: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
  BuildIds: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
  TemporalChangeVersion: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
  TemporalWorkerDeployment: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  TemporalWorkerDeploymentVersion: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  TemporalUsedWorkerDeploymentVersions: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
  TemporalWorkflowVersioningBehavior: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  TemporalSchedulePaused: indexedValueType.INDEXED_VALUE_TYPE_BOOL,
  TemporalNamespaceDivision: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  TemporalPauseInfo: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
  TemporalReportedProblems: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
  TemporalScheduledStartTime: indexedValueType.INDEXED_VALUE_TYPE_DATETIME,
  TemporalScheduledById: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  TemporalExternalPayloadCount: indexedValueType.INDEXED_VALUE_TYPE_INT,
  TemporalExternalPayloadSizeBytes: indexedValueType.INDEXED_VALUE_TYPE_INT,
};

// Temporal keeps a small set of predefined attributes writable for compatibility.
export const userWritableSystemSearchAttributes = new Set([
  'BinaryChecksums',
  'BuildIds',
  'TemporalChangeVersion',
  'BatcherNamespace',
  'BatcherUser',
  'TemporalScheduledStartTime',
  'TemporalScheduledById',
  'TemporalSchedulePaused',
  'TemporalNamespaceDivision',
  'TemporalPauseInfo',
  'TemporalReportedProblems',
]);

export const searchAttributeTypeNames: Record<number, string> = {
  [indexedValueType.INDEXED_VALUE_TYPE_TEXT]: 'Text',
  [indexedValueType.INDEXED_VALUE_TYPE_KEYWORD]: 'Keyword',
  [indexedValueType.INDEXED_VALUE_TYPE_INT]: 'Int',
  [indexedValueType.INDEXED_VALUE_TYPE_DOUBLE]: 'Double',
  [indexedValueType.INDEXED_VALUE_TYPE_BOOL]: 'Bool',
  [indexedValueType.INDEXED_VALUE_TYPE_DATETIME]: 'Datetime',
  [indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST]: 'KeywordList',
};

export const searchAttributeTypeLimits: Record<number, number> = {
  [indexedValueType.INDEXED_VALUE_TYPE_TEXT]: 3,
  [indexedValueType.INDEXED_VALUE_TYPE_KEYWORD]: 10,
  [indexedValueType.INDEXED_VALUE_TYPE_INT]: 3,
  [indexedValueType.INDEXED_VALUE_TYPE_DOUBLE]: 3,
  [indexedValueType.INDEXED_VALUE_TYPE_BOOL]: 3,
  [indexedValueType.INDEXED_VALUE_TYPE_DATETIME]: 3,
  [indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST]: 3,
};

export type SearchAttributeTypeLimits = Readonly<Record<number, number>>;

export function assertSearchAttributeTypeLimits(
  existingAttributes: Readonly<Record<string, number>>,
  additions: Readonly<Record<string, number>>,
  limits: SearchAttributeTypeLimits,
): void {
  const counts = new Map<number, number>();
  for (const type of Object.values(existingAttributes)) counts.set(type, (counts.get(type) ?? 0) + 1);
  for (const type of Object.values(additions)) {
    const limit = limits[type];
    if (limit === undefined) continue;
    const used = counts.get(type) ?? 0;
    if (used + 1 > limit) throw new SearchAttributeTypeLimitExceededError(type, limit);
    counts.set(type, used + 1);
  }
}

export function isSearchAttributeType(type: number): boolean {
  return Object.hasOwn(searchAttributeTypeNames, type);
}

export function isValidCustomSearchAttributeName(name: string): boolean {
  return name.length <= 255 && /^[A-Za-z][A-Za-z0-9_]*$/.test(name);
}

export function isSupportedSearchAttributeType(type: number): boolean {
  return Number.isSafeInteger(type) && supportedIndexedValueTypes.has(type);
}

export function isValidCustomSearchAttributeDefinition(name: string, type: number): boolean {
  return isValidCustomSearchAttributeName(name) && !isSystemSearchAttribute(name) &&
    isSupportedSearchAttributeType(type);
}

export function isSystemSearchAttribute(name: string): boolean {
  return Object.hasOwn(systemSearchAttributes, name);
}
