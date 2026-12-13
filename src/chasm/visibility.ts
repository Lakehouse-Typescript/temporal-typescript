import { temporal } from '../temporal-proto.js';
import { isSearchAttributeType } from '../search-attributes.js';
import { tokenizeText } from '../visibility-query.js';
import { parseDateTimeString } from '../datetime.js';

const indexedValueType = temporal.api.enums.v1.IndexedValueType;

export const chasmSystemSearchAttributes: Record<string, number> = {
  BusinessId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  RunId: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  ArchetypeId: indexedValueType.INDEXED_VALUE_TYPE_INT,
  ChasmState: indexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  StartTime: indexedValueType.INDEXED_VALUE_TYPE_DATETIME,
  CloseTime: indexedValueType.INDEXED_VALUE_TYPE_DATETIME,
  TransitionCount: indexedValueType.INDEXED_VALUE_TYPE_INT,
};

export interface ChasmIndexedVisibilityValue {
  text: string | null;
  token: string | null;
  number: number | null;
  bool: boolean | null;
}

export function normalizeChasmVisibilityValues(type: number, value: unknown): ChasmIndexedVisibilityValue[] {
  if (!isSearchAttributeType(type)) throw new Error(`CHASM search attribute type ${type} is unsupported`);
  if (value === null || value === undefined) return [];
  const isKeywordList = type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
  if (isKeywordList && !Array.isArray(value)) {
    throw new Error('CHASM KeywordList search attributes must be arrays of strings');
  }
  const values = Array.isArray(value) ? value : [value];
  const result: ChasmIndexedVisibilityValue[] = [];
  for (const item of values) {
    if (type === indexedValueType.INDEXED_VALUE_TYPE_KEYWORD || isKeywordList) {
      if (typeof item !== 'string') throw new Error('CHASM Keyword search attributes must be strings');
      result.push({ text: item, token: null, number: null, bool: null });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_TEXT) {
      if (typeof item !== 'string') throw new Error('CHASM Text search attributes must be strings');
      const tokens = tokenizeText(item);
      if (tokens.length === 0) result.push({ text: item, token: null, number: null, bool: null });
      else for (const token of tokens) result.push({ text: item, token, number: null, bool: null });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_INT || type === indexedValueType.INDEXED_VALUE_TYPE_DOUBLE) {
      if (typeof item !== 'number' || !Number.isFinite(item) ||
        (type === indexedValueType.INDEXED_VALUE_TYPE_INT && !Number.isInteger(item))) {
        throw new Error(`CHASM ${type === indexedValueType.INDEXED_VALUE_TYPE_INT ? 'Int' : 'Double'} search attributes must be finite numbers`);
      }
      result.push({ text: null, token: null, number: item, bool: null });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_BOOL) {
      if (typeof item !== 'boolean') throw new Error('CHASM Bool search attributes must be booleans');
      result.push({ text: null, token: null, number: null, bool: item });
    } else if (type === indexedValueType.INDEXED_VALUE_TYPE_DATETIME) {
      const milliseconds = typeof item === 'string' ? parseDateTimeString(item)
        : typeof item === 'number' ? item / 1_000_000 : Number.NaN;
      if (!Number.isFinite(milliseconds)) throw new Error('CHASM Datetime search attributes must be ISO strings or nanosecond numbers');
      result.push({ text: null, token: null, number: milliseconds, bool: null });
    }
  }
  return result;
}

export function validateChasmVisibilitySchema(searchAttributeTypes: Record<string, number>): void {
  for (const [name, type] of Object.entries(searchAttributeTypes)) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
      throw new Error(`CHASM search attribute name ${JSON.stringify(name)} is invalid`);
    }
    if (['__proto__', 'constructor', 'prototype'].includes(name)) {
      throw new Error(`CHASM search attribute ${name} is reserved`);
    }
    if (Object.hasOwn(chasmSystemSearchAttributes, name)) {
      throw new Error(`CHASM search attribute ${name} is reserved`);
    }
    if (!isSearchAttributeType(type)) throw new Error(`CHASM search attribute ${name} has unsupported type ${type}`);
  }
}
