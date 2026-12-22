import { temporal } from './temporal-proto.js';
import type {
  VisibilityOrder,
  VisibilityQueryExpression,
  VisibilityQueryOperator,
  VisibilityQueryValue,
} from './domain.js';
import { parseDateTimeString, parseRfc3339DateString } from './datetime.js';
import { VisibilityQueryError } from './error-definitions.js';


const indexedValueType = temporal.api.enums.v1.IndexedValueType;
const integerType = indexedValueType.INDEXED_VALUE_TYPE_INT;
const doubleType = indexedValueType.INDEXED_VALUE_TYPE_DOUBLE;
const keywordType = indexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
const textType = indexedValueType.INDEXED_VALUE_TYPE_TEXT;
const keywordListType = indexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
const boolType = indexedValueType.INDEXED_VALUE_TYPE_BOOL;
const datetimeType = indexedValueType.INDEXED_VALUE_TYPE_DATETIME;
const maxVisibilityQueryLength = 16_384;
const maxVisibilityQueryTokens = 4_096;
const maxVisibilityQueryNesting = 128;

type Token =
  | { kind: 'identifier' | 'word' | 'string' | 'number'; value: string }
  | { kind: 'punctuation' | 'operator'; value: string };

export { VisibilityQueryError } from './error-definitions.js';

/** Text and KeywordList comparisons use membership semantics, including for missing attributes. */
export function isVisibilityMembershipType(attributeType: number): boolean {
  return attributeType === textType || attributeType === keywordListType;
}

/** Push NOT down to predicates so missing scalar attributes retain SQL's unknown value. */
export function negateVisibilityQueryExpression(expression: VisibilityQueryExpression): VisibilityQueryExpression {
  if (expression.kind === 'not') return expression.expression;
  if (expression.kind === 'and' || expression.kind === 'or') {
    return {
      kind: expression.kind === 'and' ? 'or' : 'and',
      left: negateVisibilityQueryExpression(expression.left),
      right: negateVisibilityQueryExpression(expression.right),
    };
  }
  if (expression.kind !== 'predicate') throw new Error('Visibility query expression is invalid');
  if (expression.operator === 'BETWEEN') {
    return {
      kind: 'or',
      left: { ...expression, operator: '<', values: [expression.values[0]!] },
      right: { ...expression, operator: '>', values: [expression.values[1]!] },
    };
  }
  const opposite: Record<Exclude<typeof expression.operator, 'BETWEEN'>, typeof expression.operator> = {
    '=': '!=', '!=': '=', '>': '<=', '>=': '<', '<': '>=', '<=': '>',
    'IN': 'NOT IN', 'NOT IN': 'IN', 'STARTS_WITH': 'NOT STARTS_WITH',
    'NOT STARTS_WITH': 'STARTS_WITH', 'IS NULL': 'IS NOT NULL', 'IS NOT NULL': 'IS NULL',
  };
  return { ...expression, operator: opposite[expression.operator] };
}

export function validateVisibilityQueryLength(query: string): void {
  if (query.length > maxVisibilityQueryLength) {
    throw new VisibilityQueryError(`Query exceeds the maximum length of ${maxVisibilityQueryLength} characters`);
  }
}

export interface VisibilityQueryParserOptions {
  allowUnaryNot?: boolean;
  allowNotBetween?: boolean;
  allowNow?: boolean;
  datetimeNumbersAreSeconds?: boolean;
  datetimeNumbersRequireIntegerNanoseconds?: boolean;
  requireRfc3339DateString?: boolean;
  normalizeWorkflowStatus?: boolean;
}

export function parseVisibilityOrderBy(
  clause: string,
  customAttributeTypes: Record<string, number>,
  systemAttributeTypes: Record<string, number>,
): VisibilityOrder[] {
  const tokens = tokenize(clause);
  if (!tokens.length) throw new VisibilityQueryError('ORDER BY requires at least one Search Attribute');
  const sorts: VisibilityOrder[] = [];
  let cursor = 0;
  while (cursor < tokens.length) {
    const name = tokens[cursor++];
    if (name?.kind !== 'identifier') throw new VisibilityQueryError('Expected a Search Attribute name in ORDER BY');
    const { attributeName, attributeType } = resolveAttribute(name.value, customAttributeTypes, systemAttributeTypes);
    if (attributeType === textType || attributeType === keywordListType) {
      throw new VisibilityQueryError(`ORDER BY is not supported for ${attributeType === textType ? 'Text' : 'KeywordList'} Search Attributes`);
    }
    let direction: VisibilityOrder['direction'] = 'ASC';
    const next = tokens[cursor];
    if (next?.kind === 'identifier' && ['ASC', 'DESC'].includes(next.value.toUpperCase())) {
      direction = next.value.toUpperCase() as VisibilityOrder['direction'];
      cursor++;
    }
    sorts.push({ attributeName, attributeType, direction });
    if (cursor === tokens.length) break;
    const separator = tokens[cursor++];
    if (separator?.kind !== 'punctuation' || separator.value !== ',') {
      throw new VisibilityQueryError('Expected a comma between ORDER BY fields');
    }
    if (cursor === tokens.length) throw new VisibilityQueryError('Expected a Search Attribute name in ORDER BY');
  }
  return sorts;
}

export function parseVisibilityQueryExpression(
  query: string,
  customAttributeTypes: Record<string, number>,
  systemAttributeTypes: Record<string, number>,
  now = Date.now(),
  options: VisibilityQueryParserOptions = {},
): VisibilityQueryExpression | undefined {
  const tokens = tokenize(query);
  if (tokens.length === 0) return undefined;
  const requireRfc3339DateString = options.requireRfc3339DateString === true;

  let cursor = 0;
  const peek = (): Token | undefined => tokens[cursor];
  const take = (): Token => {
    const token = tokens[cursor++];
    if (!token) throw new VisibilityQueryError('Visibility query ended unexpectedly');
    return token;
  };
  const isWord = (token: Token | undefined, word: string): boolean =>
    token?.kind === 'word' && token.value.toUpperCase() === word;
  const acceptWord = (word: string): boolean => {
    if (!isWord(peek(), word)) return false;
    take();
    return true;
  };
  const acceptPunctuation = (value: string): boolean => {
    if (peek()?.kind !== 'punctuation' || peek()?.value !== value) return false;
    take();
    return true;
  };
  const expectPunctuation = (value: string): void => {
    if (!acceptPunctuation(value)) throw new VisibilityQueryError(`Expected ${value} in visibility query`);
  };

  const parseOr = (nesting = 0): VisibilityQueryExpression => {
    const expressions = [parseAnd(nesting)];
    while (acceptWord('OR')) expressions.push(parseAnd(nesting));
    return combineExpressions('or', expressions);
  };

  const parseAnd = (nesting: number): VisibilityQueryExpression => {
    const expressions = [parseUnary(nesting)];
    while (acceptWord('AND')) expressions.push(parseUnary(nesting));
    return combineExpressions('and', expressions);
  };

  const parseUnary = (nesting: number): VisibilityQueryExpression => {
    if (nesting > maxVisibilityQueryNesting) {
      throw new VisibilityQueryError(`Visibility query nesting exceeds the maximum of ${maxVisibilityQueryNesting}`);
    }
    if (acceptWord('NOT')) {
      if (options.allowUnaryNot === false) throw new VisibilityQueryError('not expression is not supported');
      return { kind: 'not', expression: parseUnary(nesting + 1) };
    }
    if (acceptPunctuation('(')) {
      const expression = parseOr(nesting + 1);
      expectPunctuation(')');
      return expression;
    }
    return parsePredicate();
  };

  const parsePredicate = (): VisibilityQueryExpression => {
    const fieldToken = take();
    if (fieldToken.kind !== 'identifier') throw new VisibilityQueryError('Expected a Search Attribute name in visibility query');
    const { attributeName, attributeType } = resolveAttribute(
      fieldToken.value,
      customAttributeTypes,
      systemAttributeTypes,
    );

    if (acceptWord('IS')) {
      const operator: VisibilityQueryOperator = acceptWord('NOT') ? 'IS NOT NULL' : 'IS NULL';
      if (!acceptWord('NULL')) throw new VisibilityQueryError('Expected NULL after IS in visibility query');
      return { kind: 'predicate', attributeName, attributeType, operator, values: [] };
    }

    const negated = acceptWord('NOT');
    if (acceptWord('IN')) {
      const values = parseList(attributeType, attributeName, now);
      const operator: VisibilityQueryOperator = negated ? 'NOT IN' : 'IN';
      validateOperator(attributeType, operator, attributeName);
      return { kind: 'predicate', attributeName, attributeType, operator, values };
    }
    if (acceptWord('STARTS_WITH')) {
      const operator: VisibilityQueryOperator = negated ? 'NOT STARTS_WITH' : 'STARTS_WITH';
      validateOperator(attributeType, operator, attributeName);
      return {
        kind: 'predicate', attributeName, attributeType, operator,
        values: [parseValue(attributeType, attributeName, now)],
      };
    }

    if (acceptWord('BETWEEN')) {
      if (negated && options.allowNotBetween === false) {
        throw new VisibilityQueryError('NOT BETWEEN is not supported in a visibility condition');
      }
      validateOperator(attributeType, 'BETWEEN', attributeName);
      const lower = parseValue(attributeType, attributeName, now);
      if (!acceptWord('AND')) throw new VisibilityQueryError('Expected AND in BETWEEN visibility condition');
      const upper = parseValue(attributeType, attributeName, now);
      const expression: VisibilityQueryExpression = {
        kind: 'predicate', attributeName, attributeType, operator: 'BETWEEN', values: [lower, upper],
      };
      return negated ? { kind: 'not', expression } : expression;
    }
    if (negated) throw new VisibilityQueryError('NOT must precede IN, STARTS_WITH, or BETWEEN in a visibility condition');

    const operatorToken = take();
    if (operatorToken.kind !== 'operator') throw new VisibilityQueryError('Expected a comparison operator in visibility query');
    if (!['=', '!=', '>', '>=', '<', '<='].includes(operatorToken.value)) {
      throw new VisibilityQueryError(`Unsupported operator ${operatorToken.value} in visibility query`);
    }
    const operator = operatorToken.value as VisibilityQueryOperator;
    const valueToken = peek();
    if ((operator === '=' || operator === '!=') && valueToken?.kind === 'word' &&
      valueToken.value.toUpperCase() === 'MISSING') {
      take();
      return {
        kind: 'predicate',
        attributeName,
        attributeType,
        operator: operator === '=' ? 'IS NULL' : 'IS NOT NULL',
        values: [],
      };
    }
    validateOperator(attributeType, operator, attributeName);
    return {
      kind: 'predicate', attributeName, attributeType, operator,
      values: [parseValue(attributeType, attributeName, now)],
    };
  };

  const parseList = (attributeType: number, attributeName: string, queryTime: number): VisibilityQueryValue[] => {
    expectPunctuation('(');
    const values: VisibilityQueryValue[] = [];
    if (acceptPunctuation(')')) throw new VisibilityQueryError('IN requires at least one value');
    do values.push(parseValue(attributeType, attributeName, queryTime));
    while (acceptPunctuation(','));
    expectPunctuation(')');
    validateTypeValueConsistency(attributeType, values, attributeName);
    return values;
  };

  const parseValue = (attributeType: number, attributeName: string, queryTime: number): VisibilityQueryValue => {
    const token = take();
    if (token.kind === 'word' && token.value.toUpperCase() === 'NOW') {
      if (options.allowNow === false) throw new VisibilityQueryError('NOW() is not supported in this query');
      if (attributeType !== datetimeType) throw new VisibilityQueryError(`NOW() can only be used with Datetime Search Attributes (${attributeName})`);
      expectPunctuation('(');
      expectPunctuation(')');
      let value = queryTime;
      const signToken = peek();
      // A sign adjacent to a number is tokenized with that number, even after NOW().
      const signedNumber = signToken?.kind === 'number' && /^[+-]/.test(signToken.value);
      if (signedNumber || signToken?.kind === 'operator' && (signToken.value === '+' || signToken.value === '-')) {
        take();
        const sign = signToken.value.startsWith('-') ? -1 : 1;
        const offset = signedNumber ? { kind: 'number' as const, value: signToken.value.slice(1) } : take();
        if (offset.kind === 'string') value += sign * parseDuration(offset.value);
        else if (offset.kind === 'number' && /^\d+$/.test(offset.value)) {
          const nanoseconds = Number(offset.value);
          if (!Number.isSafeInteger(nanoseconds)) {
            throw new VisibilityQueryError('NOW() integer offsets must be safe integer nanoseconds');
          }
          value += sign * nanoseconds / 1_000_000;
        }
        else throw new VisibilityQueryError('NOW() offsets must be quoted durations or integer nanoseconds');
      }
      return value;
    }

    if (attributeName === 'ExecutionDuration' && token.kind === 'string') {
      return parseExecutionDuration(token.value) * 1_000_000;
    }
    if (attributeType === datetimeType) {
      if (token.kind === 'number') {
        if (options.datetimeNumbersAreSeconds) {
          if (!/^[+-]?\d+$/.test(token.value)) throw new VisibilityQueryError(`Invalid Datetime value ${token.value}`);
          const seconds = Number(token.value);
          const milliseconds = seconds * 1_000;
          if (!Number.isSafeInteger(seconds) || !Number.isSafeInteger(milliseconds)) {
            throw new VisibilityQueryError(`Invalid Datetime value ${token.value}`);
          }
          return milliseconds;
        }
        if (options.datetimeNumbersRequireIntegerNanoseconds && !/^[+-]?\d+$/.test(token.value)) {
          throw new VisibilityQueryError(`Invalid Datetime value ${token.value}`);
        }
        const nanoseconds = Number(token.value);
        if (!Number.isFinite(nanoseconds)) throw new VisibilityQueryError(`Invalid Datetime value ${token.value}`);
        return nanoseconds / 1_000_000;
      }
      if (token.kind === 'string') {
        const milliseconds = requireRfc3339DateString
          ? parseRfc3339DateString(token.value)
          : parseDateTimeString(token.value);
        if (milliseconds === undefined || !Number.isFinite(milliseconds)) {
          const format = requireRfc3339DateString ? 'RFC3339 Datetime' : 'Datetime';
          throw new VisibilityQueryError(`Invalid ${format} value ${token.value}`);
        }
        return milliseconds;
      }
      throw new VisibilityQueryError(`Expected a timestamp for ${attributeName}`);
    }
    if (attributeType === integerType || attributeType === doubleType) {
      if (token.kind !== 'number') throw new VisibilityQueryError(`Expected a number for ${attributeName}`);
      const value = Number(token.value);
      if (!Number.isFinite(value)) {
        throw new VisibilityQueryError(`Invalid numeric value ${token.value} for ${attributeName}`);
      }
      return value;
    }
    if (attributeType === boolType) {
      if (token.kind !== 'word' || !['TRUE', 'FALSE'].includes(token.value.toUpperCase())) {
        throw new VisibilityQueryError(`Expected true or false for ${attributeName}`);
      }
      return token.value.toUpperCase() === 'TRUE';
    }
    if (attributeType === keywordType || attributeType === textType || attributeType === keywordListType) {
      if (token.kind !== 'string') throw new VisibilityQueryError(`Expected a quoted string for ${attributeName}`);
      if (attributeType === textType && !tokenizeText(token.value).length) {
        throw new VisibilityQueryError(`Text Search Attribute ${attributeName} cannot be queried with an empty string`);
      }
      return attributeName === 'ExecutionStatus' && options.normalizeWorkflowStatus !== false
        ? normalizeWorkflowStatus(token.value) : token.value;
    }
    throw new VisibilityQueryError(`Search Attribute ${attributeName} has an unsupported type`);
  };

  const expression = parseOr();
  if (cursor !== tokens.length) throw new VisibilityQueryError(`Unexpected token ${formatToken(peek()!)} in visibility query`);
  return expression;
}

export function tokenizeText(value: string): string[] {
  const characters = [...value];
  const normalized = characters.filter((character, index) => {
    if (!['_', '.', ':', '\'', '’'].includes(character) || index === 0 || index + 1 === characters.length) return true;
    const previous = characters[index - 1]!;
    const next = characters[index + 1]!;
    if (!/[\p{L}\p{N}]/u.test(previous) || !/[\p{L}\p{N}]/u.test(next)) return true;
    if (character === '_' || character === '\'' || character === '’') return false;
    const bothLetters = /\p{L}/u.test(previous) && /\p{L}/u.test(next);
    const bothNumbers = /\p{N}/u.test(previous) && /\p{N}/u.test(next);
    return !(bothLetters || bothNumbers);
  }).join('');
  const segmenter = new Intl.Segmenter('und', { granularity: 'word' });
  return [...segmenter.segment(normalized)]
    .filter(segment => segment.isWordLike)
    .map(segment => segment.segment.toLocaleLowerCase('und'));
}

function resolveAttribute(
  suppliedName: string,
  customAttributeTypes: Record<string, number>,
  systemAttributeTypes: Record<string, number>,
): { attributeName: string; attributeType: number } {
  const customType = Object.hasOwn(customAttributeTypes, suppliedName) ? customAttributeTypes[suppliedName] : undefined;
  if (customType !== undefined) return { attributeName: suppliedName, attributeType: customType };
  const exactType = Object.hasOwn(systemAttributeTypes, suppliedName) ? systemAttributeTypes[suppliedName] : undefined;
  if (exactType !== undefined) return { attributeName: suppliedName, attributeType: exactType };
  if (!suppliedName.startsWith('Temporal')) {
    const temporalName = `Temporal${suppliedName}`;
    const aliasType = Object.hasOwn(systemAttributeTypes, temporalName) ? systemAttributeTypes[temporalName] : undefined;
    if (aliasType !== undefined) return { attributeName: temporalName, attributeType: aliasType };
  }
  throw new VisibilityQueryError(`Unknown Search Attribute ${suppliedName}`);
}

function validateOperator(attributeType: number, operator: VisibilityQueryOperator, attributeName: string): void {
  const attribute = `Search Attribute ${attributeName}`;
  if (operator === 'IS NULL' || operator === 'IS NOT NULL') return;
  if (operator === 'STARTS_WITH' || operator === 'NOT STARTS_WITH') {
    if (attributeType !== keywordType) throw new VisibilityQueryError(`${operator} is only supported for Keyword Search Attributes (${attribute})`);
    return;
  }
  if (operator === 'IN' || operator === 'NOT IN') {
    if (attributeType === textType) throw new VisibilityQueryError(`${operator} is not supported for Text Search Attributes (${attribute})`);
    return;
  }
  if (attributeType === textType && operator !== '=' && operator !== '!=') {
    throw new VisibilityQueryError(`${operator} is not supported for Text Search Attributes (${attribute})`);
  }
  if (attributeType === keywordListType && !['=', '!=', 'IN', 'NOT IN'].includes(operator)) {
    throw new VisibilityQueryError(`${operator} is not supported for KeywordList Search Attributes (${attribute})`);
  }
  if (attributeType === boolType && !['=', '!='].includes(operator)) {
    throw new VisibilityQueryError(`${operator} is not supported for Bool Search Attributes (${attribute})`);
  }
}

function validateTypeValueConsistency(
  attributeType: number,
  values: VisibilityQueryValue[],
  attributeName: string,
): void {
  if (attributeType === integerType || attributeType === doubleType || attributeType === datetimeType) {
    if (values.some(value => typeof value !== 'number')) throw new VisibilityQueryError(`IN values must match the type of ${attributeName}`);
    return;
  }
  const expectedType = attributeType === boolType ? 'boolean' : 'string';
  if (values.some(value => typeof value !== expectedType)) throw new VisibilityQueryError(`IN values must match the type of ${attributeName}`);
}

function parseDuration(value: string): number {
  const units: Record<string, number> = {
    ns: 1e-6,
    us: 1e-3,
    'µs': 1e-3,
    ms: 1,
    s: 1_000,
    m: 60_000,
    h: 3_600_000,
    d: 86_400_000,
  };
  const pattern = /([0-9]+(?:\.[0-9]+)?)(ns|us|µs|ms|s|m|h|d)/gy;
  let milliseconds = 0;
  let cursor = 0;
  let match: RegExpExecArray | null;
  while ((match = pattern.exec(value)) !== null) {
    milliseconds += Number(match[1]) * units[match[2]!]!;
    cursor = pattern.lastIndex;
  }
  if (cursor !== value.length || cursor === 0 || !Number.isFinite(milliseconds)) {
    throw new VisibilityQueryError(`Invalid duration ${value}`);
  }
  return milliseconds;
}

function parseExecutionDuration(value: string): number {
  if (/^\d+(?:\.\d+)?(?::\d{1,2}(?:\.\d+)?)?(?::\d{1,2}(?:\.\d+)?)?$/.test(value) && value.includes(':')) {
    const parts = value.split(':').map(Number);
    if (parts.length !== 3 || parts[1]! >= 60 || parts[2]! >= 60 || parts.some(part => !Number.isFinite(part))) {
      throw new VisibilityQueryError(`Invalid execution duration ${value}`);
    }
    return ((parts[0]! * 60 + parts[1]!) * 60 + parts[2]!) * 1_000;
  }
  return parseDuration(value);
}

function normalizeWorkflowStatus(value: string): string {
  const normalized = value.toLowerCase().replaceAll('_', '-');
  const statuses: Record<string, string> = {
    running: 'Running',
    completed: 'Completed',
    failed: 'Failed',
    canceled: 'Canceled',
    cancelled: 'Canceled',
    terminated: 'Terminated',
    'continued-as-new': 'ContinuedAsNew',
    continuedasnew: 'ContinuedAsNew',
    'timed-out': 'TimedOut',
    timedout: 'TimedOut',
    paused: 'Paused',
  };
  return statuses[normalized] ?? value;
}

function tokenize(query: string): Token[] {
  validateVisibilityQueryLength(query);
  const tokens: Token[] = [];
  const pushToken = (token: Token): void => {
    if (tokens.length >= maxVisibilityQueryTokens) {
      throw new VisibilityQueryError(`Query exceeds the maximum of ${maxVisibilityQueryTokens} tokens`);
    }
    tokens.push(token);
  };
  let cursor = 0;
  while (cursor < query.length) {
    const character = query[cursor]!;
    if (/\s/.test(character)) {
      cursor++;
      continue;
    }
    if (character === '`') {
      let value = '';
      cursor++;
      let closed = false;
      while (cursor < query.length) {
        if (query[cursor] === '`') {
          if (query[cursor + 1] === '`') {
            value += '`';
            cursor += 2;
          } else {
            cursor++;
            closed = true;
            break;
          }
        } else value += query[cursor++]!;
      }
      if (!closed || !value) throw new VisibilityQueryError('Invalid backtick-quoted Search Attribute name');
      pushToken({ kind: 'identifier', value });
      continue;
    }
    if (character === '\'' || character === '"') {
      const quote = character;
      let value = '';
      cursor++;
      let closed = false;
      while (cursor < query.length) {
        const next = query[cursor]!;
        if (next === '\\' && cursor + 1 < query.length) {
          const escaped = query[cursor + 1]!;
          value += escaped === 'n' ? '\n' : escaped === 'r' ? '\r' : escaped === 't' ? '\t' : escaped;
          cursor += 2;
        } else if (next === quote) {
          if (query[cursor + 1] === quote) {
            value += quote;
            cursor += 2;
          } else {
            cursor++;
            closed = true;
            break;
          }
        } else value += query[cursor++]!;
      }
      if (!closed) throw new VisibilityQueryError('Unterminated string in visibility query');
      pushToken({ kind: 'string', value });
      continue;
    }
    const number = query.slice(cursor).match(/^[+-]?(?:(?:\d+\.?\d*)|(?:\.\d+))(?:[eE][+-]?\d+)?/);
    if (number) {
      pushToken({ kind: 'number', value: number[0] });
      cursor += number[0].length;
      continue;
    }
    if (/[A-Za-z_]/.test(character)) {
      const word = query.slice(cursor).match(/^[A-Za-z_][A-Za-z0-9_]*/)! [0];
      const upper = word.toUpperCase();
      pushToken({ kind: ['AND', 'OR', 'NOT', 'IN', 'BETWEEN', 'STARTS_WITH', 'IS', 'NULL', 'NOW', 'TRUE', 'FALSE', 'MISSING'].includes(upper)
        ? 'word' : 'identifier', value: word });
      cursor += word.length;
      continue;
    }
    if (character === '(' || character === ')' || character === ',') {
      pushToken({ kind: 'punctuation', value: character });
      cursor++;
      continue;
    }
    const operator = query.slice(cursor).match(/^(?:>=|<=|!=|<>|=|>|<|\+|-)/);
    if (operator) {
      pushToken({ kind: 'operator', value: operator[0] === '<>' ? '!=' : operator[0] });
      cursor += operator[0].length;
      continue;
    }
    throw new VisibilityQueryError(`Unexpected character ${character} in visibility query`);
  }
  return tokens;
}

function combineExpressions(
  kind: 'and' | 'or',
  expressions: VisibilityQueryExpression[],
): VisibilityQueryExpression {
  let level = expressions;
  while (level.length > 1) {
    const nextLevel: VisibilityQueryExpression[] = [];
    for (let index = 0; index < level.length; index += 2) {
      const left = level[index]!;
      const right = level[index + 1];
      nextLevel.push(right ? { kind, left, right } : left);
    }
    level = nextLevel;
  }
  return level[0]!;
}

function formatToken(token: Token): string {
  return token.kind === 'string' ? `"${token.value}"` : token.value;
}
