import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { parseVisibilityOrderBy, parseVisibilityQueryExpression, VisibilityQueryError } from '../src/visibility-query.js';

const types = temporal.api.enums.v1.IndexedValueType;
const attributes = {
  StartTime: types.INDEXED_VALUE_TYPE_DATETIME,
  WorkflowId: types.INDEXED_VALUE_TYPE_KEYWORD,
};

test('ORDER BY requires a field after every comma', () => {
  assert.equal(parseVisibilityOrderBy('WorkflowId DESC, StartTime', {}, attributes).length, 2);
  for (const clause of ['WorkflowId,', 'WorkflowId DESC,  ', 'WorkflowId,, StartTime']) {
    assert.throws(() => parseVisibilityOrderBy(clause, {}, attributes), VisibilityQueryError, clause);
  }
});

test('NOW offsets accept integer nanoseconds with any spacing around the operator', () => {
  const parse = (query: string) => parseVisibilityQueryExpression(query, {}, attributes, 10_000);
  for (const expression of ['NOW() - 1000000', 'NOW() -1000000', 'NOW()-1000000']) {
    assert.deepEqual(parse(`StartTime > ${expression}`), parse('StartTime > NOW() - 1000000'), expression);
  }
  for (const expression of ['NOW() + 1000000', 'NOW() +1000000', 'NOW()+1000000']) {
    assert.deepEqual(parse(`StartTime > ${expression}`), parse('StartTime > NOW() + 1000000'), expression);
  }
  assert.throws(() => parse('StartTime > NOW()-1.5'), VisibilityQueryError);
});
