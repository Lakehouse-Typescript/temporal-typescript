/**
 * Every History store compiles a visibility query on custom search attributes to its own SQL. These cases pin the
 * meaning of each operator. Missing scalar attributes do not match comparisons. Text and KeywordList use
 * membership comparisons, which also match missing attributes when negated.
 */
import assert from 'node:assert/strict';
import type { WorkflowFilter } from '../src/domain.js';
import { systemSearchAttributes } from '../src/search-attributes.js';
import { temporal } from '../src/temporal-proto.js';
import { parseVisibilityQueryExpression } from '../src/visibility-query.js';
import { completedEvent, historyContract, workflowKey, workflowStart } from './support/history-contract-fixtures.js';
import { jsonPayload } from './support/workflow-driver.js';

const { IndexedValueType } = temporal.api.enums.v1;
const customTypes = {
  CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
  Priority: IndexedValueType.INDEXED_VALUE_TYPE_INT,
  Vip: IndexedValueType.INDEXED_VALUE_TYPE_BOOL,
  Tags: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
};

historyContract('custom search attribute operators, negations included, select the same workflows', async ({ store, namespace }) => {
  assert.equal(await store.addCustomSearchAttributes(namespace.id, customTypes), true);
  const start = async (workflowId: string, startedAt: number, fields: Record<string, unknown>) => {
    const indexedFields = Object.fromEntries(Object.entries(fields).map(([name, value]) => [name, jsonPayload(value)]));
    const startAttributes = Object.keys(indexedFields).length ? { searchAttributes: { indexedFields } } : {};
    assert.equal(await store.startWorkflow(workflowStart(workflowKey(namespace.id, workflowId), { startedAt, startAttributes })), true);
  };
  await start('a', 1_700_000_000_000, { CustomerId: 'c1', Priority: 1, Vip: true, Tags: ['x', 'y'] });
  await start('b', 1_700_000_001_000, { CustomerId: 'c2', Priority: 5, Vip: false, Tags: ['y'] });
  await start('none', 1_700_000_002_000, {});

  const matching = async (query: string): Promise<string[]> => {
    const filter: WorkflowFilter = {
      visibilityQuery: parseVisibilityQueryExpression(query, customTypes, systemSearchAttributes)!,
      visibilityQuerySpecified: true,
    };
    return (await store.listWorkflows(namespace.id, filter, 100, 0)).map(record => record.workflowId).sort();
  };
  const cases: Array<[string, string[]]> = [
    ["CustomerId = 'c1'", ['a']],
    ["CustomerId != 'c1'", ['b']],
    ["CustomerId IN ('c1', 'c2')", ['a', 'b']],
    ["CustomerId NOT IN ('c1')", ['b']],
    ["CustomerId STARTS_WITH 'c'", ['a', 'b']],
    ["CustomerId NOT STARTS_WITH 'c1'", ['b']],
    ['Priority = 5', ['b']],
    ['Priority != 1', ['b']],
    ['Priority > 1', ['b']],
    ['Priority <= 1', ['a']],
    ['Priority BETWEEN 0 AND 4', ['a']],
    ['Priority NOT BETWEEN 0 AND 4', ['b']],
    ['Vip = true', ['a']],
    ['Vip != true', ['b']],
    ["Tags = 'x'", ['a']],
    ["Tags != 'x'", ['b', 'none']],
    ["Tags != 'y'", ['none']],
    ["Tags IN ('x', 'z')", ['a']],
    ["Tags NOT IN ('x', 'z')", ['b', 'none']],
    ["CustomerId != 'c1' AND Priority != 1", ['b']],
    ['NOT (Priority > 3)', ['a']],
    ["NOT (Priority > 3 AND CustomerId = 'c1')", ['a', 'b']],
    ["NOT (Priority > 3 OR CustomerId = 'c1')", []],
    ['NOT (Priority IS NULL)', ['a', 'b']],
  ];
  for (const [query, expected] of cases) assert.deepEqual(await matching(query), expected, query);
});

historyContract('comparisons of integer columns select the same workflows, also for fractions and missing values', async ({ store, namespace }) => {
  const base = Date.parse('2023-11-14T22:13:20Z');
  for (const [index, workflowId] of ['a', 'b', 'c'].entries()) {
    const key = workflowKey(namespace.id, workflowId);
    await store.startWorkflow(workflowStart(key, { startedAt: base + index }));
    if (workflowId !== 'c') await store.appendHistory(key, [completedEvent(2, base + index + 500)], [], 'completed');
  }
  const list = async (filter: WorkflowFilter): Promise<string[]> => {
    const workflowIds = (await store.listWorkflows(namespace.id, filter, 100, 0)).map(record => record.workflowId).sort();
    assert.equal(await store.countWorkflows(namespace.id, filter), workflowIds.length);
    return workflowIds;
  };
  const cases: Array<[string, string[]]> = [
    ["StartTime > '2023-11-14T22:13:20.000500Z'", ['b', 'c']],
    ["StartTime <= '2023-11-14T22:13:20.001999Z'", ['a', 'b']],
    ["StartTime = '2023-11-14T22:13:20.000500Z'", []],
    ["StartTime != '2023-11-14T22:13:20.000500Z'", ['a', 'b', 'c']],
    ["StartTime IN ('2023-11-14T22:13:20.000500Z', '2023-11-14T22:13:20.001Z')", ['b']],
    ["StartTime BETWEEN '2023-11-14T22:13:20.000500Z' AND '2023-11-14T22:13:20.001500Z'", ['b']],
    ["CloseTime < '2023-11-14T22:13:20.500500Z'", ['a']],
    // The README describes that open executions do not match a negated CloseTime comparison.
    ["NOT (CloseTime > '2024-01-01T00:00:00Z')", ['a', 'b']],
    ["CloseTime != '2024-01-01T00:00:00Z'", ['a', 'b']],
    ["NOT (CloseTime > '2024-01-01T00:00:00Z') OR CloseTime IS NULL", ['a', 'b', 'c']],
    ['HistoryLength > 1.5', ['a', 'b']],
    ['HistorySizeBytes < 1e30', ['a', 'b', 'c']],
  ];
  for (const [query, expected] of cases) {
    assert.deepEqual(await list({ visibilityQuery: parseVisibilityQueryExpression(query, {}, systemSearchAttributes)! }), expected, query);
  }
  assert.deepEqual(await list({ startTimeAfter: base + 0.5, startTimeBefore: base + 1.5 }), ['b']);
  assert.deepEqual(await list({ closeTimeAfter: base + 500.5, closeTimeBefore: base + 501.5 }), ['b']);
});
