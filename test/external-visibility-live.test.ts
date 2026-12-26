import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import type { VisibilityQueryExpression, WorkflowRecord } from '../src/domain.js';
import { ElasticsearchVisibilityStore } from '../src/persistence/elasticsearch-visibility-store.js';
import { workflowVisibilityDocument, type WorkflowSearchAttributeValueRow } from '../src/persistence/workflow-visibility.js';
import { temporal } from '../src/temporal-proto.js';

const url = process.env.TEMPORAL_TEST_VISIBILITY_URL;
const driver = process.env.TEMPORAL_TEST_VISIBILITY_DRIVER;
const types = temporal.api.enums.v1.IndexedValueType;

test('live external visibility handles concurrent initialization, queries and revisions', {
  skip: !url || !['elasticsearch', 'opensearch'].includes(driver ?? ''),
}, async t => {
  const index = `temporal-contract-${randomUUID()}`;
  const username = process.env.TEMPORAL_TEST_VISIBILITY_USERNAME;
  const password = process.env.TEMPORAL_TEST_VISIBILITY_PASSWORD;
  const token = process.env.TEMPORAL_TEST_VISIBILITY_TOKEN;
  const headers = new Headers();
  if (token) headers.set('authorization', `Bearer ${token}`);
  else if (username !== undefined) headers.set('authorization',
    `Basic ${Buffer.from(`${username}:${password ?? ''}`).toString('base64')}`);
  const options = { url: url!, index, ...(username === undefined ? {} : { username }),
    ...(password === undefined ? {} : { password }), ...(token ? { token } : {}) };
  const stores = Array.from({ length: 4 }, () => new ElasticsearchVisibilityStore(options));
  const store = stores[0]!;
  const endpoint = `${url!.replace(/\/+$/, '')}/${index}`;
  t.after(async () => {
    const response = await fetch(endpoint, { method: 'DELETE', headers });
    await response.arrayBuffer();
    assert.ok(response.ok || response.status === 404, `delete index returned ${response.status}`);
  });
  const refresh = async (): Promise<void> => {
    const response = await fetch(`${endpoint}/_refresh`, { method: 'POST', headers });
    await response.arrayBuffer();
    assert.equal(response.status, 200, 'refresh succeeds');
  };
  await Promise.all(stores.map(instance => instance.initialize()));

  const namespaceId = randomUUID();
  const workflow = (id: string): WorkflowRecord => ({
    namespaceId, workflowId: id, runId: randomUUID(), workflowType: 'OrderWorkflow', taskQueue: 'orders',
    stickyTaskQueue: '', stickyScheduleToStartTimeoutMs: 0, status: 'running', nextEventId: 3,
    startTime: 1_700_000_000_000, closeTime: null,
  });
  const row = (name: string, type: number, value: string | number | boolean): WorkflowSearchAttributeValueRow => ({
    attribute_name: name, attribute_type: type, value_index: 0,
    value_text: typeof value === 'string' ? value : null, text_token: null,
    number_value: typeof value === 'number' ? value : null,
    bool_value: typeof value === 'boolean' ? value : null,
  });
  const a = workflow('a');
  const b = workflow('b');
  const c = workflow('c');
  const document = (record: WorkflowRecord, rows: WorkflowSearchAttributeValueRow[]) =>
    workflowVisibilityDocument(record, rows);
  const item = (record: WorkflowRecord, revision: number) => ({ ...record, revision, attempts: 0, leaseUntil: 0 });
  const gold = [row('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, 'gold'),
    row('Priority', types.INDEXED_VALUE_TYPE_INT, 1), row('Vip', types.INDEXED_VALUE_TYPE_BOOL, true)];
  const silver = [row('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, 'silver'),
    row('Priority', types.INDEXED_VALUE_TYPE_INT, 5), row('Vip', types.INDEXED_VALUE_TYPE_BOOL, false)];
  const failures = await store.applyProjections([
    { item: item(a, 1), document: document(a, gold) },
    { item: item(b, 1), document: document(b, silver) },
    { item: item(c, 1), document: document(c, []) },
  ]);
  assert.deepEqual(failures, []);
  await refresh();
  assert.equal(await store.countWorkflows(namespaceId, {}), 3);
  const predicate = (attributeName: string, attributeType: number,
    operator: Extract<VisibilityQueryExpression, { kind: 'predicate' }>['operator'],
    values: Array<string | number | boolean>): VisibilityQueryExpression =>
    ({ kind: 'predicate', attributeName, attributeType, operator, values });
  const ids = async (visibilityQuery: VisibilityQueryExpression) =>
    (await store.listWorkflows(namespaceId, { visibilityQuery }, 10, 0)).map(record => record.workflowId).sort();
  assert.deepEqual(await ids(predicate('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, '!=', ['gold'])), ['b']);
  assert.deepEqual(await ids(predicate('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, 'NOT IN', ['gold'])), ['b']);
  assert.deepEqual(await ids(predicate('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, 'NOT STARTS_WITH', ['go'])), ['b']);
  assert.deepEqual(await ids({ kind: 'not', expression: predicate('Priority', types.INDEXED_VALUE_TYPE_INT, '>', [3]) }), ['a']);
  assert.deepEqual(await ids(predicate('Priority', types.INDEXED_VALUE_TYPE_INT, 'BETWEEN', [0, 4])), ['a']);
  assert.deepEqual(await ids(predicate('Vip', types.INDEXED_VALUE_TYPE_BOOL, '=', [true])), ['a']);
  assert.deepEqual(await store.countWorkflowsBySearchAttribute(namespaceId, {}, 'Tier'), [
    { value: 'gold', count: 1 }, { value: 'silver', count: 1 },
  ]);
  const filter = {
    visibilityQuery: predicate('Priority', types.INDEXED_VALUE_TYPE_INT, 'IS NOT NULL', []),
    orderBy: [{ attributeName: 'Priority', attributeType: types.INDEXED_VALUE_TYPE_INT, direction: 'DESC' as const }],
  };
  const first = await store.listWorkflowsPage(namespaceId, filter, 1);
  const second = await store.listWorkflowsPage(namespaceId, filter, 1, first.cursors[0]);
  assert.deepEqual([...first.records, ...second.records].map(record => record.workflowId), ['b', 'a']);

  const platinum = [row('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, 'platinum')];
  await store.applyProjection(item(a, 5), document(a, platinum));
  await store.applyProjection(item(a, 4), document(a, gold));
  await store.applyProjection(item(b, 2), undefined);
  await store.applyProjection(item(b, 1), document(b, silver));
  await refresh();
  assert.equal(await store.countWorkflows(namespaceId, {}), 2);
  assert.deepEqual(await ids(predicate('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, '=', ['platinum'])), ['a']);
  assert.deepEqual(await ids(predicate('Tier', types.INDEXED_VALUE_TYPE_KEYWORD, '=', ['gold'])), []);
});
