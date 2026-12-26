/**
 * ElasticsearchVisibilityStore against a fake Elasticsearch / OpenSearch HTTP endpoint
 * (test/support/fake-search-server.ts). Every test asserts the exact requests the store sends —
 * method, path, query string, headers and body — and how it maps the canned responses.
 */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import type { VisibilityQueryExpression, WorkflowFilter, WorkflowRecord } from '../src/domain.js';
import { ElasticsearchVisibilityStore } from '../src/persistence/elasticsearch-visibility-store.js';
import { workflowVisibilityDocument, type WorkflowVisibilityDocument } from '../src/persistence/workflow-visibility.js';
import { temporal } from '../src/temporal-proto.js';
import {
  startFakeSearchServer,
  type FakeSearchHandler,
  type FakeSearchServer,
  type RecordedSearchRequest,
} from './support/fake-search-server.js';

const { IndexedValueType } = temporal.api.enums.v1;
const INDEX = 'temporal-visibility';
const SEARCH = `/${INDEX}/_search`;
const internalTypes = ['__temporal_standalone_activity__', '__temporal_nexus_http__', '__temporal_standalone_nexus_operation__'];
const excludeInternal = { bool: { must_not: [{ terms: { workflowType: internalTypes } }] } };
const defaultSort = [{ startTime: { order: 'desc' } }, { workflowId: { order: 'asc' } }, { runId: { order: 'asc' } }];

type StoreOptions = Partial<ConstructorParameters<typeof ElasticsearchVisibilityStore>[0]>;

async function harness(t: TestContext, options: StoreOptions = {}): Promise<{
  server: FakeSearchServer;
  store: ElasticsearchVisibilityStore;
}> {
  const server = await startFakeSearchServer();
  t.after(() => server.close());
  const store = new ElasticsearchVisibilityStore({ url: server.url, index: INDEX, ...options });
  return { server, store };
}

function workflow(namespaceId: string, index: number, overrides: Partial<WorkflowRecord> = {}): WorkflowRecord {
  return {
    namespaceId,
    workflowId: `wf-${String(index).padStart(5, '0')}`,
    runId: `00000000-0000-4000-8000-${String(index).padStart(12, '0')}`,
    workflowType: 'OrderWorkflow',
    taskQueue: 'orders',
    stickyTaskQueue: '',
    stickyScheduleToStartTimeoutMs: 0,
    status: 'running',
    nextEventId: 3,
    startTime: 1_700_000_000_000 - index,
    closeTime: null,
    ...overrides,
  };
}

function documentFor(record: WorkflowRecord): WorkflowVisibilityDocument {
  return workflowVisibilityDocument(record, [{
    attribute_name: 'CustomKeywordField', attribute_type: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, value_index: 0,
    value_text: 'gold', text_token: null, number_value: null, bool_value: null,
  }]);
}

function documentId(key: { namespaceId: string; workflowId: string; runId: string }): string {
  return createHash('sha256').update(`${key.namespaceId}\0${key.workflowId}\0${key.runId}`).digest('hex');
}

function searchBodies(requests: readonly RecordedSearchRequest[]): Array<Record<string, unknown>> {
  return requests.map(request => request.body as Record<string, unknown>);
}

/**
 * A search handler over a sorted dataset: honours from/size and search_after the way Elasticsearch
 * does for a total order (each hit's `sort` is unique).
 */
function pagedSearch(hits: Array<{ _source: WorkflowVisibilityDocument; sort: unknown[] }>): FakeSearchHandler {
  return request => {
    const body = request.body as { from?: number; size: number; search_after?: unknown[] };
    let start = body.from ?? 0;
    if (body.search_after) {
      const after = JSON.stringify(body.search_after);
      const position = hits.findIndex(hit => JSON.stringify(hit.sort) === after);
      assert.ok(position >= 0, `search_after ${after} names a returned hit`);
      start = position + 1;
    }
    return { body: { hits: { hits: hits.slice(start, start + body.size) } } };
  };
}

test('ElasticsearchVisibilityStore rejects a non-HTTP URL and an empty index name', () => {
  assert.throws(() => new ElasticsearchVisibilityStore({ url: 'ftp://127.0.0.1:9200', index: INDEX }),
    { message: 'TEMPORAL_VISIBILITY_URL must use http:// or https://' });
  assert.throws(() => new ElasticsearchVisibilityStore({ url: 'http://127.0.0.1:9200', index: '   ' }),
    { message: 'TEMPORAL_VISIBILITY_INDEX must not be empty' });
  assert.throws(() => new ElasticsearchVisibilityStore({ url: 'not a url', index: INDEX }), TypeError);
});

const expectedMapping = {
  properties: {
    namespaceId: { type: 'keyword' },
    workflowId: { type: 'keyword' },
    runId: { type: 'keyword' },
    workflowType: { type: 'keyword' },
    taskQueue: { type: 'keyword' },
    status: { type: 'keyword' },
    executionStatus: { type: 'keyword' },
    startTime: { type: 'long' },
    executionTime: { type: 'long' },
    closeTime: { type: 'long' },
    executionDurationNs: { type: 'long' },
    historyLength: { type: 'long' },
    stateTransitionCountForVisibility: { type: 'long' },
    historySizeBytes: { type: 'long' },
    temporalNamespaceDivision: { type: 'keyword' },
    visibilitySearchAttributes: {
      type: 'nested',
      properties: {
        name: { type: 'keyword' },
        type: { type: 'integer' },
        textValues: { type: 'keyword' },
        textTokens: { type: 'keyword' },
        numberValues: { type: 'double' },
        boolValues: { type: 'boolean' },
        sortText: { type: 'keyword' },
        sortNumber: { type: 'double' },
        sortBool: { type: 'boolean' },
      },
    },
  },
};

test('initialize creates a missing index with the Visibility mapping', async t => {
  const { server, store } = await harness(t);
  server.route('HEAD', `/${INDEX}`, { status: 404 });
  server.route('PUT', `/${INDEX}`, { body: { acknowledged: true } });
  await store.initialize();
  assert.deepEqual(server.requests.map(request => `${request.method} ${request.path}`), [
    `HEAD /${INDEX}`, `PUT /${INDEX}`,
  ]);
  assert.equal(server.requests[0]!.headers['content-type'], undefined, 'HEAD carries no body');
  assert.equal(server.requests[0]!.headers.accept, 'application/json');
  assert.equal(server.requests[1]!.headers['content-type'], 'application/json');
  assert.deepEqual(server.requests[1]!.body, { mappings: expectedMapping });
  assert.deepEqual(server.unmatched, []);
});

test('initialize updates the mapping of an existing index instead of recreating it', async t => {
  const { server, store } = await harness(t);
  server.route('HEAD', `/${INDEX}`, { status: 200 });
  server.route('PUT', `/${INDEX}/_mapping`, { body: { acknowledged: true } });
  await store.initialize();
  assert.deepEqual(server.requests.map(request => `${request.method} ${request.path}`), [
    `HEAD /${INDEX}`, `PUT /${INDEX}/_mapping`,
  ]);
  assert.deepEqual(server.requests[1]!.body, expectedMapping, 'the mapping update is not wrapped in "mappings"');
});

test('initialize validates the mapping when another host creates the index first', async t => {
  const { server, store } = await harness(t);
  server.enqueue('HEAD', `/${INDEX}`, { status: 404 });
  server.enqueue('PUT', `/${INDEX}`, {
    status: 400, body: { error: { type: 'resource_already_exists_exception', reason: 'index exists' } },
  });
  server.enqueue('PUT', `/${INDEX}/_mapping`, { body: { acknowledged: true } });
  await store.initialize();
  assert.deepEqual(server.requests.map(request => `${request.method} ${request.path}`), [
    `HEAD /${INDEX}`, `PUT /${INDEX}`, `PUT /${INDEX}/_mapping`,
  ]);
  assert.deepEqual(server.requests[2]!.body, expectedMapping);

  server.enqueue('HEAD', `/${INDEX}`, { status: 404 });
  server.enqueue('PUT', `/${INDEX}`, {
    status: 400, body: { error: { type: 'illegal_argument_exception', reason: 'invalid mapping' } },
  });
  await assert.rejects(store.initialize(), /illegal_argument_exception/);
  assert.equal(server.requests.at(-1)?.path, `/${INDEX}`, 'other errors do not trigger a mapping update');
});

test('initialize surfaces an index check failure and a rejected mapping', async t => {
  const { server, store } = await harness(t);
  server.enqueue('HEAD', `/${INDEX}`, { status: 503 });
  await assert.rejects(store.initialize(), { message: 'Visibility index check returned HTTP 503' });
  assert.deepEqual(server.requests.map(request => request.method), ['HEAD'], 'nothing is written after a failed check');

  server.enqueue('HEAD', `/${INDEX}`, { status: 200 });
  server.enqueue('PUT', `/${INDEX}/_mapping`, {
    status: 400,
    body: { error: { type: 'illegal_argument_exception', reason: 'mapper [startTime] cannot be changed from type [long] to [date]' }, status: 400 },
  });
  await assert.rejects(store.initialize(), {
    message: 'Visibility endpoint returned HTTP 400: {"type":"illegal_argument_exception",' +
      '"reason":"mapper [startTime] cannot be changed from type [long] to [date]"}',
  });
});

test('the base URL path is kept, trailing slashes trimmed and the index name percent-encoded', async t => {
  const server = await startFakeSearchServer();
  t.after(() => server.close());
  const store = new ElasticsearchVisibilityStore({ url: `${server.url}/search-proxy///`, index: 'temporal visibility/v1' });
  server.route('HEAD', '/search-proxy/temporal%20visibility%2Fv1', { status: 404 });
  server.route('PUT', '/search-proxy/temporal%20visibility%2Fv1', { body: {} });
  server.route('POST', '/search-proxy/temporal%20visibility%2Fv1/_count', { body: { count: 0 } });
  await store.initialize();
  assert.equal(await store.countWorkflowsAcrossNamespaces({ includeInternal: true }), 0);
  assert.deepEqual(server.unmatched, []);
  assert.deepEqual(server.requests.map(request => request.path), [
    '/search-proxy/temporal%20visibility%2Fv1',
    '/search-proxy/temporal%20visibility%2Fv1',
    '/search-proxy/temporal%20visibility%2Fv1/_count',
  ]);
});

test('requests carry bearer, basic or no authorization exactly as configured', async t => {
  const cases: Array<{ options: StoreOptions; expected: string | undefined }> = [
    { options: { token: 'secret-token', username: 'ignored', password: 'ignored' }, expected: 'Bearer secret-token' },
    { options: { username: 'elastic', password: 'changeme' }, expected: `Basic ${Buffer.from('elastic:changeme').toString('base64')}` },
    { options: { username: 'elastic' }, expected: `Basic ${Buffer.from('elastic:').toString('base64')}` },
    { options: {}, expected: undefined },
  ];
  for (const { options, expected } of cases) {
    const { server, store } = await harness(t, options);
    server.route('POST', `/${INDEX}/_count`, { body: { count: 1 } });
    server.route('HEAD', `/${INDEX}`, { status: 200 });
    server.route('PUT', `/${INDEX}/_mapping`, { body: {} });
    await store.countWorkflows(randomUUID(), {});
    await store.initialize();
    assert.deepEqual(server.requests.map(request => request.headers.authorization), [expected, expected, expected]);
  }
});

test('applyProjections sends one NDJSON bulk request with external_gte versions and accepts 2xx outcomes', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  const live = workflow(namespaceId, 1);
  const removed = workflow(namespaceId, 2);
  const document = documentFor(live);
  server.route('POST', `/${INDEX}/_bulk`, { body: { errors: false, items: [{ index: { status: 201 } }, { delete: { status: 200 } }] } });
  await store.applyProjections([
    { item: { ...live, revision: 3, attempts: 0, leaseUntil: 0 }, document },
    { item: { ...removed, revision: 7, attempts: 2, leaseUntil: 0 }, document: undefined },
  ]);
  const [bulk] = server.requests;
  assert.equal(server.requests.length, 1);
  assert.equal(bulk!.method, 'POST');
  assert.equal(bulk!.path, `/${INDEX}/_bulk`);
  assert.deepEqual(bulk!.query, {});
  assert.equal(bulk!.headers['content-type'], 'application/x-ndjson');
  assert.equal(bulk!.rawBody,
    `{"index":{"_id":"${documentId(live)}","version":3,"version_type":"external_gte"}}\n` +
    `${JSON.stringify(document)}\n` +
    `{"delete":{"_id":"${documentId(removed)}","version":7,"version_type":"external_gte"}}\n`);
  assert.match(documentId(live), /^[0-9a-f]{64}$/);
  assert.notEqual(documentId(live), documentId(removed));

  await store.applyProjections([]);
  assert.equal(server.requests.length, 1, 'an empty batch sends nothing');

  server.enqueue('POST', `/${INDEX}/_bulk`, { body: { items: [{ index: { status: 200 } }] } });
  await store.applyProjection({ ...live, revision: 4, attempts: 0, leaseUntil: 0 }, document);
  assert.deepEqual(server.requests[1]!.body, [
    { index: { _id: documentId(live), version: 4, version_type: 'external_gte' } },
    JSON.parse(JSON.stringify(document)),
  ]);
});

test('applyProjections treats version conflicts and deletes of missing documents as already applied', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  const live = workflow(namespaceId, 1);
  const removed = workflow(namespaceId, 2);
  server.route('POST', `/${INDEX}/_bulk`, { body: { errors: true, items: [
    { index: { status: 409, error: { type: 'version_conflict_engine_exception', reason: 'current version [9] is higher' } } },
    { delete: { status: 404 } },
  ] } });
  await store.applyProjections([
    { item: { ...live, revision: 3, attempts: 0, leaseUntil: 0 }, document: documentFor(live) },
    { item: { ...removed, revision: 5, attempts: 0, leaseUntil: 0 }, document: undefined },
  ]);
  assert.equal(server.requests.length, 1);
});

test('applyProjections surfaces the first failed bulk item, a missing index and a malformed bulk response', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  const first = workflow(namespaceId, 1);
  const second = workflow(namespaceId, 2);
  const projections = [
    { item: { ...first, revision: 1, attempts: 0, leaseUntil: 0 }, document: documentFor(first) },
    { item: { ...second, revision: 1, attempts: 0, leaseUntil: 0 }, document: documentFor(second) },
  ];
  server.enqueue('POST', `/${INDEX}/_bulk`, { body: { errors: true, items: [
    { index: { status: 201 } },
    { index: { status: 400, error: { type: 'mapper_parsing_exception', reason: 'failed to parse field [startTime]' } } },
  ] } });
  assert.deepEqual(await store.applyProjections(projections), [{
    item: projections[1]!.item,
    error: `Visibility projection for ${namespaceId}/${second.workflowId}/${second.runId} failed: ` +
      'mapper_parsing_exception: failed to parse field [startTime]',
  }]);

  server.enqueue('POST', `/${INDEX}/_bulk`, { body: { items: [{ index: { status: 404 } }, { index: { status: 201 } }] } });
  assert.deepEqual(await store.applyProjections(projections), [{
    item: projections[0]!.item,
    error: `Visibility projection for ${namespaceId}/${first.workflowId}/${first.runId} failed: 404: unknown error`,
  }], 'a 404 on an index (not a delete) is a failure');

  server.enqueue('POST', `/${INDEX}/_bulk`, { body: { items: [{ index: { status: 201 } }] } });
  await assert.rejects(store.applyProjections(projections), {
    message: 'Visibility bulk projection returned 1 results for 2 documents',
  });

  server.enqueue('POST', `/${INDEX}/_bulk`, { body: { items: [{ index: { status: 201 } }, {}] } });
  assert.deepEqual(await store.applyProjections(projections), [{
    item: projections[1]!.item,
    error: `Visibility projection for ${namespaceId}/${second.workflowId}/${second.runId} returned no result`,
  }]);

  server.enqueue('POST', `/${INDEX}/_bulk`, { status: 204 });
  await assert.rejects(store.applyProjections(projections.slice(0, 1)), {
    message: 'Visibility bulk projection returned 0 results for 1 documents',
  });

  server.enqueue('POST', `/${INDEX}/_bulk`, { status: 429, body: { error: { type: 'es_rejected_execution_exception', reason: 'queue full' } } });
  await assert.rejects(store.applyProjections(projections), {
    message: 'Visibility endpoint returned HTTP 429: {"type":"es_rejected_execution_exception","reason":"queue full"}',
  });
  assert.equal(server.requests.length, 6);
});

test('listWorkflows sends a from/size search with the default filter and sort and maps hits to records', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  const closed = documentFor(workflow(namespaceId, 1, {
    status: 'completed', nextEventId: 12, executionTime: 1_700_000_000_500, closeTime: 1_700_000_005_000,
    historySizeBytes: 2_048, stateTransitionCount: 9,
  }));
  // Numeric fields come back as strings from some clients and ingest pipelines; the store coerces them.
  const source = {
    ...closed,
    nextEventId: '12', startTime: String(closed.startTime), closeTime: '1700000005000', historySizeBytes: '2048',
    stateTransitionCount: '9',
  } as unknown as WorkflowVisibilityDocument;
  const running = documentFor(workflow(namespaceId, 2));
  server.route('POST', SEARCH, { body: { hits: { hits: [{ _source: source }, { _source: running }] } } });

  const records = await store.listWorkflows(namespaceId, {}, 2, 4);
  assert.equal(server.requests.length, 1);
  const [request] = server.requests;
  assert.deepEqual(request!.query, { allow_partial_search_results: 'false' });
  assert.equal(request!.headers['content-type'], 'application/json');
  assert.deepEqual(request!.body, {
    query: { bool: { filter: [{ term: { namespaceId } }, excludeInternal] } },
    sort: defaultSort,
    from: 4,
    size: 2,
  });
  assert.deepEqual(records, [
    {
      namespaceId, workflowId: 'wf-00001', runId: closed.runId, workflowType: 'OrderWorkflow', taskQueue: 'orders',
      stickyTaskQueue: '', stickyScheduleToStartTimeoutMs: 0, status: 'completed', nextEventId: 12,
      startTime: closed.startTime, executionTime: 1_700_000_000_500, closeTime: 1_700_000_005_000,
      historySizeBytes: 2_048, stateTransitionCount: 9,
    },
    {
      namespaceId, workflowId: 'wf-00002', runId: running.runId, workflowType: 'OrderWorkflow', taskQueue: 'orders',
      stickyTaskQueue: '', stickyScheduleToStartTimeoutMs: 0, status: 'running', nextEventId: 3,
      startTime: running.startTime, closeTime: null,
    },
  ]);
});

test('listWorkflowsAcrossNamespaces drops the namespace filter and adds a namespace tie-breaker', async t => {
  const { server, store } = await harness(t);
  server.route('POST', SEARCH, { body: { hits: { hits: [] } } });
  assert.deepEqual(await store.listWorkflowsAcrossNamespaces({ includeInternal: true }, 10, 0), []);
  assert.deepEqual(server.requests[0]!.body, {
    query: { bool: { filter: [] } },
    sort: [defaultSort[0]!, defaultSort[1]!, { namespaceId: { order: 'asc' } }, defaultSort[2]!],
    from: 0,
    size: 10,
  });
});

test('list page sizes are clamped to 1..1001 and offsets to non-negative integers', async t => {
  const { server, store } = await harness(t);
  server.route('POST', SEARCH, { body: { hits: { hits: [] } } });
  const namespaceId = randomUUID();
  await store.listWorkflows(namespaceId, {}, 0, -3);
  await store.listWorkflows(namespaceId, {}, 5_000, 0);
  await store.listWorkflows(namespaceId, {}, 2.9, 7.8);
  await store.listWorkflowsPage(namespaceId, {}, -1);
  await store.listWorkflowsPage(namespaceId, {}, 9_999);
  assert.deepEqual(searchBodies(server.requests).map(body => [body.from, body.size]), [
    [0, 1], [0, 1_001], [7, 2], [undefined, 1], [undefined, 1_001],
  ]);
});

function datasetHits(namespaceId: string, count: number): Array<{ _source: WorkflowVisibilityDocument; sort: unknown[] }> {
  return Array.from({ length: count }, (_, index) => {
    const document = workflowVisibilityDocument(workflow(namespaceId, index), []);
    return { _source: document, sort: [document.startTime, document.workflowId, document.runId] };
  });
}

test('listWorkflows beyond the 10,000-hit window walks search_after pages of 1,000 to the offset', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  const hits = datasetHits(namespaceId, 10_005);
  server.route('POST', SEARCH, pagedSearch(hits));

  const records = await store.listWorkflows(namespaceId, {}, 3, 10_000);
  assert.deepEqual(records.map(record => record.workflowId), ['wf-10000', 'wf-10001', 'wf-10002']);
  const bodies = searchBodies(server.requests);
  assert.equal(bodies.length, 11);
  const query = { bool: { filter: [{ term: { namespaceId } }, excludeInternal] } };
  for (const [page, body] of bodies.entries()) {
    assert.deepEqual(body, {
      query,
      sort: defaultSort,
      size: page < 10 ? 1_000 : 3,
      ...(page === 0 ? {} : { search_after: hits[page * 1_000 - 1]!.sort }),
    }, `deep page ${page}`);
  }
});

test('listWorkflows beyond the window returns nothing when the result set ends before the offset', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  server.route('POST', SEARCH, pagedSearch(datasetHits(namespaceId, 10_500)));
  assert.deepEqual(await store.listWorkflows(namespaceId, {}, 5, 10_600), []);
  assert.deepEqual(searchBodies(server.requests).map(body => body.size), [...Array.from({ length: 10 }, () => 1_000), 600],
    'skips the remaining 600 hits, sees only 500 and stops without requesting the target page');

  const empty = await harness(t);
  empty.server.route('POST', SEARCH, { body: { hits: { hits: [] } } });
  assert.deepEqual(await empty.store.listWorkflows(namespaceId, {}, 5, 20_000), []);
  assert.equal(empty.server.requests.length, 1, 'an empty first page ends the walk');
});

test('listWorkflowsPage pages with search_after cursors until an empty page', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  const hits = datasetHits(namespaceId, 7);
  server.route('POST', SEARCH, pagedSearch(hits));

  const seen: string[] = [];
  const pageSizes: number[] = [];
  let cursor: { sortValues: Array<string | number | boolean | null> } | undefined;
  for (;;) {
    const page = await store.listWorkflowsPage(namespaceId, {}, 3, cursor);
    assert.equal(page.cursors.length, page.records.length);
    pageSizes.push(page.records.length);
    if (page.records.length === 0) break;
    seen.push(...page.records.map(record => record.workflowId));
    for (const [index, record] of page.records.entries()) {
      assert.deepEqual(page.cursors[index], { sortValues: [record.startTime, record.workflowId, record.runId] });
    }
    cursor = page.cursors.at(-1);
  }
  assert.deepEqual(pageSizes, [3, 3, 1, 0]);
  assert.deepEqual(seen, hits.map(hit => hit._source.workflowId));
  assert.deepEqual(searchBodies(server.requests).map(body => body.search_after), [
    undefined, hits[2]!.sort, hits[5]!.sort, hits[6]!.sort,
  ]);
  for (const body of searchBodies(server.requests)) {
    assert.equal(body.from, undefined, 'cursor pages never use from');
    assert.equal(body.size, 3);
  }
});

test('listWorkflowsPage rejects a cursor of the wrong shape and a hit without a usable sort', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  await assert.rejects(store.listWorkflowsPage(namespaceId, {}, 3, { sortValues: [1, 'wf'] }), {
    name: 'TypeError', message: 'Workflow visibility cursor does not match the current sort order',
  });
  await assert.rejects(store.listWorkflowsAcrossNamespacesPage({}, 3, { sortValues: [1, 'wf', 'run'] }), {
    name: 'TypeError', message: 'Workflow visibility cursor does not match the current sort order',
  }, 'cross-namespace cursors carry the namespace tie-breaker');
  assert.equal(server.requests.length, 0, 'a bad cursor is rejected before searching');

  const document = documentFor(workflow(namespaceId, 1));
  server.enqueue('POST', SEARCH, { body: { hits: { hits: [{ _source: document }] } } });
  await assert.rejects(store.listWorkflowsPage(namespaceId, {}, 3), {
    message: 'Visibility search response did not include a valid sort cursor',
  });
  server.enqueue('POST', SEARCH, { body: { hits: { hits: [{ _source: document, sort: [1, { nested: true }, 'r'] }] } } });
  await assert.rejects(store.listWorkflowsPage(namespaceId, {}, 3), {
    message: 'Visibility search response did not include a valid sort cursor',
  });
  server.enqueue('POST', SEARCH, { body: { hits: { hits: [{ _source: document, sort: [null, 'wf', 'r'] }] } } });
  const page = await store.listWorkflowsPage(namespaceId, {}, 3);
  assert.deepEqual(page.cursors, [{ sortValues: [null, 'wf', 'r'] }], 'null sort values are valid cursor entries');
});

test('listWorkflowsAcrossNamespacesPage sends the cursor as search_after and adds the namespace sort', async t => {
  const { server, store } = await harness(t);
  server.route('POST', SEARCH, { body: { hits: { hits: [] } } });
  await store.listWorkflowsAcrossNamespacesPage({}, 4, { sortValues: [10, 'wf', 'ns', 'run'] });
  assert.deepEqual(server.requests[0]!.body, {
    query: { bool: { filter: [excludeInternal] } },
    sort: [defaultSort[0]!, defaultSort[1]!, { namespaceId: { order: 'asc' } }, defaultSort[2]!],
    size: 4,
    search_after: [10, 'wf', 'ns', 'run'],
  });
});

test('ORDER BY system and custom attributes maps to direct and nested sorts with stable tie-breakers', async t => {
  const { server, store } = await harness(t);
  server.route('POST', SEARCH, { body: { hits: { hits: [] } } });
  const namespaceId = randomUUID();
  const nestedSort = (field: string, name: string, type: number, order: 'asc' | 'desc') => ({
    [`visibilitySearchAttributes.${field}`]: {
      order,
      missing: order === 'asc' ? '_last' : '_first',
      nested: { path: 'visibilitySearchAttributes', filter: { bool: { filter: [
        { term: { 'visibilitySearchAttributes.name': name } },
        { term: { 'visibilitySearchAttributes.type': type } },
      ] } } },
    },
  });
  await store.listWorkflows(namespaceId, { orderBy: [
    { attributeName: 'CloseTime', attributeType: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME, direction: 'ASC' },
    { attributeName: 'CustomIntField', attributeType: IndexedValueType.INDEXED_VALUE_TYPE_INT, direction: 'DESC' },
    { attributeName: 'CustomBoolField', attributeType: IndexedValueType.INDEXED_VALUE_TYPE_BOOL, direction: 'ASC' },
    { attributeName: 'CustomKeywordField', attributeType: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, direction: 'DESC' },
  ] }, 10, 0);
  assert.deepEqual(searchBodies(server.requests)[0]!.sort, [
    { closeTime: { order: 'asc', missing: '_last' } },
    nestedSort('sortNumber', 'CustomIntField', IndexedValueType.INDEXED_VALUE_TYPE_INT, 'desc'),
    nestedSort('sortBool', 'CustomBoolField', IndexedValueType.INDEXED_VALUE_TYPE_BOOL, 'asc'),
    nestedSort('sortText', 'CustomKeywordField', IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, 'desc'),
    { runId: { order: 'asc' } },
    { workflowId: { order: 'asc' } },
  ]);

  await store.listWorkflowsAcrossNamespaces({ orderBy: [
    { attributeName: 'WorkflowId', attributeType: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, direction: 'DESC' },
  ] }, 10, 0);
  assert.deepEqual(searchBodies(server.requests)[1]!.sort, [
    { workflowId: { order: 'desc', missing: '_first' } },
    { runId: { order: 'asc' } },
    { namespaceId: { order: 'asc' } },
  ], 'an explicit WorkflowId order is not repeated as a tie-breaker');

  await store.listWorkflows(namespaceId, { visibilityQuerySpecified: true }, 10, 0);
  assert.deepEqual(searchBodies(server.requests)[2]!.sort, [
    { closeTime: { order: 'desc', missing: '_first' } },
    { startTime: { order: 'desc' } },
    { runId: { order: 'asc' } },
    { workflowId: { order: 'asc' } },
  ], 'a query without ORDER BY lists open workflows first, then by close time');
});

test('structured filters become exact bool filter clauses', async t => {
  const { server, store } = await harness(t);
  server.route('POST', `/${INDEX}/_count`, { body: { count: 0, _shards: { failed: 0 } } });
  const namespaceId = randomUUID();
  const filter: WorkflowFilter = {
    includeInternal: true,
    status: 'completed',
    openOnly: true,
    excludeRunning: true,
    workflowId: 'wf',
    runId: 'run',
    workflowType: 'Type',
    taskQueue: 'queue',
    startTimeAfter: 10,
    startTimeBefore: 20,
    closeTimeAfter: 30,
  };
  await store.countWorkflows(namespaceId, filter);
  await store.countWorkflows(namespaceId, { closeTimeBefore: 40, startTimeBefore: 50 });
  assert.deepEqual(searchBodies(server.requests), [
    { query: { bool: { filter: [
      { term: { namespaceId } },
      { term: { status: 'completed' } },
      { terms: { status: ['running', 'paused'] } },
      { bool: { must_not: [{ terms: { status: ['running', 'paused'] } }] } },
      { term: { workflowId: 'wf' } },
      { term: { runId: 'run' } },
      { term: { workflowType: 'Type' } },
      { term: { taskQueue: 'queue' } },
      { range: { startTime: { gte: 10, lte: 20 } } },
      { range: { closeTime: { gte: 30 } } },
    ] } } },
    { query: { bool: { filter: [
      { term: { namespaceId } },
      excludeInternal,
      { range: { startTime: { lte: 50 } } },
      { range: { closeTime: { lte: 40 } } },
    ] } } },
  ]);
});

function predicate(
  attributeName: string,
  attributeType: number,
  operator: Extract<VisibilityQueryExpression, { kind: 'predicate' }>['operator'],
  values: Array<string | number | boolean>,
): VisibilityQueryExpression {
  return { kind: 'predicate', attributeName, attributeType, operator, values };
}

function nestedAttribute(name: string, type: number, match?: Record<string, unknown>): Record<string, unknown> {
  return { nested: {
    path: 'visibilitySearchAttributes',
    query: { bool: { filter: [
      { term: { 'visibilitySearchAttributes.name': name } },
      { term: { 'visibilitySearchAttributes.type': type } },
      ...(match ? [match] : []),
    ] } },
  } };
}

async function visibilityQueryClause(t: TestContext, expression: VisibilityQueryExpression): Promise<unknown> {
  const { server, store } = await harness(t);
  server.route('POST', `/${INDEX}/_count`, { body: { count: 0 } });
  await store.countWorkflowsAcrossNamespaces({ includeInternal: true, visibilityQuery: expression });
  const body = server.requests[0]!.body as { query: { bool: { filter: unknown[] } } };
  assert.equal(body.query.bool.filter.length, 1);
  return body.query.bool.filter[0];
}

test('visibility query predicates map to direct and nested Elasticsearch queries', async t => {
  const keyword = IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
  const int = IndexedValueType.INDEXED_VALUE_TYPE_INT;
  const datetime = IndexedValueType.INDEXED_VALUE_TYPE_DATETIME;
  const bool = IndexedValueType.INDEXED_VALUE_TYPE_BOOL;
  const text = IndexedValueType.INDEXED_VALUE_TYPE_TEXT;
  const keywordList = IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST;
  const cases: Array<[VisibilityQueryExpression, unknown]> = [
    [predicate('WorkflowType', keyword, '=', ['Order']), { term: { workflowType: 'Order' } }],
    [predicate('CustomKeywordField', keyword, '=', ['gold']),
      nestedAttribute('CustomKeywordField', keyword, { term: { 'visibilitySearchAttributes.textValues': 'gold' } })],
    [predicate('CustomIntField', int, 'BETWEEN', [1, 5]),
      nestedAttribute('CustomIntField', int, { range: { 'visibilitySearchAttributes.numberValues': { gte: 1, lte: 5 } } })],
    [predicate('CustomDatetimeField', datetime, '=', [1_700_000_000_000]),
      nestedAttribute('CustomDatetimeField', datetime, { term: { 'visibilitySearchAttributes.numberValues': 1_700_000_000_000 } })],
    [predicate('CustomBoolField', bool, '=', [true]),
      nestedAttribute('CustomBoolField', bool, { term: { 'visibilitySearchAttributes.boolValues': true } })],
    [predicate('CustomTextField', text, '=', ['Quick']),
      nestedAttribute('CustomTextField', text, { term: { 'visibilitySearchAttributes.textTokens': 'quick' } })],
    [predicate('ExecutionStatus', keyword, 'IN', ['Running', 'Completed']),
      { terms: { executionStatus: ['Running', 'Completed'] } }],
    [predicate('CustomKeywordField', keyword, 'IN', []), { match_none: {} }],
    [predicate('CustomKeywordField', keyword, 'NOT IN', []), { match_all: {} }],
    [predicate('TaskQueue', keyword, 'NOT IN', ['a', 'b']),
      { bool: { filter: [{ exists: { field: 'taskQueue' } }], must_not: [{ terms: { taskQueue: ['a', 'b'] } }] } }],
    [predicate('CustomKeywordField', keyword, '!=', ['gold']),
      nestedAttribute('CustomKeywordField', keyword, { bool: { must_not: [{ term: { 'visibilitySearchAttributes.textValues': 'gold' } }] } })],
    [predicate('CustomIntField', int, 'NOT IN', [1, 5]),
      nestedAttribute('CustomIntField', int, { bool: { must_not: [{ terms: { 'visibilitySearchAttributes.numberValues': [1, 5] } }] } })],
    [predicate('WorkflowId', keyword, 'STARTS_WITH', ['order-']), { prefix: { workflowId: 'order-' } }],
    [predicate('CustomKeywordField', keyword, 'NOT STARTS_WITH', ['go']),
      nestedAttribute('CustomKeywordField', keyword, { bool: { must_not: [{ prefix: { 'visibilitySearchAttributes.textValues': 'go' } }] } })],
    [predicate('CustomTextField', text, '!=', ['Quick']), { bool: { must_not: [
      nestedAttribute('CustomTextField', text, { term: { 'visibilitySearchAttributes.textTokens': 'quick' } }),
    ] } }],
    [predicate('Tags', keywordList, 'NOT IN', ['gold']), { bool: { must_not: [
      nestedAttribute('Tags', keywordList, { terms: { 'visibilitySearchAttributes.textValues': ['gold'] } }),
    ] } }],
    [predicate('CloseTime', datetime, 'IS NULL', []), { bool: { must_not: [{ exists: { field: 'closeTime' } }] } }],
    [predicate('CloseTime', datetime, 'IS NOT NULL', []), { exists: { field: 'closeTime' } }],
    [predicate('CustomKeywordField', keyword, 'IS NULL', []),
      { bool: { must_not: [nestedAttribute('CustomKeywordField', keyword)] } }],
    [predicate('CustomKeywordField', keyword, 'IS NOT NULL', []), nestedAttribute('CustomKeywordField', keyword)],
    [{
      kind: 'or',
      left: { kind: 'and', left: predicate('WorkflowId', keyword, '=', ['a']), right: predicate('RunId', keyword, '=', ['r']) },
      right: { kind: 'not', expression: predicate('TaskQueue', keyword, '=', ['q']) },
    }, { bool: {
      should: [
        { bool: { filter: [{ term: { workflowId: 'a' } }, { term: { runId: 'r' } }] } },
        { bool: { filter: [{ exists: { field: 'taskQueue' } }], must_not: [{ term: { taskQueue: 'q' } }] } },
      ],
      minimum_should_match: 1,
    } }],
  ];
  for (const [expression, expected] of cases) {
    assert.deepEqual(await visibilityQueryClause(t, expression), expected, JSON.stringify(expression));
  }
});

test('range comparisons in a visibility query become range queries', async t => {
  const datetime = IndexedValueType.INDEXED_VALUE_TYPE_DATETIME;
  const int = IndexedValueType.INDEXED_VALUE_TYPE_INT;
  assert.deepEqual(await visibilityQueryClause(t, predicate('StartTime', datetime, '>', [1_700_000_000_000])),
    { range: { startTime: { gt: 1_700_000_000_000 } } });
  assert.deepEqual(await visibilityQueryClause(t, predicate('CustomIntField', int, '<=', [5])),
    nestedAttribute('CustomIntField', int, { range: { 'visibilitySearchAttributes.numberValues': { lte: 5 } } }));
});

test('a multi-word Text predicate matches any of its tokens like the SQL and Cassandra stores', async t => {
  const text = IndexedValueType.INDEXED_VALUE_TYPE_TEXT;
  assert.deepEqual(await visibilityQueryClause(t, predicate('CustomTextField', text, '=', ['quick brown fox'])),
    nestedAttribute('CustomTextField', text, { terms: { 'visibilitySearchAttributes.textTokens': ['quick', 'brown', 'fox'] } }));
});

test('counts use _count, fail on shard failures and default a missing count to zero', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  server.enqueue('POST', `/${INDEX}/_count`,
    { body: { count: 42, _shards: { total: 5, successful: 5, failed: 0 } } },
    { body: { count: 40, _shards: { total: 5, successful: 3, failed: 2 } } },
    { body: { _shards: { failed: 0 } } });
  assert.equal(await store.countWorkflows(namespaceId, { status: 'running' }), 42);
  await assert.rejects(store.countWorkflowsAcrossNamespaces({}), {
    message: 'Visibility count returned failures from 2 search shards',
  });
  assert.equal(await store.countWorkflows(namespaceId, {}), 0);
  assert.deepEqual(server.requests.map(request => [request.method, request.path, request.query]), [
    ['POST', `/${INDEX}/_count`, {}], ['POST', `/${INDEX}/_count`, {}], ['POST', `/${INDEX}/_count`, {}],
  ]);
  assert.deepEqual(server.requests[0]!.body, {
    query: { bool: { filter: [{ term: { namespaceId } }, excludeInternal, { term: { status: 'running' } }] } },
  });
});

test('countWorkflowsByStatus aggregates the status keyword without returning hits', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  server.route('POST', SEARCH, { body: { hits: { hits: [] }, aggregations: { statuses: { buckets: [
    { key: 'running', doc_count: 7 }, { key: 'completed', doc_count: 3 },
  ] } } } });
  assert.deepEqual(await store.countWorkflowsByStatus(namespaceId, {}), [
    { status: 'running', count: 7 }, { status: 'completed', count: 3 },
  ]);
  assert.deepEqual(await store.countWorkflowsAcrossNamespacesByStatus({ includeInternal: true }), [
    { status: 'running', count: 7 }, { status: 'completed', count: 3 },
  ]);
  assert.deepEqual(server.requests.map(request => request.query), [
    { allow_partial_search_results: 'false' }, { allow_partial_search_results: 'false' },
  ]);
  assert.deepEqual(searchBodies(server.requests), [
    {
      query: { bool: { filter: [{ term: { namespaceId } }, excludeInternal] } },
      size: 0,
      aggs: { statuses: { terms: { field: 'status', size: 16 } } },
    },
    {
      query: { bool: { filter: [] } },
      size: 0,
      aggs: { statuses: { terms: { field: 'status', size: 16 } } },
    },
  ]);

  server.enqueue('POST', SEARCH, { body: { hits: { hits: [] } } });
  assert.deepEqual(await store.countWorkflowsByStatus(namespaceId, {}), [], 'no aggregation means no groups');
});

test('countWorkflowsBySearchAttribute counts workflows per keyword value and per namespace division', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  server.enqueue('POST', SEARCH, { body: { aggregations: { search_attributes: { keyword_attribute: { values: { buckets: [
    { key: 'silver', doc_count: 9, workflows: { doc_count: 4 } },
    { key: 'gold', doc_count: 2, workflows: { doc_count: 2 } },
    { key: 'bronze', doc_count: 5 },
  ] } } } } } });
  assert.deepEqual(await store.countWorkflowsBySearchAttribute(namespaceId, {}, 'CustomKeywordField'), [
    { value: 'bronze', count: 5 }, { value: 'gold', count: 2 }, { value: 'silver', count: 4 },
  ], 'values are sorted and counted by distinct workflow (reverse_nested)');
  assert.deepEqual(server.requests[0]!.body, {
    query: { bool: { filter: [{ term: { namespaceId } }, excludeInternal] } },
    size: 0,
    aggs: { search_attributes: {
      nested: { path: 'visibilitySearchAttributes' },
      aggs: { keyword_attribute: {
        filter: { bool: { filter: [
          { term: { 'visibilitySearchAttributes.name': 'CustomKeywordField' } },
          { term: { 'visibilitySearchAttributes.type': IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD } },
        ] } },
        aggs: { values: {
          terms: { field: 'visibilitySearchAttributes.textValues', size: 10_000 },
          aggs: { workflows: { reverse_nested: {} } },
        } },
      } },
    } },
  });

  server.enqueue('POST', SEARCH, { body: { aggregations: { workflow_values: { buckets: [
    { key: '2', doc_count: 1 }, { key: '1', doc_count: 6 }, { key: '', doc_count: 3 },
  ] } } } });
  assert.deepEqual(await store.countWorkflowsBySearchAttribute(undefined, { includeInternal: true }, 'TemporalNamespaceDivision'), [
    { value: '', count: 3 }, { value: '1', count: 6 }, { value: '2', count: 1 },
  ]);
  assert.deepEqual(server.requests[1]!.body, {
    query: { bool: { filter: [] } },
    size: 0,
    aggs: { workflow_values: { terms: { field: 'temporalNamespaceDivision', size: 10_000, missing: '' } } },
  });

  server.enqueue('POST', SEARCH, { body: {} });
  assert.deepEqual(await store.countWorkflowsBySearchAttribute(namespaceId, {}, 'CustomKeywordField'), []);
});

test('HTTP errors, non-JSON error pages and invalid JSON bodies are reported with their status', async t => {
  const { server, store } = await harness(t);
  const namespaceId = randomUUID();
  server.enqueue('POST', SEARCH, {
    status: 503, body: { error: { type: 'search_phase_execution_exception', reason: 'all shards failed' }, status: 503 },
  });
  await assert.rejects(store.listWorkflows(namespaceId, {}, 1, 0), {
    message: 'Visibility endpoint returned HTTP 503: {"type":"search_phase_execution_exception","reason":"all shards failed"}',
  });
  const page = `<html>${'x'.repeat(2_000)}</html>`;
  server.enqueue('POST', SEARCH, { status: 502, rawBody: page, headers: { 'content-type': 'text/html' } });
  await assert.rejects(store.listWorkflowsPage(namespaceId, {}, 1), {
    message: `Visibility endpoint returned HTTP 502: ${page.slice(0, 1_000)}`,
  });
  server.enqueue('POST', `/${INDEX}/_count`, { status: 200, rawBody: '{"count": 4', headers: { 'content-type': 'application/json' } });
  await assert.rejects(store.countWorkflows(namespaceId, {}), {
    message: 'Visibility endpoint returned invalid JSON (HTTP 200)',
  });
  server.enqueue('POST', `/${INDEX}/_count`, { status: 500, rawBody: '' });
  await assert.rejects(store.countWorkflows(namespaceId, {}), { message: 'Visibility endpoint returned HTTP 500: ' });
});

test('a request that exceeds requestTimeoutMs is aborted with a TimeoutError', async t => {
  const { server, store } = await harness(t, { requestTimeoutMs: 100 });
  server.route('POST', `/${INDEX}/_count`, { hang: true });
  server.route('HEAD', `/${INDEX}`, { hang: true });
  const started = Date.now();
  await assert.rejects(store.countWorkflows(randomUUID(), {}), { name: 'TimeoutError' });
  await assert.rejects(store.initialize(), { name: 'TimeoutError' });
  assert.ok(Date.now() - started < 5_000, 'both requests were aborted promptly');
  assert.equal(server.requests.length, 2);
});
