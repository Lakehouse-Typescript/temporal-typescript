import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTemporalActivityChasmLibrary, TemporalActivityChasmCoordinator } from '../src/chasm/activity.js';
import { ChasmEngine } from '../src/chasm/engine.js';
import { ChasmRegistry } from '../src/chasm/registry.js';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from './support/in-process-service.js';
import { jsonPayload, registerNamespace } from './support/workflow-driver.js';

test('standalone activity visibility filters and sorts CHASM execution times', async t => {
  let store!: ConstructorParameters<typeof ChasmEngine>[0];
  const harness = await startInProcessService(nativeStore => { store = nativeStore; return nativeStore; });
  t.after(() => harness.close());
  const registry = new ChasmRegistry();
  registry.registerLibrary(createTemporalActivityChasmLibrary().definition);
  harness.service.setActivityChasmCoordinator(new TemporalActivityChasmCoordinator(store, new ChasmEngine(store, registry), registry));
  const namespace = 'activity-visibility';
  await registerNamespace(harness, namespace);
  const now = Date.now();
  for (const [activityId, delay] of [['late', 120], ['early', 30]] as const) {
    await harness.rpc('startActivityExecution', {
      namespace, activityId, activityType: { name: 'Example' }, taskQueue: { name: 'activities' },
      scheduleToCloseTimeout: { seconds: 300 }, startDelay: { seconds: delay }, requestId: `start-${activityId}`,
    });
  }
  const cutoff = new Date(now + 60_000).toISOString();
  const query = `ExecutionTime > '${cutoff}'`;
  const listed = await harness.rpc('listActivityExecutions', { namespace, query });
  assert.deepEqual(listed.executions.map((info: { activityId: string }) => info.activityId), ['late']);
  assert.equal(Number((await harness.rpc('countActivityExecutions', { namespace, query })).count), 1);
  const ordered = await harness.rpc('listActivityExecutions', { namespace, query: 'ORDER BY ExecutionTime ASC' });
  assert.deepEqual(ordered.executions.map((info: { activityId: string }) => info.activityId), ['early', 'late']);
  const first = await harness.rpc('listActivityExecutions', { namespace, query: 'ORDER BY ExecutionTime ASC', pageSize: 1 });
  assert.equal(first.executions[0].activityId, 'early');
  assert.ok(first.nextPageToken.length);
  const second = await harness.rpc('listActivityExecutions', {
    namespace, query: 'ORDER BY ExecutionTime ASC', pageSize: 1, nextPageToken: first.nextPageToken,
  });
  assert.equal(second.executions[0].activityId, 'late');
  assert.equal(second.nextPageToken.length, 0);
  const earlyRunId = first.executions[0].runId as string;
  const byRunId = await harness.rpc('listActivityExecutions', { namespace, query: `RunId = '${earlyRunId}'` });
  assert.deepEqual(byRunId.executions.map((info: { activityId: string }) => info.activityId), ['early']);
  assert.equal((await harness.rpc('describeActivityExecution', { namespace, activityId: 'early' })).info.executionDuration ?? undefined, undefined);

  await harness.rpc('terminateActivityExecution', { namespace, activityId: 'early', reason: 'finished' });
  assert.ok((await harness.rpc('describeActivityExecution', { namespace, activityId: 'early' })).info.executionDuration);
  for (const [query, expected] of [
    ['CloseTime IS NOT NULL', ['early']],
    ['StateTransitionCount > 1', ['early']],
    ['HistorySizeBytes > 0', ['early', 'late']],
    ['ExecutionDuration IS NULL', ['late']],
    ['ExecutionDuration >= 0', ['early']],
  ] as const) {
    const result = await harness.rpc('listActivityExecutions', { namespace, query });
    assert.deepEqual(result.executions.map((info: { activityId: string }) => info.activityId).sort(), [...expected].sort());
    assert.equal(Number((await harness.rpc('countActivityExecutions', { namespace, query })).count), expected.length);
  }
});

test('standalone activity visibility matches registered search attributes', async t => {
  let store!: ConstructorParameters<typeof ChasmEngine>[0];
  const harness = await startInProcessService(nativeStore => { store = nativeStore; return nativeStore; });
  t.after(() => harness.close());
  const registry = new ChasmRegistry();
  registry.registerLibrary(createTemporalActivityChasmLibrary().definition);
  harness.service.setActivityChasmCoordinator(new TemporalActivityChasmCoordinator(store, new ChasmEngine(store, registry), registry));
  const namespace = 'activity-custom-visibility';
  await registerNamespace(harness, namespace);
  const described = await harness.rpc('describeNamespace', { namespace });
  const types = temporal.api.enums.v1.IndexedValueType;
  assert.equal(harness.store.addCustomSearchAttributes(String(described.namespaceInfo.id), {
    CustomTags: types.INDEXED_VALUE_TYPE_KEYWORD_LIST,
    CustomText: types.INDEXED_VALUE_TYPE_TEXT,
    CustomReviewTime: types.INDEXED_VALUE_TYPE_DATETIME,
    CustomScore: types.INDEXED_VALUE_TYPE_INT,
    CustomEnabled: types.INDEXED_VALUE_TYPE_BOOL,
  }), true);
  for (const [activityId, fields] of [
    ['a', { CustomTags: ['red', 'blue'], CustomText: 'Hello bright world', CustomReviewTime: '2025-01-01T00:00:00Z', CustomScore: 3, CustomEnabled: true }],
    ['b', { CustomTags: ['green'], CustomText: 'Quiet world', CustomReviewTime: '2026-01-01T00:00:00Z', CustomScore: 10, CustomEnabled: false }],
    ['none', {}],
  ] as const) {
    await harness.rpc('startActivityExecution', {
      namespace, activityId, activityType: { name: 'Example' }, taskQueue: { name: 'activities' },
      scheduleToCloseTimeout: { seconds: 300 }, requestId: `start-${activityId}`,
      searchAttributes: { indexedFields: Object.fromEntries(Object.entries(fields).map(([key, value]) => [key, jsonPayload(value)])) },
    });
  }
  const cases: Array<[string, string[]]> = [
    ["CustomTags = 'blue'", ['a']],
    ["CustomTags != 'red'", ['b', 'none']],
    ["CustomTags IN ('red', 'green')", ['a', 'b']],
    ["CustomTags NOT IN ('blue', 'yellow')", ['b', 'none']],
    ["CustomText = 'BRIGHT'", ['a']],
    ["CustomText = 'quiet bright'", ['a', 'b']],
    ["CustomText != 'world'", ['none']],
    ["CustomReviewTime > '2025-06-01T00:00:00Z'", ['b']],
    ['CustomScore BETWEEN 1 AND 5', ['a']],
    ['CustomEnabled = true', ['a']],
    ['CustomTags IS NULL', ['none']],
  ];
  for (const [query, expected] of cases) {
    const listed = await harness.rpc('listActivityExecutions', { namespace, query });
    assert.deepEqual(listed.executions.map((info: { activityId: string }) => info.activityId).sort(), expected, query);
    assert.equal(Number((await harness.rpc('countActivityExecutions', { namespace, query })).count), expected.length, query);
  }
  const ordered = await harness.rpc('listActivityExecutions', { namespace, query: 'ORDER BY CustomReviewTime ASC' });
  assert.deepEqual(ordered.executions.map((info: { activityId: string }) => info.activityId), ['a', 'b', 'none']);
});
