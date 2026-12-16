/**
 * Workflow Rule persistence contract: creation with request-ID idempotency and a per-namespace rule
 * limit, lookups by rule and request ID, paging and counting, expirations and the due-rule scan,
 * deletion against expected data, and the per-run applications of a rule. The same assertions run
 * on SQLite, PostgreSQL, MySQL (the relational History store) and the Cassandra Workflow Rule store
 * on the Cassandra fake. Cassandra soft-deletes rules and tags them with a random generation, so
 * its records are compared without `generation`; Cassandra-only tests cover its replication and
 * backfill methods and crash it between its non-atomic writes.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { describe, test, type TestContext } from 'node:test';
import type { ActivityPauseRecord, WorkflowKey, WorkflowRuleRecord } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { CassandraWorkflowRuleStore, workflowRuleExpirationBucket } from '../src/persistence/cassandra-workflow-rules.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import {
  createContractNamespace,
  crashOnce,
  openStoreContractTarget,
  storeContractBackends,
  storeContractSuiteOptions,
  storeContractTest,
  type StoreContractTarget,
} from './support/worker-store-backends.js';

type WorkflowRuleContract = Pick<NativeAsyncEventStore,
  | 'createWorkflowRule'
  | 'getWorkflowRule'
  | 'getWorkflowRuleByRequest'
  | 'listWorkflowRules'
  | 'listDueWorkflowRules'
  | 'setWorkflowRuleExpirations'
  | 'countWorkflowRules'
  | 'deleteWorkflowRule'
  | 'hasWorkflowRuleApplication'
  | 'recordWorkflowRuleApplication'
>;

function withoutGeneration(rule: WorkflowRuleRecord): WorkflowRuleRecord {
  const { generation: _generation, ...rest } = rule;
  return rest;
}

/** Cassandra records carry a store-assigned generation that relational records do not have. */
function cassandraContract(store: CassandraWorkflowRuleStore): WorkflowRuleContract {
  const one = (rule: WorkflowRuleRecord | undefined) => rule && withoutGeneration(rule);
  return {
    createWorkflowRule: (rule, max) => store.createWorkflowRule(rule, max),
    getWorkflowRule: async (namespaceId, ruleId) => one(await store.getWorkflowRule(namespaceId, ruleId)),
    getWorkflowRuleByRequest: async (namespaceId, requestId) => one(await store.getWorkflowRuleByRequest(namespaceId, requestId)),
    listWorkflowRules: async (namespaceId, pageSize, offset) =>
      (await store.listWorkflowRules(namespaceId, pageSize, offset)).map(withoutGeneration),
    listDueWorkflowRules: async (now, limit, namespaceIds) =>
      (await store.listDueWorkflowRules(now, limit, namespaceIds)).map(withoutGeneration),
    setWorkflowRuleExpirations: (namespaceId, updates) => store.setWorkflowRuleExpirations(namespaceId, updates),
    countWorkflowRules: namespaceId => store.countWorkflowRules(namespaceId),
    deleteWorkflowRule: (namespaceId, ruleId, expected) => store.deleteWorkflowRule(namespaceId, ruleId, expected),
    hasWorkflowRuleApplication: (namespaceId, ruleId, key, eventId) =>
      store.hasWorkflowRuleApplication(namespaceId, ruleId, key, eventId),
    recordWorkflowRuleApplication: (namespaceId, ruleId, key, eventId) =>
      store.recordWorkflowRuleApplication(namespaceId, ruleId, key, eventId),
  };
}

function ruleStore(target: StoreContractTarget): WorkflowRuleContract {
  return target.history ?? cassandraContract(new CassandraWorkflowRuleStore(target.fake.connection));
}

function bytes(text: string): Uint8Array {
  return new Uint8Array(Buffer.from(text));
}

function rule(namespaceId: string, ruleId: string, overrides: Partial<WorkflowRuleRecord> = {}): WorkflowRuleRecord {
  return {
    namespaceId,
    ruleId,
    ruleData: bytes(`spec:${ruleId}`),
    createRequestId: `request-${ruleId}`,
    scanJobId: `scan-${ruleId}`,
    createdAt: 1_000,
    expirationTime: null,
    ...overrides,
  };
}

function ruleIds(rules: readonly WorkflowRuleRecord[]): string[] {
  return rules.map(item => item.ruleId);
}

/** A run that applications can point at; the relational stores require the execution to exist. */
async function startRun(target: StoreContractTarget, namespaceId: string, workflowId: string): Promise<WorkflowKey> {
  const key = { namespaceId, workflowId, runId: randomUUID() };
  if (target.history) {
    assert.equal(await target.history.startWorkflow({
      ...key,
      requestId: `start-${workflowId}`,
      workflowType: 'rule-target',
      taskQueue: 'rule-queue',
      startedAt: 1,
      events: [
        historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {}),
        historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes',
          { taskQueue: { name: 'rule-queue' } }),
      ],
      taskScheduledEventId: 2,
    }), true);
  }
  return key;
}

/** Two rule IDs whose Cassandra expiration buckets put `late` before `early` in bucket order. */
function bucketInvertedRuleIds(namespaceId: string): { early: string; late: string } {
  for (let first = 0; ; first++) {
    const early = `due-early-${first}`;
    const earlyBucket = workflowRuleExpirationBucket(namespaceId, early);
    if (earlyBucket === 0) continue;
    for (let second = 0; second < 1_000; second++) {
      const late = `due-late-${second}`;
      if (workflowRuleExpirationBucket(namespaceId, late) < earlyBucket) return { early, late };
    }
  }
}

for (const backend of storeContractBackends) {
  describe(`workflow rule store contract on ${backend}`, storeContractSuiteOptions(backend), () => {
    const test = storeContractTest(backend);
    test('a rule is created once per rule ID and per request ID and is read back by either', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = ruleStore(target);
      const namespaceId = await createContractNamespace(target);
      const otherNamespaceId = await createContractNamespace(target);
      const first = rule(namespaceId, 'rule-1', { createRequestId: 'request-1', expirationTime: 9_000 });

      assert.equal(await store.createWorkflowRule(first, 10), 'created');
      assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1', { createRequestId: 'request-other' }), 10),
        'already-exists', 'the rule ID is taken');
      assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-2', { createRequestId: 'request-1' }), 10),
        'already-exists', 'the request ID was already used');
      assert.equal(await store.getWorkflowRule(namespaceId, 'rule-2'), undefined);
      assert.deepEqual(await store.getWorkflowRule(namespaceId, 'rule-1'), first);
      assert.deepEqual(await store.getWorkflowRuleByRequest(namespaceId, 'request-1'), first);
      assert.equal(await store.getWorkflowRuleByRequest(namespaceId, 'request-unknown'), undefined);

      const anonymousA = rule(namespaceId, 'rule-3', { createRequestId: '' });
      const anonymousB = rule(namespaceId, 'rule-4', { createRequestId: '' });
      assert.equal(await store.createWorkflowRule(anonymousA, 10), 'created');
      assert.equal(await store.createWorkflowRule(anonymousB, 10), 'created', 'empty request IDs never collide');
      assert.equal(await store.getWorkflowRuleByRequest(namespaceId, ''), undefined);
      assert.equal(await store.countWorkflowRules(namespaceId), 3);

      assert.equal(await store.getWorkflowRule(otherNamespaceId, 'rule-1'), undefined);
      assert.equal(await store.getWorkflowRuleByRequest(otherNamespaceId, 'request-1'), undefined);
      assert.equal(await store.countWorkflowRules(otherNamespaceId), 0);
      const elsewhere = rule(otherNamespaceId, 'rule-1', { createRequestId: 'request-1' });
      assert.equal(await store.createWorkflowRule(elsewhere, 10), 'created', 'rule and request IDs are per namespace');
      assert.deepEqual(await store.getWorkflowRule(otherNamespaceId, 'rule-1'), elsewhere);
    });

    test('the rule limit is enforced, and only an expired rule is evicted to make room', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = ruleStore(target);
      const namespaceId = await createContractNamespace(target);
      const permanent = rule(namespaceId, 'permanent', { createdAt: 100 });
      const expiresLater = rule(namespaceId, 'expires-300', { createdAt: 110, expirationTime: 300 });
      const expiresFirst = rule(namespaceId, 'expires-200', { createdAt: 120, expirationTime: 200 });
      for (const item of [permanent, expiresLater, expiresFirst]) assert.equal(await store.createWorkflowRule(item, 3), 'created');

      assert.equal(await store.createWorkflowRule(rule(namespaceId, 'too-early', { createdAt: 150 }), 3), 'max-rules',
        'no rule has expired before the new rule\'s creation time');
      assert.equal(await store.getWorkflowRule(namespaceId, 'too-early'), undefined);
      assert.equal(await store.countWorkflowRules(namespaceId), 3);

      const fourth = rule(namespaceId, 'fourth', { createdAt: 1_000 });
      assert.equal(await store.createWorkflowRule(fourth, 3), 'created');
      assert.equal(await store.getWorkflowRule(namespaceId, 'expires-200'), undefined, 'the earliest expiry was evicted');
      assert.deepEqual(ruleIds(await store.listWorkflowRules(namespaceId, 10, 0)), ['permanent', 'expires-300', 'fourth']);

      assert.equal(await store.createWorkflowRule(rule(namespaceId, 'fifth', { createdAt: 2_000 }), 2), 'max-rules',
        'evicting one expired rule would not get under a limit of 2');
      assert.equal(await store.createWorkflowRule(rule(namespaceId, 'sixth', { createdAt: 2_000 }), 0), 'max-rules');
      assert.deepEqual(ruleIds(await store.listWorkflowRules(namespaceId, 10, 0)), ['permanent', 'expires-300', 'fourth'],
        'a refused create evicts nothing');
      await assert.rejects(store.createWorkflowRule(rule(namespaceId, 'bad-limit'), -1), RangeError);
      await assert.rejects(store.createWorkflowRule(rule(namespaceId, 'bad-limit'), 1.5), RangeError);
    });

    test('rules list by creation time then rule ID, page by offset and count', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = ruleStore(target);
      const namespaceId = await createContractNamespace(target);
      const otherNamespaceId = await createContractNamespace(target);
      for (const [ruleId, createdAt] of [['rule-e', 300], ['rule-d', 100], ['rule-c', 200], ['rule-a', 100], ['rule-b', 400]] as const) {
        assert.equal(await store.createWorkflowRule(rule(namespaceId, ruleId, { createdAt }), 100), 'created');
      }
      assert.equal(await store.createWorkflowRule(rule(otherNamespaceId, 'rule-z', { createdAt: 1 }), 100), 'created');

      const pages: string[][] = [];
      for (let offset = 0; offset < 10; offset += 2) {
        const page = await store.listWorkflowRules(namespaceId, 2, offset);
        if (page.length === 0) break;
        pages.push(ruleIds(page));
      }
      assert.deepEqual(pages, [['rule-a', 'rule-d'], ['rule-c', 'rule-e'], ['rule-b']]);
      assert.deepEqual(await store.listWorkflowRules(namespaceId, 0, 0), []);
      assert.deepEqual(await store.listWorkflowRules(namespaceId, 5, 5), []);
      assert.deepEqual(await store.listWorkflowRules(namespaceId, 1, 2), [rule(namespaceId, 'rule-c', { createdAt: 200 })]);
      assert.equal(await store.countWorkflowRules(namespaceId), 5);
      assert.deepEqual(ruleIds(await store.listWorkflowRules(otherNamespaceId, 10, 0)), ['rule-z']);
    });

    test('a rule is deleted only while its data matches, and its rule and request IDs can be reused', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = ruleStore(target);
      const namespaceId = await createContractNamespace(target);
      const first = rule(namespaceId, 'rule-1', { createRequestId: 'request-1', expirationTime: 500 });
      assert.equal(await store.createWorkflowRule(first, 10), 'created');

      assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1', bytes('spec:changed')), false);
      assert.deepEqual(await store.getWorkflowRule(namespaceId, 'rule-1'), first, 'a mismatched delete changes nothing');
      assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1', first.ruleData), true);
      assert.equal(await store.getWorkflowRule(namespaceId, 'rule-1'), undefined);
      assert.equal(await store.getWorkflowRuleByRequest(namespaceId, 'request-1'), undefined);
      assert.equal(await store.countWorkflowRules(namespaceId), 0);
      assert.deepEqual(await store.listDueWorkflowRules(1_000, 10, [namespaceId]), [], 'its expiration went with it');
      assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1'), false);
      assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-missing'), false);

      const second = rule(namespaceId, 'rule-1', { createRequestId: 'request-1', ruleData: bytes('spec:v2'), createdAt: 2_000 });
      assert.equal(await store.createWorkflowRule(second, 10), 'created');
      assert.deepEqual(await store.getWorkflowRuleByRequest(namespaceId, 'request-1'), second);
      assert.deepEqual(await store.listDueWorkflowRules(1_000, 10, [namespaceId]), [],
        'the deleted rule\'s expiration does not apply to the new rule');
      assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1'), true, 'a delete without expected data');
      assert.deepEqual(await store.listWorkflowRules(namespaceId, 10, 0), []);
    });

    test('an expiration is set once against the expected data and due rules list earliest first', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = ruleStore(target);
      const namespaceId = await createContractNamespace(target);
      const otherNamespaceId = await createContractNamespace(target);
      const ignoredNamespaceId = await createContractNamespace(target);
      const a = rule(namespaceId, 'rule-a');
      const b = rule(namespaceId, 'rule-b');
      const c = rule(namespaceId, 'rule-c', { expirationTime: 300 });
      const d = rule(otherNamespaceId, 'rule-d', { expirationTime: 250 });
      const zero = rule(namespaceId, 'rule-zero');
      const ignored = rule(ignoredNamespaceId, 'rule-ignored', { expirationTime: 10 });
      for (const item of [a, b, c, d, zero, ignored]) assert.equal(await store.createWorkflowRule(item, 10), 'created');

      assert.equal(await store.setWorkflowRuleExpirations(namespaceId, []), false);
      assert.equal(await store.setWorkflowRuleExpirations(namespaceId,
        [{ ruleId: 'rule-a', expectedRuleData: bytes('spec:stale'), expirationTime: 100 }]), false);
      assert.equal((await store.getWorkflowRule(namespaceId, 'rule-a'))?.expirationTime, null);
      assert.equal(await store.setWorkflowRuleExpirations(namespaceId, [
        { ruleId: 'rule-a', expectedRuleData: a.ruleData, expirationTime: 400 },
        { ruleId: 'rule-b', expectedRuleData: b.ruleData, expirationTime: 200 },
        { ruleId: 'rule-missing', expectedRuleData: b.ruleData, expirationTime: 1 },
        { ruleId: 'rule-zero', expectedRuleData: zero.ruleData, expirationTime: 0 },
      ]), true);
      assert.equal(await store.setWorkflowRuleExpirations(namespaceId,
        [{ ruleId: 'rule-a', expectedRuleData: a.ruleData, expirationTime: 50 }]), false, 'an expiration is never moved');
      assert.equal(await store.setWorkflowRuleExpirations(namespaceId,
        [{ ruleId: 'rule-c', expectedRuleData: c.ruleData, expirationTime: 50 }]), false);
      assert.equal(await store.setWorkflowRuleExpirations(namespaceId,
        [{ ruleId: 'rule-zero', expectedRuleData: zero.ruleData, expirationTime: 50 }]), false);
      await assert.rejects(store.setWorkflowRuleExpirations(namespaceId,
        [{ ruleId: 'rule-a', expectedRuleData: a.ruleData, expirationTime: -1 }]), RangeError);
      assert.deepEqual(await store.getWorkflowRule(namespaceId, 'rule-a'), { ...a, expirationTime: 400 });
      assert.deepEqual(await store.getWorkflowRule(namespaceId, 'rule-zero'), { ...zero, expirationTime: 0 });

      const both = [namespaceId, otherNamespaceId];
      assert.deepEqual(await store.listDueWorkflowRules(1_000, 10, both), [
        { ...b, expirationTime: 200 }, d, c, { ...a, expirationTime: 400 },
      ], 'earliest expiration first; a zero expiration never comes due; unlisted namespaces are left out');
      assert.deepEqual(ruleIds(await store.listDueWorkflowRules(250, 10, both)), ['rule-b', 'rule-d']);
      assert.deepEqual(ruleIds(await store.listDueWorkflowRules(1_000, 10, [namespaceId])), ['rule-b', 'rule-c', 'rule-a']);
      assert.deepEqual(await store.listDueWorkflowRules(199, 10, both), []);
      assert.deepEqual(await store.listDueWorkflowRules(1_000, 0, both), []);
      assert.deepEqual(await store.listDueWorkflowRules(1_000, 10, []), []);
    });

    test('due rules honour the limit by taking the earliest expirations', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = ruleStore(target);
      const namespaceId = await createContractNamespace(target);
      const { early, late } = bucketInvertedRuleIds(namespaceId);
      assert.equal(await store.createWorkflowRule(rule(namespaceId, late, { expirationTime: 200 }), 10), 'created');
      assert.equal(await store.createWorkflowRule(rule(namespaceId, early, { expirationTime: 100 }), 10), 'created');
      assert.deepEqual(ruleIds(await store.listDueWorkflowRules(1_000, 1, [namespaceId])), [early]);
    });

    test('applications are recorded once per run and scheduled event and do not outlive their rule', async t => {
      const target = await openStoreContractTarget(t, backend);
      const store = ruleStore(target);
      const namespaceId = await createContractNamespace(target);
      for (const ruleId of ['rule-1', 'rule-2']) assert.equal(await store.createWorkflowRule(rule(namespaceId, ruleId), 10), 'created');
      const run = await startRun(target, namespaceId, 'workflow-1');
      const otherRun = await startRun(target, namespaceId, 'workflow-2');

      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-1', run, 5), false);
      await store.recordWorkflowRuleApplication(namespaceId, 'rule-1', run, 5);
      await store.recordWorkflowRuleApplication(namespaceId, 'rule-1', run, 5);
      await store.recordWorkflowRuleApplication(namespaceId, 'rule-2', otherRun, 7);
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-1', run, 5), true);
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-1', run, 6), false);
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-2', run, 5), false);
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-1', otherRun, 5), false);
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-2', otherRun, 7), true);

      await assert.rejects(store.recordWorkflowRuleApplication(namespaceId, 'rule-missing', run, 5),
        'an application needs an existing rule');
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-missing', run, 5), false);

      assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1'), true);
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-1', run, 5), false);
      assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1', { createRequestId: 'again' }), 10), 'created');
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-1', run, 5), false,
        'a re-created rule does not inherit the applications of the deleted one');
      assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-2', otherRun, 7), true);
    });
  });
}

describe('Cassandra workflow rule replication, backfill and pause helpers', () => {
  async function opened(t: TestContext) {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    return { fake, store: new CassandraWorkflowRuleStore(fake.connection), namespaceId: await createContractNamespace(target) };
  }

  test('a run\'s applications are replaced as a whole and listed by rule and scheduled event', async t => {
    const { store, namespaceId } = await opened(t);
    for (const ruleId of ['rule-a', 'rule-b']) assert.equal(await store.createWorkflowRule(rule(namespaceId, ruleId), 10), 'created');
    const run = { namespaceId, workflowId: 'workflow-1', runId: randomUUID() };
    const otherRun = { namespaceId, workflowId: 'workflow-2', runId: randomUUID() };
    const before = Date.now();
    await store.recordWorkflowRuleApplication(namespaceId, 'rule-b', run, 3);
    await store.recordWorkflowRuleApplication(namespaceId, 'rule-a', otherRun, 9);
    const recorded = await store.listWorkflowRuleApplications(run);
    assert.deepEqual(recorded.map(item => [item.ruleId, item.scheduledEventId]), [['rule-b', 3]]);
    assert.ok(recorded[0]!.appliedAt >= before && recorded[0]!.appliedAt <= Date.now());

    const replacement = [
      { ruleId: 'rule-a', scheduledEventId: 2, appliedAt: 10 },
      { ruleId: 'rule-b', scheduledEventId: 1, appliedAt: 20 },
      { ruleId: 'rule-a', scheduledEventId: 1, appliedAt: 30 },
    ];
    assert.equal(await store.replaceWorkflowRuleApplications(run, replacement), true);
    const expected = [
      { ruleId: 'rule-a', scheduledEventId: 1, appliedAt: 30 },
      { ruleId: 'rule-a', scheduledEventId: 2, appliedAt: 10 },
      { ruleId: 'rule-b', scheduledEventId: 1, appliedAt: 20 },
    ];
    assert.deepEqual(await store.listWorkflowRuleApplications(run), expected, 'the earlier rule-b@3 application was dropped');
    assert.equal(await store.hasWorkflowRuleApplication(namespaceId, 'rule-b', run, 3), false);

    assert.equal(await store.replaceWorkflowRuleApplications(run, [{ ruleId: 'rule-missing', scheduledEventId: 1, appliedAt: 1 }]),
      false, 'an application of an unknown rule refuses the whole replacement');
    await assert.rejects(store.replaceWorkflowRuleApplications(run, [replacement[0]!, replacement[0]!]), TypeError);
    await assert.rejects(store.replaceWorkflowRuleApplications(run, [{ ruleId: 'rule-a', scheduledEventId: 0, appliedAt: 1 }]),
      RangeError);
    assert.deepEqual(await store.listWorkflowRuleApplications(run), expected, 'refused replacements change nothing');
    assert.deepEqual((await store.listWorkflowRuleApplications(otherRun)).map(item => [item.ruleId, item.scheduledEventId]),
      [['rule-a', 9]], 'other runs are untouched');

    assert.equal(await store.replaceWorkflowRuleApplications(run, []), true);
    assert.deepEqual(await store.listWorkflowRuleApplications(run), []);
  });

  test('an application recorded while its rule is deleted is withdrawn', async t => {
    const { fake, store, namespaceId } = await opened(t);
    assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1'), 10), 'created');
    const run = { namespaceId, workflowId: 'workflow-1', runId: randomUUID() };
    let raced = false;
    fake.beforeExecute = async query => {
      if (raced || !/^INSERT INTO ts_workflow_rule_applications_by_rule/.test(query.trim())) return;
      raced = true;
      assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1'), true);
    };
    await store.recordWorkflowRuleApplication(namespaceId, 'rule-1', run, 5);
    fake.beforeExecute = undefined;
    assert.equal(raced, true);
    assert.deepEqual(fake.dump('ts_workflow_rule_applications_by_rule'), [], 'the late application row was removed');
  });

  test('the expiration backfill pages through live rules only', async t => {
    const { fake, store, namespaceId } = await opened(t);
    for (const ruleId of ['rule-1', 'rule-2', 'rule-3', 'rule-4', 'rule-5']) {
      assert.equal(await store.createWorkflowRule(rule(namespaceId, ruleId), 10), 'created');
    }
    crashOnce(fake, /^DELETE FROM ts_workflow_rules_by_namespace/);
    await assert.rejects(store.deleteWorkflowRule(namespaceId, 'rule-3'), /simulated crash/);
    await assert.rejects(store.listWorkflowRulesForExpirationBackfill(namespaceId, 0), RangeError);

    const pages: string[][] = [];
    let pageState: Uint8Array | undefined;
    do {
      const page = await store.listWorkflowRulesForExpirationBackfill(namespaceId, 2, pageState);
      pages.push(ruleIds(page.records));
      pageState = page.pageState;
    } while (pageState && pages.length < 10);
    assert.deepEqual(pages, [['rule-1', 'rule-2'], ['rule-4'], ['rule-5']],
      'pages follow the stored rows; the tombstoned rule-3 is left out');
  });

  test('a pause matches a rule application only for the rule\'s current generation', async t => {
    const { store, namespaceId } = await opened(t);
    assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1'), 10), 'created');
    const generation = (await store.getWorkflowRule(namespaceId, 'rule-1'))!.generation!;
    assert.match(generation, /^[0-9a-f-]{36}$/);
    const pause = (applied: ActivityPauseRecord['appliedWorkflowRuleApplications'], pausedNamespaceId = namespaceId): ActivityPauseRecord => ({
      namespaceId: pausedNamespaceId, workflowId: 'workflow-1', runId: randomUUID(), scheduledEventId: 5, paused: true,
      resetAttempts: false, pausedAt: 1, identity: 'rule-engine', reason: 'rule', updatedAt: 1,
      ...(applied ? { appliedWorkflowRuleApplications: applied } : {}),
    });

    assert.equal(await store.hasWorkflowRuleApplicationInPause(namespaceId, 'rule-1', pause([{ ruleId: 'rule-1', generation }])), true);
    assert.equal(await store.hasWorkflowRuleApplicationInPause(namespaceId, 'rule-1', pause([{ ruleId: 'rule-1' }])), false);
    assert.equal(await store.hasWorkflowRuleApplicationInPause(namespaceId, 'rule-1',
      pause([{ ruleId: 'rule-2', generation }])), false);
    assert.equal(await store.hasWorkflowRuleApplicationInPause(namespaceId, 'rule-1', pause(undefined)), false);
    assert.equal(await store.hasWorkflowRuleApplicationInPause(namespaceId, 'rule-1',
      pause([{ ruleId: 'rule-1', generation }], randomUUID())), false, 'a pause from another namespace never matches');

    assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1'), true);
    assert.equal(await store.hasWorkflowRuleApplicationInPause(namespaceId, 'rule-1', pause([{ ruleId: 'rule-1', generation }])), false);
    assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1'), 10), 'created');
    assert.equal(await store.hasWorkflowRuleApplicationInPause(namespaceId, 'rule-1', pause([{ ruleId: 'rule-1', generation }])), false,
      'a re-created rule has a new generation');
  });
});

describe('Cassandra workflow rules recover from interrupted writes', () => {
  async function opened(t: TestContext) {
    const target = await openStoreContractTarget(t, 'cassandra');
    const fake = target.fake!;
    const namespaceId = await createContractNamespace(target);
    const rows = (table: string) => fake.dump(table).filter(row => String(row.namespace_id) === namespaceId);
    return { fake, store: new CassandraWorkflowRuleStore(fake.connection), namespaceId, rows };
  }

  test('a create that crashed after claiming its request ID is completed by a retry', async t => {
    const { fake, store, namespaceId, rows } = await opened(t);
    const first = rule(namespaceId, 'rule-1', { createRequestId: 'request-1', expirationTime: 500 });
    crashOnce(fake, /^INSERT INTO ts_workflow_rules_by_namespace/);
    await assert.rejects(store.createWorkflowRule(first, 10), /simulated crash/);
    assert.equal(await store.getWorkflowRule(namespaceId, 'rule-1'), undefined);
    assert.equal(await store.getWorkflowRuleByRequest(namespaceId, 'request-1'), undefined);
    assert.deepEqual(rows('ts_workflow_rule_requests_by_namespace').map(row => row.rule_id), ['rule-1'], 'the claim is orphaned');
    assert.deepEqual(await store.listDueWorkflowRules(1_000, 10, [namespaceId]), [], 'its expiration is not reported');
    assert.deepEqual(fake.dump('ts_workflow_rule_expirations_by_bucket'), [], 'and the orphaned expiration row was removed');
    assert.deepEqual(fake.dump('ts_workflow_rule_write_locks_by_namespace').map(row => row.lock_owner), [''],
      'the namespace lock was released');

    assert.equal(await store.createWorkflowRule(first, 10), 'created');
    assert.deepEqual(withoutGeneration((await store.getWorkflowRuleByRequest(namespaceId, 'request-1'))!), first);
  });

  test('a request ID orphaned by a crashed create can be claimed for another rule', async t => {
    const { fake, store, namespaceId, rows } = await opened(t);
    crashOnce(fake, /^INSERT INTO ts_workflow_rules_by_namespace/);
    await assert.rejects(store.createWorkflowRule(rule(namespaceId, 'rule-1', { createRequestId: 'request-1' }), 10),
      /simulated crash/);
    const replacement = rule(namespaceId, 'rule-2', { createRequestId: 'request-1' });
    assert.equal(await store.createWorkflowRule(replacement, 10), 'created');
    assert.deepEqual(rows('ts_workflow_rule_requests_by_namespace').map(row => row.rule_id), ['rule-2']);
    assert.deepEqual(withoutGeneration((await store.getWorkflowRuleByRequest(namespaceId, 'request-1'))!), replacement);
  });

  test('an interrupted delete hides the rule and a retried delete finishes the cleanup', async t => {
    const { fake, store, namespaceId, rows } = await opened(t);
    assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1', { createRequestId: 'request-1', expirationTime: 500 }), 10),
      'created');
    await store.recordWorkflowRuleApplication(namespaceId, 'rule-1', { namespaceId, workflowId: 'workflow-1', runId: randomUUID() }, 5);
    crashOnce(fake, /^DELETE FROM ts_workflow_rules_by_namespace/);
    await assert.rejects(store.deleteWorkflowRule(namespaceId, 'rule-1'), /simulated crash/);

    assert.equal(await store.getWorkflowRule(namespaceId, 'rule-1'), undefined);
    assert.equal(await store.getWorkflowRuleByRequest(namespaceId, 'request-1'), undefined);
    assert.deepEqual(await store.listWorkflowRules(namespaceId, 10, 0), []);
    assert.equal(await store.countWorkflowRules(namespaceId), 0);
    assert.deepEqual(rows('ts_workflow_rules_by_namespace').map(row => row.deleted), [true]);
    assert.deepEqual(rows('ts_workflow_rule_applications_by_rule'), [], 'applications were removed before the crash');

    assert.equal(await store.deleteWorkflowRule(namespaceId, 'rule-1'), true, 'the retry completes the delete');
    for (const table of ['ts_workflow_rules_by_namespace', 'ts_workflow_rule_requests_by_namespace',
      'ts_workflow_rule_expirations_by_bucket']) assert.deepEqual(rows(table), [], `${table} is empty`);
  });

  test('a rule ID can be reused after its delete was interrupted', async t => {
    const { fake, store, namespaceId } = await opened(t);
    assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1'), 10), 'created');
    crashOnce(fake, /^DELETE FROM ts_workflow_rules_by_namespace/);
    await assert.rejects(store.deleteWorkflowRule(namespaceId, 'rule-1'), /simulated crash/);
    assert.equal(await store.getWorkflowRule(namespaceId, 'rule-1'), undefined);
    assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1', { createRequestId: 'again' }), 10), 'created',
      'the store reports no rule of that ID, so creating one must succeed');
  });

  test('the due scan removes expiration rows whose rule is gone', async t => {
    const { fake, store, namespaceId } = await opened(t);
    assert.equal(await store.createWorkflowRule(rule(namespaceId, 'rule-1', { expirationTime: 100 }), 10), 'created');
    crashOnce(fake, /^DELETE FROM ts_workflow_rule_expirations_by_bucket/);
    await assert.rejects(store.deleteWorkflowRule(namespaceId, 'rule-1'), /simulated crash/);
    assert.equal(await store.getWorkflowRule(namespaceId, 'rule-1'), undefined, 'the rule itself was deleted');
    assert.equal(fake.dump('ts_workflow_rule_expirations_by_bucket').length, 1);

    assert.deepEqual(await store.listDueWorkflowRules(1_000, 10, [namespaceId]), []);
    assert.deepEqual(fake.dump('ts_workflow_rule_expirations_by_bucket'), []);
  });
});
