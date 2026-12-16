import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import type { google, temporal as Temporal } from '@temporalio/proto';
import type { NamespaceRecord, WorkflowRecord, WorkflowRuleRecord } from '../src/domain.js';
import { decodeMessage, encodeMessage } from '../src/history/workflow-service-helpers.js';
import { temporal } from '../src/temporal-proto.js';
import {
  compileActivityPredicate,
  workflowRuleMatchesWorkflow,
  WorkflowRuleService,
  type WorkflowRuleServiceDependencies,
  type WorkflowRuleStore,
} from '../src/history/workflow-rules/workflow-rule-service.js';
import { systemSearchAttributes } from '../src/search-attributes.js';
import { parseVisibilityQueryExpression } from '../src/visibility-query.js';
import type { RpcError } from '../src/transport/grpc.js';

const namespace = {
  id: 'namespace-id',
  name: 'default',
  state: 1,
  isGlobalNamespace: false,
  replicationConfig: { activeClusterName: 'active', clusters: ['active'] },
  customSearchAttributeAliases: {},
} as unknown as NamespaceRecord;

const seconds = (milliseconds: number) => ({ seconds: Math.floor(milliseconds / 1000), nanos: 0 });

function ruleSpec(id: string, expiresAt?: number): Temporal.api.rules.v1.IWorkflowRuleSpec {
  return {
    id,
    activityStart: { predicate: "ActivityType = 'charge' AND Attempts >= 3" },
    actions: [{ activityPause: {} }],
    // An in-process int64 is a plain number; the generated type says Long, which protobufjs encodes the same way.
    ...(expiresAt === undefined ? {} : { expirationTime: seconds(expiresAt) as unknown as google.protobuf.ITimestamp }),
  };
}

/** An in-memory rule table with the store's conditional-delete semantics. */
function fakeStore() {
  const rules = new Map<string, WorkflowRuleRecord>();
  const deletes: string[] = [];
  const store: Partial<WorkflowRuleStore> = {
    async listNamespaces() {
      return [namespace];
    },
    async createWorkflowRule(rule, maxRules) {
      if (rules.size >= maxRules) return 'max-rules';
      if (rules.has(rule.ruleId)) return 'already-exists';
      rules.set(rule.ruleId, rule);
      return 'created';
    },
    async getWorkflowRule(_namespaceId, ruleId) {
      return rules.get(ruleId);
    },
    async getWorkflowRuleByRequest(_namespaceId, requestId) {
      return [...rules.values()].find(rule => requestId && rule.createRequestId === requestId);
    },
    async deleteWorkflowRule(_namespaceId, ruleId, expectedRuleData?: Uint8Array) {
      const current = rules.get(ruleId);
      if (!current || (expectedRuleData && !Buffer.from(current.ruleData).equals(Buffer.from(expectedRuleData)))) {
        return false;
      }
      deletes.push(ruleId);
      return rules.delete(ruleId);
    },
    async listWorkflowRules(_namespaceId, limit, offset) {
      return [...rules.values()].slice(offset, offset + limit);
    },
    async listWorkflowRulesPage(namespaceId, pageSize, position, isVisible) {
      const ordered = [...rules.values()]
        .filter(rule => rule.namespaceId === namespaceId)
        .sort((left, right) => left.createdAt - right.createdAt || left.ruleId.localeCompare(right.ruleId));
      const afterCursor = position.cursor
        ? ordered.findIndex(rule => rule.createdAt > position.cursor!.createdAt ||
          (rule.createdAt === position.cursor!.createdAt && rule.ruleId > position.cursor!.ruleId))
        : 0;
      let skip = position.cursor ? 0 : position.offset;
      let nextOffset = position.offset;
      let cursor = position.cursor;
      const records: WorkflowRuleRecord[] = [];
      let hasMore = false;
      for (const record of ordered.slice(Math.max(0, afterCursor))) {
        if (skip > 0) {
          skip--;
          cursor = { createdAt: record.createdAt, ruleId: record.ruleId };
          continue;
        }
        if (isVisible(record)) {
          if (records.length === pageSize) {
            hasMore = true;
            break;
          }
          records.push(record);
        }
        cursor = { createdAt: record.createdAt, ruleId: record.ruleId };
        nextOffset++;
      }
      return {
        records,
        hasMore,
        nextOffset,
        ...(hasMore && cursor ? { nextCursor: cursor } : {}),
      };
    },
    async listDueWorkflowRules(now, _limit, namespaceIds) {
      return [...rules.values()].filter(rule => namespaceIds?.includes(rule.namespaceId) &&
        (rule.expirationTime ?? 0) > 0 && (rule.expirationTime ?? 0) <= now);
    },
  };
  return { store: store as WorkflowRuleStore, rules, deletes };
}

function ruleService(store: WorkflowRuleStore, rulesApiEnabled = true, maxRules = 10) {
  const notUsed = () => {
    throw new Error('not expected');
  };
  const deps: WorkflowRuleServiceDependencies = {
    store,
    config: {
      workflowRulesApisEnabledForNamespace: () => rulesApiEnabled,
      maxWorkflowRulesPerNamespace: () => maxRules,
    },
    clusterName: 'active',
    clusterRuntimeInfo: { persistenceStore: 'sqlite' },
    async getNamespaceAsync() {
      return namespace;
    },
    resolveExecutionAsync: notUsed,
    pendingActivitiesAsync: notUsed,
    activityOptionsForAsync: notUsed,
    activityRetryDelay: notUsed,
    activityCancelRequested: notUsed,
    activityAttemptIsRunning: notUsed,
    activityRuleStartedTime: notUsed,
  };
  return new WorkflowRuleService(deps);
}

test('activity predicates compile to matchers and malformed predicates are rejected', () => {
  const matches = compileActivityPredicate("ActivityType = 'charge' AND Attempts >= 3");
  assert.equal(matches({ activitytype: 'charge', attempts: 3 }), true);
  assert.equal(matches({ activitytype: 'charge', attempts: 2 }), false);
  assert.equal(matches({ activitytype: 'refund', attempts: 5 }), false);
  assert.throws(() => compileActivityPredicate('Bogus = 1'),
    (error: RpcError) => error.code === status.INVALID_ARGUMENT && /Unsupported activity predicate field/.test(error.message));
});

test('unstarted activities use the epoch for scalar time comparisons and have no time range', () => {
  const unstarted = { startedtime: -62_135_596_800_000_000_000n, startedtimepresent: 0 };
  const epoch = "'1970-01-01T00:00:00Z'";
  const later = "'2000-01-01T00:00:00Z'";
  assert.equal(compileActivityPredicate(`StartedTime = ${epoch}`)(unstarted), true);
  assert.equal(compileActivityPredicate(`StartedTime != ${epoch}`)(unstarted), false);
  assert.equal(compileActivityPredicate('StartedTime = -1')(unstarted), true);
  assert.equal(compileActivityPredicate(`StartedTime < ${later}`)(unstarted), true);
  assert.equal(compileActivityPredicate(`StartedTime >= ${later}`)(unstarted), false);
  assert.equal(compileActivityPredicate(`StartedTime BETWEEN ${epoch} AND ${later}`)(unstarted), false);
  assert.equal(compileActivityPredicate(`StartedTime NOT BETWEEN ${epoch} AND ${later}`)(unstarted), true);
});

test('last failure matching requires a failure message and the contains operator', () => {
  assert.equal(compileActivityPredicate("LastFailure CONTAINS 'retry'")({}), false);
  assert.equal(compileActivityPredicate("LastFailure CONTAINS 'retry'")({ lastfailure: 'retry later' }), true);
  assert.equal(compileActivityPredicate("LastFailure != 'retry'")({}), false);
  assert.throws(() => compileActivityPredicate("LastFailure = 'retry'")({ lastfailure: 'retry' }),
    /Unsupported LastFailure operator/);
});

test('activity state predicates accept readable labels and enum names', () => {
  assert.equal(compileActivityPredicate("ActivityState = 'Started'")({ activitystate: 'Started' }), true);
  assert.equal(compileActivityPredicate("ActivityState = 'PENDING_ACTIVITY_STATE_STARTED'")({ activitystate: 'Started' }), true);
});

test('workflow rule visibility matches execution fields and short-circuits unsupported fields', () => {
  const record = {
    workflowId: 'order-42', workflowType: 'order', status: 'running', startTime: Date.parse('2024-01-02T00:00:00Z'),
  } as WorkflowRecord;
  const matches = (query: string): boolean => {
    const expression = parseVisibilityQueryExpression(query, {}, systemSearchAttributes, 0, {
      allowNotBetween: true, requireRfc3339DateString: true, normalizeWorkflowStatus: false,
    });
    assert.ok(expression);
    return workflowRuleMatchesWorkflow(record, expression);
  };
  assert.equal(matches("WorkflowId STARTS_WITH 'order-' AND WorkflowType = 'order'"), true);
  assert.equal(matches("WorkflowType STARTS_WITH 'ord'"), false);
  assert.equal(matches("WorkflowType STARTS_WITH 'order-extra'"), true);
  assert.equal(matches("WorkflowType NOT STARTS_WITH 'ord'"), true);
  assert.equal(matches("WorkflowType != ''"), true);
  assert.equal(matches("ExecutionStatus = 'Running' AND StartTime < '2025-01-01T00:00:00Z'"), true);
  assert.equal(matches("ExecutionStatus = 'running'"), false);
  assert.equal(matches("StartTime BETWEEN '2024-01-01T00:00:00Z' AND '2024-01-03T00:00:00Z'"), true);
  assert.equal(matches("StartTime NOT BETWEEN '2024-01-01T00:00:00Z' AND '2024-01-03T00:00:00Z'"), false);
  assert.equal(matches("TaskQueue = 'other' OR WorkflowId = 'order-42'"), false);
  assert.equal(matches("WorkflowId = 'order-42' OR TaskQueue = 'other'"), true);
});

test('rule creation is gated, validated, idempotent per request ID and bounded per namespace', async () => {
  const { store, rules } = fakeStore();
  const service = ruleService(store, true, 1);
  const create = (id: string, requestId: string) => service.withWorkflowRulesApiEnabled(
    { namespace: 'default' }, 'CreateWorkflowRule',
    () => service.createWorkflowRule({ namespace: 'default', spec: ruleSpec(id), requestId, identity: 'operator' }),
  ) as Promise<{ rule: { spec: { id: string } } }>;

  const created = await create('pause-charges', 'request-1');
  assert.equal(created.rule.spec.id, 'pause-charges');
  assert.equal((await create('pause-charges', 'request-1')).rule.spec.id, 'pause-charges');
  assert.equal(rules.size, 1);
  await assert.rejects(create('second-rule', 'request-2'),
    (error: RpcError) => error.code === status.INVALID_ARGUMENT && error.message === 'Workflow Rule limit exceeded. Max: 1');
  await assert.rejects(service.createWorkflowRule({ namespace: 'default', spec: { ...ruleSpec('x'), actions: [] } }),
    /spec.actions must contain at least one action/);

  const disabled = ruleService(store, false);
  await assert.rejects(
    disabled.withWorkflowRulesApiEnabled({ namespace: 'default' }, 'CreateWorkflowRule', async () => assert.fail()),
    (error: RpcError) => error.code === status.UNIMPLEMENTED,
  );
});

test('expired rules read as absent and are removed by the expiration processor', async () => {
  const { store, rules, deletes } = fakeStore();
  const service = ruleService(store);
  const expiresAt = Date.now() + 60_000;
  await service.createWorkflowRule({ namespace: 'default', spec: ruleSpec('short-lived', expiresAt), requestId: 'r' });
  assert.equal(rules.get('short-lived')?.expirationTime, Math.floor(expiresAt / 1000) * 1000);

  const described = await service.describeWorkflowRule({ namespace: 'default', ruleId: 'short-lived' }) as Record<string, any>;
  assert.equal(described.rule.spec.id, 'short-lived');

  // Expire it in place; the processor deletes it and reads no longer return it.
  const stored = rules.get('short-lived')!;
  const rule = decodeMessage<Record<string, any>>(temporal.api.rules.v1.WorkflowRule, stored.ruleData);
  rule.spec.expirationTime = seconds(Date.now() - 1_000);
  rules.set('short-lived', {
    ...stored,
    ruleData: encodeMessage(temporal.api.rules.v1.WorkflowRule, rule),
    expirationTime: Date.now() - 1_000,
  });

  assert.equal(await service.processDueWorkflowRuleExpirations(), 1);
  assert.deepEqual(deletes, ['short-lived']);
  await assert.rejects(service.describeWorkflowRule({ namespace: 'default', ruleId: 'short-lived' }),
    (error: RpcError) => error.code === status.NOT_FOUND);
  assert.deepEqual((await service.listWorkflowRules({ namespace: 'default' }) as { rules: unknown[] }).rules, []);
});
