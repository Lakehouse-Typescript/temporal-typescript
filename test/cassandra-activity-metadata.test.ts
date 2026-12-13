/**
 * Cassandra Activity sidecar rows (`CassandraActivityMetadataStore`) over the in-memory Cassandra
 * fake: every getter against its statement builders (executed one by one and as one shard-fenced
 * batch), pause merging, heartbeats, task tokens, request idempotency, replication sidecar listing
 * and deletion next to the Workflow Query rows that share two of the row type values.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { HistoryShardOwnershipLostError, type ActivityPauseRecord, type WorkflowKey } from '../src/domain.js';
import { workflowHistoryShardId } from '../src/history/history-shards.js';
import { CassandraActivityMetadataStore } from '../src/persistence/cassandra-activity-metadata.js';
import { commitCassandraHistoryShardBatch } from '../src/persistence/cassandra-history-shards.js';
import { CassandraPrimaryHistoryRuntime } from '../src/persistence/cassandra-primary-history-runtime.js';
import { CassandraRowType } from '../src/persistence/cassandra-row-types.js';
import { CassandraWorkflowQueryStore } from '../src/persistence/cassandra-workflow-queries.js';
import type { CassandraStatement } from '../src/persistence/cassandra.js';
import type { ActivityHeartbeatRecord } from '../src/persistence/store.js';
import { createFakeCassandra, type FakeCassandraConnection } from './support/cassandra-fake.js';

const BASE = 1_700_000_000_000;
const REQUEST_PREFIX = '__ts_activity_request_v1__:';

interface Harness {
  fake: FakeCassandraConnection;
  store: CassandraActivityMetadataStore;
  shardCount: number;
  rangeId(key: WorkflowKey): Promise<bigint>;
  /** Commits the statements as one batch fenced by the key's shard range ID. */
  commit(key: WorkflowKey, statements: CassandraStatement[]): Promise<boolean>;
  /** Executes each statement on its own, as a non-batched caller would. */
  executeEach(statements: CassandraStatement[]): Promise<boolean[]>;
}

async function harness(context: TestContext, shardCount = 4): Promise<Harness> {
  const fake = await createFakeCassandra();
  // The fake answers in microtasks, so a long loop of store calls never yields to the coordinator's
  // lease-renewal timer; a long lease keeps shard ownership independent of how slowly the test runs.
  const runtime = new CassandraPrimaryHistoryRuntime(fake.connection, {
    coordinator: {
      historyShardCount: shardCount, serviceAddress: '127.0.0.1:1', ownerId: 'activity-test-owner', leaseMs: 600_000,
    },
  });
  await runtime.shardCoordinator.start();
  context.after(() => runtime.close());
  const rangeId = async (key: WorkflowKey): Promise<bigint> => {
    const value = await runtime.shardCoordinator.ownedShardRangeId(workflowHistoryShardId(key.namespaceId, key.workflowId, shardCount));
    assert.ok(value !== undefined, 'the test owns every shard');
    return value;
  };
  return {
    fake,
    store: new CassandraActivityMetadataStore(fake.connection, () => shardCount),
    shardCount,
    rangeId,
    commit: async (key, statements) => commitCassandraHistoryShardBatch(fake.connection,
      workflowHistoryShardId(key.namespaceId, key.workflowId, shardCount), await rangeId(key), statements),
    executeEach: async statements => {
      const applied: boolean[] = [];
      for (const statement of statements) {
        const conditional = /\bIF\b/.test(statement.query);
        const result = await fake.connection.execute(statement.query, statement.parameters,
          conditional ? fake.conditionalOptions() : {});
        applied.push(conditional ? result.wasApplied() : true);
      }
      return applied;
    },
  };
}

function workflowKey(namespaceId = randomUUID(), workflowId = 'wf-activity'): WorkflowKey {
  return { namespaceId, workflowId, runId: randomUUID() };
}

function bytes(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

function plain(value: unknown): unknown {
  if (value instanceof Uint8Array) return `bytes:${Buffer.from(value).toString('hex')}`;
  if (value instanceof Map) return [...value.entries()].map(plain);
  if (Array.isArray(value)) return value.map(plain);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined).map(([name, item]) => [name, plain(item)]));
  }
  return value;
}

function pause(key: WorkflowKey, scheduledEventId: number, overrides: Partial<ActivityPauseRecord> = {}): ActivityPauseRecord {
  return {
    ...key,
    scheduledEventId,
    paused: true,
    resetAttempts: false,
    pausedAt: BASE,
    identity: 'operator',
    reason: 'maintenance',
    updatedAt: BASE,
    ...overrides,
  };
}

function heartbeat(text: string, count: number, updatedAt = BASE): ActivityHeartbeatRecord {
  return { details: bytes(text), updatedAt, count };
}

/** Activity rows (any of the six Activity row types) that belong to `key`, by row type name. */
function activityRows(fake: FakeCassandraConnection, key: WorkflowKey): string[] {
  const types = new Map<number, string>([
    [CassandraRowType.activityExecutionOptions, 'options'],
    [CassandraRowType.scheduledActivityOptions, 'scheduled-options'],
    [CassandraRowType.activityPause, 'pause'],
    [CassandraRowType.activityRequest, 'request'],
    [CassandraRowType.activityHeartbeat, 'heartbeat'],
    [CassandraRowType.activityTaskToken, 'token'],
  ]);
  return fake.dump('executions').flatMap(row => {
    const name = types.get(Number(row.type));
    if (!name || String(row.namespace_id) !== key.namespaceId || row.task_encoding === 'json') return [];
    const workflowId = String(row.workflow_id);
    if (workflowId.startsWith(REQUEST_PREFIX)) {
      const identity = JSON.parse(Buffer.from(workflowId.slice(REQUEST_PREFIX.length), 'base64url').toString('utf8')) as string[];
      return identity[0] === key.workflowId && identity[1] === key.runId ? [`${name}:${identity[2]}/${identity[3]}`] : [];
    }
    return workflowId === key.workflowId && String(row.run_id) === key.runId ? [`${name}:${String(row.task_id)}`] : [];
  }).sort();
}

for (const mode of ['one statement at a time', 'one shard-fenced batch'] as const) {
  test(`Cassandra Activity metadata getters round-trip their statement builders (${mode})`, async t => {
    const h = await harness(t);
    const key = workflowKey();
    const apply = async (statements: CassandraStatement[]): Promise<void> => {
      if (mode === 'one shard-fenced batch') assert.equal(await h.commit(key, statements), true);
      else assert.deepEqual(await h.executeEach(statements), statements.map(() => true));
    };
    const s = h.store;
    assert.equal(await s.getActivityExecutionOptions(key), undefined);
    assert.equal(await s.getScheduledActivityOptions(key, 5), undefined);
    assert.equal(await s.getActivityHeartbeat(key, 5), undefined);
    assert.equal(await s.getActivityTaskToken(key, 5), undefined);
    assert.deepEqual(await s.listActivityTaskTokens(key), new Map());
    assert.equal(await s.getActivityPause(key, 5), undefined);
    assert.equal(await s.hasActivityExecutionRequest(key, 'start', 'req-1'), false);
    assert.equal(await s.getActivityExecutionRequestData(key, 'start', 'req-1'), undefined);

    await apply([
      s.activityExecutionOptionsStatement(key, bytes('options-v1')),
      s.scheduledActivityOptionsStatement(key, 5, bytes('scheduled-5')),
      s.scheduledActivityOptionsStatement(key, 9, bytes('scheduled-9')),
      s.activityHeartbeatStatement(key, 5, heartbeat('progress-1', 1)),
      s.activityHeartbeatStatement(key, 9, { details: new Uint8Array(), updatedAt: 0, count: 0 }),
      s.activityTaskTokenStatement(key, 5, 'token-5'),
      s.activityTaskTokenStatement(key, 9, 'tøken-9 ✓'),
      await s.activityPauseStatement(pause(key, 5)),
      s.activityExecutionRequestStatement(key, 'start', 'req-1'),
      s.activityExecutionRequestUpsertStatement(key, 'signal', 'req:2'),
      s.activityExecutionRequestDataStatement(key, 'update', 'req-3', bytes('request-3')),
    ]);
    assert.deepEqual(plain(await s.getActivityExecutionOptions(key)), plain(bytes('options-v1')));
    assert.deepEqual(plain(await s.getScheduledActivityOptions(key, 5)), plain(bytes('scheduled-5')));
    assert.deepEqual(plain(await s.getScheduledActivityOptions(key, 9)), plain(bytes('scheduled-9')));
    assert.deepEqual(plain(await s.getActivityHeartbeat(key, 5)), plain(heartbeat('progress-1', 1)));
    assert.deepEqual(plain(await s.getActivityHeartbeat(key, 9)), plain({ details: new Uint8Array(), updatedAt: 0, count: 0 }));
    assert.equal(await s.getActivityTaskToken(key, 5), 'token-5');
    assert.equal(await s.getActivityTaskToken(key, 9), 'tøken-9 ✓');
    assert.deepEqual(await s.listActivityTaskTokens(key), new Map([[5, 'token-5'], [9, 'tøken-9 ✓']]));
    assert.deepEqual(await s.getActivityPause(key, 5), { ...pause(key, 5), appliedWorkflowRuleApplications: [] });
    assert.equal(await s.hasActivityExecutionRequest(key, 'start', 'req-1'), true);
    assert.equal(await s.getActivityExecutionRequestData(key, 'start', 'req-1'), undefined, 'a marker carries no data');
    assert.equal(await s.hasActivityExecutionRequest(key, 'signal', 'req:2'), true);
    assert.equal(await s.hasActivityExecutionRequest(key, 'update', 'req-3'), true);
    assert.deepEqual(plain(await s.getActivityExecutionRequestData(key, 'update', 'req-3')), plain(bytes('request-3')));
    assert.equal(await s.hasActivityExecutionRequest(key, 'signal', 'req-1'), false, 'requests are keyed by type and ID');

    const otherRun = { ...key, runId: randomUUID() };
    assert.equal(await s.getActivityExecutionOptions(otherRun), undefined, 'rows are scoped to the run');
    assert.deepEqual(await s.listActivityTaskTokens(otherRun), new Map());
    assert.equal(await s.hasActivityExecutionRequest(otherRun, 'start', 'req-1'), false);

    await apply([
      s.activityExecutionOptionsStatement(key, bytes('options-v2')),
      s.activityHeartbeatStatement(key, 5, heartbeat('progress-2', 2, BASE + 10)),
      s.activityTaskTokenStatement(key, 5, undefined),
      s.clearScheduledActivityOptionsStatement(key, 9),
      s.clearActivityExecutionRequestDataStatement(key, 'update', 'req-3'),
    ]);
    assert.deepEqual(plain(await s.getActivityExecutionOptions(key)), plain(bytes('options-v2')));
    assert.deepEqual(plain(await s.getActivityHeartbeat(key, 5)), plain(heartbeat('progress-2', 2, BASE + 10)));
    assert.equal(await s.getActivityTaskToken(key, 5), undefined, 'an undefined token clears the row');
    assert.deepEqual(await s.listActivityTaskTokens(key), new Map([[9, 'tøken-9 ✓']]));
    assert.equal(await s.getScheduledActivityOptions(key, 9), undefined);
    assert.deepEqual(plain(await s.getScheduledActivityOptions(key, 5)), plain(bytes('scheduled-5')));
    assert.equal(await s.hasActivityExecutionRequest(key, 'update', 'req-3'), false, 'clearing request data removes the request');

    await apply([
      s.clearActivityExecutionOptionsStatement(key),
      s.clearScheduledActivityOptionsStatement(key, 5),
      s.clearActivityHeartbeatStatement(key, 5),
      s.clearActivityHeartbeatStatement(key, 9),
      s.clearActivityTaskTokenStatement(key, 9),
      s.clearActivityExecutionRequestDataStatement(key, 'start', 'req-1'),
      s.clearActivityExecutionRequestDataStatement(key, 'signal', 'req:2'),
    ]);
    assert.deepEqual(activityRows(h.fake, key), ['pause:5'], 'only the pause row is left');
    assert.equal(await s.getActivityExecutionOptions(key), undefined);
    assert.equal(await s.getActivityHeartbeat(key, 9), undefined);
    assert.deepEqual(await s.listActivityTaskTokens(key), new Map());
  });
}

test('Cassandra Activity metadata statement builders validate their inputs', async t => {
  const h = await harness(t);
  const key = workflowKey();
  const s = h.store;
  assert.throws(() => s.scheduledActivityOptionsStatement(key, 0, bytes('x')), /scheduled event ID must be a positive/);
  assert.throws(() => s.activityHeartbeatStatement(key, 1.5, heartbeat('x', 1)), /scheduled event ID must be a positive/);
  assert.throws(() => s.activityTaskTokenStatement(key, 1, ''), /task token must be a non-empty string/);
  assert.throws(() => s.activityHeartbeatStatement(key, 1, heartbeat('x', -1)), /heartbeat record is invalid/);
  assert.throws(() => s.activityExecutionOptionsStatement({ ...key, workflowId: '' }, bytes('x')), /workflow ID must not be empty/);
  assert.throws(() => s.activityExecutionOptionsStatement({ ...key, runId: 'not-a-uuid' }, bytes('x')), /run ID must be a UUID/);
  await assert.rejects(s.activityPauseStatement(pause(key, 3, { identity: 7 as unknown as string })), /pause record is invalid/);
  await assert.rejects(s.activityPauseStatement(pause(key, 3, { appliedWorkflowRuleApplications: [{ ruleId: ' ' }] })),
    /pause record is invalid/);
  assert.equal(s.activityExecutionOptionsStatement(key, bytes('x')).parameters?.at(-1), 0n,
    'execution options live at scheduled event 0');
});

test('Cassandra Activity pause statements merge rule applications and keep the original pause time', async t => {
  const h = await harness(t);
  const key = workflowKey();
  const s = h.store;
  const write = async (record: ActivityPauseRecord, merge?: boolean) =>
    assert.equal(await h.commit(key, [await s.activityPauseStatement(record, merge)]), true);

  await write(pause(key, 5, { appliedWorkflowRuleApplications: [{ ruleId: 'rule-a', generation: '1' }] }));
  assert.deepEqual(await s.getActivityPause(key, 5),
    pause(key, 5, { appliedWorkflowRuleApplications: [{ ruleId: 'rule-a', generation: '1' }] }));

  await write(pause(key, 5, {
    paused: false, pausedAt: BASE + 500, identity: 'operator-2', reason: 'resume', resetAttempts: true, updatedAt: BASE + 500,
    appliedWorkflowRuleApplications: [{ ruleId: 'rule-b' }, { ruleId: 'rule-a', generation: '1' }],
  }));
  assert.deepEqual(await s.getActivityPause(key, 5), pause(key, 5, {
    paused: false, pausedAt: BASE, identity: 'operator-2', reason: 'resume', resetAttempts: true, updatedAt: BASE + 500,
    appliedWorkflowRuleApplications: [{ ruleId: 'rule-a', generation: '1' }, { ruleId: 'rule-b' }],
  }), 'unpausing keeps the original pause time and unions applications by rule and generation');

  await write(pause(key, 5, {
    pausedAt: BASE + 900, updatedAt: BASE + 900, appliedWorkflowRuleApplications: [{ ruleId: 'rule-a', generation: '2' }],
  }));
  assert.deepEqual(await s.getActivityPause(key, 5), pause(key, 5, {
    pausedAt: BASE + 900, updatedAt: BASE + 900,
    appliedWorkflowRuleApplications: [{ ruleId: 'rule-a', generation: '1' }, { ruleId: 'rule-b' }, { ruleId: 'rule-a', generation: '2' }],
  }), 'pausing again records the new pause time');

  await write(pause(key, 5, { paused: false, pausedAt: BASE + 1_000, updatedAt: BASE + 1_000 }), false);
  assert.deepEqual(await s.getActivityPause(key, 5),
    pause(key, 5, { paused: false, pausedAt: BASE + 1_000, updatedAt: BASE + 1_000, appliedWorkflowRuleApplications: [] }),
    'without merging the record is replaced as given');
  assert.equal(await s.getActivityPause(key, 6), undefined, 'pauses are per scheduled event');
});

test('Cassandra Activity execution request markers are idempotent and reject the whole batch on a duplicate', async t => {
  const h = await harness(t);
  const key = workflowKey();
  const s = h.store;
  assert.equal(await h.commit(key, [s.activityExecutionRequestStatement(key, 'start', 'req-1')]), true);
  assert.equal(await h.commit(key, [s.activityExecutionRequestStatement(key, 'start', 'req-1')]), false,
    'a duplicate request is not applied');
  assert.equal(await h.commit(key, [
    s.activityHeartbeatStatement(key, 5, heartbeat('side-effect', 1)),
    s.activityTaskTokenStatement(key, 5, 'token-5'),
    s.activityExecutionRequestStatement(key, 'start', 'req-1'),
  ]), false);
  assert.equal(await s.getActivityHeartbeat(key, 5), undefined, 'a duplicate request leaves no side effects behind');
  assert.equal(await s.getActivityTaskToken(key, 5), undefined);
  assert.equal(await h.commit(key, [
    s.activityHeartbeatStatement(key, 5, heartbeat('side-effect', 1)),
    s.activityExecutionRequestStatement(key, 'start', 'req-2'),
  ]), true);
  assert.deepEqual(plain(await s.getActivityHeartbeat(key, 5)), plain(heartbeat('side-effect', 1)));
  assert.deepEqual((await h.executeEach([s.activityExecutionRequestStatement(key, 'start', 'req-2')])), [false]);

  assert.equal(await h.commit(key, [s.activityExecutionRequestDataStatement(key, 'start', 'req-1', bytes('payload'))]), true);
  assert.deepEqual(plain(await s.getActivityExecutionRequestData(key, 'start', 'req-1')), plain(bytes('payload')));
  assert.equal(await h.commit(key, [s.activityExecutionRequestStatement(key, 'start', 'req-1')]), false,
    'a request with data still deduplicates');
  assert.equal(await h.commit(key, [s.activityExecutionRequestUpsertStatement(key, 'start', 'req-1')]), true);
  assert.equal(await s.hasActivityExecutionRequest(key, 'start', 'req-1'), true);
  assert.equal(await s.getActivityExecutionRequestData(key, 'start', 'req-1'), undefined, 'the upsert rewrites a bare marker');
  const otherRun = { ...key, runId: randomUUID() };
  assert.equal(await h.commit(otherRun, [s.activityExecutionRequestStatement(otherRun, 'start', 'req-1')]), true,
    'request IDs are scoped to the run');
});

test('Cassandra Activity sidecar rows list for replication, skip Workflow Query rows and delete without leftovers', async t => {
  const h = await harness(t, 1);
  const namespaceId = randomUUID();
  const key = workflowKey(namespaceId);
  const otherRun = { ...key, runId: randomUUID() };
  const otherWorkflow = workflowKey(namespaceId, 'wf-other');
  const s = h.store;
  const sidecars = (target: WorkflowKey, label: string): CassandraStatement[] => [
    s.activityExecutionOptionsStatement(target, bytes(`${label}-options`)),
    s.scheduledActivityOptionsStatement(target, 5, bytes(`${label}-scheduled-5`)),
    s.scheduledActivityOptionsStatement(target, 9, bytes(`${label}-scheduled-9`)),
    s.activityHeartbeatStatement(target, 5, heartbeat(`${label}-hb-5`, 3, BASE + 5)),
    s.activityHeartbeatStatement(target, 9, heartbeat(`${label}-hb-9`, 1, BASE + 9)),
    s.activityTaskTokenStatement(target, 5, `${label}-token-5`),
    s.activityExecutionRequestStatement(target, 'start', 'req-1'),
    s.activityExecutionRequestDataStatement(target, 'update', 'req-2', bytes(`${label}-request-2`)),
  ];
  assert.equal(await h.commit(key, [...sidecars(key, 'main'), await s.activityPauseStatement(pause(key, 5, {
    appliedWorkflowRuleApplications: [{ ruleId: 'rule-a', generation: '3' }],
  }))]), true);
  assert.equal(await h.commit(otherRun, sidecars(otherRun, 'other-run')), true);
  assert.equal(await h.commit(otherWorkflow, sidecars(otherWorkflow, 'other-workflow')), true);

  // Workflow Query state rows share the request row type value (JSON encoded). Terminal outbox rows
  // have their own row type, but rows written before it existed share the pause row type.
  const queries = new CassandraWorkflowQueryStore(h.fake.connection);
  const rangeId = await h.rangeId(key);
  const queryRecords = [];
  for (const [index, target] of [key, workflowKey(namespaceId, `${REQUEST_PREFIX}user-workflow`)].entries()) {
    const record = await queries.create({
      key: target, historyShardId: 1, taskQueue: 'tq', queryId: `query-${index}-${randomUUID()}`, queryData: bytes('query'),
      expiresAt: BASE + 60_000, createdAt: BASE, outboxTaskId: 1_000n + BigInt(index),
    });
    assert.equal(await queries.ensurePendingState(record, rangeId), true);
    assert.equal(await commitCassandraHistoryShardBatch(h.fake.connection, 1, rangeId,
      queries.terminalStatements(record, 'completed', bytes(`result-${index}`))), true);
    queryRecords.push(record);
  }
  assert.equal(h.fake.dump('executions').filter(row => row.type === CassandraRowType.workflowQueryOutboxV2).length, 2);
  await h.fake.execute(`INSERT INTO executions(shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id,
    task_data, task_encoding) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [1, CassandraRowType.workflowQueryOutbox,
    key.namespaceId, key.workflowId, key.runId, new Date(Date.UTC(2000, 0, 1)), 9n, Buffer.from('{}'), 'json']);
  const foreignRows = h.fake.dump('executions').filter(row => row.task_encoding === 'json' &&
    ([CassandraRowType.activityPause, CassandraRowType.activityRequest] as number[]).includes(Number(row.type)));
  assert.equal(foreignRows.length, 3, 'two query state rows and a legacy query outbox row share Activity row types');

  const identity = { namespace_id: namespaceId, workflow_id: key.workflowId, run_id: key.runId };
  const listed = await s.listReplicationSidecarRows(key);
  assert.deepEqual(plain({
    ...listed,
    activityExecutionRequests: [...listed.activityExecutionRequests].sort((left, right) =>
      String(left.request_type).localeCompare(String(right.request_type))),
  }), plain({
    activityHeartbeats: [
      { ...identity, scheduled_event_id: 5, details: bytes('main-hb-5'), updated_at: BASE + 5, heartbeat_count: 3 },
      { ...identity, scheduled_event_id: 9, details: bytes('main-hb-9'), updated_at: BASE + 9, heartbeat_count: 1 },
    ],
    activityPauseStates: [{
      ...identity, scheduled_event_id: 5, paused: 1, reset_attempts: 0, paused_at: BASE, identity: 'operator',
      reason: 'maintenance', updated_at: BASE, applied_workflow_rule_applications: [{ ruleId: 'rule-a', generation: '3' }],
    }],
    activityExecutionRequests: [
      { ...identity, request_type: 'start', request_id: 'req-1', request_data: null, created_at: 0 },
      { ...identity, request_type: 'update', request_id: 'req-2', request_data: bytes('main-request-2'), created_at: 0 },
    ],
    activityExecutionOptions: [{ ...identity, options_data: bytes('main-options'), updated_at: 0 }],
    scheduledActivityOptions: [
      { ...identity, scheduled_event_id: 5, options_data: bytes('main-scheduled-5'), updated_at: 0 },
      { ...identity, scheduled_event_id: 9, options_data: bytes('main-scheduled-9'), updated_at: 0 },
    ],
  }));

  const deletions = await s.replicationSidecarDeletionStatements(key);
  assert.equal(deletions.length, 9, 'token, two heartbeats, pause, options, two scheduled options and two requests');
  assert.equal(await h.commit(key, deletions), true);
  assert.deepEqual(activityRows(h.fake, key), []);
  assert.deepEqual(await s.listReplicationSidecarRows(key), {
    activityHeartbeats: [], activityPauseStates: [], activityExecutionRequests: [],
    activityExecutionOptions: [], scheduledActivityOptions: [],
  });
  assert.deepEqual(await s.listActivityTaskTokens(key), new Map());
  assert.deepEqual(await s.replicationSidecarDeletionStatements(key), [], 'nothing is left to delete');
  assert.equal(activityRows(h.fake, otherRun).length, 8, 'another run of the same workflow is untouched');
  assert.equal(activityRows(h.fake, otherWorkflow).length, 8, 'another workflow is untouched');
  for (const [index, record] of queryRecords.entries()) {
    const stored = await queries.get(record.queryId);
    assert.deepEqual([stored?.state, stored?.resultData && Buffer.from(stored.resultData).toString()],
      ['completed', `result-${index}`], 'Workflow Query rows survive the Activity sidecar deletion');
    assert.ok(await queries.terminalOutbox(record), 'the Workflow Query outbox row survives');
  }
});

test('Cassandra Activity task tokens and sidecar listings page through more than 100 rows', async t => {
  const h = await harness(t);
  const key = workflowKey();
  const s = h.store;
  const statements: CassandraStatement[] = [];
  for (let eventId = 1; eventId <= 230; eventId += 1) {
    statements.push(s.activityTaskTokenStatement(key, eventId, `token-${eventId}`));
    statements.push(s.activityHeartbeatStatement(key, eventId, heartbeat(`hb-${eventId}`, eventId)));
  }
  for (let index = 0; index < statements.length; index += 20) assert.equal(await h.commit(key, statements.slice(index, index + 20)), true);
  const tokens = await s.listActivityTaskTokens(key);
  assert.deepEqual([...tokens.entries()], Array.from({ length: 230 }, (_, index) => [index + 1, `token-${index + 1}`]));
  const listed = await s.listReplicationSidecarRows(key);
  assert.deepEqual(listed.activityHeartbeats.map(row => [row.scheduled_event_id, row.heartbeat_count]),
    Array.from({ length: 230 }, (_, index) => [index + 1, index + 1]));
  const deletions = await s.replicationSidecarDeletionStatements(key);
  assert.equal(deletions.length, 460);
  for (let index = 0; index < deletions.length; index += 20) assert.equal(await h.commit(key, deletions.slice(index, index + 20)), true);
  assert.deepEqual(activityRows(h.fake, key), []);
});

test('Cassandra Activity metadata batches are atomic under crashes and fenced by the shard range ID', async t => {
  const h = await harness(t);
  const key = workflowKey();
  const s = h.store;
  const statements = [
    s.activityExecutionOptionsStatement(key, bytes('options')),
    s.activityHeartbeatStatement(key, 5, heartbeat('hb', 1)),
    s.activityTaskTokenStatement(key, 5, 'token'),
    await s.activityPauseStatement(pause(key, 5)),
    s.activityExecutionRequestStatement(key, 'start', 'req-1'),
  ];
  h.fake.beforeExecute = query => {
    if (query.startsWith('BATCH#')) throw new Error('simulated Cassandra crash');
  };
  await assert.rejects(h.commit(key, statements), /simulated Cassandra crash/);
  h.fake.beforeExecute = undefined;
  assert.deepEqual(activityRows(h.fake, key), [], 'a batch that never committed wrote nothing');

  const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, h.shardCount);
  await assert.rejects(commitCassandraHistoryShardBatch(h.fake.connection, shardId, (await h.rangeId(key)) - 1n, statements),
    HistoryShardOwnershipLostError);
  assert.deepEqual(activityRows(h.fake, key), [], 'a fenced batch wrote nothing');

  assert.equal(await h.commit(key, statements), true, 'the retried batch applies');
  assert.deepEqual(activityRows(h.fake, key), ['heartbeat:5', 'options:0', 'pause:5', 'request:start/req-1', 'token:5']);
  assert.equal(await h.commit(key, statements), false, 'replaying the batch is rejected by the request marker');
});

test('Cassandra Activity pause rows do not collide with a Workflow Query outbox row of the same run', async t => {
  const h = await harness(t, 1);
  const key = workflowKey();
  const queries = new CassandraWorkflowQueryStore(h.fake.connection);
  const rangeId = await h.rangeId(key);
  const record = await queries.create({
    key, historyShardId: 1, taskQueue: 'tq', queryId: `query-${randomUUID()}`, queryData: bytes('query'),
    expiresAt: BASE + 60_000, createdAt: BASE, outboxTaskId: 5n,
  });
  assert.equal(await queries.ensurePendingState(record, rangeId), true);
  assert.equal(await commitCassandraHistoryShardBatch(h.fake.connection, 1, rangeId,
    queries.terminalStatements(record, 'completed', bytes('result'))), true);

  assert.equal(await h.store.getActivityPause(key, 5), undefined, 'the activity scheduled at event 5 is not paused');
  assert.equal(await h.commit(key, [await h.store.activityPauseStatement(pause(key, 5))]), true);
  assert.deepEqual(await h.store.getActivityPause(key, 5), { ...pause(key, 5), appliedWorkflowRuleApplications: [] });
  assert.ok(await queries.terminalOutbox(record), 'the query result is still waiting for delivery');
});

test('a legacy Workflow Query outbox row under the pause row type is delivered and never overwritten by a pause', async t => {
  const h = await harness(t, 1);
  const key = workflowKey();
  const queries = new CassandraWorkflowQueryStore(h.fake.connection);
  const rangeId = await h.rangeId(key);
  const record = await queries.create({
    key, historyShardId: 1, taskQueue: 'tq', queryId: `query-${randomUUID()}`, queryData: bytes('query'),
    expiresAt: BASE + 60_000, createdAt: BASE, outboxTaskId: 5n,
  });
  assert.equal(await queries.ensurePendingState(record, rangeId), true);
  // A result queued before the outbox moved to its own row type sits under the pause row type.
  await h.fake.execute(`INSERT INTO executions(shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id,
    task_data, task_encoding) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [1, CassandraRowType.workflowQueryOutbox,
    key.namespaceId, key.workflowId, key.runId, new Date(Date.UTC(2000, 0, 1)), 5n, Buffer.from(JSON.stringify({
      formatVersion: 1, queryId: record.queryId, state: 'completed', resultDataBase64: Buffer.from('legacy').toString('base64'),
      createdAt: BASE,
    })), 'json']);
  assert.equal((await queries.terminalOutbox(record))?.state, 'completed', 'the legacy row is read');
  assert.equal(await h.store.getActivityPause(key, 5), undefined, 'the legacy query row is not a pause');
  await assert.rejects(h.store.activityPauseStatement(pause(key, 5)), /undelivered legacy Workflow Query result/);

  assert.deepEqual(await queries.processShard(1, rangeId, 10), { processed: 1, failures: 0, scanned: 1 });
  const delivered = await queries.get(record.queryId);
  assert.deepEqual([delivered?.state, delivered?.resultData && Buffer.from(delivered.resultData).toString()],
    ['completed', 'legacy']);
  assert.equal(await queries.terminalOutbox(record), undefined, 'the legacy row is drained');
  assert.equal(await h.commit(key, [await h.store.activityPauseStatement(pause(key, 5))]), true, 'the pause can now be written');
  assert.deepEqual(await h.store.getActivityPause(key, 5), { ...pause(key, 5), appliedWorkflowRuleApplications: [] });
});
