/**
 * CHASM execution persistence contract. The same assertions run, through the store methods the
 * CHASM engine calls, against every History backend:
 *  - SQLite (always), PostgreSQL and MySQL (fresh databases; skipped unless TEMPORAL_TEST_*_URL is set);
 *  - Cassandra: `CassandraPrimaryHistoryRuntime` over the in-memory fake, which fences each call
 *    with the shard range ID and delegates to `CassandraChasmStore`.
 * Cassandra-only behaviour (range fencing, task locators, the retention index, replication
 * snapshots, and recovery after a crash mid-operation) is covered at the end of the file.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import {
  HistoryShardOwnershipLostError,
  type ChasmExecutionFilter,
  type ChasmExecutionKey,
  type ChasmExecutionRecord,
  type ChasmNamespaceReplicationSnapshot,
  type ChasmNodeRecord,
  type ChasmTaskRecord,
  type ChasmVisibilitySnapshot,
  type VisibilityOrder,
  type VisibilityQueryExpression,
} from '../src/domain.js';
import { workflowHistoryShardId } from '../src/history/history-shards.js';
import { CassandraChasmStore } from '../src/persistence/cassandra-chasm-executions.js';
import { CassandraHistoryTaskIdAllocator } from '../src/persistence/cassandra-history-task-ids.js';
import { CassandraPrimaryHistoryRuntime } from '../src/persistence/cassandra-primary-history-runtime.js';
import { CassandraRowType } from '../src/persistence/cassandra-row-types.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { temporal } from '../src/temporal-proto.js';
import { createFakeCassandra, type FakeCassandraConnection } from './support/cassandra-fake.js';
import {
  HISTORY_STORE_TEST_CLUSTER,
  HISTORY_STORE_TEST_SHARD_COUNT,
  historyStoreTestOptions,
  openHistoryStore,
  type HistoryStoreBackend,
} from './support/history-store-backends.js';

const { IndexedValueType } = temporal.api.enums.v1;
const KEYWORD = IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
const INT = IndexedValueType.INDEXED_VALUE_TYPE_INT;
const ARCHETYPE = 7;
const OTHER_ARCHETYPE = 8;
const BASE = 1_700_000_000_000;
const DAY_MS = 86_400_000;
const CASSANDRA_SHARD_COUNT = 4;

function runWithoutNamespaceLock<T>(_namespaceId: string, operation: () => Promise<T>): Promise<T> {
  return operation();
}

type Backend = HistoryStoreBackend | 'cassandra';
const backends: readonly Backend[] = ['sqlite', 'postgres', 'mysql', 'cassandra'];

type ChasmStore = Pick<NativeAsyncEventStore,
  | 'ensureNamespace'
  | 'createChasmExecution'
  | 'getChasmExecution'
  | 'getChasmExecutionWithVisibility'
  | 'getCurrentChasmExecution'
  | 'getChasmExecutionByCreateRequest'
  | 'getChasmUpdateWithStartRequest'
  | 'listChasmNodes'
  | 'listChasmTasks'
  | 'listChasmExecutions'
  | 'countChasmExecutions'
  | 'leaseChasmTask'
  | 'renewChasmTaskLease'
  | 'completeChasmTask'
  | 'retryChasmTask'
  | 'scheduleChasmDeletion'
  | 'deleteChasmExecution'
  | 'commitChasmTransition'
  | 'commitChasmUpdateWithStart'
  | 'getChasmTimeSkippingTarget'
  | 'scheduleChasmRetentionDeletions'
>;

interface Harness {
  backend: Backend;
  store: ChasmStore;
  shardCount: number;
  namespaceId: string;
  fake: FakeCassandraConnection | undefined;
  runtime: CassandraPrimaryHistoryRuntime | undefined;
}

function backendOptions(backend: Backend, todo?: string): { skip: string | false; timeout: number; todo?: string } {
  const base = backend === 'cassandra' ? { skip: false as const, timeout: 600_000 } : historyStoreTestOptions(backend);
  return todo ? { ...base, todo } : base;
}

async function openCassandraRuntime(
  context: Pick<TestContext, 'after'>,
  shardCount = CASSANDRA_SHARD_COUNT,
  ownerId = 'chasm-contract-owner',
  fake?: FakeCassandraConnection,
): Promise<{ fake: FakeCassandraConnection; runtime: CassandraPrimaryHistoryRuntime }> {
  const connection = fake ?? await createFakeCassandra();
  // The fake answers in microtasks, so a long loop of store calls never yields to the coordinator's
  // lease-renewal timer; a long lease keeps shard ownership independent of how slowly the test runs.
  const runtime = new CassandraPrimaryHistoryRuntime(connection.connection, {
    coordinator: { historyShardCount: shardCount, serviceAddress: '127.0.0.1:1', ownerId, leaseMs: 600_000 },
    namespaces: { localClusterName: HISTORY_STORE_TEST_CLUSTER },
  });
  await runtime.shardCoordinator.start();
  context.after(() => runtime.close());
  return { fake: connection, runtime };
}

async function ensureNamespace(store: ChasmStore, namespaceId: string, retentionSeconds = 86_400): Promise<void> {
  await store.ensureNamespace({
    id: namespaceId,
    name: `chasm-contract-${namespaceId}`,
    description: '',
    ownerEmail: '',
    retentionSeconds,
    createdAt: BASE,
  });
}

async function harness(context: TestContext, backend: Backend, retentionSeconds = 86_400): Promise<Harness> {
  const namespaceId = randomUUID();
  if (backend === 'cassandra') {
    const { fake, runtime } = await openCassandraRuntime(context);
    await ensureNamespace(runtime, namespaceId, retentionSeconds);
    return { backend, store: runtime, shardCount: CASSANDRA_SHARD_COUNT, namespaceId, fake, runtime };
  }
  const opened = await openHistoryStore(context, backend);
  await ensureNamespace(opened.store, namespaceId, retentionSeconds);
  return {
    backend, store: opened.store, shardCount: HISTORY_STORE_TEST_SHARD_COUNT, namespaceId, fake: undefined, runtime: undefined,
  };
}

function bytes(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

/** Byte arrays become hex strings and undefined properties disappear, so backends compare structurally. */
function plain(value: unknown): unknown {
  if (value instanceof Uint8Array) return `bytes:${Buffer.from(value).toString('hex')}`;
  if (Array.isArray(value)) return value.map(plain);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value)
      .filter(([, item]) => item !== undefined)
      .map(([name, item]) => [name, plain(item)]));
  }
  return value;
}

function keyOf(record: ChasmExecutionKey): ChasmExecutionKey {
  return {
    namespaceId: record.namespaceId, businessId: record.businessId, archetypeId: record.archetypeId, runId: record.runId,
  };
}

function execution(
  h: Pick<Harness, 'namespaceId' | 'shardCount'>,
  businessId: string,
  overrides: Partial<ChasmExecutionRecord> = {},
): ChasmExecutionRecord {
  const runId = overrides.runId ?? randomUUID();
  const archetypeId = overrides.archetypeId ?? ARCHETYPE;
  const namespaceId = overrides.namespaceId ?? h.namespaceId;
  const startTime = overrides.startTime ?? BASE;
  return {
    namespaceId,
    businessId,
    archetypeId,
    runId,
    historyShardId: workflowHistoryShardId(namespaceId, businessId, h.shardCount),
    createRequestId: `create-${runId}`,
    state: 'running',
    transitionCount: 1,
    startTime,
    lastUpdateTime: startTime,
    data: bytes(`state:${businessId}:1`),
    dataEncoding: 'json/plain',
    ...overrides,
  };
}

/** The next transition of `record`: one more transition, updated data, and the given changes. */
function advance(record: ChasmExecutionRecord, changes: Partial<ChasmExecutionRecord> = {}): ChasmExecutionRecord {
  const transitionCount = record.transitionCount + 1;
  return {
    ...record,
    transitionCount,
    lastUpdateTime: record.lastUpdateTime + 1,
    data: bytes(`state:${record.businessId}:${transitionCount}`),
    ...changes,
  };
}

function closed(record: ChasmExecutionRecord, closeTime: number, state: 'completed' | 'failed' = 'completed'): ChasmExecutionRecord {
  return advance(record, { state, closeTime, lastUpdateTime: closeTime });
}

function node(
  record: ChasmExecutionRecord,
  path: string[],
  options: { initial?: number; data?: string } = {},
): ChasmNodeRecord {
  return {
    ...keyOf(record),
    path,
    typeId: path.length,
    kind: path.length === 1 ? 'component' : 'data',
    initialTransitionCount: options.initial ?? record.transitionCount,
    lastUpdateTransitionCount: record.transitionCount,
    metadata: bytes(`meta:${path.join('/')}`),
    metadataEncoding: 'proto3',
    data: bytes(options.data ?? `node:${path.join('/')}:${record.transitionCount}`),
    dataEncoding: 'json/plain',
  };
}

function task(
  record: ChasmExecutionRecord,
  options: { availableAt: number; offset: number; taskTypeId?: number; destination?: string },
): ChasmTaskRecord {
  return {
    id: randomUUID(),
    ...keyOf(record),
    path: ['root'],
    taskTypeId: options.taskTypeId ?? 11,
    kind: 'side-effect',
    destination: options.destination ?? 'https://callback.example/task',
    scheduledTime: options.availableAt,
    availableAt: options.availableAt,
    transitionCount: record.transitionCount,
    transitionOffset: options.offset,
    state: 'queued',
    attempt: 0,
    data: bytes(`task:${options.offset}`),
    dataEncoding: 'json/plain',
  };
}

function withoutId(value: ChasmTaskRecord): Omit<ChasmTaskRecord, 'id'> {
  const { id: _id, ...rest } = value;
  return rest;
}

function byPath(nodes: readonly ChasmNodeRecord[]): ChasmNodeRecord[] {
  return [...nodes].sort((left, right) => JSON.stringify(left.path).localeCompare(JSON.stringify(right.path)));
}

function filterFor(h: Harness, extra: Partial<ChasmExecutionFilter> = {}): ChasmExecutionFilter {
  return { namespaceId: h.namespaceId, archetypeId: ARCHETYPE, ...extra };
}

async function businessIds(h: Harness, filter: ChasmExecutionFilter, pageSize: number, offset: number): Promise<string[]> {
  return (await h.store.listChasmExecutions(filter, pageSize, offset)).map(entry => entry.businessId);
}

/** Creates a running execution and returns it. */
async function create(h: Harness, record: ChasmExecutionRecord, extra: {
  nodes?: ChasmNodeRecord[];
  tasks?: ChasmTaskRecord[];
  visibility?: ChasmVisibilitySnapshot;
} = {}): Promise<ChasmExecutionRecord> {
  assert.equal(await h.store.createChasmExecution({
    record,
    nodes: extra.nodes ?? [node(record, ['root'])],
    ...(extra.tasks ? { tasks: extra.tasks } : {}),
    ...(extra.visibility ? { visibility: extra.visibility } : {}),
  }), true, `create ${record.businessId}`);
  return record;
}

async function commit(h: Harness, previous: ChasmExecutionRecord, next: ChasmExecutionRecord, extra: {
  upsertNodes?: ChasmNodeRecord[];
  deleteNodePaths?: string[][];
  tasks?: ChasmTaskRecord[];
  completedTask?: { id: string; leaseOwner: string; attempt: number };
  visibility?: ChasmVisibilitySnapshot;
} = {}): Promise<boolean> {
  return h.store.commitChasmTransition({
    record: next,
    expectedTransitionCount: previous.transitionCount,
    upsertNodes: extra.upsertNodes ?? [],
    deleteNodePaths: extra.deleteNodePaths ?? [],
    tasks: extra.tasks ?? [],
    ...(extra.completedTask ? { completedTask: extra.completedTask } : {}),
    ...(extra.visibility ? { visibility: extra.visibility } : {}),
  });
}

async function close(h: Harness, record: ChasmExecutionRecord, closeTime: number): Promise<ChasmExecutionRecord> {
  const next = closed(record, closeTime);
  assert.equal(await commit(h, record, next), true, `close ${record.businessId}`);
  return next;
}

for (const backend of backends) {
  test(`${backend} CHASM store creates an execution, reads it back every way, and rejects duplicates`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const record = execution(h, 'order-1');
      const nodes = [node(record, ['root']), node(record, ['root', 'child'])];
      const tasks = [task(record, { availableAt: BASE + 10, offset: 0 }), task(record, { availableAt: BASE + 5, offset: 1 })];
      const visibility: ChasmVisibilitySnapshot = {
        searchAttributes: { CustomKeywordField: 'alpha', CustomIntField: 7 },
        searchAttributeTypes: { CustomKeywordField: KEYWORD, CustomIntField: INT },
        memo: bytes('memo-1'),
      };
      await create(h, record, { nodes, tasks, visibility });
      const key = keyOf(record);

      assert.deepEqual(plain(await h.store.getChasmExecution(key)), plain(record));
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'order-1', ARCHETYPE)), plain(record));
      assert.deepEqual(plain(await h.store.getChasmExecutionWithVisibility(key)), plain({
        ...record, memo: visibility.memo, searchAttributes: visibility.searchAttributes,
      }));
      assert.deepEqual(plain(byPath(await h.store.listChasmNodes(key))), plain(byPath(nodes)));
      const stored = await h.store.listChasmTasks(key);
      assert.deepEqual(plain(stored.map(withoutId)), plain(tasks.map(withoutId)), 'tasks are ordered by transition offset');
      if (backend === 'cassandra') {
        for (const item of stored) assert.match(item.id, /^chasm:[1-9][0-9]*:[A-Za-z0-9_-]+$/, 'Cassandra assigns task locators');
      } else {
        assert.deepEqual(stored.map(item => item.id), tasks.map(item => item.id), 'SQL stores keep the caller task IDs');
      }

      const retried = execution(h, 'order-1', { createRequestId: record.createRequestId });
      assert.equal(await h.store.createChasmExecution({ record: retried, nodes: [] }), false,
        'a retried create with the same request ID is rejected');
      const competing = execution(h, 'order-1');
      assert.equal(await h.store.createChasmExecution({ record: competing, nodes: [] }), false,
        'a new run is rejected while the current run is open');
      assert.equal(await h.store.getChasmExecution(keyOf(retried)), undefined);
      assert.equal(await h.store.getChasmExecution(keyOf(competing)), undefined);
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'order-1', ARCHETYPE)), plain(record));

      const otherBusiness = execution(h, 'order-2');
      await create(h, otherBusiness);
      const sameBusinessOtherArchetype = execution(h, 'order-1', { archetypeId: OTHER_ARCHETYPE });
      await create(h, sameBusinessOtherArchetype);
      assert.equal(await h.store.countChasmExecutions(filterFor(h)), 2);
      assert.equal(await h.store.countChasmExecutions(filterFor(h, { archetypeId: OTHER_ARCHETYPE })), 1);

      const missing = { ...key, runId: randomUUID() };
      assert.equal(await h.store.getChasmExecution(missing), undefined);
      assert.equal(await h.store.getChasmExecutionWithVisibility(missing), undefined);
      assert.deepEqual(await h.store.listChasmNodes(missing), []);
      assert.deepEqual(await h.store.listChasmTasks(missing), []);
      assert.equal(await h.store.getCurrentChasmExecution(h.namespaceId, 'nobody', ARCHETYPE), undefined);
    });

  test(`${backend} CHASM transitions are conditional on the expected transition count and an open run`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const record = execution(h, 'transition');
      await create(h, record, {
        nodes: [node(record, ['root']), node(record, ['root', 'keep']), node(record, ['root', 'old'])],
        visibility: {
          searchAttributes: { CustomKeywordField: 'alpha' }, searchAttributeTypes: { CustomKeywordField: KEYWORD },
        },
      });
      const key = keyOf(record);
      const second = advance(record);
      const newTask = task(second, { availableAt: BASE + 50, offset: 0 });
      const visibility: ChasmVisibilitySnapshot = {
        searchAttributes: { CustomKeywordField: 'beta' }, searchAttributeTypes: { CustomKeywordField: KEYWORD },
        memo: bytes('memo-2'),
      };
      assert.equal(await commit(h, record, second, {
        upsertNodes: [node(second, ['root'], { initial: 1, data: 'root-v2' }), node(second, ['root', 'new'])],
        deleteNodePaths: [['root', 'old']],
        tasks: [newTask],
        visibility,
      }), true);
      assert.deepEqual(plain(await h.store.getChasmExecution(key)), plain(second));
      assert.deepEqual(plain(byPath(await h.store.listChasmNodes(key))), plain(byPath([
        node(second, ['root'], { initial: 1, data: 'root-v2' }),
        node(record, ['root', 'keep']),
        node(second, ['root', 'new']),
      ])));
      assert.deepEqual(plain((await h.store.listChasmTasks(key)).map(withoutId)), plain([withoutId(newTask)]));
      assert.deepEqual(plain(await h.store.getChasmExecutionWithVisibility(key)), plain({
        ...second, memo: visibility.memo, searchAttributes: visibility.searchAttributes,
      }));

      const racing = advance(record, { data: bytes('lost-race') });
      assert.equal(await commit(h, record, racing), false, 'a stale expected transition count is rejected');
      const ahead = advance(advance(second));
      assert.equal(await h.store.commitChasmTransition({
        record: advance(ahead), expectedTransitionCount: ahead.transitionCount, upsertNodes: [], deleteNodePaths: [], tasks: [],
      }), false, 'an expected transition count ahead of the stored one is rejected');
      await assert.rejects(h.store.commitChasmTransition({
        record: advance(advance(second)), expectedTransitionCount: second.transitionCount,
        upsertNodes: [], deleteNodePaths: [], tasks: [],
      }), /CHASM transition must/, 'a transition must advance the count by exactly one');
      assert.deepEqual(plain(await h.store.getChasmExecution(key)), plain(second), 'rejected transitions change nothing');

      const third = advance(second);
      assert.equal(await commit(h, second, third), true);
      assert.deepEqual(plain(await h.store.getChasmExecutionWithVisibility(key)), plain({
        ...third, memo: visibility.memo, searchAttributes: visibility.searchAttributes,
      }), 'a transition without a visibility snapshot keeps the previous one');

      const finished = closed(third, BASE + 100);
      assert.equal(await commit(h, third, finished), true);
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'transition', ARCHETYPE)), plain(finished));
      assert.equal(await commit(h, finished, advance(finished)), false, 'a closed run accepts no further transitions');
      const unknown = execution(h, 'transition', { runId: randomUUID() });
      assert.equal(await commit(h, unknown, advance(unknown)), false, 'a missing run is not created by a transition');
      assert.equal(await h.store.getChasmExecution(keyOf(unknown)), undefined);
    });

  test(`${backend} CHASM task leases are owned, renewable, completable, retryable and reclaimed after expiry`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const record = execution(h, 'tasks');
      const a = task(record, { availableAt: BASE + 10, offset: 0 });
      const b = task(record, { availableAt: BASE + 20, offset: 1 });
      const c = task(record, { availableAt: BASE + 1_000, offset: 2 });
      const d = task(record, { availableAt: BASE + 5, offset: 3, taskTypeId: 12 });
      await create(h, record, { tasks: [a, b, c, d] });
      const key = keyOf(record);
      const stateOf = async (): Promise<string[]> => (await h.store.listChasmTasks(key))
        .map(item => `${item.transitionOffset}:${item.state}:${item.attempt}:${item.leaseOwner ?? '-'}:${item.leaseUntil ?? '-'}`);

      const leasedA = await h.store.leaseChasmTask(BASE + 100, 1_000, 'worker-a', [11]);
      assert.deepEqual(plain(leasedA && withoutId(leasedA)), plain({
        ...withoutId(a), state: 'leased', attempt: 1, leaseOwner: 'worker-a', leaseUntil: BASE + 1_100,
      }), 'the earliest available task is leased first');
      const leasedB = await h.store.leaseChasmTask(BASE + 100, 1_000, 'worker-a', [11]);
      assert.equal(leasedB?.transitionOffset, 1);
      assert.equal(await h.store.leaseChasmTask(BASE + 100, 1_000, 'worker-a', [11]), undefined,
        'leased tasks and tasks that are not yet available are skipped');
      const leasedD = await h.store.leaseChasmTask(BASE + 100, 1_000, 'worker-a', [12]);
      assert.equal(leasedD?.transitionOffset, 3, 'leases are filtered by task type');
      const aId = leasedA!.id;
      const bId = leasedB!.id;

      assert.equal(await h.store.renewChasmTaskLease(aId, 'worker-b', leasedA!.attempt, BASE + 200, BASE + 5_000), false, 'another owner cannot renew');
      assert.equal(await h.store.renewChasmTaskLease(aId, 'worker-a', leasedA!.attempt, BASE + 200, BASE + 2_000), true);
      assert.equal(await h.store.renewChasmTaskLease(aId, 'worker-a', leasedA!.attempt, BASE + 2_500, BASE + 3_000), false,
        'an expired lease cannot be renewed');
      assert.equal(await h.store.completeChasmTask(aId, 'worker-b', leasedA!.attempt), false, 'another owner cannot complete');
      assert.equal(await h.store.completeChasmTask(aId, 'worker-a', leasedA!.attempt), true);
      assert.equal(await h.store.completeChasmTask(aId, 'worker-a', leasedA!.attempt), false, 'a completed task cannot be completed again');
      assert.equal(await h.store.renewChasmTaskLease(aId, 'worker-a', leasedA!.attempt, BASE + 200, BASE + 4_000), false,
        'a completed task cannot be renewed');

      assert.equal(await h.store.retryChasmTask(bId, 'worker-b', leasedB!.attempt, BASE + 500), false, 'another owner cannot retry');
      assert.equal(await h.store.retryChasmTask(bId, 'worker-a', leasedB!.attempt, BASE + 500), true);
      assert.deepEqual(await stateOf(), [
        '0:completed:1:-:-',
        '1:queued:1:-:-',
        '2:queued:0:-:-',
        `3:leased:1:worker-a:${BASE + 1_100}`,
      ]);
      assert.equal((await h.store.listChasmTasks(key))[1]!.availableAt, BASE + 500, 'retry reschedules the task');
      assert.equal(await h.store.leaseChasmTask(BASE + 400, 1_000, 'worker-c', [11]), undefined,
        'a retried task waits for its new availability time');
      const releasedB = await h.store.leaseChasmTask(BASE + 600, 1_000, 'worker-c', [11]);
      assert.deepEqual([releasedB?.transitionOffset, releasedB?.attempt, releasedB?.leaseUntil], [1, 2, BASE + 1_600]);

      const reclaimed = await h.store.leaseChasmTask(BASE + 700, 1_000, 'worker-d', [11], BASE + 1_600);
      assert.deepEqual([reclaimed?.transitionOffset, reclaimed?.attempt, reclaimed?.leaseOwner, reclaimed?.leaseUntil],
        [1, 3, 'worker-d', BASE + 2_600], 'a lease that expired at leaseNow is reclaimed by another owner');
      assert.equal(await h.store.completeChasmTask(bId, 'worker-c', releasedB!.attempt), false, 'the previous owner lost the task');
      assert.equal(await h.store.retryChasmTask(bId, 'worker-c', releasedB!.attempt, BASE + 900), false);

      const leasedC = await h.store.leaseChasmTask(BASE + 1_000, 1_000, 'worker-e', [11]);
      assert.equal(leasedC?.transitionOffset, 2);
      const second = advance(record);
      assert.equal(await commit(h, record, second, { completedTask: { id: leasedC!.id, leaseOwner: 'worker-x', attempt: leasedC!.attempt } }), false,
        'a transition that completes a task it does not own is rejected');
      assert.equal(await commit(h, record, second, { completedTask: { id: leasedC!.id, leaseOwner: 'worker-e', attempt: leasedC!.attempt } }), true);
      assert.deepEqual(await stateOf(), [
        '0:completed:1:-:-',
        `1:leased:3:worker-d:${BASE + 2_600}`,
        '2:completed:1:-:-',
        `3:leased:1:worker-a:${BASE + 1_100}`,
      ]);
      assert.equal(await h.store.completeChasmTask(bId, 'worker-d', reclaimed!.attempt), true);
      assert.equal(await h.store.leaseChasmTask(BASE + 10_000, 1_000, 'worker-f', [11]), undefined, 'completed tasks never lease');
    });

  test(`${backend} CHASM UpdateWithStart starts, updates, deduplicates by request ID and asks to retry on conflicts`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const record = execution(h, 'uws');
      const start = { record, nodes: [node(record, ['root'])] };
      assert.deepEqual(plain(await h.store.commitChasmUpdateWithStart({ start, requestId: 'req-start' })),
        plain({ outcome: 'started', created: true, execution: record }));
      assert.deepEqual(plain(await h.store.commitChasmUpdateWithStart({ start, requestId: 'req-start' })),
        plain({ outcome: 'deduplicated', created: false, execution: record }));
      assert.deepEqual(plain(await h.store.getChasmUpdateWithStartRequest(h.namespaceId, 'uws', ARCHETYPE, 'req-start')),
        plain(record));
      assert.equal(await h.store.getChasmUpdateWithStartRequest(h.namespaceId, 'uws', ARCHETYPE, 'req-unknown'), undefined);
      assert.equal(await h.store.getChasmUpdateWithStartRequest(h.namespaceId, 'uws', ARCHETYPE, ''), undefined);

      const second = advance(record);
      const update = { record: second, expectedTransitionCount: 1, upsertNodes: [], deleteNodePaths: [], tasks: [] };
      assert.deepEqual(plain(await h.store.commitChasmUpdateWithStart({ update, requestId: 'req-update' })),
        plain({ outcome: 'updated', created: false, execution: second }));
      assert.deepEqual(plain(await h.store.commitChasmUpdateWithStart({ update, requestId: 'req-update' })),
        plain({ outcome: 'deduplicated', created: false, execution: second }));
      assert.deepEqual(plain(await h.store.getChasmUpdateWithStartRequest(h.namespaceId, 'uws', ARCHETYPE, 'req-update')),
        plain(second));

      const competing = execution(h, 'uws');
      assert.deepEqual(await h.store.commitChasmUpdateWithStart({
        start: { record: competing, nodes: [] }, requestId: 'req-competing',
      }), { outcome: 'retry', created: false }, 'a start while a run is open asks the caller to retry as an update');
      assert.deepEqual(await h.store.commitChasmUpdateWithStart({
        update: { ...update, record: advance(record, { data: bytes('stale') }) }, requestId: 'req-stale',
      }), { outcome: 'retry', created: false }, 'a stale update asks the caller to retry');
      assert.equal(await h.store.getChasmUpdateWithStartRequest(h.namespaceId, 'uws', ARCHETYPE, 'req-stale'), undefined,
        'a retried request is not recorded');
      assert.equal(await h.store.getChasmExecution(keyOf(competing)), undefined);

      const finished = closed(second, BASE + 50);
      assert.equal(await commit(h, second, finished), true);
      assert.deepEqual(await h.store.commitChasmUpdateWithStart({
        update: { record: advance(finished), expectedTransitionCount: finished.transitionCount, upsertNodes: [], deleteNodePaths: [], tasks: [] },
        requestId: 'req-late',
      }), { outcome: 'retry', created: false }, 'an update of a closed run asks the caller to retry as a start');

      const restarted = execution(h, 'uws', { startTime: BASE + 60 });
      assert.deepEqual(plain(await h.store.commitChasmUpdateWithStart({
        start: { record: restarted, nodes: [node(restarted, ['root'])] }, requestId: 'req-restart',
      })), plain({ outcome: 'started', created: true, execution: restarted }));
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'uws', ARCHETYPE)), plain(restarted));
      assert.deepEqual(plain(await h.store.getChasmUpdateWithStartRequest(h.namespaceId, 'uws', ARCHETYPE, 'req-start')),
        plain(finished), 'an old request still resolves to the run it created');
      assert.deepEqual(plain(await h.store.commitChasmUpdateWithStart({ start, requestId: 'req-start' })),
        plain({ outcome: 'deduplicated', created: false, execution: finished }));
    });

  test(`${backend} CHASM create request IDs stay deduplicated after the run closes`, backendOptions(backend), async t => {
    const h = await harness(t, backend);
    const record = execution(h, 'dedupe');
    await create(h, record);
    const finished = await close(h, record, BASE + 10);
    const retried = execution(h, 'dedupe', { createRequestId: record.createRequestId, startTime: BASE + 20 });
    assert.equal(await h.store.createChasmExecution({ record: retried, nodes: [] }), false);
    assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'dedupe', ARCHETYPE)), plain(finished));
    const fresh = execution(h, 'dedupe', { startTime: BASE + 30 });
    assert.equal(await h.store.createChasmExecution({ record: fresh, nodes: [] }), true,
      'a new request ID starts a new run once the previous one closed');
    assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'dedupe', ARCHETYPE)), plain(fresh));
  });

  test(`${backend} CHASM create request ID of a run started by UpdateWithStart deduplicates a later plain start`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const record = execution(h, 'uws-dedupe', { createRequestId: 'start-request-1' });
      assert.equal((await h.store.commitChasmUpdateWithStart({
        start: { record, nodes: [node(record, ['root'])] }, requestId: 'uws-request-1',
      })).outcome, 'started');
      const finished = await close(h, record, BASE + 10);
      const retried = execution(h, 'uws-dedupe', { createRequestId: 'start-request-1', startTime: BASE + 20 });
      assert.equal(await h.store.createChasmExecution({ record: retried, nodes: [] }), false);
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'uws-dedupe', ARCHETYPE)), plain(finished));
    });

  test(`${backend} CHASM deletion is scheduled once, fenced by the lease owner, and removes every trace of the run`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const first = execution(h, 'cleanup', { startTime: BASE });
      await create(h, first, {
        nodes: [node(first, ['root']), node(first, ['root', 'child'])],
        tasks: [task(first, { availableAt: BASE + 5, offset: 0 })],
        visibility: { searchAttributes: { CustomKeywordField: 'gone' }, searchAttributeTypes: { CustomKeywordField: KEYWORD } },
      });
      const firstClosed = await close(h, first, BASE + 10);
      const second = execution(h, 'cleanup', { startTime: BASE + 20 });
      await create(h, second);
      const bystander = await create(h, execution(h, 'bystander'));

      assert.equal(await h.store.scheduleChasmDeletion(keyOf(second), 99, BASE + 30), false, 'an open run is not deleted');
      assert.equal(await h.store.scheduleChasmDeletion({ ...keyOf(first), runId: randomUUID() }, 99, BASE + 30), false);
      assert.equal(await h.store.scheduleChasmDeletion(keyOf(first), 99, BASE + 30), true);
      assert.equal(await h.store.scheduleChasmDeletion(keyOf(first), 99, BASE + 31), true, 'scheduling again is idempotent');
      const tasks = await h.store.listChasmTasks(keyOf(first));
      assert.deepEqual(plain(tasks.map(withoutId)), plain([
        withoutId(task(first, { availableAt: BASE + 5, offset: 0 })),
        {
          ...keyOf(first), path: [], taskTypeId: 99, kind: 'system', destination: 'chasm.delete-execution',
          scheduledTime: BASE + 30, availableAt: BASE + 30, transitionCount: 2, transitionOffset: 0,
          state: 'queued', attempt: 0, data: bytes('{}'), dataEncoding: 'json/plain',
        },
      ]));

      const deletion = await h.store.leaseChasmTask(BASE + 40, 1_000, 'deleter', [99]);
      assert.equal(deletion?.destination, 'chasm.delete-execution');
      assert.equal(await h.store.deleteChasmExecution(deletion!.id, 'intruder', deletion!.attempt, 99), false, 'only the lease owner deletes');
      assert.equal(await h.store.deleteChasmExecution(deletion!.id, 'deleter', deletion!.attempt, 98), false, 'the task type must match');
      assert.deepEqual(plain(await h.store.getChasmExecution(keyOf(first))), plain(firstClosed));
      assert.equal(await h.store.deleteChasmExecution(deletion!.id, 'deleter', deletion!.attempt, 99), true);
      assert.equal(await h.store.getChasmExecution(keyOf(first)), undefined);
      assert.equal(await h.store.getChasmExecutionWithVisibility(keyOf(first)), undefined);
      assert.deepEqual(await h.store.listChasmNodes(keyOf(first)), []);
      assert.deepEqual(await h.store.listChasmTasks(keyOf(first)), []);
      assert.equal(await h.store.deleteChasmExecution(deletion!.id, 'deleter', deletion!.attempt, 99), true, 'deleting again reports success');
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'cleanup', ARCHETYPE)), plain(second));
      assert.deepEqual(await businessIds(h, filterFor(h), 10, 0), ['cleanup', 'bystander']);

      // Deleting the only remaining (current) run leaves the business key without a current run.
      await close(h, second, BASE + 50);
      assert.equal(await h.store.scheduleChasmDeletion(keyOf(second), 99, BASE + 90), true);
      const secondDeletion = await h.store.leaseChasmTask(BASE + 90, 1_000, 'deleter', [99]);
      assert.equal(secondDeletion?.runId, second.runId);
      assert.equal(await h.store.deleteChasmExecution(secondDeletion!.id, 'deleter', secondDeletion!.attempt, 99), true);
      assert.equal(await h.store.getCurrentChasmExecution(h.namespaceId, 'cleanup', ARCHETYPE), undefined);
      assert.equal(await h.store.getChasmExecution(keyOf(second)), undefined);
      const reborn = execution(h, 'cleanup', { startTime: BASE + 100, createRequestId: first.createRequestId });
      assert.equal(await h.store.createChasmExecution({ record: reborn, nodes: [] }), true,
        'request IDs of deleted runs no longer deduplicate');
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'cleanup', ARCHETYPE)), plain(reborn));
      assert.deepEqual(await businessIds(h, filterFor(h), 10, 0), ['cleanup', 'bystander']);
      assert.deepEqual(plain(await h.store.getChasmExecution(keyOf(bystander))), plain(bystander));
    });

  test(`${backend} CHASM keeps the active run current when start times tie or move backwards`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      for (const [index, startTime] of [BASE, BASE - 1].entries()) {
        const businessId = `clock-${index}`;
        const first = await create(h, execution(h, businessId, {
          runId: 'ffffffff-ffff-4fff-8fff-ffffffffffff', startTime: BASE,
        }));
        const closedFirst = await close(h, first, BASE + 10);
        const active = await create(h, execution(h, businessId, {
          runId: '00000000-0000-4000-8000-000000000001', startTime,
        }));
        assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, businessId, ARCHETYPE)), plain(active));
        assert.deepEqual(plain(await h.store.getChasmExecutionByCreateRequest(
          h.namespaceId, businessId, ARCHETYPE, first.createRequestId,
        )), plain(closedFirst), 'a retried create resolves to its original run');
        assert.deepEqual(plain(await h.store.getChasmExecutionByCreateRequest(
          h.namespaceId, businessId, ARCHETYPE, active.createRequestId,
        )), plain(active));
        assert.equal(await h.store.getChasmExecutionByCreateRequest(h.namespaceId, businessId, ARCHETYPE, 'missing'), undefined);
        assert.equal(await h.store.createChasmExecution({ record: execution(h, businessId, { startTime: BASE + 20 }), nodes: [] }), false,
          'a second active run cannot start');
      }
    });

  test(`${backend} CHASM deleting the current run makes the newest remaining run current`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const older = await create(h, execution(h, 'repoint', { startTime: BASE }));
      const olderClosed = await close(h, older, BASE + 10);
      const newer = await create(h, execution(h, 'repoint', { startTime: BASE + 20 }));
      await close(h, newer, BASE + 30);
      assert.equal(await h.store.scheduleChasmDeletion(keyOf(newer), 99, BASE + 40), true);
      const deletion = await h.store.leaseChasmTask(BASE + 40, 1_000, 'deleter', [99]);
      assert.equal(deletion?.runId, newer.runId);
      assert.equal(await h.store.deleteChasmExecution(deletion!.id, 'deleter', deletion!.attempt, 99), true);
      assert.equal(await h.store.getChasmExecution(keyOf(newer)), undefined);
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'repoint', ARCHETYPE)), plain(olderClosed));
      const next = execution(h, 'repoint', { startTime: BASE + 50 });
      assert.equal(await h.store.createChasmExecution({ record: next, nodes: [] }), true,
        'a new run starts after the remaining run, which is closed');
      assert.deepEqual(plain(await h.store.getCurrentChasmExecution(h.namespaceId, 'repoint', ARCHETYPE)), plain(next));
    });

  test(`${backend} CHASM executions list in stable pages and filter by state, time, identity and search attributes`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      for (let index = 0; index < 7; index += 1) {
        const record = execution(h, `list-${index}`, { startTime: BASE + index * 100 });
        await create(h, record, {
          visibility: {
            searchAttributes: { CustomKeywordField: index % 3 === 0 ? 'red' : 'blue', CustomIntField: index },
            searchAttributeTypes: { CustomKeywordField: KEYWORD, CustomIntField: INT },
          },
        });
        if (index % 2 === 0) await close(h, record, BASE + index * 100 + 50);
      }
      await create(h, execution(h, 'list-other-archetype', { archetypeId: OTHER_ARCHETYPE }));
      const otherNamespace = randomUUID();
      await ensureNamespace(h.store, otherNamespace);
      await create(h, execution(h, 'list-0', { namespaceId: otherNamespace }));

      const filter = filterFor(h);
      assert.deepEqual(await businessIds(h, filter, 3, 0), ['list-6', 'list-5', 'list-4']);
      assert.deepEqual(await businessIds(h, filter, 3, 3), ['list-3', 'list-2', 'list-1']);
      assert.deepEqual(await businessIds(h, filter, 3, 6), ['list-0']);
      assert.deepEqual(await businessIds(h, filter, 3, 9), []);
      assert.equal(await h.store.countChasmExecutions(filter), 7);
      assert.equal(await h.store.countChasmExecutions({ ...filter, state: 'completed' }), 4);
      assert.deepEqual(await businessIds(h, { ...filter, state: 'running' }, 10, 0), ['list-5', 'list-3', 'list-1']);
      assert.deepEqual(await businessIds(h, { ...filter, startTimeAfter: BASE + 200, startTimeBefore: BASE + 400 }, 10, 0),
        ['list-4', 'list-3', 'list-2'], 'start time bounds are inclusive');
      assert.deepEqual(await businessIds(h, { ...filter, startTimeAfter: BASE + 200.5, startTimeBefore: BASE + 400.5 }, 10, 0),
        ['list-4', 'list-3'], 'bounds may lie between two milliseconds');
      assert.deepEqual(await businessIds(h, { ...filter, closeTimeBefore: BASE + 250 }, 10, 0), ['list-2', 'list-0']);
      assert.deepEqual(await businessIds(h, { ...filter, closeTimeAfter: BASE + 450 }, 10, 0), ['list-6', 'list-4']);
      assert.deepEqual(await businessIds(h, { ...filter, businessId: 'list-3' }, 10, 0), ['list-3']);
      const listed = (await h.store.listChasmExecutions({ ...filter, businessId: 'list-3' }, 1, 0))[0]!;
      assert.deepEqual(plain(listed.searchAttributes), { CustomKeywordField: 'red', CustomIntField: 3 });
      assert.equal(listed.memo, undefined);
      assert.deepEqual(await businessIds(h, { ...filter, runId: listed.runId }, 10, 0), ['list-3']);
      assert.equal(await h.store.countChasmExecutions({ ...filter, runId: randomUUID() }), 0);

      const byBusinessId: VisibilityOrder[] = [{ attributeName: 'BusinessId', attributeType: KEYWORD, direction: 'ASC' }];
      assert.deepEqual(await businessIds(h, { ...filter, orderBy: byBusinessId }, 4, 0), ['list-0', 'list-1', 'list-2', 'list-3']);
      assert.deepEqual(await businessIds(h, { ...filter, orderBy: byBusinessId }, 4, 4), ['list-4', 'list-5', 'list-6']);
      const byIntDesc: VisibilityOrder[] = [{ attributeName: 'CustomIntField', attributeType: INT, direction: 'DESC' }];
      assert.deepEqual(await businessIds(h, { ...filter, orderBy: byIntDesc }, 3, 1), ['list-5', 'list-4', 'list-3']);

      const red: VisibilityQueryExpression = {
        kind: 'predicate', attributeName: 'CustomKeywordField', attributeType: KEYWORD, operator: '=', values: ['red'],
      };
      assert.deepEqual(await businessIds(h, { ...filter, visibilityQuery: red }, 10, 0), ['list-6', 'list-3', 'list-0']);
      const atLeastFour: VisibilityQueryExpression = {
        kind: 'predicate', attributeName: 'CustomIntField', attributeType: INT, operator: '>=', values: [4],
      };
      assert.deepEqual(await businessIds(h, {
        ...filter, visibilityQuery: { kind: 'and', left: atLeastFour, right: { kind: 'not', expression: red } },
      }, 10, 0), ['list-5', 'list-4']);
      assert.equal(await h.store.countChasmExecutions({ ...filter, visibilityQuery: red }), 3);
      const startedAfter: VisibilityQueryExpression = { kind: 'predicate', attributeName: 'StartTime',
        attributeType: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME, operator: '>', values: [BASE + 400.5] };
      assert.deepEqual(await businessIds(h, { ...filter, visibilityQuery: startedAfter }, 10, 0), ['list-6', 'list-5']);

      await assert.rejects(h.store.listChasmExecutions(filter, 0, 0), /page size or offset is invalid/);
      await assert.rejects(h.store.listChasmExecutions(filter, 10, -1), /page size or offset is invalid/);
    });

  test(`${backend} CHASM scalar comparisons exclude missing attributes under negation`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      for (const [index, name, attributes] of [
        [0, 'red', { CustomKeywordField: 'red', CustomIntField: 1 }],
        [1, 'blue', { CustomKeywordField: 'blue', CustomIntField: 5 }],
        [2, 'missing', {}],
      ] as const) {
        await create(h, execution(h, name, { startTime: BASE + index * 100 }), {
          visibility: {
            searchAttributes: attributes,
            searchAttributeTypes: { CustomKeywordField: KEYWORD, CustomIntField: INT },
          },
        });
      }
      const keyword: VisibilityQueryExpression = {
        kind: 'predicate', attributeName: 'CustomKeywordField', attributeType: KEYWORD, operator: '=', values: ['red'],
      };
      const greater: VisibilityQueryExpression = {
        kind: 'predicate', attributeName: 'CustomIntField', attributeType: INT, operator: '>', values: [3],
      };
      const filter = filterFor(h);
      assert.deepEqual(await businessIds(h, { ...filter, visibilityQuery: { kind: 'not', expression: keyword } }, 10, 0), ['blue']);
      assert.deepEqual(await businessIds(h, { ...filter, visibilityQuery: { kind: 'not', expression: greater } }, 10, 0), ['red']);
      assert.deepEqual(await businessIds(h, {
        ...filter, visibilityQuery: { kind: 'not', expression: { kind: 'and', left: greater, right: keyword } },
      }, 10, 0), ['blue', 'red']);
    });

  test(`${backend} CHASM executions ordered by CloseTime place open runs where PostgreSQL does`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const late = await create(h, execution(h, 'close-late', { startTime: BASE + 100 }));
      await close(h, late, BASE + 300);
      await create(h, execution(h, 'close-open', { startTime: BASE + 200 }));
      const early = await create(h, execution(h, 'close-early', { startTime: BASE + 50 }));
      await close(h, early, BASE + 150);
      const order = (direction: 'ASC' | 'DESC'): ChasmExecutionFilter => filterFor(h, {
        orderBy: [{ attributeName: 'CloseTime', attributeType: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME, direction }],
      });
      assert.deepEqual(await businessIds(h, order('ASC'), 10, 0), ['close-early', 'close-late', 'close-open']);
      assert.deepEqual(await businessIds(h, order('DESC'), 10, 0), ['close-open', 'close-late', 'close-early']);
    });

  test(`${backend} CHASM retention schedules one deletion per expired run and reports only new work`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend, 86_400);
      const old = await create(h, execution(h, 'retention-old'));
      await close(h, old, BASE);
      const young = await create(h, execution(h, 'retention-young'));
      await close(h, young, BASE + 2 * DAY_MS);
      await create(h, execution(h, 'retention-open'));
      const deletionTasks = async (record: ChasmExecutionRecord): Promise<string[]> =>
        (await h.store.listChasmTasks(keyOf(record))).filter(item => item.destination === 'chasm.delete-execution')
          .map(item => `${item.taskTypeId}@${item.availableAt}`);

      const firstPass = BASE + Math.floor(1.5 * DAY_MS);
      assert.equal(await h.store.scheduleChasmRetentionDeletions(firstPass, 10, 77), 1);
      assert.deepEqual(await deletionTasks(old), [`77@${firstPass}`]);
      assert.deepEqual(await deletionTasks(young), []);
      assert.equal(await h.store.scheduleChasmRetentionDeletions(firstPass + 1, 10, 77), 0,
        'a run whose deletion is already scheduled is not scheduled (or counted) again');
      assert.equal(await h.store.scheduleChasmRetentionDeletions(BASE + 3 * DAY_MS, 10, 77), 1);
      assert.deepEqual(await deletionTasks(young), [`77@${BASE + 3 * DAY_MS}`]);
      assert.deepEqual(await deletionTasks(old), [`77@${firstPass}`]);
    });

  test(`${backend} CHASM time skipping waits for due or leased tasks and targets the next queued one`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([21], BASE, BASE + 1_000, BASE, 100), { blocked: false });
      const record = execution(h, 'skipping');
      await create(h, record, {
        tasks: [
          task(record, { availableAt: BASE + 500, offset: 0, taskTypeId: 21 }),
          task(record, { availableAt: BASE + 300, offset: 1, taskTypeId: 21 }),
          task(record, { availableAt: BASE + 100, offset: 2, taskTypeId: 22 }),
        ],
      });
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([21], BASE, BASE + 1_000, BASE, 100),
        { blocked: false, targetTime: BASE + 300 });
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([21, 22], BASE, BASE + 1_000, BASE, 100),
        { blocked: false, targetTime: BASE + 100 });
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([21], BASE, BASE + 200, BASE, 100), { blocked: false },
        'tasks after the target time are ignored');
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([21], BASE + 300, BASE + 1_000, BASE + 300, 100),
        { blocked: true }, 'a due task blocks skipping');
      const leased = await h.store.leaseChasmTask(BASE + 300, 100, 'skipper', [21]);
      assert.equal(leased?.availableAt, BASE + 300);
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([21], BASE + 301, BASE + 1_000, BASE + 301, 100),
        { blocked: true }, 'a leased task blocks skipping');
      assert.equal(await h.store.completeChasmTask(leased!.id, 'skipper', leased!.attempt), true);
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([21], BASE + 301, BASE + 1_000, BASE + 301, 100),
        { blocked: false, targetTime: BASE + 500 });
      await assert.rejects(Promise.resolve().then(() => h.store.getChasmTimeSkippingTarget([21], BASE + 10, BASE, BASE, 100)),
        /time-skipping request is invalid/);
    });

  test(`${backend} CHASM time skipping stays blocked while a task holds a renewed lease`,
    backendOptions(backend), async t => {
      const h = await harness(t, backend);
      const record = execution(h, 'long-lease');
      await create(h, record, { tasks: [task(record, { availableAt: BASE + 100, offset: 0, taskTypeId: 31 })] });
      const leased = await h.store.leaseChasmTask(BASE + 100, 100, 'heartbeater', [31]);
      assert.equal(await h.store.renewChasmTaskLease(leased!.id, 'heartbeater', leased!.attempt, BASE + 150, BASE + 100_000), true);
      assert.deepEqual(await h.store.getChasmTimeSkippingTarget([31], BASE + 300, BASE + 2_000, BASE + 300, 100),
        { blocked: true });
    });
}

// ---------------------------------------------------------------------------------------------
// Cassandra-only behaviour: CassandraChasmStore driven directly with explicit range IDs.
// ---------------------------------------------------------------------------------------------

interface DirectCassandra {
  fake: FakeCassandraConnection;
  runtime: CassandraPrimaryHistoryRuntime;
  chasm: CassandraChasmStore;
  namespaceId: string;
  shardCount: number;
  rangeId(record: Pick<ChasmExecutionRecord, 'historyShardId'>): Promise<bigint>;
}

async function directCassandra(context: TestContext, shardCount = 2): Promise<DirectCassandra> {
  const { fake, runtime } = await openCassandraRuntime(context, shardCount);
  const namespaceId = randomUUID();
  await ensureNamespace(runtime, namespaceId);
  const chasm = new CassandraChasmStore(fake.connection, () => shardCount, new CassandraHistoryTaskIdAllocator(fake.connection));
  return {
    fake, runtime, chasm, namespaceId, shardCount,
    async rangeId(record) {
      const rangeId = await runtime.shardCoordinator.ownedShardRangeId(record.historyShardId);
      assert.ok(rangeId !== undefined, 'the test owns every shard');
      return rangeId;
    },
  };
}

/** Every `executions` row that belongs to the CHASM business key (any row type, any run). */
function businessRows(fake: FakeCassandraConnection, namespaceId: string, archetypeId: number, businessId: string): string[] {
  const encoded = `__ts_chasm__:${archetypeId.toString().padStart(10, '0')}:${Buffer.from(businessId).toString('base64url')}`;
  return fake.dump('executions')
    .filter(row => String(row.namespace_id) === namespaceId && String(row.workflow_id).startsWith(encoded))
    .map(row => `${String(row.type)}:${String(row.workflow_id).slice(encoded.length)}:${String(row.run_id)}:${String(row.task_id)}`)
    .sort();
}

function taskRowCount(fake: FakeCassandraConnection): number {
  return fake.dump('executions').filter(row => Number(row.type) === CassandraRowType.chasmTaskId).length;
}

const chasmRowTypes = {
  execution: CassandraRowType.chasmExecution,
  current: CassandraRowType.chasmCurrentExecution,
  taskId: CassandraRowType.chasmTaskId,
  taskExecution: CassandraRowType.chasmTaskExecution,
  taskDispatch: CassandraRowType.chasmTaskDispatch,
  updateRequest: CassandraRowType.chasmUpdateRequest,
  deletionIndex: CassandraRowType.chasmDeletionIndex,
  retention: CassandraRowType.chasmRetention,
  createRequest: CassandraRowType.chasmCreateRequest,
} as const;

/** Number of `executions` rows of each CHASM row type (tests using it hold a single business key). */
function chasmRowCounts(fake: FakeCassandraConnection): Record<keyof typeof chasmRowTypes, number> {
  const rows = fake.dump('executions');
  return Object.fromEntries(Object.entries(chasmRowTypes).map(([name, type]) =>
    [name, rows.filter(row => Number(row.type) === type).length])) as Record<keyof typeof chasmRowTypes, number>;
}

const noChasmRows = {
  execution: 0, current: 0, taskId: 0, taskExecution: 0, taskDispatch: 0,
  updateRequest: 0, deletionIndex: 0, retention: 0, createRequest: 0,
};

function failBatchContaining(fake: FakeCassandraConnection, pattern: RegExp, times = 1): { remaining(): number } {
  let remaining = times;
  fake.beforeExecute = query => {
    const match = /^BATCH#(\d+)$/.exec(query);
    if (!match || remaining === 0) return;
    const statements = fake.statements.filter(record => record.batch === Number(match[1]));
    if (statements.some(record => pattern.test(record.query))) {
      remaining -= 1;
      throw new Error('simulated Cassandra crash');
    }
  };
  return { remaining: () => remaining };
}

test('Cassandra CHASM writes are fenced by the shard range ID', async t => {
  const c = await directCassandra(t);
  const record = execution(c, 'fenced');
  const rangeId = await c.rangeId(record);
  await assert.rejects(c.chasm.createChasmExecution({ record, nodes: [node(record, ['root'])] }, rangeId - 1n),
    HistoryShardOwnershipLostError);
  assert.equal(await c.chasm.getChasmExecution(keyOf(record)), undefined, 'the fenced create wrote nothing');
  assert.equal(await c.chasm.createChasmExecution({
    record, nodes: [node(record, ['root'])], tasks: [task(record, { availableAt: BASE, offset: 0 })],
  }, rangeId), true);
  await assert.rejects(c.chasm.commitChasmTransition({
    record: advance(record), expectedTransitionCount: 1, upsertNodes: [], deleteNodePaths: [], tasks: [],
  }, rangeId + 5n), HistoryShardOwnershipLostError);
  const leased = await c.chasm.leaseChasmTask(BASE, 1_000, 'owner', [11], record.historyShardId, rangeId,
    runWithoutNamespaceLock);
  assert.ok(leased);
  await assert.rejects(c.chasm.completeChasmTask(leased.id, 'owner', leased.attempt, rangeId - 1n), HistoryShardOwnershipLostError);
  assert.equal((await c.chasm.listChasmTasks(keyOf(record)))[0]!.state, 'leased');
  assert.equal(await c.chasm.completeChasmTask(leased.id, 'owner', leased.attempt, rangeId), true);
  assert.deepEqual(c.fake.flags.filter(flag => flag.startsWith('LWT_DEFAULT') || flag.startsWith('MIXED')), []);
});

test('Cassandra CHASM task locators resolve to their shard and reject malformed IDs', async t => {
  const c = await directCassandra(t);
  const record = execution(c, 'locators');
  await c.chasm.createChasmExecution({
    record, nodes: [], tasks: [task(record, { availableAt: BASE, offset: 0 })],
  }, await c.rangeId(record));
  const [stored] = await c.chasm.listChasmTasks(keyOf(record));
  assert.deepEqual(await c.chasm.getChasmTaskIdentity(stored!.id), { namespaceId: c.namespaceId, historyShardId: record.historyShardId });
  const encodedId = stored!.id.split(':')[2]!;
  for (const malformed of [
    'not-a-locator',
    `chasm:0:${encodedId}`,
    `chasm:${c.shardCount + 1}:${encodedId}`,
    `chasm:${record.historyShardId}:${Buffer.from('0').toString('base64url')}`,
    `chasm:${record.historyShardId}:${Buffer.from('12x').toString('base64url')}`,
    `chasm:${record.historyShardId}:${Buffer.from('999999').toString('base64url')}`,
  ]) {
    assert.equal(await c.chasm.getChasmTaskIdentity(malformed), undefined, malformed);
    assert.equal(await c.chasm.completeChasmTask(malformed, 'owner', 1, 1n), false, malformed);
  }
  await assert.rejects(c.chasm.renewChasmTaskLease('not-a-locator', 'owner', 1, BASE, BASE + 1, 1n), /lease renewal is invalid/);
  await assert.rejects(c.chasm.retryChasmTask('not-a-locator', 'owner', 1, BASE, 1n), /retry request is invalid/);
  assert.equal(await c.chasm.deleteChasmExecution('not-a-locator', 'owner', 1, 99, 1n, async () => undefined), false);
});

test('Cassandra CHASM retention index lists closed runs per shard in close-time order up to a limit', async t => {
  const c = await directCassandra(t, 1);
  const closeTimes = [BASE + 300, BASE + 100, BASE + 200, BASE + 400];
  for (const [index, closeTime] of closeTimes.entries()) {
    const record = execution(c, `retained-${index}`);
    const rangeId = await c.rangeId(record);
    assert.equal(await c.chasm.createChasmExecution({ record, nodes: [] }, rangeId), true);
    assert.equal(await c.chasm.commitChasmTransition({
      record: closed(record, closeTime, index === 3 ? 'failed' : 'completed'),
      expectedTransitionCount: 1, upsertNodes: [], deleteNodePaths: [], tasks: [],
    }, rangeId), true);
  }
  await c.chasm.createChasmExecution({ record: execution(c, 'still-open'), nodes: [] }, await c.rangeId({ historyShardId: 1 }));
  const listed = async (before: number, limit: number): Promise<string[]> =>
    (await c.chasm.listClosedExecutions(1, c.namespaceId, before, limit)).map(item => `${item.businessId}@${item.closeTime}`);
  assert.deepEqual(await listed(BASE + 1_000, 10),
    ['retained-1@' + (BASE + 100), 'retained-2@' + (BASE + 200), 'retained-0@' + (BASE + 300), 'retained-3@' + (BASE + 400)]);
  assert.deepEqual(await listed(BASE + 200, 10), ['retained-1@' + (BASE + 100), 'retained-2@' + (BASE + 200)],
    'the close-time bound is inclusive');
  assert.deepEqual(await listed(BASE + 1_000, 2), ['retained-1@' + (BASE + 100), 'retained-2@' + (BASE + 200)]);
  assert.deepEqual(await c.chasm.listClosedExecutions(1, randomUUID(), BASE + 1_000, 10), []);
  await assert.rejects(c.chasm.listClosedExecutions(0, c.namespaceId, BASE, 10), /retention scan is invalid/);
  await assert.rejects(c.chasm.listClosedExecutions(1, c.namespaceId, BASE, 1_001), /retention scan is invalid/);
});

test('Cassandra CHASM replication snapshots round-trip a business key onto another cluster', async t => {
  const source = await directCassandra(t, 2);
  const businessId = 'replicated';
  const first = execution(source, businessId, { startTime: BASE });
  const firstRange = await source.rangeId(first);
  assert.equal((await source.chasm.commitChasmUpdateWithStart({
    start: {
      record: first, nodes: [node(first, ['root'])],
      visibility: { searchAttributes: { CustomKeywordField: 'v1' }, searchAttributeTypes: { CustomKeywordField: KEYWORD } },
    },
    requestId: 'req-1',
  }, firstRange)).outcome, 'started');
  const firstClosed = closed(first, BASE + 10);
  assert.equal(await source.chasm.commitChasmTransition({
    record: firstClosed, expectedTransitionCount: 1, upsertNodes: [], deleteNodePaths: [], tasks: [],
  }, firstRange), true);
  const second = execution(source, businessId, { startTime: BASE + 20 });
  assert.equal(await source.chasm.createChasmExecution({
    record: second,
    nodes: [node(second, ['root']), node(second, ['root', 'child'])],
    tasks: [task(second, { availableAt: BASE + 30, offset: 0 }), task(second, { availableAt: BASE + 40, offset: 1 })],
  }, firstRange), true);
  const leased = await source.chasm.leaseChasmTask(BASE + 30, 1_000, 'owner', [11], second.historyShardId, firstRange,
    runWithoutNamespaceLock);
  assert.equal(leased?.transitionOffset, 0);
  const other = execution(source, 'another', { archetypeId: OTHER_ARCHETYPE });
  assert.equal(await source.chasm.createChasmExecution({ record: other, nodes: [] }, await source.rangeId(other)), true);

  assert.deepEqual(await source.chasm.listNamespaceBusinessKeys(source.namespaceId), [
    { businessId, archetypeId: ARCHETYPE }, { businessId: 'another', archetypeId: OTHER_ARCHETYPE },
  ]);
  const snapshot = await source.chasm.buildReplicationSnapshot(source.namespaceId, businessId, ARCHETYPE);
  assert.deepEqual(snapshot.executions.map(entry => [entry.record.runId, entry.current, entry.record.transitionCount]),
    [[first.runId, false, 2], [second.runId, true, 1]], 'runs are ordered by start time and only the newest is current');
  assert.deepEqual(snapshot.executions[0]!.updateRequests.map(request => [request.requestId, request.runId, request.created]),
    [['req-1', first.runId, true]]);
  assert.deepEqual(snapshot.executions[1]!.tasks.map(item => [item.transitionOffset, item.state, item.leaseOwner]),
    [[0, 'queued', undefined], [1, 'queued', undefined]], 'leases are not replicated');
  assert.deepEqual(plain(snapshot.executions[0]!.visibility),
    plain({ searchAttributes: { CustomKeywordField: 'v1' }, searchAttributeTypes: { CustomKeywordField: KEYWORD } }));
  const namespaceSnapshot = await source.chasm.listNamespaceReplicationSnapshot(source.namespaceId);
  assert.equal(namespaceSnapshot.executions.length, 3);

  const target = await directCassandra(t, 2);
  // The target cluster knows the namespace under the same ID, as namespace replication guarantees.
  await ensureNamespace(target.runtime, source.namespaceId);
  const targetRange = await target.rangeId(first);
  assert.equal(await target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE, snapshot,
    targetRange), true);
  const replicated = await target.chasm.buildReplicationSnapshot(source.namespaceId, businessId, ARCHETYPE);
  const comparable = (value: ChasmNamespaceReplicationSnapshot): unknown => plain(value.executions.map(entry => ({
    ...entry, tasks: entry.tasks.map(withoutId),
  })));
  assert.deepEqual(comparable(replicated), comparable(snapshot));
  assert.deepEqual(plain(await target.chasm.getCurrentChasmExecution(source.namespaceId, businessId, ARCHETYPE)), plain(second));
  assert.deepEqual(plain(await target.chasm.getChasmUpdateWithStartRequest(source.namespaceId, businessId, ARCHETYPE, 'req-1')),
    plain(firstClosed));

  // Replaying the same snapshot is idempotent; a snapshot without the closed run deletes it.
  assert.equal(await target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE, snapshot,
    targetRange), true);
  assert.deepEqual(comparable(await target.chasm.buildReplicationSnapshot(source.namespaceId, businessId, ARCHETYPE)),
    comparable(snapshot));
  const onlyCurrent = { executions: snapshot.executions.slice(1) };
  assert.equal(await target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE, onlyCurrent,
    targetRange), true);
  assert.equal(await target.chasm.getChasmExecution(keyOf(first)), undefined);
  assert.equal(await target.chasm.getChasmUpdateWithStartRequest(source.namespaceId, businessId, ARCHETYPE, 'req-1'), undefined);
  assert.equal((await target.chasm.listChasmTasks(keyOf(second))).length, 2);

  // An empty snapshot removes the business key entirely.
  assert.equal(await target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE,
    { executions: [] }, targetRange), true);
  assert.equal(await target.chasm.getCurrentChasmExecution(source.namespaceId, businessId, ARCHETYPE), undefined);
  assert.deepEqual(businessRows(target.fake, source.namespaceId, ARCHETYPE, businessId), []);
  assert.deepEqual(chasmRowCounts(target.fake), noChasmRows, 'no execution, task, index or request rows remain');

  await assert.rejects(target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE, {
    executions: [snapshot.executions[1]!, snapshot.executions[1]!],
  }, targetRange), /inconsistent or duplicated/);
  await assert.rejects(target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE, {
    executions: snapshot.executions.map(entry => ({ ...entry, current: true })),
  }, targetRange), /multiple current runs/);
});

test('Cassandra CHASM transition that crashes before its batch commits leaves the run unchanged and retries cleanly', async t => {
  const c = await directCassandra(t, 1);
  const record = execution(c, 'crash-commit');
  const rangeId = await c.rangeId(record);
  assert.equal(await c.chasm.createChasmExecution({ record, nodes: [node(record, ['root'])] }, rangeId), true);
  const before = chasmRowCounts(c.fake);
  assert.deepEqual(before, { ...noChasmRows, execution: 1, current: 1, createRequest: 1 });
  const next = advance(record);
  const input = {
    record: next, expectedTransitionCount: 1, upsertNodes: [node(next, ['root', 'child'])], deleteNodePaths: [],
    tasks: [task(next, { availableAt: BASE, offset: 0 }), task(next, { availableAt: BASE + 1, offset: 1 })],
  };
  const injected = failBatchContaining(c.fake, /chasm|IF db_record_version|SET execution = /i);
  await assert.rejects(c.chasm.commitChasmTransition(input, rangeId), /simulated Cassandra crash/);
  assert.equal(injected.remaining(), 0);
  c.fake.beforeExecute = undefined;
  assert.deepEqual(chasmRowCounts(c.fake), before, 'no partial rows were written');
  assert.deepEqual(plain(await c.chasm.getChasmExecution(keyOf(record))), plain(record));

  assert.equal(await c.chasm.commitChasmTransition(input, rangeId), true, 'the retried transition applies');
  assert.deepEqual(plain(await c.chasm.getChasmExecution(keyOf(record))), plain(next));
  assert.deepEqual((await c.chasm.listChasmTasks(keyOf(record))).map(item => item.transitionOffset), [0, 1]);
  assert.deepEqual(chasmRowCounts(c.fake), { ...before, taskId: 2, taskExecution: 2, taskDispatch: 2 },
    'exactly the retried tasks exist');
  assert.equal(await c.chasm.commitChasmTransition(input, rangeId), false, 'replaying the same transition is rejected');
});

test('Cassandra CHASM deletion that crashes mid-batch keeps the run and its lease, and the retry removes everything', async t => {
  const c = await directCassandra(t, 1);
  const record = execution(c, 'crash-delete');
  const rangeId = await c.rangeId(record);
  assert.equal(await c.chasm.commitChasmUpdateWithStart({
    start: {
      record, nodes: [node(record, ['root'])], tasks: [task(record, { availableAt: BASE, offset: 0 })],
      visibility: { searchAttributes: {}, searchAttributeTypes: {} },
    },
    requestId: 'crash-request',
  }, rangeId).then(result => result.outcome), 'started');
  const finished = closed(record, BASE + 10);
  assert.equal(await c.chasm.commitChasmTransition({
    record: finished, expectedTransitionCount: 1, upsertNodes: [], deleteNodePaths: [], tasks: [],
  }, rangeId), true);
  assert.equal(await c.chasm.scheduleChasmDeletion(keyOf(record), 99, BASE + 20, rangeId), true);
  const deletion = await c.chasm.leaseChasmTask(BASE + 20, 60_000, 'deleter', [99], 1, rangeId,
    runWithoutNamespaceLock);
  assert.equal(deletion?.destination, 'chasm.delete-execution');
  const before = chasmRowCounts(c.fake);
  // UpdateWithStart records both its update request and the run's create request ID.
  assert.deepEqual(before, {
    execution: 1, current: 1, taskId: 2, taskExecution: 2, taskDispatch: 2,
    updateRequest: 1, deletionIndex: 1, retention: 1, createRequest: 1,
  });

  failBatchContaining(c.fake, /IF db_record_version = \?/);
  await assert.rejects(c.chasm.deleteChasmExecution(deletion!.id, 'deleter', deletion!.attempt, 99, rangeId, async () => undefined),
    /simulated Cassandra crash/);
  c.fake.beforeExecute = undefined;
  assert.deepEqual(chasmRowCounts(c.fake), before, 'the failed batch deleted nothing');
  assert.deepEqual(plain(await c.chasm.getChasmExecution(keyOf(record))), plain(finished));
  const stillLeased = (await c.chasm.listChasmTasks(keyOf(record))).find(item => item.id === deletion!.id);
  assert.deepEqual([stillLeased?.state, stillLeased?.leaseOwner], ['leased', 'deleter']);

  assert.equal(await c.chasm.deleteChasmExecution(deletion!.id, 'deleter', deletion!.attempt, 99, rangeId, async () => undefined), true);
  assert.deepEqual(chasmRowCounts(c.fake), noChasmRows, 'every CHASM row of the run is gone');
  assert.deepEqual(businessRows(c.fake, c.namespaceId, ARCHETYPE, 'crash-delete'), []);
  assert.equal(await c.chasm.getChasmUpdateWithStartRequest(c.namespaceId, 'crash-delete', ARCHETYPE, 'crash-request'), undefined);
  assert.deepEqual(await c.chasm.listClosedExecutions(1, c.namespaceId, BASE + 1_000, 10), []);
  assert.equal(await c.chasm.deleteChasmExecution(deletion!.id, 'deleter', deletion!.attempt, 99, rangeId, async () => undefined), true,
    'a caller that crashed after the delete committed sees success on retry');
});

test('Cassandra CHASM replication replace that crashes part-way converges when the snapshot is applied again', async t => {
  const source = await directCassandra(t, 1);
  const businessId = 'crash-replicate';
  const runs: ChasmExecutionRecord[] = [];
  for (let index = 0; index < 3; index += 1) {
    const record = execution(source, businessId, { startTime: BASE + index * 100 });
    const rangeId = await source.rangeId(record);
    assert.equal(await source.chasm.createChasmExecution({
      record, nodes: [node(record, ['root'])], tasks: [task(record, { availableAt: BASE + index, offset: 0 })],
    }, rangeId), true);
    if (index < 2) {
      assert.equal(await source.chasm.commitChasmTransition({
        record: closed(record, BASE + index * 100 + 50), expectedTransitionCount: 1, upsertNodes: [], deleteNodePaths: [], tasks: [],
      }, rangeId), true);
    }
    runs.push(record);
  }
  const snapshot = await source.chasm.buildReplicationSnapshot(source.namespaceId, businessId, ARCHETYPE);
  assert.equal(snapshot.executions.length, 3);

  const target = await directCassandra(t, 1);
  await ensureNamespace(target.runtime, source.namespaceId);
  const rangeId = await target.rangeId(runs[0]!);
  let batches = 0;
  target.fake.beforeExecute = query => {
    if (query.startsWith('BATCH#') && ++batches === 2) throw new Error('simulated Cassandra crash');
  };
  await assert.rejects(target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE, snapshot, rangeId),
    /simulated Cassandra crash/);
  target.fake.beforeExecute = undefined;
  const partial = await target.chasm.buildReplicationSnapshot(source.namespaceId, businessId, ARCHETYPE);
  assert.equal(partial.executions.length, 1, 'only the first run was applied before the crash');

  assert.equal(await target.chasm.replaceReplicatedBusinessSnapshot(source.namespaceId, businessId, ARCHETYPE, snapshot, rangeId), true);
  const comparable = (value: ChasmNamespaceReplicationSnapshot): unknown => plain(value.executions.map(entry => ({
    ...entry, tasks: entry.tasks.map(withoutId),
  })));
  assert.deepEqual(comparable(await target.chasm.buildReplicationSnapshot(source.namespaceId, businessId, ARCHETYPE)),
    comparable(snapshot));
  assert.equal(taskRowCount(target.fake), 3, 'the re-applied runs did not leave orphaned task rows');
});
