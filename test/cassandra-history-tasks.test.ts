import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { WorkflowHistoryConflictError } from '../src/domain.js';
import { CassandraHistoryTaskLeaseStore } from '../src/persistence/cassandra-history-task-leases.js';
import { CassandraHistoryTaskStore, type CassandraHistoryTaskInput } from '../src/persistence/cassandra-history-tasks.js';
import { encodeCassandraWorkflowStartTask } from '../src/persistence/cassandra-history-task-codec.js';
import { createFakeHistoryRuntime } from './support/cassandra-fake.js';
import { markerEvent, newNamespace, workflowKey, workflowStart } from './support/history-contract-fixtures.js';

function transferTask(taskId: bigint, key: { namespaceId: string; workflowId: string; runId: string }): CassandraHistoryTaskInput {
  return encodeCassandraWorkflowStartTask(
    { ...key, kind: 'workflow', taskQueue: 'q', scheduledEventId: 2 }, taskId, 0n, 0,
  );
}

test('a child-close task can append to its parent and completes the child-owned lease', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const namespace = await runtime.ensureNamespace({
      id: randomUUID(), name: `child-close-${randomUUID()}`, description: '', ownerEmail: '',
      retentionSeconds: 86_400, createdAt: Date.now(),
    });
    const parent = { namespaceId: namespace.id, workflowId: 'parent', runId: randomUUID() };
    const child = { namespaceId: namespace.id, workflowId: 'child', runId: randomUUID() };
    assert.equal(await runtime.startWorkflow(workflowStart(parent, { scheduleWorkflowTask: true })), true);
    assert.equal(await runtime.startWorkflow(workflowStart(child, { scheduleWorkflowTask: true })), true);
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const tasks = new CassandraHistoryTaskStore(fake.connection);
    await tasks.addTasks(1, rangeId, [encodeCassandraWorkflowStartTask({
      ...child, kind: 'child-close', taskQueue: '', scheduledEventId: 1,
    }, 5n, 0n, Date.now())]);

    let completed = false;
    const result = await runtime.processInternalTransferTasks(Date.now(), async task => {
      assert.equal(task.kind, 'child-close');
      completed = await runtime.completeTaskAndAppendHistory(task.taskToken, parent, [markerEvent(3)], { taskKey: child });
    }, 10);
    assert.equal(result.failures, 0);
    assert.equal(completed, true);
    assert.equal((await runtime.listHistory(parent)).length, 3);
    assert.deepEqual(await runtime.listHistoryTasks({ shardId: 1, taskKinds: ['child-close'], useFireTime: false, limit: 10 }), []);
  } finally {
    await runtime.close();
  }
});

test('Cassandra rejects a stale activity decision before appending speculative events', async t => {
  const { runtime } = await createFakeHistoryRuntime();
  t.after(() => runtime.close());
  const namespace = await runtime.ensureNamespace(newNamespace());
  const key = workflowKey(namespace.id, 'activity-condition');
  await runtime.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true }));
  const before = await runtime.getWorkflow(key);
  assert.ok(before);
  await runtime.setActivityExecutionState({
    ...key, scheduledEventId: 2, attempt: 1, state: 'started', requestId: 'worker-start', startedAt: Date.now(),
  });
  await assert.rejects(runtime.completeSpeculativeWorkflowTaskAndAppendHistory(key, [markerEvent(3)], {
    activityCondition: { ...before, attempts: new Map([[2, undefined]]) },
  }), WorkflowHistoryConflictError);
  assert.equal((await runtime.listHistory(key)).length, 2);
});

test('Cassandra History task lease reads keep blob payloads as Buffers', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const key = { namespaceId: randomUUID(), workflowId: 'timer-lease', runId: randomUUID() };
    const leases = new CassandraHistoryTaskLeaseStore(fake.connection);
    const tasks = new CassandraHistoryTaskStore(fake.connection);
    const taskTime = Date.now();
    const taskInput = encodeCassandraWorkflowStartTask({
      ...key, kind: 'timer', taskQueue: '', scheduledEventId: 2, availableAt: taskTime,
    }, 5n, 0n, taskTime);
    await tasks.addTasks(1, rangeId, [taskInput]);
    const task = await tasks.getTaskById(1, 'timer', taskInput.taskId, taskTime);
    assert.ok(task);
    const lease = await leases.lease(task, 'timer-worker', 30_000, taskTime, rangeId);

    assert.ok(lease);
    const stored = await leases.getByToken(lease.taskToken);
    assert.ok(stored);
    assert.ok(Buffer.isBuffer(stored.payload));
  } finally {
    await runtime.close();
  }
});

test('Cassandra internal transfer processing leases child-start tasks and dispatches a completable task', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const namespaceId = randomUUID();
    await runtime.ensureNamespace({
      id: namespaceId, name: 'internal-transfer', description: '', ownerEmail: '',
      retentionSeconds: 86_400, createdAt: Date.now(),
    });
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const taskKey = { namespaceId, workflowId: 'parent', runId: randomUUID() };
    const tasks = new CassandraHistoryTaskStore(fake.connection);
    await tasks.addTasks(1, rangeId, [encodeCassandraWorkflowStartTask({
      ...taskKey, kind: 'child-start', taskQueue: '', scheduledEventId: 5,
    }, 5n, 0n, Date.now())]);

    const dispatched: Array<{ taskToken: string; kind: string; scheduledEventId: number }> = [];
    const result = await runtime.processInternalTransferTasks(Date.now(), async task => {
      dispatched.push({ taskToken: task.taskToken, kind: task.kind, scheduledEventId: task.scheduledEventId });
      await runtime.completeTask(task.taskToken);
    }, 10);

    assert.equal(result.processed, 1);
    assert.equal(result.failures, 0);
    assert.equal(dispatched.length, 1);
    assert.equal(dispatched[0]?.kind, 'child-start');
    assert.equal(dispatched[0]?.scheduledEventId, 5);
    assert.deepEqual(await runtime.listHistoryTasks({
      shardId: 1, taskKinds: ['child-start'], useFireTime: false, limit: 10,
    }), []);
  } finally {
    await runtime.close();
  }
});

test('Cassandra timer processing leases timer tasks and dispatches a completable task', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const namespaceId = randomUUID();
    await runtime.ensureNamespace({
      id: namespaceId, name: 'timer-processing', description: '', ownerEmail: '',
      retentionSeconds: 86_400, createdAt: Date.now(),
    });
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const taskKey = { namespaceId, workflowId: 'timer', runId: randomUUID() };
    const tasks = new CassandraHistoryTaskStore(fake.connection);
    await tasks.addTasks(1, rangeId, [encodeCassandraWorkflowStartTask({
      ...taskKey, kind: 'timer', taskQueue: '', scheduledEventId: 9, availableAt: Date.now() - 1_000,
    }, 6n, 0n, Date.now())]);

    const dispatched: Array<{ taskToken: string; kind: string; scheduledEventId: number }> = [];
    const result = await runtime.processTimerTasks(Date.now(), async task => {
      dispatched.push({ taskToken: task.taskToken, kind: task.kind, scheduledEventId: task.scheduledEventId });
      await runtime.completeTask(task.taskToken);
    }, 10);

    assert.equal(result.processed, 1);
    assert.equal(result.failures, 0);
    assert.equal(dispatched.length, 1);
    assert.equal(dispatched[0]?.kind, 'timer');
    assert.equal(dispatched[0]?.scheduledEventId, 9);
    assert.deepEqual(await runtime.listHistoryTasks({
      shardId: 1, taskKinds: ['timer'], useFireTime: true, limit: 10,
    }), []);
  } finally {
    await runtime.close();
  }
});

test('Cassandra getTasksForWorkflow reads task payloads by key instead of scanning the shard queue', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const store = new CassandraHistoryTaskStore(fake.connection);
    const target = { namespaceId: randomUUID(), workflowId: 'target', runId: randomUUID() };
    const other = { namespaceId: randomUUID(), workflowId: 'other', runId: randomUUID() };
    const tasks: CassandraHistoryTaskInput[] = [];
    for (let id = 1n; id <= 40n; id++) tasks.push(transferTask(1_000n + id, other));
    tasks.push(transferTask(2_001n, target), transferTask(2_002n, target));
    tasks.push({
      kind: 'timer', taskId: 2_003n, payload: Buffer.from('timer'), encoding: 'proto3', visibilityTimeMs: 5_000,
      lookup: { ...target, taskKind: 'timer', scheduledEventId: 9, attempt: 0 },
    });
    for (let offset = 0; offset < tasks.length; offset += 10) {
      await store.addTasks(1, rangeId, tasks.slice(offset, offset + 10));
    }

    const mark = fake.statements.length;
    const found = await store.getTasksForWorkflow(1, target);
    const expected = new Map(tasks.map(task => [task.taskId, Buffer.from(task.payload).toString('hex')]));
    assert.deepEqual(found.map(task => [task.kind, task.taskId]).sort(), [
      ['timer', 2_003n], ['transfer', 2_001n], ['transfer', 2_002n],
    ]);
    for (const task of found) assert.equal(Buffer.from(task.payload).toString('hex'), expected.get(task.taskId));
    const reads = fake.statementsSince(mark).filter(record => /FROM executions/.test(record.query));
    assert.ok(reads.length > 0);
    for (const read of reads) {
      assert.match(read.query, /visibility_ts = \?/, 'every read is restricted to the exact visibility time');
      assert.ok(read.parameters.includes(target.workflowId) || /task_id IN \?/.test(read.query),
        'payload reads address task rows by task ID');
    }
    const payloadReads = reads.filter(read => /task_id IN \?/.test(read.query));
    assert.deepEqual(payloadReads.map(read => (read.parameters.at(-1) as bigint[]).length).sort(), [1, 2]);
  } finally {
    await runtime.close();
  }
});

test('Cassandra History task page tokens round-trip the driver paging state', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const store = new CassandraHistoryTaskStore(fake.connection);
    const key = { namespaceId: randomUUID(), workflowId: 'paged', runId: randomUUID() };
    const tasks = Array.from({ length: 25 }, (_, index) => transferTask(BigInt(index + 1), key));
    await store.addTasks(1, rangeId, tasks.slice(0, 12));
    await store.addTasks(1, rangeId, tasks.slice(12));
    const seen: bigint[] = [];
    let nextPageToken: string | undefined;
    do {
      const page = await store.getTasks({
        shardId: 1, kind: 'transfer', minimumTaskId: 1n, maximumTaskId: 1_000n, pageSize: 10,
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      seen.push(...page.tasks.map(task => task.taskId));
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
    assert.deepEqual(seen, tasks.map(task => task.taskId));
  } finally {
    await runtime.close();
  }
});

test('Cassandra transfer task loop logs a structured error for a failing task and keeps going', async t => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const rangeId = (await runtime.shardCoordinator.ownedShardRangeId(1))!;
    const store = new CassandraHistoryTaskStore(fake.connection);
    const key = { namespaceId: randomUUID(), workflowId: 'broken', runId: randomUUID() };
    // The payload encodes task ID 5 but the row is stored as task ID 6: the loop rejects it.
    await store.addTasks(1, rangeId, [{ ...transferTask(5n, key), taskId: 6n }]);
    const logged: string[] = [];
    t.mock.method(console, 'error', (line: string) => { logged.push(line); });
    const result = await runtime.processTransferTasks(Date.now(), async () => undefined, 10);
    assert.equal(result.failures, 1);
    const entries = logged.map(line => JSON.parse(line) as Record<string, unknown>)
      .filter(entry => entry.component === 'cassandra-history-task-processor');
    assert.equal(entries.length, 1);
    assert.equal(entries[0]!.queue, 'transfer');
    assert.equal(entries[0]!.phase, 'decode');
    assert.equal(entries[0]!.taskId, '6');
    assert.equal(entries[0]!.shardId, 1);
  } finally {
    await runtime.close();
  }
});
