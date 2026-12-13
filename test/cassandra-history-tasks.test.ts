import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { CassandraHistoryTaskStore, type CassandraHistoryTaskInput } from '../src/persistence/cassandra-history-tasks.js';
import { encodeCassandraWorkflowStartTask } from '../src/persistence/cassandra-history-task-codec.js';
import { createFakeHistoryRuntime } from './support/cassandra-fake.js';

function transferTask(taskId: bigint, key: { namespaceId: string; workflowId: string; runId: string }): CassandraHistoryTaskInput {
  return encodeCassandraWorkflowStartTask(
    { ...key, kind: 'workflow', taskQueue: 'q', scheduledEventId: 2 }, taskId, 0n, 0,
  );
}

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
