import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { CassandraMatchingTaskStore } from '../src/matching/cassandra-matching-task-store.js';
import { matchingFairCandidates, matchingFairnessCandidatePageSize, type MatchingTaskCandidateCursor,
  type MatchingTaskCandidatePage } from '../src/matching/matching-task-store.js';
import { matchingTaskQueuePartitionCount } from '../src/matching/task-queue-partitions.js';
import type { CassandraConnectionConfig } from '../src/persistence/cassandra.js';
import { temporal } from '../src/temporal-proto.js';
import { matchingTaskIdInPartition, matchingTaskSnapshot } from './support/matching-store-backends.js';

const contactPoints = process.env.TEMPORAL_TEST_CASSANDRA_CONTACT_POINTS?.split(',').map(value => value.trim()).filter(Boolean);

test('live Cassandra FIFO pages survive index backfill and task deletion', {
  skip: contactPoints?.length ? false : 'set TEMPORAL_TEST_CASSANDRA_CONTACT_POINTS to run',
  timeout: 900_000,
}, async () => {
  const { Client, auth } = await import('cassandra-driver');
  const localDataCenter = process.env.TEMPORAL_TEST_CASSANDRA_LOCAL_DATACENTER?.trim() || 'datacenter1';
  const port = Number(process.env.TEMPORAL_TEST_CASSANDRA_PORT ?? 9042);
  const username = process.env.TEMPORAL_TEST_CASSANDRA_USERNAME;
  const password = process.env.TEMPORAL_TEST_CASSANDRA_PASSWORD;
  const keyspace = `tt_fifo_${randomUUID().replaceAll('-', '').slice(0, 24)}`;
  const config: CassandraConnectionConfig = {
    contactPoints: contactPoints!,
    localDataCenter,
    keyspace,
    port,
    connectTimeoutMs: 10_000,
    requestTimeoutMs: 60_000,
    ...(username === undefined ? {} : { username, password: password ?? '' }),
  };
  const admin = new Client({ contactPoints: config.contactPoints, localDataCenter, protocolOptions: { port },
    socketOptions: { readTimeout: 300_000 },
    ...(username === undefined ? {} : { authProvider: new auth.PlainTextAuthProvider(username, password ?? '') }) });
  let store: CassandraMatchingTaskStore | undefined;
  let created = false;
  let failure: { error: unknown } | undefined;
  try {
    await admin.connect();
    await admin.execute(`CREATE KEYSPACE ${keyspace} WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`);
    created = true;
    store = await CassandraMatchingTaskStore.connect(config, 16, { hostId: 'fifo-live', hostName: 'fifo-live', address: '127.0.0.1:7235' });
    const namespaceId = randomUUID();
    const taskQueue = 'fifo-live';
    const now = Date.now();
    const entries = [
      { name: 'oldest', partition: 0, priorityKey: 1, createdAt: now - 9_000, fairnessKey: 'z' },
      { name: 'second', partition: 1, priorityKey: 1, createdAt: now - 8_000, fairnessKey: 'a' },
      { name: 'third', partition: 0, priorityKey: 1, createdAt: now - 7_000, fairnessKey: 'a' },
      { name: 'last', partition: 1, priorityKey: 2, createdAt: now - 10_000, fairnessKey: 'a' },
    ];
    const ids: string[] = [];
    for (const entry of entries) {
      const id = matchingTaskIdInPartition(`fifo-live-${entry.name}`, entry.partition);
      ids.push(id);
      await store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { ...entry, id }));
    }
    const readPages = async () => {
      const result: string[] = [];
      let after: MatchingTaskCandidateCursor | undefined;
      for (let index = 0; index < 10; index++) {
        const page = await store!.listCandidatePage({ namespaceId, taskQueue, kind: 'activity',
          partitionIds: [0, 1], limit: 2, orderByFifo: true, ...(after ? { after } : {}) });
        result.push(...page.candidates.map(candidate => candidate.id));
        if (!page.nextCursor) return result;
        after = page.nextCursor;
      }
      throw new Error('FIFO pagination did not terminate');
    };
    assert.deepEqual(await readPages(), ids);
    const fairPage = await store.listCandidatePage({ namespaceId, taskQueue, kind: 'activity',
      partitionIds: [0, 1], limit: 1, includeCursors: true });
    assert.ok(fairPage.nextCursor);
    const nextKey = await store.listCandidatePage({ namespaceId, taskQueue, kind: 'activity',
      partitionIds: [0, 1], limit: 2, includeCursors: true,
      after: { ...fairPage.nextCursor, afterFairnessKey: true } });
    assert.deepEqual(nextKey.candidates.map(task => task.id), [ids[0], ids[3]]);
    assert.deepEqual(nextKey.cursors?.map(cursor => cursor.taskId), [ids[0], ids[3]]);
    const fairIds: string[] = [];
    let after: MatchingTaskCandidateCursor | undefined;
    for (let index = 0; index < 10; index += 1) {
      const page: MatchingTaskCandidatePage = await store.listCandidatePage({ namespaceId, taskQueue, kind: 'activity',
        partitionIds: [0, 1], limit: 2, includeCursors: true, ...(after ? { after } : {}) });
      assert.deepEqual(page.cursors?.map(cursor => cursor.taskId), page.candidates.map(task => task.id));
      fairIds.push(...page.candidates.map(task => task.id));
      after = page.nextCursor;
      if (!after) break;
    }
    assert.deepEqual(fairIds, [ids[1], ids[2], ids[0], ids[3]]);
    await store.close();
    store = undefined;
    await admin.execute(`TRUNCATE ${keyspace}.ts_matching_tasks_by_queue_fifo`);
    await admin.execute(`DELETE FROM ${keyspace}.ts_matching_schema_migrations WHERE migration_id = ?`,
      ['matching-queue-fifo-index-v1'], { prepare: true });
    store = await CassandraMatchingTaskStore.connect(config, 16, { hostId: 'fifo-live', hostName: 'fifo-live', address: '127.0.0.1:7235' });
    assert.deepEqual(await readPages(), ids);
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
    await store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    const lease = await store.leaseTask({ namespaceId, taskQueue, kind: 'activity', taskQueueType,
      partitionId: 0, owner: 'worker', leaseMs: 30_000, queueConfig: {}, eligible: () => ({ eligible: true }) });
    assert.equal(lease?.id, ids[0]);
    await store.completeTask(ids[0]!);
    assert.deepEqual(await readPages(), ids.slice(1));

    if (process.env.TEMPORAL_TEST_CASSANDRA_LARGE_BACKLOG === '1') {
      const fairQueue = 'fair-probe-live';
      const count = Math.floor(1_024 / matchingTaskQueuePartitionCount) + 16;
      for (let offset = 0; offset < count; offset += 4) {
        await Promise.all(Array.from({ length: Math.min(4, count - offset) }, async (_, index) => {
          const taskIndex = offset + index;
          const id = matchingTaskIdInPartition(`fair-live-alpha-${taskIndex}`, 0);
          await store!.applySnapshot(matchingTaskSnapshot(namespaceId, fairQueue, {
            id, fairnessKey: 'alpha', createdAt: now - 5_000 + taskIndex,
          }));
        }));
      }
      const other = matchingTaskIdInPartition('fair-live-zeta', 1);
      await store.applySnapshot(matchingTaskSnapshot(namespaceId, fairQueue, { id: other, fairnessKey: 'zeta', createdAt: now - 1_000 }));
      const query = { namespaceId, taskQueue: fairQueue, kind: 'activity' as const, limit: matchingFairnessCandidatePageSize,
        partitionIds: Array.from({ length: matchingTaskQueuePartitionCount }, (_, index) => index) };
      const first = await store.listCandidatePage(query);
      assert.equal(first.hasMore, true);
      assert.ok(!first.candidates.some(task => task.id === other));
      const collected = await matchingFairCandidates(query, first, page => store!.listCandidatePage(page));
      assert.ok(collected.page.candidates.some(task => task.id === other));
    }

    if (process.env.TEMPORAL_TEST_CASSANDRA_WEIGHTED === '1') {
      const weightedIds: string[] = [];
      const heavy = new Set<string>();
      for (const key of ['alpha', 'zeta']) {
        for (let index = 0; index < 12; index += 1) {
          const id = matchingTaskIdInPartition(`weighted-live-${key}-${index}`, 0);
          weightedIds.push(id);
          if (key === 'zeta') heavy.add(id);
          await store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, {
            id, fairnessKey: key, fairnessWeight: key === 'zeta' ? 4 : 1, priorityKey: 3, createdAt: now - 2_000 + index,
          }));
        }
      }
      const served: string[] = [];
      for (let index = 0; index < 10; index += 1) {
        const task = await store.leaseTask({ namespaceId, taskQueue, kind: 'activity', taskQueueType,
          partitionId: 0, owner: 'worker', leaseMs: 600_000, queueConfig: { fairnessEnabled: true },
          candidateIds: weightedIds, eligible: () => ({ eligible: true }) });
        assert.ok(task);
        served.push(task.id);
      }
      assert.equal(served.filter(id => heavy.has(id)).length, 8);
    }
  } catch (error) {
    failure = { error };
  }
  try { await store?.close(); } catch (error) { failure ??= { error }; }
  try {
    if (created) await admin.execute(`DROP KEYSPACE IF EXISTS ${keyspace}`);
  } catch (error) { failure ??= { error }; }
  try { await admin.shutdown(); } catch (error) { failure ??= { error }; }
  if (failure) throw failure.error;
});
