import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { TemporalHistoryClient } from '../src/history/history-client.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import type { MatchingTaskCandidatePageQuery } from '../src/matching/matching-task-store.js';
import { matchingTaskPartitionIndex } from '../src/matching/task-queue-partitions.js';
import { temporal } from '../src/temporal-proto.js';
import {
  matchingStoreTestOptions, matchingTaskIdInPartition, matchingTaskSnapshot, openMatchingStore,
} from './support/matching-store-backends.js';

for (const backend of ['sqlite', 'postgres', 'mysql'] as const) {
  test(`workflow polling reads short FIFO pages on ${backend}`, matchingStoreTestOptions(backend), async t => {
    const { store } = await openMatchingStore(t, backend);
    await store.completeBootstrap();
    assert.equal(store.supportsSmallFifoCandidateReads, true);
    const namespaceId = 'fifo-small-page', taskQueue = 'queue';
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    let pollerId = '';
    for (let index = 0; ; index++) {
      pollerId = `poller-${index}`;
      if (matchingTaskPartitionIndex(`${namespaceId}:${taskQueueType}:${taskQueue}:${pollerId}:`) === 0) break;
    }
    const now = Date.now();
    const ids: string[] = [];
    for (let index = 0; index < 40; index++) {
      const id = matchingTaskIdInPartition(`task-${index}`, 0);
      await store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, {
        id, kind: 'workflow', createdAt: now - 10_000 + index,
      }));
      ids.push(id);
    }
    await store.getTaskQueuePartitionOwners(namespaceId, taskQueue, taskQueueType);
    assert.ok((await store.getOwnedTaskQueuePartitions!(namespaceId, taskQueue, taskQueueType)).includes(0));
    const queries: MatchingTaskCandidatePageQuery[] = [];
    const listPage = store.listCandidatePage!.bind(store);
    store.listCandidatePage = query => { queries.push(query); return listPage(query); };
    const inspected: string[] = [];
    let blocked = new Set<string>(), eager = false;
    let started: { taskId: string; taskToken: Uint8Array } | undefined;
    const history = {
      async prepareMatchingPoll() { return { namespaceName: 'ns', queueConfig: { fairnessEnabled: false } }; },
      async evaluateMatchingTaskCandidates(request: { candidates: Array<{ id: string }> }) {
        inspected.push(...request.candidates.map(candidate => candidate.id));
        return { decisions: new Map(request.candidates.map(candidate => [candidate.id, { eligible: !blocked.has(candidate.id) }])),
          queueConfig: { fairnessEnabled: false, requiresEagerCandidateEvaluation: eager } };
      },
      async recordWorkflowTaskStarted(request: { taskId: string; taskToken: Uint8Array }) {
        started = request;
        return { taskToken: request.taskToken };
      },
    } as unknown as TemporalHistoryClient;
    const service = new TemporalMatchingRpcService(store, history, 5_000) as unknown as {
      poll(request: Record<string, unknown>, kind: 'workflow', cancelled: () => boolean): Promise<unknown>;
    };
    const poll = async (expected: string) => {
      queries.length = 0; inspected.length = 0; started = undefined;
      await service.poll({ namespaceId, pollerId, pollRequest: { identity: 'worker',
        taskQueue: { name: taskQueue, kind: 1 } } }, 'workflow', () => false);
      const result = started as { taskId: string; taskToken: Uint8Array } | undefined;
      assert.equal(result?.taskId, expected);
      await store.releaseTask(result!.taskId, Buffer.from(result!.taskToken).toString('base64url'));
    };
    await poll(ids[0]!);
    assert.deepEqual(queries.map(query => query.limit), [16]);
    assert.deepEqual(inspected, [ids[0]]);

    blocked = new Set(ids.slice(0, 16));
    await poll(ids[16]!);
    assert.deepEqual(queries.map(query => query.limit), [16, 496]);
    assert.equal(queries[1]?.after?.taskId, ids[15]);

    blocked.clear(); eager = true;
    await poll(ids[0]!);
    assert.deepEqual(queries.map(query => query.limit), [16, 496]);
    assert.deepEqual(inspected, ids);
  });
}
