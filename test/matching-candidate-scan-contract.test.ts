/**
 * Candidate scans of a Matching poll. A scan continues behind a long run of ineligible tasks instead of
 * reading it again, but it must neither hide tasks in front of its cursor nor spin when there is nothing to do.
 */
import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import type { MatchingTaskSnapshot } from '../src/domain.js';
import type { TemporalHistoryClient } from '../src/history/history-client.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import type { MatchingTaskCandidatePageQuery } from '../src/matching/matching-task-store.js';
import { temporal } from '../src/temporal-proto.js';
import {
  matchingStoreBackends, matchingStoreTestOptions, matchingTaskIdInPartition, matchingTaskSnapshot, openMatchingStore,
  type MatchingStoreBackend,
} from './support/matching-store-backends.js';

const taskQueue = 'scan-queue';
const pageSize = 512;

async function startScanService(t: TestContext, backend: MatchingStoreBackend, options: {
  pollTimeoutMs?: number;
  fairnessEnabled?: boolean;
} = {}) {
  const { store } = await openMatchingStore(t, backend);
  await store.completeBootstrap();
  const namespaceId = 'scan-namespace';
  const queueConfig = { fairnessEnabled: options.fairnessEnabled === true, requiresEagerCandidateEvaluation: false };
  const ineligible = new Set<string>();
  const queries: MatchingTaskCandidatePageQuery[] = [];
  const listPage = store.listCandidatePage!.bind(store);
  store.listCandidatePage = query => { queries.push(query); return listPage(query); };
  let started: string | undefined;
  const history = {
    async prepareMatchingPoll() { return { namespaceName: 'ns', queueConfig }; },
    async evaluateMatchingTaskCandidates(request: { candidates: Array<{ id: string }> }) {
      return { decisions: new Map(request.candidates.map(({ id }) => [id, { eligible: !ineligible.has(id) }])), queueConfig };
    },
    async recordActivityTaskStarted(request: { taskId: string; taskToken: Uint8Array }) {
      started = request.taskId;
      return { taskToken: request.taskToken };
    },
  } as unknown as TemporalHistoryClient;
  const service = new TemporalMatchingRpcService(store, history, options.pollTimeoutMs ?? 5_000) as unknown as {
    poll(request: Record<string, unknown>, kind: 'activity', cancelled: () => boolean): Promise<unknown>;
  };
  let createdAt = Date.now() - 1_000_000;
  const add = async (name: string, overrides: Partial<MatchingTaskSnapshot> = {}) => {
    const id = matchingTaskIdInPartition(name, 0);
    await store.applySnapshot(matchingTaskSnapshot(namespaceId, taskQueue, { id, createdAt: createdAt += 1, ...overrides }));
    return id;
  };
  /** Polls once, completes the delivered task and returns its ID. */
  const poll = async (cancelled = () => false) => {
    started = undefined;
    queries.length = 0;
    await service.poll({ namespaceId, pollerId: 'poller', pollRequest: { identity: 'worker', taskQueue: { name: taskQueue, kind: 1 } } },
      'activity', cancelled);
    const taskId = started as string | undefined;
    if (taskId !== undefined) await store.completeTask(taskId);
    return taskId;
  };
  await store.getTaskQueuePartitionOwners(namespaceId, taskQueue, temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY);
  return { add, poll, ineligible, queries };
}

for (const backend of matchingStoreBackends) {
  for (const fairnessEnabled of [false, true]) {
    test(`an ineligible head task does not hide later work in front of the scan on ${backend}, fairness ${fairnessEnabled}`,
      matchingStoreTestOptions(backend), async t => {
        const { add, poll, ineligible } = await startScanService(t, backend, { pollTimeoutMs: 400, fairnessEnabled });
        const blocked = await add('blocked');
        ineligible.add(blocked);
        const warm = await add('warm');
        assert.equal(await poll(), warm);
        assert.equal(await poll(), undefined, 'only the ineligible task is left');

        const backlog: string[] = [];
        for (let index = 0; index < 5; index += 1) backlog.push(await add(`backlog-${index}`));
        const urgent = await add('urgent', { priorityKey: 1 });
        assert.equal(await poll(), urgent, 'a higher priority goes first');
        assert.equal(await poll(), backlog[0]);
        ineligible.clear();
        assert.equal(await poll(), blocked, 'the oldest task is served once it is eligible');
        assert.equal(await poll(), backlog[1]);
      });
  }
}

for (const backend of matchingStoreBackends) {
  test(`an idle poll waits for new work instead of rescanning an ineligible task on ${backend}`,
    matchingStoreTestOptions(backend), async t => {
      const { add, poll, ineligible, queries } = await startScanService(t, backend, { pollTimeoutMs: 600 });
      ineligible.add(await add('blocked'));
      assert.equal(await poll(), undefined);
      assert.ok(queries.length <= 8, `an idle poll read ${queries.length} candidate pages`);
    });
}

test('a waiting poll serves a task that arrives in front of an ineligible one', async t => {
  const { add, poll, ineligible } = await startScanService(t, 'sqlite');
  ineligible.add(await add('blocked'));
  const pending = poll();
  await new Promise(resolve => setTimeout(resolve, 50));
  const urgent = await add('urgent', { priorityKey: 1 });
  assert.equal(await pending, urgent);
});

test('a scan continues behind a long ineligible run without hiding tasks in front of it', async t => {
  const { add, poll, ineligible, queries } = await startScanService(t, 'sqlite', { pollTimeoutMs: 20_000 });
  const run: string[] = [];
  for (let index = 0; index < pageSize * 3; index += 1) run.push(await add(`run-${index}`));
  for (const id of run) ineligible.add(id);
  const behind: string[] = [];
  for (let index = 0; index < 6; index += 1) behind.push(await add(`behind-${index}`));
  const readsAfter = (taskId: string | undefined) => queries.filter(query =>
    query.partitionId === undefined && query.after?.taskId === taskId).length;

  assert.equal(await poll(), behind[0], 'the poll gets past the run');
  assert.equal(readsAfter(undefined), 1, 'one poll reads the head once');
  assert.equal(readsAfter(run[pageSize - 1]), 1);

  assert.equal(await poll(), behind[1]);
  assert.equal(readsAfter(run[pageSize - 1]), 0, 'the next poll resumes behind the run');
  const urgent = await add('urgent', { priorityKey: 1 });
  assert.equal(await poll(), urgent);
  assert.equal(await poll(), behind[2]);

  // A task deep inside the run is found again when the scan starts over.
  const deep = run[pageSize + 10]!;
  ineligible.delete(deep);
  const realNow = Date.now;
  t.after(() => { Date.now = realNow; });
  Date.now = () => realNow() + 11_000;
  assert.equal(await poll(), deep);
  assert.equal(await poll(), behind[3]);
});

test('a poll that resumes a finished scan starts over from the head', async t => {
  const { add, poll, ineligible } = await startScanService(t, 'sqlite', { pollTimeoutMs: 20_000 });
  const run: string[] = [];
  for (let index = 0; index < pageSize * 2 + 1; index += 1) run.push(await add(`run-${index}`));
  for (const id of run) ineligible.add(id);
  const last = await add('last');
  assert.equal(await poll(), last);
  ineligible.delete(run[pageSize + 1]!);
  assert.equal(await poll(), run[pageSize + 1], 'the end of the scan does not end the poll');
});
