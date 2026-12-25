import assert from 'node:assert/strict';
import { status } from '@grpc/grpc-js';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { RpcError } from '../src/transport/grpc.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import type { AsyncMatchingTaskStore } from '../src/matching/matching-task-store.js';
import type { TemporalHistoryClient } from '../src/history/history-client.js';
import type { LeasedTask } from '../src/domain.js';
import { matchingTaskIdInPartition, matchingTaskSnapshot, openMatchingStore } from './support/matching-store-backends.js';

interface ServiceInternals {
  addSpeculativeWorkflowTask(request: Record<string, unknown>): void;
  poll(request: Record<string, any>, kind: string, cancelled: () => boolean): Promise<Record<string, any>>;
  dispatchNexusTask(request: Record<string, any>, cancelled: () => boolean): Promise<Record<string, any>>;
  respondNexusTaskDispatch(request: Record<string, any>): Record<string, never>;
  dispatchWorkerCommand(request: Record<string, any>, cancelled: () => boolean): Promise<Record<string, any>>;
  respondWorkerCommand(request: Record<string, any>): Record<string, never>;
  cancelOutstandingPoll(request: Record<string, any>): Record<string, never>;
  syncTaskQueueTask(request: Record<string, any>): Promise<Record<string, never>>;
  pollShutdownGenerations: Map<string, number>;
  queuedNexusTaskDispatches: Map<string, unknown[]>;
}

function leasedTask(id: string): LeasedTask {
  return {
    id,
    namespaceId: 'namespace-id',
    workflowId: 'workflow',
    runId: 'run',
    taskQueue: 'queue',
    kind: 'workflow',
    scheduledEventId: 2,
    availableAt: 0,
    taskToken: Buffer.from(`token-${id}`).toString('base64url'),
    leaseOwner: 'owner',
    leaseUntil: Date.now() + 60_000,
    attempt: 1,
    matchingTaskRevision: 1,
  } as unknown as LeasedTask;
}

function fakeStore(tasks: LeasedTask[]) {
  const calls = { lease: 0, release: [] as string[], complete: [] as string[] };
  const store = {
    getTaskQueueChangeVersion: async () => 0,
    listCandidates: async (_namespaceId: string, _queue: string, kind: string) =>
      kind === 'workflow' && tasks.length > 0 ? [tasks[0]!] : [],
    leaseTask: async () => {
      calls.lease += 1;
      return tasks.shift();
    },
    releaseTask: async (taskId: string) => { calls.release.push(taskId); },
    completeTask: async (taskId: string) => { calls.complete.push(taskId); },
    dropQueuedTask: async () => undefined,
    waitForTaskQueueChange: (_namespaceId: string, _queue: string, _version: number, timeoutMs: number,
      signal?: AbortSignal) => new Promise<void>(resolve => {
      const timer = setTimeout(resolve, timeoutMs);
      signal?.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
    }),
    applySnapshot: async () => ({ changed: true, added: false }),
  };
  return { store: store as unknown as AsyncMatchingTaskStore, calls, raw: store };
}

function fakeHistory(overrides: Record<string, unknown> = {}): TemporalHistoryClient {
  return {
    prepareMatchingPoll: async () => ({ namespaceName: 'namespace' }),
    evaluateMatchingTaskCandidates: async (request: { candidates: LeasedTask[] }) => ({
      decisions: new Map(request.candidates.map(candidate => [candidate.id, { eligible: true }])),
      queueConfig: {},
    }),
    ...overrides,
  } as unknown as TemporalHistoryClient;
}

function workflowPoll(identity = 'worker-1'): Record<string, any> {
  return {
    namespaceId: 'namespace-id',
    pollerId: `poller-${Math.random()}`,
    pollRequest: { identity, taskQueue: { name: 'queue', kind: 1 } },
  };
}

function enqueueUpdate(service: ServiceInternals, workflowId: string): void {
  service.addSpeculativeWorkflowTask({
    namespaceId: 'namespace-id', taskQueue: 'queue', workflowExecution: { workflowId, runId: 'run' },
  });
}

test('competing pollers yield to History while a speculative task is in flight', async () => {
  const { store, raw } = fakeStore([]);
  let scans = 0;
  raw.getTaskQueueChangeVersion = async () => ++scans;
  let starts = 0;
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    pollSpeculativeWorkflowTask: async () => {
      starts++;
      await new Promise<void>(resolve => setImmediate(resolve));
      return { taskToken: Buffer.from([1]) };
    },
  }), 1_000) as unknown as ServiceInternals;
  enqueueUpdate(service, 'first');
  // Bound a broken poll loop even if it starves the setImmediate above.
  const cancelled = () => scans > 10;
  const first = service.poll(workflowPoll(), 'workflow', cancelled);
  const second = service.poll(workflowPoll(), 'workflow', cancelled);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(scans, 2);
  enqueueUpdate(service, 'second');
  const responses = await Promise.all([first, second]);
  assert.equal(starts, 2);
  assert.ok(responses.every(response => response.taskToken?.length === 1));
});

test('pollers skip a busy execution and retry an empty speculative response after the cooldown', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { store, raw } = fakeStore([]);
  let scans = 0;
  raw.getTaskQueueChangeVersion = async () => ++scans;
  const starts: string[] = [];
  let release!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    pollSpeculativeWorkflowTask: async (_ns: string, _queue: string, _request: unknown, execution: { workflowId: string }) => {
      starts.push(execution.workflowId);
      if (starts.length === 1) {
        await pending;
        return {};
      }
      return { taskToken: Buffer.from([starts.length]) };
    },
  }), 2_000) as unknown as ServiceInternals;
  enqueueUpdate(service, 'first');
  enqueueUpdate(service, 'second');
  const poll = () => service.poll(workflowPoll(), 'workflow', () => scans > 10);
  const first = poll();
  const second = poll();
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.deepEqual(starts, ['first', 'second']);
  enqueueUpdate(service, 'third');
  release();
  assert.deepEqual(Buffer.from((await second).taskToken), Buffer.from([2]));
  assert.deepEqual(Buffer.from((await first).taskToken), Buffer.from([3]));
  const retry = poll();
  await new Promise<void>(resolve => setImmediate(resolve));
  t.mock.timers.tick(249);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.deepEqual(starts, ['first', 'second', 'third']);
  assert.equal(scans, 4);
  t.mock.timers.tick(1);
  assert.deepEqual(Buffer.from((await retry).taskToken), Buffer.from([4]));
  assert.deepEqual(starts, ['first', 'second', 'third', 'first']);
});

test('a new speculative attempt survives the previous attempt completing in History', async () => {
  const { store } = fakeStore([]);
  let release!: () => void;
  const pending = new Promise<void>(resolve => { release = resolve; });
  let starts = 0;
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    pollSpeculativeWorkflowTask: async () => {
      const attempt = ++starts;
      if (attempt === 1) await pending;
      return { taskToken: Buffer.from([attempt]) };
    },
  }), 1_000) as unknown as ServiceInternals;
  enqueueUpdate(service, 'counter');
  const first = service.poll(workflowPoll(), 'workflow', () => false);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(starts, 1);
  service.addSpeculativeWorkflowTask({
    namespaceId: 'namespace-id', taskQueue: 'queue', workflowExecution: { workflowId: 'counter', runId: 'run' }, attempt: 2,
  });
  const second = service.poll(workflowPoll(), 'workflow', () => false);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(starts, 1);
  release();
  assert.deepEqual(Buffer.from((await first).taskToken), Buffer.from([1]));
  assert.deepEqual(Buffer.from((await second).taskToken), Buffer.from([2]));
});

test('a task started after the poll was cancelled is redelivered to the next poll of the same worker', async () => {
  const { store, calls } = fakeStore([leasedTask('task-1')]);
  let cancelled = false;
  const history = fakeHistory({
    recordWorkflowTaskStarted: async () => {
      cancelled = true;
      return { taskToken: new Uint8Array([9]), startedEventId: 3 };
    },
  });
  const service = new TemporalMatchingRpcService(store, history, 200) as unknown as ServiceInternals;

  const lost = await service.poll(workflowPoll(), 'workflow', () => cancelled);
  assert.equal(Buffer.from(lost.taskToken ?? []).byteLength, 0);

  const redelivered = await service.poll(workflowPoll(), 'workflow', () => false);
  assert.deepEqual(Buffer.from(redelivered.taskToken), Buffer.from([9]));
  assert.equal(calls.lease, 1, 'the redelivered task is not leased again');
  assert.deepEqual(calls.release, []);
});

test('a redelivered task is not handed to a different worker identity', async () => {
  const { store } = fakeStore([leasedTask('task-1')]);
  let cancelled = false;
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    recordWorkflowTaskStarted: async () => {
      cancelled = true;
      return { taskToken: new Uint8Array([9]) };
    },
  }), 100) as unknown as ServiceInternals;
  await service.poll(workflowPoll('worker-1'), 'workflow', () => cancelled);
  const other = await service.poll(workflowPoll('worker-2'), 'workflow', () => false);
  assert.equal(Buffer.from(other.taskToken ?? []).byteLength, 0);
});

test('History NOT_FOUND drops the stale task instead of re-queuing it, and the poll keeps going', async () => {
  const { store, calls } = fakeStore([leasedTask('stale')]);
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    recordWorkflowTaskStarted: async () => { throw new RpcError(status.NOT_FOUND, 'Workflow task lease was not found'); },
  }), 100) as unknown as ServiceInternals;
  const response = await service.poll(workflowPoll(), 'workflow', () => false);
  assert.equal(Buffer.from(response.taskToken ?? []).byteLength, 0);
  assert.deepEqual(calls.complete, ['stale']);
  assert.deepEqual(calls.release, []);
});

test('a start rejected after its lease expired does not drop the attempt another poller took', async t => {
  const { store } = await openMatchingStore(t, 'sqlite');
  await store.completeBootstrap();
  const realNow = Date.now;
  t.after(() => { Date.now = realNow; });
  const id = matchingTaskIdInPartition('slow-start', 0);
  const queueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  await store.applySnapshot(matchingTaskSnapshot('namespace-id', 'queue', { id }));
  await store.getTaskQueuePartitionOwners('namespace-id', 'queue', queueType);
  let newer: LeasedTask | undefined;
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    recordActivityTaskStarted: async () => {
      Date.now = () => realNow() + 61_000;
      newer = await store.leaseTask({ namespaceId: 'namespace-id', taskQueue: 'queue', taskQueueType: queueType, partitionId: 0,
        kind: 'activity', owner: 'worker-2', leaseMs: 60_000, queueConfig: {}, eligible: () => ({ eligible: true }) });
      throw new RpcError(status.NOT_FOUND, 'Activity task lease was not found');
    },
  }), 100) as unknown as ServiceInternals;
  await service.poll(workflowPoll(), 'activity', () => false);
  assert.equal(newer?.id, id);
  await store.releaseTask(id, newer!.taskToken);
  assert.deepEqual((await store.listCandidates('namespace-id', 'queue', 'activity')).map(task => task.id), [id]);
});

test('repeated FAILED_PRECONDITION holds the lease and eventually drops the task', async () => {
  const task = leasedTask('poison');
  const { store, calls } = fakeStore([task, { ...task }, { ...task }]);
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    recordWorkflowTaskStarted: async () => {
      throw new RpcError(status.FAILED_PRECONDITION, 'Workflow task lease changed before it could be started');
    },
  }), 100) as unknown as ServiceInternals;
  for (let pollCount = 0; pollCount < 5 && calls.lease < 3; pollCount += 1) {
    await service.poll(workflowPoll(), 'workflow', () => false);
    if (calls.lease < 3) assert.deepEqual(calls.complete, [], 'a single precondition failure does not drop the task');
  }
  assert.deepEqual(calls.release, [], 'the task is not re-queued for an immediate retry');
  assert.deepEqual(calls.complete, ['poison'], 'the task is dropped after the failure limit');
  assert.equal(calls.lease, 3);
});

test('retryable start failures still release the task and fail the poll', async () => {
  const { store, calls } = fakeStore([leasedTask('retry')]);
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    recordWorkflowTaskStarted: async () => { throw new RpcError(status.UNAVAILABLE, 'history unavailable'); },
  }), 100) as unknown as ServiceInternals;
  await assert.rejects(service.poll(workflowPoll(), 'workflow', () => false), { code: status.UNAVAILABLE });
  assert.deepEqual(calls.release, ['retry']);
  assert.deepEqual(calls.complete, []);
});

test('a Nexus dispatch taken by a poller that goes away is re-queued at the front', async () => {
  const { store } = fakeStore([]);
  let cancelFirstPoll = false;
  let scalingCalls = 0;
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    getPollerScalingStats: async () => {
      scalingCalls += 1;
      cancelFirstPoll = true;
      throw new Error('scaling statistics are unavailable');
    },
  }), 200) as unknown as ServiceInternals;
  const dispatched = service.dispatchNexusTask({
    namespaceId: 'namespace-id',
    taskQueue: { name: 'queue', kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
    dispatchId: 'dispatch-1',
    request: { header: '{}', startOperation: { service: 'service', operation: 'operation' } },
    timeoutMs: 5_000,
  }, () => false);
  const nexusPoll = (cancelled: () => boolean): Promise<Record<string, any>> => service.poll({
    namespaceId: 'namespace-id',
    pollerId: `poller-${Math.random()}`,
    request: { identity: 'worker', taskQueue: { name: 'queue', kind: 1 }, pollerPoolInfo: { targetPollers: 1 } },
  }, 'nexus', cancelled);

  const lost = await nexusPoll(() => cancelFirstPoll);
  assert.equal(lost.response?.taskToken?.byteLength ?? 0, 0);
  assert.equal(scalingCalls, 1);
  const delivered = await nexusPoll(() => false);
  assert.ok(Buffer.from(delivered.response.taskToken).byteLength > 0, 'the dispatch is delivered after a scaling error');
  service.respondNexusTaskDispatch({
    namespaceId: 'namespace-id',
    taskQueue: 'queue',
    dispatchId: 'dispatch-1',
    failureJson: '{"message":"done"}',
  });
  assert.equal((await dispatched).failureJson, '{"message":"done"}');
});

test('a Nexus dispatch with a malformed header is rejected before it is queued', async () => {
  const { store } = fakeStore([]);
  const service = new TemporalMatchingRpcService(store, fakeHistory(), 100) as unknown as ServiceInternals;
  await assert.rejects(service.dispatchNexusTask({
    namespaceId: 'namespace-id',
    taskQueue: { name: 'queue', kind: temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL },
    dispatchId: 'dispatch-bad',
    request: { header: 'not json', startOperation: {} },
    timeoutMs: 5_000,
  }, () => false), { code: status.INVALID_ARGUMENT });
  assert.equal(service.queuedNexusTaskDispatches.size, 0);
});

test('a worker command taken by a poller that goes away is re-queued at the front', async () => {
  const { store } = fakeStore([]);
  let cancelFirstPoll = false;
  const service = new TemporalMatchingRpcService(store, fakeHistory({
    getPollerScalingStats: async () => {
      cancelFirstPoll = true;
      throw new Error('scaling statistics are unavailable');
    },
  }), 200) as unknown as ServiceInternals;
  const kind = temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_WORKER_COMMANDS;
  const dispatched = service.dispatchWorkerCommand({
    namespaceId: 'namespace-id',
    taskQueue: { name: 'commands', kind },
    dispatchId: 'command-1',
    request: { command: 'run' },
    timeoutMs: 5_000,
  }, () => false);
  const commandPoll = (cancelled: () => boolean): Promise<Record<string, any>> => service.poll({
    namespaceId: 'namespace-id',
    pollerId: `poller-${Math.random()}`,
    request: { identity: 'worker', taskQueue: { name: 'commands', kind }, pollerPoolInfo: { targetPollers: 1 } },
  }, 'nexus', cancelled);
  await commandPoll(() => cancelFirstPoll);
  const delivered = await commandPoll(() => false);
  assert.deepEqual(delivered.response.request, { command: 'run' });
  service.respondWorkerCommand({ namespaceId: 'namespace-id', taskQueue: 'commands', dispatchId: 'command-1' });
  assert.equal((await dispatched).timedOut, undefined);
});

test('poll cancellation records are removed when the poll ends and ignored for unknown pollers', async () => {
  const { store } = fakeStore([]);
  const service = new TemporalMatchingRpcService(store, fakeHistory(), 2_000) as unknown as ServiceInternals;
  const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
  for (let index = 0; index < 50; index += 1) {
    service.cancelOutstandingPoll({
      namespaceId: 'namespace-id', taskQueue: { name: 'queue' }, taskQueueType, pollerId: `gone-${index}`,
    });
  }
  assert.equal(service.pollShutdownGenerations.size, 0);

  const request = workflowPoll();
  const started = Date.now();
  const poll = service.poll(request, 'workflow', () => false);
  await new Promise(resolve => setTimeout(resolve, 20));
  service.cancelOutstandingPoll({
    namespaceId: 'namespace-id', taskQueue: { name: 'queue' }, taskQueueType, pollerId: request.pollerId,
  });
  await poll;
  assert.ok(Date.now() - started < 1_500, 'the active poll is cancelled');
  assert.equal(service.pollShutdownGenerations.size, 0);
});

test('task snapshot store errors keep their status instead of becoming INVALID_ARGUMENT', async () => {
  const { store, raw } = fakeStore([]);
  const service = new TemporalMatchingRpcService(store, fakeHistory(), 100) as unknown as ServiceInternals;
  const sync = (): Promise<unknown> => service.syncTaskQueueTask({ payload: Buffer.from('{}') });

  raw.applySnapshot = async () => { throw new RpcError(status.UNAVAILABLE, 'shard moved'); };
  await assert.rejects(sync(), { code: status.UNAVAILABLE });
  raw.applySnapshot = async () => { throw Object.assign(new Error('connection reset'), { code: 'ECONNRESET' }); };
  await assert.rejects(sync(), { code: status.UNAVAILABLE });
  raw.applySnapshot = async () => { throw new Error('Matching task snapshot is incomplete'); };
  await assert.rejects(sync(), { code: status.INVALID_ARGUMENT });
  raw.applySnapshot = async () => { throw new Error('unexpected bug'); };
  await assert.rejects(sync(), (error: unknown) => !(error instanceof RpcError) && (error as Error).message === 'unexpected bug');
});
