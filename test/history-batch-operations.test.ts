import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import type { BatchOperationRecord, NamespaceRecord } from '../src/domain.js';
import {
  BatchOperationService,
  type BatchOperationServiceDependencies,
  type BatchOperationStore,
  type BatchWorkflowOperation,
} from '../src/history/batch-operations/batch-operation-service.js';
import { RpcError, type RpcRequest } from '../src/transport/grpc.js';
import { workflowServiceDefinition } from '../src/transport/proto-service.js';

const { BatchOperationState } = temporal.api.enums.v1;

const namespace = {
  id: 'namespace-id',
  name: 'default',
  replicationConfig: { activeClusterName: 'active', clusters: ['active'] },
} as unknown as NamespaceRecord;

/** An in-memory batch job table with the store's conditional-update semantics. */
function fakeStore(options: { maxConcurrent?: boolean } = {}) {
  const jobs = new Map<string, BatchOperationRecord>();
  const store: Partial<BatchOperationStore> = {
    async isHistoryClusterLeader() {
      return true;
    },
    async getNamespaceById(id) {
      return id === namespace.id ? namespace : undefined;
    },
    async getCurrentWorkflow(_namespaceId, workflowId) {
      return { runId: `current-run-of-${workflowId}` } as Awaited<ReturnType<BatchOperationStore['getCurrentWorkflow']>>;
    },
    async createBatchOperation(record) {
      if (options.maxConcurrent) return 'max-concurrent';
      if (jobs.has(record.jobId)) return 'already-exists';
      jobs.set(record.jobId, record);
      return 'created';
    },
    async getBatchOperation(_namespaceId, jobId) {
      return jobs.get(jobId);
    },
    async claimDueBatchOperations(now) {
      return [...jobs.values()].filter(job =>
        job.state === BatchOperationState.BATCH_OPERATION_STATE_RUNNING &&
        job.nextActionTime !== null && job.nextActionTime <= now);
    },
    async updateBatchOperation(record, expectedState) {
      if (jobs.get(record.jobId)?.state !== expectedState) return false;
      jobs.set(record.jobId, record);
      return true;
    },
  };
  return { store: store as BatchOperationStore, jobs };
}

function batchService(store: BatchOperationStore, runWorkflowOperation: BatchOperationServiceDependencies['runWorkflowOperation']) {
  const unexpected = () => {
    throw new Error('not expected');
  };
  return new BatchOperationService({
    store,
    config: {
      batcherConcurrencyForNamespace: () => 4,
      batcherRPSForNamespace: () => 1_000,
      batchOperationsForStandaloneActivitiesEnabledForNamespace: () => false,
      batchOperationsForStandaloneNexusOperationsEnabledForNamespace: () => false,
      maxConcurrentAdminBatchOperation: () => 1,
      maxConcurrentBatchOperationForNamespace: () => 1,
      maxExecutionCountBatchOperationForNamespace: () => 100,
      standaloneActivitiesEnabledForNamespace: () => false,
      standaloneNexusOperationsEnabledForNamespace: () => false,
    },
    clusterName: 'active',
    async getNamespaceAsync(name) {
      if (name !== namespace.name) throw new Error(`unknown namespace ${String(name)}`);
      return namespace;
    },
    ensureAdminBatchNamespace: unexpected,
    assertWorkflowOptionsTimeSkippingConfigEnabled: unexpected,
    parseVisibilityQueryAsync: unexpected,
    parseVisibilityQueryWithAttributes: unexpected,
    parseActivityExecutionVisibilityQuery: unexpected,
    parseNexusOperationVisibilityQuery: unexpected,
    listAdminExecutions: unexpected,
    listStandaloneActivityBatchTargets: unexpected,
    listStandaloneNexusOperationBatchTargets: unexpected,
    standaloneNexusWorkflowId: unexpected,
    refreshWorkflowTasksFromProcessor: unexpected,
    runWorkflowOperation,
  });
}

const signalBatch = {
  namespace: 'default',
  jobId: 'job-1',
  reason: 'nudge',
  signalOperation: { signal: 'wake-up', identity: 'operator' },
  executions: [{ workflowId: 'a' }, { workflowId: 'b', runId: 'pinned-run' }],
};

test('a signal batch resolves its targets at start and signals each through the routed operation', async () => {
  const { store, jobs } = fakeStore();
  const applied: Array<{ operation: BatchWorkflowOperation; request: RpcRequest }> = [];
  const service = batchService(store, async (operation, request) => {
    applied.push({ operation, request });
    return {};
  });

  await service.startBatchOperation(structuredClone(signalBatch));
  assert.equal(jobs.get('job-1')?.state, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
  assert.equal(applied.length, 0);

  assert.equal(await service.processDueBatchOperations(), 1);

  assert.deepEqual(applied.map(({ operation, request }) => [operation, request.requestId, request.workflowExecution]), [
    ['signalWorkflowExecution', 'job-1/0', { workflowId: 'a', runId: 'current-run-of-a' }],
    ['signalWorkflowExecution', 'job-1/1', { workflowId: 'b', runId: 'pinned-run' }],
  ]);
  assert.equal(applied[0]!.request.signalName, 'wake-up');
  const job = jobs.get('job-1')!;
  assert.equal(job.state, BatchOperationState.BATCH_OPERATION_STATE_COMPLETED);
  assert.equal(JSON.parse(Buffer.from(job.progressData).toString()).completeCount, 2);

  const described = await service.describeBatchOperation({ namespace: 'default', jobId: 'job-1' }) as RpcRequest;
  assert.equal(described.state, BatchOperationState.BATCH_OPERATION_STATE_COMPLETED);
});

test('a target that hits an ownership change is retried with the same request ID on the next pass', async () => {
  const { store, jobs } = fakeStore();
  const applied: string[] = [];
  let failNext = true;
  const service = batchService(store, async (_operation, request) => {
    applied.push(String(request.requestId));
    if (request.requestId === 'job-1/0' && failNext) {
      failNext = false;
      throw new RpcError(status.UNAVAILABLE, 'shard moved');
    }
    return {};
  });
  await service.startBatchOperation(structuredClone(signalBatch));

  await service.processDueBatchOperations();
  const afterFirstPass = jobs.get('job-1')!;
  assert.equal(afterFirstPass.state, BatchOperationState.BATCH_OPERATION_STATE_RUNNING);
  assert.deepEqual(JSON.parse(Buffer.from(afterFirstPass.progressData).toString()).retryIndexes, [0]);

  jobs.set('job-1', { ...afterFirstPass, nextActionTime: Date.now() });
  await service.processDueBatchOperations();

  assert.deepEqual(applied.sort(), ['job-1/0', 'job-1/0', 'job-1/1']);
  assert.equal(jobs.get('job-1')!.state, BatchOperationState.BATCH_OPERATION_STATE_COMPLETED);
});

test('an execution without a run ID targets the current run, also when the run ID is the empty protobuf default', async () => {
  const { store } = fakeStore();
  const targets: unknown[] = [];
  const service = batchService(store, async (_operation, request: RpcRequest) => {
    targets.push(request.workflowExecution);
    return {};
  });
  const { executions: _executions, ...batch } = signalBatch;
  await service.startBatchOperation({ ...structuredClone(batch), jobId: 'legacy', executions: [{ workflowId: 'a', runId: '' }] });
  await service.startBatchOperation({
    ...structuredClone(batch), jobId: 'targets', targetExecutions: [{ businessId: 'b', runId: '' }],
  });
  await service.processDueBatchOperations();
  assert.deepEqual(targets, [
    { workflowId: 'a', runId: 'current-run-of-a' }, { workflowId: 'b', runId: 'current-run-of-b' },
  ]);
});

test('a store error leaves a batch job running, and no target is lost, repeated or counted twice', async () => {
  const executions = Array.from({ length: 6 }, (_, index) => ({ workflowId: `workflow-${index}` }));
  const run = async (failedWrite: number) => {
    const { store, jobs } = fakeStore();
    const update = store.updateBatchOperation.bind(store);
    const applied: string[] = [];
    let writes = 0;
    const service = batchService({ ...store, async updateBatchOperation(record, expectedState) {
      if (++writes === failedWrite) throw new Error('connection reset');
      return update(record, expectedState);
    } }, async (_operation, request) => {
      applied.push(String(request.requestId));
      return {};
    });
    await service.startBatchOperation({ ...structuredClone(signalBatch), executions });
    for (let pass = 0; pass < 10; pass++) {
      const job = jobs.get('job-1')!;
      if (job.state !== BatchOperationState.BATCH_OPERATION_STATE_RUNNING) break;
      // The claim of a pass that failed has expired.
      jobs.set('job-1', { ...job, nextActionTime: 0 });
      await service.processDueBatchOperations();
    }
    const job = jobs.get('job-1')!;
    const label = `write ${failedWrite} failed`;
    assert.equal(job.state, BatchOperationState.BATCH_OPERATION_STATE_COMPLETED, `${label}: ${job.reason}`);
    assert.equal(job.reason, 'nudge', label);
    const progress = JSON.parse(Buffer.from(job.progressData).toString());
    assert.deepEqual([progress.completeCount, progress.failureCount], [executions.length, 0], label);
    assert.deepEqual(applied.sort(), executions.map((_, index) => `job-1/${index}`), label);
    return writes;
  };
  const total = await run(0);
  for (let failedWrite = 1; failedWrite <= total; failedWrite++) await run(failedWrite);
});

test('a pass whose claim expired does not overwrite the progress of the pass that took over', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  const { store, jobs } = fakeStore();
  let takenOver: BatchOperationRecord | undefined;
  const service = batchService(store, async () => {
    if (!takenOver) {
      t.mock.timers.setTime(Date.now() + 31_000);
      takenOver = { ...jobs.get('job-1')!, nextActionTime: Date.now() + 30_000, progressData: Buffer.from('{"cursor":2}') };
      jobs.set('job-1', takenOver);
    }
    return {};
  });
  await service.startBatchOperation(structuredClone(signalBatch));
  await service.processDueBatchOperations();
  assert.deepEqual(jobs.get('job-1'), takenOver);
});

test('a batch job whose stored data is invalid fails', async () => {
  for (const invalid of [
    { executionsData: Buffer.from('{') }, { progressData: Buffer.from('[]') }, { requestData: Buffer.from([0xff]) },
  ]) {
    const { store, jobs } = fakeStore();
    const service = batchService(store, async () => assert.fail('an invalid job must not be applied'));
    await service.startBatchOperation(structuredClone(signalBatch));
    jobs.set('job-1', { ...jobs.get('job-1')!, ...invalid });
    await service.processDueBatchOperations();
    assert.equal(jobs.get('job-1')!.state, BatchOperationState.BATCH_OPERATION_STATE_FAILED, Object.keys(invalid).join());
  }
});

test('a job stopped while it is processed starts no further targets and keeps its stop reason', async () => {
  const { store, jobs } = fakeStore();
  let applied = 0;
  const service = batchService(store, async () => {
    applied++;
    await service.stopBatchOperation({ namespace: 'default', jobId: 'job-1', reason: 'changed my mind' });
    return {};
  });
  await service.startBatchOperation({
    ...structuredClone(signalBatch), executions: Array.from({ length: 6 }, (_, index) => ({ workflowId: `workflow-${index}` })),
  });
  await service.processDueBatchOperations();
  assert.equal(jobs.get('job-1')!.state, BatchOperationState.BATCH_OPERATION_STATE_FAILED);
  assert.equal(jobs.get('job-1')!.reason, 'changed my mind');
  assert.ok(applied < 6, `${applied} targets were started`);
});

test('a stopped job is not picked up again and the concurrency limit is reported as RESOURCE_EXHAUSTED', async () => {
  const { store, jobs } = fakeStore();
  const service = batchService(store, async () => assert.fail('a stopped job must not be applied'));
  await service.startBatchOperation(structuredClone(signalBatch));
  await service.stopBatchOperation({ namespace: 'default', jobId: 'job-1', reason: 'changed my mind' });
  assert.equal(jobs.get('job-1')?.state, BatchOperationState.BATCH_OPERATION_STATE_FAILED);
  assert.equal(await service.processDueBatchOperations(), 0);

  const limited = batchService(fakeStore({ maxConcurrent: true }).store, async () => ({}));
  await assert.rejects(limited.startBatchOperation(structuredClone(signalBatch)), (error: RpcError) =>
    error.code === status.RESOURCE_EXHAUSTED && error.message === 'Max concurrent batch operations is reached');
});

/**
 * A batch's per-target request may be forwarded over gRPC to the host that owns the target's shard
 * (HistoryShardRequestRouter), which encodes it as the method's protobuf request message. A field that message does
 * not have is dropped on the way, so every field a batch sets must be one the message defines.
 */
test('each workflow batch request keeps all its fields when forwarded to another History host', async () => {
  const methods = workflowServiceDefinition as unknown as Record<string, {
    requestSerialize(value: object): Buffer;
    requestDeserialize(value: Buffer): object;
  }>;
  for (const [operationName, operation] of [
    ['terminationOperation', { identity: 'operator' }],
    ['signalOperation', { signal: 'wake-up', identity: 'operator' }],
    ['cancellationOperation', { identity: 'operator', reason: 'stop' }],
    ['deletionOperation', { identity: 'operator' }],
  ] as const) {
    const { store } = fakeStore();
    const forwarded: Array<{ method: string; lostFields: string[]; targetWorkflowId: unknown }> = [];
    const service = batchService(store, async (method, request) => {
      const definition = methods[method]!;
      const decoded = JSON.parse(JSON.stringify(definition.requestDeserialize(definition.requestSerialize(request)))) as
        Record<string, unknown>;
      const lostFields = Object.entries(request)
        .filter(([field, value]) => value !== undefined && value !== null && value !== '' && value !== false &&
          !(field in decoded))
        .map(([field]) => field);
      const targetWorkflowId = (decoded.workflowExecution as { workflowId?: string } | undefined)?.workflowId;
      forwarded.push({ method, lostFields, targetWorkflowId });
      return {};
    });
    await service.startBatchOperation({
      namespace: 'default', jobId: `job-${operationName}`, reason: 'cleanup', [operationName]: operation,
      executions: [{ workflowId: 'a' }],
    });
    assert.equal(await service.processDueBatchOperations(), 1);
    assert.equal(forwarded.length, 1, operationName);
    assert.deepEqual(forwarded[0]!.lostFields, [], `${operationName}: ${forwarded[0]!.method} loses fields when forwarded`);
    assert.equal(forwarded[0]!.targetWorkflowId, 'a', `${operationName}: the forwarded request names its target`);
  }
});
