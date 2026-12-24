import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Server, ServerCredentials, type UntypedServiceImplementation } from '@grpc/grpc-js';
import { DEFAULT_HISTORY_SHARD_COUNT, workflowHistoryShardId } from '../src/history/history-shards.js';
import { temporal } from '../src/temporal-proto.js';
import { adminServiceDefinition, workflowServiceDefinition } from '../src/transport/proto-service.js';
import {
  startControlPlaneHarness,
  testHistoryShardCount,
  type ControlPlaneHarness,
} from './support/control-plane-harness.js';
import {
  command,
  enums,
  eventNames,
  expectRpcError,
  registerNamespace,
  status,
  timestampMs,
  WorkflowDriver,
  type RpcResponse,
} from './support/workflow-driver.js';

const { IndexedValueType, NamespaceRestoreState, TaskQueueType, WorkflowExecutionStatus } = enums;
/** temporal.server.api.enums.v1 values used by the AdminService responses. */
const healthStateServing = 1;
const workflowExecutionStateRunning = 2;
const workflowExecutionStateCompleted = 3;
const taskTypeUserTimer = 14;
const historyTaskCategoryTransfer = 1;
const historyTaskCategoryTimer = 2;
const encodingTypeProto3 = enums.EncodingType.ENCODING_TYPE_PROTO3;

async function withHarness(body: (harness: ControlPlaneHarness) => Promise<void>): Promise<void> {
  const harness = await startControlPlaneHarness();
  try {
    await body(harness);
  } finally {
    await harness.close();
  }
}

async function registerWithDriver(harness: ControlPlaneHarness, namespace: string): Promise<{
  driver: WorkflowDriver;
  namespaceId: string;
}> {
  await registerNamespace(harness, namespace);
  const described = await harness.rpc('describeNamespace', { namespace });
  return { driver: new WorkflowDriver(harness, namespace), namespaceId: String(described.namespaceInfo.id) };
}

/**
 * The harness's WorkflowService places executions on the default shard count while its AdminService
 * is configured with four shards; a workflow ID whose shard is the same under both keeps the
 * shard-addressed assertions meaningful whichever count History ends up using.
 */
function workflowIdOnSharedShard(namespaceId: string, prefix: string): string {
  for (let index = 0; ; index += 1) {
    const workflowId = `${prefix}-${index}`;
    const shard = workflowHistoryShardId(namespaceId, workflowId, DEFAULT_HISTORY_SHARD_COUNT);
    if (shard === workflowHistoryShardId(namespaceId, workflowId, testHistoryShardCount)) return workflowId;
  }
}

function decodeBatch(blob: RpcResponse): number[] {
  assert.equal(blob.encodingType, encodingTypeProto3);
  return temporal.api.history.v1.History.decode(blob.data as Uint8Array).events.map(event => Number(event.eventId));
}

/** Follows GetWorkflowExecutionRawHistoryV2 page tokens and returns the event IDs of every page. */
async function rawHistoryPages(harness: ControlPlaneHarness, request: Record<string, unknown>): Promise<number[][]> {
  const pages: number[][] = [];
  let nextPageToken: Uint8Array | undefined;
  do {
    const page = await harness.admin('getWorkflowExecutionRawHistoryV2', {
      ...request, ...(nextPageToken ? { nextPageToken } : {}),
    });
    pages.push((page.historyBatches as RpcResponse[]).flatMap(decodeBatch));
    nextPageToken = page.nextPageToken?.length ? page.nextPageToken : undefined;
  } while (nextPageToken && pages.length < 50);
  return pages;
}

async function startFakeRemoteCluster(
  metadata: Record<string, unknown>,
): Promise<{ address: string; close(): Promise<void> }> {
  const server = new Server();
  const answer = (_call: unknown, callback: (error: null, response: Record<string, unknown>) => void): void => {
    callback(null, metadata);
  };
  server.addService(workflowServiceDefinition, { getClusterInfo: answer } as UntypedServiceImplementation);
  server.addService(adminServiceDefinition, { describeCluster: answer } as UntypedServiceImplementation);
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (error, boundPort) => {
      if (error) reject(error);
      else resolve(boundPort);
    });
  });
  return {
    address: `127.0.0.1:${port}`,
    close: () => new Promise<void>(resolve => server.tryShutdown(() => resolve())),
  };
}

// --- Cluster and namespace metadata -------------------------------------------------------------

test('describeCluster reports the cluster identity, shard count, stores, and failover versioning', async () => {
  await withHarness(async harness => {
    const cluster = await harness.admin('describeCluster', {});
    assert.equal(cluster.clusterName, 'test-cluster');
    assert.equal(cluster.clusterId, 'test-cluster-id');
    assert.equal(cluster.historyShardCount, 4);
    assert.equal(cluster.persistenceStore, 'sqlite');
    assert.equal(cluster.visibilityStore, 'sqlite');
    assert.equal(Number(cluster.failoverVersionIncrement), 10);
    assert.equal(Number(cluster.initialFailoverVersion), 1);
    assert.equal(cluster.isGlobalNamespaceEnabled, true);
    assert.equal(cluster.httpAddress, '127.0.0.1:7243');
    assert.match(cluster.serverVersion, /^\d+\.\d+\.\d+/);
    assert.ok(cluster.supportedClients['temporal-go'], 'supported SDK versions are advertised');

    const named = await harness.admin('describeCluster', { clusterName: 'test-cluster' });
    assert.equal(named.clusterId, 'test-cluster-id');
    await expectRpcError(harness.admin('describeCluster', { clusterName: 'no-such-cluster' }), status.NOT_FOUND);
  });
});

test('admin listClusters returns full cluster metadata and paginates over remote clusters added via admin', async () => {
  await withHarness(async harness => {
    const remote = await startFakeRemoteCluster({
      clusterName: 'remote-cluster',
      clusterId: 'remote-cluster-id',
      historyShardCount: 8,
      initialFailoverVersion: 2,
      failoverVersionIncrement: 10,
      isGlobalNamespaceEnabled: true,
    });
    try {
      assert.deepEqual({ ...await harness.admin('addOrUpdateRemoteCluster', {
        frontendAddress: remote.address, enableRemoteClusterConnection: true,
      }) }, {});
      const clusters: RpcResponse[] = [];
      const pageSizes: number[] = [];
      let nextPageToken: Uint8Array | undefined;
      do {
        const page = await harness.admin('listClusters', { pageSize: 1, ...(nextPageToken ? { nextPageToken } : {}) });
        clusters.push(...page.clusters as RpcResponse[]);
        pageSizes.push(page.clusters.length);
        nextPageToken = page.nextPageToken?.length ? page.nextPageToken : undefined;
      } while (nextPageToken && pageSizes.length < 10);
      assert.ok(pageSizes.length >= 2 && pageSizes.every(size => size <= 1), `pages: ${pageSizes}`);
      assert.deepEqual(clusters.map(cluster => cluster.clusterName).sort(), ['remote-cluster', 'test-cluster']);

      const local = clusters.find(cluster => cluster.clusterName === 'test-cluster')!;
      assert.equal(local.clusterId, 'test-cluster-id');
      assert.equal(local.clusterAddress, '127.0.0.1:7233');
      assert.equal(local.httpAddress, '127.0.0.1:7243');
      assert.equal(local.historyShardCount, 4);
      assert.equal(Number(local.failoverVersionIncrement), 10);
      assert.equal(Number(local.initialFailoverVersion), 1);
      assert.equal(local.isGlobalNamespaceEnabled, true);
      assert.equal(local.isConnectionEnabled, true);

      const added = clusters.find(cluster => cluster.clusterName === 'remote-cluster')!;
      assert.equal(added.clusterId, 'remote-cluster-id');
      assert.equal(added.clusterAddress, remote.address);
      assert.equal(added.historyShardCount, 8);
      assert.equal(Number(added.initialFailoverVersion), 2);
      assert.equal(Number(added.failoverVersionIncrement), 10);
      assert.equal(added.isConnectionEnabled, true);
      assert.equal(added.isReplicationEnabled, false);

      assert.deepEqual({ ...await harness.admin('removeRemoteCluster', { clusterName: 'remote-cluster' }) }, {});
      const after = await harness.admin('listClusters', {});
      assert.deepEqual((after.clusters as RpcResponse[]).map(cluster => cluster.clusterName), ['test-cluster']);
      await expectRpcError(harness.admin('removeRemoteCluster', { clusterName: 'remote-cluster' }), status.NOT_FOUND);
    } finally {
      await remote.close();
    }
  });
});

test('getNamespace returns info, config, and replication for a namespace by name or ID', async () => {
  await withHarness(async harness => {
    await harness.rpc('registerNamespace', {
      namespace: 'orders',
      description: 'order processing',
      ownerEmail: 'owner@example.com',
      workflowExecutionRetentionPeriod: { seconds: 3 * 86_400 },
      data: { team: 'payments' },
    });
    const namespaceId = String((await harness.rpc('describeNamespace', { namespace: 'orders' })).namespaceInfo.id);

    const byName = await harness.admin('getNamespace', { namespace: 'orders' });
    assert.equal(byName.info.id, namespaceId);
    assert.equal(byName.info.name, 'orders');
    assert.equal(byName.info.description, 'order processing');
    assert.equal(byName.info.ownerEmail, 'owner@example.com');
    assert.equal(byName.info.state, enums.NamespaceState.NAMESPACE_STATE_REGISTERED);
    assert.deepEqual({ ...byName.info.data }, { team: 'payments' });
    assert.equal(Number(byName.config.workflowExecutionRetentionTtl.seconds), 3 * 86_400);
    assert.equal(byName.replicationConfig.activeClusterName, 'test-cluster');
    assert.deepEqual((byName.replicationConfig.clusters as RpcResponse[]).map(cluster => cluster.clusterName),
      ['test-cluster']);
    assert.equal(byName.isGlobalNamespace, false);
    assert.equal(byName.restoreInfo, null, 'a namespace that was never restored has no restore info');

    const byId = await harness.admin('getNamespace', { id: namespaceId });
    assert.equal(byId.info.name, 'orders');
    assert.equal(Number(byId.configVersion), Number(byName.configVersion));

    await expectRpcError(harness.admin('getNamespace', { namespace: 'missing' }), status.NOT_FOUND);
    await expectRpcError(harness.admin('getNamespace', { id: randomUUID() }), status.NOT_FOUND);
    await expectRpcError(harness.admin('getNamespace', {}), status.INVALID_ARGUMENT);
  });
});

test('search attributes added and removed through the AdminService are the namespace\'s custom attributes', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    assert.deepEqual({ ...await harness.admin('addSearchAttributes', {
      namespace: 'orders',
      searchAttributes: {
        CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
        OrderTotal: IndexedValueType.INDEXED_VALUE_TYPE_DOUBLE,
      },
    }) }, {});
    const listed = await harness.operator('listSearchAttributes', { namespace: 'orders' });
    assert.deepEqual({ ...listed.customAttributes }, {
      CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      OrderTotal: IndexedValueType.INDEXED_VALUE_TYPE_DOUBLE,
    });

    const fetched = await harness.admin('getSearchAttributes', { namespace: 'orders' });
    assert.equal(fetched.systemAttributes.WorkflowId, IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD);
    assert.equal(fetched.systemAttributes.CloseTime, IndexedValueType.INDEXED_VALUE_TYPE_DATETIME);
    assert.equal('CustomerId' in fetched.systemAttributes, false);

    await expectRpcError(harness.admin('addSearchAttributes', {
      namespace: 'orders', searchAttributes: { TaskQueue: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD },
    }), status.INVALID_ARGUMENT, /TaskQueue/);
    assert.deepEqual({ ...await harness.admin('removeSearchAttributes', {
      namespace: 'orders', searchAttributes: ['OrderTotal'],
    }) }, {});
    assert.deepEqual({ ...(await harness.operator('listSearchAttributes', { namespace: 'orders' })).customAttributes }, {
      CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
    });
    await expectRpcError(harness.admin('getSearchAttributes', { namespace: 'missing' }), status.NOT_FOUND);
  });
});

// --- Mutable state, shards, and health ----------------------------------------------------------

test('describeMutableState reflects a running workflow with a pending timer and a closed one', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    const runId = await driver.start('timer-wf', { taskQueue: 'timer-queue' });
    const task = await driver.pollWorkflowTask('timer-queue');
    const before = Date.now();
    await driver.completeWorkflowTask(task, [command.startTimer('nap', 3_600)]);

    const described = await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'timer-wf', runId },
    });
    assert.equal(described.historyAddr, '127.0.0.1:7234');
    assert.ok(Number(described.shardId) >= 1, 'the execution lives on a History shard');
    const state = described.databaseMutableState;
    assert.equal(Number(state.nextEventId), 6, 'events 1-5: started, WT scheduled/started/completed, timer started');
    assert.equal(state.executionInfo.namespaceId, namespaceId);
    assert.equal(state.executionInfo.workflowId, 'timer-wf');
    assert.equal(state.executionInfo.taskQueue, 'timer-queue');
    assert.equal(state.executionInfo.workflowTypeName, 'test-workflow');
    assert.equal(Number(state.executionInfo.lastCompletedWorkflowTaskStartedEventId), 3);
    assert.equal(Number(state.executionInfo.workflowTaskScheduledEventId), 0, 'no workflow task is pending');
    assert.equal(state.executionState.runId, runId);
    assert.equal(state.executionState.state, workflowExecutionStateRunning);
    assert.equal(state.executionState.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert.deepEqual(Object.keys(state.timerInfos), ['nap']);
    assert.equal(Number(state.timerInfos.nap.startedEventId), 5);
    const expiry = timestampMs(state.timerInfos.nap.expiryTime);
    assert.ok(expiry >= before + 3_599_000 && expiry <= Date.now() + 3_601_000, 'the timer expires an hour out');

    // Without a run ID the current run is described.
    const current = await harness.admin('describeMutableState', { namespace: 'orders', execution: { workflowId: 'timer-wf' } });
    assert.equal(current.databaseMutableState.executionState.runId, runId);

    await driver.startAndComplete('done-wf', [command.completeWorkflow('ok')]);
    const closed = (await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'done-wf' },
    })).databaseMutableState;
    assert.equal(closed.executionState.state, workflowExecutionStateCompleted);
    assert.equal(closed.executionState.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.equal(Number(closed.nextEventId), 6);

    await expectRpcError(harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'never-started' },
    }), status.NOT_FOUND);
    await expectRpcError(harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'timer-wf', runId: randomUUID() },
    }), status.NOT_FOUND);
    await expectRpcError(harness.admin('describeMutableState', {
      namespace: 'missing', execution: { workflowId: 'timer-wf' },
    }), status.NOT_FOUND);
    await expectRpcError(harness.admin('describeMutableState', { namespace: 'orders' }), status.INVALID_ARGUMENT);
  });
});

test('describeMutableState reports the start request ID as the execution\'s createRequestId', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    const runId = await driver.start('dedupe-wf', { requestId: 'create-dedupe-wf' });
    const described = await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'dedupe-wf', runId },
    });
    assert.equal(described.databaseMutableState.executionState.createRequestId, 'create-dedupe-wf');
  });
});

test('describeMutableState reports the sticky timeout and the attempt of a retried workflow task', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    const runId = await driver.start('sticky-wf');
    const describe = async () => (await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'sticky-wf', runId },
    })).databaseMutableState.executionInfo;
    await driver.completeWorkflowTask(await driver.pollWorkflowTask('sticky-wf-queue'), [], {
      stickyAttributes: { workerTaskQueue: { name: 'host-1', kind: 2, normalName: 'sticky-wf-queue' }, scheduleToStartTimeout: { seconds: 7 } },
    });
    const sticky = await describe();
    assert.equal(sticky.stickyTaskQueue, 'host-1');
    assert.equal(Number(sticky.stickyScheduleToStartTimeout.seconds), 7);

    await driver.start('retried-wf');
    const task = await driver.pollWorkflowTask('retried-wf-queue');
    await driver.rpc('respondWorkflowTaskFailed', { taskToken: task.taskToken, cause: 23, failure: { message: 'bug' } });
    assert.equal((await driver.pollWorkflowTask('retried-wf-queue')).attempt, 2);
    const retried = (await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'retried-wf' },
    })).databaseMutableState.executionInfo;
    assert.equal(retried.workflowTaskAttempt, 2);
  });
});

test('describeMutableState reports the first run\'s execution deadline for a retried run', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    const deadline = async () => timestampMs((await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'deadline-wf' },
    })).databaseMutableState.executionInfo.workflowExecutionExpirationTime);
    const firstRunId = await driver.start('deadline-wf', {
      workflowExecutionTimeout: { seconds: 60 }, retryPolicy: { initialInterval: { nanos: 1_000_000 }, maximumAttempts: 2 },
    });
    const task = await driver.pollWorkflowTask('deadline-wf-queue');
    const first = await deadline();
    await new Promise(resolve => setTimeout(resolve, 20));
    await driver.completeWorkflowTask(task, [command.failWorkflow('boom')]);
    assert.notEqual((await driver.describe('deadline-wf')).workflowExecutionInfo.execution.runId, firstRunId);
    assert.equal(await deadline(), first);
  });
});

test('describeHistoryHost needs exactly one selector and locates the shard of an execution', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    const workflowId = workflowIdOnSharedShard(namespaceId, 'located');
    const runId = await driver.start(workflowId);

    const oneSelector = /must provide one and only one/;
    await expectRpcError(harness.admin('describeHistoryHost', {}), status.INVALID_ARGUMENT, oneSelector);
    await expectRpcError(harness.admin('describeHistoryHost', { shardId: 1, hostAddress: '127.0.0.1:7234' }),
      status.INVALID_ARGUMENT, oneSelector);
    await expectRpcError(harness.admin('describeHistoryHost', { namespace: 'orders' }),
      status.INVALID_ARGUMENT, oneSelector);

    const byShard = await harness.admin('describeHistoryHost', { shardId: 2 });
    assert.ok(byShard.shardIds.includes(2), 'the host owning shard 2 lists it');
    assert.equal(byShard.shardsNumber, byShard.shardIds.length);
    assert.equal(byShard.address, '127.0.0.1:7234');

    const byExecution = await harness.admin('describeHistoryHost', {
      namespace: 'orders', workflowExecution: { workflowId, runId },
    });
    const executionShard = Number((await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId, runId },
    })).shardId);
    assert.ok(executionShard >= 1 && executionShard <= testHistoryShardCount, `shard ${executionShard} is in 1..4`);
    assert.ok(byExecution.shardIds.includes(executionShard), 'the host owning the execution\'s shard is described');
    assert.equal(byExecution.shardsNumber, byExecution.shardIds.length);
    assert.equal(byExecution.address, '127.0.0.1:7234');

    await expectRpcError(harness.admin('describeHistoryHost', {
      namespace: 'missing', workflowExecution: { workflowId, runId },
    }), status.NOT_FOUND);
  });
});

test('getShard returns the owned shard record and deepHealthCheck reports a serving History host', async () => {
  await withHarness(async harness => {
    const shard = (await harness.admin('getShard', { shardId: 1 })).shardInfo;
    assert.equal(shard.shardId, 1);
    assert.ok(Number(shard.rangeId) >= 1, 'an acquired shard has a positive range ID');
    assert.ok(shard.owner.length > 0, 'the shard records its owner');
    await expectRpcError(harness.admin('getShard', { shardId: 0 }), status.INVALID_ARGUMENT);

    const health = await harness.admin('deepHealthCheck', {});
    assert.equal(health.state, healthStateServing);
    const history = (health.services as RpcResponse[]).find(service => service.service === 'history');
    assert.ok(history, 'the History service is reported');
    assert.equal(history.state, healthStateServing);
    assert.deepEqual((history.hosts as RpcResponse[]).map(host => [host.address, host.state]),
      [['127.0.0.1:7234', healthStateServing]]);
  });
});

// --- History tasks ------------------------------------------------------------------------------

test('listHistoryTasks and removeTask validate the shard, task category, and task range', async () => {
  await withHarness(async harness => {
    await expectRpcError(harness.admin('listHistoryTasks', {
      shardId: 0, category: historyTaskCategoryTransfer, taskRange: {},
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('listHistoryTasks', { shardId: 1, category: 0, taskRange: {} }),
      status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('listHistoryTasks', { shardId: 1, category: 99, taskRange: {} }),
      status.INVALID_ARGUMENT, /category/);
    await expectRpcError(harness.admin('listHistoryTasks', { shardId: 1, category: historyTaskCategoryTimer }),
      status.INVALID_ARGUMENT, /[Tt]ask range/);

    await expectRpcError(harness.admin('removeTask', { shardId: 0, category: historyTaskCategoryTimer, taskId: 1 }),
      status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('removeTask', { shardId: 1, category: 42, taskId: 1 }),
      status.INVALID_ARGUMENT, /category/);
  });
});

test('listHistoryTasks lists a pending user timer task and removeTask deletes it', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    const workflowId = workflowIdOnSharedShard(namespaceId, 'timer-task');
    const { runId } = await driver.startAndComplete(workflowId, [command.startTimer('nap', 3_600)]);
    const shardId = Number((await harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId, runId },
    })).shardId);
    const taskRange = {
      inclusiveMinTaskKey: { taskId: 0, fireTime: { seconds: 0, nanos: 0 } },
      exclusiveMaxTaskKey: { taskId: 0, fireTime: { seconds: Math.floor(Date.now() / 1_000) + 10 * 86_400, nanos: 0 } },
    };
    const timerTasks = async (): Promise<RpcResponse[]> => ((await harness.admin('listHistoryTasks', {
      shardId, category: historyTaskCategoryTimer, taskRange, batchSize: 100,
    })).tasks as RpcResponse[]).filter(task => task.workflowId === workflowId);

    const [timer, ...others] = (await timerTasks()).filter(task => task.taskType === taskTypeUserTimer);
    assert.ok(timer, 'the pending user timer has a timer-queue task');
    assert.equal(others.length, 0);
    assert.equal(timer.namespaceId, namespaceId);
    assert.equal(timer.runId, runId);
    assert.ok(timestampMs(timer.fireTime) > Date.now() + 3_500_000, 'the task fires when the timer expires');

    assert.deepEqual({ ...await harness.admin('removeTask', {
      shardId, category: historyTaskCategoryTimer, taskId: timer.taskId, visibilityTime: timer.fireTime,
    }) }, {});
    assert.deepEqual((await timerTasks()).filter(task => task.taskType === taskTypeUserTimer), []);
  });
});

// --- Raw history --------------------------------------------------------------------------------

test('getWorkflowExecutionRawHistoryV2 returns the run\'s events as proto3 blobs, page by page', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    const { runId } = await driver.startAndComplete('raw-wf', [command.startTimer('nap', 3_600)]);
    const history = await driver.history('raw-wf');
    assert.deepEqual(eventNames(history), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED',
      'WORKFLOW_TASK_COMPLETED', 'TIMER_STARTED',
    ]);
    const version = Number(history.at(-1)!.version);
    // A range ending just past the last event (exclusive end) and with no start covers the whole run.
    const fullRange = {
      namespaceId,
      execution: { workflowId: 'raw-wf', runId },
      endEventId: history.length + 1,
      endEventVersion: version,
    };

    const whole = await harness.admin('getWorkflowExecutionRawHistoryV2', { ...fullRange, maximumPageSize: 100 });
    assert.ok(whole.historyBatches.length >= 1);
    assert.deepEqual((whole.historyBatches as RpcResponse[]).flatMap(decodeBatch), [1, 2, 3, 4, 5]);
    assert.equal(whole.nextPageToken.length, 0, 'everything fit on one page');

    const pages = await rawHistoryPages(harness, { ...fullRange, maximumPageSize: 1 });
    assert.ok(pages.length > 1, `a page size of one splits the history (got ${pages.length} pages)`);
    assert.deepEqual(pages.flat(), [1, 2, 3, 4, 5], 'pages are contiguous, ordered, and non-overlapping');
  });
});

test('getWorkflowExecutionRawHistoryV2 validates the run, page size, range, and page token', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    const { runId } = await driver.startAndComplete('raw-wf', [command.startTimer('nap', 3_600)]);
    const other = await driver.startAndComplete('other-wf', [command.startTimer('nap', 3_600)]);
    const range = { endEventId: 6, endEventVersion: 0, maximumPageSize: 1 };

    await expectRpcError(harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf' }, ...range,
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf', runId }, ...range, maximumPageSize: 0,
    }), status.INVALID_ARGUMENT);
    const fullHistory = await harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf', runId }, maximumPageSize: 10,
    });
    assert.ok(fullHistory.historyBatches.length > 0, 'an omitted range requests the full history');
    assert.equal(fullHistory.nextPageToken.length, 0);
    await expectRpcError(harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf', runId }, startEventId: -1, ...range,
    }), status.INVALID_ARGUMENT, /startEventId/);
    await expectRpcError(harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf', runId: randomUUID() }, ...range,
    }), status.NOT_FOUND);

    const first = await harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf', runId }, ...range,
    });
    assert.ok(first.nextPageToken.length > 0);
    await expectRpcError(harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'other-wf', runId: other.runId }, ...range, nextPageToken: first.nextPageToken,
    }), status.INVALID_ARGUMENT, /token/i);
    await expectRpcError(harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf', runId }, ...range, nextPageToken: Buffer.from('not-a-token'),
    }), status.INVALID_ARGUMENT, /token/i);
  });
});

test('getWorkflowExecutionRawHistoryV2 returns one blob per persisted event batch and the version history', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    const { runId } = await driver.startAndComplete('raw-wf', [command.startTimer('nap', 3_600)]);
    const response = await harness.admin('getWorkflowExecutionRawHistoryV2', {
      namespaceId, execution: { workflowId: 'raw-wf', runId }, endEventId: 6, endEventVersion: 0, maximumPageSize: 100,
    });
    // Start (1-2), WorkflowTaskStarted (3), and WorkflowTaskCompleted + TimerStarted (4-5) are three transactions.
    assert.deepEqual((response.historyBatches as RpcResponse[]).map(decodeBatch), [[1, 2], [3], [4, 5]]);
    assert.ok(response.versionHistory, 'the target version history is returned');
    assert.equal(Number((response.versionHistory.items as RpcResponse[]).at(-1)!.eventId), 5);
  });
});

// --- Admin visibility and deletion --------------------------------------------------------------

test('admin countExecutions counts by query and groups by execution status', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    await driver.start('running-1');
    await driver.start('running-2');
    await driver.startAndComplete('finished', [command.completeWorkflow('done')]);

    assert.equal(Number((await harness.admin('countExecutions', { namespace: 'orders', query: '' })).count), 3);
    assert.equal(Number((await harness.admin('countExecutions', {
      namespace: 'orders', query: 'WorkflowId = "running-1"',
    })).count), 1);
    assert.equal(Number((await harness.admin('countExecutions', {
      namespace: 'orders', query: 'ExecutionStatus = "Completed"',
    })).count), 1);

    const grouped = await harness.admin('countExecutions', { namespace: 'orders', query: 'GROUP BY ExecutionStatus' });
    assert.equal(Number(grouped.count), 3);
    const groups = Object.fromEntries((grouped.groups as RpcResponse[]).map(group => [
      JSON.parse(Buffer.from(group.groupValues[0].data).toString('utf8')), Number(group.count),
    ]));
    assert.deepEqual(groups, { Running: 2, Completed: 1 });

    await expectRpcError(harness.admin('countExecutions', { namespace: 'orders', query: 'Bogus = 1' }),
      status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('countExecutions', { namespace: 'missing', query: '' }), status.NOT_FOUND);
  });
});

test('admin listExecutions lists the namespace\'s executions page by page', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    const runA = await driver.start('exec-a');
    const runB = await driver.start('exec-b');

    const first = await harness.admin('listExecutions', { namespace: 'orders', query: '', pageSize: 1 });
    assert.equal(first.executions.length, 1);
    assert.ok(first.nextPageToken.length > 0);
    const second = await harness.admin('listExecutions', {
      namespace: 'orders', query: '', pageSize: 1, nextPageToken: first.nextPageToken,
    });
    const executions = [...first.executions, ...second.executions] as RpcResponse[];
    assert.deepEqual(executions.map(execution => [execution.businessId, execution.runId]).sort(),
      [['exec-a', runA], ['exec-b', runB]]);
    for (const execution of executions) {
      assert.equal(execution.namespace, 'orders');
      assert.equal(execution.namespaceId, namespaceId);
      assert.equal(execution.state, workflowExecutionStateRunning);
    }
    const filtered = await harness.admin('listExecutions', { namespace: 'orders', query: 'WorkflowId = "exec-b"' });
    assert.deepEqual((filtered.executions as RpcResponse[]).map(execution => execution.businessId), ['exec-b']);
  });
});

test('admin deleteWorkflowExecution force-deletes a running workflow', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    const runId = await driver.start('doomed');
    await driver.start('survivor');

    const response = await harness.admin('deleteWorkflowExecution', {
      namespace: 'orders', execution: { workflowId: 'doomed', runId },
    });
    assert.deepEqual([...response.warnings], []);
    await expectRpcError(driver.describe('doomed', runId), status.NOT_FOUND);
    await expectRpcError(harness.admin('describeMutableState', {
      namespace: 'orders', execution: { workflowId: 'doomed', runId },
    }), status.NOT_FOUND);
    assert.equal(Number((await harness.admin('countExecutions', {
      namespace: 'orders', query: 'WorkflowId = "doomed"',
    })).count), 0);
    assert.equal((await driver.describe('survivor')).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);

    // The workflow ID is free again.
    const restarted = await driver.start('doomed');
    assert.notEqual(restarted, runId);

    await expectRpcError(harness.admin('deleteWorkflowExecution', {
      namespace: 'orders', execution: { workflowId: 'never-started' },
    }), status.NOT_FOUND);
    await expectRpcError(harness.admin('deleteWorkflowExecution', {
      namespace: 'missing', execution: { workflowId: 'doomed' },
    }), status.NOT_FOUND);
  });
});

test('force-deleting a run that no longer exists succeeds with a warning', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    const runId = await driver.start('doomed');
    await harness.admin('deleteWorkflowExecution', { namespace: 'orders', execution: { workflowId: 'doomed', runId } });
    // forcedeleteworkflowexecution: "Unable to load mutable state. Skipping workflow history deletion."
    const again = await harness.admin('deleteWorkflowExecution', {
      namespace: 'orders', execution: { workflowId: 'doomed', runId },
    });
    assert.equal(again.warnings.length, 1);
    assert.match(again.warnings[0], /Unable to load mutable state/);
  });
});

test('refreshWorkflowTasks validates its target and leaves the workflow\'s tasks intact', async () => {
  await withHarness(async harness => {
    const { driver, namespaceId } = await registerWithDriver(harness, 'orders');
    await expectRpcError(harness.admin('refreshWorkflowTasks', { execution: { workflowId: 'x' } }),
      status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('refreshWorkflowTasks', { namespaceId, execution: {} }),
      status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('refreshWorkflowTasks', { namespaceId: randomUUID(), execution: { workflowId: 'x' } }),
      status.NOT_FOUND);
    await expectRpcError(harness.admin('refreshWorkflowTasks', { namespaceId, execution: { workflowId: 'never-started' } }),
      status.NOT_FOUND);

    await driver.start('refreshed', { taskQueue: 'refresh-queue' });
    assert.deepEqual({ ...await harness.admin('refreshWorkflowTasks', {
      namespaceId, execution: { workflowId: 'refreshed' },
    }) }, {});
    // The pending workflow task is still delivered on its task queue, exactly once.
    const task = await driver.pollWorkflowTask('refresh-queue');
    assert.equal(task.workflowExecution.workflowId, 'refreshed');
    await driver.completeWorkflowTask(task, [command.completeWorkflow('done')]);
    assert.equal((await driver.describe('refreshed')).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.equal(await driver.pollWorkflowTaskOrNone('refresh-queue'), undefined);
  });
});

// --- Admin batch operations and namespace restore -----------------------------------------------

test('startAdminBatchOperation validates its request and runs a delegated terminate batch', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    await driver.start('victim');
    await driver.start('bystander');
    const terminate = enums.BatchOperationType.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW;
    const base = {
      namespace: 'orders', executions: [{ workflowId: 'victim' }], reason: 'cleanup', jobId: 'job-1',
      identity: 'operator', delegationOperation: terminate,
    };
    const start = (overrides: Record<string, unknown>): Promise<RpcResponse> =>
      harness.admin('startAdminBatchOperation', { ...base, ...overrides });

    await expectRpcError(start({ reason: '' }), status.INVALID_ARGUMENT);
    await expectRpcError(start({ namespace: '' }), status.INVALID_ARGUMENT);
    await expectRpcError(start({ executions: [] }), status.INVALID_ARGUMENT);
    await expectRpcError(start({ visibilityQuery: 'WorkflowId = "victim"' }), status.INVALID_ARGUMENT, /mutually exclusive/);
    await expectRpcError(start({ jobId: '' }), status.INVALID_ARGUMENT, /JobId/);
    await expectRpcError(start({ jobId: 'has:colon' }), status.INVALID_ARGUMENT, /JobId/);
    await expectRpcError(start({ delegationOperation: 0 }), status.INVALID_ARGUMENT);
    await expectRpcError(start({ namespace: 'missing' }), status.NOT_FOUND);

    const started = await start({});
    assert.ok(String(started.workflowId).includes('job-1'), `batch workflow ID ${started.workflowId} names the job`);
    await expectRpcError(start({}), status.ALREADY_EXISTS);
    for (let pass = 0; pass < 5 && await harness.service.processDueBatchOperations() > 0; pass += 1) {
      // Drain the batch.
    }
    assert.equal((await driver.describe('victim')).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.equal((await driver.describe('bystander')).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
  });
});

test('startAdminBatchOperation accepts a refresh-tasks batch', async () => {
  await withHarness(async harness => {
    const { driver } = await registerWithDriver(harness, 'orders');
    await driver.start('refresh-target');
    const started = await harness.admin('startAdminBatchOperation', {
      namespace: 'orders', executions: [{ workflowId: 'refresh-target' }], reason: 'repair', jobId: 'refresh-1',
      refreshTasksOperation: {},
    });
    assert.ok(String(started.workflowId).includes('refresh-1'));
  });
});

test('closeNamespaceRestore closes the current restore once and rejects mismatched requests', async () => {
  await withHarness(async harness => {
    const { namespaceId } = await registerWithDriver(harness, 'restorable');
    await registerNamespace(harness, 'never-restored');
    const neverRestoredId = String((await harness.rpc('describeNamespace', { namespace: 'never-restored' })).namespaceInfo.id);
    await harness.operator('softDeleteNamespace', { namespace: 'restorable' });
    await harness.operator('restoreNamespace', { namespace: 'restorable' });
    const restore = await harness.operator('describeNamespaceRestore', { namespace: 'restorable' });
    assert.equal(restore.state, NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING);
    const restoreId = String(restore.runId);
    const running = (await harness.admin('getNamespace', { namespace: 'restorable' })).restoreInfo;
    assert.equal(running.restoreId, restoreId);
    assert.equal(running.hostCluster, 'test-cluster');
    assert.equal(running.state, NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING);
    assert.equal(running.closeTime, null);

    const close = (overrides: Record<string, unknown>): Promise<RpcResponse> => harness.admin('closeNamespaceRestore', {
      namespaceId, restoreId, state: NamespaceRestoreState.NAMESPACE_RESTORE_STATE_COMPLETED, ...overrides,
    });
    await expectRpcError(close({ state: NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING }), status.INVALID_ARGUMENT);
    await expectRpcError(close({ restoreId: '' }), status.INVALID_ARGUMENT);
    await expectRpcError(close({ namespaceId: randomUUID() }), status.NOT_FOUND);
    await expectRpcError(close({ restoreId: randomUUID() }), status.FAILED_PRECONDITION);
    await expectRpcError(close({ namespaceId: neverRestoredId }), status.FAILED_PRECONDITION);

    assert.deepEqual({ ...await close({}) }, {});
    const closed = (await harness.admin('getNamespace', { namespace: 'restorable' })).restoreInfo;
    assert.equal(closed.restoreId, restoreId);
    assert.equal(closed.state, NamespaceRestoreState.NAMESPACE_RESTORE_STATE_COMPLETED);
    assert.ok(timestampMs(closed.closeTime) >= timestampMs(closed.startTime));
    assert.deepEqual({ ...await close({}) }, {}, 'closing again in the same state is idempotent');
    await expectRpcError(close({ state: NamespaceRestoreState.NAMESPACE_RESTORE_STATE_FAILED }),
      status.FAILED_PRECONDITION);
  });
});

// --- Matching-backed RPCs (the harness has no Matching client) ----------------------------------

test('Matching-backed admin RPCs validate their arguments before reporting Matching UNAVAILABLE', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    const workflowQueue = TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    await expectRpcError(harness.admin('getTaskQueueUserData', {
      namespace: 'orders', taskQueue: '', taskQueueType: workflowQueue,
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('getTaskQueueUserData', {
      namespace: 'orders', taskQueue: 'queue', taskQueueType: TaskQueueType.TASK_QUEUE_TYPE_UNSPECIFIED,
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('getTaskQueueUserData', {
      namespace: 'missing', taskQueue: 'queue', taskQueueType: workflowQueue,
    }), status.NOT_FOUND);
    await expectRpcError(harness.admin('getTaskQueueUserData', {
      namespace: 'orders', taskQueue: 'queue', taskQueueType: workflowQueue,
    }), status.UNAVAILABLE);

    await expectRpcError(harness.admin('getTaskQueueTasks', {
      namespace: 'orders', taskQueue: '', taskQueueType: workflowQueue,
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('getTaskQueueTasks', {
      namespace: 'orders', taskQueue: 'queue', taskQueueType: TaskQueueType.TASK_QUEUE_TYPE_UNSPECIFIED,
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('getTaskQueueTasks', {
      namespace: 'missing', taskQueue: 'queue', taskQueueType: workflowQueue,
    }), status.NOT_FOUND);

    await expectRpcError(harness.admin('describeTaskQueuePartition', {
      namespace: 'orders', taskQueuePartition: { taskQueue: '', taskQueueType: workflowQueue },
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('describeTaskQueuePartition', {
      namespace: 'orders', taskQueuePartition: { taskQueue: 'queue', taskQueueType: TaskQueueType.TASK_QUEUE_TYPE_UNSPECIFIED },
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.admin('describeTaskQueuePartition', {
      namespace: 'missing', taskQueuePartition: { taskQueue: 'queue', taskQueueType: workflowQueue },
    }), status.NOT_FOUND);
  });
});

test('getTaskQueueTasks without a Matching client is UNAVAILABLE', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    await expectRpcError(harness.admin('getTaskQueueTasks', {
      namespace: 'orders', taskQueue: 'queue', taskQueueType: TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
    }), status.UNAVAILABLE);
  });
});

test('describeTaskQueuePartition of a normal partition without a Matching client is UNAVAILABLE', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    await expectRpcError(harness.admin('describeTaskQueuePartition', {
      namespace: 'orders',
      taskQueuePartition: { taskQueue: 'queue', taskQueueType: TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, normalPartitionId: 0 },
    }), status.UNAVAILABLE);
  });
});
