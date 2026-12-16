import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { workflowHistoryShardId } from '../src/history/history-shards.js';
import {
  adminClient,
  eventually,
  launchServer,
  reserveServerAddresses,
  temporaryDataDirectory,
  workflowClient,
  type ServerProcess,
} from './support/server-process.js';
import { createFreshDatabase, sqlTestUrl, withRawConnection } from './sql-test-databases.js';

const testOptions = {
  skip: sqlTestUrl('postgres') ? false : 'set TEMPORAL_TEST_POSTGRES_URL to run live distributed tests',
  timeout: 600_000,
};
const { CommandType } = temporal.api.enums.v1;

test('two live clusters replicate a global namespace, workflow history, and failover', testOptions, async t => {
  const eastData = temporaryDataDirectory();
  const westData = temporaryDataDirectory();
  const dataDirectories = [eastData, westData];
  const databases: Array<Awaited<ReturnType<typeof createFreshDatabase>>> = [];
  const servers: ServerProcess[] = [];
  const clients: Array<ReturnType<typeof workflowClient> | ReturnType<typeof adminClient>> = [];
  t.after(async () => {
    clients.forEach(client => client.close());
    for (const server of servers.reverse()) await server.stop();
    await Promise.all(databases.map(database => database.drop()));
    dataDirectories.forEach(directory => directory.remove());
  });
  const eastDatabase = await createFreshDatabase('postgres');
  databases.push(eastDatabase);
  const westDatabase = await createFreshDatabase('postgres');
  databases.push(westDatabase);

  const secret = randomUUID().repeat(4);
  const east = await launchServer({
    dataDirectory: eastData.path,
    startupTimeoutMs: 300_000,
    environment: {
      TEMPORAL_PERSISTENCE_DRIVER: 'postgres',
      TEMPORAL_DATABASE_URL: eastDatabase.url,
      TEMPORAL_CLUSTER_NAME: 'east',
      TEMPORAL_INITIAL_FAILOVER_VERSION: '1',
      TEMPORAL_FAILOVER_VERSION_INCREMENT: '10',
      TEMPORAL_REPLICATION_CLUSTER_SECRETS: JSON.stringify({ west: secret }),
    },
  });
  servers.push(east);
  const eastWorkflow = workflowClient(east.frontendAddress);
  const eastAdmin = adminClient(east.adminAddress);
  clients.push(eastWorkflow, eastAdmin);

  const west = await launchServer({
    dataDirectory: westData.path,
    startupTimeoutMs: 300_000,
    environment: {
      TEMPORAL_PERSISTENCE_DRIVER: 'postgres',
      TEMPORAL_DATABASE_URL: westDatabase.url,
      TEMPORAL_CLUSTER_NAME: 'west',
      TEMPORAL_INITIAL_FAILOVER_VERSION: '2',
      TEMPORAL_FAILOVER_VERSION_INCREMENT: '10',
      TEMPORAL_REPLICATION_CLUSTER_SECRETS: JSON.stringify({ east: secret }),
    },
  });
  servers.push(west);
  const westWorkflow = workflowClient(west.frontendAddress);
  const westAdmin = adminClient(west.adminAddress);
  clients.push(westWorkflow, westAdmin);

  await Promise.all([
    eastAdmin.call('addOrUpdateRemoteCluster', {
      frontendAddress: west.frontendAddress,
      adminAddress: west.adminAddress,
      frontendHttpAddress: west.httpUrl,
      enableRemoteClusterConnection: true,
      enableReplication: true,
    }),
    westAdmin.call('addOrUpdateRemoteCluster', {
      frontendAddress: east.frontendAddress,
      adminAddress: east.adminAddress,
      frontendHttpAddress: east.httpUrl,
      enableRemoteClusterConnection: true,
      enableReplication: true,
    }),
  ]);

  const namespace = `global-${randomUUID()}`;
  const clusters = [{ clusterName: 'east' }, { clusterName: 'west' }];
  await eastWorkflow.call('registerNamespace', {
    namespace,
    workflowExecutionRetentionPeriod: { seconds: 86_400 },
    isGlobalNamespace: true,
    activeClusterName: 'east',
    clusters,
  });

  const replicatedNamespace = await eventually(async () => {
    try {
      return await westAdmin.call('getNamespace', { namespace });
    } catch {
      return undefined;
    }
  }, value => Boolean(value?.isGlobalNamespace), 60_000);
  assert.equal(replicatedNamespace?.replicationConfig?.activeClusterName, 'east');

  const firstWorkflowId = `east-workflow-${randomUUID()}`;
  const firstStart = await eastWorkflow.call('startWorkflowExecution', {
    namespace,
    workflowId: firstWorkflowId,
    workflowType: { name: 'replication-e2e' },
    taskQueue: { name: 'replication-e2e' },
    requestId: randomUUID(),
    identity: 'distributed-e2e',
    workflowTaskTimeout: { seconds: 10 },
  });
  const firstHistory = await eventually(async () => {
    try {
      return await westWorkflow.call('getWorkflowExecutionHistory', {
        namespace,
        execution: { workflowId: firstWorkflowId, runId: firstStart.runId },
      });
    } catch {
      return undefined;
    }
  }, value => (value?.history?.events?.length ?? 0) > 0, 60_000);
  assert.ok((firstHistory?.history?.events?.length ?? 0) > 0, 'the standby received the active cluster history');

  await eastWorkflow.call('updateNamespace', {
    namespace,
    replicationConfig: { activeClusterName: 'west', clusters },
  });
  const failedOver = await eventually(async () => {
    try {
      return await westAdmin.call('getNamespace', { namespace });
    } catch {
      return undefined;
    }
  }, value => value?.replicationConfig?.activeClusterName === 'west', 60_000);
  assert.equal(failedOver?.replicationConfig?.activeClusterName, 'west');
  assert.ok(Number(failedOver?.failoverVersion) > Number(replicatedNamespace?.failoverVersion));

  const secondWorkflowId = `west-workflow-${randomUUID()}`;
  const secondStart = await westWorkflow.call('startWorkflowExecution', {
    namespace,
    workflowId: secondWorkflowId,
    workflowType: { name: 'replication-e2e' },
    taskQueue: { name: 'replication-e2e' },
    requestId: randomUUID(),
    identity: 'distributed-e2e',
    workflowTaskTimeout: { seconds: 10 },
  });
  const returnedHistory = await eventually(async () => {
    try {
      return await eastWorkflow.call('getWorkflowExecutionHistory', {
        namespace,
        execution: { workflowId: secondWorkflowId, runId: secondStart.runId },
      });
    } catch {
      return undefined;
    }
  }, value => (value?.history?.events?.length ?? 0) > 0, 60_000);
  assert.ok((returnedHistory?.history?.events?.length ?? 0) > 0, 'the failed-over cluster replicated new history');
});

test('split API, History, Matching, and Worker roles serve an activity workflow across hosts', testOptions, async t => {
  const databases: Array<Awaited<ReturnType<typeof createFreshDatabase>>> = [];
  const dataDirectories: Array<ReturnType<typeof temporaryDataDirectory>> = [];
  const servers: ServerProcess[] = [];
  const clients: Array<ReturnType<typeof workflowClient> | ReturnType<typeof adminClient>> = [];
  t.after(async () => {
    clients.forEach(client => client.close());
    for (const server of servers.reverse()) await server.stop();
    await Promise.all(databases.map(database => database.drop()));
    for (const directory of dataDirectories) directory.remove();
  });
  const historyDatabase = await createFreshDatabase('postgres');
  databases.push(historyDatabase);
  const matchingDatabase = await createFreshDatabase('postgres');
  databases.push(matchingDatabase);

  const apiAddresses = await reserveServerAddresses();
  const historyAddresses = await Promise.all([reserveServerAddresses(), reserveServerAddresses()]);
  const matchingAddresses = await Promise.all([reserveServerAddresses(), reserveServerAddresses()]);
  const workerAddresses = await reserveServerAddresses();
  const matchingTargets = matchingAddresses.map(address => address.matchingAddress).join(',');
  const configDirectory = temporaryDataDirectory();
  dataDirectories.push(configDirectory);
  const dynamicConfigPath = join(configDirectory.path, 'dynamic-config.yaml');
  writeFileSync(dynamicConfigPath, 'system.enableCrossNamespaceCommands:\n  - value: true\n');
  const sharedEnvironment = {
    TEMPORAL_PERSISTENCE_DRIVER: 'postgres',
    TEMPORAL_DATABASE_URL: historyDatabase.url,
    TEMPORAL_MATCHING_PERSISTENCE_DRIVER: 'postgres',
    TEMPORAL_MATCHING_DATABASE_URL: matchingDatabase.url,
    TEMPORAL_CLUSTER_NAME: 'distributed-e2e',
    TEMPORAL_CLUSTER_ADDRESS: apiAddresses.frontendAddress,
    TEMPORAL_CLUSTER_HTTP_ADDRESS: `http://${apiAddresses.httpAddress}`,
    TEMPORAL_HISTORY_SHARD_COUNT: '16',
    TEMPORAL_DYNAMIC_CONFIG_FILE_PATH: dynamicConfigPath,
    TEMPORAL_HISTORY_TARGET: historyAddresses[0]!.historyAddress,
    TEMPORAL_HISTORY_SERVICE_TARGET: historyAddresses[0]!.historyServiceAddress,
    TEMPORAL_MATCHING_TARGETS: matchingTargets,
  };
  const startRole = async (role: string, addresses: Awaited<ReturnType<typeof reserveServerAddresses>>,
    overrides: Record<string, string> = {}): Promise<ServerProcess> => {
    const data = temporaryDataDirectory();
    dataDirectories.push(data);
    const server = await launchServer({
      addresses,
      dataDirectory: data.path,
      startupTimeoutMs: 300_000,
      environment: {
        ...sharedEnvironment,
        TEMPORAL_SERVICE_ROLE: role,
        ...(role === 'history' || role === 'worker'
          ? { TEMPORAL_HISTORY_SERVICE_ADVERTISE_ADDRESS: addresses.historyServiceAddress } : {}),
        ...(role === 'matching' ? {
          TEMPORAL_MATCHING_HOST_ID: `matching-${matchingAddresses.findIndex(candidate =>
            candidate.matchingAddress === addresses.matchingAddress)}-${randomUUID()}`,
          TEMPORAL_MATCHING_SERVICE_ADVERTISE_ADDRESS: addresses.matchingAddress,
        } : {}),
        ...overrides,
      },
    });
    servers.push(server);
    return server;
  };

  // History is ready before Matching starts its durable task-store bootstrap from History snapshots.
  for (const addresses of historyAddresses) await startRole('history', addresses);
  for (const addresses of matchingAddresses) await startRole('matching', addresses);
  await startRole('worker', workerAddresses);
  const api = await startRole('api', apiAddresses, {
    TEMPORAL_HISTORY_TARGET: historyAddresses[0]!.historyAddress,
    TEMPORAL_HISTORY_SERVICE_TARGET: historyAddresses[0]!.historyServiceAddress,
  });
  const client = workflowClient(api.frontendAddress);
  clients.push(client);

  const namespace = `distributed-${randomUUID()}`;
  await client.call('registerNamespace', {
    namespace,
    workflowExecutionRetentionPeriod: { seconds: 86_400 },
  });
  await client.call('startWorkflowExecution', {
    namespace,
    workflowId: 'multi-host-activity',
    workflowType: { name: 'distributed-e2e' },
    taskQueue: { name: 'multi-host-workflows' },
    requestId: randomUUID(),
    identity: 'distributed-e2e',
    workflowTaskTimeout: { seconds: 10 },
  });
  const firstWorkflowTask = await client.call('pollWorkflowTaskQueue', {
    namespace,
    taskQueue: { name: 'multi-host-workflows' },
    identity: 'distributed-e2e-worker',
  }, 70_000);
  assert.ok(firstWorkflowTask.taskToken instanceof Uint8Array && firstWorkflowTask.taskToken.length > 0);
  await client.call('respondWorkflowTaskCompleted', {
    namespace,
    taskToken: firstWorkflowTask.taskToken,
    identity: 'distributed-e2e-worker',
    commands: [{
      commandType: CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      scheduleActivityTaskCommandAttributes: {
        activityId: 'multi-host-activity',
        activityType: { name: 'distributed-activity' },
        taskQueue: { name: 'multi-host-activities' },
        scheduleToCloseTimeout: { seconds: 60 },
        startToCloseTimeout: { seconds: 30 },
      },
    }],
  });
  const activityTask = await client.call('pollActivityTaskQueue', {
    namespace,
    taskQueue: { name: 'multi-host-activities' },
    identity: 'distributed-e2e-activity-worker',
  }, 70_000);
  assert.ok(activityTask.taskToken instanceof Uint8Array && activityTask.taskToken.length > 0);
  await client.call('respondActivityTaskCompleted', {
    namespace,
    taskToken: activityTask.taskToken,
    identity: 'distributed-e2e-activity-worker',
    result: { payloads: [] },
  });
  const finalWorkflowTask = await client.call('pollWorkflowTaskQueue', {
    namespace,
    taskQueue: { name: 'multi-host-workflows' },
    identity: 'distributed-e2e-worker',
  }, 70_000);
  await client.call('respondWorkflowTaskCompleted', {
    namespace,
    taskToken: finalWorkflowTask.taskToken,
    identity: 'distributed-e2e-worker',
    commands: [{
      commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
      completeWorkflowExecutionCommandAttributes: { result: { payloads: [] } },
    }],
  });
  const history = await client.call('getWorkflowExecutionHistory', {
    namespace,
    execution: { workflowId: 'multi-host-activity' },
  });
  assert.ok((history.history?.events?.length ?? 0) >= 8, 'the split deployment completed and persisted the activity workflow');

  const namespaceInfo = await client.call('describeNamespace', { namespace });
  const namespaceId = String(namespaceInfo.namespaceInfo.id);
  const secondHostShards = await withRawConnection(historyDatabase, query => query(`
    SELECT shards.shard_id FROM history_shards AS shards
    JOIN history_hosts AS hosts ON hosts.owner_id = shards.owner_id
    WHERE hosts.service_address = $1`, [historyAddresses[1]!.historyServiceAddress]));
  const shardIds = new Set(secondHostShards.map(row => Number(row.shard_id)));
  const firstHostShards = await withRawConnection(historyDatabase, query => query(`
    SELECT shards.shard_id FROM history_shards AS shards
    JOIN history_hosts AS hosts ON hosts.owner_id = shards.owner_id
    WHERE hosts.service_address = $1`, [historyAddresses[0]!.historyServiceAddress]));
  const firstShardIds = new Set(firstHostShards.map(row => Number(row.shard_id)));
  assert.ok(shardIds.size > 0, 'the second History host owns shards');
  const workflowId = Array.from({ length: 1_000 }, (_, index) => `routed-update-${index}`)
    .find(id => shardIds.has(workflowHistoryShardId(namespaceId, id, 16)));
  assert.ok(workflowId, 'a workflow can be routed to the second History host');
  const started = await client.call('startWorkflowExecution', {
    namespace, workflowId, workflowType: { name: 'routed-update' }, taskQueue: { name: 'routed-updates' },
    requestId: randomUUID(), identity: 'distributed-e2e',
  });
  const admitted = await client.call('updateWorkflowExecution', {
    namespace, workflowExecution: { workflowId, runId: started.runId },
    request: { meta: { updateId: 'routed' }, input: { name: 'set' } },
    waitPolicy: { lifecycleStage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED },
  });
  const polled = await client.call('pollWorkflowExecutionUpdate', { namespace, updateRef: admitted.updateRef });
  assert.equal(polled.stage, admitted.stage, 'the poll reaches the host holding the pending update');
  assert.equal(polled.updateRef.workflowExecution.runId, started.runId);
  assert.equal(polled.updateRef.updateId, 'routed');

  const targetNamespace = `distributed-target-${randomUUID()}`;
  await client.call('registerNamespace', {
    namespace: targetNamespace, workflowExecutionRetentionPeriod: { seconds: 86_400 },
  });
  const targetInfo = await client.call('describeNamespace', { namespace: targetNamespace });
  const targetNamespaceId = String(targetInfo.namespaceInfo.id);
  const children = Array.from({ length: 1_000 }, (_, index) => `cross-child-${index}`)
    .filter(id => shardIds.has(workflowHistoryShardId(targetNamespaceId, id, 16))).slice(0, 2);
  const parentId = Array.from({ length: 1_000 }, (_, index) => `cross-parent-${index}`)
    .find(id => firstShardIds.has(workflowHistoryShardId(namespaceId, id, 16)));
  assert.equal(children.length, 2, 'two children can be routed to the second History host');
  assert.ok(parentId, 'the parent can be routed to the first History host');
  await client.call('startWorkflowExecution', {
    namespace, workflowId: parentId, workflowType: { name: 'cross-parent' },
    taskQueue: { name: 'cross-parent-queue' }, requestId: randomUUID(),
  });
  const poll = (ns: string, queue: string) => client.call('pollWorkflowTaskQueue', {
    namespace: ns, taskQueue: { name: queue }, identity: 'distributed-e2e-worker',
  }, 70_000);
  const complete = (ns: string, taskToken: unknown, commands: unknown[]) =>
    client.call('respondWorkflowTaskCompleted', {
      namespace: ns, taskToken, identity: 'distributed-e2e-worker', commands,
    });
  const parentTask = await poll(namespace, 'cross-parent-queue');
  await complete(namespace, parentTask.taskToken, children.map((workflowId, index) => ({
    commandType: CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
    startChildWorkflowExecutionCommandAttributes: {
      namespace: targetNamespace, workflowId, workflowType: { name: 'cross-child' },
      taskQueue: { name: `cross-child-queue-${index}` },
      parentClosePolicy: temporal.api.enums.v1.ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE,
    },
  })));
  const childTask = await poll(targetNamespace, 'cross-child-queue-0');
  await complete(targetNamespace, childTask.taskToken, [{
    commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
    completeWorkflowExecutionCommandAttributes: { result: { payloads: [] } },
  }]);
  const getEvents = async (ns: string, workflowId: string) =>
    (await client.call('getWorkflowExecutionHistory', { namespace: ns, execution: { workflowId } })).history?.events ?? [];
  const parentEvents = await eventually(() => getEvents(namespace, parentId), events =>
    events.some((event: { childWorkflowExecutionCompletedEventAttributes?: unknown }) =>
      Boolean(event.childWorkflowExecutionCompletedEventAttributes)), 70_000);
  assert.ok(parentEvents.some((event: { childWorkflowExecutionCompletedEventAttributes?: unknown }) =>
    Boolean(event.childWorkflowExecutionCompletedEventAttributes)), 'child completion reaches the parent host');
  const finalParentTask = await poll(namespace, 'cross-parent-queue');
  await complete(namespace, finalParentTask.taskToken, [{
    commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
    completeWorkflowExecutionCommandAttributes: { result: { payloads: [] } },
  }]);
  const childEvents = await eventually(() => getEvents(targetNamespace, children[1]!), events =>
    events.some((event: { workflowExecutionTerminatedEventAttributes?: unknown }) =>
      Boolean(event.workflowExecutionTerminatedEventAttributes)), 70_000);
  assert.ok(childEvents.some((event: { workflowExecutionTerminatedEventAttributes?: unknown }) =>
    Boolean(event.workflowExecutionTerminatedEventAttributes)), 'parent close reaches the child host');
});
