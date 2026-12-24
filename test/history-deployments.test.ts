import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import type {
  NamespaceRecord,
  WorkerDeploymentPollerRecord,
  WorkerDeploymentRecord,
  WorkerDeploymentVersionRecord,
} from '../src/domain.js';
import type { WorkerVersioningRulesRecord } from '../src/persistence/store.js';
import {
  WorkerDeploymentService,
  type WorkerDeploymentServiceDependencies,
  type WorkerDeploymentStore,
} from '../src/history/deployments/worker-deployment-service.js';
import {
  WorkerVersioningRulesService,
  type WorkerVersioningRulesStore,
} from '../src/history/deployments/worker-versioning-rules-service.js';
import {
  computeConfigWithUpdates,
  workerDeploymentInfoData,
  workerDeploymentRoutingConfig,
  workerDeploymentVersionInfoData,
  workerDeploymentVersionKey,
} from '../src/history/deployments/worker-deployment-records.js';
import type { RpcError, RpcRequest } from '../src/transport/grpc.js';

const namespace = { id: 'namespace-id', name: 'default' } as NamespaceRecord;
const { WorkerDeploymentVersionStatus, WorkerVersioningMode, TaskQueueType } = temporal.api.enums.v1;
const versioned = (buildId: string) => ({
  workerVersioningMode: WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED, deploymentName: 'orders', buildId,
});
const rpcCode = (code: status) => (error: RpcError) => error.code === code;

/** In-memory deployment tables with the store's create-if-absent and compare-and-set semantics. */
function fakeDeploymentStore() {
  const deployments = new Map<string, WorkerDeploymentRecord>();
  const versions = new Map<string, WorkerDeploymentVersionRecord>();
  const pollers: WorkerDeploymentPollerRecord[] = [];
  const versionKey = (deploymentName: string, buildId: string) => `${deploymentName}\u0000${buildId}`;
  const store: Partial<WorkerDeploymentStore> = {
    async createWorkerDeployment(record) {
      if (deployments.has(record.name)) return false;
      deployments.set(record.name, record);
      return true;
    },
    async getWorkerDeployment(_namespaceId, name) {
      return deployments.get(name);
    },
    async listWorkerDeployments(_namespaceId, pageSize, offset) {
      return [...deployments.values()].slice(offset, offset + pageSize);
    },
    async countWorkerDeployments() {
      return deployments.size;
    },
    async updateWorkerDeployment(record, expectedConflictVersion) {
      if (deployments.get(record.name)?.conflictVersion !== expectedConflictVersion) return false;
      deployments.set(record.name, record);
      return true;
    },
    async createWorkerDeploymentVersion(record) {
      const key = versionKey(record.deploymentName, record.buildId);
      if (versions.has(key)) return false;
      versions.set(key, record);
      return true;
    },
    async getWorkerDeploymentVersion(_namespaceId, deploymentName, buildId) {
      return versions.get(versionKey(deploymentName, buildId));
    },
    async listWorkerDeploymentVersions(_namespaceId, deploymentName) {
      return [...versions.values()].filter(version => version.deploymentName === deploymentName);
    },
    async updateWorkerDeploymentVersion(record) {
      versions.set(versionKey(record.deploymentName, record.buildId), record);
      return true;
    },
    async deleteWorkerDeploymentVersion(_namespaceId, deploymentName, buildId) {
      return versions.delete(versionKey(deploymentName, buildId));
    },
    async observeWorkerDeploymentPoller(poller) {
      pollers.push(poller);
    },
    async listWorkerDeploymentPollers(_namespaceId, deploymentName, buildId) {
      return pollers.filter(poller => poller.deploymentName === deploymentName && poller.buildId === buildId);
    },
  };
  return { store: store as WorkerDeploymentStore, deployments, versions, pollers };
}

function deploymentService(store: WorkerDeploymentStore, overrides: Partial<WorkerDeploymentServiceDependencies> = {}) {
  const invalidations: string[] = [];
  const projections: Record<string, unknown>[] = [];
  const service = new WorkerDeploymentService({
    store,
    matchingClient: {
      async syncWorkerDeploymentTaskQueueData(request) {
        projections.push(request);
      },
    },
    prometheusMetrics: undefined,
    workerDeploymentRoutingInfoCache: { invalidateNamespace: namespaceId => invalidations.push(namespaceId) },
    async getNamespaceAsync(name) {
      if (name !== namespace.name) throw new Error(`unknown namespace ${String(name)}`);
      return namespace;
    },
    async canWorkerLeaseTaskAsync() {
      return true;
    },
    async validateWorkerComputeConfig() {},
    ...overrides,
  });
  return { service, invalidations, projections };
}

test('deployment versions are named nested, flat or as legacy deploymentName.buildId', () => {
  assert.deepEqual(workerDeploymentVersionKey({ deploymentVersion: { deploymentName: 'a', buildId: 'b' } }),
    { deploymentName: 'a', buildId: 'b' });
  assert.deepEqual(workerDeploymentVersionKey({ version: 'orders.v1.2' }), { deploymentName: 'orders', buildId: 'v1.2' });
  assert.deepEqual(workerDeploymentVersionKey({ deploymentName: 'orders', version: 'v3' }), { deploymentName: 'orders', buildId: 'v3' });
  assert.throws(() => workerDeploymentVersionKey({ version: 'unqualified' }), rpcCode(status.INVALID_ARGUMENT));
  assert.deepEqual(workerDeploymentRoutingConfig({
    name: 'orders', routingConfig: { currentDeploymentVersion: { buildId: 'v1' } },
  }), {
    currentDeploymentVersion: { deploymentName: 'orders', buildId: 'v1' }, currentVersion: 'orders.v1',
    rampingVersion: '', rampingVersionPercentage: 0, revisionNumber: 1,
  });
});

test('creating a deployment is idempotent per request ID and conflicts otherwise', async () => {
  const { store } = fakeDeploymentStore();
  const { service } = deploymentService(store);
  const created = await service.createWorkerDeployment({ namespace: 'default', deploymentName: 'orders', requestId: 'r-1' });
  assert.deepEqual(created, { conflictToken: Buffer.from('1') });
  assert.deepEqual(await service.createWorkerDeployment({ namespace: 'default', deploymentName: 'orders', requestId: 'r-1' }),
    created);
  await assert.rejects(service.createWorkerDeployment({ namespace: 'default', deploymentName: 'orders', requestId: 'r-2' }),
    rpcCode(status.ALREADY_EXISTS));
});

test('a versioned poller registers its deployment and version and pushes the routing projection', async () => {
  const { store, deployments, versions, pollers } = fakeDeploymentStore();
  const { service, invalidations, projections } = deploymentService(store);
  await service.observeWorkerDeploymentPoller(namespace.id, undefined, 'tq', TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, 'w', 'k');
  assert.equal(deployments.size, 0, 'unversioned pollers are ignored');

  await service.observeWorkerDeploymentPoller(namespace.id, versioned('v1'), 'tq', TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
    'worker-1', 'instance-1');
  assert.ok(deployments.has('orders'));
  assert.equal(workerDeploymentVersionInfoData(versions.get('orders\u0000v1')!).version, 'orders.v1');
  assert.equal(pollers.length, 1);
  assert.equal(projections.length, 1);
  assert.deepEqual({ ...projections[0], routingConfig: undefined }, {
    namespaceId: namespace.id, taskQueue: 'tq', taskQueueType: TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, deploymentName: 'orders',
    routingConfig: undefined, upsertBuildIds: ['v1'], forgetBuildIds: [], removeDeployment: false,
  });
  assert.deepEqual(invalidations, [namespace.id, namespace.id]);

  await service.observeWorkerDeploymentPoller(namespace.id, versioned('v1'), 'tq', TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
    'worker-1', 'instance-1');
  assert.equal(projections.length, 1, 'the projection is not re-pushed within the hour');
});

test('setting the current version requires pollers, checks the conflict token and bumps the routing revision', async () => {
  const { store, deployments, versions } = fakeDeploymentStore();
  const { service, invalidations } = deploymentService(store);
  await service.createWorkerDeployment({ namespace: 'default', deploymentName: 'orders' });
  await service.createWorkerDeploymentVersion({ namespace: 'default', deploymentVersion: { deploymentName: 'orders', buildId: 'v1' } });

  await assert.rejects(service.setWorkerDeploymentCurrentVersion({ namespace: 'default', deploymentName: 'orders', buildId: 'v1' }),
    (error: RpcError) => error.code === status.FAILED_PRECONDITION && /has no pollers/.test(error.message));
  await assert.rejects(service.setWorkerDeploymentCurrentVersion({
    namespace: 'default', deploymentName: 'orders', buildId: 'v1', allowNoPollers: true, conflictToken: Buffer.from('7'),
  }), rpcCode(status.FAILED_PRECONDITION));

  const response = await service.setWorkerDeploymentCurrentVersion({
    namespace: 'default', deploymentName: 'orders', buildId: 'v1', allowNoPollers: true, identity: 'operator',
  }) as RpcRequest;
  assert.deepEqual(response, { conflictToken: Buffer.from('2'), previousVersion: '' });
  const info = workerDeploymentInfoData(deployments.get('orders')!);
  assert.equal(info.routingConfig?.currentDeploymentVersion?.buildId, 'v1');
  assert.equal(Number(info.routingConfig?.revisionNumber), 2);
  assert.equal(info.lastModifierIdentity, 'operator');
  assert.equal(workerDeploymentVersionInfoData(versions.get('orders\u0000v1')!).status,
    WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT);
  assert.deepEqual(invalidations, [namespace.id]);

  await assert.rejects(service.deleteWorkerDeploymentVersion({ namespace: 'default', version: 'orders.v1' }),
    (error: RpcError) => error.code === status.FAILED_PRECONDITION && /current or ramping/.test(error.message));
});

test('a manager identity blocks routing changes from other identities', async () => {
  const { store } = fakeDeploymentStore();
  const { service } = deploymentService(store);
  await service.createWorkerDeployment({ namespace: 'default', deploymentName: 'orders' });
  await service.setWorkerDeploymentManager({ namespace: 'default', deploymentName: 'orders', identity: 'ci', self: true });
  await assert.rejects(service.setWorkerDeploymentRampingVersion({
    namespace: 'default', deploymentName: 'orders', buildId: '', percentage: 0, identity: 'someone-else',
  }), (error: RpcError) => error.code === status.FAILED_PRECONDITION && /ManagerIdentity 'ci'/.test(error.message));
});

test('a version with recent pollers cannot be deleted', async () => {
  const { store, versions } = fakeDeploymentStore();
  const { service } = deploymentService(store);
  await service.observeWorkerDeploymentPoller(namespace.id, versioned('v2'), 'tq', TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, 'w', 'k');
  await assert.rejects(service.deleteWorkerDeploymentVersion({ namespace: 'default', version: 'orders.v2' }),
    (error: RpcError) => error.code === status.FAILED_PRECONDITION && /active pollers/.test(error.message));
  assert.ok(versions.has('orders\u0000v2'));
});

function rulesService(rules: WorkerVersioningRulesRecord) {
  const store: Partial<WorkerVersioningRulesStore> = {
    async getWorkerVersioningRules() {
      return rules;
    },
    async updateWorkerVersioningRules(record, expectedVersion) {
      if (rules.conflictVersion !== expectedVersion) return false;
      rules = record;
      return true;
    },
    async listWorkerBuildIdVersioningTaskQueues() {
      return [];
    },
  };
  const limit = () => 10;
  return new WorkerVersioningRulesService({
    store: store as WorkerVersioningRulesStore,
    config: {
      assignmentRuleLimitPerQueueForNamespace: limit,
      reachabilityQueryBuildIdLimit: limit,
      reachabilityTaskQueueScanLimit: limit,
      redirectRuleLimitPerQueueForNamespace: limit,
      redirectRuleMaxUpstreamBuildIdsPerQueueForNamespace: limit,
      taskQueuesPerBuildIdLimitForNamespace: limit,
      versionBuildIdLimitPerQueueForNamespace: limit,
      versionCompatibleSetLimitPerQueueForNamespace: limit,
      workerBuildIdSizeLimit: () => 8,
    },
    async getNamespaceAsync() {
      return namespace;
    },
    async legacyBuildIdCanReceiveTaskAsync() {
      return false;
    },
    async workflowAssignedBuildIdAsync() {
      return '';
    },
    async assignmentRuleBuildIdAsync() {
      return '';
    },
  });
}

test('versioning rule updates are guarded by the conflict token and keep an unconditional assignment rule', async () => {
  const service = rulesService({
    namespaceId: namespace.id, taskQueue: 'tq', assignmentRules: [], compatibleRedirectRules: [], conflictVersion: 0, updatedAt: 0,
  } as WorkerVersioningRulesRecord);
  const inserted = await service.updateWorkerVersioningRules({
    namespace: 'default', taskQueue: 'tq', insertAssignmentRule: { ruleIndex: 0, rule: { targetBuildId: 'v1' } },
  }) as RpcRequest;
  assert.deepEqual(inserted.conflictToken, Buffer.from('1'));
  assert.equal(inserted.assignmentRules[0].rule.targetBuildId, 'v1');

  await assert.rejects(service.updateWorkerVersioningRules({
    namespace: 'default', taskQueue: 'tq', conflictToken: Buffer.from('0'),
    insertAssignmentRule: { ruleIndex: 0, rule: { targetBuildId: 'v2' } },
  }), (error: RpcError) => error.code === status.FAILED_PRECONDITION && /conflict token/.test(error.message));
  await assert.rejects(service.updateWorkerVersioningRules({
    namespace: 'default', taskQueue: 'tq', conflictToken: Buffer.from('1'), deleteAssignmentRule: { ruleIndex: 0 },
  }), (error: RpcError) => error.code === status.FAILED_PRECONDITION && /unconditional assignment rule/.test(error.message));
  await assert.rejects(service.updateWorkerVersioningRules({
    namespace: 'default', taskQueue: 'tq', conflictToken: Buffer.from('1'),
    insertAssignmentRule: { ruleIndex: 0, rule: { targetBuildId: 'too-long-build-id' } },
  }), (error: RpcError) => error.code === status.INVALID_ARGUMENT && /no more than 8 bytes/.test(error.message));

  const fetched = await service.getWorkerVersioningRules({ namespace: 'default', taskQueue: 'tq' }) as RpcRequest;
  assert.deepEqual(fetched.conflictToken, Buffer.from('1'));
});

test('compute config updates keep scaling groups named like JavaScript built-ins and leave the built-ins alone', () => {
  const builtins = [Object.getOwnPropertyNames(Object.prototype).sort(), Object.getOwnPropertyNames(Object).sort()];
  for (const name of ['__proto__', 'constructor', 'toString']) {
    // As protobufjs decodes a map: every key, `__proto__` included, is an own property.
    const updates = Object.fromEntries([[name, {
      scalingGroup: { provider: { type: 'aws-ecs' } }, updateMask: { paths: ['provider'] },
    }]]);
    const config = computeConfigWithUpdates({}, updates, []);
    assert.deepEqual(Object.entries(config.scalingGroups ?? {}), [[name, { provider: { type: 'aws-ecs' } }]]);
    const updated = computeConfigWithUpdates(config, Object.fromEntries([[name, {
      scalingGroup: { provider: { type: 'aws-lambda' } }, updateMask: { paths: ['provider.type'] },
    }]]), []);
    assert.deepEqual(Object.entries(updated.scalingGroups ?? {}), [[name, { provider: { type: 'aws-lambda' } }]]);
    assert.deepEqual(computeConfigWithUpdates(updated, {}, [name]), { scalingGroups: {} });
  }
  assert.deepEqual(
    [Object.getOwnPropertyNames(Object.prototype).sort(), Object.getOwnPropertyNames(Object).sort()], builtins);
});
