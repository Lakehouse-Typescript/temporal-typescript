import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Server, ServerCredentials, type UntypedServiceImplementation } from '@grpc/grpc-js';
import { adminServiceDefinition, workflowServiceDefinition } from '../src/transport/proto-service.js';
import { startControlPlaneHarness, type ControlPlaneHarness } from './support/control-plane-harness.js';
import {
  enums,
  expectRpcError,
  jsonPayload,
  registerNamespace,
  status,
  timestampMs,
  WorkflowDriver,
  type RpcResponse,
} from './support/workflow-driver.js';

const { IndexedValueType } = enums;
const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

async function withHarness(body: (harness: ControlPlaneHarness) => Promise<void>): Promise<void> {
  const harness = await startControlPlaneHarness();
  try {
    await body(harness);
  } finally {
    await harness.close();
  }
}

async function customAttributes(harness: ControlPlaneHarness, namespace: string): Promise<Record<string, number>> {
  const listed = await harness.operator('listSearchAttributes', { namespace });
  return { ...listed.customAttributes };
}

/** A search attribute payload the way the SDKs encode it: JSON with the indexed type in metadata. */
function searchAttributePayload(value: unknown, type: string): Record<string, unknown> {
  return { ...jsonPayload(value), metadata: { encoding: Buffer.from('json/plain'), type: Buffer.from(type) } };
}

async function listWorkflowIds(harness: ControlPlaneHarness, namespace: string, query: string): Promise<string[]> {
  const response = await harness.rpc('listWorkflowExecutions', { namespace, query });
  return (response.executions as RpcResponse[]).map(execution => String(execution.execution.workflowId)).sort();
}

function workerSpec(name: string, namespace: string, taskQueue: string): Record<string, unknown> {
  return { name, target: { worker: { namespace, taskQueue } } };
}

function externalSpec(name: string, url: string): Record<string, unknown> {
  return { name, target: { external: { url } } };
}

async function allNexusEndpoints(harness: ControlPlaneHarness): Promise<RpcResponse[]> {
  const endpoints: RpcResponse[] = [];
  let nextPageToken: Uint8Array | undefined;
  do {
    const page = await harness.operator('listNexusEndpoints', { pageSize: 100, ...(nextPageToken ? { nextPageToken } : {}) });
    endpoints.push(...page.endpoints as RpcResponse[]);
    nextPageToken = page.nextPageToken?.length ? page.nextPageToken : undefined;
  } while (nextPageToken);
  return endpoints;
}

/** Every cluster ListClusters reports, following page tokens; also returns the page sizes seen. */
async function listAllClusters(
  harness: ControlPlaneHarness,
  pageSize: number,
): Promise<{ clusters: RpcResponse[]; pages: number[] }> {
  const clusters: RpcResponse[] = [];
  const pages: number[] = [];
  let nextPageToken: Uint8Array | undefined;
  do {
    const page = await harness.operator('listClusters', { pageSize, ...(nextPageToken ? { nextPageToken } : {}) });
    clusters.push(...page.clusters as RpcResponse[]);
    pages.push(page.clusters.length);
    nextPageToken = page.nextPageToken?.length ? page.nextPageToken : undefined;
  } while (nextPageToken && pages.length < 10);
  return { clusters, pages };
}

/**
 * A stand-in for another Temporal cluster's frontend: it answers the cluster-metadata RPCs
 * (WorkflowService.GetClusterInfo and AdminService.DescribeCluster) with `metadata`.
 */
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

const remoteClusterMetadata = {
  clusterName: 'remote-cluster',
  clusterId: 'remote-cluster-id',
  historyShardCount: 8,
  initialFailoverVersion: 2,
  failoverVersionIncrement: 10,
  isGlobalNamespaceEnabled: true,
  serverVersion: '1.33.0',
};

// --- Search attributes --------------------------------------------------------------------------

test('added search attributes of every indexed type are listed with their types beside the system attributes', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    const requested = {
      CustomText: IndexedValueType.INDEXED_VALUE_TYPE_TEXT,
      CustomKeyword: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      CustomInt: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      CustomDouble: IndexedValueType.INDEXED_VALUE_TYPE_DOUBLE,
      CustomBool: IndexedValueType.INDEXED_VALUE_TYPE_BOOL,
      CustomDatetime: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
      CustomKeywordList: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
    };
    assert.deepEqual({ ...await harness.operator('addSearchAttributes', {
      namespace: 'orders', searchAttributes: requested,
    }) }, {});

    const listed = await harness.operator('listSearchAttributes', { namespace: 'orders' });
    assert.deepEqual({ ...listed.customAttributes }, requested);
    const system = listed.systemAttributes as Record<string, number>;
    assert.equal(system.WorkflowId, IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD);
    assert.equal(system.ExecutionStatus, IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD);
    assert.equal(system.StartTime, IndexedValueType.INDEXED_VALUE_TYPE_DATETIME);
    assert.equal(system.HistoryLength, IndexedValueType.INDEXED_VALUE_TYPE_INT);
    assert.equal(system.BuildIds, IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST);
    for (const name of Object.keys(requested)) assert.equal(name in system, false, `${name} is not a system attribute`);

    // Custom search attributes belong to the namespace they were added to.
    await registerNamespace(harness, 'billing');
    assert.deepEqual(await customAttributes(harness, 'billing'), {});
  });
});

test('adding reserved or untyped search attributes is INVALID_ARGUMENT and registers nothing', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    const add = (searchAttributes: Record<string, number>, namespace = 'orders'): Promise<unknown> =>
      harness.operator('addSearchAttributes', { namespace, searchAttributes });

    await expectRpcError(add({ WorkflowId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD }),
      status.INVALID_ARGUMENT, /WorkflowId.*reserved/);
    await expectRpcError(add({ Untyped: IndexedValueType.INDEXED_VALUE_TYPE_UNSPECIFIED }), status.INVALID_ARGUMENT);
    await expectRpcError(add({}), status.INVALID_ARGUMENT);
    // One bad entry rejects the whole request: the valid sibling is not registered either.
    await expectRpcError(add({
      GoodOne: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      RunId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
    }), status.INVALID_ARGUMENT, /RunId/);
    assert.deepEqual(await customAttributes(harness, 'orders'), {});

    await expectRpcError(harness.operator('addSearchAttributes', {
      namespace: '', searchAttributes: { Fine: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD },
    }), status.INVALID_ARGUMENT);
    await expectRpcError(add({ Fine: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD }, 'missing'), status.NOT_FOUND);
    await expectRpcError(harness.operator('listSearchAttributes', { namespace: 'missing' }), status.NOT_FOUND);
    await expectRpcError(harness.operator('removeSearchAttributes', {
      namespace: 'missing', searchAttributes: ['Fine'],
    }), status.NOT_FOUND);
  });
});

test('a workflow started with a newly added search attribute is found by a visibility query on it', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    await harness.operator('addSearchAttributes', {
      namespace: 'orders',
      searchAttributes: {
        CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
        OrderTotal: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      },
    });
    const driver = new WorkflowDriver(harness, 'orders');
    await driver.start('order-a', { searchAttributes: { indexedFields: {
      CustomerId: searchAttributePayload('user03', 'Keyword'), OrderTotal: searchAttributePayload(5, 'Int'),
    } } });
    await driver.start('order-b', { searchAttributes: { indexedFields: {
      CustomerId: searchAttributePayload('user06', 'Keyword'), OrderTotal: searchAttributePayload(50, 'Int'),
    } } });
    await driver.start('order-c');

    assert.deepEqual(await listWorkflowIds(harness, 'orders', 'CustomerId = "user03"'), ['order-a']);
    assert.deepEqual(await listWorkflowIds(harness, 'orders', 'OrderTotal > 10'), ['order-b']);
    assert.deepEqual(await listWorkflowIds(harness, 'orders', 'CustomerId IN ("user03", "user06")'), ['order-a', 'order-b']);
    await expectRpcError(harness.rpc('listWorkflowExecutions', { namespace: 'orders', query: 'NotAdded = "x"' }),
      status.INVALID_ARGUMENT);
  });
});

test('a removed search attribute disappears from the listing and can no longer be queried or set', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    await harness.operator('addSearchAttributes', {
      namespace: 'orders',
      searchAttributes: {
        CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
        Priority: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      },
    });
    assert.deepEqual({ ...await harness.operator('removeSearchAttributes', {
      namespace: 'orders', searchAttributes: ['Priority'],
    }) }, {});
    assert.deepEqual(await customAttributes(harness, 'orders'), {
      CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
    });

    await expectRpcError(harness.rpc('listWorkflowExecutions', { namespace: 'orders', query: 'Priority > 1' }),
      status.INVALID_ARGUMENT, /Priority/);
    const driver = new WorkflowDriver(harness, 'orders');
    await expectRpcError(driver.startRaw('prioritized', {
      searchAttributes: { indexedFields: { Priority: searchAttributePayload(3, 'Int') } },
    }), status.INVALID_ARGUMENT, /Priority/);
    await expectRpcError(harness.operator('removeSearchAttributes', { namespace: 'orders', searchAttributes: [] }),
      status.INVALID_ARGUMENT);
  });
});

test('re-adding an existing custom search attribute is an idempotent no-op', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    const request = { namespace: 'orders', searchAttributes: { CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD } };
    await harness.operator('addSearchAttributes', request);
    // Temporal's addSearchAttributeAliases skips names already registered (warning only), so the
    // CLI's `search-attribute create` can be re-run safely.
    assert.deepEqual({ ...await harness.operator('addSearchAttributes', request) }, {});
    assert.deepEqual(await customAttributes(harness, 'orders'), {
      CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
    });
  });
});

test('removing a search attribute that is not registered is a no-op', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    await harness.operator('addSearchAttributes', {
      namespace: 'orders', searchAttributes: { CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD },
    });
    assert.deepEqual({ ...await harness.operator('removeSearchAttributes', {
      namespace: 'orders', searchAttributes: ['NeverAdded'],
    }) }, {});
    assert.deepEqual(await customAttributes(harness, 'orders'), {
      CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
    });
  });
});

test('removing a system search attribute is INVALID_ARGUMENT', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    // errUnableToRemoveNonCustomSearchAttributesMessage is a serviceerror.InvalidArgument.
    await expectRpcError(harness.operator('removeSearchAttributes', {
      namespace: 'orders', searchAttributes: ['WorkflowId'],
    }), status.INVALID_ARGUMENT, /WorkflowId/);
    const listed = await harness.operator('listSearchAttributes', { namespace: 'orders' });
    assert.equal(listed.systemAttributes.WorkflowId, IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD);
  });
});

test('adding more search attributes of a type than the SQL visibility schema provides is INVALID_ARGUMENT', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'orders');
    // SQL visibility pre-allocates three Int columns; a fourth Int has no free field
    // (errTooManySearchAttributesMessage, a serviceerror.InvalidArgument).
    await expectRpcError(harness.operator('addSearchAttributes', {
      namespace: 'orders',
      searchAttributes: {
        Int1: IndexedValueType.INDEXED_VALUE_TYPE_INT,
        Int2: IndexedValueType.INDEXED_VALUE_TYPE_INT,
        Int3: IndexedValueType.INDEXED_VALUE_TYPE_INT,
        Int4: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      },
    }), status.INVALID_ARGUMENT);
    assert.deepEqual(await customAttributes(harness, 'orders'), {});
  });
});

// --- Nexus endpoints ----------------------------------------------------------------------------

test('a Nexus endpoint is created at version 1, read back, updated to version 2, and deleted', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'handlers');
    const before = Date.now();
    const created = (await harness.operator('createNexusEndpoint', {
      spec: workerSpec('payments', 'handlers', 'payments-queue'),
    })).endpoint;
    const after = Date.now();
    assert.equal(Number(created.version), 1);
    assert.match(created.id, uuidPattern);
    assert.equal(created.spec.name, 'payments');
    assert.equal(created.spec.target.worker.namespace, 'handlers');
    assert.equal(created.spec.target.worker.taskQueue, 'payments-queue');
    const createdAt = timestampMs(created.createdTime);
    assert.ok(createdAt >= before - 1_000 && createdAt <= after + 1_000, 'createdTime is the creation time');
    assert.equal(created.lastModifiedTime, null, 'a version-1 endpoint has no lastModifiedTime');
    assert.ok(String(created.urlPrefix).includes(created.id), 'urlPrefix addresses the endpoint by ID');

    const fetched = (await harness.operator('getNexusEndpoint', { id: created.id })).endpoint;
    assert.equal(fetched.id, created.id);
    assert.equal(Number(fetched.version), 1);
    assert.equal(fetched.spec.target.worker.taskQueue, 'payments-queue');
    assert.equal(timestampMs(fetched.createdTime), createdAt);

    const updated = (await harness.operator('updateNexusEndpoint', {
      id: created.id, version: 1, spec: workerSpec('payments', 'handlers', 'payments-v2'),
    })).endpoint;
    assert.equal(updated.id, created.id);
    assert.equal(Number(updated.version), 2);
    assert.equal(updated.spec.target.worker.taskQueue, 'payments-v2');
    assert.equal(timestampMs(updated.createdTime), createdAt, 'createdTime survives an update');
    assert.ok(timestampMs(updated.lastModifiedTime) >= createdAt, 'an update sets lastModifiedTime');
    const refetched = (await harness.operator('getNexusEndpoint', { id: created.id })).endpoint;
    assert.equal(Number(refetched.version), 2);
    assert.equal(refetched.spec.target.worker.taskQueue, 'payments-v2');

    assert.deepEqual({ ...await harness.operator('deleteNexusEndpoint', { id: created.id, version: 2 }) }, {});
    await expectRpcError(harness.operator('getNexusEndpoint', { id: created.id }), status.NOT_FOUND);
    await expectRpcError(harness.operator('deleteNexusEndpoint', { id: created.id, version: 2 }), status.NOT_FOUND);
    await expectRpcError(harness.operator('updateNexusEndpoint', {
      id: created.id, version: 2, spec: workerSpec('payments', 'handlers', 'payments-v3'),
    }), status.NOT_FOUND);
    assert.deepEqual(await allNexusEndpoints(harness), []);
  });
});

test('Nexus endpoint creation rejects duplicate names and incomplete specs', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'handlers');
    const original = (await harness.operator('createNexusEndpoint', {
      spec: workerSpec('payments', 'handlers', 'payments-queue'),
    })).endpoint;

    await expectRpcError(harness.operator('createNexusEndpoint', {
      spec: externalSpec('payments', 'https://payments.example.com'),
    }), status.ALREADY_EXISTS, /payments/);
    await expectRpcError(harness.operator('createNexusEndpoint', {}), status.INVALID_ARGUMENT);
    await expectRpcError(harness.operator('createNexusEndpoint', {
      spec: workerSpec('', 'handlers', 'queue'),
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.operator('createNexusEndpoint', { spec: { name: 'no-target' } }),
      status.INVALID_ARGUMENT);
    await expectRpcError(harness.operator('createNexusEndpoint', {
      spec: workerSpec('no-queue', 'handlers', ''),
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.operator('createNexusEndpoint', {
      spec: externalSpec('ftp-target', 'ftp://files.example.com'),
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.operator('createNexusEndpoint', {
      spec: externalSpec('relative-target', '/just/a/path'),
    }), status.INVALID_ARGUMENT);
    await expectRpcError(harness.operator('deleteNexusEndpoint', { id: original.id, version: 0 }),
      status.INVALID_ARGUMENT);
    await expectRpcError(harness.operator('getNexusEndpoint', { id: randomUUID() }), status.NOT_FOUND);

    const endpoints = await allNexusEndpoints(harness);
    assert.deepEqual(endpoints.map(endpoint => endpoint.id), [original.id]);
    assert.equal(endpoints[0]!.spec.target.worker.taskQueue, 'payments-queue');
  });
});

test('listNexusEndpoints pages through every endpoint and filters by exact name', async () => {
  await withHarness(async harness => {
    const names = ['alpha-1', 'bravo-2', 'charlie-3', 'delta-4', 'echo-5'];
    for (const name of names) {
      await harness.operator('createNexusEndpoint', { spec: externalSpec(name, `https://${name}.example.com/nexus`) });
    }

    const seen: string[] = [];
    let pages = 0;
    let nextPageToken: Uint8Array | undefined;
    do {
      const page = await harness.operator('listNexusEndpoints', {
        pageSize: 2, ...(nextPageToken ? { nextPageToken } : {}),
      });
      pages += 1;
      assert.ok(page.endpoints.length <= 2, 'a page holds at most pageSize endpoints');
      seen.push(...(page.endpoints as RpcResponse[]).map(endpoint => String(endpoint.spec.name)));
      nextPageToken = page.nextPageToken?.length ? page.nextPageToken : undefined;
    } while (nextPageToken && pages < 10);
    assert.ok(pages >= 3, `five endpoints need at least three pages of two (got ${pages})`);
    assert.deepEqual([...seen].sort(), names);

    const filtered = await harness.operator('listNexusEndpoints', { name: 'charlie-3' });
    assert.deepEqual((filtered.endpoints as RpcResponse[]).map(endpoint => endpoint.spec.name), ['charlie-3']);
    assert.equal(filtered.endpoints[0].spec.target.external.url, 'https://charlie-3.example.com/nexus');
    assert.equal(filtered.nextPageToken.length, 0);
    assert.deepEqual((await harness.operator('listNexusEndpoints', { name: 'charlie' })).endpoints, [],
      'the name filter is an exact match');
  });
});

test('updating a Nexus endpoint with a stale version is FAILED_PRECONDITION', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'handlers');
    const created = (await harness.operator('createNexusEndpoint', {
      spec: workerSpec('payments', 'handlers', 'payments-queue'),
    })).endpoint;
    await harness.operator('updateNexusEndpoint', {
      id: created.id, version: 1, spec: workerSpec('payments', 'handlers', 'payments-v2'),
    });
    // matching's nexus_endpoint_client: "nexus endpoint version mismatch. received: %v expected %v".
    await expectRpcError(harness.operator('updateNexusEndpoint', {
      id: created.id, version: 1, spec: workerSpec('payments', 'handlers', 'payments-v3'),
    }), status.FAILED_PRECONDITION, /version mismatch/);
    const current = (await harness.operator('getNexusEndpoint', { id: created.id })).endpoint;
    assert.equal(Number(current.version), 2);
    assert.equal(current.spec.target.worker.taskQueue, 'payments-v2');
  });
});

test('Nexus endpoint names must match ^[a-zA-Z][a-zA-Z0-9-]*[a-zA-Z0-9]$', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'handlers');
    for (const name of ['has_underscore', 'bad_name!', '9starts-with-digit', 'ends-with-dash-', 'x']) {
      await expectRpcError(harness.operator('createNexusEndpoint', {
        spec: workerSpec(name, 'handlers', 'queue'),
      }), status.INVALID_ARGUMENT);
    }
    assert.deepEqual(await allNexusEndpoints(harness), []);
  });
});

test('a Nexus endpoint whose worker target namespace does not exist is FAILED_PRECONDITION', async () => {
  await withHarness(async harness => {
    // Frontend validateUpsertSpec: "could not verify namespace referenced by target exists".
    await expectRpcError(harness.operator('createNexusEndpoint', {
      spec: workerSpec('orphan', 'no-such-namespace', 'queue'),
    }), status.FAILED_PRECONDITION, /namespace/);
    assert.deepEqual(await allNexusEndpoints(harness), []);
  });
});

test('a Nexus endpoint urlPrefix is /nexus/endpoints/{id}/services', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'handlers');
    const created = (await harness.operator('createNexusEndpoint', {
      spec: workerSpec('payments', 'handlers', 'payments-queue'),
    })).endpoint;
    assert.equal(created.urlPrefix, `/nexus/endpoints/${created.id}/services`);
    const fetched = (await harness.operator('getNexusEndpoint', { id: created.id })).endpoint;
    assert.equal(fetched.urlPrefix, `/nexus/endpoints/${created.id}/services`);
  });
});

test('deleting a Nexus endpoint does not compare the endpoint version', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'handlers');
    const created = (await harness.operator('createNexusEndpoint', {
      spec: workerSpec('payments', 'handlers', 'payments-queue'),
    })).endpoint;
    await harness.operator('updateNexusEndpoint', {
      id: created.id, version: 1, spec: workerSpec('payments', 'handlers', 'payments-v2'),
    });
    // Matching's DeleteNexusEndpoint looks the entry up by ID only; the frontend just requires version > 0.
    assert.deepEqual({ ...await harness.operator('deleteNexusEndpoint', { id: created.id, version: 1 }) }, {});
    await expectRpcError(harness.operator('getNexusEndpoint', { id: created.id }), status.NOT_FOUND);
  });
});

// --- Clusters -----------------------------------------------------------------------------------

test('listClusters reports the local cluster and paginates over added remote clusters', async () => {
  await withHarness(async harness => {
    const local = await harness.operator('listClusters', {});
    assert.equal(local.clusters.length, 1);
    assert.equal(local.nextPageToken.length, 0);
    const [cluster] = local.clusters as RpcResponse[];
    assert.equal(cluster!.clusterName, 'test-cluster');
    assert.ok(cluster!.clusterId, 'the local cluster has an ID');
    assert.equal(cluster!.address, '127.0.0.1:7233');
    assert.equal(cluster!.httpAddress, '127.0.0.1:7243');
    assert.equal(Number(cluster!.initialFailoverVersion), 1);
    assert.equal(cluster!.historyShardCount, 4);
    assert.equal(cluster!.isConnectionEnabled, true);

    const remote = await startFakeRemoteCluster(remoteClusterMetadata);
    try {
      assert.deepEqual({ ...await harness.operator('addOrUpdateRemoteCluster', {
        frontendAddress: remote.address, enableRemoteClusterConnection: true,
      }) }, {});
      const { clusters, pages } = await listAllClusters(harness, 1);
      assert.ok(pages.length >= 2 && pages[0] === 1, `pageSize 1 splits the listing into pages (got ${pages})`);
      assert.deepEqual(clusters.map(entry => entry.clusterName).sort(), ['remote-cluster', 'test-cluster']);
      const added = clusters.find(entry => entry.clusterName === 'remote-cluster')!;
      assert.equal(added.clusterId, 'remote-cluster-id');
      assert.equal(added.address, remote.address);
      assert.equal(Number(added.initialFailoverVersion), 2);
      assert.equal(added.historyShardCount, 8);
      assert.equal(added.isConnectionEnabled, true);
      assert.equal(added.isReplicationEnabled, false);

      // AddOrUpdate on a known cluster updates its connection settings in place.
      await harness.operator('addOrUpdateRemoteCluster', {
        frontendAddress: remote.address, enableRemoteClusterConnection: false,
      });
      const updated = (await listAllClusters(harness, 100)).clusters;
      assert.equal(updated.length, 2);
      assert.equal(updated.find(entry => entry.clusterName === 'remote-cluster')!.isConnectionEnabled, false);

      assert.deepEqual({ ...await harness.operator('removeRemoteCluster', { clusterName: 'remote-cluster' }) }, {});
      assert.deepEqual((await listAllClusters(harness, 100)).clusters.map(entry => entry.clusterName), ['test-cluster']);
      await expectRpcError(harness.operator('removeRemoteCluster', { clusterName: 'remote-cluster' }), status.NOT_FOUND);
    } finally {
      await remote.close();
    }
  });
});

test('addOrUpdateRemoteCluster refuses unreachable addresses and the local cluster itself', async () => {
  await withHarness(async harness => {
    await expectRpcError(harness.operator('addOrUpdateRemoteCluster', {
      frontendAddress: '127.0.0.1:1', enableRemoteClusterConnection: true,
    }), status.UNAVAILABLE);

    const impostor = await startFakeRemoteCluster({ ...remoteClusterMetadata, clusterName: 'test-cluster' });
    try {
      await expectRpcError(harness.operator('addOrUpdateRemoteCluster', {
        frontendAddress: impostor.address, enableRemoteClusterConnection: true,
      }), status.INVALID_ARGUMENT);
    } finally {
      await impostor.close();
    }
    await expectRpcError(harness.operator('removeRemoteCluster', { clusterName: 'never-added' }), status.NOT_FOUND);
    assert.deepEqual((await listAllClusters(harness, 100)).clusters.map(entry => entry.clusterName), ['test-cluster']);
  });
});

test('addOrUpdateRemoteCluster rejects remote metadata incompatible with the local cluster', async () => {
  await withHarness(async harness => {
    // Local cluster: initialFailoverVersion 1, failoverVersionIncrement 10.
    const mismatchedIncrement = await startFakeRemoteCluster({ ...remoteClusterMetadata, failoverVersionIncrement: 1 });
    const conflictingInitialVersion = await startFakeRemoteCluster({
      ...remoteClusterMetadata, clusterName: 'conflicting-cluster', initialFailoverVersion: 1,
    });
    try {
      await expectRpcError(harness.operator('addOrUpdateRemoteCluster', {
        frontendAddress: mismatchedIncrement.address, enableRemoteClusterConnection: true,
      }), status.INVALID_ARGUMENT);
      await expectRpcError(harness.operator('addOrUpdateRemoteCluster', {
        frontendAddress: conflictingInitialVersion.address, enableRemoteClusterConnection: true,
      }), status.INVALID_ARGUMENT);
      assert.deepEqual((await listAllClusters(harness, 100)).clusters.map(entry => entry.clusterName), ['test-cluster']);
    } finally {
      await mismatchedIncrement.close();
      await conflictingInitialVersion.close();
    }
  });
});

// --- Namespace deletion -------------------------------------------------------------------------

test('deleteNamespace renames the namespace away so its name is free again', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'doomed');
    const deleted = await harness.operator('deleteNamespace', { namespace: 'doomed' });
    assert.equal(typeof deleted.deletedNamespace, 'string');
    assert.ok(deleted.deletedNamespace.length > 0);
    assert.notEqual(deleted.deletedNamespace, 'doomed');
    await expectRpcError(harness.rpc('describeNamespace', { namespace: 'doomed' }), status.NOT_FOUND);

    await registerNamespace(harness, 'doomed');
    const reborn = await harness.rpc('describeNamespace', { namespace: 'doomed' });
    const rebornId = String(reborn.namespaceInfo.id);
    const byId = await harness.operator('deleteNamespace', { namespaceId: rebornId });
    assert.ok(byId.deletedNamespace.length > 0);
    assert.notEqual(byId.deletedNamespace, deleted.deletedNamespace);
    await expectRpcError(harness.rpc('describeNamespace', { namespace: 'doomed' }), status.NOT_FOUND);

    await expectRpcError(harness.operator('deleteNamespace', { namespace: 'never-registered' }), status.NOT_FOUND);
    await expectRpcError(harness.operator('deleteNamespace', {}), status.INVALID_ARGUMENT);
    await registerNamespace(harness, 'kept');
    const keptId = String((await harness.rpc('describeNamespace', { namespace: 'kept' })).namespaceInfo.id);
    await expectRpcError(harness.operator('deleteNamespace', { namespace: 'kept', namespaceId: keptId }),
      status.INVALID_ARGUMENT);
    assert.equal((await harness.rpc('describeNamespace', { namespace: 'kept' })).namespaceInfo.name, 'kept');
  });
});

test('deleteNamespace renames the namespace to <name>-deleted-<first five characters of its ID>', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'doomed');
    const id = String((await harness.rpc('describeNamespace', { namespace: 'doomed' })).namespaceInfo.id);
    const deleted = await harness.operator('deleteNamespace', { namespace: 'doomed' });
    assert.equal(deleted.deletedNamespace, `doomed-deleted-${id.slice(0, 5)}`);
  });
});

test('deleteNamespace uses a longer ID prefix when the five-character deleted name is taken', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'crowded');
    const id = String((await harness.rpc('describeNamespace', { namespace: 'crowded' })).namespaceInfo.id);
    await registerNamespace(harness, `crowded-deleted-${id.slice(0, 5)}`);
    const deleted = await harness.operator('deleteNamespace', { namespace: 'crowded' });
    assert.equal(deleted.deletedNamespace, `crowded-deleted-${id.slice(0, 6)}`);
  });
});

test('the temporal-system namespace cannot be deleted', async () => {
  await withHarness(async harness => {
    assert.equal((await harness.rpc('describeNamespace', { namespace: 'temporal-system' })).namespaceInfo.name,
      'temporal-system');
    await expectRpcError(harness.operator('deleteNamespace', { namespace: 'temporal-system' }),
      status.FAILED_PRECONDITION, /system namespace/);
    assert.equal((await harness.rpc('describeNamespace', { namespace: 'temporal-system' })).namespaceInfo.name,
      'temporal-system');
  });
});

test('a namespace targeted by a Nexus endpoint cannot be deleted', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'handlers');
    await harness.operator('createNexusEndpoint', { spec: workerSpec('payments', 'handlers', 'payments-queue') });
    // ValidateNexusEndpointsActivity: "cannot delete a namespace that is a target of a Nexus endpoint %s".
    await expectRpcError(harness.operator('deleteNamespace', { namespace: 'handlers' }),
      status.FAILED_PRECONDITION, /payments/);
    assert.equal((await harness.rpc('describeNamespace', { namespace: 'handlers' })).namespaceInfo.name, 'handlers');
  });
});
