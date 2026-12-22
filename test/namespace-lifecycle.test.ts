import assert from 'node:assert/strict';
import { test } from 'node:test';
import { startInProcessService, type InProcessService } from './support/in-process-service.js';
import { durationMs, enums, expectRpcError, registerNamespace, status } from './support/workflow-driver.js';

const { NamespaceState } = enums;

async function withHarness(body: (harness: InProcessService) => Promise<void>): Promise<void> {
  const harness = await startInProcessService();
  try {
    await body(harness);
  } finally {
    await harness.close();
  }
}

test('register stores the namespace info and config that describe returns', async () => {
  await withHarness(async harness => {
    await harness.rpc('registerNamespace', {
      namespace: 'orders',
      description: 'order processing',
      ownerEmail: 'owner@example.com',
      workflowExecutionRetentionPeriod: { seconds: 3 * 86_400 },
      data: { team: 'payments', tier: 'gold' },
    });

    const described = await harness.rpc('describeNamespace', { namespace: 'orders' });
    const info = described.namespaceInfo;
    assert.equal(info.name, 'orders');
    assert.match(String(info.id), /^[0-9a-f-]{36}$/);
    assert.equal(info.description, 'order processing');
    assert.equal(info.ownerEmail, 'owner@example.com');
    assert.equal(info.state, NamespaceState.NAMESPACE_STATE_REGISTERED);
    assert.deepEqual({ ...info.data }, { team: 'payments', tier: 'gold' });
    assert.equal(info.supportsSchedules, true);
    assert.equal(durationMs(described.config.workflowExecutionRetentionTtl), 3 * 86_400_000);
    assert.equal(described.isGlobalNamespace, false);
    assert.equal(described.replicationConfig.activeClusterName, 'test-cluster');
    assert.deepEqual(described.replicationConfig.clusters.map((cluster: { clusterName: string }) => cluster.clusterName),
      ['test-cluster']);
    assert.equal(Number(described.failoverVersion), 1);
  });
});

test('registering an existing name fails with ALREADY_EXISTS and keeps the original', async () => {
  await withHarness(async harness => {
    await harness.rpc('registerNamespace', {
      namespace: 'dup', description: 'first', workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    await expectRpcError(harness.rpc('registerNamespace', {
      namespace: 'dup', description: 'second', workflowExecutionRetentionPeriod: { seconds: 86_400 },
    }), status.ALREADY_EXISTS, /already exists/);
    const described = await harness.rpc('describeNamespace', { namespace: 'dup' });
    assert.equal(described.namespaceInfo.description, 'first');
  });
});

test('describe and update of an unknown namespace fail with NOT_FOUND; a missing name is INVALID_ARGUMENT', async () => {
  await withHarness(async harness => {
    await expectRpcError(harness.rpc('describeNamespace', { namespace: 'missing' }), status.NOT_FOUND);
    await expectRpcError(harness.rpc('updateNamespace', {
      namespace: 'missing', updateInfo: { description: 'x' },
    }), status.NOT_FOUND);
    await expectRpcError(harness.rpc('deprecateNamespace', { namespace: 'missing' }), status.NOT_FOUND);
    await expectRpcError(harness.rpc('registerNamespace', {
      namespace: '', workflowExecutionRetentionPeriod: { seconds: 86_400 },
    }), status.INVALID_ARGUMENT);
  });
});

test('update changes the description and owner and returns the updated namespace', async () => {
  await withHarness(async harness => {
    await harness.rpc('registerNamespace', {
      namespace: 'billing', description: 'old', ownerEmail: 'old@example.com',
      workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    const updated = await harness.rpc('updateNamespace', {
      namespace: 'billing',
      updateInfo: { description: 'new', ownerEmail: 'new@example.com' },
    });
    assert.equal(updated.namespaceInfo.description, 'new');
    assert.equal(updated.namespaceInfo.ownerEmail, 'new@example.com');
    assert.equal(durationMs(updated.config.workflowExecutionRetentionTtl), 86_400_000);

    const described = await harness.rpc('describeNamespace', { namespace: 'billing' });
    assert.equal(described.namespaceInfo.description, 'new');
    assert.equal(described.namespaceInfo.ownerEmail, 'new@example.com');
  });
});

test('update with only a new retention period changes the retention', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'retention');
    const updated = await harness.rpc('updateNamespace', {
      namespace: 'retention', config: { workflowExecutionRetentionTtl: { seconds: 7 * 86_400 } },
    });
    assert.equal(durationMs(updated.config.workflowExecutionRetentionTtl), 7 * 86_400_000);
    const described = await harness.rpc('describeNamespace', { namespace: 'retention' });
    assert.equal(durationMs(described.config.workflowExecutionRetentionTtl), 7 * 86_400_000);
  });
});

test('an update that sets only the owner keeps the description and data', async () => {
  await withHarness(async harness => {
    await harness.rpc('registerNamespace', {
      namespace: 'partial', description: 'keep me', ownerEmail: 'old@example.com',
      workflowExecutionRetentionPeriod: { seconds: 86_400 }, data: { team: 'core' },
    });
    await harness.rpc('updateNamespace', {
      namespace: 'partial', updateInfo: { ownerEmail: 'new@example.com' },
    });
    const described = await harness.rpc('describeNamespace', { namespace: 'partial' });
    assert.equal(described.namespaceInfo.ownerEmail, 'new@example.com');
    assert.equal(described.namespaceInfo.description, 'keep me');
    assert.deepEqual({ ...described.namespaceInfo.data }, { team: 'core' });
  });
});

test('update records bad binaries and deleteBadBinary removes one; deleting an unknown checksum is INVALID_ARGUMENT', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'binaries');
    const updated = await harness.rpc('updateNamespace', {
      namespace: 'binaries',
      config: {
        badBinaries: {
          binaries: {
            'checksum-a': { reason: 'crashes', operator: 'user03' },
            'checksum-b': { reason: 'leaks', operator: 'user06' },
          },
        },
      },
    });
    const binaries = updated.config.badBinaries.binaries;
    assert.deepEqual(Object.keys(binaries).sort(), ['checksum-a', 'checksum-b']);
    assert.equal(binaries['checksum-a'].reason, 'crashes');
    assert.equal(binaries['checksum-a'].operator, 'user03');
    assert.ok(Number(binaries['checksum-a'].createTime.seconds) > 0, 'the bad binary records its creation time');

    const afterDelete = await harness.rpc('updateNamespace', { namespace: 'binaries', deleteBadBinary: 'checksum-a' });
    assert.deepEqual(Object.keys(afterDelete.config.badBinaries.binaries), ['checksum-b']);

    await expectRpcError(harness.rpc('updateNamespace', { namespace: 'binaries', deleteBadBinary: 'checksum-a' }),
      status.INVALID_ARGUMENT, /checksum-a/);
  });
});

test('a local namespace cannot change replication without promoteNamespace', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'local-only');
    await expectRpcError(harness.rpc('updateNamespace', {
      namespace: 'local-only',
      replicationConfig: { activeClusterName: 'test-cluster', clusters: [{ clusterName: 'test-cluster' }] },
    }), status.FAILED_PRECONDITION, /promoteNamespace/);
  });
});

test('promoting a namespace with an explicit replication config makes it global on this cluster', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'promoted');
    const updated = await harness.rpc('updateNamespace', {
      namespace: 'promoted', promoteNamespace: true,
      replicationConfig: { activeClusterName: 'test-cluster', clusters: [{ clusterName: 'test-cluster' }] },
    });
    assert.equal(updated.isGlobalNamespace, true);
    assert.equal(updated.replicationConfig.activeClusterName, 'test-cluster');
    const described = await harness.rpc('describeNamespace', { namespace: 'promoted' });
    assert.equal(described.isGlobalNamespace, true);
    assert.deepEqual(described.replicationConfig.clusters.map((cluster: { clusterName: string }) => cluster.clusterName),
      ['test-cluster']);
  });
});

test('promoting a local namespace without a replication config keeps its current cluster list', async () => {
  await withHarness(async harness => {
    await registerNamespace(harness, 'promote-only');
    const updated = await harness.rpc('updateNamespace', { namespace: 'promote-only', promoteNamespace: true });
    assert.equal(updated.isGlobalNamespace, true);
    assert.equal(updated.replicationConfig.activeClusterName, 'test-cluster');
  });
});

test('a global namespace must include this cluster and may not name an unconfigured remote cluster', async () => {
  await withHarness(async harness => {
    await expectRpcError(harness.rpc('registerNamespace', {
      namespace: 'global-elsewhere', isGlobalNamespace: true, workflowExecutionRetentionPeriod: { seconds: 86_400 },
      clusters: [{ clusterName: 'other' }], activeClusterName: 'other',
    }), status.INVALID_ARGUMENT, /must include this cluster/);
    await expectRpcError(harness.rpc('registerNamespace', {
      namespace: 'global-bad-active', isGlobalNamespace: true, workflowExecutionRetentionPeriod: { seconds: 86_400 },
      clusters: [{ clusterName: 'test-cluster' }], activeClusterName: 'nowhere',
    }), status.INVALID_ARGUMENT, /activeClusterName/);
    await expectRpcError(harness.rpc('registerNamespace', {
      namespace: 'global-dup', isGlobalNamespace: true, workflowExecutionRetentionPeriod: { seconds: 86_400 },
      clusters: [{ clusterName: 'test-cluster' }, { clusterName: 'test-cluster' }],
    }), status.INVALID_ARGUMENT, /unique/);

    await harness.rpc('registerNamespace', {
      namespace: 'global-local', isGlobalNamespace: true, workflowExecutionRetentionPeriod: { seconds: 86_400 },
      clusters: [{ clusterName: 'test-cluster' }], activeClusterName: 'test-cluster',
    });
    const described = await harness.rpc('describeNamespace', { namespace: 'global-local' });
    assert.equal(described.isGlobalNamespace, true);
    assert.equal(described.replicationConfig.activeClusterName, 'test-cluster');
  });
});

test('deprecating a namespace keeps it describable but rejects new workflow starts', async () => {
  await withHarness(async harness => {
    await harness.rpc('registerNamespace', {
      namespace: 'retiring', description: 'kept', workflowExecutionRetentionPeriod: { seconds: 2 * 86_400 },
    });
    await harness.rpc('updateNamespace', {
      namespace: 'retiring', config: { badBinaries: { binaries: { bad: { reason: 'r', operator: 'o' } } } },
    });
    await harness.rpc('deprecateNamespace', { namespace: 'retiring' });

    const described = await harness.rpc('describeNamespace', { namespace: 'retiring' });
    assert.equal(described.namespaceInfo.state, NamespaceState.NAMESPACE_STATE_DEPRECATED);
    assert.equal(described.namespaceInfo.description, 'kept');
    assert.equal(durationMs(described.config.workflowExecutionRetentionTtl), 2 * 86_400_000);
    assert.deepEqual(Object.keys(described.config.badBinaries.binaries), ['bad']);

    await expectRpcError(harness.rpc('startWorkflowExecution', {
      namespace: 'retiring', workflowId: 'late', workflowType: { name: 'wf' }, taskQueue: { name: 'q' },
      requestId: 'late-start',
    }), status.FAILED_PRECONDITION, /deprecated/);
  });
});

test('list namespaces pages through every registered namespace with page tokens', async () => {
  await withHarness(async harness => {
    for (const name of ['ns-a', 'ns-b', 'ns-c']) await registerNamespace(harness, name);

    const seen: string[] = [];
    let nextPageToken: Uint8Array | undefined;
    let pages = 0;
    do {
      const page = await harness.rpc('listNamespaces', { pageSize: 1, ...(nextPageToken ? { nextPageToken } : {}) });
      pages += 1;
      assert.equal(page.namespaces.length, 1, 'each page holds at most pageSize namespaces');
      seen.push(...page.namespaces.map((entry: { namespaceInfo: { name: string } }) => entry.namespaceInfo.name));
      nextPageToken = page.nextPageToken?.length ? page.nextPageToken : undefined;
    } while (nextPageToken && pages < 10);
    assert.ok(['ns-a', 'ns-b', 'ns-c'].every(name => seen.includes(name)), `listed ${seen.join(', ')}`);
    assert.equal(new Set(seen).size, seen.length, 'no namespace is listed twice');
    assert.equal(pages, seen.length);

    const all = await harness.rpc('listNamespaces', {});
    assert.equal(all.nextPageToken.length, 0);
    assert.deepEqual(all.namespaces.map((entry: { namespaceInfo: { name: string } }) => entry.namespaceInfo.name), seen);
  });
});
