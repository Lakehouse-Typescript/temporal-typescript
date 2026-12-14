/**
 * History store contract: namespaces (create / update / soft delete / restore / hard delete),
 * custom search attributes, namespace replication outbox, cluster membership, server version info,
 * Nexus endpoints and remote clusters. Every test runs on SQLite, PostgreSQL and MySQL (the SQL
 * backends skip unless TEMPORAL_TEST_POSTGRES_URL / TEMPORAL_TEST_MYSQL_URL are set) with identical
 * expectations.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import type { NamespaceRestoreRecord, NexusEndpointRecord, RemoteClusterRecord } from '../src/domain.js';
import { temporal } from '../src/temporal-proto.js';
import type { ScheduleRecord } from '../src/domain.js';
import {
  historyContract,
  newNamespace,
  workflowKey,
  workflowStart,
} from './support/history-contract-fixtures.js';
import { HISTORY_STORE_TEST_CLUSTER } from './support/history-store-backends.js';

const { IndexedValueType, NamespaceRestoreState } = temporal.api.enums.v1;

function schedule(namespaceId: string, scheduleId: string): ScheduleRecord {
  return {
    namespaceId, scheduleId, scheduleData: temporal.api.schedule.v1.Schedule.encode({ state: { paused: false } }).finish(),
    infoData: new Uint8Array(), memoData: new Uint8Array(), searchAttributesData: new Uint8Array(),
    conflictToken: new Uint8Array([1]), nextScheduledTime: null, nextScheduledActionTime: null, nextActionTime: null,
    bufferedTime: null, bufferedScheduledTime: null, manualActionsData: '[]', actionCount: 0, createdAt: 1, updatedAt: 1,
  };
}

historyContract('ensureNamespace round-trips every field, is idempotent by name, and lists by name', async ({ store }) => {
  const id = randomUUID();
  const created = await store.ensureNamespace(newNamespace({
    id,
    name: `zz-full-${id}`,
    description: 'full',
    ownerEmail: 'full@example.com',
    retentionSeconds: 3_600,
    createdAt: 1_700_000_000_123,
    data: { team: 'payments' },
    badBinaries: { 'bad-checksum': { reason: 'broken', operator: 'ops', createTime: 1_700_000_000_000 } },
    historyArchivalState: 2,
    historyArchivalUri: 'file:///tmp/history',
    visibilityArchivalState: 1,
    visibilityArchivalUri: 'file:///tmp/visibility',
    customSearchAttributeAliases: { CustomKeywordField: 'Region' },
  }));
  assert.deepEqual({
    id: created.id,
    name: created.name,
    description: created.description,
    ownerEmail: created.ownerEmail,
    retentionSeconds: created.retentionSeconds,
    configVersion: created.configVersion,
    state: created.state,
    createdAt: created.createdAt,
    data: created.data,
    badBinaries: created.badBinaries,
    replicationConfig: created.replicationConfig,
    failoverVersion: created.failoverVersion,
    failoverHistory: created.failoverHistory,
    isGlobalNamespace: created.isGlobalNamespace,
    historyArchivalState: created.historyArchivalState,
    historyArchivalUri: created.historyArchivalUri,
    visibilityArchivalState: created.visibilityArchivalState,
    visibilityArchivalUri: created.visibilityArchivalUri,
    customSearchAttributeAliases: created.customSearchAttributeAliases,
  }, {
    id,
    name: `zz-full-${id}`,
    description: 'full',
    ownerEmail: 'full@example.com',
    retentionSeconds: 3_600,
    configVersion: 1,
    state: 1,
    createdAt: 1_700_000_000_123,
    data: { team: 'payments' },
    badBinaries: { 'bad-checksum': { reason: 'broken', operator: 'ops', createTime: 1_700_000_000_000 } },
    replicationConfig: { activeClusterName: HISTORY_STORE_TEST_CLUSTER, clusters: [{ clusterName: HISTORY_STORE_TEST_CLUSTER }] },
    failoverVersion: 1,
    failoverHistory: [],
    isGlobalNamespace: false,
    historyArchivalState: 2,
    historyArchivalUri: 'file:///tmp/history',
    visibilityArchivalState: 1,
    visibilityArchivalUri: 'file:///tmp/visibility',
    customSearchAttributeAliases: { CustomKeywordField: 'Region' },
  });
  assert.deepEqual(await store.getNamespaceById(id), created);
  assert.deepEqual(await store.getNamespaceByName(`zz-full-${id}`), created);

  // A second ensure with the same name keeps the original row, even when other fields differ.
  const again = await store.ensureNamespace(newNamespace({ id: randomUUID(), name: `zz-full-${id}`, description: 'other' }));
  assert.deepEqual(again, created);

  const aId = randomUUID();
  await store.ensureNamespace(newNamespace({ id: aId, name: `aa-first-${aId}` }));
  const listed = (await store.listNamespaces()).map(namespace => namespace.name);
  assert.deepEqual(listed, [...listed].sort(), 'listNamespaces is ordered by name');
  assert.equal(listed[0], `aa-first-${aId}`);
  assert.equal(listed.at(-1), `zz-full-${id}`);
  assert.equal(await store.getNamespaceById(randomUUID()), undefined);
  assert.equal(await store.getNamespaceByName('no-such-namespace'), undefined);
});

historyContract('updateNamespace bumps configVersion, replaces given fields and keeps omitted optional ones', async ({ store, namespace }) => {
  const base = await store.updateNamespace({
    id: namespace.id,
    name: namespace.name,
    description: 'first update',
    ownerEmail: 'new@example.com',
    retentionSeconds: 7_200,
    createdAt: namespace.createdAt,
    data: { a: '1' },
    badBinaries: { checksum: { reason: 'r', operator: 'o', createTime: 5 } },
    historyArchivalState: 1,
    historyArchivalUri: 'file:///archive',
  });
  assert.equal(base.configVersion, namespace.configVersion + 1);
  assert.equal(base.description, 'first update');
  assert.equal(base.ownerEmail, 'new@example.com');
  assert.equal(base.retentionSeconds, 7_200);
  assert.deepEqual(base.data, { a: '1' });
  assert.deepEqual(base.badBinaries, { checksum: { reason: 'r', operator: 'o', createTime: 5 } });
  assert.equal(base.historyArchivalUri, 'file:///archive');

  const second = await store.updateNamespace({
    id: namespace.id,
    name: namespace.name,
    description: 'second update',
    ownerEmail: 'new@example.com',
    retentionSeconds: 60,
    createdAt: namespace.createdAt,
  });
  assert.equal(second.configVersion, namespace.configVersion + 2);
  assert.deepEqual(second.data, {}, 'data is always replaced');
  assert.deepEqual(second.badBinaries, { checksum: { reason: 'r', operator: 'o', createTime: 5 } },
    'omitted bad binaries are kept');
  assert.equal(second.historyArchivalState, 1, 'omitted archival state is kept');
  assert.equal(second.historyArchivalUri, 'file:///archive');
  assert.equal(second.state, 1);
  assert.deepEqual(await store.getNamespaceById(namespace.id), second);

  await assert.rejects(store.updateNamespace(newNamespace()), /could not be loaded before update/);
});

historyContract('soft delete, restore and restore progress follow the conditional state machine', async ({ store, namespace }) => {
  const running = (runId: string, processed: number): NamespaceRestoreRecord => ({
    state: NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING,
    hostCluster: HISTORY_STORE_TEST_CLUSTER,
    startTime: 1_000,
    closeTime: null,
    runId,
    totalExecutionCount: 10,
    processedExecutionCount: processed,
  });
  assert.equal(await store.getNamespaceRestore(namespace.id), undefined);
  assert.equal(await store.restoreNamespace(namespace.id, running('r0', 0)), false,
    'an active namespace without an expected restore cannot be restored');

  assert.equal(await store.softDeleteNamespace(namespace.id), true);
  const deleted = await store.getNamespaceById(namespace.id);
  assert.deepEqual([deleted?.state, deleted?.configVersion], [4, namespace.configVersion + 1]);
  assert.equal(await store.softDeleteNamespace(namespace.id), true, 'soft delete is idempotent');
  assert.equal((await store.getNamespaceById(namespace.id))?.configVersion, namespace.configVersion + 1);
  assert.equal(await store.restoreNamespace(namespace.id, running('r1', 0), null), false,
    'an expected restore is only checked for active namespaces');

  assert.equal(await store.restoreNamespace(namespace.id, running('r1', 0)), true);
  const restored = await store.getNamespaceById(namespace.id);
  assert.deepEqual([restored?.state, restored?.configVersion], [1, namespace.configVersion + 2]);
  assert.deepEqual(await store.getNamespaceRestore(namespace.id), running('r1', 0));

  // Restore progress is conditional on the run ID, the running state and monotonic progress.
  assert.equal(await store.updateNamespaceRestore(namespace.id, 'r1', running('other', 5)), false);
  assert.equal(await store.updateNamespaceRestore(namespace.id, 'r2', running('r2', 5)), false);
  assert.equal(await store.updateNamespaceRestore(namespace.id, 'r1', running('r1', 4)), true);
  assert.equal(await store.updateNamespaceRestore(namespace.id, 'r1', running('r1', 3)), false, 'progress cannot go backwards');
  assert.deepEqual(await store.getNamespaceRestore(namespace.id), running('r1', 4));

  // A second restore on an active namespace must name the current restore exactly.
  assert.equal(await store.restoreNamespace(namespace.id, running('r2', 0), null), false);
  assert.equal(await store.restoreNamespace(namespace.id, running('r2', 0),
    { runId: 'r1', state: NamespaceRestoreState.NAMESPACE_RESTORE_STATE_COMPLETED }), false);
  assert.equal(await store.restoreNamespace(namespace.id, running('r2', 0),
    { runId: 'r1', state: NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING }), true);
  assert.deepEqual(await store.getNamespaceRestore(namespace.id), running('r2', 0));

  // Soft deleting during a running restore marks the restore failed.
  assert.equal(await store.softDeleteNamespace(namespace.id), true);
  const failed = await store.getNamespaceRestore(namespace.id);
  assert.equal(failed?.state, NamespaceRestoreState.NAMESPACE_RESTORE_STATE_FAILED);
  assert.equal(failed?.runId, 'r2');
  assert.equal(typeof failed?.closeTime, 'number');
  assert.equal(await store.updateNamespaceRestore(namespace.id, 'r2', running('r2', 1)), false,
    'a soft-deleted namespace accepts no restore progress');

  assert.equal(await store.softDeleteNamespace(randomUUID()), false);
  assert.equal(await store.restoreNamespace(randomUUID(), running('x', 0)), false);
});

historyContract('deleteNamespace hides the namespace, deletes its resources, and finalizes after Matching cleanup',
  async ({ store, namespace }) => {
    const key = workflowKey(namespace.id, 'doomed');
    assert.equal(await store.startWorkflow(workflowStart(key)), true);
    assert.equal(await store.createSchedule(schedule(namespace.id, 'doomed-schedule')), true);
    assert.equal(await store.addCustomSearchAttributes(namespace.id, { DoomedKeyword: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD }), true);

    const temporaryName = `deleted-${namespace.id}`;
    assert.equal(await store.deleteNamespace(namespace.id, temporaryName, 0), true);
    assert.equal(await store.getNamespaceByName(namespace.name), undefined, 'the original name is released');
    assert.equal((await store.listNamespaces()).some(item => item.id === namespace.id), false);
    assert.equal(await store.deleteNamespace(namespace.id, 'ignored', 0), true, 'deleting again is a no-op');
    assert.equal(await store.getNamespaceByName('ignored'), undefined, 'a repeated delete does not rename again');
    assert.equal(await store.deleteNamespace(randomUUID(), 'missing', 0), false);

    // The name can be reused immediately by a new namespace.
    const reused = await store.ensureNamespace(newNamespace({ name: namespace.name }));
    assert.notEqual(reused.id, namespace.id);

    const deletionTime = Date.now();
    assert.equal(await store.processDueNamespaceDeletions(deletionTime, 10), 1);
    const matchingCleanupTime = Date.now();
    assert.deepEqual(await store.listDueNamespaceMatchingCleanups(matchingCleanupTime, 10), [namespace.id]);
    assert.equal(await store.finalizeNamespaceDeletion(namespace.id, matchingCleanupTime), true);
    assert.equal(await store.getNamespaceById(namespace.id), undefined);
    assert.equal(await store.getWorkflow(key), undefined);
    assert.equal(await store.getSchedule(namespace.id, 'doomed-schedule'), undefined);
    assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), {});
    assert.equal(await store.processDueNamespaceDeletions(Date.now(), 10), 0, 'nothing is left to process');
    assert.equal((await store.getNamespaceById(reused.id))?.state, 1, 'other namespaces are untouched');
  });

historyContract('a delayed namespace deletion keeps the namespace row until the delay has passed', async ({ store, namespace }) => {
  const now = Date.now();
  assert.equal(await store.deleteNamespace(namespace.id, `delayed-${namespace.id}`, 60_000), true);
  assert.equal(await store.processDueNamespaceDeletions(now, 10), 1, 'resources are deleted first');
  const deletionCompletedAt = Date.now();
  assert.deepEqual(await store.listDueNamespaceMatchingCleanups(deletionCompletedAt + 30_000, 10), [],
    'the row waits for the delay');
  const matchingCleanupTime = deletionCompletedAt + 90_000;
  assert.deepEqual(await store.listDueNamespaceMatchingCleanups(matchingCleanupTime, 10), [namespace.id]);
  assert.equal(await store.finalizeNamespaceDeletion(namespace.id, matchingCleanupTime), true,
    'Matching cleanup is followed by removing the namespace row');
  assert.deepEqual(await store.listDueNamespaceMatchingCleanups(now + 60_000, 10), []);
  assert.equal(await store.getNamespaceById(namespace.id), undefined);

  // Restoring a deleted namespace is not possible; restoring after resources were removed is undone by delete.
  assert.equal(await store.restoreNamespace(namespace.id, {
    state: NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING, hostCluster: HISTORY_STORE_TEST_CLUSTER,
    startTime: 1, closeTime: null, runId: 'gone', totalExecutionCount: 0, processedExecutionCount: 0,
  }), false);
});

historyContract('a deleted namespace stays readable by ID under its temporary name until it is removed',
  async ({ store, namespace }) => {
    const now = Date.now();
    assert.equal(await store.deleteNamespace(namespace.id, `deleted-${namespace.id}`, 60_000), true);
    const hidden = await store.getNamespaceById(namespace.id);
    assert.deepEqual([hidden?.name, hidden?.state], [`deleted-${namespace.id}`, 3]);
    assert.equal((await store.getNamespaceByName(`deleted-${namespace.id}`))?.id, namespace.id);
    assert.equal(await store.processDueNamespaceDeletions(now, 10), 1);
    assert.equal((await store.getNamespaceById(namespace.id))?.state, 3, 'kept while the delete delay runs');
  const matchingCleanupTime = Date.now() + 90_000;
  assert.deepEqual(await store.listDueNamespaceMatchingCleanups(matchingCleanupTime, 10), [namespace.id]);
  assert.equal(await store.finalizeNamespaceDeletion(namespace.id, matchingCleanupTime), true);
    assert.equal(await store.getNamespaceById(namespace.id), undefined);
  });

historyContract('custom search attributes are added once per name, listed by name and removed', async ({ store, namespace }) => {
  const { INDEXED_VALUE_TYPE_KEYWORD: KEYWORD, INDEXED_VALUE_TYPE_INT: INT, INDEXED_VALUE_TYPE_BOOL: BOOL } = IndexedValueType;
  assert.equal(await store.addCustomSearchAttributes(namespace.id, {}), false, 'an empty add is rejected');
  assert.equal(await store.addCustomSearchAttributes(namespace.id, { Zeta: KEYWORD, Alpha: INT }), true);
  assert.deepEqual(Object.entries(await store.listCustomSearchAttributes(namespace.id)), [['Alpha', INT], ['Zeta', KEYWORD]]);
  assert.equal(await store.addCustomSearchAttributes(namespace.id, { Alpha: BOOL, Beta: BOOL }), false,
    'an add naming an existing attribute is rejected as a whole');
  assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Alpha: INT, Zeta: KEYWORD });

  const other = await store.ensureNamespace(newNamespace());
  assert.equal(await store.addCustomSearchAttributes(other.id, { Alpha: BOOL }), true, 'names are scoped per namespace');
  assert.deepEqual(await store.listCustomSearchAttributes(other.id), { Alpha: BOOL });

  assert.equal(await store.removeCustomSearchAttributes(namespace.id, []), false);
  assert.equal(await store.removeCustomSearchAttributes(namespace.id, ['Alpha', 'Missing']), false,
    'a remove naming an unknown attribute is rejected as a whole');
  assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Alpha: INT, Zeta: KEYWORD });
  assert.equal(await store.removeCustomSearchAttributes(namespace.id, ['Alpha']), true);
  assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Zeta: KEYWORD });
  assert.deepEqual(await store.listCustomSearchAttributes(other.id), { Alpha: BOOL });
  assert.equal(await store.addCustomSearchAttributes(namespace.id, { Alpha: BOOL }), true, 'a removed name can be re-added');
  assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Alpha: BOOL, Zeta: KEYWORD });
});

historyContract('cluster scope promotes unambiguous namespace search attributes and disabling it copies them back',
  async ({ store, namespace }) => {
    const { INDEXED_VALUE_TYPE_KEYWORD: KEYWORD, INDEXED_VALUE_TYPE_INT: INT } = IndexedValueType;
    const other = await store.ensureNamespace(newNamespace());
    assert.equal(store.customSearchAttributesAreClusterScoped, false);
    assert.equal(await store.addCustomSearchAttributes(namespace.id, { Promoted: INT, Conflict: INT }), true);
    assert.equal(await store.addCustomSearchAttributes(other.id, { Conflict: KEYWORD }), true);

    await store.setCustomSearchAttributesClusterScoped(true);
    assert.equal(store.customSearchAttributesAreClusterScoped, true);
    assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Conflict: INT, Promoted: INT });
    assert.deepEqual(await store.listCustomSearchAttributes(other.id), { Conflict: KEYWORD, Promoted: INT },
      'a name with one type everywhere becomes cluster-wide; conflicting types stay per namespace');

    assert.equal(await store.addCustomSearchAttributes(other.id, { Shared: KEYWORD }), true);
    assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Conflict: INT, Promoted: INT, Shared: KEYWORD });
    assert.equal(await store.addCustomSearchAttributes(namespace.id, { Shared: INT }), false, 'already cluster-wide');
    assert.equal(await store.addCustomSearchAttributes(namespace.id, { Conflict: INT }), false, 'already used by a namespace');
    assert.equal(await store.removeCustomSearchAttributes(namespace.id, ['Shared']), true);
    assert.deepEqual(await store.listCustomSearchAttributes(other.id), { Conflict: KEYWORD, Promoted: INT });
    assert.equal(await store.removeCustomSearchAttributes(other.id, ['Shared']), false);

    await store.setCustomSearchAttributesClusterScoped(false);
    assert.equal(store.customSearchAttributesAreClusterScoped, false);
    assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Conflict: INT, Promoted: INT });
    assert.deepEqual(await store.listCustomSearchAttributes(other.id), { Conflict: KEYWORD, Promoted: INT });
    assert.equal(await store.removeCustomSearchAttributes(other.id, ['Promoted']), true, 'copies are namespace-local again');
    assert.deepEqual(await store.listCustomSearchAttributes(namespace.id), { Conflict: INT, Promoted: INT });
  });

historyContract('a global namespace queues one replication snapshot per peer that is claimed, retried and completed',
  async ({ store }) => {
    const id = randomUUID();
    const global = await store.ensureNamespace(newNamespace({
      id,
      isGlobalNamespace: true,
      replicationConfig: {
        activeClusterName: HISTORY_STORE_TEST_CLUSTER,
        clusters: [{ clusterName: HISTORY_STORE_TEST_CLUSTER }, { clusterName: 'peer-b' }, { clusterName: 'peer-a' }],
      },
    }));
    assert.equal(global.isGlobalNamespace, true);
    assert.ok(await store.hasPendingNamespaceSnapshot(id));

    const now = Date.now();
    const first = await store.claimReplicationOutbox(now, 30_000);
    const second = await store.claimReplicationOutbox(now, 30_000);
    assert.ok(first && second);
    assert.equal(await store.claimReplicationOutbox(now, 30_000), undefined, 'leased rows are not claimed twice');
    const claimed = [first, second].sort((left, right) => left.peerClusterName.localeCompare(right.peerClusterName));
    assert.deepEqual(claimed.map(item => [item.peerClusterName, item.namespaceId, item.workflowId, item.runId, item.attempts]),
      [['peer-a', id, '', '', 0], ['peer-b', id, '', '', 0]]);
    const snapshot = JSON.parse(claimed[0]!.snapshotJson) as { namespace?: { id?: string; name?: string } };
    assert.equal(snapshot.namespace?.id, id);
    assert.equal(snapshot.namespace?.name, global.name);

    assert.equal(await store.completeReplicationOutbox(
      claimed[0]!.id, claimed[0]!.revision + 1, claimed[0]!.leaseUntil), false, 'stale revision');
    assert.equal(await store.completeReplicationOutbox(
      claimed[0]!.id, claimed[0]!.revision, claimed[0]!.leaseUntil), true);
    assert.equal(await store.completeReplicationOutbox(
      claimed[0]!.id, claimed[0]!.revision, claimed[0]!.leaseUntil), false, 'already completed');
    assert.ok(await store.hasPendingNamespaceSnapshot(id), 'peer-b is still pending');

    assert.equal(await store.retryReplicationOutbox(
      claimed[1]!.id, claimed[1]!.revision, claimed[1]!.leaseUntil, now + 5_000, 'peer down'), true);
    assert.equal(await store.claimReplicationOutbox(now + 4_999, 30_000), undefined, 'a retried row waits for its backoff');
    const retried = await store.claimReplicationOutbox(now + 5_000, 30_000);
    assert.deepEqual([retried?.id, retried?.peerClusterName, retried?.attempts], [claimed[1]!.id, 'peer-b', 1]);
    assert.equal(await store.completeReplicationOutbox(retried!.id, retried!.revision, retried!.leaseUntil), true);
    assert.equal(await store.claimReplicationOutbox(Date.now(), 30_000), undefined, 'the outbox is drained');

    // An update of the global namespace queues a fresh snapshot for each peer.
    await store.updateNamespace({ ...newNamespace({ id, name: global.name }), description: 'replicated update' });
    const update = await store.claimReplicationOutbox(Date.now(), 30_000);
    assert.equal((JSON.parse(update!.snapshotJson) as { namespace?: { description?: string } }).namespace?.description,
      'replicated update');
  });

historyContract('hasPendingNamespaceSnapshot answers with a boolean', async ({ store, namespace }) => {
  const id = randomUUID();
  await store.ensureNamespace(newNamespace({
    id,
    isGlobalNamespace: true,
    replicationConfig: {
      activeClusterName: HISTORY_STORE_TEST_CLUSTER,
      clusters: [{ clusterName: HISTORY_STORE_TEST_CLUSTER }, { clusterName: 'peer' }],
    },
  }));
  assert.equal(await store.hasPendingNamespaceSnapshot(id), true);
  assert.equal(await store.hasPendingNamespaceSnapshot(namespace.id), false, 'a local namespace has nothing to replicate');
  const claimed = await store.claimReplicationOutbox(Date.now(), 30_000);
  assert.equal(await store.completeReplicationOutbox(claimed!.id, claimed!.revision, claimed!.leaseUntil), true);
  assert.equal(await store.hasPendingNamespaceSnapshot(id), false);
});

historyContract('frontend hosts and cluster service members expire with their leases', async ({ store }) => {
  const now = 1_700_000_000_000;
  await store.upsertFrontendHost({ hostId: 'fe-1', serviceAddress: '10.0.0.1:7233', leaseUntil: now + 1_000 });
  await store.upsertFrontendHost({ hostId: 'fe-2', serviceAddress: '10.0.0.2:7233', leaseUntil: now + 5_000 });
  assert.equal(await store.countActiveFrontendHosts(now), 2);
  await store.upsertFrontendHost({ hostId: 'fe-1', serviceAddress: '10.0.0.9:7233', leaseUntil: now + 9_000 });
  assert.equal(await store.countActiveFrontendHosts(now + 5_000), 1, 'fe-2 expired, fe-1 was renewed');
  await store.removeFrontendHost('fe-1');
  assert.equal(await store.countActiveFrontendHosts(now), 0, 'expired hosts were pruned and fe-1 removed');
  await assert.rejects(Promise.resolve().then(() => store.upsertFrontendHost({ hostId: ' ', serviceAddress: 'x', leaseUntil: 1 })),
    /Frontend host lease is invalid/);

  const member = (hostId: string, role: 'frontend' | 'history' | 'matching' | 'worker', leaseUntil: number) => ({
    hostId, role, rpcAddress: `${hostId}.local`, rpcPort: 7233, sessionStartedAt: now - 10_000,
    lastHeartbeatAt: now - 1, leaseUntil,
  });
  await store.upsertClusterServiceMember(member('m-history-b', 'history', now + 2_000));
  await store.upsertClusterServiceMember(member('m-frontend', 'frontend', now + 2_000));
  await store.upsertClusterServiceMember(member('m-history-a', 'history', now + 500));
  assert.deepEqual((await store.listActiveClusterServiceMembers(now)).map(item => item.hostId),
    ['m-frontend', 'm-history-a', 'm-history-b'], 'ordered by role, then host');
  await store.upsertClusterServiceMember({ ...member('m-frontend', 'matching', now + 3_000), sessionStartedAt: 42 });
  const renewed = await store.listActiveClusterServiceMembers(now + 1_000);
  assert.deepEqual(renewed, [
    { ...member('m-history-b', 'history', now + 2_000) },
    { ...member('m-frontend', 'matching', now + 3_000) },
  ], 'the upsert keeps the original session start, m-history-a expired');
  await store.removeClusterServiceMember('m-history-b');
  assert.deepEqual((await store.listActiveClusterServiceMembers(now + 1_000)).map(item => item.hostId), ['m-frontend']);
  await assert.rejects(Promise.resolve().then(() => store.upsertClusterServiceMember(member('bad', 'history', now - 10))),
    /Cluster service member is invalid/);
});

historyContract('server version info is a replaceable singleton', async ({ store }) => {
  assert.equal(await store.getServerVersionInfo(), undefined);
  assert.equal(await store.setServerVersionInfo('   '), false);
  assert.equal(await store.getServerVersionInfo(), undefined);
  assert.equal(await store.setServerVersionInfo('{"current":"1.0.0"}'), true);
  assert.equal(await store.setServerVersionInfo('{"current":"1.1.0","alerts":[]}'), true);
  assert.deepEqual(JSON.parse((await store.getServerVersionInfo())!), { current: '1.1.0', alerts: [] });
});

historyContract('Nexus endpoints are unique by id and name, updated and deleted with optimistic versions, and paged by name',
  async ({ store }) => {
    const endpoint = (name: string, overrides: Partial<NexusEndpointRecord> = {}): NexusEndpointRecord => ({
      id: randomUUID(), name, endpointData: new Uint8Array(Buffer.from(`spec:${name}`)), version: 1,
      createdAt: 1_000, updatedAt: null, ...overrides,
    });
    const names = ['endpoint-c', 'endpoint-a', 'endpoint-b', 'endpoint-d', 'endpoint-e'];
    const records = names.map(name => endpoint(name));
    for (const record of records) assert.equal(await store.createNexusEndpoint(record), true);
    assert.equal(await store.createNexusEndpoint(endpoint('endpoint-a')), false, 'duplicate name');
    assert.equal(await store.createNexusEndpoint({ ...records[0]!, name: 'endpoint-z' }), false, 'duplicate id');

    const a = records[1]!;
    assert.deepEqual(await store.getNexusEndpoint(a.id), a);
    assert.deepEqual(await store.getNexusEndpointByName('endpoint-a'), a);
    assert.equal(await store.getNexusEndpointByName('endpoint-z'), undefined);

    const pages: string[][] = [];
    for (let offset = 0; offset < 10; offset += 2) {
      const page = await store.listNexusEndpoints('', 2, offset);
      if (!page.length) break;
      pages.push(page.map(item => item.name));
    }
    assert.deepEqual(pages, [['endpoint-a', 'endpoint-b'], ['endpoint-c', 'endpoint-d'], ['endpoint-e']]);
    assert.deepEqual((await store.listNexusEndpoints('endpoint-d', 10, 0)).map(item => item.id), [records[3]!.id]);

    const renamed = { ...a, name: 'endpoint-renamed', endpointData: new Uint8Array([9, 8]), version: 2, updatedAt: 2_000 };
    assert.equal(await store.updateNexusEndpoint(renamed, 2), false, 'wrong expected version');
    assert.equal(await store.updateNexusEndpoint(renamed, 1), true);
    assert.deepEqual(await store.getNexusEndpoint(a.id), renamed);
    assert.equal(await store.getNexusEndpointByName('endpoint-a'), undefined);
    assert.equal(await store.createNexusEndpoint(endpoint('endpoint-a')), true, 'the old name is free again');

    assert.equal(await store.deleteNexusEndpoint(a.id, 1), false);
    assert.equal(await store.deleteNexusEndpoint(a.id, 2), true);
    assert.equal(await store.getNexusEndpoint(a.id), undefined);
    assert.equal(await store.deleteNexusEndpoint(a.id, 2), false);
  });

historyContract('remote clusters are upserted by name, paged in name order, counted and deleted', async ({ store }) => {
  const cluster = (clusterName: string, overrides: Partial<RemoteClusterRecord> = {}): RemoteClusterRecord => ({
    clusterName, clusterId: `${clusterName}-id`, initialFailoverVersion: 2, failoverVersionIncrement: 10,
    historyShardCount: 4, frontendAddress: `${clusterName}:7233`, adminAddress: '', frontendHttpAddress: `${clusterName}:7243`,
    connectionEnabled: true, replicationEnabled: false, createdAt: 1_000, updatedAt: 1_000, ...overrides,
  });
  for (const name of ['cluster-c', 'cluster-a', 'cluster-b']) await store.upsertRemoteCluster(cluster(name));
  assert.equal(await store.countRemoteClusters(), 3);
  assert.deepEqual((await store.listRemoteClusters(2, 0)).map(item => item.clusterName), ['cluster-a', 'cluster-b']);
  assert.deepEqual((await store.listRemoteClusters(2, 2)).map(item => item.clusterName), ['cluster-c']);
  assert.deepEqual((await store.listRemoteClusters(2, 0))[0], { ...cluster('cluster-a'), adminAddress: 'cluster-a:7233' },
    'an empty admin address falls back to the frontend address');

  await store.upsertRemoteCluster(cluster('cluster-a', {
    clusterId: 'replaced', adminAddress: 'admin:7233', connectionEnabled: false, replicationEnabled: true,
    createdAt: 9_999, updatedAt: 2_000,
  }));
  assert.equal(await store.countRemoteClusters(), 3);
  assert.deepEqual((await store.listRemoteClusters(1, 0))[0], cluster('cluster-a', {
    clusterId: 'replaced', adminAddress: 'admin:7233', connectionEnabled: false, replicationEnabled: true,
    createdAt: 1_000, updatedAt: 2_000,
  }), 'an upsert keeps the creation time');

  assert.equal(await store.deleteRemoteCluster('cluster-b'), true);
  assert.equal(await store.deleteRemoteCluster('cluster-b'), false);
  assert.deepEqual((await store.listRemoteClusters(10, 0)).map(item => item.clusterName), ['cluster-a', 'cluster-c']);
  assert.equal(await store.countRemoteClusters(), 2);
});
