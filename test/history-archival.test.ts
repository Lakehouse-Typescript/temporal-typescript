import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import type { NamespaceRecord, WorkflowKey, WorkflowRecord } from '../src/domain.js';
import {
  ArchivalService,
  type ArchivalServiceDependencies,
  type ArchivalStore,
} from '../src/history/archival-service.js';
import { ArchiveObjectStoreProviderRegistry, type ArchiveObjectStore } from '../src/history/archive-storage.js';
import type { RpcError } from '../src/transport/grpc.js';
import { parseVisibilityQueryExpression } from '../src/visibility-query.js';

const { ArchivalState } = temporal.api.enums.v1;
const unsetDirectoryVariable = 'TEMPORAL_TEST_UNSET_ARCHIVAL_DIRECTORY';

function memoryObjectStore(): ArchiveObjectStore {
  const objects = new Map<string, string>();
  return {
    async get(key) {
      return objects.get(key);
    },
    async put(key, value) {
      objects.set(key, value);
    },
    async list(prefix) {
      return [...objects.keys()].filter(key => key.startsWith(prefix)).sort();
    },
  };
}

function namespaceWith(overrides: Partial<NamespaceRecord> = {}): NamespaceRecord {
  return {
    id: 'namespace-id',
    name: 'default',
    historyArchivalState: ArchivalState.ARCHIVAL_STATE_DISABLED,
    historyArchivalUri: '',
    visibilityArchivalState: ArchivalState.ARCHIVAL_STATE_DISABLED,
    visibilityArchivalUri: '',
    customSearchAttributeAliases: {},
    ...overrides,
  } as NamespaceRecord;
}

function closedWorkflow(workflowId: string, startTime: number): WorkflowRecord {
  return {
    namespaceId: 'namespace-id',
    workflowId,
    runId: `${workflowId}-run`,
    workflowType: 'Report',
    taskQueue: 'reports',
    status: 'completed',
    startTime,
    closeTime: startTime + 1_000,
  } as WorkflowRecord;
}

function archivalService(
  namespace: NamespaceRecord,
  overrides: Partial<ArchivalServiceDependencies> = {},
): { service: ArchivalService; providers: ArchiveObjectStoreProviderRegistry } {
  const providers = new ArchiveObjectStoreProviderRegistry();
  const service = new ArchivalService({
    store: {} as ArchivalStore,
    archiveObjectStoreProviders: providers,
    async getNamespaceAsync() {
      return namespace;
    },
    async requireNamespaceByIdAsync() {
      return namespace;
    },
    searchAttributeValueSizeLimitForNamespace: () => 2048,
    autoResetPointsLimitForNamespace: () => 20,
    async parseVisibilityQueryAsync() {
      return {};
    },
    // A simplified page-token codec: the archival listing only needs the query time and cursor back.
    visibilityListPageState(token) {
      if (!token?.length) return { mode: 'cursor', offset: 0, queryTime: Date.now() };
      const parsed = JSON.parse(Buffer.from(token).toString()) as { queryTime: number; cursor: { sortValues: [] } };
      return { mode: 'cursor', offset: 0, queryTime: parsed.queryTime, cursor: parsed.cursor };
    },
    workflowExecutionInfo(record) {
      return { execution: { workflowId: record.workflowId, runId: record.runId } };
    },
    ...overrides,
  });
  return { service, providers };
}

test('archival URIs are validated against the injected storage provider registry', () => {
  const { service, providers } = archivalService(namespaceWith());

  assert.throws(
    () => service.namespaceArchivalConfig(ArchivalState.ARCHIVAL_STATE_ENABLED, 'mem://archive', unsetDirectoryVariable, 'History'),
    (error: RpcError) => error.code === status.INVALID_ARGUMENT &&
      error.message === 'Archival URI scheme mem has no registered storage provider',
  );
  providers.register('mem', () => memoryObjectStore());
  assert.deepEqual(
    service.namespaceArchivalConfig(ArchivalState.ARCHIVAL_STATE_ENABLED, ' mem://archive ', unsetDirectoryVariable, 'History'),
    { state: ArchivalState.ARCHIVAL_STATE_ENABLED, uri: 'mem://archive' },
  );
  assert.deepEqual(
    service.namespaceArchivalConfig(undefined, '', unsetDirectoryVariable, 'History'),
    { state: ArchivalState.ARCHIVAL_STATE_DISABLED, uri: '' },
  );
  assert.deepEqual(
    service.updatedNamespaceArchivalConfig(
      ArchivalState.ARCHIVAL_STATE_ENABLED, 'mem://archive', undefined, undefined, unsetDirectoryVariable, 'History',
    ),
    { state: ArchivalState.ARCHIVAL_STATE_ENABLED, uri: 'mem://archive' },
  );
});

test('archived executions are listed page by page from the namespace visibility archiver', async () => {
  const namespace = namespaceWith({
    visibilityArchivalState: ArchivalState.ARCHIVAL_STATE_ENABLED,
    visibilityArchivalUri: 'mem://visibility',
  });
  const { service, providers } = archivalService(namespace);
  const objects = memoryObjectStore();
  providers.register('mem', () => objects);
  const archiver = service.visibilityArchiverForNamespace(namespace);
  for (const workflow of [closedWorkflow('older', 1_000), closedWorkflow('newer', 2_000)]) {
    const key: WorkflowKey = { namespaceId: workflow.namespaceId, workflowId: workflow.workflowId, runId: workflow.runId };
    await archiver.archive(key, workflow, { execution: { workflowId: workflow.workflowId } }, {}, 0);
  }

  const first = await service.listArchivedWorkflowExecutions({ namespace: 'default', pageSize: 1 }) as Record<string, any>;
  // Newest first, matching live visibility's default ordering.
  assert.deepEqual(first.executions.map((info: any) => info.execution.workflowId), ['newer']);
  assert.ok(first.nextPageToken.length > 0);
  const second = await service.listArchivedWorkflowExecutions({
    namespace: 'default', pageSize: 1, nextPageToken: first.nextPageToken,
  }) as Record<string, any>;
  assert.deepEqual(second.executions.map((info: any) => info.execution.workflowId), ['older']);
  assert.equal(second.nextPageToken.length, 0);
});

test('without visibility archival, archived executions come from the store and are projected by the service', async () => {
  const workflow = closedWorkflow('stored', 1_000);
  const { service } = archivalService(namespaceWith(), {
    store: {
      async listArchivedWorkflowsPage(namespaceId: string, _filter: unknown, pageSize: number) {
        assert.equal(namespaceId, 'namespace-id');
        assert.equal(pageSize, 11);
        return { records: [{ workflow, history: [] }], cursors: [] };
      },
    } as unknown as ArchivalStore,
  });

  const page = await service.listArchivedWorkflowExecutions({ namespace: 'default', pageSize: 10 }) as Record<string, any>;

  assert.deepEqual(page.executions, [{ execution: { workflowId: 'stored', runId: 'stored-run' } }]);
  assert.equal(page.nextPageToken.length, 0);
});

test('archived visibility applies scalar and list negation to missing attributes', async () => {
  const namespace = namespaceWith({
    visibilityArchivalState: ArchivalState.ARCHIVAL_STATE_ENABLED,
    visibilityArchivalUri: 'mem://visibility',
  });
  const types = temporal.api.enums.v1.IndexedValueType;
  const attributes = { Priority: types.INDEXED_VALUE_TYPE_INT, Tags: types.INDEXED_VALUE_TYPE_KEYWORD_LIST };
  const { service, providers } = archivalService(namespace, {
    async parseVisibilityQueryAsync(query) {
      const visibilityQuery = parseVisibilityQueryExpression(query, attributes, {});
      return visibilityQuery ? { visibilityQuery } : {};
    },
  });
  const objects = memoryObjectStore();
  providers.register('mem', () => objects);
  const archiver = service.visibilityArchiverForNamespace(namespace);
  for (const [id, priority, tags] of [['a', 1, ['red']], ['b', 5, ['blue']], ['missing', undefined, undefined]] as const) {
    const workflow = closedWorkflow(id, 1_000);
    const key = { namespaceId: workflow.namespaceId, workflowId: workflow.workflowId, runId: workflow.runId };
    await archiver.archive(key, workflow, { execution: { workflowId: id, runId: workflow.runId } }, priority === undefined ? {} : {
      Priority: { attributeType: attributes.Priority, values: [priority] },
      Tags: { attributeType: attributes.Tags, values: [...tags!] },
    });
  }
  const matching = async (query: string): Promise<string[]> => {
    const page = await service.listArchivedWorkflowExecutions({ namespace: 'default', query }) as Record<string, any>;
    return page.executions.map((info: any) => String(info.execution.workflowId)).sort();
  };
  assert.deepEqual(await matching('Priority != 1'), ['b']);
  assert.deepEqual(await matching('NOT (Priority > 3)'), ['a']);
  assert.deepEqual(await matching("Tags != 'red'"), ['b', 'missing']);
});

test('archived History is read in bounded pages and a truncated History is rejected', async () => {
  const key: WorkflowKey = { namespaceId: 'namespace-id', workflowId: 'wf', runId: 'run' };
  const requests: Array<[number, number]> = [];
  const store = (available: number) => ({
    async listHistoryPage(_key: WorkflowKey, afterEventId: number, pageSize: number) {
      requests.push([afterEventId, pageSize]);
      const end = Math.min(available, afterEventId + pageSize);
      return Array.from({ length: Math.max(0, end - afterEventId) }, (_, index) => new Uint8Array([afterEventId + index]));
    },
  }) as unknown as ArchivalStore;

  const { service } = archivalService(namespaceWith(), { store: store(300) });
  assert.equal((await service.readArchivedWorkflowHistory(key, 300)).length, 300);
  assert.deepEqual(requests, [[0, 256], [256, 44]]);

  const truncated = archivalService(namespaceWith(), { store: store(10) }).service;
  await assert.rejects(truncated.readArchivedWorkflowHistory(key, 20), /History ended before event 11/);
});
