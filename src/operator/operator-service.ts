import { Client, Metadata, status, type MethodDefinition, type UntypedServiceImplementation } from '@grpc/grpc-js';
import { randomUUID } from 'node:crypto';
import type { google, temporal as TemporalProto } from '@temporalio/proto';
import { temporal } from '../temporal-proto.js';
import type { ChasmEngine } from '../chasm/engine.js';
import { grpcChannelCredentials, grpcFrontendChannelCredentials } from '../transport/security.js';
import type {
  NamespaceRecord,
  NexusEndpointRecord,
  NamespaceRestoreRecord,
  RemoteClusterRecord,
  WorkflowKey,
  WorkflowRecord,
} from '../domain.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { RpcError, type RpcCallContext, type RpcOperation, unary, withRpcCancellationSignal } from '../transport/grpc.js';
import { decodeOffsetPageToken, encodeOffsetPageToken } from '../transport/page-offset-token.js';
import { boundedPageSize } from '../transport/page-size.js';
import { HistoryShardRequestRouter } from '../transport/history-shard-router.js';
import { adminServiceDefinition, operatorServiceDefinition, workflowServiceDefinition } from '../transport/proto-service.js';
import { timestamp } from '../history/events.js';
import { DEFAULT_HISTORY_SHARD_COUNT, validateHistoryShardCount } from '../history/history-shards.js';
import {
  temporalSystemNamespaceName,
  validateNonNegativeProtobufDuration,
} from '../history/workflow-service-helpers.js';
import { systemSearchAttributes } from '../search-attributes.js';
import {
  addNamespaceSearchAttributes,
  getCustomSearchAttributes,
  removeNamespaceSearchAttributes,
} from '../search-attribute-service.js';
import { grpcMessageSizeOptions } from '../transport/grpc.js';
import { isLoopbackHost } from '../transport/network-address.js';
import { deletedNamespaceNameCandidates, isDeletedNamespaceName } from '../persistence/deleted-namespace-name.js';
import { monotonicNow, waitForTimeout } from '../timers.js';

function rpcErrorCode(error: unknown): number | undefined {
  if (!error || typeof error !== 'object' || !('code' in error)) return undefined;
  const code = Number((error as { code?: unknown }).code);
  return Number.isInteger(code) ? code : undefined;
}

function throwIfRestoreCancelled(signal: AbortSignal): void {
  if (signal.aborted) throw new RpcError(status.CANCELLED, 'Namespace restore request was cancelled');
}

function callRemoteAdminMethod(
  client: Client,
  method: MethodDefinition<unknown, unknown>,
  request: unknown,
  deadline: number,
  context?: RpcCallContext,
  signal?: AbortSignal,
): Promise<unknown> {
  return new Promise((resolve, reject) => {
    let removeCancellation = (): void => {};
    let removeAbortListener = (): void => {};
    const call = client.makeUnaryRequest(
      method.path,
      method.requestSerialize,
      method.responseDeserialize,
      request,
      new Metadata(),
      { deadline },
      (error, response) => {
        removeCancellation();
        removeAbortListener();
        if (error) reject(error);
        else resolve(response);
      },
    );
    removeCancellation = context?.onCancelled?.(() => call.cancel()) ?? (() => {});
    if (signal) {
      const cancelCall = (): void => call.cancel();
      signal.addEventListener('abort', cancelCall, { once: true });
      removeAbortListener = () => signal.removeEventListener('abort', cancelCall);
      if (signal.aborted) cancelCall();
    }
  });
}

interface ProtobufMessageCodec {
  encode(value: unknown): { finish(): Uint8Array };
  decode(data: Uint8Array): unknown;
}

function encodeMessage(codec: ProtobufMessageCodec, value: unknown): Uint8Array {
  return codec.encode(value).finish();
}

function decodeMessage<T>(codec: ProtobufMessageCodec, data: Uint8Array): T {
  return codec.decode(data) as T;
}

function required(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  return value;
}

/** ID of Temporal's `temporal-system` namespace (`primitives.SystemNamespaceID`). */
const temporalSystemNamespaceId = '32049b68-7872-4094-8e63-d0dd59896a83';

/** Temporal's `EndpointNameRegex` and default `NexusEndpointNameMaxLength`. */
const nexusEndpointNamePattern = /^[a-zA-Z][a-zA-Z0-9-]*[a-zA-Z0-9]$/;
const nexusEndpointNameMaxLength = 200;
const nexusEndpointListPageSize = 1000;

/** The URL path prefix of an endpoint: `"/" + RouteDispatchNexusTaskByEndpoint.Path(id)`. */
function nexusEndpointUrlPrefix(id: string): string {
  return `/nexus/endpoints/${encodeURIComponent(id)}/services`;
}

function nexusEndpointFromRecord(record: NexusEndpointRecord): TemporalProto.api.nexus.v1.IEndpoint {
  const endpoint = decodeMessage<TemporalProto.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, record.endpointData);
  // The prefix is derived from the ID, as Temporal does, rather than trusting the stored copy.
  return { ...endpoint, urlPrefix: nexusEndpointUrlPrefix(record.id) };
}

function nexusEndpointVersionMismatch(received: number, expected: number): RpcError {
  return new RpcError(status.FAILED_PRECONDITION,
    `nexus endpoint version mismatch. received: ${received} expected ${expected}`);
}

const namespaceRestoreRunning = temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING;
const namespaceRestoreCompleted = temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_COMPLETED;
const namespaceDeleted = temporal.api.enums.v1.NamespaceState.NAMESPACE_STATE_DELETED;
const namespaceRestoreConvergenceTimeoutMs = 30_000;
const namespaceRestorePollIntervalMs = 200;
const namespaceRestoreExecutionPageSize = 1000;
const namespaceRestoreRefreshConcurrency = 16;
let namespaceRestoreScanOffset = 0;

async function refreshChasmExecutions(
  engine: ChasmEngine,
  executions: Awaited<ReturnType<ChasmEngine['listExecutions']>>,
): Promise<void> {
  let nextIndex = 0;
  let failed = false;
  let failure: unknown;
  const refreshWorker = async (): Promise<void> => {
    while (!failed) {
      const index = nextIndex++;
      const execution = executions[index];
      if (!execution) return;
      try {
        await engine.refreshExecutionTasks(execution);
      } catch (error) {
        failed = true;
        failure = error;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(namespaceRestoreRefreshConcurrency, executions.length) },
    () => refreshWorker()));
  if (failed) throw failure;
}

async function refreshWorkflowExecutions(
  refresh: (key: WorkflowKey) => Promise<void>,
  workflows: WorkflowRecord[],
): Promise<void> {
  let nextIndex = 0;
  let failed = false;
  let failure: unknown;
  const refreshWorker = async (): Promise<void> => {
    while (!failed) {
      const index = nextIndex++;
      const workflow = workflows[index];
      if (!workflow) return;
      try {
        await refresh({
          namespaceId: workflow.namespaceId,
          workflowId: workflow.workflowId,
          runId: workflow.runId,
        });
      } catch (error) {
        failed = true;
        failure = error;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(namespaceRestoreRefreshConcurrency, workflows.length) },
    () => refreshWorker()));
  if (failed) throw failure;
}

async function processNamespaceRestorePage(
  store: NativeAsyncEventStore,
  localClusterName: string,
  namespaceId: string,
  restore: NamespaceRestoreRecord,
  chasmEngine?: ChasmEngine,
  refreshWorkflowTasks?: (key: WorkflowKey) => Promise<void>,
): Promise<boolean> {
  if (restore.state !== namespaceRestoreRunning || restore.hostCluster !== localClusterName ||
    await store.hasPendingNamespaceSnapshot(namespaceId)) return false;

  const finishRestore = (nextRestore: NamespaceRestoreRecord): void => {
    nextRestore.state = namespaceRestoreCompleted;
    nextRestore.closeTime = Date.now();
    delete nextRestore.executionCursor;
    delete nextRestore.chasmArchetypeIds;
    delete nextRestore.chasmArchetypeIndex;
    delete nextRestore.chasmExecutionOffset;
    delete nextRestore.chasmExecutionCursor;
  };

  let nextRestore: NamespaceRestoreRecord;
  if (restore.chasmArchetypeIndex !== undefined) {
    if (!chasmEngine) throw new Error(`Namespace restore ${restore.runId} requires the CHASM engine to resume`);
    const archetypeIds = restore.chasmArchetypeIds ?? chasmEngine.archetypeIds();
    const archetypeIndex = restore.chasmArchetypeIndex;
    const archetypeId = archetypeIds[archetypeIndex];
    if (archetypeId === undefined) {
      nextRestore = { ...restore, processedExecutionCount: restore.processedExecutionCount };
      finishRestore(nextRestore);
    } else {
      const offset = restore.chasmExecutionOffset ?? 0;
      let pageRecords: Awaited<ReturnType<ChasmEngine['listExecutions']>>;
      let pageCursor: NamespaceRestoreRecord['chasmExecutionCursor'];
      let hasMore: boolean;
      if (offset > 0) {
        pageRecords = await chasmEngine.listExecutions({
          namespaceId,
          archetype: archetypeId,
          startTimeBefore: restore.startTime,
          orderBy: 'StartTime ASC, BusinessId ASC',
          pageSize: namespaceRestoreExecutionPageSize,
          offset,
        });
        hasMore = pageRecords.length === namespaceRestoreExecutionPageSize;
      } else {
        const page = await chasmEngine.listExecutionsPage({
          namespaceId,
          archetype: archetypeId,
          startTimeBefore: restore.startTime,
        }, namespaceRestoreExecutionPageSize, restore.chasmExecutionCursor);
        pageRecords = page.records;
        pageCursor = page.nextCursor;
        hasMore = page.hasMore;
        if (hasMore && (pageRecords.length !== namespaceRestoreExecutionPageSize || !pageCursor)) {
          throw new Error(`Namespace restore ${restore.runId} returned a full CHASM page without a cursor`);
        }
      }
      await refreshChasmExecutions(chasmEngine, pageRecords);
      nextRestore = {
        ...restore,
        processedExecutionCount: restore.processedExecutionCount + pageRecords.length,
      };
      if (!hasMore) {
        const nextArchetypeIndex = archetypeIndex + 1;
        nextRestore.chasmArchetypeIds = archetypeIds;
        nextRestore.chasmArchetypeIndex = nextArchetypeIndex;
        nextRestore.chasmExecutionOffset = 0;
        delete nextRestore.chasmExecutionCursor;
        if (nextArchetypeIndex >= archetypeIds.length &&
          !await store.hasPendingNamespaceSnapshot(namespaceId)) finishRestore(nextRestore);
      } else {
        nextRestore.chasmArchetypeIds = archetypeIds;
        nextRestore.chasmArchetypeIndex = archetypeIndex;
        if (offset > 0) {
          nextRestore.chasmExecutionOffset = offset + namespaceRestoreExecutionPageSize;
        } else {
          if (!pageCursor) throw new Error(`Namespace restore ${restore.runId} is missing its CHASM cursor`);
          delete nextRestore.chasmExecutionOffset;
          nextRestore.chasmExecutionCursor = pageCursor;
        }
      }
    }
  } else {
    const page = await store.listWorkflowsPage(namespaceId, { includeInternal: true },
      namespaceRestoreExecutionPageSize, restore.executionCursor);
    if (page.records.length > 0 && !refreshWorkflowTasks) {
      throw new Error(`Namespace restore ${restore.runId} requires workflow task refresh`);
    }
    if (refreshWorkflowTasks) await refreshWorkflowExecutions(refreshWorkflowTasks, page.records);
    const cursor = page.cursors.at(-1);
    if (page.records.length === namespaceRestoreExecutionPageSize && !cursor) {
      throw new Error(`Namespace restore ${restore.runId} returned a full execution page without a cursor`);
    }
    const workflowsComplete = page.records.length < namespaceRestoreExecutionPageSize;
    nextRestore = {
      ...restore,
      processedExecutionCount: restore.processedExecutionCount + page.records.length,
    };
    if (workflowsComplete) {
      delete nextRestore.executionCursor;
      const archetypeIds = restore.chasmArchetypeIds ?? chasmEngine?.archetypeIds() ?? [];
      if (archetypeIds.length === 0) finishRestore(nextRestore);
      else {
        if (restore.chasmArchetypeIds === undefined && chasmEngine) {
          for (const archetype of archetypeIds) {
            const count = await chasmEngine.countExecutions({
              namespaceId,
              archetype,
              startTimeBefore: restore.startTime,
            });
            if (!Number.isSafeInteger(count) || count < 0 || !Number.isSafeInteger(nextRestore.totalExecutionCount + count)) {
              throw new RangeError(`Namespace restore ${restore.runId} execution count exceeds the safe integer range`);
            }
            nextRestore.totalExecutionCount += count;
          }
        }
        nextRestore.chasmArchetypeIds = [...archetypeIds];
        nextRestore.chasmArchetypeIndex = 0;
        nextRestore.chasmExecutionOffset = 0;
      }
    } else if (cursor) {
      nextRestore.executionCursor = cursor;
    }
  }
  return store.updateNamespaceRestore(namespaceId, restore.runId, nextRestore);
}

export async function processNamespaceRestoreJobs(
  store: NativeAsyncEventStore,
  localClusterName: string,
  limit = 100,
  chasmEngine?: ChasmEngine,
  refreshWorkflowTasks?: (key: WorkflowKey) => Promise<void>,
): Promise<number> {
  if (!await store.isHistoryClusterLeader()) return 0;
  const namespaces = await store.listNamespaces();
  if (!namespaces.length) {
    namespaceRestoreScanOffset = 0;
    return 0;
  }
  const count = Math.min(namespaces.length, limit);
  const start = namespaceRestoreScanOffset % namespaces.length;
  namespaceRestoreScanOffset = (start + count) % namespaces.length;
  let processed = 0;
  for (let index = 0; index < count; index += 1) {
    const namespace = namespaces[(start + index) % namespaces.length]!;
    const restore = await store.getNamespaceRestore(namespace.id);
    if (restore && await processNamespaceRestorePage(
      store, localClusterName, namespace.id, restore, chasmEngine, refreshWorkflowTasks,
    )) {
      processed += 1;
    }
  }
  return processed;
}


type GetNexusEndpointRequest = TemporalProto.api.operatorservice.v1.IGetNexusEndpointRequest;
type CreateNexusEndpointRequest = TemporalProto.api.operatorservice.v1.ICreateNexusEndpointRequest;
type UpdateNexusEndpointRequest = TemporalProto.api.operatorservice.v1.IUpdateNexusEndpointRequest;
type DeleteNexusEndpointRequest = TemporalProto.api.operatorservice.v1.IDeleteNexusEndpointRequest;
type ListNexusEndpointsRequest = TemporalProto.api.operatorservice.v1.IListNexusEndpointsRequest;
type AddSearchAttributesRequest = TemporalProto.api.operatorservice.v1.IAddSearchAttributesRequest;
type RemoveSearchAttributesRequest = TemporalProto.api.operatorservice.v1.IRemoveSearchAttributesRequest;
type ListSearchAttributesRequest = TemporalProto.api.operatorservice.v1.IListSearchAttributesRequest;
type DeleteNamespaceRequest = TemporalProto.api.operatorservice.v1.IDeleteNamespaceRequest;
type SoftDeleteNamespaceRequest = TemporalProto.api.operatorservice.v1.ISoftDeleteNamespaceRequest;
type RestoreNamespaceRequest = TemporalProto.api.operatorservice.v1.IRestoreNamespaceRequest;
type DescribeNamespaceRestoreRequest = TemporalProto.api.operatorservice.v1.IDescribeNamespaceRestoreRequest;
type ListClustersRequest = TemporalProto.api.operatorservice.v1.IListClustersRequest;
type RemoveRemoteClusterRequest = TemporalProto.api.operatorservice.v1.IRemoveRemoteClusterRequest;
type EndpointSpec = TemporalProto.api.nexus.v1.IEndpointSpec;
type DurationMessage = google.protobuf.IDuration;

/** The namespace selector shared by the namespace lifecycle requests. */
type NamespaceLifecycleRequest = Pick<DeleteNamespaceRequest, 'namespace' | 'namespaceId'>;

/** `AddOrUpdateRemoteClusterRequest` with this server's `admin_address` extension (field 5). */
export type AddOrUpdateRemoteClusterRequest =
  TemporalProto.api.operatorservice.v1.IAddOrUpdateRemoteClusterRequest & { adminAddress?: string | null };

/** The AdminService `GetRemoteClusterNamespace` request this server adds (see `proto-service.ts`). */
export interface GetRemoteClusterNamespaceRequest {
  clusterName?: string | null;
  remoteNamespaceName?: string | null;
  remoteNamespaceId?: string | null;
}

export class TemporalOperatorService {
  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly defaultNamespaceDeleteDelayMs = 0,
    private readonly localClusterAddress = '127.0.0.1:7233',
    private readonly localClusterName = process.env.TEMPORAL_CLUSTER_NAME ?? 'typescript',
    private readonly localClusterHttpAddress = '',
    private readonly initialFailoverVersion = Number(process.env.TEMPORAL_INITIAL_FAILOVER_VERSION ?? 1),
    private readonly failoverVersionIncrement = Number(process.env.TEMPORAL_FAILOVER_VERSION_INCREMENT ?? 1),
    private readonly historyShardCount = Number(process.env.TEMPORAL_HISTORY_SHARD_COUNT ?? DEFAULT_HISTORY_SHARD_COUNT),
    private readonly historyShardRouter?: HistoryShardRequestRouter,
    private readonly chasmEngine?: ChasmEngine,
  ) {
    if (!Number.isSafeInteger(defaultNamespaceDeleteDelayMs) || defaultNamespaceDeleteDelayMs < 0) {
      throw new Error('defaultNamespaceDeleteDelayMs must be a non-negative safe integer');
    }
    if (!localClusterName.trim()) throw new Error('TEMPORAL_CLUSTER_NAME must not be empty');
    if (!Number.isSafeInteger(initialFailoverVersion) || initialFailoverVersion < 1) {
      throw new Error('TEMPORAL_INITIAL_FAILOVER_VERSION must be a positive safe integer');
    }
    if (!Number.isSafeInteger(failoverVersionIncrement) || failoverVersionIncrement < 1) {
      throw new Error('TEMPORAL_FAILOVER_VERSION_INCREMENT must be a positive safe integer');
    }
    validateHistoryShardCount(historyShardCount);
  }

  handlers(): UntypedServiceImplementation {
    const operations: Record<string, RpcOperation> = {
      getNexusEndpoint: request => this.getNexusEndpoint(request),
      createNexusEndpoint: request => this.createNexusEndpoint(request),
      updateNexusEndpoint: request => this.updateNexusEndpoint(request),
      deleteNexusEndpoint: request => this.deleteNexusEndpoint(request),
      listNexusEndpoints: request => this.listNexusEndpoints(request),
      addSearchAttributes: request => this.addSearchAttributes(request),
      removeSearchAttributes: request => this.removeSearchAttributes(request),
      listSearchAttributes: request => this.listSearchAttributes(request),
      deleteNamespace: request => this.deleteNamespace(request),
      softDeleteNamespace: request => this.softDeleteNamespace(request),
      restoreNamespace: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal => this.restoreNamespace(request, signal)),
      describeNamespaceRestore: request => this.describeNamespaceRestore(request),
      listClusters: request => this.listClusters(request),
      addOrUpdateRemoteCluster: request => this.addOrUpdateRemoteCluster(request),
      removeRemoteCluster: request => this.removeRemoteCluster(request),
    };
    const handlers: UntypedServiceImplementation = {};
    for (const name of Object.keys(operatorServiceDefinition)) {
      const operation = operations[name];
      if (!operation) throw new Error(`OperatorService RPC ${name} has no implementation`);
      handlers[name] = unary(this.historyShardRouter?.route(operatorServiceDefinition, name, operation) ?? operation);
    }
    return handlers;
  }

  private async getNexusEndpoint(request: GetNexusEndpointRequest): Promise<unknown> {
    const endpointId = required(request.id, 'id');
    const record = await this.store.getNexusEndpoint(endpointId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Nexus endpoint ${endpointId} was not found`);
    return { endpoint: nexusEndpointFromRecord(record) };
  }

  private async createNexusEndpoint(request: CreateNexusEndpointRequest): Promise<unknown> {
    const spec = request.spec;
    if (!spec) throw new RpcError(status.INVALID_ARGUMENT, 'spec is required');
    await this.validateEndpointSpec(spec);
    const name = required(spec.name, 'spec.name');
    if (await this.store.getNexusEndpointByName(name)) {
      throw new RpcError(status.ALREADY_EXISTS, `Nexus endpoint ${name} already exists`);
    }
    const id = randomUUID();
    const now = Date.now();
    const endpoint = {
      version: 1,
      id,
      spec,
      createdTime: timestamp(now),
      urlPrefix: nexusEndpointUrlPrefix(id),
    };
    const record: NexusEndpointRecord = {
      id,
      name,
      endpointData: encodeMessage(temporal.api.nexus.v1.Endpoint, endpoint),
      version: 1,
      createdAt: now,
      updatedAt: null,
    };
    if (!await this.store.createNexusEndpoint(record)) {
      throw new RpcError(status.ALREADY_EXISTS, `Nexus endpoint ${name} already exists`);
    }
    return { endpoint };
  }

  private async updateNexusEndpoint(request: UpdateNexusEndpointRequest): Promise<unknown> {
    const id = required(request.id, 'id');
    const expectedVersion = Number(request.version ?? 0);
    if (!Number.isSafeInteger(expectedVersion) || expectedVersion <= 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'version must be a positive integer');
    }
    const spec = request.spec;
    if (!spec) throw new RpcError(status.INVALID_ARGUMENT, 'spec is required');
    await this.validateEndpointSpec(spec);
    const current = await this.store.getNexusEndpoint(id);
    if (!current) throw new RpcError(status.NOT_FOUND, `Nexus endpoint ${id} was not found`);
    if (current.version !== expectedVersion) throw nexusEndpointVersionMismatch(expectedVersion, current.version);
    const name = required(spec.name, 'spec.name');
    const existingName = await this.store.getNexusEndpointByName(name);
    if (existingName && existingName.id !== id) {
      throw new RpcError(status.ALREADY_EXISTS, `Nexus endpoint ${name} already exists`);
    }
    const previous = decodeMessage<TemporalProto.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, current.endpointData);
    const now = Date.now();
    const endpoint = {
      ...previous,
      version: current.version + 1,
      spec,
      lastModifiedTime: timestamp(now),
      urlPrefix: nexusEndpointUrlPrefix(id),
    };
    const record: NexusEndpointRecord = {
      ...current,
      name,
      endpointData: encodeMessage(temporal.api.nexus.v1.Endpoint, endpoint),
      version: endpoint.version,
      updatedAt: now,
    };
    if (!await this.store.updateNexusEndpoint(record, expectedVersion)) {
      const latest = await this.store.getNexusEndpoint(id);
      if (!latest) throw new RpcError(status.NOT_FOUND, `Nexus endpoint ${id} was not found`);
      throw nexusEndpointVersionMismatch(expectedVersion, latest.version);
    }
    return { endpoint };
  }

  private async deleteNexusEndpoint(request: DeleteNexusEndpointRequest): Promise<unknown> {
    const id = required(request.id, 'id');
    const expectedVersion = Number(request.version ?? 0);
    if (!Number.isSafeInteger(expectedVersion) || expectedVersion <= 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'version must be a positive integer');
    }
    // Temporal only requires a positive version: Matching deletes the endpoint by ID without
    // comparing it. The store deletes conditionally, so delete whichever version is current.
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.store.getNexusEndpoint(id);
      if (!current) throw new RpcError(status.NOT_FOUND, `Nexus endpoint ${id} was not found`);
      if (await this.store.deleteNexusEndpoint(id, current.version)) return {};
    }
    throw new RpcError(status.ABORTED, `Nexus endpoint ${id} changed repeatedly while it was being deleted`);
  }

  private async listNexusEndpoints(request: ListNexusEndpointsRequest): Promise<unknown> {
    const pageSize = boundedPageSize(request.pageSize);
    const nextPageToken = request.nextPageToken;
    const name = String(request.name ?? '');
    const requestIdentity = JSON.stringify(['ListNexusEndpoints', name]);
    const offset = decodeOffsetPageToken(nextPageToken, requestIdentity);
    const records = await this.store.listNexusEndpoints(name, pageSize + 1, offset);
    const hasMore = records.length > pageSize;
    return {
      endpoints: records.slice(0, pageSize).map(nexusEndpointFromRecord),
      nextPageToken: hasMore ? encodeOffsetPageToken(offset + pageSize, requestIdentity) : new Uint8Array(),
    };
  }

  private async addSearchAttributes(request: AddSearchAttributesRequest): Promise<unknown> {
    await addNamespaceSearchAttributes(this.store, request.namespace, request.searchAttributes);
    return {};
  }

  private async removeSearchAttributes(request: RemoveSearchAttributesRequest): Promise<unknown> {
    await removeNamespaceSearchAttributes(this.store, request.namespace, request.searchAttributes);
    return {};
  }

  private async listSearchAttributes(request: ListSearchAttributesRequest): Promise<unknown> {
    const namespaceName = required(request.namespace, 'namespace');
    return {
      customAttributes: await getCustomSearchAttributes(this.store, namespaceName),
      systemAttributes: systemSearchAttributes,
      storageSchema: {},
    };
  }

  private async deleteNamespace(request: DeleteNamespaceRequest): Promise<unknown> {
    const namespace = await this.namespaceForLifecycleRequest(request);
    // Temporal's DeleteNamespaceWorkflow validateNamespace step.
    if (namespace.name === temporalSystemNamespaceName || namespace.id === temporalSystemNamespaceId) {
      throw new RpcError(status.FAILED_PRECONDITION, 'unable to delete system namespace');
    }
    await this.assertNamespaceIsNotNexusEndpointTarget(namespace);
    const delay = request.namespaceDeleteDelay == null
      ? this.defaultNamespaceDeleteDelayMs
      : namespaceDeleteDelayMilliseconds(request.namespaceDeleteDelay);
    if (!Number.isSafeInteger(Date.now() + delay)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'namespaceDeleteDelay is too large');
    }
    const temporaryName = await this.deletedNamespaceName(namespace);
    if (!await this.store.deleteNamespace(namespace.id, temporaryName, delay)) {
      throw new RpcError(status.NOT_FOUND, `Namespace ${namespace.name} was not found`);
    }
    return { deletedNamespace: temporaryName };
  }

  /** Temporal's GenerateDeletedNamespaceNameActivity: `<name>-deleted-<ID prefix>`, lengthening the prefix on a collision. */
  private async deletedNamespaceName(namespace: NamespaceRecord): Promise<string> {
    if (isDeletedNamespaceName(namespace.id, namespace.name)) return namespace.name;
    for (const candidate of deletedNamespaceNameCandidates(namespace.id, namespace.name)) {
      if (!await this.store.getNamespaceByName(candidate)) return candidate;
    }
    throw new RpcError(status.INTERNAL, `unable to generate new name for deleted namespace ${namespace.name}`);
  }

  /** Temporal's ValidateNexusEndpointsActivity: a Nexus endpoint target namespace cannot be deleted. */
  private async assertNamespaceIsNotNexusEndpointTarget(namespace: NamespaceRecord): Promise<void> {
    for (let offset = 0; ; offset += nexusEndpointListPageSize) {
      const records = await this.store.listNexusEndpoints('', nexusEndpointListPageSize, offset);
      for (const record of records) {
        const spec = nexusEndpointFromRecord(record).spec;
        if (spec?.target?.worker?.namespace === namespace.name) {
          throw new RpcError(status.FAILED_PRECONDITION,
            `cannot delete a namespace that is a target of a Nexus endpoint ${spec.name ?? record.name}`);
        }
      }
      if (records.length < nexusEndpointListPageSize) return;
    }
  }

  private async softDeleteNamespace(request: SoftDeleteNamespaceRequest): Promise<unknown> {
    const namespace = await this.namespaceForLifecycleRequest(request);
    if (!await this.store.softDeleteNamespace(namespace.id)) {
      throw new RpcError(status.NOT_FOUND, `Namespace ${namespace.name} was not found`);
    }
    return {};
  }

  private async restoreNamespace(request: RestoreNamespaceRequest, signal: AbortSignal): Promise<unknown> {
    const namespace = await this.namespaceForLifecycleRequest(request);
    throwIfRestoreCancelled(signal);
    const previousRestore = await this.store.getNamespaceRestore(namespace.id);
    throwIfRestoreCancelled(signal);
    if (namespace.state === 1) {
      if (namespace.isGlobalNamespace && namespace.replicationConfig.activeClusterName !== this.localClusterName) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Namespace ${namespace.name} is active on cluster ${namespace.replicationConfig.activeClusterName}`);
      }
      if (previousRestore?.state === namespaceRestoreRunning && previousRestore.hostCluster === this.localClusterName) {
        await this.awaitNamespaceRestoreConvergence(namespace.id, previousRestore.runId, signal);
        return {};
      }
    }
    if (namespace.state !== 1 && namespace.state !== 4) {
      throw new RpcError(status.FAILED_PRECONDITION, `Namespace ${namespace.name} is not soft-deleted`);
    }
    await this.validateRestorePeers(namespace, signal);
    throwIfRestoreCancelled(signal);
    const now = Date.now();
    const chasmArchetypeIds = this.chasmEngine?.archetypeIds() ?? [];
    let executionCount = await this.store.countWorkflows(namespace.id, { includeInternal: true });
    throwIfRestoreCancelled(signal);
    if (!Number.isSafeInteger(executionCount) || executionCount < 0) {
      throw new RangeError(`Namespace ${namespace.name} execution count exceeds the safe integer range`);
    }
    for (const archetype of chasmArchetypeIds) {
      const count = await this.chasmEngine!.countExecutions({
        namespaceId: namespace.id,
        archetype,
        startTimeBefore: now,
      });
      throwIfRestoreCancelled(signal);
      if (!Number.isSafeInteger(count) || count < 0 || !Number.isSafeInteger(executionCount + count)) {
        throw new RangeError(`Namespace ${namespace.name} execution count exceeds the safe integer range`);
      }
      executionCount += count;
    }
    const restore: NamespaceRestoreRecord = {
      state: namespaceRestoreRunning,
      hostCluster: this.localClusterName,
      startTime: now,
      closeTime: null,
      runId: randomUUID(),
      totalExecutionCount: executionCount,
      processedExecutionCount: 0,
      chasmArchetypeIds,
    };
    const expectedRestore = namespace.state === 1
      ? previousRestore ? { runId: previousRestore.runId, state: previousRestore.state } : null
      : undefined;
    throwIfRestoreCancelled(signal);
    if (!await this.store.restoreNamespace(namespace.id, restore, expectedRestore)) {
      throw new RpcError(status.ABORTED, `Namespace ${namespace.name} changed while it was being restored`);
    }
    await this.awaitNamespaceRestoreConvergence(namespace.id, restore.runId, signal);
    return {};
  }

  private async validateRestorePeers(namespace: NamespaceRecord, signal: AbortSignal): Promise<void> {
    throwIfRestoreCancelled(signal);
    if (!namespace.isGlobalNamespace) return;
    if (namespace.replicationConfig.activeClusterName !== this.localClusterName) {
      throw new RpcError(status.FAILED_PRECONDITION,
        `Namespace ${namespace.name} is active on cluster ${namespace.replicationConfig.activeClusterName}`);
    }
    const peers = [...new Set(namespace.replicationConfig.clusters
      .map(cluster => cluster.clusterName)
      .filter(clusterName => clusterName !== this.localClusterName))];
    if (peers.length === 0) return;

    const describeMethod = workflowServiceDefinition.describeNamespace as MethodDefinition<unknown, unknown> | undefined;
    if (!describeMethod) throw new RpcError(status.INTERNAL, 'DescribeNamespace RPC is not registered');
    const remoteCount = await this.store.countRemoteClusters();
    throwIfRestoreCancelled(signal);
    const remoteClusters: RemoteClusterRecord[] = [];
    for (let offset = 0; offset < remoteCount; offset += 1000) {
      remoteClusters.push(...await this.store.listRemoteClusters(1000, offset));
      throwIfRestoreCancelled(signal);
    }
    const remoteByName = new Map(remoteClusters.map(cluster => [cluster.clusterName, cluster]));

    for (const clusterName of peers) {
      throwIfRestoreCancelled(signal);
      const remote = remoteByName.get(clusterName);
      if (!remote || !remote.connectionEnabled || !remote.replicationEnabled) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Namespace ${namespace.name} cannot be restored while cluster ${clusterName} is unavailable for replication`);
      }
      const client = new Client(remote.frontendAddress, grpcFrontendChannelCredentials());
      try {
        const response = await callRemoteAdminMethod(client, describeMethod, { namespace: namespace.name },
          Date.now() + 5_000, undefined, signal);
        throwIfRestoreCancelled(signal);
        const namespaceInfo = (response as Record<string, unknown>).namespaceInfo;
        if (!namespaceInfo || typeof namespaceInfo !== 'object' || Array.isArray(namespaceInfo)) {
          throw new RpcError(status.FAILED_PRECONDITION,
            `Cluster ${clusterName} returned invalid namespace information for ${namespace.name}`);
        }
        const info = namespaceInfo as Record<string, unknown>;
        if (info.id !== namespace.id) {
          throw new RpcError(status.FAILED_PRECONDITION,
            `Namespace ${namespace.name} has a different identity on cluster ${clusterName}`);
        }
        if (Number(info.state) === namespaceDeleted || info.state === 'NAMESPACE_STATE_DELETED') {
          throw new RpcError(status.FAILED_PRECONDITION,
            `Namespace ${namespace.name} is deleted on cluster ${clusterName}`);
        }
      } catch (error) {
        if (signal.aborted) throw new RpcError(status.CANCELLED, 'Namespace restore request was cancelled');
        if (error instanceof RpcError) throw error;
        const code = error && typeof error === 'object' && 'code' in error
          ? Number((error as { code?: unknown }).code)
          : undefined;
        if (code === status.NOT_FOUND) {
          throw new RpcError(status.FAILED_PRECONDITION,
            `Namespace ${namespace.name} does not exist on cluster ${clusterName}`);
        }
        throw new RpcError(status.UNAVAILABLE,
          `Unable to read namespace ${namespace.name} on cluster ${clusterName}`);
      } finally {
        client.close();
      }
    }
  }

  private async awaitNamespaceRestoreConvergence(namespaceId: string, runId: string, signal: AbortSignal): Promise<void> {
    const deadline = monotonicNow() + namespaceRestoreConvergenceTimeoutMs;
    for (;;) {
      throwIfRestoreCancelled(signal);
      const restore = await this.store.getNamespaceRestore(namespaceId);
      throwIfRestoreCancelled(signal);
      if (!restore || restore.runId !== runId) {
        throw new RpcError(status.ABORTED, 'Namespace restore changed while waiting for replica convergence');
      }
      if (restore.state === namespaceRestoreCompleted) return;
      if (restore.state !== namespaceRestoreRunning) {
        throw new RpcError(status.FAILED_PRECONDITION, 'Namespace restore is no longer running');
      }
      const hasPendingSnapshot = await this.store.hasPendingNamespaceSnapshot(namespaceId);
      throwIfRestoreCancelled(signal);
      if (!hasPendingSnapshot) return;
      if (monotonicNow() >= deadline) {
        throw new RpcError(status.UNAVAILABLE,
          `Namespace restore for ${namespaceId} has not converged on every configured replica; retry`);
      }
      await waitForTimeout(namespaceRestorePollIntervalMs, signal);
    }
  }

  private async describeNamespaceRestore(request: DescribeNamespaceRestoreRequest): Promise<unknown> {
    const namespace = await this.namespaceForLifecycleRequest(request);
    const restore = await this.store.getNamespaceRestore(namespace.id);
    if (!restore) throw new RpcError(status.NOT_FOUND, `Namespace ${namespace.name} has no restore job`);
    return {
      state: restore.state,
      hostCluster: restore.hostCluster,
      startTime: timestamp(restore.startTime),
      ...(restore.closeTime === null ? {} : { closeTime: timestamp(restore.closeTime) }),
      runId: restore.runId,
      totalExecutionCount: restore.totalExecutionCount,
      processedExecutionCount: restore.processedExecutionCount,
    };
  }

  private async listClusters(request: ListClustersRequest): Promise<unknown> {
    const pageSize = boundedPageSize(request.pageSize);
    const nextPageToken = request.nextPageToken;
    const requestIdentity = JSON.stringify(['OperatorListClusters']);
    const offset = decodeOffsetPageToken(nextPageToken, requestIdentity);
    const localCluster = {
      clusterName: this.localClusterName,
      clusterId: process.env.TEMPORAL_CLUSTER_ID ?? `temporal-${this.localClusterName}`,
      address: this.localClusterAddress,
      httpAddress: this.localClusterHttpAddress,
      initialFailoverVersion: this.initialFailoverVersion,
      historyShardCount: this.historyShardCount,
      isConnectionEnabled: true,
      isReplicationEnabled: true,
    };
    const remoteCount = await this.store.countRemoteClusters();
    const total = remoteCount + 1;
    const page: Array<Record<string, unknown>> = [];
    if (offset === 0) page.push(localCluster);
    const remoteOffset = Math.max(0, offset - 1);
    const remainingPageSize = pageSize - page.length;
    if (remainingPageSize > 0 && remoteOffset < remoteCount) {
      page.push(...(await this.store.listRemoteClusters(remainingPageSize, remoteOffset)).map(cluster => ({
        clusterName: cluster.clusterName,
        clusterId: cluster.clusterId,
        address: cluster.frontendAddress,
        httpAddress: cluster.frontendHttpAddress,
        initialFailoverVersion: cluster.initialFailoverVersion,
        historyShardCount: cluster.historyShardCount,
        isConnectionEnabled: cluster.connectionEnabled,
        isReplicationEnabled: cluster.replicationEnabled,
      })));
    }
    const nextOffset = offset + page.length;
    return {
      clusters: page,
      nextPageToken: nextOffset < total ? encodeOffsetPageToken(nextOffset, requestIdentity) : new Uint8Array(),
    };
  }

  async addOrUpdateRemoteCluster(request: AddOrUpdateRemoteClusterRequest): Promise<unknown> {
    const frontendAddress = required(request.frontendAddress, 'frontendAddress').trim();
    const requestedAdminAddress = typeof request.adminAddress === 'string' ? request.adminAddress.trim() : '';
    const adminAddress = requestedAdminAddress || frontendAddress;
    if (/\s/.test(adminAddress)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'adminAddress must not contain whitespace');
    }
    const frontendHttpAddress = String(request.frontendHttpAddress ?? '').trim();
    if (/\s/.test(frontendHttpAddress)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'frontendHttpAddress must not contain whitespace');
    }
    const replicationEnabled = Boolean(request.enableReplication);
    if (replicationEnabled && !frontendHttpAddress) {
      throw new RpcError(status.INVALID_ARGUMENT, 'frontendHttpAddress is required when replication is enabled');
    }
    if (frontendHttpAddress) {
      let httpAddress: URL;
      try {
        httpAddress = new URL(frontendHttpAddress);
      } catch {
        throw new RpcError(status.INVALID_ARGUMENT, 'frontendHttpAddress must be an absolute HTTP or HTTPS URL');
      }
      if ((httpAddress.protocol !== 'http:' && httpAddress.protocol !== 'https:') ||
        httpAddress.username || httpAddress.password) {
        throw new RpcError(status.INVALID_ARGUMENT, 'frontendHttpAddress must use HTTP or HTTPS without embedded credentials');
      }
      const loopback = isLoopbackHost(httpAddress.hostname);
      if (httpAddress.protocol === 'http:' && !loopback) {
        throw new RpcError(status.INVALID_ARGUMENT, 'frontendHttpAddress must use HTTPS outside loopback');
      }
    }
    const remoteInfo = await this.discoverRemoteCluster(frontendAddress);
    const clusterName = remoteInfo.clusterName;
    await this.validateRemoteClusterMetadata(remoteInfo);
    const now = Date.now();
    const record: RemoteClusterRecord = {
      clusterName,
      clusterId: remoteInfo.clusterId,
      initialFailoverVersion: remoteInfo.initialFailoverVersion,
      failoverVersionIncrement: remoteInfo.failoverVersionIncrement,
      historyShardCount: remoteInfo.historyShardCount,
      frontendAddress,
      adminAddress,
      frontendHttpAddress,
      connectionEnabled: Boolean(request.enableRemoteClusterConnection),
      replicationEnabled,
      createdAt: now,
      updatedAt: now,
    };
    await this.store.upsertRemoteCluster(record);
    return {};
  }

  /**
   * Temporal's `validateRemoteClusterMetadata`. The global-namespace check is not repeated here
   * because GetClusterInfo, which discovers the remote cluster, does not report that flag.
   */
  private async validateRemoteClusterMetadata(remote: {
    clusterName: string;
    initialFailoverVersion: number;
    failoverVersionIncrement: number;
    historyShardCount: number;
  }): Promise<void> {
    const invalid = (reason: string): RpcError => new RpcError(status.INVALID_ARGUMENT,
      `Unable connect to remote cluster with invalid config: ${reason}.`);
    if (remote.clusterName === this.localClusterName) {
      throw invalid('Cannot update current cluster metadata from rpc calls (frontendAddress resolves to the local cluster)');
    }
    if (remote.failoverVersionIncrement !== this.failoverVersionIncrement) {
      throw invalid('Cannot add remote cluster due to failover version increment mismatch');
    }
    const larger = Math.max(remote.historyShardCount, this.historyShardCount);
    const smaller = Math.min(remote.historyShardCount, this.historyShardCount);
    if (larger % smaller !== 0) {
      throw invalid('Remote cluster shard number and local cluster shard number are not multiples.');
    }
    const conflict = (initialFailoverVersion: number): RpcError =>
      invalid(`Cannot add remote cluster due to initial failover version conflict (${initialFailoverVersion})`);
    if (remote.initialFailoverVersion === this.initialFailoverVersion) throw conflict(remote.initialFailoverVersion);
    const remoteCount = await this.store.countRemoteClusters();
    for (let offset = 0; offset < remoteCount; offset += 1000) {
      for (const cluster of await this.store.listRemoteClusters(1000, offset)) {
        if (cluster.clusterName !== remote.clusterName && cluster.initialFailoverVersion === remote.initialFailoverVersion) {
          throw conflict(remote.initialFailoverVersion);
        }
      }
    }
  }

  async removeRemoteCluster(request: RemoveRemoteClusterRequest): Promise<unknown> {
    const clusterName = required(request.clusterName, 'clusterName').trim();
    if (clusterName === this.localClusterName) {
      throw new RpcError(status.FAILED_PRECONDITION, 'The local cluster cannot be removed');
    }
    if ((await this.store.listNamespaces()).some(namespace => namespace.isGlobalNamespace &&
      namespace.replicationConfig.clusters.some(cluster => cluster.clusterName === clusterName))) {
      throw new RpcError(status.FAILED_PRECONDITION, `Remove cluster ${clusterName} from global namespaces before deleting its connection`);
    }
    if (!await this.store.deleteRemoteCluster(clusterName)) {
      throw new RpcError(status.NOT_FOUND, `Remote cluster ${clusterName} was not found`);
    }
    return {};
  }

  private async discoverRemoteCluster(frontendAddress: string): Promise<{
    clusterName: string;
    clusterId: string;
    initialFailoverVersion: number;
    failoverVersionIncrement: number;
    historyShardCount: number;
  }> {
    const method = workflowServiceDefinition.getClusterInfo as MethodDefinition<unknown, unknown> | undefined;
    if (!method) throw new RpcError(status.INTERNAL, 'Cluster metadata RPC is not registered');
    let client: Client | undefined;
    try {
      client = new Client(frontendAddress, grpcFrontendChannelCredentials());
      const response = await new Promise<unknown>((resolve, reject) => {
        client!.makeUnaryRequest(
          method.path,
          method.requestSerialize,
          method.responseDeserialize,
          {},
          new Metadata(),
          { deadline: Date.now() + 5_000 },
          (error, value) => error ? reject(error) : resolve(value),
        );
      });
      const info = response as Record<string, unknown>;
      const clusterName = typeof info.clusterName === 'string' ? info.clusterName.trim() : '';
      const clusterId = typeof info.clusterId === 'string' ? info.clusterId.trim() : '';
      const initialFailoverVersion = Number(info.initialFailoverVersion);
      const failoverVersionIncrement = Number(info.failoverVersionIncrement);
      const historyShardCount = Number(info.historyShardCount);
      if (!clusterName || !clusterId || !Number.isSafeInteger(initialFailoverVersion) || initialFailoverVersion < 1 ||
        !Number.isSafeInteger(failoverVersionIncrement) || failoverVersionIncrement < 1) {
        throw new RpcError(status.FAILED_PRECONDITION, 'Remote cluster returned invalid cluster metadata');
      }
      try {
        validateHistoryShardCount(historyShardCount);
      } catch {
        throw new RpcError(status.FAILED_PRECONDITION, 'Remote cluster returned invalid cluster metadata');
      }
      return { clusterName, clusterId, initialFailoverVersion, failoverVersionIncrement, historyShardCount };
    } catch (error) {
      if (error instanceof RpcError) throw error;
      throw new RpcError(status.UNAVAILABLE, `Could not read cluster metadata from ${frontendAddress}`);
    } finally {
      client?.close();
    }
  }

  private async namespaceForLifecycleRequest(request: NamespaceLifecycleRequest): Promise<NamespaceRecord> {
    const name = typeof request.namespace === 'string' ? request.namespace.trim() : '';
    const id = typeof request.namespaceId === 'string' ? request.namespaceId.trim() : '';
    if (Boolean(name) === Boolean(id)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Exactly one of namespace or namespaceId must be provided');
    }
    const namespace = name ? await this.store.getNamespaceByName(name) : await this.store.getNamespaceById(id);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${name || id} was not found`);
    return namespace;
  }

  async getRemoteClusterNamespace(request: GetRemoteClusterNamespaceRequest, context?: RpcCallContext): Promise<unknown> {
    const clusterName = required(request.clusterName, 'clusterName').trim();
    if (clusterName === this.localClusterName) {
      throw new RpcError(status.INVALID_ARGUMENT, `Cluster ${clusterName} is the current cluster; call it directly`);
    }
    const remoteNamespaceName = typeof request.remoteNamespaceName === 'string'
      ? request.remoteNamespaceName.trim()
      : '';
    const remoteNamespaceId = typeof request.remoteNamespaceId === 'string'
      ? request.remoteNamespaceId.trim()
      : '';
    if (Boolean(remoteNamespaceName) === Boolean(remoteNamespaceId)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Exactly one of remoteNamespaceName or remoteNamespaceId is required');
    }

    const remote = await this.store.getRemoteClusterByName(clusterName);
    if (!remote) {
      throw new RpcError(status.FAILED_PRECONDITION, `Unknown remote cluster ${clusterName}`);
    }
    if (!remote.connectionEnabled) {
      throw new RpcError(status.FAILED_PRECONDITION, `Connection to remote cluster ${clusterName} is disabled`);
    }
    if (!remote.adminAddress.trim()) {
      throw new RpcError(status.FAILED_PRECONDITION, `Remote cluster ${clusterName} has no AdminService address`);
    }

    const describeMethod = adminServiceDefinition.describeCluster as MethodDefinition<unknown, unknown> | undefined;
    const getNamespaceMethod = adminServiceDefinition.getNamespace as MethodDefinition<unknown, unknown> | undefined;
    if (!describeMethod || !getNamespaceMethod) {
      throw new RpcError(status.INTERNAL, 'Remote AdminService methods are not registered');
    }
    const callerDeadline = context?.deadline instanceof Date
      ? context.deadline.getTime()
      : typeof context?.deadline === 'number' ? context.deadline : Number.POSITIVE_INFINITY;
    const deadline = Math.min(Date.now() + 5_000, callerDeadline);
    const client = new Client(remote.adminAddress.trim(), grpcChannelCredentials(), grpcMessageSizeOptions);
    try {
      let describeResponse: unknown;
      try {
        describeResponse = await callRemoteAdminMethod(client, describeMethod, {}, deadline, context);
      } catch (error) {
        if (error instanceof RpcError) throw error;
        if (rpcErrorCode(error) === status.NOT_FOUND) {
          throw new RpcError(status.UNAVAILABLE, `Describe remote cluster ${clusterName}: ${String(error)}`);
        }
        if (rpcErrorCode(error) === undefined) {
          throw new RpcError(status.UNAVAILABLE, `Unable to describe remote cluster ${clusterName}: ${String(error)}`);
        }
        throw error;
      }
      const actualClusterName = describeResponse && typeof describeResponse === 'object'
        ? String((describeResponse as Record<string, unknown>).clusterName ?? '')
        : '';
      if (actualClusterName !== clusterName) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Remote cluster identity mismatch: expected ${clusterName}, got ${actualClusterName}`);
      }

      const getNamespaceRequest = remoteNamespaceName
        ? { namespace: remoteNamespaceName }
        : { id: remoteNamespaceId };
      try {
        const namespace = await callRemoteAdminMethod(client, getNamespaceMethod, getNamespaceRequest, deadline, context);
        if (!namespace || typeof namespace !== 'object' || Array.isArray(namespace)) {
          throw new RpcError(status.UNAVAILABLE, `Remote cluster ${clusterName} returned invalid namespace data`);
        }
        return { clusterName, namespace };
      } catch (error) {
        if (error instanceof RpcError) throw error;
        if (rpcErrorCode(error) === undefined) {
          throw new RpcError(status.UNAVAILABLE, `Unable to read namespace from remote cluster ${clusterName}: ${String(error)}`);
        }
        throw error;
      }
    } finally {
      client.close();
    }
  }

  private async validateEndpointSpec(spec: EndpointSpec): Promise<void> {
    const name = required(spec.name, 'spec.name');
    if (name.length > nexusEndpointNameMaxLength) {
      throw new RpcError(status.INVALID_ARGUMENT, `endpoint name exceeds length limit of ${nexusEndpointNameMaxLength}`);
    }
    if (!nexusEndpointNamePattern.test(name)) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `endpoint name must match the regex: "${nexusEndpointNamePattern.source}"`);
    }
    const target = spec.target;
    const worker = target?.worker;
    const external = target?.external;
    if (Number(Boolean(worker)) + Number(Boolean(external)) !== 1) {
      throw new RpcError(status.INVALID_ARGUMENT, 'spec.target must select exactly one worker or external target');
    }
    if (worker) {
      const namespaceName = required(worker.namespace, 'spec.target.worker.namespace');
      required(worker.taskQueue, 'spec.target.worker.taskQueue');
      if (!await this.store.getNamespaceByName(namespaceName)) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `could not verify namespace referenced by target exists: Namespace ${namespaceName} was not found`);
      }
    }
    if (external) {
      const endpointUrl = required(external.url, 'spec.target.external.url');
      let parsed: URL;
      try {
        parsed = new URL(endpointUrl);
      } catch {
        throw new RpcError(status.INVALID_ARGUMENT, 'spec.target.external.url must be an absolute URL');
      }
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
        throw new RpcError(status.INVALID_ARGUMENT, 'spec.target.external.url must use HTTP or HTTPS');
      }
    }
  }
}

function namespaceDeleteDelayMilliseconds(value: DurationMessage): number {
  const duration = validateNonNegativeProtobufDuration(value, 'namespaceDeleteDelay');
  if (!duration) throw new RpcError(status.INVALID_ARGUMENT, 'namespaceDeleteDelay must be a non-negative protobuf duration');
  return duration.seconds * 1000 + Math.ceil(duration.nanos / 1_000_000);
}
