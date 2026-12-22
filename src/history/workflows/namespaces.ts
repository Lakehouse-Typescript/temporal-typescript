/**
 * Namespaces and cluster information: register, describe, list, update and deprecate namespaces, replication
 * configuration and failover versions, namespace capabilities, GetClusterInfo/GetSystemInfo/GetSearchAttributes,
 * search-attribute validation and alias mapping, and namespace lookups shared by the other components.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: none beyond the store's namespace writes.
 */
import type { AdminNamespaceField } from '../../transport/internal-request-fields.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { forEachConcurrent } from '../../async-concurrency.js';
import { parseDateTimeString } from '../../datetime.js';
import { temporal } from '../../temporal-proto.js';
import { supportedTemporalClients, temporalServerVersion } from '../../temporal-client-compatibility.js';
import type { LeasedTask, NamespaceReplicationConfigRecord, NamespaceRecord, RemoteClusterRecord } from '../../domain.js';
import { decodeOffsetPageToken, encodeOffsetPageToken } from '../../transport/page-offset-token.js';
import { boundedPageSize } from '../../transport/page-size.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { replicationSecretConfiguredFor } from '../../transport/replication-auth.js';
import {
  encodeMessage,
  required,
  temporalSystemNamespaceName,
  validateNonNegativeProtobufDuration,
} from '../workflow-service-helpers.js';
import { systemSearchAttributes, userWritableSystemSearchAttributes } from '../../search-attributes.js';
import {
  remapSearchAttributePayloads,
  searchAttributeTypesWithAliases,
  updateSearchAttributeAliasMap,
} from '../../search-attribute-aliases.js';
import { type TemporalNamespaceCapabilities, namespaceDescription } from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

const minimumLocalNamespaceRetentionSeconds = 60 * 60;
const minimumGlobalNamespaceRetentionSeconds = 24 * 60 * 60;
const sqlVisibilityStoreNames = new Set(['mysql', 'postgres', 'sqlite']);

function minimumNamespaceRetentionSeconds(isGlobalNamespace: boolean): number {
  return isGlobalNamespace ? minimumGlobalNamespaceRetentionSeconds : minimumLocalNamespaceRetentionSeconds;
}

function namespaceRetentionSeconds(value: unknown, isGlobalNamespace: boolean, field: string): number {
  const duration = validateNonNegativeProtobufDuration(value, field);
  if (!duration) throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  const minimumSeconds = minimumNamespaceRetentionSeconds(isGlobalNamespace);
  if (duration.seconds < minimumSeconds) {
    const minimum = isGlobalNamespace ? '24 hours' : '1 hour';
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be at least ${minimum}`);
  }
  return duration.seconds;
}

/** Members of TemporalWorkflowService that Namespaces uses; see WorkflowServiceHost. */
export type NamespacesHost = Pick<WorkflowServiceHost,
  | 'archival' | 'asyncStore' | 'clusterName' | 'clusterRuntimeInfo' | 'failoverVersionIncrement'
  | 'initialFailoverVersion' | 'workflowTaskCompletionPagination'
  | 'workflowTaskCompletionPaginationConfigProvider'
>;

export class Namespaces {
  constructor(private readonly host: NamespacesHost) {}

  async registerNamespace(request: ApiRequest<Temporal.api.workflowservice.v1.IRegisterNamespaceRequest>): Promise<unknown> {
    const name = required(request.namespace, 'namespace');
    if (await this.host.asyncStore.getNamespaceByName(name)) throw new RpcError(status.ALREADY_EXISTS, `Namespace ${name} already exists`);
    const isGlobalNamespace = request.isGlobalNamespace === true;
    const retentionSeconds = namespaceRetentionSeconds(
      request.workflowExecutionRetentionPeriod,
      isGlobalNamespace,
      'workflowExecutionRetentionPeriod',
    );
    const replicationConfig = isGlobalNamespace
      ? await this.normalizeNamespaceReplicationConfig(request.clusters, request.activeClusterName)
      : { activeClusterName: this.host.clusterName, clusters: [{ clusterName: this.host.clusterName }] };
    if (isGlobalNamespace && replicationConfig.activeClusterName !== this.host.clusterName) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Register a global namespace on its active cluster');
    }
    const historyArchival = this.host.archival.namespaceArchivalConfig(
      request.historyArchivalState, request.historyArchivalUri, 'TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY', 'History',
    );
    const visibilityArchival = this.host.archival.namespaceArchivalConfig(
      request.visibilityArchivalState, request.visibilityArchivalUri,
      'TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY', 'Visibility',
    );
    await this.host.asyncStore.ensureNamespace({
      id: randomUUID(), name, description: request.description ?? '', ownerEmail: request.ownerEmail ?? '',
      retentionSeconds,
      createdAt: Date.now(), data: request.data ?? {},
      replicationConfig,
      failoverVersion: this.host.initialFailoverVersion,
      isGlobalNamespace,
      historyArchivalState: historyArchival.state,
      historyArchivalUri: historyArchival.uri,
      visibilityArchivalState: visibilityArchival.state,
      visibilityArchivalUri: visibilityArchival.uri,
    });
    return {};
  }

  private async normalizeNamespaceReplicationConfig(
    clustersValue: unknown,
    activeClusterValue: unknown,
    current?: NamespaceRecord,
  ): Promise<NamespaceReplicationConfigRecord> {
    const sourceClusters = Array.isArray(clustersValue) && clustersValue.length > 0
      ? clustersValue
      : current?.replicationConfig.clusters;
    if (!sourceClusters?.length) {
      throw new RpcError(status.INVALID_ARGUMENT, 'A global namespace requires at least one replication cluster');
    }
    const clusters = sourceClusters.map((cluster: { clusterName?: unknown } | null | undefined, index) => {
      const clusterName = String(cluster?.clusterName ?? '').trim();
      if (!clusterName) throw new RpcError(status.INVALID_ARGUMENT, `clusters[${index}].clusterName is required`);
      return { clusterName };
    });
    const names = clusters.map(cluster => cluster.clusterName);
    if (new Set(names).size !== names.length) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Replication cluster names must be unique');
    }
    const providedActiveClusterName = typeof activeClusterValue === 'string' && activeClusterValue.trim()
      ? activeClusterValue
      : undefined;
    const activeClusterName = String(providedActiveClusterName ??
      current?.replicationConfig.activeClusterName ?? this.host.clusterName).trim();
    if (!activeClusterName || !names.includes(activeClusterName)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'activeClusterName must identify a cluster in clusters');
    }
    if (!names.includes(this.host.clusterName)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Global namespace clusters must include this cluster (${this.host.clusterName})`);
    }
    const unkeyedClusters = names.filter(name => name !== this.host.clusterName && !replicationSecretConfiguredFor(name));
    if (unkeyedClusters.length > 0) {
      throw new RpcError(status.FAILED_PRECONDITION, `Configure a replication secret for ${unkeyedClusters.join(', ')} ` +
        'in TEMPORAL_REPLICATION_CLUSTER_SECRETS (or the legacy TEMPORAL_REPLICATION_SHARED_SECRET) before enabling ' +
        'inter-cluster replication');
    }
    const remoteClusters = new Map<string, RemoteClusterRecord>();
    await forEachConcurrent(names.filter(clusterName => clusterName !== this.host.clusterName), 16, async clusterName => {
      const remote = await this.host.asyncStore.getRemoteClusterByName(clusterName);
      if (remote) remoteClusters.set(clusterName, remote);
    });
    const failoverLanes = [this.host.initialFailoverVersion % this.host.failoverVersionIncrement];
    for (const clusterName of names) {
      if (clusterName === this.host.clusterName) continue;
      const remote = remoteClusters.get(clusterName);
      if (!remote) throw new RpcError(status.FAILED_PRECONDITION, `Remote cluster ${clusterName} has not been configured`);
      if (!remote.connectionEnabled || !remote.replicationEnabled || !remote.frontendHttpAddress) {
        throw new RpcError(status.FAILED_PRECONDITION, `Remote cluster ${clusterName} is not enabled for replication`);
      }
      if (!Number.isSafeInteger(remote.initialFailoverVersion) || remote.initialFailoverVersion < 1) {
        throw new RpcError(status.FAILED_PRECONDITION, `Remote cluster ${clusterName} has no failover version lane`);
      }
      if (remote.failoverVersionIncrement !== this.host.failoverVersionIncrement) {
        throw new RpcError(status.FAILED_PRECONDITION, `Remote cluster ${clusterName} has a different failover version increment`);
      }
      failoverLanes.push(remote.initialFailoverVersion % this.host.failoverVersionIncrement);
    }
    if (new Set(failoverLanes).size !== failoverLanes.length) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Each replication cluster must use a unique failover version lane');
    }
    return { activeClusterName, clusters };
  }

  private async nextNamespaceFailoverVersion(currentVersion: number, targetClusterName: string): Promise<number> {
    const targetInitialVersion = targetClusterName === this.host.clusterName
      ? this.host.initialFailoverVersion
      : (await this.host.asyncStore.getRemoteClusterByName(targetClusterName))?.initialFailoverVersion;
    if (!targetInitialVersion || !Number.isSafeInteger(targetInitialVersion) || targetInitialVersion < 1) {
      throw new RpcError(status.FAILED_PRECONDITION, `Failover metadata for cluster ${targetClusterName} is unavailable`);
    }
    const steps = targetInitialVersion > currentVersion
      ? 0
      : Math.floor((currentVersion - targetInitialVersion) / this.host.failoverVersionIncrement) + 1;
    const nextVersion = targetInitialVersion + steps * this.host.failoverVersionIncrement;
    if (!Number.isSafeInteger(nextVersion) || nextVersion <= currentVersion) {
      throw new RpcError(status.FAILED_PRECONDITION, 'The namespace failover version exceeded the supported range');
    }
    return nextVersion;
  }

  namespaceCapabilitiesForNamespace(namespaceName: string): TemporalNamespaceCapabilities {
    const config = this.host.workflowTaskCompletionPaginationConfigProvider;
    const standaloneActivities = config.standaloneActivitiesEnabledForNamespace(namespaceName);
    const standaloneNexusOperation = config.standaloneNexusOperationsEnabledForNamespace(namespaceName);
    return {
      eagerWorkflowStart: true,
      syncUpdate: true,
      asyncUpdate: true,
      workerHeartbeats: true,
      reportedProblemsSearchAttribute:
        config.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute(namespaceName) > 0,
      workflowPause: config.workflowPauseEnabledForNamespace(namespaceName),
      standaloneActivities,
      workerPollCompleteOnShutdown: true,
      pollerAutoscaling: true,
      pollerAutoscalingAutoEnroll: config.pollerAutoscalingAutoEnrollForNamespace(namespaceName),
      workerCommands: true,
      standaloneNexusOperation,
      workflowUpdateCallbacks: true,
      standaloneActivityStartDelay: standaloneActivities &&
        config.standaloneActivityStartDelayEnabledForNamespace(namespaceName),
      standaloneActivityBatchOperations: standaloneActivities &&
        config.batchOperationsForStandaloneActivitiesEnabledForNamespace(namespaceName),
      standaloneActivityOperatorCommands: standaloneActivities &&
        config.standaloneActivityOperatorCommandsEnabledForNamespace(namespaceName),
      standaloneNexusOperationBatchOperations: standaloneNexusOperation &&
        config.batchOperationsForStandaloneNexusOperationsEnabledForNamespace(namespaceName),
      standaloneNexusOperationNexusHandlerCallbacks: standaloneNexusOperation &&
        config.standaloneNexusOperationEnabledCallbackKindsForNamespace(namespaceName).includes('nexusHandler'),
      workflowTaskCompletionPagination: this.host.workflowTaskCompletionPagination
        .settingsForNamespace(namespaceName).enabled,
      automaticActivityRescheduling: config.automaticActivityReschedulingEnabledForNamespace(namespaceName),
    };
  }

  async describeNamespace(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeNamespaceRequest>): Promise<unknown> {
    const namespace = await this.getNamespaceAsync(request.namespace);
    return namespaceDescription(namespace, this.namespaceCapabilitiesForNamespace(namespace.name));
  }

  async listNamespaces(request: ApiRequest<Temporal.api.workflowservice.v1.IListNamespacesRequest>): Promise<unknown> {
    const pageSize = boundedPageSize(request.pageSize);
    const requestIdentity = JSON.stringify(['ListNamespaces']);
    const offset = decodeOffsetPageToken(request.nextPageToken, requestIdentity);
    const namespaces = await this.host.asyncStore.listNamespaces();
    const page = namespaces.slice(offset, offset + pageSize);
    const next = offset + page.length;
    return {
      namespaces: page.map(namespace => ({
        ...namespaceDescription(namespace, this.namespaceCapabilitiesForNamespace(namespace.name)),
      })),
      nextPageToken: next < namespaces.length ? encodeOffsetPageToken(next, requestIdentity) : new Uint8Array(),
    };
  }

  async updateNamespace(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateNamespaceRequest>): Promise<unknown> {
    const current = await this.getNamespaceAsync(request.namespace);
    const replicationUpdate = request.replicationConfig;
    const promoteNamespace = request.promoteNamespace === true;
    if (replicationUpdate && !current.isGlobalNamespace && !promoteNamespace) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Set promoteNamespace to enable replication for a local namespace');
    }
    const isGlobalNamespace = current.isGlobalNamespace || promoteNamespace;
    const requestedRetention = request.config?.workflowExecutionRetentionTtl;
    const retentionSeconds = requestedRetention != null
      ? namespaceRetentionSeconds(requestedRetention, isGlobalNamespace, 'config.workflowExecutionRetentionTtl')
      : current.retentionSeconds;
    if (promoteNamespace && requestedRetention == null &&
      retentionSeconds < minimumNamespaceRetentionSeconds(true)) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'config.workflowExecutionRetentionTtl must be at least 24 hours when promoting a global namespace');
    }
    const historyArchival = this.host.archival.updatedNamespaceArchivalConfig(
      current.historyArchivalState, current.historyArchivalUri,
      request.config?.historyArchivalState, request.config?.historyArchivalUri,
      'TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY', 'History',
    );
    const visibilityArchival = this.host.archival.updatedNamespaceArchivalConfig(
      current.visibilityArchivalState, current.visibilityArchivalUri,
      request.config?.visibilityArchivalState, request.config?.visibilityArchivalUri,
      'TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY', 'Visibility',
    );
    let badBinaries = { ...(current.badBinaries ?? {}) };
    // A decoded request leaves an unset config.badBinaries null: only a set message merges entries.
    const requestedBadBinaries = request.config?.badBinaries;
    if (requestedBadBinaries != null) {
      const binaries = requestedBadBinaries.binaries === undefined
        ? {} : requestedBadBinaries.binaries;
      if (!binaries || typeof binaries !== 'object' || Array.isArray(binaries)) {
        throw new RpcError(status.INVALID_ARGUMENT, 'config.badBinaries.binaries must be a map');
      }
      const createTime = Date.now();
      for (const [checksum, value] of Object.entries(binaries as Record<string, unknown>)) {
        if (!checksum || !value || typeof value !== 'object' || Array.isArray(value)) {
          throw new RpcError(status.INVALID_ARGUMENT, `Bad binary entry ${checksum || '(empty)'} is invalid`);
        }
        const info: { reason?: unknown; operator?: unknown } = value;
        badBinaries[checksum] = {
          reason: String(info.reason ?? ''),
          operator: String(info.operator ?? ''),
          createTime,
        };
      }
      const maximumBadBinaries = this.host.workflowTaskCompletionPaginationConfigProvider
        .maxBadBinariesForNamespace(current.name);
      if (Object.keys(badBinaries).length > maximumBadBinaries) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `Total resetBinaries cannot exceed the max limit: ${maximumBadBinaries}`);
      }
    }
    const deleteBadBinary = String(request.deleteBadBinary ?? '');
    if (deleteBadBinary) {
      if (!Object.hasOwn(badBinaries, deleteBadBinary)) {
        throw new RpcError(status.INVALID_ARGUMENT, `Bad binary checksum ${deleteBadBinary} doesn't exists.`);
      }
      badBinaries = { ...badBinaries };
      delete badBinaries[deleteBadBinary];
    }
    const customSearchAttributeAliases = request.config?.customSearchAttributeAliases === undefined
      ? current.customSearchAttributeAliases ?? {}
      : await this.updateSearchAttributeAliases(
        current.id,
        current.customSearchAttributeAliases ?? {},
        request.config.customSearchAttributeAliases,
      );
    let replicationConfig = current.replicationConfig;
    let failoverVersion = current.failoverVersion;
    let failoverHistory = current.failoverHistory;
    if (isGlobalNamespace && (replicationUpdate || promoteNamespace)) {
      replicationConfig = await this.normalizeNamespaceReplicationConfig(
        replicationUpdate?.clusters,
        replicationUpdate?.activeClusterName,
        // Promotion without a replication config keeps the local namespace's cluster list.
        current,
      );
      if (!current.isGlobalNamespace && replicationConfig.activeClusterName !== this.host.clusterName) {
        throw new RpcError(status.FAILED_PRECONDITION, 'Promote a namespace on its active cluster');
      }
      if (current.isGlobalNamespace && replicationConfig.activeClusterName !== current.replicationConfig.activeClusterName) {
        if (current.replicationConfig.activeClusterName !== this.host.clusterName) {
          throw new RpcError(status.FAILED_PRECONDITION, 'Only the active cluster can fail over a global namespace');
        }
        const currentClusters = current.replicationConfig.clusters.map(cluster => cluster.clusterName).sort();
        const nextClusters = replicationConfig.clusters.map(cluster => cluster.clusterName).sort();
        if (currentClusters.join('\n') !== nextClusters.join('\n')) {
          throw new RpcError(status.FAILED_PRECONDITION, 'Update replication membership and wait for its snapshots before failing over');
        }
        failoverVersion = await this.nextNamespaceFailoverVersion(current.failoverVersion, replicationConfig.activeClusterName);
        failoverHistory = [...current.failoverHistory, {
          failoverTime: Date.now(),
          failoverVersion,
        }].slice(-20);
      }
    }
    const updated = await this.host.asyncStore.updateNamespace({
      id: current.id,
      name: current.name,
      expectedConfigVersion: current.configVersion,
      // As in Temporal, empty description/owner fields are left unchanged and data is merged.
      description: String(request.updateInfo?.description ?? '') || current.description,
      ownerEmail: String(request.updateInfo?.ownerEmail ?? '') || current.ownerEmail,
      retentionSeconds,
      createdAt: current.createdAt,
      data: { ...current.data, ...(request.updateInfo?.data ?? {}) },
      badBinaries,
      state: current.state,
      historyArchivalState: historyArchival.state,
      historyArchivalUri: historyArchival.uri,
      visibilityArchivalState: visibilityArchival.state,
      visibilityArchivalUri: visibilityArchival.uri,
      customSearchAttributeAliases,
      ...(isGlobalNamespace && (replicationUpdate || promoteNamespace) ? {
        replicationConfig,
        failoverVersion,
        failoverHistory,
        isGlobalNamespace: true,
      } : {}),
    });
    return namespaceDescription(updated, this.namespaceCapabilitiesForNamespace(updated.name));
  }

  async deprecateNamespace(request: ApiRequest<Temporal.api.workflowservice.v1.IDeprecateNamespaceRequest>): Promise<unknown> {
    const current = await this.getNamespaceAsync(request.namespace);
    await this.host.asyncStore.updateNamespace({
      id: current.id, name: current.name, description: current.description, ownerEmail: current.ownerEmail,
      retentionSeconds: current.retentionSeconds, createdAt: current.createdAt, data: current.data, state: 2,
      expectedConfigVersion: current.configVersion,
    });
    return {};
  }

  getClusterInfo(): unknown {
    return {
      supportedClients: { ...supportedTemporalClients },
      serverVersion: temporalServerVersion,
      clusterId: process.env.TEMPORAL_CLUSTER_ID ?? `temporal-${this.host.clusterName}`,
      clusterName: this.host.clusterName,
      historyShardCount: this.host.clusterRuntimeInfo.historyShardCount,
      persistenceStore: this.host.clusterRuntimeInfo.persistenceStore,
      visibilityStore: this.host.clusterRuntimeInfo.visibilityStore,
      initialFailoverVersion: this.host.initialFailoverVersion,
      failoverVersionIncrement: this.host.failoverVersionIncrement,
    };
  }

  getSystemInfo(): unknown {
    return {
      serverVersion: temporalServerVersion,
      capabilities: {
        signalAndQueryHeader: true,
        internalErrorDifferentiation: true,
        activityFailureIncludeHeartbeat: true,
        supportsSchedules: true,
        encodedFailureAttributes: true,
        buildIdBasedVersioning: true,
        upsertMemo: true,
        eagerWorkflowStart: true,
        sdkMetadata: true,
        countGroupByExecutionStatus: true,
        nexus: true,
        serverScaledDeployments: true,
        serverScaledProviderCloudRun: true,
      },
    };
  }

  async getSearchAttributes(request: ApiRequest<Temporal.api.workflowservice.v1.IGetSearchAttributesRequest> & AdminNamespaceField): Promise<unknown> {
    const namespace = request.namespace ? await this.getNamespaceAsync(request.namespace) : undefined;
    const customAttributes = namespace
      ? searchAttributeTypesWithAliases(
        await this.host.asyncStore.listCustomSearchAttributes(namespace.id), namespace.customSearchAttributeAliases,
      )
      : {};
    return {
      keys: {
        ...systemSearchAttributes,
        ...customAttributes,
      },
    };
  }

  async validateSearchAttributePayloads(
    namespaceId: string,
    value: unknown,
    fieldPath: string,
  ): Promise<void> {
    if (value == null) return;
    if (typeof value !== 'object' || Array.isArray(value)) {
      throw new RpcError(status.INVALID_ARGUMENT, `${fieldPath} must be a SearchAttributes message`);
    }
    const indexedFields = 'indexedFields' in value ? value.indexedFields : undefined;
    if (indexedFields == null) return;
    if (typeof indexedFields !== 'object' || Array.isArray(indexedFields)) {
      throw new RpcError(status.INVALID_ARGUMENT, `${fieldPath}.indexedFields must be a map`);
    }

    const namespace = await this.requireNamespaceByIdAsync(namespaceId);
    const limits = this.host.workflowTaskCompletionPaginationConfigProvider
      .searchAttributeValidationLimitsForNamespace(namespace.name);
    const visibilityAllowList = !sqlVisibilityStoreNames.has(this.host.clusterRuntimeInfo.visibilityStore) &&
      this.host.workflowTaskCompletionPaginationConfigProvider.visibilityAllowListForNamespace(namespace.name);
    const entries = Object.entries(indexedFields as Record<string, unknown>);
    if (entries.length > limits.numberOfKeys) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `number of search attributes ${entries.length} exceeds limit ${limits.numberOfKeys}`);
    }

    const registeredTypes = {
      ...systemSearchAttributes,
      ...await this.host.asyncStore.listCustomSearchAttributes(namespaceId),
    };
    const IndexedValueType = temporal.api.enums.v1.IndexedValueType;
    for (const [name, rawPayload] of entries) {
      const type = registeredTypes[name];
      const payloadPath = `${fieldPath}.indexedFields.${name}`;
      if (Object.hasOwn(systemSearchAttributes, name) && !userWritableSystemSearchAttributes.has(name)) {
        throw new RpcError(status.INVALID_ARGUMENT, `${name} attribute can't be set in SearchAttributes`);
      }
      if (type === undefined) {
        throw new RpcError(status.INVALID_ARGUMENT, `Search Attribute ${name} is not registered in this Namespace`);
      }
      if (!rawPayload || typeof rawPayload !== 'object' || Array.isArray(rawPayload)) {
        throw new RpcError(status.INVALID_ARGUMENT, `${payloadPath} must be a Payload`);
      }
      const payload: { data?: unknown; metadata?: unknown } = rawPayload;
      if (payload.data == null || (payload.data instanceof Uint8Array && payload.data.byteLength === 0)) continue;
      if (!(payload.data instanceof Uint8Array)) {
        throw new RpcError(status.INVALID_ARGUMENT, `${payloadPath}.data must be bytes`);
      }
      if (payload.data.byteLength > limits.valueSizeBytes) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `search attribute ${name} value size ${payload.data.byteLength} exceeds size limit ${limits.valueSizeBytes}`);
      }
      const metadata = payload.metadata;
      if (metadata != null && (typeof metadata !== 'object' || Array.isArray(metadata))) {
        throw new RpcError(status.INVALID_ARGUMENT, `${payloadPath}.metadata must be a map`);
      }
      const payloadMetadata: { encoding?: unknown } | null | undefined = metadata;
      const encodingValue = payloadMetadata?.encoding;
      const encoding = encodingValue instanceof Uint8Array
        ? Buffer.from(encodingValue).toString('utf8')
        : String(encodingValue ?? '');
      let decoded: unknown;
      if (encoding === 'json/plain') {
        try {
          decoded = JSON.parse(Buffer.from(payload.data).toString('utf8')) as unknown;
        } catch {
          throw new RpcError(status.INVALID_ARGUMENT, `${payloadPath} does not contain valid JSON`);
        }
      } else if (encoding === 'binary/plain') {
        decoded = Buffer.from(payload.data).toString('utf8');
      } else {
        throw new RpcError(status.INVALID_ARGUMENT, `${payloadPath} must use json/plain or binary/plain encoding`);
      }

      if (decoded === null || (Array.isArray(decoded) && decoded.length === 0)) continue;
      const invalidType = (expected: string): never => {
        throw new RpcError(status.INVALID_ARGUMENT, `${payloadPath} must encode ${expected}`);
      };
      if (type === IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST) {
        if (!Array.isArray(decoded)) {
          throw new RpcError(status.INVALID_ARGUMENT, `${payloadPath} must encode a list of strings`);
        }
        if (decoded.some((item: unknown) => typeof item !== 'string')) invalidType('a list of strings');
        continue;
      }
      if (Array.isArray(decoded) && decoded.length > 1 && !visibilityAllowList) {
        invalidType('one value; use a KeywordList Search Attribute for multiple values');
      }
      const values = Array.isArray(decoded) ? decoded : [decoded];
      for (const item of values) {
        switch (type) {
          case IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD:
          case IndexedValueType.INDEXED_VALUE_TYPE_TEXT:
            if (typeof item !== 'string') invalidType('a string');
            break;
          case IndexedValueType.INDEXED_VALUE_TYPE_INT:
            if (typeof item !== 'number' || !Number.isFinite(item) || !Number.isInteger(item)) {
              invalidType('an integer');
            }
            break;
          case IndexedValueType.INDEXED_VALUE_TYPE_DOUBLE:
            if (typeof item !== 'number' || !Number.isFinite(item)) invalidType('a finite number');
            break;
          case IndexedValueType.INDEXED_VALUE_TYPE_BOOL:
            if (typeof item !== 'boolean') invalidType('a boolean');
            break;
          case IndexedValueType.INDEXED_VALUE_TYPE_DATETIME:
            if (typeof item === 'number' && Number.isFinite(item)) break;
            if (typeof item !== 'string' || !Number.isFinite(parseDateTimeString(item))) {
              invalidType('a timestamp or epoch nanoseconds');
            }
            break;
          default:
            throw new RpcError(status.INVALID_ARGUMENT, `Search Attribute ${name} has an unsupported indexed value type`);
        }
      }
    }

    const totalSizeBytes = encodeMessage(temporal.api.common.v1.SearchAttributes, value).byteLength;
    if (totalSizeBytes > limits.totalSizeBytes) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `total size of search attributes ${totalSizeBytes} exceeds size limit ${limits.totalSizeBytes}`);
    }
  }

  private async updateSearchAttributeAliases(
    namespaceId: string,
    current: Record<string, string>,
    supplied: unknown,
  ): Promise<Record<string, string>> {
    return updateSearchAttributeAliasMap(
      current,
      supplied,
      await this.host.asyncStore.listCustomSearchAttributes(namespaceId),
    );
  }

  async mapSearchAttributePayloads<T>(
    namespaceId: string,
    value: T,
    direction: 'to-field' | 'to-alias',
    fieldPath: string,
  ): Promise<T> {
    const namespace = await this.requireNamespaceByIdAsync(namespaceId);
    return remapSearchAttributePayloads(value, namespace.customSearchAttributeAliases, direction, fieldPath);
  }

  async ensureAdminBatchNamespace() {
    const current = await this.host.asyncStore.getNamespaceByName(temporalSystemNamespaceName);
    const namespace = current ?? await this.host.asyncStore.ensureNamespace({
      id: randomUUID(),
      name: temporalSystemNamespaceName,
      description: 'Temporal system namespace',
      ownerEmail: '',
      retentionSeconds: 24 * 60 * 60,
      createdAt: Date.now(),
      data: {},
      replicationConfig: {
        activeClusterName: this.host.clusterName,
        clusters: [{ clusterName: this.host.clusterName }],
      },
      failoverVersion: this.host.initialFailoverVersion,
      isGlobalNamespace: false,
      historyArchivalState: 0,
      historyArchivalUri: '',
      visibilityArchivalState: 0,
      visibilityArchivalUri: '',
    });
    if (namespace.replicationConfig.activeClusterName !== this.host.clusterName) {
      throw new RpcError(status.FAILED_PRECONDITION,
        `Namespace ${namespace.name} is active on cluster ${namespace.replicationConfig.activeClusterName}`);
    }
    return namespace;
  }

  async requireNamespaceByIdAsync(namespaceIdValue: unknown): Promise<NamespaceRecord> {
    const namespaceId = required(namespaceIdValue, 'namespaceId');
    const namespace = await this.host.asyncStore.getNamespaceById(namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    return namespace;
  }

  searchAttributeValueSizeLimitForNamespace(namespaceName: string): number {
    return this.host.workflowTaskCompletionPaginationConfigProvider
      .searchAttributeValidationLimitsForNamespace(namespaceName).valueSizeBytes;
  }

  autoResetPointsLimitForNamespace(namespaceName: string): number {
    return this.host.workflowTaskCompletionPaginationConfigProvider.maxAutoResetPointsForNamespace(namespaceName);
  }

  async searchAttributeProjectionLimitsForNamespaceId(namespaceId: string): Promise<{
    maximumSearchAttributeValueSizeBytes: number;
    maximumAutoResetPoints: number;
    namespaceRetentionMilliseconds: number;
  }> {
    const namespace = await this.requireNamespaceByIdAsync(namespaceId);
    return {
      maximumSearchAttributeValueSizeBytes: this.searchAttributeValueSizeLimitForNamespace(namespace.name),
      maximumAutoResetPoints: this.autoResetPointsLimitForNamespace(namespace.name),
      namespaceRetentionMilliseconds: namespace.retentionSeconds * 1000,
    };
  }

  async getNamespaceAsync(value: unknown): Promise<NamespaceRecord> {
    const namespaceName = required(value, 'namespace');
    if (namespaceName === temporalSystemNamespaceName) return this.ensureAdminBatchNamespace();
    const namespace = await this.host.asyncStore.getNamespaceByName(namespaceName);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceName} was not found`);
    return namespace;
  }

  async assertRequestNamespaceId(request: { namespace?: string | null | undefined }, namespaceId: string): Promise<void> {
    const namespace = await this.getNamespaceAsync(request.namespace);
    if (namespace.id !== namespaceId) {
      throw new RpcError(status.PERMISSION_DENIED, 'Task token does not belong to the requested namespace');
    }
  }

  async assertRequestTaskNamespace(
    request: { namespace?: string | null | undefined },
    task: Pick<LeasedTask, 'namespaceId'>,
  ): Promise<void> {
    await this.assertRequestNamespaceId(request, task.namespaceId);
  }
}
