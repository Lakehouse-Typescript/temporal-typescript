import { status } from '@grpc/grpc-js';
import type { google, temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import type { WorkerDeploymentPollerRecord, WorkerDeploymentRecord, WorkerDeploymentVersionRecord } from '../../domain.js';
import { timestamp } from '../events.js';
import { RpcError } from '../../transport/grpc.js';
import type { Int64Like, ProtoMessage } from '../../transport/proto-types.js';
import { splitWorkerDeploymentVersion } from '../worker-deployment-target.js';
import { decodeMessage, encodeMessage } from '../workflow-service-helpers.js';

/**
 * Pure helpers over Worker Deployment and worker-versioning records: decoding the stored
 * `WorkerDeploymentInfo` / `WorkerDeploymentVersionInfo` protos, normalizing a deployment's routing
 * config, parsing the deployment version a request names (nested, flat or legacy `name.buildId`), the
 * conflict tokens handed to clients, and the build-ID set and conflict-token checks of the legacy
 * versioning-rules APIs. Shared by `WorkerDeploymentService`, `WorkerVersioningRulesService` and the
 * dispatch-time versioning paths that stay in `TemporalWorkflowService`.
 *
 * Invariants:
 * - A deployment's conflict token is its `conflictVersion` as decimal text; a versioning-rules
 *   conflict token is the rules' version as decimal text, and an empty token means version 0.
 * - `workerDeploymentRoutingConfig` always returns both the structured (`currentDeploymentVersion`)
 *   and the deprecated string (`currentVersion` = `deploymentName.buildId`) forms, derived from the
 *   structured build IDs, so readers can use either.
 */

type Timestamp = ProtoMessage<google.protobuf.ITimestamp>;

/**
 * A message whose named fields this code writes as plain timestamps. ProtoMessage over the whole of these messages
 * takes the compiler minutes, so only the fields that need it are widened.
 */
type WithTimestamps<Message, Field extends keyof Message> = Omit<Message, Field> & { [Key in Field]?: Timestamp | null };

type RoutingConfig = WithTimestamps<Omit<Temporal.api.deployment.v1.IRoutingConfig, 'revisionNumber'>,
  'currentVersionChangedTime' | 'rampingVersionChangedTime' | 'rampingVersionPercentageChangedTime'> & {
  revisionNumber?: Int64Like | null;
};
type DrainageInfo = WithTimestamps<Temporal.api.deployment.v1.IVersionDrainageInfo, 'lastChangedTime' | 'lastCheckedTime'>;
export type WorkerDeploymentVersionSummary = WithTimestamps<
  Omit<Temporal.api.deployment.v1.WorkerDeploymentInfo.IWorkerDeploymentVersionSummary, 'drainageInfo'>,
  'createTime' | 'currentSinceTime' | 'rampingSinceTime' | 'firstActivationTime' | 'lastCurrentTime' | 'lastDeactivationTime'> & {
  drainageInfo?: DrainageInfo | null;
};
export type WorkerDeploymentVersionInfo = WithTimestamps<
  Omit<Temporal.api.deployment.v1.IWorkerDeploymentVersionInfo, 'drainageInfo'>,
  'createTime' | 'routingChangedTime' | 'currentSinceTime' | 'rampingSinceTime' | 'firstActivationTime' |
  'lastCurrentTime' | 'lastDeactivationTime'> & { drainageInfo?: DrainageInfo | null };
export type WorkerDeploymentInfo = WithTimestamps<
  Omit<Temporal.api.deployment.v1.IWorkerDeploymentInfo, 'routingConfig' | 'versionSummaries'>, 'createTime'> & {
  routingConfig?: RoutingConfig | null;
  versionSummaries?: WorkerDeploymentVersionSummary[] | null;
};
type ComputeConfig = Temporal.api.compute.v1.IComputeConfig;
type ComputeConfigScalingGroupUpdate = Temporal.api.compute.v1.IComputeConfigScalingGroupUpdate;

/** Pollers seen within this window count as live for task-queue and version describe/delete checks. */
export const taskQueuePollerHistoryTtlMs = 5 * 60_000;

export function workerDeploymentConflictToken(record: WorkerDeploymentRecord): Uint8Array {
  return Buffer.from(String(record.conflictVersion));
}

export function workerDeploymentInfoData(record: WorkerDeploymentRecord): WorkerDeploymentInfo {
  return decodeMessage<WorkerDeploymentInfo>(temporal.api.deployment.v1.WorkerDeploymentInfo, record.infoData);
}

export function workerDeploymentVersionInfoData(record: WorkerDeploymentVersionRecord): WorkerDeploymentVersionInfo {
  return decodeMessage<WorkerDeploymentVersionInfo>(temporal.api.deployment.v1.WorkerDeploymentVersionInfo, record.infoData);
}

export function workerDeploymentVersionString(deploymentName: string, buildId: string): string {
  return `${deploymentName}.${buildId}`;
}

export function validateWorkerDeploymentName(deploymentName: string): string {
  if (!deploymentName) {
    throw new RpcError(status.INVALID_ARGUMENT, 'WorkerDeploymentName cannot be empty');
  }
  if (deploymentName.includes('.')) {
    throw new RpcError(status.INVALID_ARGUMENT, "worker deployment name cannot contain '.'");
  }
  if (deploymentName.includes(':')) {
    throw new RpcError(status.INVALID_ARGUMENT, "worker deployment name cannot contain ':'");
  }
  if (deploymentName.startsWith('__')) {
    throw new RpcError(status.INVALID_ARGUMENT, "WorkerDeploymentName cannot start with '__'");
  }
  return deploymentName;
}

export function validateWorkerDeploymentBuildId(buildId: string, allowEmpty = false): string {
  if (!buildId && !allowEmpty) {
    throw new RpcError(status.INVALID_ARGUMENT, 'BuildID cannot be empty');
  }
  if (buildId.startsWith('__')) {
    throw new RpcError(status.INVALID_ARGUMENT, "BuildID cannot start with '__'");
  }
  return buildId;
}

export function workerDeploymentVersionFromLegacyString(
  version: string,
  expectedDeploymentName?: string,
): { deploymentName: string; buildId: string } {
  const target = splitWorkerDeploymentVersion(version);
  if (!target) {
    throw new RpcError(status.INVALID_ARGUMENT,
      `invalid version string '${version}', expected format is '<deployment_name>.<build_id>'`);
  }
  const deploymentName = validateWorkerDeploymentName(target.deploymentName);
  const buildId = validateWorkerDeploymentBuildId(target.buildId);
  if (expectedDeploymentName && deploymentName !== expectedDeploymentName) {
    throw new RpcError(status.INVALID_ARGUMENT,
      `invalid version string '${version}' does not match deployment name '${expectedDeploymentName}'`);
  }
  return { deploymentName, buildId };
}

/**
 * The worker version stamp a poller's build-ID capabilities imply, which Temporal records on the task's started event
 * (worker_versioning.StampFromCapabilities): none without a build ID.
 */
export function workerVersionStampFromCapabilities(
  capabilities: { buildId?: string | null; useVersioning?: boolean | null } | null | undefined,
): { buildId: string; useVersioning: boolean } | undefined {
  return capabilities?.buildId
    ? { buildId: capabilities.buildId, useVersioning: Boolean(capabilities.useVersioning) }
    : undefined;
}

/** The deployment a worker's poll (or task completion) request names: its deployment options or legacy deployment. */
export function workerDeploymentPollOptions(request: {
  deploymentOptions?: Temporal.api.deployment.v1.IWorkerDeploymentOptions | null | undefined;
  deployment?: Temporal.api.deployment.v1.IDeployment | null | undefined;
}): Temporal.api.deployment.v1.IWorkerDeploymentOptions | undefined {
  if (request.deploymentOptions) return request.deploymentOptions;
  const legacyDeployment = request.deployment;
  const deploymentName = String(legacyDeployment?.seriesName ?? '');
  const buildId = String(legacyDeployment?.buildId ?? '');
  if (!deploymentName || !buildId) return undefined;
  return {
    workerVersioningMode: temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED,
    deploymentName,
    buildId,
  };
}

/**
 * The deployment version a request names: `deploymentVersion`, the flat `deploymentName` and `buildId` fields, or the
 * legacy `version` string (`deploymentName.buildId`).
 */
export function workerDeploymentVersionKey(request: {
  deploymentVersion?: Temporal.api.deployment.v1.IWorkerDeploymentVersion | null | undefined;
  deploymentName?: string | null | undefined;
  buildId?: string | null | undefined;
  version?: string | null | undefined;
}): { deploymentName: string; buildId: string } {
  const nested: Temporal.api.deployment.v1.IWorkerDeploymentVersion = request.deploymentVersion ?? {};
  let deploymentName = String(nested.deploymentName ?? request.deploymentName ?? '');
  let buildId = String(nested.buildId ?? request.buildId ?? '');
  const legacy = String(request.version ?? '');
  if ((!deploymentName || !buildId) && legacy) {
    if (deploymentName && !buildId && !legacy.startsWith(`${deploymentName}.`) && !legacy.startsWith(`${deploymentName}:`)) {
      buildId = legacy;
    } else {
      const parsed = workerDeploymentVersionFromLegacyString(legacy, deploymentName || undefined);
      deploymentName ||= parsed.deploymentName;
      buildId ||= parsed.buildId;
    }
  }
  if (!deploymentName || !buildId) {
    throw new RpcError(status.INVALID_ARGUMENT, 'deploymentVersion.deploymentName and deploymentVersion.buildId are required');
  }
  return {
    deploymentName: validateWorkerDeploymentName(deploymentName),
    buildId: validateWorkerDeploymentBuildId(buildId),
  };
}

/** Resolve the deprecated version string and current build-id fields as Temporal does. */
export function workerDeploymentBuildIdFromRequest(
  deploymentName: string,
  request: { buildId?: string | null | undefined; version?: string | null | undefined },
): string {
  validateWorkerDeploymentName(deploymentName);
  const version = String(request.version ?? '');
  if (!version) return validateWorkerDeploymentBuildId(String(request.buildId ?? ''), true);
  if (version === '__unversioned__') return '';
  return workerDeploymentVersionFromLegacyString(version, deploymentName).buildId;
}

export function newWorkerDeploymentInfo(name: string, createdAt: number, identity = ''): WorkerDeploymentInfo {
  return {
    name,
    createTime: timestamp(createdAt),
    versionSummaries: [],
    routingConfig: {
      currentVersion: '',
      rampingVersion: '',
      rampingVersionPercentage: 0,
      currentVersionChangedTime: timestamp(createdAt),
      rampingVersionChangedTime: timestamp(createdAt),
      rampingVersionPercentageChangedTime: timestamp(createdAt),
      revisionNumber: 1,
    },
    lastModifierIdentity: identity,
    managerIdentity: '',
    routingConfigUpdateState: temporal.api.enums.v1.RoutingConfigUpdateState.ROUTING_CONFIG_UPDATE_STATE_COMPLETED,
  };
}

export function workerDeploymentRoutingConfig(info: WorkerDeploymentInfo): RoutingConfig {
  const config: RoutingConfig = info.routingConfig ?? {};
  const deploymentName = String(info.name ?? '');
  const currentBuildId = String(config.currentDeploymentVersion?.buildId ?? '');
  const rampingBuildId = String(config.rampingDeploymentVersion?.buildId ?? '');
  return {
    ...config,
    ...(currentBuildId ? { currentDeploymentVersion: { deploymentName, buildId: currentBuildId } } : {}),
    currentVersion: currentBuildId ? workerDeploymentVersionString(deploymentName, currentBuildId) : '',
    ...(rampingBuildId ? { rampingDeploymentVersion: { deploymentName, buildId: rampingBuildId } } : {}),
    rampingVersion: rampingBuildId ? workerDeploymentVersionString(deploymentName, rampingBuildId) : '',
    rampingVersionPercentage: Number(config.rampingVersionPercentage ?? 0),
    revisionNumber: Number(config.revisionNumber ?? 1),
  };
}

/**
 * The operation a versioning-rules update request selects: its `operation` oneof name, or else the first of
 * `operations` that is set. INVALID_ARGUMENT unless that is one of `operations` and is set.
 */
export function versioningOperation<Request extends { operation?: string | null | undefined }, Name extends keyof Request & string>(
  request: Request,
  operations: Name[],
): Name {
  const selected = String(request.operation ?? operations.find(operation => Object.hasOwn(request, operation)) ?? '');
  const operation = operations.find(name => name === selected);
  if (operation === undefined || !Object.hasOwn(request, operation)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'A supported versioning operation is required');
  }
  return operation;
}

export function versioningConflictToken(version: number): Uint8Array {
  return Buffer.from(String(version));
}

export function assertVersioningConflictToken(token: Uint8Array | undefined, currentVersion: number): void {
  const tokenText = token?.length ? Buffer.from(token).toString('utf8') : '';
  const tokenVersion = tokenText === '' ? 0 : (/^\d+$/.test(tokenText) ? Number(tokenText) : Number.NaN);
  if (!Number.isSafeInteger(tokenVersion) || tokenVersion !== currentVersion) {
    throw new RpcError(status.FAILED_PRECONDITION, 'Worker versioning rules changed; fetch the current conflict token and retry');
  }
}

export function versioningAssignmentRuleIsUnconditional(entry: Record<string, unknown>): boolean {
  const rule = entry.rule as Record<string, unknown> | undefined;
  return !rule?.percentageRamp;
}

export function workerVersioningRuleBuildIds(
  assignmentRules: Array<Record<string, unknown>>,
  compatibleRedirectRules: Array<Record<string, unknown>>,
): Set<string> {
  const buildIds = new Set<string>();
  for (const entry of assignmentRules) {
    const rule = entry.rule as Record<string, unknown> | undefined;
    if (typeof rule?.targetBuildId === 'string') buildIds.add(rule.targetBuildId);
  }
  for (const entry of compatibleRedirectRules) {
    const rule = entry.rule as Record<string, unknown> | undefined;
    if (typeof rule?.sourceBuildId === 'string') buildIds.add(rule.sourceBuildId);
    if (typeof rule?.targetBuildId === 'string') buildIds.add(rule.targetBuildId);
  }
  return buildIds;
}

export function assertWorkerDeploymentManager(record: WorkerDeploymentRecord, identity: string): void {
  const managerIdentity = String(workerDeploymentInfoData(record).managerIdentity ?? '');
  if (managerIdentity && managerIdentity !== identity) {
    throw new RpcError(status.FAILED_PRECONDITION,
      `ManagerIdentity '${managerIdentity}' is set and does not match user identity '${identity}'; ` +
      'to proceed, set your own identity as the ManagerIdentity, remove the ManagerIdentity, or wait for the other client to do so');
  }
}

export function assertWorkerDeploymentConflict(
  record: WorkerDeploymentRecord,
  token: Uint8Array | null | undefined,
): void {
  if (!token?.byteLength) return;
  const tokenText = Buffer.from(token).toString('utf8');
  const expected = /^\d+$/.test(tokenText) ? Number(tokenText) : Number.NaN;
  if (!Number.isSafeInteger(expected) || expected !== record.conflictVersion) {
    throw new RpcError(status.FAILED_PRECONDITION, 'conflict token mismatch');
  }
}

export function workerDeploymentPollerGroups(pollers: WorkerDeploymentPollerRecord[]): Array<{
  taskQueue: string;
  taskQueueType: number;
  buildIds: string[];
}> {
  const groups = new Map<string, {
    taskQueue: string;
    taskQueueType: number;
    buildIds: Set<string>;
  }>();
  for (const poller of pollers) {
    const key = JSON.stringify([poller.taskQueue, poller.taskQueueType]);
    let group = groups.get(key);
    if (!group) {
      group = { taskQueue: poller.taskQueue, taskQueueType: poller.taskQueueType, buildIds: new Set() };
      groups.set(key, group);
    }
    group.buildIds.add(poller.buildId);
  }
  return [...groups.values()].map(group => ({
    taskQueue: group.taskQueue,
    taskQueueType: group.taskQueueType,
    buildIds: [...group.buildIds],
  }));
}

export function computeConfigWithUpdates(
  original: ComputeConfig,
  updates: Record<string, ComputeConfigScalingGroupUpdate>,
  removals: string[],
): ComputeConfig {
  // Group names come from the client, so they are Map keys: as a property name, `__proto__` or `constructor` would
  // read, and then update, a built-in object.
  const groups = new Map(Object.entries(original.scalingGroups ?? {}));
  const accepted = new Set(['taskQueueTypes', 'regionIds', 'provider', 'provider.type', 'provider.details', 'provider.nexusEndpoint', 'scaler', 'scaler.type', 'scaler.details']);
  for (const [name, update] of Object.entries(updates)) {
    const supplied = update.scalingGroup;
    if (!name || !supplied) throw new RpcError(status.INVALID_ARGUMENT, `Scaling group ${name} requires scalingGroup`);
    const existing = groups.get(name);
    if (!existing) {
      groups.set(name, supplied);
      continue;
    }
    for (const rawPath of update.updateMask?.paths ?? []) {
      const path = String(rawPath).replaceAll(/_([a-z])/g, (_, letter: string) => letter.toUpperCase());
      if (!accepted.has(path)) throw new RpcError(status.INVALID_ARGUMENT, `Unsupported compute config field ${rawPath}`);
      const segments = path.split('.');
      let target = existing as Record<string, unknown>;
      let source = supplied as Record<string, unknown>;
      for (const segment of segments.slice(0, -1)) {
        target = (target[segment] ??= {}) as Record<string, unknown>;
        source = (source[segment] ?? {}) as Record<string, unknown>;
      }
      const leaf = segments.at(-1)!;
      if (source[leaf] === undefined) delete target[leaf];
      else target[leaf] = source[leaf];
    }
  }
  for (const name of removals) groups.delete(name);
  const config = { scalingGroups: Object.fromEntries(groups) };
  try {
    encodeMessage(temporal.api.compute.v1.ComputeConfig, config);
  } catch (error) {
    throw new RpcError(status.INVALID_ARGUMENT, error instanceof Error ? error.message : 'Invalid worker compute configuration');
  }
  return config;
}
