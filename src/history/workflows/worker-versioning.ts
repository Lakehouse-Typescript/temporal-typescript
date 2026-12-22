/**
 * Dispatch-time worker versioning: which Worker Deployment version or legacy build ID may take a task, workflow
 * versioning state, inheritance across continue-as-new/retry/cron/child starts, versioning overrides, revision
 * numbers and versioning transitions recorded on WorkflowTaskStarted, and the gates of the deprecated and
 * feature-flagged versioning APIs.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 * Reads the service's Worker Deployment routing cache.
 *
 * Ordering: the *Async variants take an optional task-start transaction and read through it when given, so a task
 * start sees the routing state of its own commit; the synchronous variants require a synchronous task-start
 * transaction (requiredTaskStartTransaction).
 */
import { fingerprint32 as farmHashFingerprint32 } from 'farmhashjs';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type { LeasedTask, NewTask, WorkflowRecord, WorkflowVersioningTransitionUpdate } from '../../domain.js';
import type {
  AsyncTaskStartTransactionContext,
  TaskStartTransactionContext,
  WorkerDeploymentListCursor,
} from '../../persistence/store.js';
import { eventAttributes, EventType, historyEventId } from '../events.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { historyEventType, timestampMilliseconds } from '../workflow-service-helpers.js';
import {
  workerDeploymentInfoData,
  workerDeploymentRoutingConfig,
  workerDeploymentVersionString,
} from '../deployments/worker-deployment-records.js';
import { taskQueueDeploymentRoutingInfo } from '../../matching/worker-deployment-user-data.js';
import {
  type WorkerDeploymentCurrentRoute,
  type WorkerDeploymentRampingRoute,
  type WorkerDeploymentRoutingInfo,
  type WorkerDeploymentTarget,
  type WorkerDeploymentVersionReactivationCandidate,
  latestWorkerDeploymentRoute,
  standaloneActivityWorkflowType,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

const workerDeploymentPollerReadConcurrency = 16;

/** Members of TemporalWorkflowService that WorkerVersioningDispatch uses; see WorkflowServiceHost. */
export type WorkerVersioningDispatchHost = Pick<WorkflowServiceHost,
  | 'asyncStore' | 'deployments' | 'key' | 'matchingClient' | 'prometheusMetrics'
  | 'requiredTaskStartTransaction' | 'taskStartTransactionHistoryView' | 'workerDeploymentRoutingInfoCache'
  | 'workflowTaskCompletionPaginationConfigProvider'
>;

type WorkerDeploymentOptions = Temporal.api.deployment.v1.IWorkerDeploymentOptions;
type WorkerVersionCapabilities = Temporal.api.common.v1.IWorkerVersionCapabilities;

/**
 * A VersioningOverride as this module reads it from History or a request. Besides the generated fields, the
 * deprecated deployment may name its deployment as deploymentName or name.
 */
export type VersioningOverrideMessage = Temporal.api.workflow.v1.IVersioningOverride;

/**
 * The fields of a versioning override that validation reads. The value may come from an RPC request or from
 * JSON, so nothing is assumed beyond the shape the checks below rely on.
 */
interface VersioningOverrideInput {
  pinned?: { version?: unknown; behavior?: unknown } | null;
  oneTime?: { targetDeploymentVersion?: unknown } | null;
  override?: unknown;
  autoUpgrade?: unknown;
  behavior?: unknown;
  deployment?: { seriesName?: unknown; deploymentName?: unknown } | null;
  pinnedVersion?: unknown;
}

/**
 * The InheritedAutoUpgradeInfo (temporal.api.deployment.v1) a new run inherits, as this module builds it. A type
 * alias rather than an interface, so that it stays assignable to the Record<string, unknown> its callers store.
 */
type InheritedAutoUpgradeInfo = {
  sourceDeploymentVersion?: WorkerDeploymentTarget;
  sourceDeploymentRevisionNumber: number;
  continueAsNewInitialVersioningBehavior: number;
};

/** A workflow's versioning info (temporal.api.workflow.v1.WorkflowExecutionVersioningInfo) as this module builds it. */
export interface WorkflowExecutionVersioningInfo {
  behavior: number;
  deploymentVersion?: WorkerDeploymentTarget;
  version?: string;
  deployment?: { deploymentName: string; buildId: string };
  versionTransition?: { deploymentVersion?: WorkerDeploymentTarget };
  versioningOverride?: VersioningOverrideMessage;
  revisionNumber: number;
  continueAsNewInitialVersioningBehavior: number;
}

export class WorkerVersioningDispatch {
  constructor(private readonly host: WorkerVersioningDispatchHost) {}

  assertWorkerVersioningWorkflowApisEnabled(
    namespaceName: string,
    capabilities: { useVersioning?: boolean | null | undefined } | null | undefined,
  ): void {
    if (capabilities?.useVersioning &&
      !this.host.workflowTaskCompletionPaginationConfigProvider.workerVersioningWorkflowApisEnabledForNamespace(namespaceName)) {
      throw new RpcError(status.PERMISSION_DENIED,
        'Worker versioning in workflow progress APIs is disabled on this namespace.');
    }
  }

  deprecatedDeploymentApi(): never {
    throw new RpcError(status.UNIMPLEMENTED,
      'Deployments are deprecated and no longer supported, use Worker Deployments instead');
  }

  withWorkerVersioningDataApisEnabled(
    _request: { namespace?: string | null | undefined },
    _operation: () => Promise<unknown>,
    _rulesError = false,
  ): Promise<unknown> {
    throw new RpcError(status.UNIMPLEMENTED,
      'Deprecated Worker Versioning APIs are no longer supported; use Worker Deployment APIs instead.');
  }

  withWorkerVersioningRuleApisEnabled(
    _request: { namespace?: string | null | undefined },
    _operation: () => Promise<unknown>,
  ): Promise<unknown> {
    throw new RpcError(status.UNIMPLEMENTED,
      'Deprecated Worker Versioning APIs are no longer supported; use Worker Deployment APIs instead.');
  }

  workerDeploymentTargetFromValue(value: unknown, deploymentNameHint = ''): WorkerDeploymentTarget | undefined {
    if (value && typeof value === 'object') {
      const version: { deploymentName?: unknown; buildId?: unknown } = value;
      const deploymentName = String(version.deploymentName ?? deploymentNameHint);
      const buildId = String(version.buildId ?? '');
      return deploymentName && buildId ? { deploymentName, buildId } : undefined;
    }
    const legacy = String(value ?? '');
    if (!legacy) return undefined;
    if (deploymentNameHint && legacy.startsWith(`${deploymentNameHint}.`)) {
      const buildId = legacy.slice(deploymentNameHint.length + 1);
      return buildId ? { deploymentName: deploymentNameHint, buildId } : undefined;
    }
    const separator = legacy.lastIndexOf('.');
    if (separator > 0 && separator < legacy.length - 1) {
      return { deploymentName: legacy.slice(0, separator), buildId: legacy.slice(separator + 1) };
    }
    return deploymentNameHint ? { deploymentName: deploymentNameHint, buildId: legacy } : undefined;
  }

  /**
   * The version a stored override pins the workflow to, read as Temporal's GetOverridePinnedVersion does:
   * `pinned.version`, then the deprecated `pinnedVersion` string, then the deprecated `deployment` (series name and
   * build ID) of an override whose behavior is PINNED.
   */
  private overridePinnedTarget(override: VersioningOverrideMessage | null | undefined): WorkerDeploymentTarget | undefined {
    if (!override) return undefined;
    const legacyPinned = Number(override.behavior ?? 0) === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED;
    // A decoded override has '' for an unset pinnedVersion, so it is tested for emptiness rather than with `??`.
    return this.workerDeploymentTargetFromValue(
      override.pinned?.version ?? (override.pinnedVersion || (legacyPinned ? override.deployment : undefined)),
      String(override.deployment?.seriesName ?? ''),
    );
  }

  workerDeploymentVersionTargetFromOverride(value: unknown): WorkerDeploymentTarget | undefined {
    if (value == null) return undefined;
    if (typeof value !== 'object' || Array.isArray(value)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'versioningOverride must be an object');
    }
    const override: VersioningOverrideInput = value;
    const pinned = override.pinned;
    const oneTime = override.oneTime;

    if (oneTime != null || override.override === 'oneTime') {
      const target = this.workerDeploymentTargetFromValue(oneTime?.targetDeploymentVersion);
      if (!target) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'must provide target deployment version if override is one-time');
      }
      return target;
    }

    if (pinned != null || override.override === 'pinned') {
      const pinnedBehavior = temporal.api.workflow.v1.VersioningOverride.PinnedOverrideBehavior;
      const target = this.workerDeploymentTargetFromValue(pinned?.version);
      if (!target) throw new RpcError(status.INVALID_ARGUMENT, 'must provide version if override is pinned');
      if (Number(pinned?.behavior ?? 0) !== pinnedBehavior.PINNED_OVERRIDE_BEHAVIOR_PINNED) {
        throw new RpcError(status.INVALID_ARGUMENT, 'must specify pinned override behavior if override is pinned');
      }
      return target;
    }

    if (override.autoUpgrade !== undefined || override.override === 'autoUpgrade') {
      if (override.autoUpgrade !== true) {
        throw new RpcError(status.INVALID_ARGUMENT, 'auto-upgrade override must be true');
      }
      return undefined;
    }

    const versioningBehavior = temporal.api.enums.v1.VersioningBehavior;
    const behavior = Number(override.behavior ?? versioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED);
    if (behavior === versioningBehavior.VERSIONING_BEHAVIOR_PINNED) {
      const target = this.workerDeploymentTargetFromValue(
        override.deployment ?? override.pinnedVersion,
        String(override.deployment?.seriesName ?? override.deployment?.deploymentName ?? ''),
      );
      if (!target) {
        throw new RpcError(status.INVALID_ARGUMENT,
          "must provide deployment or pinned version if behavior is 'PINNED'");
      }
      return target;
    }
    if (behavior === versioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE) {
      if (override.deployment != null || override.pinnedVersion) {
        throw new RpcError(status.INVALID_ARGUMENT, "only provide deployment or pinned version if behavior is 'PINNED'");
      }
      return undefined;
    }
    if (behavior === versioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED) {
      throw new RpcError(status.INVALID_ARGUMENT, 'override behavior is required');
    }
    throw new RpcError(status.INVALID_ARGUMENT, `override behavior ${behavior} is not recognized`);
  }

  async workflowOptionsWithCurrentPinnedVersionAsync<Options extends Temporal.api.workflow.v1.IWorkflowExecutionOptions>(
    record: WorkflowRecord,
    options: Options,
  ): Promise<Options> {
    const override = options.versioningOverride;
    const pinned = override?.pinned;
    const pinnedBehavior = temporal.api.workflow.v1.VersioningOverride.PinnedOverrideBehavior.PINNED_OVERRIDE_BEHAVIOR_PINNED;
    if (!pinned || Number(pinned.behavior ?? 0) !== pinnedBehavior || pinned.version != null) return options;

    const history = await this.host.asyncStore.listHistory(this.host.key(record));
    const currentVersioningInfo = this.workflowExecutionVersioningInfo(
      history,
      record.versioningRevisionNumber,
      record,
    );
    if (Number(currentVersioningInfo.behavior) !== temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED ||
      !currentVersioningInfo.deploymentVersion) {
      throw new RpcError(status.FAILED_PRECONDITION,
        `must specify a specific pinned override version because workflow with id ${record.workflowId} is not yet pinned to any version`);
    }
    return {
      ...options,
      versioningOverride: {
        ...override,
        pinned: {
          ...pinned,
          version: currentVersioningInfo.deploymentVersion,
        },
      },
    };
  }

  async validateWorkerDeploymentVersionOverrideAsync(
    namespaceId: string,
    taskQueue: string,
    value: unknown,
  ): Promise<WorkerDeploymentVersionReactivationCandidate | undefined> {
    const target = this.workerDeploymentVersionTargetFromOverride(value);
    if (!target) return undefined;
    const record = await this.host.asyncStore.getWorkerDeploymentVersion(namespaceId, target.deploymentName, target.buildId);
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const pollers = record
      ? await this.host.asyncStore.listWorkerDeploymentPollers(namespaceId, target.deploymentName, target.buildId)
      : [];
    if (!record || !pollers.some(poller => poller.taskQueue === taskQueue && poller.taskQueueType === taskQueueType)) {
      throw new RpcError(status.FAILED_PRECONDITION,
        `Worker Deployment Version ${target.deploymentName}.${target.buildId} is not present in task queue ${taskQueue}`);
    }
    const [versionInfo, deployment] = await Promise.all([
      this.host.deployments.workerDeploymentVersionInfoAsync(record),
      this.host.asyncStore.getWorkerDeployment(namespaceId, target.deploymentName),
    ]);
    const versionStatus = Number(versionInfo.status ?? 0);
    const versionStatuses = temporal.api.enums.v1.WorkerDeploymentVersionStatus;
    const shouldReactivate = versionStatus !== versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT &&
      versionStatus !== versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING &&
      versionStatus !== versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING;
    const routing = workerDeploymentRoutingConfig({
      ...(deployment ? workerDeploymentInfoData(deployment) : {}),
      name: target.deploymentName,
    });
    const revisionNumber = Number(routing.revisionNumber ?? 0);
    return {
      record,
      revisionNumber: Number.isSafeInteger(revisionNumber) && revisionNumber >= 0 ? revisionNumber : 0,
      shouldReactivate,
    };
  }

  async reactivateWorkerDeploymentVersionAsync(
    candidate: WorkerDeploymentVersionReactivationCandidate | undefined,
  ): Promise<void> {
    if (!candidate?.shouldReactivate ||
      !this.host.workflowTaskCompletionPaginationConfigProvider.versionReactivationSignalsEnabled() ||
      !this.host.deployments.workerDeploymentVersionLifecycle) return;
    try {
      await this.host.deployments.workerDeploymentVersionLifecycle.reactivate(candidate.record, candidate.revisionNumber);
    } catch (error) {
      console.error(
        `Worker Deployment version reactivation failed for ${candidate.record.deploymentName}.${candidate.record.buildId}`,
        error,
      );
    }
  }

  private deploymentVersionPollsTaskQueue(
    namespaceId: string,
    target: WorkerDeploymentTarget,
    taskQueue: string,
    taskQueueType: number,
    transaction?: TaskStartTransactionContext,
  ): boolean {
    return (this.host.requiredTaskStartTransaction(transaction)).listWorkerDeploymentPollers(namespaceId, target.deploymentName, target.buildId)
      .some(poller => poller.taskQueue === taskQueue && poller.taskQueueType === taskQueueType);
  }


  private workerDeploymentTargetFromRouting(
    routingInfo: WorkerDeploymentRoutingInfo,
    workflowId: string,
    preferRampingVersion: boolean,
  ): WorkerDeploymentTarget | undefined {
    const latestCurrent = routingInfo.current;
    const latestRamping = routingInfo.ramping;
    if (preferRampingVersion && latestRamping?.target) return { ...latestRamping.target };
    if (latestRamping && latestRamping.percentage > 0) {
      const selection = farmHashFingerprint32(workflowId) / 0x1_0000_0000 * 100;
      if (selection <= latestRamping.percentage) return latestRamping.target ? { ...latestRamping.target } : undefined;
    }
    return latestCurrent?.target ? { ...latestCurrent.target } : undefined;
  }


  workflowVersioningState(history: readonly Uint8Array[]): {
    behavior: number;
    deploymentVersion?: WorkerDeploymentTarget;
    inheritedPinnedVersion?: WorkerDeploymentTarget;
    inheritedAutoUpgradeInfo?: Temporal.api.deployment.v1.IInheritedAutoUpgradeInfo;
    versioningOverride?: VersioningOverrideMessage;
    versioningOverrideEventId: number;
    lastCompletedEventId: number;
  } {
    const startedEvent = history.find(data => historyEventId(data) === 1);
    const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const inheritedPinnedVersion = this.workerDeploymentTargetFromValue(started?.inheritedPinnedVersion);
    const inheritedAutoUpgradeInfo = started?.inheritedAutoUpgradeInfo ?? undefined;
    let versioningOverride: VersioningOverrideMessage | null | undefined = started?.versioningOverride;
    let versioningOverrideEventId = startedEvent ? 1 : 0;
    let oneTimeOverrideTarget = this.workerDeploymentTargetFromValue(
      versioningOverride?.oneTime?.targetDeploymentVersion,
    );
    let completed: Uint8Array | undefined;
    for (const event of history) {
      const eventType = historyEventType(event);
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) {
        completed = event;
        if (oneTimeOverrideTarget && historyEventId(event) > versioningOverrideEventId) {
          const attributes = eventAttributes(event, 'workflowTaskCompletedEventAttributes');
          const completedVersion = this.workerDeploymentTargetFromValue(
            attributes?.deploymentVersion ?? attributes?.workerDeploymentVersion,
            String(attributes?.workerDeploymentName ?? ''),
          );
          if (completedVersion?.deploymentName === oneTimeOverrideTarget.deploymentName &&
            completedVersion.buildId === oneTimeOverrideTarget.buildId) {
            versioningOverride = undefined;
            oneTimeOverrideTarget = undefined;
          }
        }
      }
      if (eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) continue;
      const attrs = eventAttributes(event, 'workflowExecutionOptionsUpdatedEventAttributes');
      if (attrs?.unsetVersioningOverride) {
        versioningOverride = undefined;
        oneTimeOverrideTarget = undefined;
        versioningOverrideEventId = historyEventId(event);
      } else if (attrs?.versioningOverride) {
        versioningOverride = attrs.versioningOverride;
        oneTimeOverrideTarget = this.workerDeploymentTargetFromValue(
          versioningOverride.oneTime?.targetDeploymentVersion,
        );
        versioningOverrideEventId = historyEventId(event);
      }
    }
    const attrs = completed ? eventAttributes(completed, 'workflowTaskCompletedEventAttributes') : undefined;
    const completedVersion = this.workerDeploymentTargetFromValue(
      attrs?.deploymentVersion ?? attrs?.workerDeploymentVersion,
      String(attrs?.workerDeploymentName ?? ''),
    );
    const behavior = completed
      ? Number(attrs?.versioningBehavior ?? temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED)
      : inheritedPinnedVersion
        ? temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED
        : inheritedAutoUpgradeInfo
          ? temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE
          : temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED;
    const deploymentVersion = completed
      ? completedVersion
      : inheritedPinnedVersion ?? this.workerDeploymentTargetFromValue(inheritedAutoUpgradeInfo?.sourceDeploymentVersion);
    return {
      behavior,
      ...(deploymentVersion ? { deploymentVersion } : {}),
      ...(inheritedPinnedVersion ? { inheritedPinnedVersion } : {}),
      ...(inheritedAutoUpgradeInfo ? { inheritedAutoUpgradeInfo } : {}),
      ...(versioningOverride ? { versioningOverride } : {}),
      versioningOverrideEventId,
      lastCompletedEventId: completed ? historyEventId(completed) : 0,
    };
  }








  async deploymentVersionPollsTaskQueueAsync(
    namespaceId: string,
    target: WorkerDeploymentTarget,
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<boolean> {
    const pollers = await (transaction ?? this.host.asyncStore).listWorkerDeploymentPollers(namespaceId, target.deploymentName, target.buildId);
    return pollers.some(poller => poller.taskQueue === taskQueue && poller.taskQueueType === taskQueueType);
  }

  async deploymentHasTaskQueuePollerAsync(
    namespaceId: string,
    deploymentName: string,
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<boolean> {
    const store = transaction ?? this.host.asyncStore;
    const versions = await store.listWorkerDeploymentVersions(namespaceId, deploymentName);
    for (let offset = 0; offset < versions.length; offset += workerDeploymentPollerReadConcurrency) {
      const batch = versions.slice(offset, offset + workerDeploymentPollerReadConcurrency);
      const pollerLists = await Promise.all(batch.map(version =>
        store.listWorkerDeploymentPollers(namespaceId, deploymentName, version.buildId)));
      if (pollerLists.some(pollers => pollers.some(poller =>
        poller.taskQueue === taskQueue && poller.taskQueueType === taskQueueType))) return true;
    }
    return false;
  }

  async workerDeploymentRoutingInfoFromMatchingAsync(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<WorkerDeploymentRoutingInfo | undefined> {
    if (!this.host.matchingClient?.getTaskQueueUserData) return undefined;
    let userData: Uint8Array | undefined;
    try {
      userData = await this.host.matchingClient.getTaskQueueUserData(namespaceId, taskQueue, taskQueueType);
    } catch (error) {
      const code = error && typeof error === 'object' ? Number((error as { code?: unknown }).code) : undefined;
      if (code === status.UNAVAILABLE) return undefined;
      throw error;
    }
    if (!userData) return undefined;
    let projected = taskQueueDeploymentRoutingInfo(userData, taskQueueType);
    if (!projected) return undefined;
    if (this.host.matchingClient.syncWorkerDeploymentTaskQueueData) {
      try {
        if (await this.host.deployments.backfillWorkerDeploymentTaskQueueProjectionsAsync(namespaceId, taskQueue, taskQueueType)) {
          userData = await this.host.matchingClient.getTaskQueueUserData(namespaceId, taskQueue, taskQueueType);
          if (!userData) return undefined;
          projected = taskQueueDeploymentRoutingInfo(userData, taskQueueType);
          if (!projected) return undefined;
        }
      } catch (error) {
        const code = error && typeof error === 'object' ? Number((error as { code?: unknown }).code) : undefined;
        if (code === status.UNAVAILABLE) return undefined;
        throw error;
      }
    }
    const current = projected.current.reduce<WorkerDeploymentCurrentRoute | undefined>((latest, candidate) =>
      latestWorkerDeploymentRoute(latest, candidate), undefined);
    const ramping = projected.ramping.reduce<WorkerDeploymentRampingRoute | undefined>((latest, candidate) =>
      latestWorkerDeploymentRoute(latest, {
        ...candidate,
        percentage: Number(candidate.percentage ?? 0),
      }), undefined);
    return { current, ramping };
  }

  private async targetDeploymentVersionForTaskQueueAsync(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workflowId: string,
    preferRampingVersion = false,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<WorkerDeploymentTarget | undefined> {
    const store = transaction ?? this.host.asyncStore;
    const cacheTTL = this.host.workflowTaskCompletionPaginationConfigProvider.routingInfoCacheTTL();
    const cacheMaxSize = this.host.workflowTaskCompletionPaginationConfigProvider.routingInfoCacheMaxSize();
    const cacheLookup = await this.host.workerDeploymentRoutingInfoCache.getOrLoad(
      namespaceId, taskQueue, taskQueueType, cacheTTL, cacheMaxSize,
      async () => {
        const projected = await this.workerDeploymentRoutingInfoFromMatchingAsync(
          namespaceId, taskQueue, taskQueueType,
        );
        if (projected) return projected;
        const deploymentCount = await store.countWorkerDeployments(namespaceId);
        const result: WorkerDeploymentRoutingInfo = { current: undefined, ramping: undefined };
        let listed = 0;
        let cursor: WorkerDeploymentListCursor | undefined;
        while (listed < deploymentCount) {
          const pageSize = Math.min(1000, deploymentCount - listed);
          const page = await store.listWorkerDeploymentsPage(namespaceId, pageSize, cursor);
          for (const deployment of page.records) {
            const info = workerDeploymentInfoData(deployment);
            const routing = workerDeploymentRoutingConfig({ ...info, name: deployment.name });
            const currentBuildId = String(routing.currentDeploymentVersion?.buildId ?? '');
            const rampingBuildId = String(routing.rampingDeploymentVersion?.buildId ?? '');
            const rampingPercentage = Math.max(0, Math.min(100, Number(routing.rampingVersionPercentage ?? 0)));
            let deploymentPollsTaskQueue: Promise<boolean> | undefined;
            const hasDeploymentPoller = (): Promise<boolean> => deploymentPollsTaskQueue ??=
              this.deploymentHasTaskQueuePollerAsync(namespaceId, deployment.name, taskQueue, taskQueueType, store);
            const currentTarget = currentBuildId ? { deploymentName: deployment.name, buildId: currentBuildId } : undefined;
            if (currentTarget
              ? await this.deploymentVersionPollsTaskQueueAsync(namespaceId, currentTarget, taskQueue, taskQueueType, store)
              : await hasDeploymentPoller()) {
              result.current = latestWorkerDeploymentRoute(result.current, {
                deploymentName: deployment.name,
                ...(currentTarget ? { target: currentTarget } : {}),
                changedAt: timestampMilliseconds(routing.currentVersionChangedTime),
              });
            }
            const rampingTarget = rampingBuildId ? { deploymentName: deployment.name, buildId: rampingBuildId } : undefined;
            if (rampingTarget
              ? await this.deploymentVersionPollsTaskQueueAsync(namespaceId, rampingTarget, taskQueue, taskQueueType, store)
              : await hasDeploymentPoller()) {
              result.ramping = latestWorkerDeploymentRoute(result.ramping, {
                deploymentName: deployment.name,
                ...(rampingTarget ? { target: rampingTarget } : {}),
                changedAt: timestampMilliseconds(routing.rampingVersionPercentageChangedTime),
                percentage: rampingPercentage,
              });
            }
          }
          listed += page.records.length;
          if (!page.hasMore || listed >= deploymentCount) break;
          if (!page.nextCursor) throw new Error('Worker Deployment page cursor is missing');
          cursor = page.nextCursor;
        }
        return result;
      },
    );
    this.host.prometheusMetrics?.recordWorkerDeploymentRoutingCacheRequest(cacheLookup.cacheHit ? 'hit' : 'miss');
    const routingInfo = cacheLookup.value;
    return this.workerDeploymentTargetFromRouting(routingInfo, workflowId, preferRampingVersion);
  }

  async workflowDeploymentTargetAsync(
    namespaceId: string,
    workflow: WorkflowRecord,
    history: readonly Uint8Array[],
    taskKind: NewTask['kind'],
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<WorkerDeploymentTarget | undefined> {
    const state = this.workflowVersioningState(history);
    const override = state.versioningOverride;
    const pinnedOverride = this.overridePinnedTarget(override);
    const overrideName = String(override?.override ?? '');
    const legacyBehavior = Number(override?.behavior ?? 0);
    if (pinnedOverride && (overrideName === 'pinned' || override?.pinned || legacyBehavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED)) {
      return pinnedOverride;
    }
    if (workflow.versioningTransitionActive) return workflow.versioningTransitionTarget ?? undefined;
    const oneTime = this.workerDeploymentTargetFromValue(override?.oneTime?.targetDeploymentVersion);
    if (oneTime && taskKind === 'workflow') return oneTime;
    if (overrideName === 'autoUpgrade' || override?.autoUpgrade === true || legacyBehavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE) {
      return this.targetDeploymentVersionForTaskQueueAsync(namespaceId, taskQueue, taskQueueType, workflow.workflowId, false, transaction);
    }
    if (state.inheritedPinnedVersion && state.lastCompletedEventId === 0) return state.inheritedPinnedVersion;
    if (state.behavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED) {
      return state.deploymentVersion;
    }
    if (state.behavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE || state.lastCompletedEventId === 0) {
      const useRampingVersion = taskKind === 'workflow' && state.lastCompletedEventId === 0 &&
        Number(state.inheritedAutoUpgradeInfo?.continueAsNewInitialVersioningBehavior ?? 0) ===
          temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_USE_RAMPING_VERSION;
      return this.targetDeploymentVersionForTaskQueueAsync(namespaceId, taskQueue, taskQueueType, workflow.workflowId, useRampingVersion, transaction);
    }
    return undefined;
  }

  async canWorkerLeaseTaskAsync(
    namespaceId: string,
    task: LeasedTask,
    workflow: WorkflowRecord,
    deploymentOptions: WorkerDeploymentOptions | null | undefined,
    buildIdCapabilities: ApiRequest<WorkerVersionCapabilities> | null | undefined,
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
    candidateHistory?: readonly Uint8Array[],
  ): Promise<boolean> {
    const mode = Number(deploymentOptions?.workerVersioningMode ?? temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_UNVERSIONED);
    const workflowHistory = transaction
      ? await this.host.taskStartTransactionHistoryView(transaction, workflow)
      : candidateHistory ?? await this.host.asyncStore.listHistory(workflow);
    const legacyTarget = await this.legacyBuildIdForTaskAsync(
      namespaceId, task, workflow, workflowHistory, taskQueue, taskQueueType, transaction,
    );
    if (mode === temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED) {
      if (buildIdCapabilities?.useVersioning) return false;
      const isStandaloneActivity = workflow.workflowType === standaloneActivityWorkflowType;
      let deploymentTarget = isStandaloneActivity
        ? await this.targetDeploymentVersionForTaskQueueAsync(namespaceId, taskQueue, taskQueueType, workflow.workflowId, false, transaction)
        : await this.workflowDeploymentTargetAsync(namespaceId, workflow, workflowHistory, task.kind, workflow.taskQueue,
          temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, transaction);
      if (task.kind === 'activity' && deploymentTarget && !await this.deploymentVersionPollsTaskQueueAsync(
        namespaceId, deploymentTarget, taskQueue, taskQueueType, transaction,
      )) {
        deploymentTarget = await this.targetDeploymentVersionForTaskQueueAsync(namespaceId, taskQueue, taskQueueType, workflow.workflowId, false, transaction);
      }
      return Boolean(deploymentTarget && deploymentTarget.deploymentName === deploymentOptions?.deploymentName &&
        deploymentTarget.buildId === deploymentOptions?.buildId);
    }
    if (buildIdCapabilities?.useVersioning) {
      if (mode !== temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_UNVERSIONED) return false;
      const workerBuildId = String(buildIdCapabilities.buildId ?? '');
      return Boolean(workerBuildId && legacyTarget.buildId && await this.legacyBuildIdCanReceiveTaskAsync(
        namespaceId, legacyTarget.taskQueue, legacyTarget.buildId, workerBuildId, transaction,
      ));
    }
    if (legacyTarget.buildId) return false;
    const isStandaloneActivity = workflow.workflowType === standaloneActivityWorkflowType;
    let target = isStandaloneActivity
      ? await this.targetDeploymentVersionForTaskQueueAsync(namespaceId, taskQueue, taskQueueType, workflow.workflowId, false, transaction)
      : await this.workflowDeploymentTargetAsync(namespaceId, workflow, workflowHistory, task.kind, workflow.taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, transaction);
    if (task.kind === 'activity' && target && !await this.deploymentVersionPollsTaskQueueAsync(
      namespaceId, target, taskQueue, taskQueueType, transaction,
    )) {
      target = await this.targetDeploymentVersionForTaskQueueAsync(namespaceId, taskQueue, taskQueueType, workflow.workflowId, false, transaction);
    }
    return target === undefined;
  }

  private async legacyBuildIdForTaskAsync(
    namespaceId: string,
    task: LeasedTask,
    workflow: WorkflowRecord,
    history: readonly Uint8Array[],
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<{ buildId: string; taskQueue: string }> {
    const scheduledActivity = task.kind === 'activity'
      ? history.find(event => historyEventId(event) === task.scheduledEventId)
      : undefined;
    const activityAttributes = scheduledActivity
      ? eventAttributes(scheduledActivity, 'activityTaskScheduledEventAttributes')
      : undefined;
    const inheritsWorkflowBuildId = task.kind !== 'activity' || Boolean(activityAttributes?.useWorkflowBuildId);
    const assignmentQueue = inheritsWorkflowBuildId ? workflow.taskQueue : taskQueue;
    const assignedBuildId = inheritsWorkflowBuildId
      ? await this.workflowAssignedBuildIdAsync(namespaceId, workflow.taskQueue, history, transaction)
      : '';
    const target = assignedBuildId || await this.assignmentRuleBuildIdAsync(namespaceId, assignmentQueue, workflow.runId, transaction);
    return { buildId: target, taskQueue: assignmentQueue };
  }

  async workflowAssignedBuildIdAsync(
    namespaceId: string,
    taskQueue: string,
    history: readonly Uint8Array[],
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<string> {
    const completed = history.find(event => historyEventType(event) === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED);
    if (!completed) return '';
    const attributes = eventAttributes(completed, 'workflowTaskCompletedEventAttributes');
    const stamp = attributes?.workerVersion as Record<string, unknown> | undefined;
    const stampedBuildId = String(stamp?.buildId ?? '');
    if (stampedBuildId && stamp?.useVersioning) return stampedBuildId;
    const legacyBuildId = String(attributes?.binaryChecksum ?? '');
    if (!legacyBuildId) return '';
    return (await (transaction ?? this.host.asyncStore).hasWorkerBuildIdPoller(namespaceId, taskQueue, legacyBuildId))
      ? legacyBuildId : '';
  }

  async assignmentRuleBuildIdAsync(
    namespaceId: string,
    taskQueue: string,
    runId: string,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<string> {
    const store = transaction ?? this.host.asyncStore;
    const rules = (await store.getWorkerVersioningRules(namespaceId, taskQueue)).assignmentRules;
    for (const entry of rules) {
      const rule = entry.rule as Record<string, unknown> | undefined;
      if (!rule) continue;
      const targetBuildId = String(rule.targetBuildId ?? '');
      if (!targetBuildId) continue;
      const ramp = rule.percentageRamp as Record<string, unknown> | undefined;
      if (ramp) {
        const percentage = Math.max(0, Math.min(100, Number(ramp.rampPercentage ?? 0)));
        const selection = farmHashFingerprint32(runId) / 0x1_0000_0000 * 100;
        if (selection >= percentage) continue;
      }
      return targetBuildId;
    }
    return (await store.getWorkerBuildIdCompatibility(namespaceId, taskQueue))[0]?.[0] ?? '';
  }

  private async redirectedBuildIdAsync(
    namespaceId: string,
    taskQueue: string,
    buildId: string,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<string> {
    const rules = (await (transaction ?? this.host.asyncStore).getWorkerVersioningRules(namespaceId, taskQueue)).compatibleRedirectRules;
    const redirects = new Map(rules.map(entry => {
      const rule = entry.rule as Record<string, unknown> | undefined;
      return [String(rule?.sourceBuildId ?? ''), String(rule?.targetBuildId ?? '')] as const;
    }));
    const visited = new Set<string>();
    let current = buildId;
    while (redirects.has(current) && !visited.has(current)) {
      visited.add(current);
      current = redirects.get(current)!;
    }
    return current;
  }

  async legacyBuildIdCanReceiveTaskAsync(
    namespaceId: string,
    taskQueue: string,
    assignedBuildId: string,
    workerBuildId: string,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<boolean> {
    const store = transaction ?? this.host.asyncStore;
    const redirectedBuildId = await this.redirectedBuildIdAsync(namespaceId, taskQueue, assignedBuildId, transaction);
    if (redirectedBuildId !== assignedBuildId) return redirectedBuildId === workerBuildId;
    if (assignedBuildId === workerBuildId) return true;
    const sets = await store.getWorkerBuildIdCompatibility(namespaceId, taskQueue);
    const assignedSet = sets.find(set => set.includes(assignedBuildId));
    return Boolean(assignedSet?.includes(workerBuildId));
  }

  workflowExecutionVersioningInfo(
    history: readonly Uint8Array[],
    revisionNumber = 0,
    workflow?: WorkflowRecord,
  ): WorkflowExecutionVersioningInfo {
    const state = this.workflowVersioningState(history);
    const override = state.versioningOverride;
    const pinnedOverride = this.overridePinnedTarget(override);
    const legacyBehavior = Number(override?.behavior ?? 0);
    const behavior = pinnedOverride
      ? temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED
      : workflow?.versioningTransitionActive
        ? temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE
        : (override?.override === 'autoUpgrade' || override?.autoUpgrade === true ||
          legacyBehavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE)
          ? temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE
          : state.behavior;
    const deploymentVersion = pinnedOverride ?? (workflow?.versioningTransitionActive
      ? workflow.versioningTransitionTarget ?? undefined
      : state.deploymentVersion);
    return {
      behavior,
      ...(deploymentVersion ? {
        deploymentVersion,
        version: workerDeploymentVersionString(deploymentVersion.deploymentName, deploymentVersion.buildId),
        deployment: { deploymentName: deploymentVersion.deploymentName, buildId: deploymentVersion.buildId },
      } : {}),
      ...(workflow?.versioningTransitionActive ? {
        versionTransition: workflow.versioningTransitionTarget
          ? { deploymentVersion: workflow.versioningTransitionTarget }
          : {},
      } : {}),
      ...(override ? { versioningOverride: override } : {}),
      revisionNumber: Math.max(0, Math.trunc(Number(revisionNumber) || 0)),
      continueAsNewInitialVersioningBehavior: Number(
        state.inheritedAutoUpgradeInfo?.continueAsNewInitialVersioningBehavior ??
          temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED,
      ),
    };
  }

  workflowVersioningInheritance(
    sourceWorkflow: WorkflowRecord,
    history: readonly Uint8Array[],
    taskQueue: string,
    transition: 'child' | 'continue-as-new' | 'retry' | 'cron',
    initialVersioningBehavior = temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED,
    targetNamespaceId = sourceWorkflow.namespaceId,
  ): {
    versioningOverride?: VersioningOverrideMessage;
    inheritedPinnedVersion?: WorkerDeploymentTarget;
    inheritedAutoUpgradeInfo?: InheritedAutoUpgradeInfo;
    versioningRevisionNumber: number;
  } {
    const namespaceId = sourceWorkflow.namespaceId;
    const startedEvent = history.find(data => historyEventId(data) === 1);
    const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
    const state = this.workflowVersioningState(history);
    const versioningInfo = this.workflowExecutionVersioningInfo(
      history, sourceWorkflow.versioningRevisionNumber, sourceWorkflow,
    );
    const override = versioningInfo.versioningOverride;
    const overrideTarget = this.workerDeploymentTargetFromValue(override?.oneTime?.targetDeploymentVersion) ??
      this.overridePinnedTarget(override);
    const isPinnedOverride = Boolean(overrideTarget && (
      override?.override === 'pinned' || override?.pinned ||
      Number(override?.behavior ?? 0) === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED
    ));
    const isOneTimeOverride = Boolean(overrideTarget && (override?.oneTime || override?.override === 'oneTime'));
    const deploymentVersion = this.workerDeploymentTargetFromValue(versioningInfo.deploymentVersion);
    const behavior = Number(versioningInfo.behavior ?? temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED);
    const workflowTaskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const queueMatchesVersion = (target: WorkerDeploymentTarget | undefined): target is WorkerDeploymentTarget => Boolean(
      target && this.deploymentVersionPollsTaskQueue(namespaceId, target, taskQueue, workflowTaskQueueType),
    );
    const autoUpgradeInfo = (
      sourceDeploymentVersion: WorkerDeploymentTarget | undefined,
      continueAsNewInitialVersioningBehavior: number,
      revisionNumber?: number,
    ): InheritedAutoUpgradeInfo => {
      const sourceDeploymentRevisionNumber = sourceDeploymentVersion
        ? revisionNumber ?? (sourceWorkflow.versioningRevisionNumber ||
          this.workerDeploymentRevisionNumber(namespaceId, sourceDeploymentVersion))
        : 0;
      return {
        ...(sourceDeploymentVersion ? { sourceDeploymentVersion } : {}),
        sourceDeploymentRevisionNumber,
        continueAsNewInitialVersioningBehavior,
      };
    };
    const inherited: {
      versioningOverride?: VersioningOverrideMessage;
      inheritedPinnedVersion?: WorkerDeploymentTarget;
      inheritedAutoUpgradeInfo?: InheritedAutoUpgradeInfo;
      versioningRevisionNumber: number;
    } = { versioningRevisionNumber: 0 };

    if (transition === 'child' && targetNamespaceId !== namespaceId) return inherited;

    if (transition === 'cron') {
      if (isPinnedOverride && override) inherited.versioningOverride = override;
      return inherited;
    }

    const inheritsTargetedOverride = isPinnedOverride || (transition === 'child' && isOneTimeOverride);
    const childTaskQueueMatchesSource = taskQueue === String(started?.taskQueue?.name ?? sourceWorkflow.taskQueue);
    const overrideTaskQueueMatches = transition === 'child'
      ? childTaskQueueMatchesSource || queueMatchesVersion(overrideTarget)
      : queueMatchesVersion(overrideTarget);
    if (inheritsTargetedOverride && override && (transition === 'retry' || overrideTaskQueueMatches)) {
      inherited.versioningOverride = override;
    }

    if (transition === 'retry') {
      if (behavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED && state.inheritedPinnedVersion) {
        inherited.inheritedPinnedVersion = deploymentVersion ?? state.inheritedPinnedVersion;
      } else if (
        behavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE &&
        started?.inheritedAutoUpgradeInfo && deploymentVersion
      ) {
        const startedAutoUpgradeInfo = started.inheritedAutoUpgradeInfo;
        const revisionNumber = sourceWorkflow.versioningRevisionNumber ||
          this.workerDeploymentRevisionNumber(namespaceId, deploymentVersion);
        inherited.inheritedAutoUpgradeInfo = autoUpgradeInfo(
          deploymentVersion,
          Number(startedAutoUpgradeInfo.continueAsNewInitialVersioningBehavior ?? 0),
          revisionNumber,
        );
        inherited.versioningRevisionNumber = revisionNumber;
      }
      return inherited;
    }

    if (transition === 'continue-as-new' && (
      initialVersioningBehavior === temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_AUTO_UPGRADE ||
      initialVersioningBehavior === temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_USE_RAMPING_VERSION
    )) {
      inherited.inheritedAutoUpgradeInfo = autoUpgradeInfo(deploymentVersion, initialVersioningBehavior);
      inherited.versioningRevisionNumber = inherited.inheritedAutoUpgradeInfo.sourceDeploymentRevisionNumber;
      return inherited;
    }

    if (isPinnedOverride) return inherited;
    if (!queueMatchesVersion(deploymentVersion)) return inherited;
    if (behavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED) {
      inherited.inheritedPinnedVersion = deploymentVersion;
    } else if (behavior === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE) {
      inherited.inheritedAutoUpgradeInfo = autoUpgradeInfo(
        deploymentVersion,
        temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED,
      );
      inherited.versioningRevisionNumber = inherited.inheritedAutoUpgradeInfo.sourceDeploymentRevisionNumber;
    }
    return inherited;
  }

  private workerDeploymentRevisionNumber(
    namespaceId: string,
    target: WorkerDeploymentTarget,
    transaction?: TaskStartTransactionContext,
  ): number {
    const deployment = (this.host.requiredTaskStartTransaction(transaction)).getWorkerDeployment(namespaceId, target.deploymentName);
    if (!deployment) return 0;
    const routing = workerDeploymentRoutingConfig({ ...workerDeploymentInfoData(deployment), name: deployment.name });
    const revisionNumber = Number(routing.revisionNumber ?? 0);
    return Number.isSafeInteger(revisionNumber) && revisionNumber >= 0 ? revisionNumber : 0;
  }



  private async workerDeploymentRevisionNumberAsync(
    namespaceId: string,
    target: WorkerDeploymentTarget,
    transaction: AsyncTaskStartTransactionContext,
  ): Promise<number> {
    const deployment = await transaction.getWorkerDeployment(namespaceId, target.deploymentName);
    if (!deployment) return 0;
    const routing = workerDeploymentRoutingConfig({ ...workerDeploymentInfoData(deployment), name: deployment.name });
    const revisionNumber = Number(routing.revisionNumber ?? 0);
    return Number.isSafeInteger(revisionNumber) && revisionNumber >= 0 ? revisionNumber : 0;
  }

  async workflowTaskDispatchRevisionNumberAsync(
    namespaceId: string,
    workflow: WorkflowRecord,
    deploymentOptions: WorkerDeploymentOptions | null | undefined,
    pollerTaskQueue: string,
    transaction: AsyncTaskStartTransactionContext,
  ): Promise<number> {
    const executionRevisionNumber = Number(workflow.versioningRevisionNumber ?? 0);
    if (Number(deploymentOptions?.workerVersioningMode ?? 0) !==
      temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED) return executionRevisionNumber;
    if (workflow.stickyTaskQueue && pollerTaskQueue === workflow.stickyTaskQueue) return executionRevisionNumber;
    const history = await this.host.taskStartTransactionHistoryView(transaction, workflow);
    const versioningInfo = this.workflowExecutionVersioningInfo(history, workflow.versioningRevisionNumber);
    if (Number(versioningInfo.behavior) === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED) {
      return executionRevisionNumber;
    }
    const target = await this.workflowDeploymentTargetAsync(
      namespaceId,
      workflow,
      history,
      'workflow',
      workflow.taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      transaction,
    );
    if (!target || target.deploymentName !== String(deploymentOptions?.deploymentName ?? '') ||
      target.buildId !== String(deploymentOptions?.buildId ?? '')) return executionRevisionNumber;
    const currentVersion = this.workerDeploymentTargetFromValue(versioningInfo.deploymentVersion);
    if (currentVersion?.deploymentName === target.deploymentName && currentVersion.buildId === target.buildId) {
      return executionRevisionNumber;
    }
    return this.workerDeploymentRevisionNumberAsync(namespaceId, target, transaction);
  }

  async workflowTaskDispatchVersioningTransitionAsync(
    namespaceId: string,
    workflow: WorkflowRecord,
    deploymentOptions: WorkerDeploymentOptions | null | undefined,
    transaction: AsyncTaskStartTransactionContext,
  ): Promise<WorkflowVersioningTransitionUpdate | undefined> {
    const history = await this.host.taskStartTransactionHistoryView(transaction, workflow);
    const versioningInfo = this.workflowExecutionVersioningInfo(history, workflow.versioningRevisionNumber, workflow);
    if (Number(versioningInfo.behavior) !==
      temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE) return undefined;
    const target = await this.workflowDeploymentTargetAsync(
      namespaceId,
      workflow,
      history,
      'workflow',
      workflow.taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      transaction,
    );
    const workerMode = Number(deploymentOptions?.workerVersioningMode ??
      temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_UNVERSIONED);
    const workerTarget = workerMode === temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED
      ? this.workerDeploymentTargetFromValue({
        deploymentName: deploymentOptions?.deploymentName,
        buildId: deploymentOptions?.buildId,
      })
      : undefined;
    if (target
      ? !workerTarget || !this.sameWorkerDeploymentTarget(target, workerTarget)
      : workerMode !== temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_UNVERSIONED) {
      return undefined;
    }
    const currentTarget = this.workflowVersioningState(history).deploymentVersion;
    if (this.sameWorkerDeploymentTarget(currentTarget, target)) return undefined;
    if (workflow.versioningTransitionActive &&
      this.sameWorkerDeploymentTarget(workflow.versioningTransitionTarget ?? undefined, target)) return undefined;
    return { active: true, target: target ?? null };
  }

  sameWorkerDeploymentTarget(
    left: WorkerDeploymentTarget | undefined,
    right: WorkerDeploymentTarget | undefined,
  ): boolean {
    return left?.deploymentName === right?.deploymentName && left?.buildId === right?.buildId;
  }
}
