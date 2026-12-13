import { temporal } from '../temporal-proto.js';
import type { ChasmExecutionKey, WorkerDeploymentVersionRecord } from '../domain.js';
import type { NativeAsyncEventStore, WorkerDeploymentListCursor } from '../persistence/store.js';
import { ChasmConcurrentUpdateError, ChasmEngine } from '../chasm/engine.js';
import {
  fullyQualifiedName,
  type ChasmComponentResult,
  type ChasmTaskContext,
  type ChasmTransitionContext,
  ChasmRegistry,
} from '../chasm/index.js';

const lifecycleLibrary = 'worker_deployment';
const lifecycleComponent = 'version_lifecycle';
const drainageCheckTask = 'check_version_drainage';
const drainageVisibilityGraceMs = 3 * 60_000;
const drainageRefreshIntervalMs = 3 * 60_000;
const namespaceNameCacheMaxSize = 10_000;

export interface WorkerDeploymentVersionDrainageIntervals {
  drainageVisibilityGraceMs: number;
  drainageRefreshIntervalMs: number;
}

export interface WorkerDeploymentVersionLifecycleState {
  status: number;
  drainageInfo?: Record<string, unknown>;
  routingRevision: number;
  highestReactivationRevision: number;
  drainageVisibilityGraceMs?: number;
  drainageRefreshIntervalMs?: number;
  scheduledTransitionCount?: number;
  lastCompletedDrainageTaskId?: string;
}

type LifecycleEvent =
  | {
      type: 'routing-updated'; status: number; drainageInfo?: Record<string, unknown>; routingRevision: number;
      drainageVisibilityGraceMs?: number; drainageRefreshIntervalMs?: number;
    }
  | {
      type: 'reactivate'; revisionNumber: number;
      drainageVisibilityGraceMs?: number; drainageRefreshIntervalMs?: number;
    }
  | {
      type: 'drainage-checked'; taskId: string; workRemains: boolean;
      drainageVisibilityGraceMs?: number; drainageRefreshIntervalMs?: number;
    };

function timestamp(now: number): { seconds: number; nanos: number } {
  const seconds = Math.floor(now / 1_000);
  return { seconds, nanos: (now - seconds * 1_000) * 1_000_000 };
}

function timestampMilliseconds(value: unknown): number | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const timestampValue = value as { seconds?: unknown; nanos?: unknown };
  const seconds = Number(timestampValue.seconds ?? 0);
  const nanos = Number(timestampValue.nanos ?? 0);
  if (!Number.isSafeInteger(seconds) || !Number.isSafeInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
    return undefined;
  }
  const milliseconds = seconds * 1_000 + Math.floor(nanos / 1_000_000);
  return Number.isSafeInteger(milliseconds) ? milliseconds : undefined;
}

function versionBusinessId(deploymentName: string, buildId: string): string {
  return `worker-deployment-version:${JSON.stringify([deploymentName, buildId])}`;
}

function statusValues(): typeof temporal.api.enums.v1.WorkerDeploymentVersionStatus {
  return temporal.api.enums.v1.WorkerDeploymentVersionStatus;
}

function drainageValues(): typeof temporal.api.enums.v1.VersionDrainageStatus {
  return temporal.api.enums.v1.VersionDrainageStatus;
}

function decodeInfo(record: WorkerDeploymentVersionRecord): Record<string, any> {
  return temporal.api.deployment.v1.WorkerDeploymentVersionInfo.decode(record.infoData) as Record<string, any>;
}

function initialState(input: Record<string, unknown>): WorkerDeploymentVersionLifecycleState {
  const status = statusValues();
  const storedStatus = Number(input.status ?? status.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE);
  return {
    status: storedStatus === status.WORKER_DEPLOYMENT_VERSION_STATUS_UNSPECIFIED ||
      storedStatus === status.WORKER_DEPLOYMENT_VERSION_STATUS_CREATED
      ? status.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE
      : storedStatus,
    routingRevision: Number(input.routingRevision ?? 0),
    drainageVisibilityGraceMs: durationOrDefault(input.drainageVisibilityGraceMs, drainageVisibilityGraceMs),
    drainageRefreshIntervalMs: durationOrDefault(input.drainageRefreshIntervalMs, drainageRefreshIntervalMs),
    ...(input.drainageInfo && typeof input.drainageInfo === 'object' && !Array.isArray(input.drainageInfo)
      ? { drainageInfo: { ...input.drainageInfo as Record<string, unknown> } } : {}),
    highestReactivationRevision: -1,
  };
}

function durationOrDefault(value: unknown, fallback: number): number {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : fallback;
}

function drainageIntervalsForState(
  state: WorkerDeploymentVersionLifecycleState,
): WorkerDeploymentVersionDrainageIntervals {
  return {
    drainageVisibilityGraceMs: durationOrDefault(state.drainageVisibilityGraceMs, drainageVisibilityGraceMs),
    drainageRefreshIntervalMs: durationOrDefault(state.drainageRefreshIntervalMs, drainageRefreshIntervalMs),
  };
}

function sameTimestamp(left: unknown, right: unknown): boolean {
  if (!left || typeof left !== 'object' || !right || typeof right !== 'object') return false;
  const leftTimestamp = left as { seconds?: unknown; nanos?: unknown };
  const rightTimestamp = right as { seconds?: unknown; nanos?: unknown };
  return Number(leftTimestamp.seconds ?? 0) === Number(rightTimestamp.seconds ?? 0) &&
    Number(leftTimestamp.nanos ?? 0) === Number(rightTimestamp.nanos ?? 0);
}

function scheduledDrainageTask(context: ChasmTransitionContext, scheduledTime: number) {
  return {
    type: drainageCheckTask,
    scheduledTime,
    data: new TextEncoder().encode(JSON.stringify({ transitionCount: context.transitionCount })),
    dataEncoding: 'json/plain',
  };
}

function isStatusEligibleForReactivation(status: number): boolean {
  const values = statusValues();
  return status === values.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED ||
    status === values.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE;
}

export class WorkerDeploymentVersionLifecycleService {
  private readonly archetypeId: number;
  private readonly namespaceNamesById = new Map<string, string>();

  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly engine: ChasmEngine,
    registry: ChasmRegistry,
    private readonly hasOutstandingWorkflows: (
      namespaceId: string,
      deploymentName: string,
      buildId: string,
    ) => Promise<boolean>,
    private readonly clusterName = process.env.TEMPORAL_CLUSTER_NAME ?? 'typescript',
    private readonly drainageIntervalsForNamespace: (
      namespaceName: string,
    ) => WorkerDeploymentVersionDrainageIntervals = () => ({
      drainageVisibilityGraceMs,
      drainageRefreshIntervalMs,
    }),
  ) {
    registry.registerLibrary({
      name: lifecycleLibrary,
      components: [{
        name: lifecycleComponent,
        initialize: (record, context) => {
          const state = initialState(record as Record<string, unknown>);
          const drainageTime = timestampMilliseconds(state.drainageInfo?.lastChangedTime);
          return {
            state: {
              ...state,
              ...(state.status === statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
                ? { scheduledTransitionCount: context.transitionCount } : {}),
            },
            ...(state.status === statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
              ? {
                  tasks: [scheduledDrainageTask(
                    context,
                    (drainageTime ?? context.now) + drainageIntervalsForState(state).drainageVisibilityGraceMs,
                  )],
                } : {}),
          };
        },
        transition: (state, event, context) => this.transition(
          state as WorkerDeploymentVersionLifecycleState,
          event as LifecycleEvent,
          context,
        ),
        refreshTasks: (state, context) => {
          const current = state as WorkerDeploymentVersionLifecycleState;
          const nextState = { ...current, scheduledTransitionCount: context.transitionCount };
          if (current.status !== statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING) {
            return { state: nextState };
          }
          const drainageTime = current.lastCompletedDrainageTaskId
            ? timestampMilliseconds(current.drainageInfo?.lastCheckedTime)
            : timestampMilliseconds(current.drainageInfo?.lastChangedTime);
          const intervals = drainageIntervalsForState(current);
          const delay = current.lastCompletedDrainageTaskId
            ? intervals.drainageRefreshIntervalMs : intervals.drainageVisibilityGraceMs;
          return {
            state: nextState,
            tasks: [scheduledDrainageTask(context, (drainageTime ?? context.now) + delay)],
          };
        },
      }],
      tasks: [{
        name: drainageCheckTask,
        kind: 'side-effect',
        validate: context => {
          const state = context.state as WorkerDeploymentVersionLifecycleState;
          return state.status === statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING &&
            state.lastCompletedDrainageTaskId !== context.task.id &&
            context.task.transitionCount === (state.scheduledTransitionCount ?? context.task.transitionCount);
        },
        executeSideEffect: context => this.checkDrainage(context as ChasmTaskContext<WorkerDeploymentVersionLifecycleState>),
      }],
    });
    const component = registry.componentByName(fullyQualifiedName(lifecycleLibrary, lifecycleComponent));
    const task = registry.taskByName(fullyQualifiedName(lifecycleLibrary, drainageCheckTask));
    if (!component || !task) throw new Error('Worker Deployment version lifecycle CHASM definitions were not registered');
    this.archetypeId = component.archetypeId;
  }

  async observeVersion(record: WorkerDeploymentVersionRecord, routingRevision = 0): Promise<void> {
    const info = decodeInfo(record);
    const status = Number(info.status ?? statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE);
    await this.reconcileRoutingState(record, status, info.drainageInfo as Record<string, unknown> | undefined, routingRevision);
  }

  async stateFor(record: WorkerDeploymentVersionRecord): Promise<WorkerDeploymentVersionLifecycleState | undefined> {
    const execution = await this.currentExecution(record);
    if (!execution) return undefined;
    return this.engine.readComponent<WorkerDeploymentVersionLifecycleState>(execution);
  }

  async updateRoutingState(
    record: WorkerDeploymentVersionRecord,
    nextStatus: number,
    drainageInfo?: Record<string, unknown>,
    routingRevision = 0,
  ): Promise<void> {
    await this.reconcileRoutingState(record, nextStatus, drainageInfo, routingRevision);
  }

  async reconcileRoutingState(
    record: WorkerDeploymentVersionRecord,
    nextStatus: number,
    drainageInfo: Record<string, unknown> | undefined,
    routingRevision: number,
  ): Promise<void> {
    if (!Number.isSafeInteger(routingRevision) || routingRevision < 0) {
      throw new Error('Worker Deployment routing revision must be a non-negative safe integer');
    }
    const namespace = await this.store.getNamespaceById(record.namespaceId);
    if (namespace?.isGlobalNamespace && namespace.replicationConfig.activeClusterName !== this.clusterName) return;
    const intervals = this.drainageIntervalsForNamespace(namespace?.name ?? '');
    this.rememberNamespaceName(record.namespaceId, namespace?.name ?? '');

    await this.ensureExecution(record);
    const state = await this.stateFor(record);
    if (!state) return;
    const currentIntervals = drainageIntervalsForState(state);
    const intervalsChanged = currentIntervals.drainageVisibilityGraceMs !== intervals.drainageVisibilityGraceMs ||
      currentIntervals.drainageRefreshIntervalMs !== intervals.drainageRefreshIntervalMs;
    if (state.routingRevision > routingRevision ||
      (state.routingRevision === routingRevision &&
        (state.status !== statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING || !intervalsChanged))) return;

    let reconciledStatus = nextStatus;
    let reconciledDrainageInfo = drainageInfo;
    const statuses = statusValues();
    if (state.status === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING &&
      nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE) {
      reconciledStatus = state.status;
      reconciledDrainageInfo = state.drainageInfo;
    } else if (state.status === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED &&
      nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING &&
      sameTimestamp(state.drainageInfo?.lastChangedTime, drainageInfo?.lastChangedTime)) {
      reconciledStatus = state.status;
      reconciledDrainageInfo = state.drainageInfo;
    }

    await this.update(record, {
      type: 'routing-updated',
      status: reconciledStatus,
      ...(reconciledDrainageInfo ? { drainageInfo: reconciledDrainageInfo } : {}),
      routingRevision,
      ...intervals,
    });
  }

  async reconcilePersistedRoutingState(): Promise<number> {
    let reconciled = 0;
    const currentStatus = statusValues();
    for (const namespace of await this.store.listNamespaces()) {
      if (namespace.state >= 3 || (namespace.isGlobalNamespace &&
        namespace.replicationConfig.activeClusterName !== this.clusterName)) continue;
      let cursor: WorkerDeploymentListCursor | undefined;
      for (;;) {
        const page = await this.store.listWorkerDeploymentsPage(namespace.id, 500, cursor);
        for (const deployment of page.records) {
          const info = temporal.api.deployment.v1.WorkerDeploymentInfo.decode(deployment.infoData) as Record<string, any>;
          const routing = (info.routingConfig ?? {}) as Record<string, any>;
          const currentBuildId = String(routing.currentDeploymentVersion?.buildId ?? '');
          const rampingBuildId = String(routing.rampingDeploymentVersion?.buildId ?? '');
          const routingRevision = Number(routing.revisionNumber ?? 1);
          const versions = await this.store.listWorkerDeploymentVersions(namespace.id, deployment.name);
          for (const version of versions) {
            const versionInfo = decodeInfo(version);
            const storedStatus = Number(versionInfo.status ?? currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE);
            const isCurrent = version.buildId === currentBuildId;
            const isRamping = version.buildId === rampingBuildId;
            if (!isCurrent && !isRamping &&
              storedStatus !== currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT &&
              storedStatus !== currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING &&
              storedStatus !== currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING &&
              storedStatus !== currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED) continue;
            const nextStatus = isCurrent
              ? currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT
              : isRamping
                ? currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING
                : storedStatus === currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT ||
                    storedStatus === currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING
                  ? currentStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
                  : storedStatus;
            await this.reconcileRoutingState(
              version,
              nextStatus,
              versionInfo.drainageInfo as Record<string, unknown> | undefined,
              routingRevision,
            );
            reconciled++;
          }
        }
        if (!page.hasMore) break;
        if (!page.nextCursor) throw new Error('Worker Deployment page cursor is missing');
        cursor = page.nextCursor;
      }
    }
    return reconciled;
  }

  async reactivate(record: WorkerDeploymentVersionRecord, revisionNumber: number): Promise<void> {
    await this.ensureExecution(record);
    await this.update(record, {
      type: 'reactivate',
      revisionNumber,
      ...await this.intervalsForNamespaceId(record.namespaceId),
    });
  }

  async deleteVersion(record: Pick<WorkerDeploymentVersionRecord, 'namespaceId' | 'deploymentName' | 'buildId'>): Promise<void> {
    const execution = await this.currentExecution(record);
    if (!execution) return;
    await this.engine.deleteExecution({ key: execution, request: { reason: 'Worker Deployment Version was deleted' } });
  }

  private transition(
    state: WorkerDeploymentVersionLifecycleState,
    event: LifecycleEvent,
    context: ChasmTransitionContext,
  ): ChasmComponentResult<WorkerDeploymentVersionLifecycleState> {
    const statuses = statusValues();
    const drainage = drainageValues();
    const intervals = {
      drainageVisibilityGraceMs: durationOrDefault(
        event.drainageVisibilityGraceMs,
        state.drainageVisibilityGraceMs ?? drainageVisibilityGraceMs,
      ),
      drainageRefreshIntervalMs: durationOrDefault(
        event.drainageRefreshIntervalMs,
        state.drainageRefreshIntervalMs ?? drainageRefreshIntervalMs,
      ),
    };
    if (event.type === 'routing-updated') {
      if (event.routingRevision < state.routingRevision) return { state };
      const previousStatus = state.status;
      const nextStatus = Number(event.status);
      if (nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING) {
        const lastChangedTime = previousStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
          ? state.drainageInfo?.lastChangedTime ?? timestamp(context.now)
          : event.drainageInfo?.lastChangedTime ?? timestamp(context.now);
        if (previousStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING &&
          sameTimestamp(state.drainageInfo?.lastChangedTime, lastChangedTime)) {
          const timingChanged = state.drainageVisibilityGraceMs !== intervals.drainageVisibilityGraceMs ||
            state.drainageRefreshIntervalMs !== intervals.drainageRefreshIntervalMs;
          const nextState = {
            ...state,
            ...intervals,
            routingRevision: event.routingRevision,
            ...(timingChanged ? { scheduledTransitionCount: context.transitionCount } : {}),
          };
          const drainageTime = state.lastCompletedDrainageTaskId
            ? timestampMilliseconds(state.drainageInfo?.lastCheckedTime)
            : timestampMilliseconds(state.drainageInfo?.lastChangedTime);
          const delay = state.lastCompletedDrainageTaskId
            ? intervals.drainageRefreshIntervalMs : intervals.drainageVisibilityGraceMs;
          return {
            state: nextState,
            ...(timingChanged ? {
              tasks: [scheduledDrainageTask(context, (drainageTime ?? context.now) + delay)],
            } : {}),
          };
        }
        if (previousStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED &&
          sameTimestamp(state.drainageInfo?.lastChangedTime, event.drainageInfo?.lastChangedTime)) {
          return { state: { ...state, routingRevision: event.routingRevision } };
        }
        const nextState: WorkerDeploymentVersionLifecycleState = {
          ...state,
          ...intervals,
          status: nextStatus,
          routingRevision: event.routingRevision,
          drainageInfo: {
            ...(event.drainageInfo ?? {}),
            status: drainage.VERSION_DRAINAGE_STATUS_DRAINING,
            lastChangedTime,
            lastCheckedTime: event.drainageInfo?.lastCheckedTime ?? timestamp(context.now),
          },
          scheduledTransitionCount: context.transitionCount,
        };
        return {
          state: nextState,
          tasks: [scheduledDrainageTask(context, context.now + intervals.drainageVisibilityGraceMs)],
        };
      }
      if (nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT ||
        nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING) {
        const nextState = { ...state, ...intervals, status: nextStatus, routingRevision: event.routingRevision };
        delete nextState.drainageInfo;
        return {
          state: nextState,
        };
      }
      if (previousStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED) {
        return { state: { ...state, routingRevision: event.routingRevision } };
      }
      return {
        state: {
          ...state,
          ...intervals,
          status: nextStatus,
          routingRevision: event.routingRevision,
          ...(event.drainageInfo ? { drainageInfo: { ...event.drainageInfo } } : {}),
        },
      };
    }

    if (event.type === 'reactivate') {
      if (!Number.isSafeInteger(event.revisionNumber) || event.revisionNumber < 0) {
        throw new Error('Worker Deployment reactivation revision must be a non-negative safe integer');
      }
      if (!isStatusEligibleForReactivation(state.status) ||
        event.revisionNumber <= state.highestReactivationRevision) return { state };
      const nextState: WorkerDeploymentVersionLifecycleState = {
        ...state,
        ...intervals,
        status: statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING,
        highestReactivationRevision: event.revisionNumber,
        drainageInfo: {
          status: drainage.VERSION_DRAINAGE_STATUS_DRAINING,
          lastChangedTime: timestamp(context.now),
          lastCheckedTime: timestamp(context.now),
        },
        scheduledTransitionCount: context.transitionCount,
      };
      return {
        state: nextState,
        tasks: [scheduledDrainageTask(context, context.now + intervals.drainageVisibilityGraceMs)],
      };
    }

    if (event.type === 'drainage-checked') {
      if (state.status !== statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING ||
        state.lastCompletedDrainageTaskId === event.taskId) return { state };
      const drainageInfo = {
        ...(state.drainageInfo ?? {}),
        status: event.workRemains ? drainage.VERSION_DRAINAGE_STATUS_DRAINING : drainage.VERSION_DRAINAGE_STATUS_DRAINED,
        ...(event.workRemains || !state.drainageInfo?.lastChangedTime
          ? { lastChangedTime: event.workRemains ? state.drainageInfo?.lastChangedTime ?? timestamp(context.now) : timestamp(context.now) }
          : {}),
        lastCheckedTime: timestamp(context.now),
      };
      return {
        state: {
          ...state,
          drainageRefreshIntervalMs: intervals.drainageRefreshIntervalMs,
          status: event.workRemains
            ? statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
            : statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED,
          drainageInfo,
          lastCompletedDrainageTaskId: event.taskId,
          scheduledTransitionCount: context.transitionCount,
        },
        ...(event.workRemains
          ? { tasks: [scheduledDrainageTask(context, context.now + intervals.drainageRefreshIntervalMs)] }
          : {}),
      };
    }

    throw new Error(`Worker Deployment version lifecycle event ${String((event as { type?: unknown }).type)} is invalid`);
  }

  private async checkDrainage(context: ChasmTaskContext<WorkerDeploymentVersionLifecycleState>): Promise<void> {
    if (context.state.status !== statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING ||
      context.state.lastCompletedDrainageTaskId === context.task.id) return;
    const [deploymentName, buildId] = this.versionParts(context.key.businessId);
    const workRemains = await this.hasOutstandingWorkflows(context.key.namespaceId, deploymentName, buildId);
    const intervals = await this.intervalsForNamespaceId(context.key.namespaceId);
    try {
      await this.engine.updateComponent({
        key: context.key,
        event: { type: 'drainage-checked', taskId: context.task.id, workRemains, ...intervals },
        now: context.now,
      });
    } catch (error) {
      if (!(error instanceof ChasmConcurrentUpdateError)) throw error;
      const current = await this.engine.readComponent<WorkerDeploymentVersionLifecycleState>(context.key);
      if (current.lastCompletedDrainageTaskId !== context.task.id &&
        current.status === statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING) throw error;
    }
  }

  private async ensureExecution(record: WorkerDeploymentVersionRecord): Promise<void> {
    const current = await this.currentExecution(record);
    if (current) return;
    const info = decodeInfo(record);
    const intervals = await this.intervalsForNamespaceId(record.namespaceId);
    await this.engine.startExecution({
      namespaceId: record.namespaceId,
      businessId: versionBusinessId(record.deploymentName, record.buildId),
      archetype: this.archetypeId,
      requestId: record.createRequestId || `${record.deploymentName}:${record.buildId}`,
      input: {
        status: Number(info.status ?? statusValues().WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE),
        drainageInfo: info.drainageInfo,
        ...intervals,
      },
    });
  }

  private async intervalsForNamespaceId(namespaceId: string): Promise<WorkerDeploymentVersionDrainageIntervals> {
    let namespaceName = this.namespaceNamesById.get(namespaceId);
    if (namespaceName !== undefined) {
      this.rememberNamespaceName(namespaceId, namespaceName);
    } else {
      const namespace = await this.store.getNamespaceById(namespaceId);
      namespaceName = namespace?.name ?? '';
      this.rememberNamespaceName(namespaceId, namespaceName);
    }
    return this.drainageIntervalsForNamespace(namespaceName);
  }

  private rememberNamespaceName(namespaceId: string, namespaceName: string): void {
    this.namespaceNamesById.delete(namespaceId);
    this.namespaceNamesById.set(namespaceId, namespaceName);
    while (this.namespaceNamesById.size > namespaceNameCacheMaxSize) {
      const oldestNamespaceId = this.namespaceNamesById.keys().next().value as string | undefined;
      if (oldestNamespaceId === undefined) break;
      this.namespaceNamesById.delete(oldestNamespaceId);
    }
  }

  private async currentExecution(
    record: Pick<WorkerDeploymentVersionRecord, 'namespaceId' | 'deploymentName' | 'buildId'>,
  ): Promise<ChasmExecutionKey | undefined> {
    const execution = await this.store.getCurrentChasmExecution(
      record.namespaceId,
      versionBusinessId(record.deploymentName, record.buildId),
      this.archetypeId,
    );
    return execution && (execution.state === 'running' || execution.state === 'paused') ? execution : undefined;
  }

  private async update(record: WorkerDeploymentVersionRecord, event: LifecycleEvent): Promise<void> {
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const execution = await this.currentExecution(record);
      if (!execution) {
        await this.ensureExecution(record);
        continue;
      }
      try {
        await this.engine.updateComponent({ key: execution, event, expectedTransitionCount: (await this.engine.getExecution(execution)).transitionCount });
        return;
      } catch (error) {
        if (error instanceof ChasmConcurrentUpdateError) continue;
        throw error;
      }
    }
    throw new Error(`Worker Deployment Version ${record.deploymentName}.${record.buildId} changed during lifecycle update`);
  }

  private versionParts(businessId: string): [string, string] {
    const encoded = businessId.slice('worker-deployment-version:'.length);
    const parts = JSON.parse(encoded) as unknown;
    if (!Array.isArray(parts) || typeof parts[0] !== 'string' || typeof parts[1] !== 'string') {
      throw new Error('Worker Deployment version lifecycle key is malformed');
    }
    return [parts[0], parts[1]];
  }
}

export const workerDeploymentVersionLifecycleComponentName = fullyQualifiedName(lifecycleLibrary, lifecycleComponent);
