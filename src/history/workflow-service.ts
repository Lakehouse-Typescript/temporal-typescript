import { Metadata, status, type ServiceError, type UntypedServiceImplementation } from '@grpc/grpc-js';
import { sessionWorkerHeartbeatTimeoutMs } from '../config/runtime-settings.js';
import type { temporal as temporalProtoTypes } from '@temporalio/proto';
import { temporal } from '../temporal-proto.js';
import {
  HistoryShardOwnershipLostError,
  type ActivityExecutionPrincipalRecord,
  type ActivityExecutionStateRecord,
  type ActivityPauseRecord,
  type ChasmExecutionKey,
  type ChasmExecutionRecord,
  type LeasedTask,
  type NewTask,
  type NamespaceRecord,
  type ScheduleRecord,
  type TaskQueuePollerRecord,
  type WorkerHeartbeatRecord,
  type WorkflowFilter,
  type WorkflowKey,
  type WorkflowListCursor,
  type VisibilityOrder,
  type VisibilityQueryExpression,
  type WorkflowRecord,
  type WorkflowStart,
  type WorkflowStatus,
  type WorkflowVersioningTransitionUpdate,
} from '../domain.js';
import type { WorkflowVisibilityReader } from '../persistence/elasticsearch-visibility-store.js';
import type {
  AsyncTaskEligibility,
  AsyncTaskStartTransactionContext,
  NativeAsyncEventStore,
  TaskQueueStatsRecord,
  TaskInvalidation,
  TaskStartTransactionContext,
  WorkflowQueryCompletion,
} from '../persistence/store.js';
import {
  type ApiRequest,
  RpcError,
  type RpcOperation,
  type RpcRequest,
  unary,
  withRpcCancellationSignal,
} from '../transport/grpc.js';
import type {
  AdminNamespaceField,
  ForwardedPollFields,
  InternalIdentityField,
  InternalRequestIdField,
  InternalWorkflowRuleScanJobIdField,
} from '../transport/internal-request-fields.js';
import {
  internalRequestIdMetadataKey,
  internalWorkflowRuleScanJobIdMetadataKey,
  internalWorkflowSourceMetadataKey,
} from '../transport/internal-request-fields.js';
import {
  forwardedPrincipalFromMetadata,
  principalFromMetadata,
  principalTypeMetadataKey,
} from '../transport/authorization.js';
import { HistoryShardRequestRouter } from '../transport/history-shard-router.js';
import { historyServiceDefinition, workflowServiceDefinition } from '../transport/proto-service.js';
import { defaultWorkflowUpdateLimits, type WorkflowUpdateLimitProvider } from './workflow-update-limits.js';
import {
  WorkflowUpdateStateMap,
  type WorkflowUpdateSnapshot,
  type WorkflowUpdateState,
} from './workflow-update-state.js';
import { NexusRetryPolicyProvider } from './nexus-retry-policy.js';
import { NexusCircuitBreakerSettingsProvider, NexusDestinationCircuitBreaker } from './nexus-circuit-breaker.js';
import { ScheduleService } from './schedules/schedule-service.js';
import type { ScheduledWorkflowStartRequest } from './schedules/schedule-types.js';
import {
  BatchOperationService,
  type BatchOperationServiceDependencies,
  type BatchWorkflowOperation,
} from './batch-operations/batch-operation-service.js';
import { TimeSkippingService } from './time-skipping/time-skipping-service.js';
import { WorkflowRuleService } from './workflow-rules/workflow-rule-service.js';
import { ArchivalService } from './archival-service.js';
import { NexusService } from './nexus/nexus-service.js';
import { CallbackService, callbackCircuitDestination } from './callbacks/callback-service.js';
import { WorkerDeploymentService } from './deployments/worker-deployment-service.js';
import { WorkerVersioningRulesService } from './deployments/worker-versioning-rules-service.js';
import { nexusCallbackAllowedOriginsFromEnvironment, type NexusHttpResponse } from './nexus/nexus-http.js';
import { defaultArchiveObjectStoreProviders, type ArchiveObjectStoreProviderRegistry } from './archive-storage.js';
import type { ScheduleChasmCoordinator } from '../chasm/schedule.js';
import type { ChasmActivityState, TemporalActivityChasmCoordinator } from '../chasm/activity.js';
import type { BusinessIdReuseLimiter, BusinessIdReuseReservation } from './business-id-reuse-limiter.js';
import {
  DEFAULT_MAX_AUTO_RESET_POINTS,
  DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
} from './workflow-versioning-search-attributes.js';
import {
  TemporalMatchingService,
  type HistoryTaskStartClient,
  type MatchingPollClient,
  type OnRpcCancelled,
} from '../matching/matching-service.js';
import type { AsyncMatchingTaskStore } from '../matching/matching-task-store.js';
import { PollerScalingController, type PollerScalingDecision } from '../matching/poller-scaling.js';
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import {
  WorkflowTaskCompletionPaginationConfigProvider,
  WorkflowTaskCompletionPagination,
} from './workflow-task-completion-pagination.js';
import { WorkerDeploymentRoutingCache } from './worker-deployment-routing-cache.js';
import type { WorkerDeploymentVersionLifecycleService } from './worker-deployment-version-lifecycle.js';
import {
  type ActiveMatchingWorkerPoll,
  type ExternalWorkflowRequestSource,
  type SpeculativeWorkflowTaskQueueItem,
  type StandaloneExecutionQueryOptions,
  type StandaloneExecutionQueryResult,
  type TemporalClusterRuntimeInfo,
  type TemporalNamespaceCapabilities,
  type WorkerDeploymentRoutingInfo,
  type WorkerDeploymentTarget,
  type WorkerDeploymentVersionReactivationCandidate,
  type WorkflowProtocolCommandContext,
  type WorkflowQueryWaiter,
  type WorkflowUpdateUsage,
  type WorkflowActivityHistoryIndex,
  activityExecutionQueryAttributes,
  defaultClusterRuntimeInfo,
  isWorkflowHeartbeatNotificationInputEvent,
  standaloneActivityWorkflowType,
} from './workflows/workflow-service-support.js';
import { WorkflowTaskRefresh } from './workflows/workflow-task-refresh.js';
import { InternalHistoryRpcs } from './workflows/internal-history-rpcs.js';
import { WorkerRegistry } from './workflows/workers.js';
import { WorkerVersioningDispatch } from './workflows/worker-versioning.js';
import { DueTaskProcessor } from './workflows/due-tasks.js';
import { ChildWorkflows } from './workflows/child-workflows.js';
import { TimeoutProcessor } from './workflows/timeouts.js';
import { StandaloneActivities } from './workflows/standalone-activities.js';
import { StandaloneNexusOperations } from './workflows/standalone-nexus-operations.js';
import { StandaloneExecutionQueries, type StandaloneVisibilityValueReader } from './workflows/standalone-execution-queries.js';
import {
  ActivityState,
  type ActivityRetryFailure,
  type ActivityRetryPolicy,
  type ActivityTimeoutOptions,
} from './workflows/activity-state.js';
import { ActivityOperations } from './workflows/activity-operations.js';
import { ActivityTasks, type ActivityTaskPoll } from './workflows/activity-tasks.js';
import { Namespaces } from './workflows/namespaces.js';
import { WorkflowStarts } from './workflows/workflow-start.js';
import { WorkflowTaskDispatch, type WorkflowTaskPoll } from './workflows/workflow-task-dispatch.js';
import { HistoryReads } from './workflows/history-reads.js';
import { SpeculativeWorkflowTasks } from './workflows/speculative-workflow-tasks.js';
import { WorkflowTaskCompletion } from './workflows/workflow-task-completion.js';
import { WorkflowCommands } from './workflows/workflow-commands.js';
import { WorkflowControl } from './workflows/workflow-control.js';
import { WorkflowVisibility } from './workflows/workflow-visibility.js';
import { TaskQueues } from './workflows/task-queues.js';
import { WorkflowUpdates } from './workflows/workflow-updates.js';
import { WorkflowQueries } from './workflows/workflow-queries.js';
import { ExecutionLookup } from './workflows/execution-lookup.js';
import { workflowServiceHost } from './workflows/workflow-service-host.js';
import { WorkflowWriteSerializer } from './workflow-write-serializer.js';
import { HistoryReadCache, historyReadCacheMaxBytesFromEnvironment } from './history-read-cache.js';
import { taskStartTransactionHistoryView as readTaskStartHistoryView } from './workflows/task-start-history.js';
import type { WorkflowTaskHistorySummary } from './events.js';

// Re-exported for existing importers of this module (server.ts validates callback tokens with it).
export { validateNexusCompletionTokenRequestId } from './nexus/nexus-history.js';
export type { NexusHttpResponse } from './nexus/nexus-http.js';

type ChildWorkflowStartSource = NonNullable<Parameters<WorkflowStarts['startWorkflowExecution']>[2]>;
interface InternalWorkflowSource {
  parent?: ChildWorkflowStartSource;
  external?: ExternalWorkflowRequestSource;
  childClose?: { child: WorkflowKey; initiatedEventId: number; firstExecutionRunId: string };
}

function internalWorkflowSource(metadata: Metadata | undefined, trusted: boolean): InternalWorkflowSource | undefined {
  const value = trusted ? metadata?.get(internalWorkflowSourceMetadataKey)[0] : undefined;
  if (typeof value !== 'string' || !value) return undefined;
  try {
    const bytes = Buffer.from(value, 'base64url');
    if (bytes.toString('base64url') !== value) throw new Error('Invalid encoding');
    const source = JSON.parse(bytes.toString('utf8')) as InternalWorkflowSource;
    const parent = source.parent;
    const external = source.external;
    const childClose = source.childClose;
    if (parent && (!parent.namespaceId || !parent.namespace || !parent.workflowId || !parent.runId ||
      !Number.isSafeInteger(parent.initiatedEventId) || parent.initiatedEventId <= 0)) throw new Error('Invalid parent');
    if (external && (!external.externalWorkflowExecution?.workflowId || !external.externalWorkflowExecution.runId)) {
      throw new Error('Invalid external source');
    }
    if (childClose && (!childClose.child?.namespaceId || !childClose.child.workflowId || !childClose.child.runId ||
      !childClose.firstExecutionRunId || !Number.isSafeInteger(childClose.initiatedEventId) || childClose.initiatedEventId <= 0)) {
      throw new Error('Invalid child close');
    }
    if (!parent && !external && !childClose) throw new Error('Missing source');
    return source;
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid internal workflow source');
  }
}

/**
 * Settings and collaborators of a {@link TemporalWorkflowService}. Each is optional; the defaults suit a single-process
 * server, as the tests use it. The server builds these from ServerConfig (src/server/history-role.ts).
 */
export interface TemporalWorkflowServiceOptions {
  /** Base URL for Nexus completion callbacks. */
  nexusCallbackUrl?: string | undefined;
  /** How long a long poll waits for a task, in milliseconds. Default 50_000. */
  pollTimeoutMs?: number | undefined;
  /** Default 'typescript'. */
  clusterName?: string | undefined;
  /** Default 1. */
  initialFailoverVersion?: number | undefined;
  /** Default 1. */
  failoverVersionIncrement?: number | undefined;
  workflowUpdateLimitProvider?: WorkflowUpdateLimitProvider | undefined;
  /** Whether this process runs timers, timeouts and the other due-task processors. Default true. */
  runsBackgroundProcessors?: boolean | undefined;
  /** Remote Matching; without it, polls are served from this process. */
  matchingClient?: MatchingPollClient | undefined;
  historyClient?: HistoryTaskStartClient | undefined;
  matchingTaskQueue?: AsyncMatchingTaskStore | undefined;
  clusterRuntimeInfo?: TemporalClusterRuntimeInfo | undefined;
  /** Default false. */
  enableTestServiceTimeSkipping?: boolean | undefined;
  /** TEMPORAL_ENABLE_SINGLE_SESSION_WORKERS; default false. */
  enableSingleSessionWorkers?: boolean | undefined;
  /** TEMPORAL_ENABLE_MULTI_SESSION_WORKERS; default false. */
  enableMultiSessionWorkers?: boolean | undefined;
  archiveObjectStoreProviders?: ArchiveObjectStoreProviderRegistry | undefined;
  historyShardRouter?: HistoryShardRequestRouter | undefined;
  nexusRetryPolicyProvider?: NexusRetryPolicyProvider | undefined;
  nexusCircuitBreaker?: NexusDestinationCircuitBreaker | undefined;
  workflowTaskCompletionPaginationConfigProvider?: WorkflowTaskCompletionPaginationConfigProvider | undefined;
  visibilityReader?: WorkflowVisibilityReader | undefined;
  prometheusMetrics?: PrometheusRpcMetrics | undefined;
  chasmTaskTypeIds?: (() => number[]) | undefined;
  businessIdReuseLimiter?: BusinessIdReuseLimiter | undefined;
}

export class TemporalWorkflowService {
  private readonly asyncStore: NativeAsyncEventStore;
  private readonly historyReadCache: HistoryReadCache;
  private readonly workflowTaskCompletionPagination: WorkflowTaskCompletionPagination;
  private readonly workerDeploymentRoutingInfoCache = new WorkerDeploymentRoutingCache<WorkerDeploymentRoutingInfo>();
  private readonly queryWaiters = new Map<string, WorkflowQueryWaiter>();
  private chasmExecutionTaskRefresher?: (key: ChasmExecutionKey) => Promise<boolean>;
  private readonly workflowUpdates: Map<string, WorkflowUpdateState> = new WorkflowUpdateStateMap();
  private readonly workflowUpdateAdmissionQueues = new Map<string, Promise<void>>();
  private workflowUpdateRecoveryTimer: ReturnType<typeof setInterval> | undefined;
  private workflowUpdateRecoveryCheck: Promise<void> | undefined;
  private workflowUpdateRecoveryClosed = false;
  private workerHeartbeatCleanupTimer: ReturnType<typeof setInterval> | undefined;
  private workerHeartbeatCleanupCheck: Promise<void> | undefined;
  private workerHeartbeatCleanupClosed = false;
  private workerHeartbeatCleanupNamespaceCursor = '';
  private workerHeartbeatLeaseTimer: ReturnType<typeof setInterval> | undefined;
  private workerHeartbeatLeaseCheck: Promise<void> | undefined;
  private workerHeartbeatLeaseClosed = false;
  private backgroundProcessorsStop: Promise<void> | undefined;
  private readonly workflowUpdateRecoveredRanges = new Map<number, number>();
  private workflowRetentionCursor: WorkflowKey | undefined;
  private readonly speculativeWorkflowTasks = new Map<string, SpeculativeWorkflowTaskQueueItem>();
  private readonly speculativeWorkflowTaskLeases = new Map<string, LeasedTask>();
  private readonly speculativeWorkflowTaskLeaseTokensByWorkflow = new Map<string, Set<string>>();
  /** Serializes the History writes of signals, cancels, terminations and workflow task completions per workflow. */
  private readonly workflowWrites = new WorkflowWriteSerializer();
  private readonly speculativeWorkflowTaskLeaseTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly matchingWorkerPollGenerations = new Map<string, number>();
  private readonly activeMatchingWorkerPolls = new Map<string, Set<ActiveMatchingWorkerPoll>>();
  private readonly matchingService: TemporalMatchingService;
  private readonly schedules: ScheduleService;
  private readonly batchOperations: BatchOperationService;
  private readonly archival: ArchivalService;
  private readonly timeSkipping: TimeSkippingService;
  private readonly workflowRules: WorkflowRuleService;
  private readonly nexus: NexusService;
  private readonly callbacks: CallbackService;
  private readonly deployments: WorkerDeploymentService;
  private readonly versioningRules: WorkerVersioningRulesService;
  private readonly pollerScalingController: PollerScalingController;
  private readonly sessionWorkerHeartbeatTimeoutMs = sessionWorkerHeartbeatTimeoutMs();
  private readonly historyPageMaxBytes = (() => {
    const configured = Number(process.env.TEMPORAL_HISTORY_PAGE_MAX_BYTES ?? 4 * 1024 * 1024);
    if (!Number.isSafeInteger(configured) || configured < 1 || configured > 48 * 1024 * 1024) {
      throw new Error('TEMPORAL_HISTORY_PAGE_MAX_BYTES must be an integer between 1 and 50331648');
    }
    return configured;
  })();
  private readonly historyPageMaxEvents = (() => {
    const configured = Number(process.env.TEMPORAL_HISTORY_PAGE_MAX_EVENTS ?? 1_000);
    if (!Number.isSafeInteger(configured) || configured < 1 || configured > 10_000) {
      throw new Error('TEMPORAL_HISTORY_PAGE_MAX_EVENTS must be an integer between 1 and 10000');
    }
    return configured;
  })();
  private nexusExternalDispatches = 0;
  private workerComputeConfigValidator?: (
    config: Record<string, unknown>,
    context: { namespaceId: string; namespaceName: string; deploymentName: string; buildId: string },
  ) => Promise<void>;
  private workerControllerTaskAddedHandler?: (
    namespaceId: string,
    businessId: string,
    taskQueue: string,
    taskQueueType: number,
    availableAt?: number,
  ) => Promise<unknown>;
  private activityChasmCoordinator?: TemporalActivityChasmCoordinator;

  // Components (./workflows/). Each gets this service as its host: WorkflowServiceHost types every member
  // by indexed access on this class, so components see exactly the members they declare, live.
  private readonly taskRefresh = new WorkflowTaskRefresh(workflowServiceHost(this));
  private readonly internalRpcs = new InternalHistoryRpcs(workflowServiceHost(this));
  private readonly workers = new WorkerRegistry(workflowServiceHost(this));
  private readonly versioningDispatch = new WorkerVersioningDispatch(workflowServiceHost(this));
  private readonly dueTasks = new DueTaskProcessor(workflowServiceHost(this));
  private readonly childWorkflows = new ChildWorkflows(workflowServiceHost(this));
  private readonly timeouts = new TimeoutProcessor(workflowServiceHost(this));
  private readonly standaloneActivities = new StandaloneActivities(workflowServiceHost(this));
  private readonly standaloneNexus = new StandaloneNexusOperations(workflowServiceHost(this));
  private readonly standaloneQueries = new StandaloneExecutionQueries(workflowServiceHost(this));
  private readonly activityState = new ActivityState(workflowServiceHost(this));
  private readonly activityOperations = new ActivityOperations(workflowServiceHost(this));
  private readonly activityTasks = new ActivityTasks(workflowServiceHost(this));
  private readonly namespaces = new Namespaces(workflowServiceHost(this));
  private readonly workflowStarts = new WorkflowStarts(workflowServiceHost(this));
  private readonly taskDispatch = new WorkflowTaskDispatch(workflowServiceHost(this));
  private readonly historyReads = new HistoryReads(workflowServiceHost(this));
  private readonly speculativeTasks = new SpeculativeWorkflowTasks(workflowServiceHost(this));
  private readonly taskCompletion = new WorkflowTaskCompletion(workflowServiceHost(this));
  private readonly commands = new WorkflowCommands(workflowServiceHost(this));
  private readonly workflowControl = new WorkflowControl(workflowServiceHost(this));
  private readonly visibility = new WorkflowVisibility(workflowServiceHost(this));
  private readonly taskQueues = new TaskQueues(workflowServiceHost(this));
  private readonly updates = new WorkflowUpdates(workflowServiceHost(this));
  private readonly queries = new WorkflowQueries(workflowServiceHost(this));
  private readonly lookup = new ExecutionLookup(workflowServiceHost(this));

  // Set from TemporalWorkflowServiceOptions; see that interface for the defaults.
  private readonly pollTimeoutMs: number;
  private readonly clusterName: string;
  private readonly initialFailoverVersion: number;
  private readonly failoverVersionIncrement: number;
  private readonly workflowUpdateLimitProvider: WorkflowUpdateLimitProvider;
  private readonly runsBackgroundProcessors: boolean;
  private readonly matchingClient: MatchingPollClient | undefined;
  private readonly historyClient: HistoryTaskStartClient | undefined;
  private readonly matchingTaskQueue: AsyncMatchingTaskStore | undefined;
  private readonly clusterRuntimeInfo: TemporalClusterRuntimeInfo;
  private readonly enableTestServiceTimeSkipping: boolean;
  private readonly enableSingleSessionWorkers: boolean;
  private readonly enableMultiSessionWorkers: boolean;
  private readonly archiveObjectStoreProviders: ArchiveObjectStoreProviderRegistry;
  private readonly historyShardRouter: HistoryShardRequestRouter | undefined;
  private readonly nexusRetryPolicyProvider: NexusRetryPolicyProvider;
  private readonly nexusCircuitBreaker: NexusDestinationCircuitBreaker;
  private readonly workflowTaskCompletionPaginationConfigProvider: WorkflowTaskCompletionPaginationConfigProvider;
  private readonly visibilityReader: WorkflowVisibilityReader | undefined;
  private readonly prometheusMetrics: PrometheusRpcMetrics | undefined;
  private readonly chasmTaskTypeIds: () => number[];
  private readonly businessIdReuseLimiter: BusinessIdReuseLimiter | undefined;

  constructor(asyncStore: NativeAsyncEventStore, options: TemporalWorkflowServiceOptions = {}) {
    this.pollTimeoutMs = options.pollTimeoutMs ?? 50_000;
    this.clusterName = options.clusterName ?? 'typescript';
    this.initialFailoverVersion = options.initialFailoverVersion ?? 1;
    this.failoverVersionIncrement = options.failoverVersionIncrement ?? 1;
    this.workflowUpdateLimitProvider = options.workflowUpdateLimitProvider ??
      (() => ({ ...defaultWorkflowUpdateLimits }));
    this.runsBackgroundProcessors = options.runsBackgroundProcessors ?? true;
    this.matchingClient = options.matchingClient;
    this.historyClient = options.historyClient;
    this.matchingTaskQueue = options.matchingTaskQueue;
    this.clusterRuntimeInfo = options.clusterRuntimeInfo ?? defaultClusterRuntimeInfo;
    this.enableTestServiceTimeSkipping = options.enableTestServiceTimeSkipping ?? false;
    this.enableSingleSessionWorkers = options.enableSingleSessionWorkers ?? false;
    this.enableMultiSessionWorkers = options.enableMultiSessionWorkers ?? false;
    this.archiveObjectStoreProviders = options.archiveObjectStoreProviders ?? defaultArchiveObjectStoreProviders;
    this.historyShardRouter = options.historyShardRouter;
    this.nexusRetryPolicyProvider = options.nexusRetryPolicyProvider ?? new NexusRetryPolicyProvider();
    this.nexusCircuitBreaker = options.nexusCircuitBreaker ??
      new NexusDestinationCircuitBreaker(new NexusCircuitBreakerSettingsProvider());
    this.workflowTaskCompletionPaginationConfigProvider = options.workflowTaskCompletionPaginationConfigProvider ??
      new WorkflowTaskCompletionPaginationConfigProvider();
    this.visibilityReader = options.visibilityReader;
    this.prometheusMetrics = options.prometheusMetrics;
    this.chasmTaskTypeIds = options.chasmTaskTypeIds ?? (() => []);
    this.businessIdReuseLimiter = options.businessIdReuseLimiter;
    const heartbeatObservedMethods = this.prometheusMetrics || this.matchingClient
      ? new Set<PropertyKey>([
        'appendHistory',
        'appendSignalHistory',
        'completeTaskAndAppendHistory',
        'completeSpeculativeWorkflowTaskAndAppendHistory',
      ])
      : new Set<PropertyKey>();
    const asyncStoreMethodCache = new Map<PropertyKey, (...args: unknown[]) => unknown>();
    // Whole-History reads made through this.asyncStore (by every component and sub-service) are answered from a
    // per-run cache that reads only the new tail from the store; see history-read-cache.ts. Transaction contexts are
    // separate objects and read the store directly.
    this.historyReadCache = new HistoryReadCache(asyncStore, historyReadCacheMaxBytesFromEnvironment());
    if (this.historyReadCache.enabled) {
      asyncStoreMethodCache.set('listHistory', key => this.historyReadCache.listHistory(key as WorkflowKey));
      asyncStoreMethodCache.set('getPreviousWorkflowTaskStartedEventId', async (key, beforeEventId) => {
        const workflowKey = key as WorkflowKey;
        const eventId = beforeEventId as number;
        return await this.historyReadCache.previousWorkflowTaskStartedEventIdFromCache(workflowKey, eventId) ??
          asyncStore.getPreviousWorkflowTaskStartedEventId(workflowKey, eventId);
      });
    }
    this.asyncStore = new Proxy(asyncStore, {
      get: (target, property) => {
        const cached = asyncStoreMethodCache.get(property);
        if (cached) return cached;
        const method: unknown = Reflect.get(target, property, target);
        if (typeof method !== 'function') return method;
        const invoke = method.bind(target) as (...args: unknown[]) => unknown;
        if (!heartbeatObservedMethods.has(property)) {
          asyncStoreMethodCache.set(property, invoke);
          return invoke;
        }
        const observed = (...args: unknown[]): unknown => {
          const methodName = String(property);
          const keyIndex = methodName === 'completeSpeculativeWorkflowTaskAndAppendHistory' ? 0 :
            methodName === 'appendHistory' || methodName === 'appendSignalHistory' ? 0 : 1;
          const eventsIndex = methodName === 'appendHistory' ? 1 :
            methodName === 'appendSignalHistory' || methodName === 'completeTaskAndAppendHistory' ? 2 : 1;
          const key = args[keyIndex] as WorkflowKey | undefined;
          const eventData = args[eventsIndex];
          const inputEvents = Array.isArray(eventData)
            ? eventData.filter((event): event is Uint8Array => event instanceof Uint8Array &&
              isWorkflowHeartbeatNotificationInputEvent(event))
            : [];
          const observe = (result: unknown): unknown => {
            const committed = methodName === 'appendSignalHistory'
              ? result !== 'duplicate' && result !== 'retry'
              : methodName === 'completeTaskAndAppendHistory' ||
                methodName === 'completeSpeculativeWorkflowTaskAndAppendHistory'
                ? result === true
                : true;
            if (committed && key && inputEvents.length) {
              queueMicrotask(() => {
                void this.maybeDispatchWorkflowHeartbeatNotification(key, inputEvents).catch(error => {
                  console.warn('Workflow heartbeat notification dispatch failed', error);
                });
              });
            }
            return result;
          };
          const result = invoke(...args);
          if (result && (typeof result === 'object' || typeof result === 'function') &&
            typeof (result as { then?: unknown }).then === 'function') {
            return Promise.resolve(result).then(observe);
          }
          return observe(result);
        };
        asyncStoreMethodCache.set(property, observed);
        return observed;
      },
    });
    const nexusCallbackAllowedOrigins = nexusCallbackAllowedOriginsFromEnvironment();
    this.pollerScalingController = new PollerScalingController(undefined, metric =>
      this.prometheusMetrics?.recordPollerScaleDecision(metric));
    this.workflowTaskCompletionPagination = new WorkflowTaskCompletionPagination(
      undefined,
      namespaceName => this.workflowTaskCompletionPaginationConfigProvider.settingsForNamespace(namespaceName),
    );
    this.matchingService = new TemporalMatchingService(this.asyncStore, this.pollTimeoutMs);
    if (!this.clusterName.trim()) throw new Error('TEMPORAL_CLUSTER_NAME must not be empty');
    if (!Number.isSafeInteger(this.initialFailoverVersion) || this.initialFailoverVersion < 1) {
      throw new Error('TEMPORAL_INITIAL_FAILOVER_VERSION must be a positive safe integer');
    }
    if (!Number.isSafeInteger(this.failoverVersionIncrement) || this.failoverVersionIncrement < 1) {
      throw new Error('TEMPORAL_FAILOVER_VERSION_INCREMENT must be a positive safe integer');
    }
    this.timeSkipping = new TimeSkippingService({
      store: this.asyncStore,
      config: this.workflowTaskCompletionPaginationConfigProvider,
      clusterRuntimeInfo: this.clusterRuntimeInfo,
      pollTimeoutMs: this.pollTimeoutMs,
      runsBackgroundProcessors: this.runsBackgroundProcessors,
      chasmTaskTypeIds: () => this.chasmTaskTypeIds(),
      resolveExecutionAsync: request => this.resolveExecutionAsync(request),
      processDueTimers: () => this.processDueTimers(),
    });
    this.workflowRules = new WorkflowRuleService({
      store: this.asyncStore,
      config: this.workflowTaskCompletionPaginationConfigProvider,
      clusterName: this.clusterName,
      clusterRuntimeInfo: this.clusterRuntimeInfo,
      getNamespaceAsync: namespace => this.getNamespaceAsync(namespace),
      resolveExecutionAsync: request => this.resolveExecutionAsync(request),
      pendingActivitiesAsync: (history, key, transaction) => this.pendingActivitiesAsync(history, key, transaction),
      activityOptionsForAsync: (record, scheduledEventId, scheduled, history, transaction) =>
        this.activityOptionsForAsync(record, scheduledEventId, scheduled, history, transaction),
      activityRetryDelay: (policy, attempt, failure) => this.activityRetryDelay(policy, attempt, failure),
      activityCancelRequested: (history, scheduledEventId, historyIndex) =>
        this.activityCancelRequested(history, scheduledEventId, historyIndex),
      activityAttemptIsRunning: (history, scheduledEventId, historyIndex) =>
        this.activityAttemptIsRunning(history, scheduledEventId, historyIndex),
      activityRuleStartedTime: (history, scheduledEventId, executionState, historyIndex) =>
        this.activityRuleStartedTime(history, scheduledEventId, executionState, historyIndex),
    });
    this.schedules = new ScheduleService({
      store: this.asyncStore,
      config: this.workflowTaskCompletionPaginationConfigProvider,
      clusterName: this.clusterName,
      getNamespaceAsync: namespace => this.getNamespaceAsync(namespace),
      validateSearchAttributePayloads: (namespaceId, value, fieldPath) =>
        this.validateSearchAttributePayloads(namespaceId, value, fieldPath),
      mapSearchAttributePayloads: (namespaceId, value, direction, fieldPath) =>
        this.mapSearchAttributePayloads(namespaceId, value, direction, fieldPath),
      startWorkflowExecutionFromProcessor: request => this.startWorkflowExecutionFromProcessor(request),
      requestCancelWorkflowExecution: request => this.requestCancelWorkflowExecution(request),
      workflowCloseActivityWorkerCommandTasks: record => this.workflowCloseActivityWorkerCommandTasks(record),
    });
    this.batchOperations = new BatchOperationService({
      store: this.asyncStore,
      config: this.workflowTaskCompletionPaginationConfigProvider,
      clusterName: this.clusterName,
      getNamespaceAsync: namespace => this.getNamespaceAsync(namespace),
      ensureAdminBatchNamespace: () => this.ensureAdminBatchNamespace(),
      assertWorkflowOptionsTimeSkippingConfigEnabled: (namespaceName, options, updateMask) =>
        this.timeSkipping.assertWorkflowOptionsTimeSkippingConfigEnabled(namespaceName, options, updateMask),
      parseVisibilityQueryAsync: (query, namespaceId, queryTime) =>
        this.parseVisibilityQueryAsync(query, namespaceId, queryTime),
      parseVisibilityQueryWithAttributes: (query, customAttributeTypes, queryTime, aliases) =>
        this.parseVisibilityQueryWithAttributes(query, customAttributeTypes, queryTime, aliases),
      parseActivityExecutionVisibilityQuery: (query, namespaceId, queryTime) =>
        this.parseActivityExecutionVisibilityQuery(query, namespaceId, queryTime),
      parseNexusOperationVisibilityQuery: (query, namespaceId, queryTime) =>
        this.parseNexusOperationVisibilityQuery(query, namespaceId, queryTime),
      listAdminExecutions: request => this.listAdminExecutions(request),
      listStandaloneActivityBatchTargets: (namespaceId, plan, maximumExecutionCount, activityType) =>
        this.listStandaloneActivityBatchTargets(namespaceId, plan, maximumExecutionCount, activityType),
      listStandaloneNexusOperationBatchTargets: (namespaceId, plan, maximumExecutionCount) =>
        this.listStandaloneNexusOperationBatchTargets(namespaceId, plan, maximumExecutionCount),
      standaloneNexusWorkflowId: operationId => this.standaloneNexusWorkflowId(operationId),
      refreshWorkflowTasksFromProcessor: key => this.refreshWorkflowTasksFromProcessor(key),
      runWorkflowOperation: (operation, request) => this.runBatchWorkflowOperation(operation, request),
    });
    this.archival = new ArchivalService({
      store: this.asyncStore,
      archiveObjectStoreProviders: this.archiveObjectStoreProviders,
      getNamespaceAsync: namespace => this.getNamespaceAsync(namespace),
      requireNamespaceByIdAsync: namespaceId => this.requireNamespaceByIdAsync(namespaceId),
      searchAttributeValueSizeLimitForNamespace: namespaceName =>
        this.searchAttributeValueSizeLimitForNamespace(namespaceName),
      autoResetPointsLimitForNamespace: namespaceName => this.autoResetPointsLimitForNamespace(namespaceName),
      parseVisibilityQueryAsync: (query, namespaceId, queryTime) =>
        this.parseVisibilityQueryAsync(query, namespaceId, queryTime),
      visibilityListPageState: (token, allowCursor, requestIdentity) =>
        this.visibilityListPageState(token, allowCursor, requestIdentity),
      workflowExecutionInfo: (record, history, historySizeBytes, maximumSearchAttributeValueSizeBytes,
        maximumAutoResetPoints, aliases) => this.workflowExecutionInfo(
        record, history, historySizeBytes, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints, aliases,
      ),
    });
    this.callbacks = new CallbackService({
      store: this.asyncStore,
      config: this.workflowTaskCompletionPaginationConfigProvider,
      nexusCircuitBreaker: this.nexusCircuitBreaker,
      completeNexusOperationFromCallback: (namespaceName, callbackToken, operationState, body, contentType, headers) =>
        this.nexus.completeNexusOperationFromCallback(
          namespaceName, callbackToken, operationState, body, contentType, headers, undefined, true,
        ),
    });
    this.nexus = new NexusService({
      callbackUrl: options.nexusCallbackUrl,
      store: this.asyncStore,
      config: this.workflowTaskCompletionPaginationConfigProvider,
      matchingClient: this.matchingClient,
      nexusCircuitBreaker: this.nexusCircuitBreaker,
      nexusRetryPolicyProvider: this.nexusRetryPolicyProvider,
      nexusCallbackAllowedOrigins,
      getNamespaceAsync: namespace => this.getNamespaceAsync(namespace),
      assertRequestNamespaceId: (request, namespaceId) => this.assertRequestNamespaceId(request, namespaceId),
      assertRequestTaskNamespace: (request, task) => this.assertRequestTaskNamespace(request, task),
      nextWorkflowTask: (record, history, key) => this.nextWorkflowTask(record, history, key),
      workflowTaskScheduledEvent: (eventId, record, history) =>
        this.workflowTaskScheduledEventFromHistory(eventId, record, history),
      callbackExactHosts: (url, rules) => this.callbacks.callbackExactHosts(url, rules),
      callbackAllowedAddressRules: namespaceName =>
        this.workflowTaskCompletionPaginationConfigProvider.callbackAllowedAddressesForNamespace(namespaceName),
      callbackCircuitDestination: callbackUrl => callbackCircuitDestination(callbackUrl),
      nexusHandlerCallbackRequest: delivery => this.callbacks.nexusHandlerCallbackRequest(delivery),
    });
    this.deployments = new WorkerDeploymentService({
      store: this.asyncStore,
      matchingClient: this.matchingClient,
      prometheusMetrics: this.prometheusMetrics,
      workerDeploymentRoutingInfoCache: this.workerDeploymentRoutingInfoCache,
      getNamespaceAsync: namespace => this.getNamespaceAsync(namespace),
      canWorkerLeaseTaskAsync: (namespaceId, task, workflow, deploymentOptions, buildIdCapabilities, taskQueue, taskQueueType,
        transaction) => this.canWorkerLeaseTaskAsync(
        namespaceId, task, workflow, deploymentOptions, buildIdCapabilities, taskQueue, taskQueueType, transaction,
      ),
      validateWorkerComputeConfig: (config, context) => this.validateWorkerComputeConfig(config, context),
    });
    this.versioningRules = new WorkerVersioningRulesService({
      store: this.asyncStore,
      config: this.workflowTaskCompletionPaginationConfigProvider,
      getNamespaceAsync: namespace => this.getNamespaceAsync(namespace),
      legacyBuildIdCanReceiveTaskAsync: (namespaceId, taskQueue, assignedBuildId, workerBuildId) =>
        this.legacyBuildIdCanReceiveTaskAsync(namespaceId, taskQueue, assignedBuildId, workerBuildId),
      workflowAssignedBuildIdAsync: (namespaceId, taskQueue, history) =>
        this.workflowAssignedBuildIdAsync(namespaceId, taskQueue, history),
      assignmentRuleBuildIdAsync: (namespaceId, taskQueue, runId) => this.assignmentRuleBuildIdAsync(namespaceId, taskQueue, runId),
    });
  }

  async initialize(): Promise<void> {
    await this.recoverAdmittedWorkflowUpdates();
    await this.workflowRules.backfillWorkflowRuleExpirationIndexes();
    await this.schedules.migrateSchedulesToChasm();
    if (!this.workflowUpdateRecoveryTimer) {
      this.workflowUpdateRecoveryTimer = setInterval(() => {
        void this.recoverAdmittedWorkflowUpdates().catch(error => {
          if (!(error instanceof HistoryShardOwnershipLostError)) {
            console.error('Workflow Update recovery scan failed', error);
          }
        });
      }, 2_000);
      this.workflowUpdateRecoveryTimer.unref();
    }
    if (this.runsBackgroundProcessors && !this.workerHeartbeatCleanupTimer) {
      this.workerHeartbeatCleanupTimer = setInterval(() => {
        void this.cleanupExpiredWorkerHeartbeats().catch(error => {
          if (!this.workerHeartbeatCleanupClosed) {
            console.error('Worker heartbeat cleanup scan failed', error);
          }
        });
      }, 60_000);
      this.workerHeartbeatCleanupTimer.unref();
      void this.cleanupExpiredWorkerHeartbeats().catch(error => {
        if (!this.workerHeartbeatCleanupClosed) {
          console.error('Worker heartbeat cleanup scan failed', error);
        }
      });
    }
    if (this.runsBackgroundProcessors && !this.workerHeartbeatLeaseTimer) {
      this.workerHeartbeatLeaseTimer = setInterval(() => {
        void this.cleanupExpiredWorkerHeartbeatGroups().catch(error => {
          if (!this.workerHeartbeatLeaseClosed) {
            console.error('Worker heartbeat lease scan failed', error);
          }
        });
      }, 1_000);
      this.workerHeartbeatLeaseTimer.unref();
      void this.cleanupExpiredWorkerHeartbeatGroups().catch(error => {
        if (!this.workerHeartbeatLeaseClosed) {
          console.error('Worker heartbeat lease scan failed', error);
        }
      });
    }
  }

  stopBackgroundProcessors(): Promise<void> {
    this.backgroundProcessorsStop ??= (async () => {
      this.workflowUpdateRecoveryClosed = true;
      this.workerHeartbeatCleanupClosed = true;
      this.workerHeartbeatLeaseClosed = true;
      if (this.workflowUpdateRecoveryTimer) clearInterval(this.workflowUpdateRecoveryTimer);
      this.workflowUpdateRecoveryTimer = undefined;
      if (this.workerHeartbeatCleanupTimer) clearInterval(this.workerHeartbeatCleanupTimer);
      this.workerHeartbeatCleanupTimer = undefined;
      if (this.workerHeartbeatLeaseTimer) clearInterval(this.workerHeartbeatLeaseTimer);
      this.workerHeartbeatLeaseTimer = undefined;
      const checks = [
        this.workflowUpdateRecoveryCheck,
        this.workerHeartbeatCleanupCheck,
        this.workerHeartbeatLeaseCheck,
      ].filter((check): check is Promise<void> => check !== undefined);
      const results = await Promise.allSettled(checks);
      const failures = results
        .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
        .map(result => result.reason);
      if (failures.length > 0) {
        throw new AggregateError(failures, 'History background checks failed while stopping');
      }
    })();
    return this.backgroundProcessorsStop;
  }

  async close(): Promise<void> {
    const results = await Promise.allSettled([
      this.stopBackgroundProcessors(),
      this.speculativeTasks.close(),
    ]);
    const failures = results
      .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
      .map(result => result.reason);
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) throw new AggregateError(failures, 'History service failed to close cleanly');
  }

  setScheduleChasmCoordinator(coordinator: ScheduleChasmCoordinator): void {
    this.schedules.setChasmCoordinator(coordinator);
  }

  // Schedule processing entry points used by the server's background processors and the CHASM
  // schedule library; the implementation lives in ScheduleService (./schedules/schedule-service.ts).
  reconcileSchedulesToChasm(): Promise<number> {
    return this.schedules.reconcileSchedulesToChasm();
  }

  processDueScheduleFromChasm(record: ScheduleRecord, now: number): Promise<number> {
    return this.schedules.processDueScheduleFromChasm(record, now);
  }

  processDueSchedules(...args: Parameters<ScheduleService['processDueSchedules']>): Promise<number> {
    return this.schedules.processDueSchedules(...args);
  }

  processScheduleExecutionOutcomes(): Promise<void> {
    return this.schedules.processScheduleExecutionOutcomes();
  }

  // Batch operation entry points used by the server's background processor and the AdminService;
  // the implementation lives in BatchOperationService (./batch-operations/batch-operation-service.ts).
  processDueBatchOperations(): Promise<number> {
    return this.batchOperations.processDueBatchOperations();
  }

  startAdminBatchOperation(
    request: Parameters<BatchOperationService['startAdminBatchOperation']>[0],
  ): Promise<{ workflowId: string }> {
    return this.batchOperations.startAdminBatchOperation(request);
  }

  // Rule expiration entry point used by the server's background processor; the implementation lives
  // in WorkflowRuleService (./workflow-rules/workflow-rule-service.ts).
  processDueWorkflowRuleExpirations(limit?: number): Promise<number> {
    return this.workflowRules.processDueWorkflowRuleExpirations(limit);
  }

  // Worker Deployment version drainage inputs used by the server's version lifecycle service; the
  // implementation lives in WorkerDeploymentService (./deployments/worker-deployment-service.ts).
  workerDeploymentVersionTaskQueueStats(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
    taskQueue: string,
    taskQueueType: number,
    now = Date.now(),
    windowMs = 30_000,
  ): Promise<TaskQueueStatsRecord> {
    return this.deployments.workerDeploymentVersionTaskQueueStats(
      namespaceId, deploymentName, buildId, taskQueue, taskQueueType, now, windowMs,
    );
  }

  workerDeploymentVersionHasOutstandingWorkflowExecutions(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<boolean> {
    return this.deployments.workerDeploymentVersionHasOutstandingWorkflowExecutions(namespaceId, deploymentName, buildId);
  }

  // Nexus HTTP entry points used by the server's Nexus HTTP handler (single-process and history roles);
  // the implementation lives in NexusService (./nexus/nexus-service.ts).
  handleNexusHttpRequestByNamespaceAndTaskQueue(
    namespaceName: string,
    taskQueue: string,
    service: string,
    operation: string,
    cancel: boolean,
    requestUrl: URL,
    requestHeaders: Record<string, string>,
    body: Uint8Array,
    signal?: AbortSignal,
  ): Promise<NexusHttpResponse> {
    return this.nexus.handleNexusHttpRequestByNamespaceAndTaskQueue(
      namespaceName, taskQueue, service, operation, cancel, requestUrl, requestHeaders, body, signal,
    );
  }

  handleNexusHttpRequest(
    endpointId: string,
    service: string,
    operation: string,
    cancel: boolean,
    requestUrl: URL,
    requestHeaders: Record<string, string>,
    body: Uint8Array,
    signal?: AbortSignal,
  ): Promise<NexusHttpResponse> {
    return this.nexus.handleNexusHttpRequest(endpointId, service, operation, cancel, requestUrl, requestHeaders, body, signal);
  }

  getNexusEndpointAuthorizationNamespace(endpointId: string): Promise<string> {
    return this.nexus.getNexusEndpointAuthorizationNamespace(endpointId);
  }

  completeNexusOperationFromCallback(
    namespaceName: string,
    callbackToken: string,
    operationState: string,
    body: Uint8Array,
    contentType: string,
    headers: Record<string, string>,
    signal?: AbortSignal,
  ): Promise<void> {
    return this.nexus.completeNexusOperationFromCallback(
      namespaceName, callbackToken, operationState, body, contentType, headers, signal,
    );
  }

  setActivityChasmCoordinator(coordinator: TemporalActivityChasmCoordinator): void {
    this.activityChasmCoordinator = coordinator;
  }

  setChasmExecutionTaskRefresher(refresher: (key: ChasmExecutionKey) => Promise<boolean>): void {
    this.chasmExecutionTaskRefresher = refresher;
  }

  setWorkerComputeConfigValidator(
    validator: (
      config: Record<string, unknown>,
      context: { namespaceId: string; namespaceName: string; deploymentName: string; buildId: string },
    ) => Promise<void>,
  ): void {
    this.workerComputeConfigValidator = validator;
  }

  setWorkerControllerTaskAddedHandler(
    handler: (
      namespaceId: string,
      businessId: string,
      taskQueue: string,
      taskQueueType: number,
      availableAt?: number,
    ) => Promise<unknown>,
  ): void {
    this.workerControllerTaskAddedHandler = handler;
  }

  setWorkerDeploymentVersionLifecycle(lifecycle: WorkerDeploymentVersionLifecycleService): void {
    this.deployments.workerDeploymentVersionLifecycle = lifecycle;
  }

  private async validateWorkerComputeConfig(
    config: Record<string, unknown>,
    context: { namespaceId: string; namespaceName: string; deploymentName: string; buildId: string },
  ): Promise<void> {
    try {
      await this.workerComputeConfigValidator?.(config, context);
    } catch (error) {
      throw new RpcError(status.INVALID_ARGUMENT,
        error instanceof Error ? error.message : 'Worker compute configuration is invalid');
    }
  }

  private routedOperation(
    serviceDefinition: Record<string, unknown>,
    methodName: string,
    operation: RpcOperation,
  ): RpcOperation {
    return this.historyShardRouter?.route(serviceDefinition, methodName, operation) ?? operation;
  }

  private startWorkflowExecutionFromProcessor(request: ScheduledWorkflowStartRequest): Promise<unknown> {
    return this.workflowOperationFromProcessor('startWorkflowExecution', request,
      rpcRequest => this.startWorkflowExecution(rpcRequest));
  }

  private startChildWorkflowFromProcessor(
    request: Parameters<WorkflowStarts['startWorkflowExecution']>[0], parent: ChildWorkflowStartSource,
  ): Promise<unknown> {
    return this.workflowOperationFromProcessor('startWorkflowExecution', request,
      rpcRequest => this.startWorkflowExecution(rpcRequest, undefined, parent), '', '', { parent });
  }

  private externalWorkflowFromProcessor(
    method: 'signalWorkflowExecution' | 'requestCancelWorkflowExecution', request: RpcRequest,
    external: ExternalWorkflowRequestSource,
  ): Promise<unknown> {
    return this.workflowOperationFromProcessor(method, request, rpcRequest => method === 'signalWorkflowExecution'
      ? this.signalWorkflowExecution(rpcRequest, external) : this.requestCancelWorkflowExecution(rpcRequest, external),
    '', '', { external });
  }

  private terminateWorkflowFromProcessor(request: RpcRequest): Promise<unknown> {
    return this.workflowOperationFromProcessor('terminateWorkflowExecution', request,
      rpcRequest => this.terminateWorkflowExecution(rpcRequest));
  }

  private async recordChildCompletionFromProcessor(
    parent: WorkflowKey, child: WorkflowKey, initiatedEventId: number, firstExecutionRunId: string,
  ): Promise<unknown> {
    const namespace = await this.asyncStore.getNamespaceById(parent.namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, 'Parent namespace was not found');
    const request = { namespace: namespace.name, workflowExecution: { workflowId: parent.workflowId, runId: parent.runId } };
    const childClose = { child, initiatedEventId, firstExecutionRunId };
    return this.workflowOperationFromProcessor('signalWorkflowExecution', request,
      () => this.childWorkflows.recordChildCompletion(parent, childClose), '', '', { childClose });
  }

  private async recordChildCompletionOnOwner(request: RpcRequest, childClose: NonNullable<InternalWorkflowSource['childClose']>): Promise<unknown> {
    const namespace = await this.getNamespaceAsync(request.namespace);
    const execution = request.workflowExecution as { workflowId?: string; runId?: string } | undefined;
    if (!execution?.workflowId || !execution.runId) throw new RpcError(status.INVALID_ARGUMENT, 'Parent execution is required');
    return this.childWorkflows.recordChildCompletion({ namespaceId: namespace.id, ...execution,
      workflowId: execution.workflowId, runId: execution.runId }, childClose);
  }

  /** Runs a batch job's per-target operation as an internal caller of the routed WorkflowService path. */
  private runBatchWorkflowOperation(
    operation: BatchWorkflowOperation,
    request: Parameters<BatchOperationServiceDependencies['runWorkflowOperation']>[1],
  ): Promise<unknown> {
    const operations: Record<BatchWorkflowOperation, RpcOperation> = {
      deleteActivityExecution: rpcRequest => this.deleteActivityExecution(rpcRequest),
      deleteNexusOperationExecution: rpcRequest => this.deleteNexusOperationExecution(rpcRequest),
      deleteWorkflowExecution: rpcRequest => this.deleteWorkflowExecution(rpcRequest),
      requestCancelActivityExecution: rpcRequest => this.requestCancelActivityExecution(rpcRequest),
      requestCancelNexusOperationExecution: rpcRequest => this.requestCancelNexusOperationExecution(rpcRequest),
      requestCancelWorkflowExecution: rpcRequest => this.requestCancelWorkflowExecution(rpcRequest),
      resetActivity: rpcRequest => this.resetActivity(rpcRequest),
      resetActivityExecution: rpcRequest => this.resetActivityExecution(rpcRequest),
      resetWorkflowExecution: rpcRequest => this.resetWorkflowExecution(rpcRequest),
      signalWorkflowExecution: rpcRequest => this.signalWorkflowExecution(rpcRequest),
      terminateActivityExecution: rpcRequest => this.terminateActivityExecution(rpcRequest),
      terminateNexusOperationExecution: rpcRequest => this.terminateNexusOperationExecution(rpcRequest),
      terminateWorkflowExecution: rpcRequest => this.terminateWorkflowExecution(rpcRequest),
      triggerWorkflowRule: rpcRequest => this.workflowRules.triggerWorkflowRule(rpcRequest),
      unpauseActivity: rpcRequest => this.unpauseActivity(rpcRequest),
      unpauseActivityExecution: rpcRequest => this.unpauseActivityExecution(rpcRequest),
      updateActivityExecutionOptions: rpcRequest => this.updateActivityExecutionOptions(rpcRequest),
      updateActivityOptions: rpcRequest => this.updateActivityOptions(rpcRequest),
      updateWorkflowExecutionOptions: rpcRequest => this.updateWorkflowExecutionOptions(rpcRequest),
    };
    return this.workflowOperationFromProcessor(
      operation,
      request,
      operations[operation],
      String(request.requestId ?? ''),
      String(request.workflowRuleScanJobId ?? ''),
    );
  }

  private workflowOperationFromProcessor(
    methodName: string,
    request: RpcRequest,
    operation: RpcOperation,
    internalRequestId = '',
    internalWorkflowRuleScanJobId = '',
    source?: InternalWorkflowSource,
  ): Promise<unknown> {
    const routedOperation = this.routedOperation(workflowServiceDefinition, methodName, operation);
    const metadata = new Metadata();
    if (internalRequestId) {
      metadata.set(internalRequestIdMetadataKey, Buffer.from(internalRequestId, 'utf8').toString('base64url'));
    }
    if (internalWorkflowRuleScanJobId) {
      metadata.set(internalWorkflowRuleScanJobIdMetadataKey, internalWorkflowRuleScanJobId);
    }
    if (source) metadata.set(internalWorkflowSourceMetadataKey, Buffer.from(JSON.stringify(source)).toString('base64url'));
    return Promise.resolve().then(() => routedOperation(request, () => false, {
      metadata, deadline: Date.now() + 60_000,
    })).catch((error: unknown) => {
      if (error instanceof Error && !(error instanceof RpcError) &&
        typeof (error as ServiceError).code === 'number' && (error as ServiceError).metadata instanceof Metadata) {
        const remote = error as ServiceError;
        throw new RpcError(remote.code, remote.details || remote.message);
      }
      throw error;
    });
  }

  handlers(trustForwardedPrincipalMetadata = false): UntypedServiceImplementation {
    const activityPrincipalFromMetadata = (metadata?: Metadata): ActivityExecutionPrincipalRecord | undefined =>
      principalFromMetadata(metadata) ?? (trustForwardedPrincipalMetadata
        ? forwardedPrincipalFromMetadata(metadata) : undefined);
    const requestWithInternalBatchId = (request: RpcRequest, metadata?: Metadata): RpcRequest => {
      if (!trustForwardedPrincipalMetadata ||
        (typeof request.requestId === 'string' && request.requestId.length > 0)) return request;
      const encodedRequestId = metadata?.get(internalRequestIdMetadataKey)[0];
      if (typeof encodedRequestId !== 'string' || !encodedRequestId) return request;
      const bytes = Buffer.from(encodedRequestId, 'base64url');
      if (bytes.length === 0 || bytes.toString('base64url') !== encodedRequestId) return request;
      const requestId = bytes.toString('utf8');
      if (!Buffer.from(requestId, 'utf8').equals(bytes)) return request;
      return requestId ? { ...request, requestId } : request;
    };
    const requestWithInternalWorkflowRuleScanJobId = (
      request: RpcRequest,
      metadata?: Metadata,
    ): RpcRequest & InternalWorkflowRuleScanJobIdField => {
      if (!trustForwardedPrincipalMetadata) {
        if (!request.workflowRuleScanJobId) return request;
        const { workflowRuleScanJobId: _ignored, ...publicRequest } = request;
        return publicRequest;
      }
      if (request.workflowRuleScanJobId) return request;
      const jobId = metadata?.get(internalWorkflowRuleScanJobIdMetadataKey)[0];
      return typeof jobId === 'string' && jobId ? { ...request, workflowRuleScanJobId: jobId } : request;
    };
    const operations: Record<string, RpcOperation> = {
      registerNamespace: request => this.registerNamespace(request),
      describeNamespace: request => this.describeNamespace(request),
      listNamespaces: request => this.listNamespaces(request),
      updateNamespace: request => this.updateNamespace(request),
      deprecateNamespace: request => this.deprecateNamespace(request),
      executeMultiOperation: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal =>
          this.executeMultiOperation(request, cancelled, signal)),
      startBatchOperation: request => this.batchOperations.startBatchOperation(request),
      stopBatchOperation: request => this.batchOperations.stopBatchOperation(request),
      describeBatchOperation: request => this.batchOperations.describeBatchOperation(request),
      listBatchOperations: request => this.batchOperations.listBatchOperations(request),
      createWorkerDeployment: request => this.deployments.createWorkerDeployment(request),
      createWorkerDeploymentVersion: request => this.deployments.createWorkerDeploymentVersion(request),
      describeWorkerDeployment: request => this.deployments.describeWorkerDeployment(request),
      describeWorkerDeploymentVersion: request => this.deployments.describeWorkerDeploymentVersion(request),
      listWorkerDeployments: request => this.deployments.listWorkerDeployments(request),
      describeDeployment: () => this.deprecatedDeploymentApi(),
      listDeployments: () => this.deprecatedDeploymentApi(),
      getDeploymentReachability: () => this.deprecatedDeploymentApi(),
      getCurrentDeployment: () => this.deprecatedDeploymentApi(),
      setCurrentDeployment: () => this.deprecatedDeploymentApi(),
      recordWorkerHeartbeat: (request, _cancelled, context) => this.recordWorkerHeartbeat(
        request, context?.metadata.get(principalTypeMetadataKey)[0],
      ),
      updateTaskQueueConfig: request => this.updateTaskQueueConfig(request),
      fetchWorkerConfig: request => this.fetchWorkerConfig(request),
      updateWorkerConfig: request => this.updateWorkerConfig(request),
      updateWorkerBuildIdCompatibility: request => this.withWorkerVersioningDataApisEnabled(
        request, () => this.versioningRules.updateWorkerBuildIdCompatibility(request),
      ),
      getWorkerBuildIdCompatibility: request => this.withWorkerVersioningDataApisEnabled(
        request, () => this.versioningRules.getWorkerBuildIdCompatibility(request),
      ),
      updateWorkerVersioningRules: request => this.withWorkerVersioningRuleApisEnabled(
        request, () => this.versioningRules.updateWorkerVersioningRules(request),
      ),
      getWorkerVersioningRules: request => this.withWorkerVersioningRuleApisEnabled(
        request, () => this.versioningRules.getWorkerVersioningRules(request),
      ),
      getWorkerTaskReachability: request => this.withWorkerVersioningDataApisEnabled(
        request, () => this.versioningRules.getWorkerTaskReachability(request, true), true,
      ),
      pollWorkflowExecutionTimeSkipping: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal =>
          this.timeSkipping.pollWorkflowExecutionTimeSkipping(request, cancelled, signal)),
      resetStickyTaskQueue: request => this.resetStickyTaskQueue(request),
      shutdownWorker: request => this.shutdownWorker(request),
      listTaskQueuePartitions: request => this.listTaskQueuePartitions(request),
      listWorkers: request => this.listWorkers(request),
      countWorkers: request => this.countWorkers(request),
      describeWorker: request => this.describeWorker(request),
      setWorkerDeploymentCurrentVersion: request => this.deployments.setWorkerDeploymentCurrentVersion(request),
      setWorkerDeploymentRampingVersion: request => this.deployments.setWorkerDeploymentRampingVersion(request),
      deleteWorkerDeployment: request => this.deployments.deleteWorkerDeployment(request),
      deleteWorkerDeploymentVersion: request => this.deployments.deleteWorkerDeploymentVersion(request),
      updateWorkerDeploymentVersionMetadata: request => this.deployments.updateWorkerDeploymentVersionMetadata(request),
      updateWorkerDeploymentVersionComputeConfig: request => this.deployments.updateWorkerDeploymentVersionComputeConfig(request),
      validateWorkerDeploymentVersionComputeConfig: request => this.deployments.validateWorkerDeploymentVersionComputeConfig(request),
      setWorkerDeploymentManager: request => this.deployments.setWorkerDeploymentManager(request),
      createWorkflowRule: request => this.workflowRules.withWorkflowRulesApiEnabled(
        request, 'CreateWorkflowRule', () => this.workflowRules.createWorkflowRule(request),
      ),
      describeWorkflowRule: request => this.workflowRules.withWorkflowRulesApiEnabled(
        request, 'DescribeWorkflowRule', () => this.workflowRules.describeWorkflowRule(request),
      ),
      deleteWorkflowRule: request => this.workflowRules.withWorkflowRulesApiEnabled(
        request, 'DeleteWorkflowRule', () => this.workflowRules.deleteWorkflowRule(request),
      ),
      listWorkflowRules: request => this.workflowRules.withWorkflowRulesApiEnabled(
        request, 'ListWorkflowRules', () => this.workflowRules.listWorkflowRules(request),
      ),
      triggerWorkflowRule: (request, _cancelled, context) => this.workflowRules.withWorkflowRulesApiEnabled(
        request, 'TriggerWorkflowRule', () => this.workflowRules.triggerWorkflowRule(
          requestWithInternalWorkflowRuleScanJobId(request, context?.metadata),
        ),
      ),
      startWorkflowExecution: (request, _cancelled, context) => {
        const parent = internalWorkflowSource(context?.metadata, trustForwardedPrincipalMetadata)?.parent;
        return parent ? this.startWorkflowExecution(request, undefined, parent) : this.startWorkflowExecutionRpc(request);
      },
      signalWithStartWorkflowExecution: request => this.signalWithStartWorkflowExecution(request),
      getWorkflowExecutionHistory: (request, cancelled, context) => {
        const clientName = context?.metadata.get('client-name')[0];
        const includeTransient = clientName !== 'temporal-cli' && clientName !== 'temporal-ui';
        return request.waitNewEvent === true
          ? withRpcCancellationSignal(cancelled, context?.onCancelled, signal =>
            this.getWorkflowExecutionHistory(request, false, signal, includeTransient))
          : this.getWorkflowExecutionHistory(request, false, undefined, includeTransient);
      },
      getWorkflowExecutionHistoryReverse: request => this.getWorkflowExecutionHistory(request, true),
      pollWorkflowTaskQueue: (request, cancelled, context) =>
        this.pollWorkflowTaskQueue(request, cancelled, context?.onCancelled),
      respondWorkflowTaskCompleted: request => this.respondWorkflowTaskCompleted(request),
      respondWorkflowTaskFailed: request => this.respondWorkflowTaskFailed(request),
      respondQueryTaskCompleted: request => this.respondQueryTaskCompleted(request),
      pollActivityTaskQueue: (request, cancelled, context) =>
        this.pollActivityTaskQueue(request, cancelled, context?.onCancelled,
          activityPrincipalFromMetadata(context?.metadata)),
      respondActivityTaskCompleted: (request, _cancelled, context) =>
        this.respondActivityTaskCompleted(request, activityPrincipalFromMetadata(context?.metadata)),
      respondActivityTaskCompletedById: (request, _cancelled, context) =>
        this.respondActivityTaskCompletedById(request, activityPrincipalFromMetadata(context?.metadata)),
      respondActivityTaskFailed: (request, _cancelled, context) =>
        this.respondActivityTaskFailed(request, activityPrincipalFromMetadata(context?.metadata)),
      respondActivityTaskFailedById: (request, _cancelled, context) =>
        this.respondActivityTaskFailedById(request, activityPrincipalFromMetadata(context?.metadata)),
      respondActivityTaskCanceled: (request, _cancelled, context) =>
        this.respondActivityTaskCanceled(request, activityPrincipalFromMetadata(context?.metadata)),
      respondActivityTaskCanceledById: (request, _cancelled, context) =>
        this.respondActivityTaskCanceledById(request, activityPrincipalFromMetadata(context?.metadata)),
      recordActivityTaskHeartbeat: (request, _cancelled, context) =>
        this.recordActivityTaskHeartbeat(request, activityPrincipalFromMetadata(context?.metadata)),
      recordActivityTaskHeartbeatById: (request, _cancelled, context) =>
        this.recordActivityTaskHeartbeatById(request, activityPrincipalFromMetadata(context?.metadata)),
      pollNexusTaskQueue: (request, cancelled, context) =>
        this.pollNexusTaskQueue(request, cancelled, context?.onCancelled),
      respondNexusTaskCompleted: request => this.nexus.respondNexusTaskCompleted(request),
      respondNexusTaskFailed: request => this.nexus.respondNexusTaskFailed(request),
      signalWorkflowExecution: (request, _cancelled, context) => {
        const source = internalWorkflowSource(context?.metadata, trustForwardedPrincipalMetadata);
        return source?.childClose ? this.recordChildCompletionOnOwner(request, source.childClose)
          : this.signalWorkflowExecution(request, source?.external);
      },
      requestCancelWorkflowExecution: (request, _cancelled, context) => this.requestCancelWorkflowExecution(
        request, internalWorkflowSource(context?.metadata, trustForwardedPrincipalMetadata)?.external),
      pauseWorkflowExecution: request => this.pauseWorkflowExecution(request),
      unpauseWorkflowExecution: request => this.unpauseWorkflowExecution(request),
      resetWorkflowExecution: request => this.resetWorkflowExecution(request),
      terminateWorkflowExecution: request => this.terminateWorkflowExecution(request),
      describeWorkflowExecution: request => this.describeWorkflowExecution(request),
      deleteWorkflowExecution: request => this.deleteWorkflowExecution(request),
      listOpenWorkflowExecutions: request => this.listOpenWorkflowExecutions(request),
      listClosedWorkflowExecutions: request => this.listClosedWorkflowExecutions(request),
      listWorkflowExecutions: request => this.listWorkflowExecutions(request),
      listArchivedWorkflowExecutions: request => this.archival.listArchivedWorkflowExecutions(request),
      scanWorkflowExecutions: request => this.listWorkflowExecutions(request),
      countWorkflowExecutions: request => this.countWorkflowExecutions(request),
      describeTaskQueue: request => this.describeTaskQueue(request),
      getClusterInfo: () => this.getClusterInfo(),
      getSystemInfo: () => this.getSystemInfo(),
      queryWorkflow: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled,
          signal => this.queryWorkflow(request, signal, context?.deadline)),
      updateWorkflowExecution: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal =>
          this.updateWorkflowExecution(request, cancelled, signal)),
      updateWorkflowExecutionOptions: request => this.updateWorkflowExecutionOptions(request),
      pollWorkflowExecutionUpdate: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal =>
          this.pollWorkflowExecutionUpdate(request, cancelled, signal)),
      createSchedule: request => this.schedules.createSchedule(request),
      describeSchedule: request => this.schedules.describeSchedule(request),
      updateSchedule: request => this.schedules.updateSchedule(request),
      patchSchedule: request => this.schedules.patchSchedule(request),
      listScheduleMatchingTimes: request => this.schedules.listScheduleMatchingTimes(request),
      deleteSchedule: request => this.schedules.deleteSchedule(request),
      listSchedules: request => this.schedules.listSchedules(request),
      countSchedules: request => this.schedules.countSchedules(request),
      startActivityExecution: (request, _cancelled, context) => this.withStandaloneActivityGate(request,
        rpcRequest => this.startActivityExecution(rpcRequest, activityPrincipalFromMetadata(context?.metadata))),
      describeActivityExecution: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal => this.withStandaloneActivityGate(request,
          rpcRequest => this.describeActivityExecution(rpcRequest, signal))),
      pollActivityExecution: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal => this.withStandaloneActivityGate(request,
          rpcRequest => this.pollActivityExecution(rpcRequest, signal))),
      listActivityExecutions: request => this.withStandaloneActivityGate(request,
        rpcRequest => this.listActivityExecutions(rpcRequest)),
      countActivityExecutions: request => this.withStandaloneActivityGate(request,
        rpcRequest => this.countActivityExecutions(rpcRequest)),
      requestCancelActivityExecution: (request, _cancelled, context) => this.withStandaloneActivityGate(request,
        rpcRequest => this.requestCancelActivityExecution(rpcRequest, activityPrincipalFromMetadata(context?.metadata))),
      terminateActivityExecution: (request, _cancelled, context) => this.withStandaloneActivityGate(request,
        rpcRequest => this.terminateActivityExecution(rpcRequest, activityPrincipalFromMetadata(context?.metadata))),
      deleteActivityExecution: request => this.withStandaloneActivityGate(request,
        rpcRequest => this.deleteActivityExecution(rpcRequest)),
      pauseActivityExecution: request => this.withStandaloneActivityGate(request,
        rpcRequest => this.pauseActivityExecution(rpcRequest), { allowWorkflowExecution: true, operatorCommand: true }),
      unpauseActivityExecution: request => this.withStandaloneActivityGate(request,
        rpcRequest => this.unpauseActivityExecution(rpcRequest), { allowWorkflowExecution: true, operatorCommand: true }),
      resetActivityExecution: request => this.withStandaloneActivityGate(request,
        rpcRequest => this.resetActivityExecution(rpcRequest), { allowWorkflowExecution: true, operatorCommand: true }),
      pauseActivity: request => this.pauseActivity(request),
      unpauseActivity: (request, _cancelled, context) =>
        this.unpauseActivity(requestWithInternalBatchId(request, context?.metadata)),
      updateActivityExecutionOptions: request => this.withStandaloneActivityGate(request,
        rpcRequest => this.updateActivityExecutionOptions(rpcRequest), { allowWorkflowExecution: true, operatorCommand: true }),
      resetActivity: (request, _cancelled, context) =>
        this.resetActivity(requestWithInternalBatchId(request, context?.metadata)),
      updateActivityOptions: (request, _cancelled, context) =>
        this.updateActivityOptions(requestWithInternalBatchId(request, context?.metadata)),
      getSearchAttributes: request => this.getSearchAttributes(request),
      startNexusOperationExecution: request => this.withStandaloneNexusOperationGate(request,
        rpcRequest => this.startNexusOperationExecution(rpcRequest)),
      describeNexusOperationExecution: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal => this.withStandaloneNexusOperationGate(request,
          rpcRequest => this.describeNexusOperationExecution(rpcRequest, signal))),
      pollNexusOperationExecution: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal => this.withStandaloneNexusOperationGate(request,
          rpcRequest => this.pollNexusOperationExecution(rpcRequest, signal))),
      listNexusOperationExecutions: request => this.withStandaloneNexusOperationGate(request,
        rpcRequest => this.listNexusOperationExecutions(rpcRequest)),
      countNexusOperationExecutions: request => this.withStandaloneNexusOperationGate(request,
        rpcRequest => this.countNexusOperationExecutions(rpcRequest)),
      requestCancelNexusOperationExecution: request => this.withStandaloneNexusOperationGate(request,
        rpcRequest => this.requestCancelNexusOperationExecution(rpcRequest)),
      terminateNexusOperationExecution: request => this.withStandaloneNexusOperationGate(request,
        rpcRequest => this.terminateNexusOperationExecution(rpcRequest)),
      deleteNexusOperationExecution: request => this.withStandaloneNexusOperationGate(request,
        rpcRequest => this.deleteNexusOperationExecution(rpcRequest)),
    };
    const handlers: UntypedServiceImplementation = {};
    for (const name of Object.keys(workflowServiceDefinition)) {
      const operation = operations[name];
      if (!operation) throw new Error(`WorkflowService RPC ${name} has no implementation`);
      const routed = this.routedOperation(workflowServiceDefinition, name, operation);
      handlers[name] = unary((request, cancelled, context) => {
        if (trustForwardedPrincipalMetadata || !context) return routed(request, cancelled, context);
        const metadata = context.metadata.clone();
        if (metadata.get(internalRequestIdMetadataKey).length === 0 &&
          metadata.get(internalWorkflowRuleScanJobIdMetadataKey).length === 0 &&
          metadata.get(internalWorkflowSourceMetadataKey).length === 0) return routed(request, cancelled, context);
        metadata.remove(internalRequestIdMetadataKey);
        metadata.remove(internalWorkflowRuleScanJobIdMetadataKey);
        metadata.remove(internalWorkflowSourceMetadataKey);
        return routed(request, cancelled, { ...context, metadata });
      });
    }
    return handlers;
  }

  matchingHandlers(): UntypedServiceImplementation {
    return {
      pollWorkflowTaskQueue: unary((request, cancelled) => this.trackMatchingWorkerPoll(
        request,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
        () => this.matchingPollWorkflowTaskQueue(request, cancelled),
      )),
      pollActivityTaskQueue: unary((request, cancelled) => this.trackMatchingWorkerPoll(
        request,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
        () => this.matchingPollActivityTaskQueue(request, cancelled),
      )),
      pollNexusTaskQueue: unary((request, cancelled) => this.trackMatchingWorkerPoll(
        request,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS,
        () => this.matchingPollNexusTaskQueue(request, cancelled),
      )),
      cancelOutstandingPoll: unary(request => this.matchingCancelOutstandingPoll(request)),
      cancelOutstandingWorkerPolls: unary(request => this.matchingCancelOutstandingWorkerPolls(request)),
      syncTaskQueueTask: unary(request => this.syncMatchingTask(request)),
    } as UntypedServiceImplementation;
  }

  historyHandlers(): UntypedServiceImplementation {
    const operations: Record<string, RpcOperation> = {
      refreshWorkflowTasks: request => this.refreshWorkflowTasks(request),
      recordWorkflowTaskStarted: request => this.recordWorkflowTaskStarted(request),
      pollSpeculativeWorkflowTask: request => this.pollSpeculativeWorkflowTask(request),
      recordActivityTaskStarted: (request, _cancelled, context) => this.recordActivityTaskStarted({
        ...request,
        resolvedPrincipal: request.resolvedPrincipal ?? principalFromMetadata(context?.metadata),
      }),
      recordNexusTaskStarted: request => this.recordNexusTaskStarted(request),
      prepareMatchingPoll: request => this.prepareMatchingPoll(request),
      getPollerScalingStats: request => this.getPollerScalingStats(request),
      evaluateMatchingTaskCandidates: request => this.evaluateMatchingTaskCandidates(request),
      listMatchingTaskSnapshots: request => this.listMatchingTaskSnapshots(request),
      applyReplicationSnapshot: request => this.applyHistoryReplicationSnapshot(request),
      queueTaskQueueUserDataReplication: request => this.queueHistoryTaskQueueUserDataReplication(request),
      handleNexusHttpRequest: (request, cancelled, context) =>
        this.nexus.handleHistoryNexusHttpRequest(request, cancelled, context?.onCancelled),
      getNexusEndpointAuthorizationNamespace: request =>
        this.nexus.getNexusEndpointAuthorizationNamespace(String(request.endpointId ?? '')),
      completeNexusOperationFromCallback: (request, cancelled, context) =>
        this.nexus.completeHistoryNexusCallback(request, cancelled, context?.onCancelled),
      signalWorkerControllerTaskAdded: request => this.signalWorkerControllerTaskAdded(request),
      registerFrontendHost: request => this.registerFrontendHost(request),
      countActiveFrontendHosts: request => this.countActiveFrontendHosts(request),
      removeFrontendHost: request => this.removeFrontendHost(request),
      registerClusterServiceMember: request => this.registerClusterServiceMember(request),
      removeClusterServiceMember: request => this.removeClusterServiceMember(request),
    };
    const directOperations = new Set([
      'registerFrontendHost',
      'countActiveFrontendHosts',
      'removeFrontendHost',
      'registerClusterServiceMember',
      'removeClusterServiceMember',
    ]);
    const handlers: UntypedServiceImplementation = {};
    for (const [name, operation] of Object.entries(operations)) {
      handlers[name] = unary(directOperations.has(name)
        ? operation
        : this.routedOperation(historyServiceDefinition, name, operation));
    }
    return handlers;
  }

  // Implemented by WorkflowTaskRefresh (./workflows/workflow-task-refresh.ts).
  refreshWorkflowTasks(
    request: Parameters<WorkflowTaskRefresh['refreshWorkflowTasks']>[0],
  ): Promise<Record<string, never>> {
    return this.taskRefresh.refreshWorkflowTasks(request);
  }

  refreshWorkflowTasksFromProcessor(key: WorkflowKey): Promise<void> {
    return this.taskRefresh.refreshWorkflowTasksFromProcessor(key);
  }

  // Implemented by InternalHistoryRpcs (./workflows/internal-history-rpcs.ts).
  private syncMatchingTask(
    request: Parameters<InternalHistoryRpcs['syncMatchingTask']>[0],
  ): Promise<Record<string, never>> {
    return this.internalRpcs.syncMatchingTask(request);
  }

  private registerFrontendHost(
    request: Parameters<InternalHistoryRpcs['registerFrontendHost']>[0],
  ): Promise<Record<string, never>> {
    return this.internalRpcs.registerFrontendHost(request);
  }

  private countActiveFrontendHosts(
    request: Parameters<InternalHistoryRpcs['countActiveFrontendHosts']>[0],
  ): Promise<{ count: number }> {
    return this.internalRpcs.countActiveFrontendHosts(request);
  }

  private removeFrontendHost(
    request: Parameters<InternalHistoryRpcs['removeFrontendHost']>[0],
  ): Promise<Record<string, never>> {
    return this.internalRpcs.removeFrontendHost(request);
  }

  private registerClusterServiceMember(
    request: Parameters<InternalHistoryRpcs['registerClusterServiceMember']>[0],
  ): Promise<Record<string, never>> {
    return this.internalRpcs.registerClusterServiceMember(request);
  }

  private removeClusterServiceMember(
    request: Parameters<InternalHistoryRpcs['removeClusterServiceMember']>[0],
  ): Promise<Record<string, never>> {
    return this.internalRpcs.removeClusterServiceMember(request);
  }

  private signalWorkerControllerTaskAdded(
    request: Parameters<InternalHistoryRpcs['signalWorkerControllerTaskAdded']>[0],
  ): Promise<Record<string, never>> {
    return this.internalRpcs.signalWorkerControllerTaskAdded(request);
  }

  private getPollerScalingStats(
    request: Parameters<InternalHistoryRpcs['getPollerScalingStats']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.getPollerScalingStats(request);
  }

  private prepareMatchingPoll(
    request: Parameters<InternalHistoryRpcs['prepareMatchingPoll']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.prepareMatchingPoll(request);
  }

  private evaluateMatchingTaskCandidates(
    request: Parameters<InternalHistoryRpcs['evaluateMatchingTaskCandidates']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.evaluateMatchingTaskCandidates(request);
  }

  private resetQueuedBadBinaryWorkflowTasks(namespace: NamespaceRecord, taskQueues: string[]): Promise<void> {
    return this.internalRpcs.resetQueuedBadBinaryWorkflowTasks(namespace, taskQueues);
  }

  private clearStaleStickyWorkflowTasksAsync(namespaceId: string, taskQueue: string): Promise<void> {
    return this.internalRpcs.clearStaleStickyWorkflowTasksAsync(namespaceId, taskQueue);
  }

  private listMatchingTaskSnapshots(
    request: Parameters<InternalHistoryRpcs['listMatchingTaskSnapshots']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.listMatchingTaskSnapshots(request);
  }

  private applyHistoryReplicationSnapshot(
    request: Parameters<InternalHistoryRpcs['applyHistoryReplicationSnapshot']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.applyHistoryReplicationSnapshot(request);
  }

  private queueHistoryTaskQueueUserDataReplication(
    request: Parameters<InternalHistoryRpcs['queueHistoryTaskQueueUserDataReplication']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.queueHistoryTaskQueueUserDataReplication(request);
  }

  private matchingPollWorkflowTaskQueue(
    request: Parameters<InternalHistoryRpcs['matchingPollWorkflowTaskQueue']>[0],
    cancelled: () => boolean,
  ): Promise<unknown> {
    return this.internalRpcs.matchingPollWorkflowTaskQueue(request, cancelled);
  }

  private matchingPollActivityTaskQueue(
    request: Parameters<InternalHistoryRpcs['matchingPollActivityTaskQueue']>[0],
    cancelled: () => boolean,
  ): Promise<unknown> {
    return this.internalRpcs.matchingPollActivityTaskQueue(request, cancelled);
  }

  private matchingPollNexusTaskQueue(
    request: Parameters<InternalHistoryRpcs['matchingPollNexusTaskQueue']>[0],
    cancelled: () => boolean,
  ): Promise<unknown> {
    return this.internalRpcs.matchingPollNexusTaskQueue(request, cancelled);
  }

  private matchingCancelOutstandingPoll(
    request: Parameters<InternalHistoryRpcs['matchingCancelOutstandingPoll']>[0],
  ): Promise<Record<string, never>> {
    return this.internalRpcs.matchingCancelOutstandingPoll(request);
  }

  private matchingCancelOutstandingWorkerPolls(
    request: Parameters<InternalHistoryRpcs['matchingCancelOutstandingWorkerPolls']>[0],
  ): Promise<{ cancelledCount: number }> {
    return this.internalRpcs.matchingCancelOutstandingWorkerPolls(request);
  }

  private trackMatchingWorkerPoll<T>(
    request: Parameters<InternalHistoryRpcs['trackMatchingWorkerPoll']>[0],
    taskQueueType: number,
    poll: () => Promise<T>,
  ): Promise<T> {
    return this.internalRpcs.trackMatchingWorkerPoll<T>(request, taskQueueType, poll);
  }

  private pollSpeculativeWorkflowTask(
    request: Parameters<InternalHistoryRpcs['pollSpeculativeWorkflowTask']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.pollSpeculativeWorkflowTask(request);
  }

  private recordWorkflowTaskStarted(
    request: Parameters<InternalHistoryRpcs['recordWorkflowTaskStarted']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.recordWorkflowTaskStarted(request);
  }

  private recordActivityTaskStarted(
    request: Parameters<InternalHistoryRpcs['recordActivityTaskStarted']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.recordActivityTaskStarted(request);
  }

  private recordNexusTaskStarted(
    request: Parameters<InternalHistoryRpcs['recordNexusTaskStarted']>[0],
  ): Promise<Record<string, unknown>> {
    return this.internalRpcs.recordNexusTaskStarted(request);
  }

  // Implemented by WorkerRegistry (./workflows/workers.ts).
  private workerSessionInfoForPollRequest(
    request: Parameters<WorkerRegistry['workerSessionInfoForPollRequest']>[0],
  ): ReturnType<WorkerRegistry['workerSessionInfoForPollRequest']> {
    return this.workers.workerSessionInfoForPollRequest(request);
  }

  private workflowTaskSessionInfo(
    history: readonly Uint8Array[],
    startedEventId: number,
  ): ReturnType<WorkerRegistry['workflowTaskSessionInfo']> {
    return this.workers.workflowTaskSessionInfo(history, startedEventId);
  }

  private workflowSessionBinding(
    record: WorkflowRecord,
    history: Uint8Array[],
  ): ReturnType<WorkerRegistry['workflowSessionBinding']> {
    return this.workers.workflowSessionBinding(record, history);
  }

  private workflowSessionInfoAtHistoryPoint(
    history: Uint8Array[],
  ): ReturnType<WorkerRegistry['workflowSessionInfoAtHistoryPoint']> {
    return this.workers.workflowSessionInfoAtHistoryPoint(history);
  }

  private inheritedSessionWorkerLossTimeout(
    key: WorkflowKey,
    sessionInfo: Parameters<WorkerRegistry['inheritedSessionWorkerLossTimeout']>[1],
    firstTaskAvailableAt: number,
    triggerEventId = 0,
  ): NewTask | undefined {
    return this.workers.inheritedSessionWorkerLossTimeout(key, sessionInfo, firstTaskAvailableAt, triggerEventId);
  }

  private workerCanStartWorkflowSessionTask(
    record: WorkflowRecord,
    history: readonly Uint8Array[],
    workerSessionInfo?: Parameters<WorkerRegistry['workerCanStartWorkflowSessionTask']>[2],
  ): boolean {
    return this.workers.workerCanStartWorkflowSessionTask(record, history, workerSessionInfo);
  }

  private workerCanStartSessionActivity(
    record: WorkflowRecord,
    history: readonly Uint8Array[],
    scheduled: Parameters<WorkerRegistry['workerCanStartSessionActivity']>[2],
    workerSessionInfo?: Parameters<WorkerRegistry['workerCanStartSessionActivity']>[3],
  ): boolean {
    return this.workers.workerCanStartSessionActivity(record, history, scheduled, workerSessionInfo);
  }

  private activitySessionWorkerQueue(
    history: Uint8Array[],
    scheduled: Parameters<WorkerRegistry['activitySessionWorkerQueue']>[1],
  ): string | undefined {
    return this.workers.activitySessionWorkerQueue(history, scheduled);
  }

  private workflowSessionActivityScheduledEventIds(history: Uint8Array[]): number[] {
    return this.workers.workflowSessionActivityScheduledEventIds(history);
  }

  private sessionWorkerActivityState(
    record: WorkflowRecord,
    sessionInfo: Parameters<WorkerRegistry['sessionWorkerActivityState']>[1],
    bindingStartedAt: number,
    now: number,
  ): Promise<{ workerIsShuttingDown: boolean; lastActivityAt: number }> {
    return this.workers.sessionWorkerActivityState(record, sessionInfo, bindingStartedAt, now);
  }

  private processSessionWorkerLossTimeout(
    task: LeasedTask,
    record: WorkflowRecord,
    history: Uint8Array[],
  ): Promise<void> {
    return this.workers.processSessionWorkerLossTimeout(task, record, history);
  }

  private workerHeartbeatInfo(record: WorkerHeartbeatRecord): ReturnType<WorkerRegistry['workerHeartbeatInfo']> {
    return this.workers.workerHeartbeatInfo(record);
  }

  private getActiveWorkerHeartbeat(
    namespaceId: string,
    workerInstanceKey: string,
    now = Date.now(),
  ): Promise<WorkerHeartbeatRecord | undefined> {
    return this.workers.getActiveWorkerHeartbeat(namespaceId, workerInstanceKey, now);
  }

  private cleanupExpiredWorkerHeartbeats(): Promise<void> {
    return this.workers.cleanupExpiredWorkerHeartbeats();
  }

  private cleanupExpiredWorkerHeartbeatGroups(): Promise<void> {
    return this.workers.cleanupExpiredWorkerHeartbeatGroups();
  }

  private recordWorkerHeartbeat(
    request: Parameters<WorkerRegistry['recordWorkerHeartbeat']>[0],
    principalType: unknown,
  ): Promise<unknown> {
    return this.workers.recordWorkerHeartbeat(request, principalType);
  }

  private fetchWorkerConfig(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IFetchWorkerConfigRequest>,
  ): Promise<unknown> {
    return this.workers.fetchWorkerConfig(request);
  }

  private updateWorkerConfig(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUpdateWorkerConfigRequest>,
  ): Promise<unknown> {
    return this.workers.updateWorkerConfig(request);
  }

  private listWorkers(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListWorkersRequest>,
  ): Promise<unknown> {
    return this.workers.listWorkers(request);
  }

  private countWorkers(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ICountWorkersRequest>,
  ): Promise<unknown> {
    return this.workers.countWorkers(request);
  }

  private describeWorker(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDescribeWorkerRequest>,
  ): Promise<unknown> {
    return this.workers.describeWorker(request);
  }

  private shutdownWorker(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IShutdownWorkerRequest>,
  ): Promise<unknown> {
    return this.workers.shutdownWorker(request);
  }

  // Implemented by WorkerVersioningDispatch (./workflows/worker-versioning.ts).
  private assertWorkerVersioningWorkflowApisEnabled(
    namespaceName: string,
    capabilities: Parameters<WorkerVersioningDispatch['assertWorkerVersioningWorkflowApisEnabled']>[1],
  ): void {
    return this.versioningDispatch.assertWorkerVersioningWorkflowApisEnabled(namespaceName, capabilities);
  }

  private deprecatedDeploymentApi(): never {
    return this.versioningDispatch.deprecatedDeploymentApi();
  }

  private withWorkerVersioningDataApisEnabled(
    request: Parameters<WorkerVersioningDispatch['withWorkerVersioningDataApisEnabled']>[0],
    operation: () => Promise<unknown>,
    rulesError = false,
  ): Promise<unknown> {
    return this.versioningDispatch.withWorkerVersioningDataApisEnabled(request, operation, rulesError);
  }

  private withWorkerVersioningRuleApisEnabled(
    request: Parameters<WorkerVersioningDispatch['withWorkerVersioningRuleApisEnabled']>[0],
    operation: () => Promise<unknown>,
  ): Promise<unknown> {
    return this.versioningDispatch.withWorkerVersioningRuleApisEnabled(request, operation);
  }

  private workerDeploymentTargetFromValue(value: unknown, deploymentNameHint = ''): WorkerDeploymentTarget | undefined {
    return this.versioningDispatch.workerDeploymentTargetFromValue(value, deploymentNameHint);
  }

  private workerDeploymentVersionTargetFromOverride(value: unknown): WorkerDeploymentTarget | undefined {
    return this.versioningDispatch.workerDeploymentVersionTargetFromOverride(value);
  }

  private workflowOptionsWithCurrentPinnedVersionAsync(
    record: WorkflowRecord,
    options: Parameters<WorkerVersioningDispatch['workflowOptionsWithCurrentPinnedVersionAsync']>[1],
  ): ReturnType<WorkerVersioningDispatch['workflowOptionsWithCurrentPinnedVersionAsync']> {
    return this.versioningDispatch.workflowOptionsWithCurrentPinnedVersionAsync(record, options);
  }

  private validateWorkerDeploymentVersionOverrideAsync(
    namespaceId: string,
    taskQueue: string,
    value: unknown,
  ): Promise<WorkerDeploymentVersionReactivationCandidate | undefined> {
    return this.versioningDispatch.validateWorkerDeploymentVersionOverrideAsync(namespaceId, taskQueue, value);
  }

  private reactivateWorkerDeploymentVersionAsync(
    candidate: WorkerDeploymentVersionReactivationCandidate | undefined,
  ): Promise<void> {
    return this.versioningDispatch.reactivateWorkerDeploymentVersionAsync(candidate);
  }

  private workflowVersioningState(
    history: readonly Uint8Array[],
  ): ReturnType<WorkerVersioningDispatch['workflowVersioningState']> {
    return this.versioningDispatch.workflowVersioningState(history);
  }

  private deploymentVersionPollsTaskQueueAsync(
    namespaceId: string,
    target: WorkerDeploymentTarget,
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<boolean> {
    return this.versioningDispatch.deploymentVersionPollsTaskQueueAsync(namespaceId, target, taskQueue, taskQueueType, transaction);
  }

  private deploymentHasTaskQueuePollerAsync(
    namespaceId: string,
    deploymentName: string,
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<boolean> {
    return this.versioningDispatch.deploymentHasTaskQueuePollerAsync(namespaceId, deploymentName, taskQueue, taskQueueType, transaction);
  }

  private workerDeploymentRoutingInfoFromMatchingAsync(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<WorkerDeploymentRoutingInfo | undefined> {
    return this.versioningDispatch.workerDeploymentRoutingInfoFromMatchingAsync(namespaceId, taskQueue, taskQueueType);
  }

  private workflowDeploymentTargetAsync(
    namespaceId: string,
    workflow: WorkflowRecord,
    history: Uint8Array[],
    taskKind: NewTask['kind'],
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<WorkerDeploymentTarget | undefined> {
    return this.versioningDispatch.workflowDeploymentTargetAsync(namespaceId, workflow, history, taskKind, taskQueue, taskQueueType, transaction);
  }

  private canWorkerLeaseTaskAsync(
    namespaceId: string,
    task: LeasedTask,
    workflow: WorkflowRecord,
    deploymentOptions: Parameters<WorkerVersioningDispatch['canWorkerLeaseTaskAsync']>[3],
    buildIdCapabilities: Parameters<WorkerVersioningDispatch['canWorkerLeaseTaskAsync']>[4],
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
    candidateHistory?: readonly Uint8Array[],
  ): Promise<boolean> {
    return this.versioningDispatch.canWorkerLeaseTaskAsync(namespaceId, task, workflow, deploymentOptions, buildIdCapabilities, taskQueue, taskQueueType, transaction, candidateHistory);
  }

  private workflowAssignedBuildIdAsync(
    namespaceId: string,
    taskQueue: string,
    history: Uint8Array[],
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<string> {
    return this.versioningDispatch.workflowAssignedBuildIdAsync(namespaceId, taskQueue, history, transaction);
  }

  private assignmentRuleBuildIdAsync(
    namespaceId: string,
    taskQueue: string,
    runId: string,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<string> {
    return this.versioningDispatch.assignmentRuleBuildIdAsync(namespaceId, taskQueue, runId, transaction);
  }

  private legacyBuildIdCanReceiveTaskAsync(
    namespaceId: string,
    taskQueue: string,
    assignedBuildId: string,
    workerBuildId: string,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<boolean> {
    return this.versioningDispatch.legacyBuildIdCanReceiveTaskAsync(namespaceId, taskQueue, assignedBuildId, workerBuildId, transaction);
  }

  private workflowExecutionVersioningInfo(
    history: Uint8Array[],
    revisionNumber = 0,
    workflow?: WorkflowRecord,
  ): ReturnType<WorkerVersioningDispatch['workflowExecutionVersioningInfo']> {
    return this.versioningDispatch.workflowExecutionVersioningInfo(history, revisionNumber, workflow);
  }

  private workflowVersioningInheritance(
    sourceWorkflow: WorkflowRecord,
    history: Uint8Array[],
    taskQueue: string,
    transition: 'child' | 'continue-as-new' | 'retry' | 'cron',
    initialVersioningBehavior = temporal.api.enums.v1.ContinueAsNewVersioningBehavior.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED,
    targetNamespaceId = sourceWorkflow.namespaceId,
  ): ReturnType<WorkerVersioningDispatch['workflowVersioningInheritance']> {
    return this.versioningDispatch.workflowVersioningInheritance(sourceWorkflow, history, taskQueue, transition, initialVersioningBehavior, targetNamespaceId);
  }



  private workflowTaskDispatchRevisionNumberAsync(
    namespaceId: string,
    workflow: WorkflowRecord,
    deploymentOptions: Parameters<WorkerVersioningDispatch['workflowTaskDispatchRevisionNumberAsync']>[2],
    pollerTaskQueue: string,
    transaction: AsyncTaskStartTransactionContext,
  ): Promise<number> {
    return this.versioningDispatch.workflowTaskDispatchRevisionNumberAsync(namespaceId, workflow, deploymentOptions, pollerTaskQueue, transaction);
  }

  private workflowTaskDispatchVersioningTransitionAsync(
    namespaceId: string,
    workflow: WorkflowRecord,
    deploymentOptions: Parameters<WorkerVersioningDispatch['workflowTaskDispatchVersioningTransitionAsync']>[2],
    transaction: AsyncTaskStartTransactionContext,
  ): Promise<WorkflowVersioningTransitionUpdate | undefined> {
    return this.versioningDispatch.workflowTaskDispatchVersioningTransitionAsync(namespaceId, workflow, deploymentOptions, transaction);
  }

  private sameWorkerDeploymentTarget(
    left: WorkerDeploymentTarget | undefined,
    right: WorkerDeploymentTarget | undefined,
  ): boolean {
    return this.versioningDispatch.sameWorkerDeploymentTarget(left, right);
  }

  // Implemented by DueTaskProcessor (./workflows/due-tasks.ts).
  private maybeDispatchWorkflowHeartbeatNotification(
    key: WorkflowKey,
    appendedInputEvents: readonly Uint8Array[],
  ): Promise<void> {
    return this.dueTasks.maybeDispatchWorkflowHeartbeatNotification(key, appendedInputEvents);
  }

  processDueTimers(options: {
    skipInternalTransferTasks?: boolean;
    skipTimerAndTimeoutTasks?: boolean;
    shouldStop?: () => boolean;
  } = {}): Promise<number> {
    return this.dueTasks.processDueTimers(options);
  }

  processCassandraTimerTask(task: LeasedTask): Promise<void> {
    return this.dueTasks.processCassandraTimerTask(task);
  }

  processCassandraInternalTransferTask(task: LeasedTask): Promise<void> {
    switch (task.kind) {
      case 'child-start': return this.processChildStartTask(task);
      case 'child-close': return this.processChildCloseTask(task);
      case 'parent-close': return this.processParentCloseTask(task);
      case 'external-signal':
      case 'external-cancel': return this.processExternalWorkflowTask(task);
      default: throw new TypeError(`Unsupported Cassandra internal transfer task kind: ${task.kind}`);
    }
  }

  processDueWorkflowRetention(now: number, limit: number): Promise<number> {
    return this.dueTasks.processDueWorkflowRetention(now, limit);
  }

  // Implemented by ChildWorkflows (./workflows/child-workflows.ts).
  private processChildStartTask(task: LeasedTask): Promise<void> {
    return this.childWorkflows.processChildStartTask(task);
  }

  private processChildCloseTask(task: LeasedTask): Promise<void> {
    return this.childWorkflows.processChildCloseTask(task);
  }

  private processParentCloseTask(task: LeasedTask): Promise<void> {
    return this.childWorkflows.processParentCloseTask(task);
  }

  private applyChildParentClosePolicy(taskToken: string, child: WorkflowRecord, policy: number): Promise<void> {
    return this.childWorkflows.applyChildParentClosePolicy(taskToken, child, policy);
  }

  private processExternalWorkflowTask(task: LeasedTask): Promise<void> {
    return this.childWorkflows.processExternalWorkflowTask(task);
  }

  private pendingChildExecutions(history: Uint8Array[]): Array<Record<string, unknown>> {
    return this.childWorkflows.pendingChildExecutions(history);
  }

  private pendingChildStartTasks(history: Uint8Array[], key: WorkflowKey): NewTask[] {
    return this.childWorkflows.pendingChildStartTasks(history, key);
  }

  private childCloseTasks(record: WorkflowRecord, history: readonly Uint8Array[]): NewTask[] {
    return this.childWorkflows.childCloseTasks(record, history);
  }

  private parentCloseTasks(record: WorkflowRecord, history: readonly Uint8Array[]): NewTask[] {
    return this.childWorkflows.parentCloseTasks(record, history);
  }

  // Implemented by TimeoutProcessor (./workflows/timeouts.ts).
  private processTimeoutTask(task: LeasedTask): Promise<void> {
    return this.timeouts.processTimeoutTask(task);
  }

  private processActivityTimeout(
    task: LeasedTask & { workerHeartbeatLeaseTimeoutMs?: number },
    record: WorkflowRecord,
    history: Uint8Array[],
  ): Promise<void> {
    return this.timeouts.processActivityTimeout(task, record, history);
  }

  private activityTimeoutTasksAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    scheduledEventId: number,
    scheduled: Parameters<TimeoutProcessor['activityTimeoutTasksAsync']>[3],
    now: number,
    stateOverride?: Parameters<TimeoutProcessor['activityTimeoutTasksAsync']>[5],
    optionsOverride?: Parameters<TimeoutProcessor['activityTimeoutTasksAsync']>[6],
  ): Promise<NewTask[]> {
    return this.timeouts.activityTimeoutTasksAsync(
      record, history, scheduledEventId, scheduled, now, stateOverride, optionsOverride,
    );
  }

  // Implemented by StandaloneActivities (./workflows/standalone-activities.ts).
  private listStandaloneActivityBatchTargets(
    namespaceId: string,
    plan: WorkflowFilter,
    maximumExecutionCount: number,
    activityType = '',
  ): Promise<Array<{ activityId: string; activityType: string; runId: string }>> {
    return this.standaloneActivities.listStandaloneActivityBatchTargets(namespaceId, plan, maximumExecutionCount, activityType);
  }

  private startActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IStartActivityExecutionRequest>,
    startedByPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.standaloneActivities.startActivityExecution(request, startedByPrincipal);
  }

  private describeActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDescribeActivityExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.standaloneActivities.describeActivityExecution(request, signal);
  }

  private pollActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPollActivityExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.standaloneActivities.pollActivityExecution(request, signal);
  }

  private preferredChasmActivityExecution(request: Parameters<StandaloneActivities['preferredChasmActivityExecution']>[0]): Promise<{
    execution: ChasmExecutionRecord;
    state: ChasmActivityState;
  } | undefined> {
    return this.standaloneActivities.preferredChasmActivityExecution(request);
  }

  private isChasmActivityClosed(execution: ChasmExecutionRecord, state: ChasmActivityState): boolean {
    return this.standaloneActivities.isChasmActivityClosed(execution, state);
  }

  private listActivityExecutions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListActivityExecutionsRequest>,
  ): Promise<unknown> {
    return this.standaloneActivities.listActivityExecutions(request);
  }

  private countActivityExecutions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ICountActivityExecutionsRequest>,
  ): Promise<unknown> {
    return this.standaloneActivities.countActivityExecutions(request);
  }

  private activityExecutionListInfos(records: WorkflowRecord[]): Promise<Record<string, unknown>[]> {
    return this.standaloneActivities.activityExecutionListInfos(records);
  }

  private withStandaloneActivityGate(
    request: Parameters<StandaloneActivities['withStandaloneActivityGate']>[0],
    operation: Parameters<StandaloneActivities['withStandaloneActivityGate']>[1],
    options: { allowWorkflowExecution?: boolean; operatorCommand?: boolean } = {},
  ): Promise<unknown> {
    return this.standaloneActivities.withStandaloneActivityGate(request, operation, options);
  }

  private standaloneActivityWorkflowId(activityId: string): string {
    return this.standaloneActivities.standaloneActivityWorkflowId(activityId);
  }

  private getStandaloneActivityAsync(
    request: Parameters<StandaloneActivities['getStandaloneActivityAsync']>[0],
  ): Promise<{ record: WorkflowRecord; history: Uint8Array[] }> {
    return this.standaloneActivities.getStandaloneActivityAsync(request);
  }

  private getStandaloneActivityRecordAsync(
    request: Parameters<StandaloneActivities['getStandaloneActivityRecordAsync']>[0],
  ): Promise<WorkflowRecord> {
    return this.standaloneActivities.getStandaloneActivityRecordAsync(request);
  }

  private latestStandaloneActivitySchedule(
    history: Uint8Array[],
  ): ReturnType<StandaloneActivities['latestStandaloneActivitySchedule']> {
    return this.standaloneActivities.latestStandaloneActivitySchedule(history);
  }

  private requestCancelActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRequestCancelActivityExecutionRequest>,
    principal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.standaloneActivities.requestCancelActivityExecution(request, principal);
  }

  private terminateActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ITerminateActivityExecutionRequest>,
    principal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.standaloneActivities.terminateActivityExecution(request, principal);
  }

  private deleteActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDeleteActivityExecutionRequest>,
  ): Promise<unknown> {
    return this.standaloneActivities.deleteActivityExecution(request);
  }

  // Implemented by StandaloneNexusOperations (./workflows/standalone-nexus-operations.ts).
  private listStandaloneNexusOperationBatchTargets(
    namespaceId: string,
    plan: WorkflowFilter,
    maximumExecutionCount: number,
  ): Promise<Array<{ operationId: string; runId: string }>> {
    return this.standaloneNexus.listStandaloneNexusOperationBatchTargets(namespaceId, plan, maximumExecutionCount);
  }

  private withStandaloneNexusOperationGate(
    request: Parameters<StandaloneNexusOperations['withStandaloneNexusOperationGate']>[0],
    operation: Parameters<StandaloneNexusOperations['withStandaloneNexusOperationGate']>[1],
  ): Promise<unknown> {
    return this.standaloneNexus.withStandaloneNexusOperationGate(request, operation);
  }

  private startNexusOperationExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IStartNexusOperationExecutionRequest>,
  ): Promise<unknown> {
    return this.standaloneNexus.startNexusOperationExecution(request);
  }

  private describeNexusOperationExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDescribeNexusOperationExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.standaloneNexus.describeNexusOperationExecution(request, signal);
  }

  private pollNexusOperationExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPollNexusOperationExecutionRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.standaloneNexus.pollNexusOperationExecution(request, signal);
  }

  private listNexusOperationExecutions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListNexusOperationExecutionsRequest>,
  ): Promise<unknown> {
    return this.standaloneNexus.listNexusOperationExecutions(request);
  }

  private countNexusOperationExecutions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ICountNexusOperationExecutionsRequest>,
  ): Promise<unknown> {
    return this.standaloneNexus.countNexusOperationExecutions(request);
  }

  private requestCancelNexusOperationExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRequestCancelNexusOperationExecutionRequest>,
  ): Promise<unknown> {
    return this.standaloneNexus.requestCancelNexusOperationExecution(request);
  }

  private terminateNexusOperationExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ITerminateNexusOperationExecutionRequest>,
  ): Promise<unknown> {
    return this.standaloneNexus.terminateNexusOperationExecution(request);
  }

  private deleteNexusOperationExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDeleteNexusOperationExecutionRequest>,
  ): Promise<unknown> {
    return this.standaloneNexus.deleteNexusOperationExecution(request);
  }

  private standaloneNexusWorkflowId(operationId: string): string {
    return this.standaloneNexus.standaloneNexusWorkflowId(operationId);
  }

  private standaloneNexusOperationId(record: WorkflowRecord): string {
    return this.standaloneNexus.standaloneNexusOperationId(record);
  }

  // Implemented by StandaloneExecutionQueries (./workflows/standalone-execution-queries.ts).
  private parseNexusOperationVisibilityQuery(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<WorkflowFilter> {
    return this.standaloneQueries.parseNexusOperationVisibilityQuery(query, namespaceId, queryTime);
  }

  private parseNexusOperationCountQueryAsync(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<{ filter: WorkflowFilter; groupByAttribute?: string }> {
    return this.standaloneQueries.parseNexusOperationCountQueryAsync(query, namespaceId, queryTime);
  }

  private nexusOperationExecutionStatusGroupValue(value: WorkflowStatus): string | undefined {
    return this.standaloneQueries.nexusOperationExecutionStatusGroupValue(value);
  }

  private nexusOperationExecutionPageQuery(plan: WorkflowFilter): WorkflowFilter {
    return this.standaloneQueries.nexusOperationExecutionPageQuery(plan);
  }

  private nexusOperationExecutionQueryValue(
    info: Record<string, unknown>,
    record: WorkflowRecord,
    attributeName: string,
  ): string | number | undefined {
    return this.standaloneQueries.nexusOperationExecutionQueryValue(info, record, attributeName);
  }

  private nexusOperationExecutionStatusName(value: unknown): string | undefined {
    return this.standaloneQueries.nexusOperationExecutionStatusName(value);
  }

  private parseActivityExecutionVisibilityQuery(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<WorkflowFilter> {
    return this.standaloneQueries.parseActivityExecutionVisibilityQuery(query, namespaceId, queryTime);
  }

  private parseActivityExecutionCountQueryAsync(
    query: string,
    namespaceId: string,
    queryTime: number,
  ): Promise<{ filter: WorkflowFilter; groupByStatus: boolean }> {
    return this.standaloneQueries.parseActivityExecutionCountQueryAsync(query, namespaceId, queryTime);
  }

  private activityExecutionQueryNeedsHistory(
    plan: WorkflowFilter,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): boolean {
    return this.standaloneQueries.activityExecutionQueryNeedsHistory(plan, localAttributes);
  }

  private activityExecutionQueryHasLocalPredicate(
    expression: VisibilityQueryExpression | undefined,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): boolean {
    return this.standaloneQueries.activityExecutionQueryHasLocalPredicate(expression, localAttributes);
  }

  private isActivityExecutionQueryAttribute(
    attributeName: string,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): boolean {
    return this.standaloneQueries.isActivityExecutionQueryAttribute(attributeName, localAttributes);
  }

  private activityExecutionPageQuery(plan: WorkflowFilter): WorkflowFilter {
    return this.standaloneQueries.activityExecutionPageQuery(plan);
  }

  private activityExecutionStoreQueryMatchSets(
    namespaceId: string,
    expression: VisibilityQueryExpression,
    workflowType: string = standaloneActivityWorkflowType,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
  ): Promise<Map<string, Set<string>>> {
    return this.standaloneQueries.activityExecutionStoreQueryMatchSets(namespaceId, expression, workflowType, localAttributes);
  }

  private activityExecutionQueryResults(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
  ): Promise<StandaloneExecutionQueryResult[]> {
    return this.standaloneQueries.activityExecutionQueryResults(namespaceId, plan, filter);
  }

  private standaloneExecutionQueryResults(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
  ): Promise<StandaloneExecutionQueryResult[]> {
    return this.standaloneQueries.standaloneExecutionQueryResults(namespaceId, plan, filter, options);
  }

  private standaloneExecutionQueryCount(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
  ): Promise<number> {
    return this.standaloneQueries.standaloneExecutionQueryCount(namespaceId, plan, filter, options);
  }

  private standaloneExecutionQueryGroupCounts(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
    groupValue: (match: StandaloneExecutionQueryResult) => string | undefined,
  ): Promise<Array<{ value: string; count: number }>> {
    return this.standaloneQueries.standaloneExecutionQueryGroupCounts(namespaceId, plan, filter, options, groupValue);
  }

  private standaloneExecutionQueryPage(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    offset: number,
    pageSize: number,
    options: StandaloneExecutionQueryOptions,
    cursor?: WorkflowListCursor,
  ): Promise<{ executions: StandaloneExecutionQueryResult[]; hasMore: boolean; nextCursor?: WorkflowListCursor }> {
    return this.standaloneQueries.standaloneExecutionQueryPage(namespaceId, plan, filter, offset, pageSize, options, cursor);
  }

  private standaloneExecutionQueryMatches(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    options: StandaloneExecutionQueryOptions,
    initialCursor?: WorkflowListCursor,
  ): AsyncGenerator<StandaloneExecutionQueryResult> {
    return this.standaloneQueries.standaloneExecutionQueryMatches(namespaceId, plan, filter, options, initialCursor);
  }

  private activityExecutionQueryPage(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
    offset: number,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<{ executions: Record<string, unknown>[]; hasMore: boolean; nextCursor?: WorkflowListCursor }> {
    return this.standaloneQueries.activityExecutionQueryPage(namespaceId, plan, filter, offset, pageSize, cursor);
  }

  private activityExecutionQueryCount(
    namespaceId: string,
    plan: WorkflowFilter,
    filter: WorkflowFilter,
  ): Promise<number> {
    return this.standaloneQueries.activityExecutionQueryCount(namespaceId, plan, filter);
  }

  private activityExecutionVisibilityQueryMatches(
    expression: VisibilityQueryExpression,
    info: Record<string, unknown>,
    recordKey: string,
    matchSets: Map<string, Set<string>>,
    localAttributes: ReadonlySet<string> = activityExecutionQueryAttributes,
    queryValue: StandaloneVisibilityValueReader =
      (activityInfo, attributeName) => this.activityExecutionQueryValue(activityInfo, attributeName),
  ): boolean {
    return this.standaloneQueries.activityExecutionVisibilityQueryMatches(expression, info, recordKey, matchSets, localAttributes, queryValue);
  }

  private activityExecutionQueryValue(
    info: Record<string, unknown>,
    attributeName: string,
  ): string | number | boolean | undefined {
    return this.standaloneQueries.activityExecutionQueryValue(info, attributeName);
  }

  private activityExecutionStatusName(value: unknown): string | undefined {
    return this.standaloneQueries.activityExecutionStatusName(value);
  }

  private activityExecutionStatusGroupValue(value: WorkflowStatus): string | undefined {
    return this.standaloneQueries.activityExecutionStatusGroupValue(value);
  }

  private compareStandaloneExecutionQueryResults(
    left: StandaloneExecutionQueryResult,
    right: StandaloneExecutionQueryResult,
    orderBy: VisibilityOrder[],
  ): number {
    return this.standaloneQueries.compareStandaloneExecutionQueryResults(left, right, orderBy);
  }

  private activityExecutionRecordKey(record: WorkflowRecord): string {
    return this.standaloneQueries.activityExecutionRecordKey(record);
  }

  // Implemented by ActivityState (./workflows/activity-state.ts).
  private retainedActivityExecutionState(
    record: WorkflowRecord,
    scheduledEventId: number,
    previous: ActivityExecutionStateRecord | undefined,
    update: {
      closedByPrincipal?: ActivityExecutionPrincipalRecord | undefined;
      lastWorkerPrincipal?: ActivityExecutionPrincipalRecord | null;
    } = {},
  ): ActivityExecutionStateRecord | null {
    return this.activityState.retainedActivityExecutionState(record, scheduledEventId, previous, update);
  }

  private activityAttemptIsRunning(
    history: Uint8Array[],
    scheduledEventId: number,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): boolean {
    return this.activityState.activityAttemptIsRunning(history, scheduledEventId, historyIndex);
  }

  private activityAttemptIsRunningAsync(
    history: Uint8Array[],
    key: WorkflowKey,
    scheduledEventId: number,
    store: AsyncTaskStartTransactionContext | NativeAsyncEventStore = this.asyncStore,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): Promise<boolean> {
    return this.activityState.activityAttemptIsRunningAsync(history, key, scheduledEventId, store, historyIndex);
  }

  private activityCancelRequested(
    history: Uint8Array[],
    scheduledEventId: number,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): boolean {
    return this.activityState.activityCancelRequested(history, scheduledEventId, historyIndex);
  }

  private workerCommandTaskForActivity(
    record: WorkflowRecord,
    scheduledEventId: number,
    executionState?: ActivityExecutionStateRecord,
  ): NewTask | undefined {
    return this.activityState.workerCommandTaskForActivity(record, scheduledEventId, executionState);
  }

  private cancelActivityWorkerCommandEnabled(namespaceId: string): Promise<boolean> {
    return this.activityState.cancelActivityWorkerCommandEnabled(namespaceId);
  }

  private workflowCloseActivityWorkerCommandTasks(
    record: WorkflowRecord,
    history?: readonly Uint8Array[],
  ): Promise<NewTask[]> {
    return this.activityState.workflowCloseActivityWorkerCommandTasks(record, history);
  }

  private activityPauseRequested(history: Uint8Array[]): boolean {
    return this.activityState.activityPauseRequested(history);
  }

  private activityRetryStateAfter(history: Uint8Array[], scheduledEventId: number, afterEventId = 0): number | undefined {
    return this.activityState.activityRetryStateAfter(history, scheduledEventId, afterEventId);
  }


  private activityOptionsForAsync(
    record: WorkflowRecord,
    scheduledEventId: number,
    scheduled: Parameters<ActivityState['activityOptionsForAsync']>[2],
    history: readonly Uint8Array[],
    transaction?: AsyncTaskStartTransactionContext,
    options?: Parameters<ActivityState['activityOptionsForAsync']>[5],
  ): ReturnType<ActivityState['activityOptionsForAsync']> {
    return this.activityState.activityOptionsForAsync(record, scheduledEventId, scheduled, history, transaction, options);
  }

  private activityRetryPolicyWithDefaults(
    policy: Parameters<ActivityState['activityRetryPolicyWithDefaults']>[0],
  ): ReturnType<ActivityState['activityRetryPolicyWithDefaults']> {
    return this.activityState.activityRetryPolicyWithDefaults(policy);
  }

  private workflowRetryPolicyWithDefaults(
    policy: Parameters<ActivityState['workflowRetryPolicyWithDefaults']>[0],
  ): ReturnType<ActivityState['workflowRetryPolicyWithDefaults']> {
    return this.activityState.workflowRetryPolicyWithDefaults(policy);
  }

  private originalActivityOptionsFor(
    record: WorkflowRecord,
    scheduled: Parameters<ActivityState['originalActivityOptionsFor']>[1],
    history: Uint8Array[],
  ): ReturnType<ActivityState['originalActivityOptionsFor']> {
    return this.activityState.originalActivityOptionsFor(record, scheduled, history);
  }

  private latestActivityStart(history: Uint8Array[], scheduledEventId: number): Uint8Array | undefined {
    return this.activityState.latestActivityStart(history, scheduledEventId);
  }

  private activityRetryDelay(
    policy: ActivityRetryPolicy,
    attempt: number,
    failure?: ActivityRetryFailure,
  ): number {
    return this.activityState.activityRetryDelay(policy, attempt, failure);
  }

  private activityRetryPlan(
    policy: Parameters<ActivityState['activityRetryPlan']>[0],
    attempt: number,
    failure: Parameters<ActivityState['activityRetryPlan']>[2],
    cancelRequested: boolean,
    evaluatedAt: number,
    expirationTime?: number,
  ): { retryState: number; retryAt: number } {
    return this.activityState.activityRetryPlan(policy, attempt, failure, cancelRequested, evaluatedAt, expirationTime);
  }

  private workflowRetryDelay(
    policy: Parameters<ActivityState['workflowRetryDelay']>[0],
    attempt: number,
    failure?: Parameters<ActivityState['workflowRetryDelay']>[2],
  ): number {
    return this.activityState.workflowRetryDelay(policy, attempt, failure);
  }

  private activityLeaseDuration(attrs: ActivityTimeoutOptions): number {
    return this.activityState.activityLeaseDuration(attrs);
  }

  private pendingActivities(
    history: Uint8Array[],
    key?: WorkflowKey,
    transaction?: TaskStartTransactionContext,
  ): Record<string, unknown>[] {
    return this.activityState.pendingActivities(history, key, transaction);
  }

  private pendingActivitiesAsync(
    history: readonly Uint8Array[],
    key?: WorkflowKey,
    transaction?: AsyncTaskStartTransactionContext,
    includeDetails = false,
  ): Promise<Record<string, unknown>[]> {
    return this.activityState.pendingActivitiesAsync(history, key, transaction, includeDetails);
  }

  private scheduledActivityExecutionState(
    record: WorkflowRecord,
    scheduledEventId: number,
    attempt: number,
    scheduledAt: number,
    previous?: ActivityExecutionStateRecord,
    lastWorkerPrincipal?: ActivityExecutionPrincipalRecord | null,
  ): ActivityExecutionStateRecord {
    return this.activityState.scheduledActivityExecutionState(record, scheduledEventId, attempt, scheduledAt, previous, lastWorkerPrincipal);
  }

  private pendingActivitiesWithPauses(
    history: readonly Uint8Array[],
    key: WorkflowKey | undefined,
    pauses: Map<number, ActivityPauseRecord>,
  ): Record<string, unknown>[] {
    return this.activityState.pendingActivitiesWithPauses(history, key, pauses);
  }

  private activityRuleStartedTime(
    history: Uint8Array[],
    scheduledEventId: number,
    executionState?: ActivityExecutionStateRecord,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): { startedTime: bigint; startedTimePresent: boolean } {
    return this.activityState.activityRuleStartedTime(history, scheduledEventId, executionState, historyIndex);
  }

  // Implemented by ActivityOperations (./workflows/activity-operations.ts).
  private pauseActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPauseActivityExecutionRequest>,
  ): Promise<unknown> {
    return this.activityOperations.pauseActivityExecution(request);
  }

  private unpauseActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUnpauseActivityExecutionRequest>,
  ): Promise<unknown> {
    return this.activityOperations.unpauseActivityExecution(request);
  }

  private pauseActivity(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPauseActivityRequest>,
  ): Promise<unknown> {
    return this.activityOperations.pauseActivity(request);
  }

  private unpauseActivity(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUnpauseActivityRequest> & InternalRequestIdField,
  ): Promise<unknown> {
    return this.activityOperations.unpauseActivity(request);
  }

  private resetActivityExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IResetActivityExecutionRequest>,
  ): Promise<unknown> {
    return this.activityOperations.resetActivityExecution(request);
  }

  private clearPendingActivityResetMutation(scheduledEventId: number) {
    return this.activityOperations.clearPendingActivityResetMutation(scheduledEventId);
  }

  private applyStandaloneActivityResetAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    oldScheduledEventId: number,
    resetData: Uint8Array,
    precedingEvents: Uint8Array[] = [],
    requestDeduplication?: { requestType: string; requestId: string },
    lastWorkerPrincipal?: ActivityExecutionPrincipalRecord | null,
  ): Promise<void> {
    return this.activityOperations.applyStandaloneActivityResetAsync(record, history, oldScheduledEventId, resetData, precedingEvents, requestDeduplication, lastWorkerPrincipal);
  }

  private updateActivityExecutionOptions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUpdateActivityExecutionOptionsRequest>,
  ): Promise<unknown> {
    return this.activityOperations.updateActivityExecutionOptions(request);
  }

  private updateActivityOptions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUpdateActivityOptionsRequest> & InternalRequestIdField,
  ): Promise<unknown> {
    return this.activityOperations.updateActivityOptions(request);
  }

  private resetActivity(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IResetActivityRequest> & InternalRequestIdField,
  ): Promise<unknown> {
    return this.activityOperations.resetActivity(request);
  }

  private workflowActivityResetTasksAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    scheduledEventId: number,
    resetData: Uint8Array,
    retryTriggerEventId: number,
    enqueueNextAttempt: boolean,
    scheduledEvent?: Uint8Array,
  ): ReturnType<ActivityOperations['workflowActivityResetTasksAsync']> {
    return this.activityOperations.workflowActivityResetTasksAsync(
      record, history, scheduledEventId, resetData, retryTriggerEventId, enqueueNextAttempt, scheduledEvent,
    );
  }

  // Implemented by ActivityTasks (./workflows/activity-tasks.ts).
  private eagerActivityTaskResponses(
    request: Parameters<ActivityTasks['eagerActivityTaskResponses']>[0],
    record: WorkflowRecord,
    schedules: Array<{ scheduledEventId: number; taskQueue: string }>,
    canceledScheduledEventIds: ReadonlySet<number>,
    standaloneActivityStart = false,
  ): Promise<Array<Record<string, unknown>>> {
    return this.activityTasks.eagerActivityTaskResponses(request, record, schedules, canceledScheduledEventIds, standaloneActivityStart);
  }

  private buildActivityTaskStartedEventAsync(
    task: LeasedTask,
    workflow: WorkflowRecord,
    eventId: number,
    now: number,
    transaction: AsyncTaskStartTransactionContext,
    poll: ActivityTaskPoll,
  ): Promise<{
    eventData: Uint8Array;
    tasks: NewTask[];
    deferHistoryEvent: true;
    startedEventId: 0;
    activityExecutionStateUpdate: ActivityExecutionStateRecord;
  }> {
    return this.activityTasks.buildActivityTaskStartedEventAsync(task, workflow, eventId, now, transaction, poll);
  }

  private activityTaskPollResponse(
    leased: { task: LeasedTask; workflow: WorkflowRecord; eventId: number },
    namespaceName: string,
  ): Promise<Record<string, unknown>> {
    return this.activityTasks.activityTaskPollResponse(leased, namespaceName);
  }

  private activityStartedEventFromExecutionState(
    state: ActivityExecutionStateRecord,
    eventId: number,
  ): Uint8Array {
    return this.activityTasks.activityStartedEventFromExecutionState(state, eventId);
  }

  private pollActivityTaskQueue(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPollActivityTaskQueueRequest> & ForwardedPollFields,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.pollActivityTaskQueue(request, cancelled, onCancelled, workerPrincipal);
  }

  private removeChasmActivityMatchingTask(
    state: ChasmActivityState,
  ): Promise<void> {
    return this.activityTasks.removeChasmActivityMatchingTask(state);
  }

  private respondActivityTaskCompleted(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondActivityTaskCompletedRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.respondActivityTaskCompleted(request, workerPrincipal);
  }

  private respondActivityTaskCompletedById(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondActivityTaskCompletedByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.respondActivityTaskCompletedById(request, workerPrincipal);
  }

  private respondActivityTaskFailed(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondActivityTaskFailedRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.respondActivityTaskFailed(request, workerPrincipal);
  }

  private respondActivityTaskFailedById(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondActivityTaskFailedByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.respondActivityTaskFailedById(request, workerPrincipal);
  }

  private respondActivityTaskCanceled(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondActivityTaskCanceledRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.respondActivityTaskCanceled(request, workerPrincipal);
  }

  private respondActivityTaskCanceledById(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondActivityTaskCanceledByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.respondActivityTaskCanceledById(request, workerPrincipal);
  }

  private recordActivityTaskHeartbeat(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRecordActivityTaskHeartbeatRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.recordActivityTaskHeartbeat(request, workerPrincipal);
  }

  private recordActivityTaskHeartbeatById(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRecordActivityTaskHeartbeatByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    return this.activityTasks.recordActivityTaskHeartbeatById(request, workerPrincipal);
  }

  // Implemented by Namespaces (./workflows/namespaces.ts).
  private registerNamespace(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRegisterNamespaceRequest>,
  ): Promise<unknown> {
    return this.namespaces.registerNamespace(request);
  }

  namespaceCapabilitiesForNamespace(namespaceName: string): TemporalNamespaceCapabilities {
    return this.namespaces.namespaceCapabilitiesForNamespace(namespaceName);
  }

  private describeNamespace(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDescribeNamespaceRequest>,
  ): Promise<unknown> {
    return this.namespaces.describeNamespace(request);
  }

  private listNamespaces(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListNamespacesRequest>,
  ): Promise<unknown> {
    return this.namespaces.listNamespaces(request);
  }

  private updateNamespace(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUpdateNamespaceRequest>,
  ): Promise<unknown> {
    return this.namespaces.updateNamespace(request);
  }

  private deprecateNamespace(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDeprecateNamespaceRequest>,
  ): Promise<unknown> {
    return this.namespaces.deprecateNamespace(request);
  }

  private getClusterInfo(): unknown {
    return this.namespaces.getClusterInfo();
  }

  private getSystemInfo(): unknown {
    return this.namespaces.getSystemInfo();
  }

  private getSearchAttributes(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IGetSearchAttributesRequest> & AdminNamespaceField,
  ): Promise<unknown> {
    return this.namespaces.getSearchAttributes(request);
  }

  private validateSearchAttributePayloads(
    namespaceId: string,
    value: unknown,
    fieldPath: string,
  ): Promise<void> {
    return this.namespaces.validateSearchAttributePayloads(namespaceId, value, fieldPath);
  }

  private mapSearchAttributePayloads<T>(
    namespaceId: string,
    value: T,
    direction: 'to-field' | 'to-alias',
    fieldPath: string,
  ): Promise<T> {
    return this.namespaces.mapSearchAttributePayloads(namespaceId, value, direction, fieldPath);
  }

  private ensureAdminBatchNamespace() {
    return this.namespaces.ensureAdminBatchNamespace();
  }

  private requireNamespaceByIdAsync(namespaceIdValue: unknown): Promise<NamespaceRecord> {
    return this.namespaces.requireNamespaceByIdAsync(namespaceIdValue);
  }

  private searchAttributeValueSizeLimitForNamespace(namespaceName: string): number {
    return this.namespaces.searchAttributeValueSizeLimitForNamespace(namespaceName);
  }

  private autoResetPointsLimitForNamespace(namespaceName: string): number {
    return this.namespaces.autoResetPointsLimitForNamespace(namespaceName);
  }

  private searchAttributeProjectionLimitsForNamespaceId(namespaceId: string): Promise<{
    maximumSearchAttributeValueSizeBytes: number;
    maximumAutoResetPoints: number;
    namespaceRetentionMilliseconds: number;
  }> {
    return this.namespaces.searchAttributeProjectionLimitsForNamespaceId(namespaceId);
  }

  private getNamespaceAsync(value: unknown): Promise<NamespaceRecord> {
    return this.namespaces.getNamespaceAsync(value);
  }

  private assertRequestNamespaceId(
    request: Parameters<Namespaces['assertRequestNamespaceId']>[0],
    namespaceId: string,
  ): Promise<void> {
    return this.namespaces.assertRequestNamespaceId(request, namespaceId);
  }

  private assertRequestTaskNamespace(
    request: Parameters<Namespaces['assertRequestTaskNamespace']>[0],
    task: Pick<LeasedTask, 'namespaceId'>,
  ): Promise<void> {
    return this.namespaces.assertRequestTaskNamespace(request, task);
  }

  // Implemented by WorkflowStarts (./workflows/workflow-start.ts).
  private executeMultiOperation(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IExecuteMultiOperationRequest>,
    isCancelled: () => boolean = () => false,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.workflowStarts.executeMultiOperation(request, isCancelled, signal);
  }

  private ensureWorkflowUpdateId(request: Parameters<WorkflowStarts['ensureWorkflowUpdateId']>[0]): string {
    return this.workflowStarts.ensureWorkflowUpdateId(request);
  }

  private startWorkflowExecution(
    request: Parameters<WorkflowStarts['startWorkflowExecution']>[0],
    initialSignal?: { name: string; input: unknown; header?: unknown; links?: unknown[] },
    parent?: {
      namespaceId: string;
      namespace: string;
      workflowId: string;
      runId: string;
      initiatedEventId: number;
      /** The parent's root workflow; a top-level parent is its own root. */
      rootExecution?: { workflowId: string; runId: string };
      versioningRevisionNumber?: number;
      inheritedPinnedVersion?: WorkerDeploymentTarget;
      inheritedAutoUpgradeInfo?: Record<string, unknown>;
    },
    initialUpdateRequest?: Parameters<WorkflowStarts['startWorkflowExecution']>[3],
  ): Promise<unknown> {
    return this.workflowStarts.startWorkflowExecution(request, initialSignal, parent, initialUpdateRequest);
  }

  private reserveWorkflowBusinessIdReuse(
    namespaceId: string,
    workflowId: string,
  ): Promise<BusinessIdReuseReservation | undefined> {
    return this.workflowStarts.reserveWorkflowBusinessIdReuse(namespaceId, workflowId);
  }

  private startWorkflowExecutionRpc(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IStartWorkflowExecutionRequest>,
  ): Promise<unknown> {
    return this.workflowStarts.startWorkflowExecutionRpc(request);
  }

  private signalWithStartWorkflowExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ISignalWithStartWorkflowExecutionRequest>,
  ): Promise<unknown> {
    return this.workflowStarts.signalWithStartWorkflowExecution(request);
  }

  private workflowSignalLink(namespace: string, workflowId: string, runId: string, requestId: string): Record<string, unknown> {
    return this.workflowStarts.workflowSignalLink(namespace, workflowId, runId, requestId);
  }

  private executionAlreadyStartedError(
    record: WorkflowRecord,
    message: string,
    executionType: 'workflow' | 'activity' | 'nexus',
  ): Promise<RpcError> {
    return this.workflowStarts.executionAlreadyStartedError(record, message, executionType);
  }

  private workflowCronSuccessor(
    record: WorkflowRecord,
    history: Uint8Array[],
    outcome: { failure?: unknown; lastCompletionResult?: unknown } = {},
  ): Promise<WorkflowStart | undefined> {
    return this.workflowStarts.workflowCronSuccessor(record, history, outcome);
  }

  private workflowRetryPlan(
    record: WorkflowRecord,
    failure?: Parameters<WorkflowStarts['workflowRetryPlan']>[1],
  ): ReturnType<WorkflowStarts['workflowRetryPlan']> {
    return this.workflowStarts.workflowRetryPlan(record, failure);
  }

  private continueAsNewPlan(
    record: WorkflowRecord,
    command: Parameters<WorkflowStarts['continueAsNewPlan']>[1],
    completedEventId: number,
    eventId: number,
    sessionInfo?: Parameters<WorkflowStarts['continueAsNewPlan']>[4],
  ): Promise<{ event: Uint8Array; successor: WorkflowStart }> {
    return this.workflowStarts.continueAsNewPlan(record, command, completedEventId, eventId, sessionInfo);
  }

  private validateRequestLinks(
    request: Parameters<WorkflowStarts['validateRequestLinks']>[0],
    namespaceName: string,
  ): void {
    return this.workflowStarts.validateRequestLinks(request, namespaceName);
  }

  private validateWorkflowUpdateCallbacks(
    request: Parameters<WorkflowStarts['validateWorkflowUpdateCallbacks']>[0],
    namespaceName: string,
    existingCount = 0,
  ): void {
    return this.workflowStarts.validateWorkflowUpdateCallbacks(request, namespaceName, existingCount);
  }

  // Implemented by WorkflowTaskDispatch (./workflows/workflow-task-dispatch.ts).
  private returnWorkflowTaskForCompletedWorker(
    request: Parameters<WorkflowTaskDispatch['returnWorkflowTaskForCompletedWorker']>[0],
    record: WorkflowRecord,
    scheduledEventId: number | undefined,
    sessionInfo?: Parameters<WorkflowTaskDispatch['returnWorkflowTaskForCompletedWorker']>[3],
  ): Promise<Record<string, unknown> | undefined> {
    return this.taskDispatch.returnWorkflowTaskForCompletedWorker(request, record, scheduledEventId, sessionInfo);
  }

  private workflowTaskPollResponse(
    leased: { task: LeasedTask; workflow: WorkflowRecord; eventId: number },
    pollerGroupId = '',
  ): Promise<Record<string, unknown>> {
    return this.taskDispatch.workflowTaskPollResponse(leased, pollerGroupId);
  }

  private buildWorkflowTaskStartedEventAsync(
    task: LeasedTask,
    workflow: WorkflowRecord,
    eventId: number,
    now: number,
    transaction: AsyncTaskStartTransactionContext,
    poll: WorkflowTaskPoll,
  ): Promise<{
    eventData: Uint8Array;
    transientHistoryEvents?: Uint8Array[];
    startedEventId?: number;
    tasks: NewTask[];
    versioningRevisionNumber?: number;
    versioningTransition?: WorkflowVersioningTransitionUpdate;
  }> {
    return this.taskDispatch.buildWorkflowTaskStartedEventAsync(task, workflow, eventId, now, transaction, poll);
  }

  private pollWorkflowTaskQueue(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPollWorkflowTaskQueueRequest> & ForwardedPollFields,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<unknown> {
    return this.taskDispatch.pollWorkflowTaskQueue(request, cancelled, onCancelled);
  }

  private pollNexusTaskQueue(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPollNexusTaskQueueRequest> & ForwardedPollFields,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<unknown> {
    return this.taskDispatch.pollNexusTaskQueue(request, cancelled, onCancelled);
  }

  private waitForTask(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'] | NewTask['kind'][],
    owner: string,
    cancelled: () => boolean,
    buildStartedEvent: Parameters<NativeAsyncEventStore['leaseTaskAndAppendHistory']>[5],
    leaseMs: Parameters<NativeAsyncEventStore['leaseTaskAndAppendHistory']>[4] = 60_000,
    canLease?: AsyncTaskEligibility,
    alternateTaskQueues: string[] = [],
  ) {
    return this.taskDispatch.waitForTask(namespaceId, taskQueue, kind, owner, cancelled, buildStartedEvent, leaseMs, canLease, alternateTaskQueues);
  }

  private workerPollCancellation(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    transportCancelled: () => boolean,
    workerInstanceKey = '',
  ): () => boolean {
    return this.taskDispatch.workerPollCancellation(namespaceId, taskQueue, taskQueueType, identity, transportCancelled, workerInstanceKey);
  }

  private cancelWorkerPolls(
    namespaceId: string,
    request: Parameters<WorkflowTaskDispatch['cancelWorkerPolls']>[1],
  ): Promise<void> {
    return this.taskDispatch.cancelWorkerPolls(namespaceId, request);
  }

  private matchingServiceError(error: unknown): RpcError {
    return this.taskDispatch.matchingServiceError(error);
  }

  private historyServiceError(error: unknown): RpcError {
    return this.taskDispatch.historyServiceError(error);
  }

  // Implemented by HistoryReads (./workflows/history-reads.ts).
  private boundedHistoryPage(events: Uint8Array[], offset: number, maximumEvents: number): Uint8Array[] {
    return this.historyReads.boundedHistoryPage(events, offset, maximumEvents);
  }

  private getWorkflowExecutionHistory(
    originalRequest: Parameters<HistoryReads['getWorkflowExecutionHistory']>[0],
    reverse = false,
    signal?: AbortSignal,
    includeTransient = true,
  ): Promise<unknown> {
    return this.historyReads.getWorkflowExecutionHistory(originalRequest, reverse, signal, includeTransient);
  }

  // Implemented by SpeculativeWorkflowTasks (./workflows/speculative-workflow-tasks.ts).
  private enqueueSpeculativeWorkflowTask(key: WorkflowKey, taskQueue: string, attempt = 1): void {
    return this.speculativeTasks.enqueueSpeculativeWorkflowTask(key, taskQueue, attempt);
  }

  private takeSpeculativeWorkflowTask(
    taskToken: string,
    expectedTask?: LeasedTask,
    allowExpired = false,
  ): LeasedTask | undefined {
    return this.speculativeTasks.takeSpeculativeWorkflowTask(taskToken, expectedTask, allowExpired);
  }

  private restoreSpeculativeWorkflowTaskLease(taskToken: string, task: LeasedTask): void {
    return this.speculativeTasks.restoreSpeculativeWorkflowTaskLease(taskToken, task);
  }

  private failSpeculativeWorkflowTask(
    taskToken: string,
    expectedTask: LeasedTask,
    request: Parameters<SpeculativeWorkflowTasks['failSpeculativeWorkflowTask']>[2],
  ): Promise<void> {
    return this.speculativeTasks.failSpeculativeWorkflowTask(taskToken, expectedTask, request);
  }

  private removeSpeculativeWorkflowTask(workflowKey: string, queued: SpeculativeWorkflowTaskQueueItem): void {
    return this.speculativeTasks.removeSpeculativeWorkflowTask(workflowKey, queued);
  }

  private speculativeWorkflowTaskFor(key: WorkflowKey): LeasedTask | undefined {
    return this.speculativeTasks.speculativeWorkflowTaskFor(key);
  }

  private leaseSpeculativeWorkflowTask(
    namespaceId: string,
    taskQueue: string,
    owner: string,
    canLease?: AsyncTaskEligibility,
    onlyWorkflow?: WorkflowKey,
  ): Promise<Awaited<ReturnType<NativeAsyncEventStore['leaseTaskAndAppendHistory']>>> {
    return this.speculativeTasks.leaseSpeculativeWorkflowTask(namespaceId, taskQueue, owner, canLease, onlyWorkflow);
  }

  private releaseSpeculativeWorkflowTask(taskToken: string, requeue: boolean): Promise<void> {
    return this.speculativeTasks.releaseSpeculativeWorkflowTask(taskToken, requeue);
  }

  private clearWorkflowUpdateDelivery(key: WorkflowKey, taskToken: string): void {
    return this.speculativeTasks.clearWorkflowUpdateDelivery(key, taskToken);
  }

  private routeSpeculativeWorkflowTaskToken(token: string): Promise<void> {
    return this.speculativeTasks.routeSpeculativeWorkflowTaskToken(token);
  }

  // Implemented by WorkflowTaskCompletion (./workflows/workflow-task-completion.ts).
  private respondWorkflowTaskCompleted(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondWorkflowTaskCompletedRequest>,
  ): Promise<unknown> {
    return this.taskCompletion.respondWorkflowTaskCompleted(request);
  }

  private respondWorkflowTaskFailed(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondWorkflowTaskFailedRequest>,
  ): Promise<unknown> {
    return this.taskCompletion.respondWorkflowTaskFailed(request);
  }

  private reportedProblemsForWorkflowTask(
    namespaceId: string,
    attemptsSinceLastSuccess: number,
    category: 'WorkflowTaskFailed' | 'WorkflowTaskTimedOut',
    enumType: 'WorkflowTaskFailedCause' | 'WorkflowTaskTimedOutCause',
    enumValues: Record<string, number>,
    enumValue: unknown,
  ): Promise<string[] | undefined> {
    return this.taskCompletion.reportedProblemsForWorkflowTask(namespaceId, attemptsSinceLastSuccess, category, enumType, enumValues, enumValue);
  }

  private workflowTaskAttemptsSinceLastSuccessAfterProblem(
    record: WorkflowRecord,
    taskAttempt: number,
    incrementFailureCount = true,
  ): number {
    return this.taskCompletion.workflowTaskAttemptsSinceLastSuccessAfterProblem(record, taskAttempt, incrementFailureCount);
  }

  // Implemented by WorkflowCommands (./workflows/workflow-commands.ts).
  private applyCommand(
    command: Parameters<WorkflowCommands['applyCommand']>[0],
    eventId: number,
    completedEventId: number,
    record: WorkflowRecord,
    protocolContext: WorkflowProtocolCommandContext,
  ): Promise<{
    events?: Uint8Array[];
    event?: Uint8Array;
    tasks?: NewTask[];
    invalidateTasks?: TaskInvalidation[];
    rejectedWorkflowUpdateIds?: string[];
    status?: WorkflowStatus;
    successorWorkflow?: WorkflowStart;
  }> {
    return this.commands.applyCommand(command, eventId, completedEventId, record, protocolContext);
  }

  // Implemented by WorkflowControl (./workflows/workflow-control.ts).
  private signalWorkflowExecution(request: RpcRequest, external?: ExternalWorkflowRequestSource): Promise<unknown> {
    return this.workflowControl.signalWorkflowExecution(request, external);
  }

  private requestCancelWorkflowExecution(
    request: RpcRequest,
    external?: ExternalWorkflowRequestSource,
  ): Promise<unknown> {
    return this.workflowControl.requestCancelWorkflowExecution(request, external);
  }

  private pauseWorkflowExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPauseWorkflowExecutionRequest>,
  ): Promise<unknown> {
    return this.workflowControl.pauseWorkflowExecution(request);
  }

  private unpauseWorkflowExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUnpauseWorkflowExecutionRequest>,
  ): Promise<unknown> {
    return this.workflowControl.unpauseWorkflowExecution(request);
  }

  private resetWorkflowExecution(
    request: RpcRequest,
    autoResetOptions?: { expectedCurrentRunId: string; invalidateCurrentTask: TaskInvalidation },
  ): Promise<unknown> {
    return this.workflowControl.resetWorkflowExecution(request, autoResetOptions);
  }

  private terminateWorkflowExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ITerminateWorkflowExecutionRequest>,
  ): Promise<unknown> {
    return this.workflowControl.terminateWorkflowExecution(request);
  }

  forceDeleteWorkflowExecution(
    request: Parameters<WorkflowControl['forceDeleteWorkflowExecution']>[0],
  ): Promise<unknown> {
    return this.workflowControl.forceDeleteWorkflowExecution(request);
  }

  private deleteWorkflowExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDeleteWorkflowExecutionRequest>,
  ): Promise<unknown> {
    return this.workflowControl.deleteWorkflowExecution(request);
  }

  private updateWorkflowExecutionOptions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUpdateWorkflowExecutionOptionsRequest>,
  ): Promise<unknown> {
    return this.workflowControl.updateWorkflowExecutionOptions(request);
  }

  // Implemented by WorkflowVisibility (./workflows/workflow-visibility.ts).
  private describeWorkflowExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDescribeWorkflowExecutionRequest>,
  ): Promise<unknown> {
    return this.visibility.describeWorkflowExecution(request);
  }

  private pendingNexusOperations(history: Uint8Array[], key: WorkflowKey): Promise<Record<string, unknown>[]> {
    return this.visibility.pendingNexusOperations(history, key);
  }

  private listOpenWorkflowExecutions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListOpenWorkflowExecutionsRequest>,
  ): Promise<unknown> {
    return this.visibility.listOpenWorkflowExecutions(request);
  }

  private listClosedWorkflowExecutions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListClosedWorkflowExecutionsRequest>,
  ): Promise<unknown> {
    return this.visibility.listClosedWorkflowExecutions(request);
  }

  private visibilityListPageState(
    token: Uint8Array | undefined,
    allowCursor = true,
    requestIdentity?: string,
  ): {
    mode: 'cursor' | 'offset';
    offset: number;
    queryTime: number;
    cursor?: WorkflowListCursor;
    request?: string;
  } {
    return this.visibility.visibilityListPageState(token, allowCursor, requestIdentity);
  }

  /** Serves ListWorkflowExecutions and ScanWorkflowExecutions, whose request is a subset of the list request. */
  private listWorkflowExecutions(
    request:
      | ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListWorkflowExecutionsRequest>
      | ApiRequest<temporalProtoTypes.api.workflowservice.v1.IScanWorkflowExecutionsRequest>,
  ): Promise<unknown> {
    return this.visibility.listWorkflowExecutions(request);
  }

  listAdminExecutions(request: Parameters<WorkflowVisibility['listAdminExecutions']>[0]): Promise<unknown> {
    return this.visibility.listAdminExecutions(request);
  }

  countAdminExecutions(request: Parameters<WorkflowVisibility['countAdminExecutions']>[0]): Promise<unknown> {
    return this.visibility.countAdminExecutions(request);
  }

  private countWorkflowExecutions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.ICountWorkflowExecutionsRequest>,
  ): Promise<unknown> {
    return this.visibility.countWorkflowExecutions(request);
  }

  private workflowRecordListInfos(
    records: WorkflowRecord[],
    getInfo: (record: WorkflowRecord) => Promise<Record<string, unknown>>,
    concurrency = 32,
  ): Promise<Record<string, unknown>[]> {
    return this.visibility.workflowRecordListInfos(records, getInfo, concurrency);
  }

  private listExecutionsPage(
    namespace: NamespaceRecord,
    filter: WorkflowFilter,
    requestedSize: unknown,
    nextPageToken: Uint8Array | undefined,
    visibilityQueryTime?: number,
    visibilityOffset?: number,
    visibilityCursor?: WorkflowListCursor,
    visibilityRequestIdentity?: string,
    visibilityPageMode?: 'cursor' | 'offset',
  ): Promise<unknown> {
    return this.visibility.listExecutionsPage(namespace, filter, requestedSize, nextPageToken, visibilityQueryTime, visibilityOffset, visibilityCursor, visibilityRequestIdentity, visibilityPageMode);
  }

  private listVisibilityWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ) {
    return this.visibility.listVisibilityWorkflowsPage(namespaceId, filter, pageSize, cursor);
  }

  private listVisibilityWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<WorkflowRecord[]> {
    return this.visibility.listVisibilityWorkflows(namespaceId, filter, pageSize, offset);
  }

  private countVisibilityWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    return this.visibility.countVisibilityWorkflows(namespaceId, filter);
  }

  private countVisibilityWorkflowsByStatus(
    namespaceId: string,
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    return this.visibility.countVisibilityWorkflowsByStatus(namespaceId, filter);
  }

  private countVisibilityWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    return this.visibility.countVisibilityWorkflowsBySearchAttribute(namespaceId, filter, attributeName);
  }

  private workflowExecutionInfo(
    record: WorkflowRecord,
    history: Uint8Array[],
    historySizeBytes?: number,
    maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
    maximumAutoResetPoints = DEFAULT_MAX_AUTO_RESET_POINTS,
    aliases?: Record<string, string>,
  ): Record<string, unknown> {
    return this.visibility.workflowExecutionInfo(record, history, historySizeBytes, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints, aliases);
  }

  private parseVisibilityQueryAsync(query: string, namespaceId: string, queryTime = Date.now()): Promise<WorkflowFilter> {
    return this.visibility.parseVisibilityQueryAsync(query, namespaceId, queryTime);
  }

  private parseVisibilityQueryWithAttributes(
    query: string,
    customAttributeTypes: Record<string, number>,
    queryTime: number,
    aliases?: Record<string, string>,
  ): WorkflowFilter {
    return this.visibility.parseVisibilityQueryWithAttributes(query, customAttributeTypes, queryTime, aliases);
  }

  private countGroupByIndex(query: string): number | undefined {
    return this.visibility.countGroupByIndex(query);
  }

  // Implemented by TaskQueues (./workflows/task-queues.ts).
  private updateTaskQueueConfig(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUpdateTaskQueueConfigRequest>,
  ): Promise<unknown> {
    return this.taskQueues.updateTaskQueueConfig(request);
  }

  private resetStickyTaskQueue(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IResetStickyTaskQueueRequest>,
  ): Promise<unknown> {
    return this.taskQueues.resetStickyTaskQueue(request);
  }

  private listTaskQueuePartitions(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IListTaskQueuePartitionsRequest>,
  ): Promise<unknown> {
    return this.taskQueues.listTaskQueuePartitions(request);
  }

  private workerBuildIdPollOptions(
    request: Parameters<TaskQueues['workerBuildIdPollOptions']>[0],
  ): ReturnType<TaskQueues['workerBuildIdPollOptions']> {
    return this.taskQueues.workerBuildIdPollOptions(request);
  }

  private observeWorkerBuildIdPoller(
    namespaceId: string,
    capabilities: Parameters<TaskQueues['observeWorkerBuildIdPoller']>[1],
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    workerInstanceKey: string,
  ): Promise<void> {
    return this.taskQueues.observeWorkerBuildIdPoller(namespaceId, capabilities, taskQueue, taskQueueType, identity, workerInstanceKey);
  }

  private observeTaskQueuePoller(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    request: Parameters<TaskQueues['observeTaskQueuePoller']>[4],
  ): Promise<void> {
    return this.taskQueues.observeTaskQueuePoller(namespaceId, taskQueue, taskQueueType, identity, request);
  }

  private pollerScalingDecision(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    request: Parameters<TaskQueues['pollerScalingDecision']>[3],
    pollStartedAtMonotonic: number,
    kinds: NewTask['kind'][],
    taskDeliveredFromBacklog = false,
  ): Promise<PollerScalingDecision | undefined> {
    return this.taskQueues.pollerScalingDecision(
      namespaceId, taskQueue, taskQueueType, request, pollStartedAtMonotonic, kinds, taskDeliveredFromBacklog,
    );
  }

  private withPollerScalingDecision<T extends object>(
    response: T,
    decision: PollerScalingDecision | undefined,
  ): T {
    return this.taskQueues.withPollerScalingDecision<T>(response, decision);
  }

  describeTaskQueuePartitionVersionInfo(
    namespaceId: string,
    namespaceName: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    selection: Record<string, unknown>,
    pollers: TaskQueuePollerRecord[],
  ): Promise<Record<string, unknown>> {
    return this.taskQueues.describeTaskQueuePartitionVersionInfo(namespaceId, namespaceName, taskQueue, taskQueueType, partitionId, selection, pollers);
  }

  describeStickyTaskQueuePartitionInfo(
    namespaceId: string,
    stickyName: string,
    pollers: TaskQueuePollerRecord[],
  ): Promise<Record<string, unknown>> {
    return this.taskQueues.describeStickyTaskQueuePartitionInfo(namespaceId, stickyName, pollers);
  }

  describeWorkerCommandsTaskQueuePartitionInfo(
    pollers: Array<{
      identity: string;
      workerInstanceKey: string;
      lastPollTime?: number;
      ratePerSecond?: number;
    }>,
    stats: {
      approximateBacklogCount: number;
      approximateBacklogAgeMs: number;
      tasksAddRate: number;
      tasksDispatchRate: number;
    },
  ): Record<string, unknown> {
    return this.taskQueues.describeWorkerCommandsTaskQueuePartitionInfo(pollers, stats);
  }

  private describeTaskQueue(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IDescribeTaskQueueRequest>,
  ): Promise<unknown> {
    return this.taskQueues.describeTaskQueue(request);
  }

  // Implemented by WorkflowUpdates (./workflows/workflow-updates.ts).
  private updateWorkflowExecution(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IUpdateWorkflowExecutionRequest> & InternalIdentityField,
    isCancelled: () => boolean = () => false,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.updates.updateWorkflowExecution(request, isCancelled, signal);
  }

  private recoverAdmittedWorkflowUpdates(): Promise<void> {
    return this.updates.recoverAdmittedWorkflowUpdates();
  }

  private pollWorkflowExecutionUpdate(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IPollWorkflowExecutionUpdateRequest>,
    isCancelled: () => boolean = () => false,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.updates.pollWorkflowExecutionUpdate(request, isCancelled, signal);
  }

  private updateWaitStage(value: unknown, waitByDefault: boolean): number {
    return this.updates.updateWaitStage(value, waitByDefault);
  }

  private workflowUpdateKey(key: WorkflowKey, updateId: string): string {
    return this.updates.workflowUpdateKey(key, updateId);
  }

  private snapshotWorkflowUpdates(key: WorkflowKey): WorkflowUpdateSnapshot {
    return this.updates.snapshotWorkflowUpdates(key);
  }

  private restoreWorkflowUpdates(key: WorkflowKey, snapshot: WorkflowUpdateSnapshot): void {
    return this.updates.restoreWorkflowUpdates(key, snapshot);
  }

  private commitWorkflowUpdateStates(key: WorkflowKey): void {
    return this.updates.commitWorkflowUpdateStates(key);
  }

  private checkWorkflowUpdateAdmissionLimits(
    namespaceName: string,
    updateId: string,
    request: Parameters<WorkflowUpdates['checkWorkflowUpdateAdmissionLimits']>[2],
    usage: WorkflowUpdateUsage,
  ): void {
    return this.updates.checkWorkflowUpdateAdmissionLimits(namespaceName, updateId, request, usage);
  }

  private workflowTaskContinueAsNewReasons(
    key: WorkflowKey,
    workflow: WorkflowRecord,
    eventId: number,
    history: readonly Uint8Array[],
    namespaceName: string,
  ): temporalProtoTypes.api.enums.v1.SuggestContinueAsNewReason[] {
    return this.updates.workflowTaskContinueAsNewReasons(key, workflow, eventId, history, namespaceName);
  }

  private workflowUpdateState(
    history: Uint8Array[],
    updateId: string,
    key: WorkflowKey,
    committedOnly = false,
  ): WorkflowUpdateState | undefined {
    return this.updates.workflowUpdateState(history, updateId, key, committedOnly);
  }

  private pendingWorkflowUpdateMessages(
    key: WorkflowKey,
    history: Uint8Array[],
    taskToken: string,
    sequencingEventId: number,
    useRecoveredStateOnly = false,
  ): ReturnType<WorkflowUpdates['pendingWorkflowUpdateMessages']> {
    return this.updates.pendingWorkflowUpdateMessages(key, history, taskToken, sequencingEventId, useRecoveredStateOnly);
  }

  private applyWorkflowUpdateMessages(
    messages: Parameters<WorkflowUpdates['applyWorkflowUpdateMessages']>[0],
    history: Uint8Array[],
    firstEventId: number,
    key: WorkflowKey,
    workflowUpdateHistoryIndex?: Parameters<WorkflowUpdates['applyWorkflowUpdateMessages']>[4],
    taskSequencingEventId?: number,
  ): { events: Uint8Array[]; rejectedUpdateIds: string[] } {
    return this.updates.applyWorkflowUpdateMessages(
      messages, history, firstEventId, key, workflowUpdateHistoryIndex, taskSequencingEventId,
    );
  }

  private hasWorkflowUpdateAfterStartedTask(key: WorkflowKey, startedEventId: number, taskToken: string): boolean {
    return this.updates.hasWorkflowUpdateAfterStartedTask(key, startedEventId, taskToken);
  }

  private rejectUnprocessedWorkflowUpdates(key: WorkflowKey, taskToken: string): Promise<void> {
    return this.updates.rejectUnprocessedWorkflowUpdates(key, taskToken);
  }

  private discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateIds: string[]): Promise<void> {
    return this.updates.discardWorkflowUpdateCallbackDeliveries(key, updateIds);
  }

  private hasUnprocessedWorkflowUpdateForTask(key: WorkflowKey, taskToken: string): boolean {
    return this.updates.hasUnprocessedWorkflowUpdateForTask(key, taskToken);
  }

  private discardUnacceptedWorkflowUpdates(key: WorkflowKey): void {
    return this.updates.discardUnacceptedWorkflowUpdates(key);
  }

  // Implemented by WorkflowQueries (./workflows/workflow-queries.ts).
  private queryWorkflow(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IQueryWorkflowRequest>,
    signal?: AbortSignal,
    deadline?: Date | number,
  ): Promise<unknown> {
    return this.queries.queryWorkflow(request, signal, deadline);
  }

  private respondQueryTaskCompleted(
    request: ApiRequest<temporalProtoTypes.api.workflowservice.v1.IRespondQueryTaskCompletedRequest>,
  ): Promise<unknown> {
    return this.queries.respondQueryTaskCompleted(request);
  }

  private completeQueryTask(token: string, task: LeasedTask, completion: WorkflowQueryCompletion): Promise<void> {
    return this.queries.completeQueryTask(token, task, completion);
  }

  private resolveWorkflowQueryCompletions(completions: WorkflowQueryCompletion[]): Promise<void> {
    return this.queries.resolveWorkflowQueryCompletions(completions);
  }

  // Implemented by ExecutionLookup (./workflows/execution-lookup.ts).
  private requiredTaskStartTransaction(transaction?: TaskStartTransactionContext): TaskStartTransactionContext {
    return this.lookup.requiredTaskStartTransaction(transaction);
  }

  private requiredAsyncTaskStartTransaction(
    transaction?: AsyncTaskStartTransactionContext,
  ): AsyncTaskStartTransactionContext {
    return this.lookup.requiredAsyncTaskStartTransaction(transaction);
  }

  private resolveExecutionAsync(
    request: Parameters<ExecutionLookup['resolveExecutionAsync']>[0],
  ): Promise<{ namespace: NamespaceRecord; record: WorkflowRecord }> {
    return this.lookup.resolveExecutionAsync(request);
  }

  private key(value: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>): WorkflowKey {
    return this.lookup.key(value);
  }

  private workflowExecutionKey(key: WorkflowKey): string {
    return this.lookup.workflowExecutionKey(key);
  }

  private assertWorkflowShardOwnership(workflow: WorkflowRecord): Promise<void> {
    return this.lookup.assertWorkflowShardOwnership(workflow);
  }

  private workflowTaskTimeoutFromHistory(history: readonly Uint8Array[]): { seconds: number; nanos: number } {
    return this.lookup.workflowTaskTimeoutFromHistory(history);
  }

  private workflowTaskHistoryView(key: WorkflowKey): Promise<readonly Uint8Array[]> {
    return this.historyReadCache.listHistoryView(key);
  }

  private workflowTaskHistoryPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
  ): Promise<Uint8Array[]> {
    return this.historyReadCache.listHistoryPage(key, afterEventId, pageSize);
  }

  private workflowTaskScheduledEventFromHistory(
    eventId: number,
    record: WorkflowRecord,
    history: readonly Uint8Array[],
    attempt = 1,
  ): Promise<Uint8Array> {
    return this.workflowTaskScheduledEvent(eventId, record, attempt, this.workflowTaskTimeoutFromHistory(history));
  }

  private workflowTaskScheduledEvent(
    eventId: number,
    record: WorkflowRecord,
    attempt = 1,
    timeout?: { seconds?: number; nanos?: number },
    eventTime = Date.now(),
  ): Promise<Uint8Array> {
    return this.lookup.workflowTaskScheduledEvent(eventId, record, attempt, timeout, eventTime);
  }

  private workflowEventTime(record: WorkflowRecord, history: Uint8Array[]): number {
    return this.lookup.workflowEventTime(record, history);
  }

  private nextWorkflowTask(
    record: WorkflowRecord,
    history: readonly Uint8Array[] | WorkflowTaskHistorySummary,
    key: WorkflowKey,
    scheduledEventId = record.nextEventId + 1,
    bypassWorkflowStartDelay = false,
  ): NewTask[] {
    return this.lookup.nextWorkflowTask(record, history, key, scheduledEventId, bypassWorkflowStartDelay);
  }

  private workflowControlHistoryState(key: WorkflowKey, requestId: string) {
    return this.historyReadCache.workflowControlHistoryState(key, requestId);
  }

  private workflowQueryTaskPolicySummary(key: WorkflowKey) {
    return this.historyReadCache.workflowQueryTaskPolicySummary(key);
  }

  private taskStartTransactionHistoryView(
    transaction: AsyncTaskStartTransactionContext,
    workflow: WorkflowRecord,
  ): Promise<readonly Uint8Array[]> {
    return readTaskStartHistoryView(transaction, workflow, this.historyReadCache);
  }

  private workflowUpdateHistoryState(key: WorkflowKey, updateId: string, trackedUpdateIds: readonly string[]) {
    return this.historyReadCache.workflowUpdateHistoryState(key, updateId, trackedUpdateIds);
  }
}
