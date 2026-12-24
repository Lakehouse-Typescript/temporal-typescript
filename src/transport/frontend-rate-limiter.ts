import { performance } from 'node:perf_hooks';
import {
  status,
  type ServerUnaryCall,
  type sendUnaryData,
  type UntypedServiceImplementation,
} from '@grpc/grpc-js';
import { temporal } from '../temporal-proto.js';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../history/workflow-task-completion-pagination.js';
import { MAX_NODE_TIMER_DELAY_MS } from '../timers.js';
import {
  asServiceError,
  maxTemporalPayloadBytes,
  RpcError,
  temporalPayloadLimitConfigured,
  validateIdentifierLength,
} from './grpc.js';
import { authenticatedClaimsFromMetadata, isOperatorPrincipal } from './authorization.js';

interface TokenBucket {
  tokens: number;
  updatedAt: number;
}

interface PriorityRateReservation {
  delayMs: number;
  charges: Array<{ bucket: TokenBucket; rate: number; capacity: number }>;
}

type FrontendRateClass = 'execution' | 'visibility' | 'namespaceReplicationInducing';

const exhaustedFailureType = 'temporal.api.errordetails.v1.ResourceExhaustedFailure';
const exhaustedCause = temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT;
const concurrentLimitCause = temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT;
const nexusDispatchByEndpointMethod = '/temporal.api.nexusservice.v1.NexusService/DispatchByEndpoint';
const defaultMaxNamespaceBuckets = 10_000;
const namespaceBucketIdleMs = 5 * 60_000;
const maximumTokenBucketCapacity = Number.MAX_SAFE_INTEGER;
const taskQueuePollMethods = new Set([
  'pollWorkflowTaskQueue',
  'pollActivityTaskQueue',
  'pollNexusTaskQueue',
]);
const visibilityRateLimitedMethods = new Set([
  'countWorkflowExecutions',
  'scanWorkflowExecutions',
  'listOpenWorkflowExecutions',
  'listClosedWorkflowExecutions',
  'listWorkflowExecutions',
  'listArchivedWorkflowExecutions',
  'countActivityExecutions',
  'listActivityExecutions',
  'countNexusOperationExecutions',
  'listNexusOperationExecutions',
  'getWorkerTaskReachability',
  'listSchedules',
  'countSchedules',
  'listBatchOperations',
  'listDeployments',
  'getDeploymentReachability',
  'listWorkerDeployments',
]);
const namespaceReplicationInducingRateLimitedMethods = new Set([
  'registerNamespace',
  'updateNamespace',
  'updateWorkerBuildIdCompatibility',
  'updateWorkerVersioningRules',
  'setWorkerDeploymentCurrentVersion',
  'setWorkerDeploymentRampingVersion',
  'deleteWorkerDeploymentVersion',
  'updateTaskQueueConfig',
]);

function validateTemporalPayloadSizes(value: unknown, seen = new WeakSet<object>()): void {
  if (value === null || typeof value !== 'object' || value instanceof Uint8Array || seen.has(value)) return;
  seen.add(value);
  if (Array.isArray(value)) {
    for (const item of value) validateTemporalPayloadSizes(item, seen);
    return;
  }
  const fields = value as Record<string, unknown>;
  const payloadFields = Object.keys(fields);
  // A payload decoded from gRPC always has externalPayloads; one built from REST JSON does not.
  const isPayload = payloadFields.length > 0 && payloadFields.every(field => field === 'data' || field === 'metadata' ||
    field === 'externalPayloads' && temporalPayloadLimitConfigured);
  if (isPayload && fields.data instanceof Uint8Array &&
    (fields.metadata === undefined || fields.metadata !== null && typeof fields.metadata === 'object')) {
    if (fields.data.byteLength > maxTemporalPayloadBytes) {
      throw new RpcError(status.RESOURCE_EXHAUSTED,
        `Temporal Payload.data exceeds TEMPORAL_MAX_PAYLOAD_BYTES (${maxTemporalPayloadBytes} bytes)`);
    }
    return;
  }
  for (const field of Object.values(fields)) validateTemporalPayloadSizes(field, seen);
}

const workerDeploymentReadRateLimitedMethods = new Set([
  'describeWorkerDeployment',
  'describeWorkerDeploymentVersion',
]);
const unconditionallyLongRunningMethods = new Set([
  'pollWorkflowTaskQueue',
  'pollActivityTaskQueue',
  'pollNexusTaskQueue',
  'pollWorkflowExecutionUpdate',
  'pollWorkflowExecutionTimeSkipping',
  'queryWorkflow',
  'updateWorkflowExecution',
  'executeMultiOperation',
  'pollActivityExecution',
  'pollNexusOperationExecution',
]);
const executionPriorityByMethod = new Map<string, number>([
  ...[
    'getClusterInfo', 'getSystemInfo', 'getSearchAttributes', 'describeNamespace', 'listNamespaces', 'deprecateNamespace',
  ].map(method => [method, 0] as const),
  ...[
    'signalWorkflowExecution', 'signalWithStartWorkflowExecution', 'startWorkflowExecution', 'updateWorkflowExecution',
    'executeMultiOperation', 'createSchedule', 'startBatchOperation', 'startActivityExecution',
    'startNexusOperationExecution', 'recordActivityTaskHeartbeat', 'recordActivityTaskHeartbeatById',
    'respondActivityTaskCompleted', 'respondActivityTaskCompletedById', 'respondWorkflowTaskCompleted',
    'respondQueryTaskCompleted', 'respondNexusTaskCompleted',
  ].map(method => [method, 1] as const),
  ...[
    'requestCancelWorkflowExecution', 'terminateWorkflowExecution', 'resetWorkflowExecution', 'deleteWorkflowExecution',
    'getWorkflowExecutionHistory', 'updateSchedule', 'patchSchedule', 'deleteSchedule', 'stopBatchOperation',
    'updateActivityOptions', 'pauseActivity', 'unpauseActivity', 'resetActivity', 'updateActivityExecutionOptions',
    'pauseActivityExecution', 'unpauseActivityExecution', 'resetActivityExecution', 'updateWorkflowExecutionOptions',
    'setCurrentDeployment', 'setCurrentDeploymentVersion', 'createWorkerDeployment', 'createWorkerDeploymentVersion',
    'updateWorkerDeploymentVersionComputeConfig', 'setWorkerDeploymentCurrentVersion',
    'setWorkerDeploymentRampingVersion', 'setWorkerDeploymentManager', 'deleteWorkerDeployment',
    'deleteWorkerDeploymentVersion', 'updateWorkerDeploymentVersionMetadata', 'createWorkflowRule',
    'describeWorkflowRule', 'deleteWorkflowRule', 'listWorkflowRules', 'triggerWorkflowRule', 'updateTaskQueueConfig',
    'requestCancelActivityExecution', 'terminateActivityExecution', 'deleteActivityExecution',
    'requestCancelNexusOperationExecution', 'terminateNexusOperationExecution', 'deleteNexusOperationExecution',
    'pauseWorkflowExecution', 'unpauseWorkflowExecution',
  ].map(method => [method, 2] as const),
  ...[
    'describeWorkflowExecution', 'describeActivityExecution', 'describeTaskQueue', 'getWorkerBuildIdCompatibility',
    'getWorkerVersioningRules', 'listTaskQueuePartitions', 'queryWorkflow', 'describeSchedule',
    'listScheduleMatchingTimes', 'describeBatchOperation', 'describeDeployment', 'getCurrentDeployment',
    'describeWorkerDeploymentVersion', 'describeWorkerDeployment', 'describeNexusOperationExecution',
    'validateWorkerDeploymentVersionComputeConfig', 'listWorkers', 'describeWorker', 'countWorkers',
    'respondActivityTaskCanceled', 'respondActivityTaskCanceledById', 'respondActivityTaskFailed',
    'respondActivityTaskFailedById', 'respondWorkflowTaskFailed', 'respondNexusTaskFailed',
  ].map(method => [method, 3] as const),
  ...[
    'pollNexusOperationExecution', 'pollActivityExecution', 'pollWorkflowTaskQueue', 'pollActivityTaskQueue',
    'pollWorkflowExecutionUpdate', 'pollNexusTaskQueue', 'resetStickyTaskQueue', 'shutdownWorker',
    'getWorkflowExecutionHistoryReverse', 'recordWorkerHeartbeat', 'fetchWorkerConfig', 'updateWorkerConfig',
  ].map(method => [method, 4] as const),
  ...['pollWorkflowExecutionTimeSkipping'].map(method => [method, 5] as const),
]);
const namespaceReplicationInducingPriorityByMethod = new Map<string, number>([
  ['registerNamespace', 1],
  ['updateNamespace', 1],
  ['updateWorkerBuildIdCompatibility', 2],
  ['updateWorkerVersioningRules', 2],
  ['setWorkerDeploymentCurrentVersion', 2],
  ['setWorkerDeploymentRampingVersion', 2],
  ['deleteWorkerDeploymentVersion', 2],
  ['updateTaskQueueConfig', 2],
]);
const prioritiesByRateClass: Record<FrontendRateClass, readonly number[]> = {
  execution: [0, 1, 2, 3, 4, 5],
  visibility: [0, 1],
  namespaceReplicationInducing: [0, 1, 2],
};

function rateLimitError(scope: number, message: string, cause = exhaustedCause): RpcError {
  const value = temporal.api.errordetails.v1.ResourceExhaustedFailure.encode({
    cause,
    scope,
  }).finish();
  return new RpcError(status.RESOURCE_EXHAUSTED, message, [{
    typeUrl: `type.googleapis.com/${exhaustedFailureType}`,
    value,
  }]);
}

export class FrontendRateLimiter {
  private readonly hostBuckets = new Map<string, TokenBucket>();
  private readonly namespaceBuckets = new Map<string, TokenBucket>();
  private readonly activeLongRunningRequests = new Map<string, number>();
  private newNamespaceBuckets = 0;

  constructor(
    private readonly config: WorkflowTaskCompletionPaginationConfigProvider,
    private readonly frontendHostCount: () => number = () => 0,
    private readonly maxNamespaceBuckets = defaultMaxNamespaceBuckets,
  ) {}

  /** Number of tracked namespace buckets (bounded by the LRU cap). */
  get namespaceBucketCount(): number {
    return this.namespaceBuckets.size;
  }

  acquireNexusDispatchRequest(namespaceName: string): () => void {
    validateIdentifierLength(namespaceName, 'namespace');
    return this.acquireLongRunningRequest(namespaceName, nexusDispatchByEndpointMethod, false);
  }

  wrapHandlers(handlers: UntypedServiceImplementation): UntypedServiceImplementation {
    const wrapped: UntypedServiceImplementation = {};
    for (const [methodName, implementation] of Object.entries(handlers)) {
      const invoke = implementation as unknown as (
        call: ServerUnaryCall<Record<string, unknown>, unknown>,
        callback: sendUnaryData<unknown>,
      ) => void;
      wrapped[methodName] = ((
        call: ServerUnaryCall<Record<string, unknown>, unknown>,
        callback: sendUnaryData<unknown>,
      ) => {
        const rawNamespaceName = typeof call.request.namespace === 'string' ? call.request.namespace : '';
        let releaseLongRunningRequest = (): void => undefined;
        let callerType: string;
        let isWorkflowApi: boolean;
        try {
          validateTemporalPayloadSizes(call.request);
          if (rawNamespaceName) validateIdentifierLength(rawNamespaceName, 'namespace');
          const namespaceName = rawNamespaceName.trim();
          const authenticatedClaims = authenticatedClaimsFromMetadata(call.metadata);
          if (namespaceName && this.isLongRunningMethod(methodName, call.request)) {
            const internalPerNamespacePoll = this.isInternalPerNamespacePoll(
              methodName, call.request, authenticatedClaims,
            );
            releaseLongRunningRequest = this.acquireLongRunningRequest(
              namespaceName,
              methodName,
              internalPerNamespacePoll,
            );
          }
          const callerTypeMetadata = call.metadata.get('caller-type')[0];
          callerType = typeof callerTypeMetadata === 'string' ? callerTypeMetadata : '';
          // The caller-type header is client-controlled; operator priority needs an authenticated admin principal.
          if (callerType.toLowerCase() === 'operator' && !isOperatorPrincipal(authenticatedClaims)) callerType = '';
          isWorkflowApi = call.getPath().startsWith('/temporal.api.workflowservice.v1.WorkflowService/');
        } catch (error) {
          releaseLongRunningRequest();
          callback(asServiceError(error, call.getPath()));
          return;
        }
        let completed = false;
        const finish: sendUnaryData<unknown> = (error, response) => {
          if (!completed) {
            completed = true;
            releaseLongRunningRequest();
          }
          callback(error, response);
        };
        void this.check(methodName, call.request, callerType, isWorkflowApi, call).then(
          () => {
            try {
              invoke(call as ServerUnaryCall<Record<string, unknown>, unknown>, finish);
            } catch (error) {
              finish(asServiceError(error, call.getPath()));
            }
          },
          error => {
            releaseLongRunningRequest();
            callback(asServiceError(error, call.getPath()));
          },
        );
      }) as unknown as UntypedServiceImplementation[string];
    }
    return wrapped;
  }

  private async check(
    methodName: string,
    request: Record<string, unknown>,
    callerType: string,
    isWorkflowApi: boolean,
    call: ServerUnaryCall<Record<string, unknown>, unknown>,
  ): Promise<void> {
    const namespaceName = typeof request.namespace === 'string' ? request.namespace.trim() : '';
    const now = performance.now();
    const hostCount = this.frontendHostCount();
    const rateClass = isWorkflowApi
      ? this.namespaceRateClassForMethod(methodName, request)
      : 'execution';

    if (isWorkflowApi) {
      const priority = this.priorityForMethod(methodName, request, callerType, rateClass);
      const hostQuota = this.hostQuotaForClass(rateClass, hostCount);
      this.consumePriorityQuota('system', rateClass, '', priority, hostQuota, 2, now);
      if (namespaceName) {
        const namespaceQuota = this.namespaceQuotaForClass(rateClass, namespaceName, hostCount);
        const waitForToken = taskQueuePollMethods.has(methodName) &&
          this.config.pollWaitForNamespaceRateLimitTokenForNamespace(namespaceName);
        const reservation = this.consumePriorityQuota(
          'namespace', rateClass, namespaceName, priority, namespaceQuota.rate, namespaceQuota.burstRatio, now,
          waitForToken,
        );
        if (reservation) await this.waitForPriorityReservation(reservation, call, namespaceName);
      }
    } else {
      const hostRps = this.effectiveFrontendRps(hostCount);
      const hostBucket = this.getHostBucket('fallback\u0000execution', hostRps, now);
      this.refill(hostBucket, hostRps, this.hostBurstCapacity(hostRps), now);
      const namespaceQuota = namespaceName
        ? this.namespaceQuotaForClass('execution', namespaceName, hostCount)
        : undefined;
      const namespaceCapacity = namespaceQuota
        ? this.namespaceBurstCapacity(namespaceQuota.rate, namespaceQuota.burstRatio)
        : 0;
      const namespaceBucket = namespaceName && namespaceQuota
        ? this.getNamespaceBucket(`fallback\u0000${namespaceName}`, namespaceCapacity, now)
        : undefined;
      if (namespaceBucket && namespaceQuota) {
        this.refill(namespaceBucket, namespaceQuota.rate, namespaceCapacity, now);
      }

      if (hostRps > 0 && hostBucket.tokens < 1) {
        throw rateLimitError(
          temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
          'Frontend request rate limit exceeded',
        );
      }
      if (namespaceQuota && namespaceQuota.rate > 0 && namespaceBucket && namespaceBucket.tokens < 1) {
        throw rateLimitError(
          temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
          `Namespace ${namespaceName} request rate limit exceeded`,
        );
      }
      if (hostRps > 0) hostBucket.tokens -= 1;
      if (namespaceQuota && namespaceQuota.rate > 0 && namespaceBucket) namespaceBucket.tokens -= 1;
    }

    if (isWorkflowApi && namespaceName && workerDeploymentReadRateLimitedMethods.has(methodName)) {
      const quota = this.workerDeploymentReadQuotaForNamespace(namespaceName, hostCount);
      const capacity = this.defaultRateBurstCapacity(quota.rate, quota.burstRatio);
      const bucket = this.getNamespaceBucket(`workerDeploymentRead\u0000${namespaceName}`, capacity, now);
      this.refill(bucket, quota.rate, capacity, now);
      if (bucket.tokens < 1) {
        throw rateLimitError(
          temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
          `Worker Deployment Read API rate limit exceeded for namespace ${namespaceName}`,
        );
      }
      bucket.tokens -= 1;
    }
  }

  private isLongRunningMethod(methodName: string, request: Record<string, unknown>): boolean {
    if (methodName === 'getWorkflowExecutionHistory') return request.waitNewEvent === true;
    if (methodName === 'describeActivityExecution' || methodName === 'describeNexusOperationExecution') {
      const longPollToken = request.longPollToken;
      return typeof longPollToken === 'string'
        ? longPollToken.length > 0
        : longPollToken instanceof Uint8Array && longPollToken.length > 0;
    }
    return unconditionallyLongRunningMethods.has(methodName);
  }

  private isInternalPerNamespacePoll(
    methodName: string,
    request: Record<string, unknown>,
    authenticatedClaims: ReturnType<typeof authenticatedClaimsFromMetadata>,
  ): boolean {
    if (!taskQueuePollMethods.has(methodName)) return false;
    if (typeof request.taskQueue !== 'object' || request.taskQueue === null) return false;
    const taskQueue = request.taskQueue as Record<string, unknown>;
    const isSticky = Number(taskQueue.kind) === temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_STICKY;
    const normalName = typeof taskQueue.normalName === 'string' ? taskQueue.normalName : '';
    const name = typeof taskQueue.name === 'string' ? taskQueue.name : '';
    const effectiveName = isSticky && normalName ? normalName : name;
    const isInternalQueue = effectiveName.startsWith('temporal-sys-per-ns-') ||
      effectiveName === 'temporal-sys-worker-controller-per-ns-tq';
    // Authenticated callers need the trusted server-worker claim; a task-queue name alone is caller-controlled.
    return isInternalQueue && (!authenticatedClaims || authenticatedClaims.principalType === 'temporal');
  }

  private namespaceRateClassForMethod(
    methodName: string,
    request: Record<string, unknown>,
  ): FrontendRateClass {
    if (methodName === 'describeTaskQueue' && request.reportTaskReachability === true) return 'visibility';
    if (visibilityRateLimitedMethods.has(methodName)) return 'visibility';
    if (namespaceReplicationInducingRateLimitedMethods.has(methodName)) return 'namespaceReplicationInducing';
    return 'execution';
  }

  private priorityForMethod(
    methodName: string,
    request: Record<string, unknown>,
    callerType: string,
    rateClass: FrontendRateClass,
  ): number {
    if (callerType.toLowerCase() === 'operator') return 0;
    if (methodName === 'getWorkflowExecutionHistory' && request.waitNewEvent === true) return 5;
    if (methodName === 'describeActivityExecution' &&
      ((typeof request.longPollToken === 'string' && request.longPollToken.length > 0) ||
        (request.longPollToken instanceof Uint8Array && request.longPollToken.length > 0))) return 5;
    if (rateClass === 'visibility') return 1;
    if (rateClass === 'namespaceReplicationInducing') {
      return namespaceReplicationInducingPriorityByMethod.get(methodName) ?? 2;
    }
    return executionPriorityByMethod.get(methodName) ?? 5;
  }

  private hostQuotaForClass(rateClass: FrontendRateClass, hostCount: number): number {
    return rateClass === 'namespaceReplicationInducing'
      ? this.config.frontendNamespaceReplicationInducingApisHostRps()
      : this.effectiveFrontendRps(hostCount);
  }

  private consumePriorityQuota(
    scope: 'system' | 'namespace',
    rateClass: FrontendRateClass,
    namespaceName: string,
    priority: number,
    rate: number,
    burstRatio: number,
    now: number,
    waitForToken = false,
  ): PriorityRateReservation | undefined {
    if (rate <= 0) return undefined;
    const priorities = prioritiesByRateClass[rateClass];
    const priorityIndex = priorities.indexOf(priority);
    if (priorityIndex < 0) throw new Error(`Unknown ${rateClass} API priority ${priority}`);
    const capacity = scope === 'system'
      ? this.hostBurstCapacity(rate)
      : this.namespaceBurstCapacity(rate, burstRatio);
    const charges = priorities.slice(priorityIndex).map(bucketPriority => {
      const key = scope === 'system'
        ? `${rateClass}\u0000priority:${bucketPriority}`
        : `${rateClass}\u0000${namespaceName}\u0000priority:${bucketPriority}`;
      const bucket = scope === 'system'
        ? this.getHostBucket(key, rate, now)
        : this.getNamespaceBucket(key, capacity, now);
      const bucketRate = bucketPriority === 0 ? rate * this.config.operatorRpsRatio() : rate;
      this.refill(bucket, bucketRate, capacity, now);
      return { bucket, rate: bucketRate, capacity };
    });
    const selected = charges[0]!;
    const delayMs = selected.bucket.tokens < 1
      ? (1 - selected.bucket.tokens) / selected.rate * 1000
      : 0;
    if (delayMs > 0 && !waitForToken) {
      const message = scope === 'system'
        ? 'Frontend request rate limit exceeded'
        : `Namespace ${namespaceName} request rate limit exceeded`;
      throw rateLimitError(
        scope === 'system'
          ? temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_SYSTEM
          : temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
        message,
      );
    }
    for (const charge of charges) charge.bucket.tokens -= 1;
    return delayMs > 0 ? { delayMs, charges } : undefined;
  }

  private async waitForPriorityReservation(
    reservation: PriorityRateReservation,
    call: ServerUnaryCall<Record<string, unknown>, unknown>,
    namespaceName: string,
  ): Promise<void> {
    const cancelReservation = (): void => {
      const now = performance.now();
      for (const charge of reservation.charges) {
        this.refill(charge.bucket, charge.rate, charge.capacity, now);
        charge.bucket.tokens = Math.min(charge.capacity, charge.bucket.tokens + 1);
      }
    };
    const deadline = call.getDeadline();
    const deadlineMs = deadline instanceof Date ? deadline.getTime() : Number(deadline);
    const remainingMs = deadlineMs - Date.now();
    const criticalLongPollTimeoutMs = 10_000;
    if (call.cancelled) {
      cancelReservation();
      throw new RpcError(status.CANCELLED, 'Request was cancelled');
    }
    if (!Number.isFinite(reservation.delayMs)) {
      cancelReservation();
      throw rateLimitError(
        temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
        `Namespace ${namespaceName} request rate limit exceeded`,
      );
    }
    if (Number.isFinite(deadlineMs) &&
      (remainingMs <= criticalLongPollTimeoutMs || reservation.delayMs > remainingMs - criticalLongPollTimeoutMs)) {
      cancelReservation();
      throw rateLimitError(
        temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
        `Namespace ${namespaceName} request rate limit exceeded`,
      );
    }

    try {
      await new Promise<void>((resolve, reject) => {
        let settled = false;
        let timer: ReturnType<typeof setTimeout> | undefined;
        let removeCancellationListener = (): void => undefined;
        const finish = (error?: Error): void => {
          if (settled) return;
          settled = true;
          if (timer) clearTimeout(timer);
          removeCancellationListener();
          if (error) reject(error);
          else resolve();
        };
        const waitStartedAt = performance.now();
        const waitForRemainingDelay = (): void => {
          const remainingDelayMs = reservation.delayMs - (performance.now() - waitStartedAt);
          if (remainingDelayMs <= 0) {
            finish();
            return;
          }
          timer = setTimeout(waitForRemainingDelay, Math.min(remainingDelayMs, MAX_NODE_TIMER_DELAY_MS));
        };
        removeCancellationListener = (): void => {
          call.removeListener('cancelled', onCancelled);
        };
        const onCancelled = (): void => finish(new RpcError(status.CANCELLED, 'Request was cancelled'));
        if (call.cancelled) onCancelled();
        else {
          call.on('cancelled', onCancelled);
          waitForRemainingDelay();
        }
      });
    } catch (error) {
      cancelReservation();
      throw error;
    }
  }

  private namespaceQuotaForClass(
    rateClass: FrontendRateClass,
    namespaceName: string,
    hostCount: number,
  ): { rate: number; burstRatio: number } {
    let globalRate: number;
    let perInstanceRate: number;
    let burstRatio: number;
    switch (rateClass) {
      case 'visibility':
        globalRate = this.config.frontendGlobalNamespaceVisibilityRpsForNamespace(namespaceName);
        perInstanceRate = this.config.frontendNamespaceVisibilityRpsForNamespace(namespaceName);
        burstRatio = this.config.frontendNamespaceVisibilityBurstRatioForNamespace(namespaceName);
        break;
      case 'namespaceReplicationInducing':
        globalRate = this.config.frontendGlobalNamespaceReplicationInducingApisRpsForNamespace(namespaceName);
        perInstanceRate = this.config.frontendNamespaceReplicationInducingApisRpsForNamespace(namespaceName);
        burstRatio = this.config.frontendNamespaceReplicationInducingApisBurstRatioForNamespace(namespaceName);
        break;
      case 'execution':
        globalRate = this.config.frontendGlobalNamespaceRpsForNamespace(namespaceName);
        perInstanceRate = this.config.frontendNamespaceRpsForNamespace(namespaceName);
        burstRatio = this.config.frontendNamespaceBurstRatioForNamespace(namespaceName);
    }
    const rate = globalRate > 0 && hostCount > 0 ? globalRate / hostCount : perInstanceRate;
    return { rate, burstRatio };
  }

  private workerDeploymentReadQuotaForNamespace(
    namespaceName: string,
    hostCount: number,
  ): { rate: number; burstRatio: number } {
    const globalRate = this.config.frontendGlobalNamespaceWorkerDeploymentReadRpsForNamespace(namespaceName);
    return {
      rate: globalRate > 0 && hostCount > 0 ? globalRate / hostCount : 0,
      burstRatio: this.config.frontendGlobalNamespaceWorkerDeploymentReadBurstRatioForNamespace(namespaceName),
    };
  }

  private effectiveFrontendRps(hostCount: number): number {
    const globalRps = this.config.frontendGlobalRps();
    if (globalRps > 0 && hostCount > 0) return globalRps / hostCount;
    return this.config.frontendRps();
  }

  private hostBurstCapacity(rate: number): number {
    if (rate <= 0) return 1;
    return boundedTokenBucketCapacity(rate * 2, false);
  }

  private namespaceBurstCapacity(rate: number, burstRatio: number): number {
    if (rate <= 0 || burstRatio <= 0) return 0;
    return boundedTokenBucketCapacity(rate * burstRatio, true);
  }

  private defaultRateBurstCapacity(rate: number, burstRatio: number): number {
    if (rate <= 0 || burstRatio <= 0) return 0;
    return boundedTokenBucketCapacity(rate * burstRatio, false);
  }

  private acquireLongRunningRequest(
    namespaceName: string,
    methodName: string,
    internalPerNamespacePoll: boolean,
  ): () => void {
    const globalLimit = internalPerNamespacePoll
      ? this.config.frontendGlobalInternalPerNSNamespaceCountForNamespace(namespaceName)
      : this.config.frontendGlobalNamespaceCountForNamespace(namespaceName);
    const hostCount = this.frontendHostCount();
    const limit = globalLimit > 0 && hostCount > 0
      // Concurrency slots are integral; rounding up keeps a positive global budget usable on every Frontend.
      ? Math.ceil(globalLimit / hostCount)
      : internalPerNamespacePoll
        ? this.config.frontendInternalPerNSNamespaceCountForNamespace(namespaceName)
        : this.config.frontendNamespaceCountForNamespace(namespaceName);
    const key = `${namespaceName}\u0000${methodName}\u0000${internalPerNamespacePoll ? 'internal' : 'default'}`;
    const active = this.activeLongRunningRequests.get(key) ?? 0;
    if (active + 1 > limit) {
      throw rateLimitError(
        temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
        `Namespace ${namespaceName} has reached the concurrent request limit for ${methodName}`,
        concurrentLimitCause,
      );
    }
    this.activeLongRunningRequests.set(key, active + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const current = this.activeLongRunningRequests.get(key) ?? 0;
      if (current <= 1) this.activeLongRunningRequests.delete(key);
      else this.activeLongRunningRequests.set(key, current - 1);
    };
  }

  private getHostBucket(bucketKey: string, rate: number, now: number): TokenBucket {
    const existing = this.hostBuckets.get(bucketKey);
    if (existing) return existing;
    const bucket = { tokens: this.hostBurstCapacity(rate), updatedAt: now };
    this.hostBuckets.set(bucketKey, bucket);
    return bucket;
  }

  private getNamespaceBucket(bucketKey: string, capacity: number, now: number): TokenBucket {
    const existing = this.namespaceBuckets.get(bucketKey);
    if (existing) {
      // Refresh LRU order so active namespaces survive eviction.
      this.namespaceBuckets.delete(bucketKey);
      this.namespaceBuckets.set(bucketKey, existing);
      return existing;
    }

    this.newNamespaceBuckets += 1;
    if (this.newNamespaceBuckets % 256 === 0 || this.namespaceBuckets.size >= this.maxNamespaceBuckets) {
      this.removeIdleNamespaceBuckets(now);
    }
    while (this.namespaceBuckets.size >= this.maxNamespaceBuckets) {
      const leastRecentlyUsed = this.namespaceBuckets.keys().next().value;
      if (leastRecentlyUsed === undefined) break;
      this.namespaceBuckets.delete(leastRecentlyUsed);
    }
    const bucket = { tokens: capacity, updatedAt: now };
    this.namespaceBuckets.set(bucketKey, bucket);
    return bucket;
  }

  private refill(bucket: TokenBucket, rate: number, capacity: number, now: number): void {
    if (rate <= 0) return;
    const elapsedSeconds = Math.max(0, now - bucket.updatedAt) / 1000;
    bucket.tokens = Math.min(capacity, bucket.tokens + elapsedSeconds * rate);
    bucket.updatedAt = now;
  }

  private removeIdleNamespaceBuckets(now: number): void {
    const idleBefore = now - namespaceBucketIdleMs;
    for (const [namespaceName, bucket] of this.namespaceBuckets) {
      if (bucket.updatedAt < idleBefore) this.namespaceBuckets.delete(namespaceName);
    }
  }
}

function boundedTokenBucketCapacity(rawCapacity: number, roundUp: boolean): number {
  if (!(rawCapacity > 0)) return 1;
  if (rawCapacity >= maximumTokenBucketCapacity) return maximumTokenBucketCapacity;
  return Math.max(1, roundUp ? Math.ceil(rawCapacity) : Math.floor(rawCapacity));
}
