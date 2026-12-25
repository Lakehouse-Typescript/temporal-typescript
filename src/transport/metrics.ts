import { createServer, type IncomingMessage, type Server as HttpServer } from 'node:http';
import { timingSafeEqual } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import {
  ResponderBuilder,
  ServerInterceptingCall,
  status,
  type ServerInterceptor,
} from '@grpc/grpc-js';
import type {
  PollerScalingDecisionDirection,
  PollerScalingDecisionMetric,
  PollerScalingDecisionReason,
  PollerScalingTaskType,
} from '../matching/poller-scaling.js';
import { isLoopbackHost } from './network-address.js';
import {
  closeHttpRequestAfterResponse,
  drainOrCloseRejectedHttpRequest,
  httpRequestHasBody,
} from './http-request-lifecycle.js';
import { compareStringsOrdinal } from '../string-order.js';
import { envBoolean } from '../config/env.js';

const durationBucketsSeconds = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10] as const;
/** Store calls range from sub-millisecond SQLite reads to multi-second contended transactions. */
const persistenceDurationBucketsSeconds =
  [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10] as const;
const workflowHeartbeatNotificationDurationBucketsSeconds =
  [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 1.5, 2.5, 5, 10, 15, 30] as const;
const maximumWorkflowHeartbeatMetricNamespaces = 10_000;
const overflowWorkflowHeartbeatMetricNamespace = '__temporal_overflow__';

const grpcStatusNames: Record<number, string> = {
  [status.OK]: 'OK',
  [status.CANCELLED]: 'CANCELLED',
  [status.UNKNOWN]: 'UNKNOWN',
  [status.INVALID_ARGUMENT]: 'INVALID_ARGUMENT',
  [status.DEADLINE_EXCEEDED]: 'DEADLINE_EXCEEDED',
  [status.NOT_FOUND]: 'NOT_FOUND',
  [status.ALREADY_EXISTS]: 'ALREADY_EXISTS',
  [status.PERMISSION_DENIED]: 'PERMISSION_DENIED',
  [status.RESOURCE_EXHAUSTED]: 'RESOURCE_EXHAUSTED',
  [status.FAILED_PRECONDITION]: 'FAILED_PRECONDITION',
  [status.ABORTED]: 'ABORTED',
  [status.OUT_OF_RANGE]: 'OUT_OF_RANGE',
  [status.UNIMPLEMENTED]: 'UNIMPLEMENTED',
  [status.INTERNAL]: 'INTERNAL',
  [status.UNAVAILABLE]: 'UNAVAILABLE',
  [status.DATA_LOSS]: 'DATA_LOSS',
  [status.UNAUTHENTICATED]: 'UNAUTHENTICATED',
};

interface RpcIdentity {
  service: string;
  method: string;
}

interface RpcCounter extends RpcIdentity {
  code: string;
  value: number;
}

interface RpcHistogram extends RpcIdentity {
  count: number;
  sum: number;
  buckets: number[];
}

interface HttpApiIdentity {
  method: string;
  api: string;
}

interface HttpApiCounter extends HttpApiIdentity {
  code: string;
  value: number;
}

interface HttpApiHistogram extends HttpApiIdentity {
  count: number;
  sum: number;
  buckets: number[];
}

interface ActiveHttpApi extends HttpApiIdentity {
  value: number;
}

interface ActiveRpc extends RpcIdentity {
  value: number;
}

interface BackgroundProcessorSeries {
  processor: string;
  value: number;
}

interface BackgroundProcessorRunSeries extends BackgroundProcessorSeries {
  outcome: 'success' | 'error';
}

interface BackgroundProcessorHistogram {
  processor: string;
  count: number;
  sum: number;
  buckets: number[];
}

interface StoreOperationSeries {
  operation: string;
  count: number;
  sum: number;
  errors: number;
  buckets: number[];
}

interface PollerScaleDecisionSeries {
  task_type: PollerScalingTaskType;
  decision: PollerScalingDecisionDirection;
  reason: PollerScalingDecisionReason;
  value: number;
}

export interface MatchingTaskAddedMetric {
  namespaceId: string;
  taskQueue: string;
  taskAddResult: string;
  forwarded: boolean;
  versioningBehavior: string;
}

export interface MatchingTaskDroppedMetric {
  namespaceId: string;
  taskQueue: string;
  reason: string;
}

interface MatchingTaskAddedSeries {
  taskAddResult: string;
  forwarded: boolean;
  versioningBehavior: string;
  value: number;
}

interface MatchingTaskDroppedSeries {
  reason: string;
  value: number;
}

interface WorkflowHeartbeatNotificationCounterSeries {
  namespace: string;
  eventType: string;
  operation?: string;
  result?: string;
  value: number;
}

interface WorkflowHeartbeatNotificationLatencySeries {
  namespace: string;
  eventType: string;
  count: number;
  sum: number;
  buckets: number[];
}

function identityKey(service: string, method: string): string {
  return JSON.stringify([service, method]);
}

function counterKey(service: string, method: string, code: string): string {
  return JSON.stringify([service, method, code]);
}

function escapeLabel(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll('\n', '\\n').replaceAll('"', '\\"');
}

function rpcLabels(identity: RpcIdentity): string {
  return `service="${escapeLabel(identity.service)}",method="${escapeLabel(identity.method)}"`;
}

function httpApiIdentityKey(method: string, api: string): string {
  return JSON.stringify([method, api]);
}

function httpApiCounterKey(method: string, api: string, code: string): string {
  return JSON.stringify([method, api, code]);
}

function httpApiLabels(identity: HttpApiIdentity): string {
  return `method="${escapeLabel(identity.method)}",api="${escapeLabel(identity.api)}"`;
}

function httpApiCounterLabels(series: HttpApiCounter): string {
  return `${httpApiLabels(series)},code="${escapeLabel(series.code)}"`;
}

function compareHttpApi(left: HttpApiIdentity, right: HttpApiIdentity): number {
  return compareStringsOrdinal(left.method, right.method) || compareStringsOrdinal(left.api, right.api);
}

function processorLabels(processor: string): string {
  return `processor="${escapeLabel(processor)}"`;
}

function labelValue(value: number): string {
  return Number.isFinite(value) ? String(value) : '0';
}

function pollerScaleDecisionKey(metric: PollerScalingDecisionMetric): string {
  return JSON.stringify([
    metric.task_type,
    metric.decision,
    metric.reason,
  ]);
}

function pollerScaleDecisionLabels(metric: Pick<PollerScaleDecisionSeries, 'task_type' | 'decision' | 'reason'>): string {
  return `task_type="${escapeLabel(metric.task_type)}",` +
    `decision="${escapeLabel(metric.decision)}",reason="${escapeLabel(metric.reason)}"`;
}

function matchingTaskAddedKey(metric: MatchingTaskAddedMetric): string {
  return JSON.stringify([
    metric.taskAddResult,
    metric.forwarded,
    metric.versioningBehavior,
  ]);
}

function matchingTaskAddedLabels(metric: MatchingTaskAddedSeries): string {
  return `task_add_result="${escapeLabel(metric.taskAddResult)}",forwarded="${metric.forwarded}",` +
    `versioning_behavior="${escapeLabel(metric.versioningBehavior)}"`;
}

function matchingTaskDroppedKey(metric: MatchingTaskDroppedMetric): string {
  return JSON.stringify([metric.reason]);
}

function matchingTaskDroppedLabels(metric: MatchingTaskDroppedSeries): string {
  return `reason="${escapeLabel(metric.reason)}"`;
}

function workflowHeartbeatNotificationCounterKey(
  metric: Omit<WorkflowHeartbeatNotificationCounterSeries, 'value'>,
): string {
  return JSON.stringify([metric.namespace, metric.eventType, metric.operation ?? '', metric.result ?? '']);
}

function workflowHeartbeatNotificationCounterLabels(metric: WorkflowHeartbeatNotificationCounterSeries): string {
  const labels = [
    `namespace="${escapeLabel(metric.namespace)}"`,
    `event_type="${escapeLabel(metric.eventType)}"`,
  ];
  if (metric.operation !== undefined) labels.push(`operation="${escapeLabel(metric.operation)}"`);
  if (metric.result !== undefined) labels.push(`result="${escapeLabel(metric.result)}"`);
  return labels.join(',');
}

function compareWorkflowHeartbeatNotificationCounter(
  left: WorkflowHeartbeatNotificationCounterSeries,
  right: WorkflowHeartbeatNotificationCounterSeries,
): number {
  return compareStringsOrdinal(left.namespace, right.namespace) || compareStringsOrdinal(left.eventType, right.eventType) ||
    compareStringsOrdinal(left.operation ?? '', right.operation ?? '') ||
    compareStringsOrdinal(left.result ?? '', right.result ?? '');
}

export class PrometheusRpcMetrics {
  private readonly requests = new Map<string, RpcCounter>();
  private readonly durations = new Map<string, RpcHistogram>();
  private readonly active = new Map<string, ActiveRpc>();
  private readonly httpRequests = new Map<string, HttpApiCounter>();
  private readonly httpDurations = new Map<string, HttpApiHistogram>();
  private readonly activeHttp = new Map<string, ActiveHttpApi>();
  private readonly processorRuns = new Map<string, BackgroundProcessorRunSeries>();
  private readonly processorDurations = new Map<string, BackgroundProcessorHistogram>();
  private readonly persistenceOperations = new Map<string, StoreOperationSeries>();
  private readonly matchingPersistenceOperations = new Map<string, StoreOperationSeries>();
  private readonly visibilityPersistenceOperations = new Map<string, StoreOperationSeries>();
  private readonly activeProcessors = new Map<string, BackgroundProcessorSeries>();
  private readonly processorItems = new Map<string, BackgroundProcessorSeries>();
  private readonly processorLastSuccess = new Map<string, number>();
  private readonly processorLastError = new Map<string, number>();
  private readonly backgroundQueueDepths = new Map<string, number>();
  private readonly pollerScaleDecisions = new Map<string, PollerScaleDecisionSeries>();
  private readonly matchingTasksAdded = new Map<string, MatchingTaskAddedSeries>();
  private readonly matchingTasksDropped = new Map<string, MatchingTaskDroppedSeries>();
  private readonly workflowHeartbeatNotificationBufferedInputs =
    new Map<string, WorkflowHeartbeatNotificationCounterSeries>();
  private readonly workflowHeartbeatNotificationEstimatedFirstInputs =
    new Map<string, WorkflowHeartbeatNotificationCounterSeries>();
  private readonly workflowHeartbeatNotificationResults =
    new Map<string, WorkflowHeartbeatNotificationCounterSeries>();
  private readonly workflowHeartbeatNotificationDispatchLatencies =
    new Map<string, WorkflowHeartbeatNotificationLatencySeries>();
  private readonly workflowHeartbeatMetricNamespaces = new Set<string>();
  private readonly workerDeploymentRoutingCacheRequests = new Map<'hit' | 'miss', number>();
  private workerDeploymentRoutingCacheInvalidations = 0;
  private workerDeploymentOneTimeOverridesFulfilled = 0;
  private taskQueueUserDataReplicationDropped = 0;
  private readonly startedAtSeconds = Date.now() / 1000;
  private matchingBacklogAgeSeconds?: number;
  private backgroundQueueSnapshotAtSeconds = 0;
  private backgroundQueueSnapshotFailures = 0;
  private historyShardsOwned: number | undefined;
  private outboundCircuitBreakerBlocked = 0;
  private outboundCircuitBreakerUntracked = 0;

  begin(service: string, method: string): (code: number | undefined) => void {
    const key = identityKey(service, method);
    const active = this.active.get(key) ?? { service, method, value: 0 };
    active.value += 1;
    this.active.set(key, active);
    const startedAt = performance.now();
    let completed = false;

    return code => {
      if (completed) return;
      completed = true;

      active.value = Math.max(0, active.value - 1);

      const codeName = code === undefined ? 'UNKNOWN' : grpcStatusNames[code] ?? 'UNKNOWN';
      const requestKey = counterKey(service, method, codeName);
      const requestSeries = this.requests.get(requestKey) ?? { service, method, code: codeName, value: 0 };
      requestSeries.value += 1;
      this.requests.set(requestKey, requestSeries);

      const durationSeconds = Math.max(0, performance.now() - startedAt) / 1000;
      const durationSeries = this.durations.get(key) ?? {
        service,
        method,
        count: 0,
        sum: 0,
        buckets: durationBucketsSeconds.map(() => 0),
      };
      durationSeries.count += 1;
      durationSeries.sum += durationSeconds;
      const bucketIndex = durationBucketsSeconds.findIndex(bound => durationSeconds <= bound);
      if (bucketIndex >= 0) {
        durationSeries.buckets[bucketIndex] = (durationSeries.buckets[bucketIndex] ?? 0) + 1;
      }
      this.durations.set(key, durationSeries);
    };
  }

  beginHttp(method: string, api: string): (statusCode: number | undefined) => void {
    const key = httpApiIdentityKey(method, api);
    const active = this.activeHttp.get(key) ?? { method, api, value: 0 };
    active.value += 1;
    this.activeHttp.set(key, active);
    const startedAt = performance.now();
    let completed = false;

    return statusCode => {
      if (completed) return;
      completed = true;
      active.value = Math.max(0, active.value - 1);

      const code = statusCode === undefined ? 'aborted' : String(statusCode);
      const requestKey = httpApiCounterKey(method, api, code);
      const requestSeries = this.httpRequests.get(requestKey) ?? { method, api, code, value: 0 };
      requestSeries.value += 1;
      this.httpRequests.set(requestKey, requestSeries);

      const durationSeconds = Math.max(0, performance.now() - startedAt) / 1000;
      const durationSeries = this.httpDurations.get(key) ?? {
        method,
        api,
        count: 0,
        sum: 0,
        buckets: durationBucketsSeconds.map(() => 0),
      };
      durationSeries.count += 1;
      durationSeries.sum += durationSeconds;
      const bucketIndex = durationBucketsSeconds.findIndex(bound => durationSeconds <= bound);
      if (bucketIndex >= 0) {
        durationSeries.buckets[bucketIndex] = (durationSeries.buckets[bucketIndex] ?? 0) + 1;
      }
      this.httpDurations.set(key, durationSeries);
    };
  }

  beginProcessor(processor: string): (
    outcome: 'success' | 'error',
    itemsProcessed?: number,
  ) => void {
    const active = this.activeProcessors.get(processor) ?? { processor, value: 0 };
    active.value += 1;
    this.activeProcessors.set(processor, active);
    const startedAt = performance.now();
    let completed = false;

    return (outcome, itemsProcessed = 0) => {
      if (completed) return;
      completed = true;
      active.value = Math.max(0, active.value - 1);

      const runKey = JSON.stringify([processor, outcome]);
      const runSeries = this.processorRuns.get(runKey) ?? { processor, outcome, value: 0 };
      runSeries.value += 1;
      this.processorRuns.set(runKey, runSeries);

      const durationSeconds = Math.max(0, performance.now() - startedAt) / 1000;
      const durationSeries = this.processorDurations.get(processor) ?? {
        processor,
        count: 0,
        sum: 0,
        buckets: durationBucketsSeconds.map(() => 0),
      };
      durationSeries.count += 1;
      durationSeries.sum += durationSeconds;
      const bucketIndex = durationBucketsSeconds.findIndex(bound => durationSeconds <= bound);
      if (bucketIndex >= 0) {
        durationSeries.buckets[bucketIndex] = (durationSeries.buckets[bucketIndex] ?? 0) + 1;
      }
      this.processorDurations.set(processor, durationSeries);

      const itemSeries = this.processorItems.get(processor) ?? { processor, value: 0 };
      itemSeries.value += Number.isFinite(itemsProcessed) ? Math.max(0, Math.floor(itemsProcessed)) : 0;
      this.processorItems.set(processor, itemSeries);

      const completedAt = Date.now() / 1000;
      if (outcome === 'success') this.processorLastSuccess.set(processor, completedAt);
      else this.processorLastError.set(processor, completedAt);
    };
  }

  recordBackgroundQueueSnapshot(depths: Readonly<Record<string, number | undefined>>, updatedAtMs = Date.now(), matchingAgeMs?: number): void {
    if (matchingAgeMs !== undefined) this.matchingBacklogAgeSeconds = Math.max(0, matchingAgeMs) / 1000;
    for (const [queue, depth] of Object.entries(depths)) {
      if (depth === undefined || !Number.isFinite(depth)) continue;
      this.backgroundQueueDepths.set(queue, Math.max(0, Math.floor(depth)));
    }
    this.backgroundQueueSnapshotAtSeconds = updatedAtMs / 1000;
  }

  recordBackgroundQueueSnapshotFailure(): void {
    this.backgroundQueueSnapshotFailures += 1;
  }

  recordHistoryShardsOwned(count: number): void {
    if (Number.isSafeInteger(count) && count >= 0) this.historyShardsOwned = count;
  }

  recordOutboundCircuitBreakerBlocked(): void {
    this.outboundCircuitBreakerBlocked += 1;
  }

  recordOutboundCircuitBreakerUntracked(): void {
    this.outboundCircuitBreakerUntracked += 1;
  }

  recordPollerScaleDecision(metric: PollerScalingDecisionMetric): void {
    const key = pollerScaleDecisionKey(metric);
    const series = this.pollerScaleDecisions.get(key) ?? {
      task_type: metric.task_type,
      decision: metric.decision,
      reason: metric.reason,
      value: 0,
    };
    series.value += 1;
    this.pollerScaleDecisions.set(key, series);
  }

  recordMatchingTaskAdded(metric: MatchingTaskAddedMetric): void {
    const key = matchingTaskAddedKey(metric);
    const series = this.matchingTasksAdded.get(key) ?? {
      taskAddResult: metric.taskAddResult,
      forwarded: metric.forwarded,
      versioningBehavior: metric.versioningBehavior,
      value: 0,
    };
    series.value += 1;
    this.matchingTasksAdded.set(key, series);
  }

  recordMatchingTaskDropped(metric: MatchingTaskDroppedMetric): void {
    const key = matchingTaskDroppedKey(metric);
    const series = this.matchingTasksDropped.get(key) ?? { reason: metric.reason, value: 0 };
    series.value += 1;
    this.matchingTasksDropped.set(key, series);
  }

  recordWorkflowHeartbeatNotificationBufferedInput(
    namespace: string,
    eventType: string,
    estimatedFirstInput: boolean,
    operation?: string,
  ): void {
    const metricNamespace = this.workflowHeartbeatMetricNamespace(namespace);
    this.incrementWorkflowHeartbeatNotificationCounter(this.workflowHeartbeatNotificationBufferedInputs, {
      namespace: metricNamespace, eventType, ...(operation === undefined ? {} : { operation }),
    });
    if (estimatedFirstInput) {
      this.incrementWorkflowHeartbeatNotificationCounter(this.workflowHeartbeatNotificationEstimatedFirstInputs, {
        namespace: metricNamespace, eventType, ...(operation === undefined ? {} : { operation }),
      });
    }
  }

  recordWorkflowHeartbeatNotificationResult(namespace: string, eventType: string, result: string): void {
    this.incrementWorkflowHeartbeatNotificationCounter(this.workflowHeartbeatNotificationResults, {
      namespace: this.workflowHeartbeatMetricNamespace(namespace), eventType, result,
    });
  }

  recordWorkflowHeartbeatNotificationDispatchLatency(namespace: string, eventType: string, durationMs: number): void {
    const metricNamespace = this.workflowHeartbeatMetricNamespace(namespace);
    const key = JSON.stringify([metricNamespace, eventType]);
    const series = this.workflowHeartbeatNotificationDispatchLatencies.get(key) ?? {
      namespace: metricNamespace,
      eventType,
      count: 0,
      sum: 0,
      buckets: workflowHeartbeatNotificationDurationBucketsSeconds.map(() => 0),
    };
    const durationSeconds = Number.isFinite(durationMs) ? Math.max(0, durationMs) / 1000 : 0;
    series.count += 1;
    series.sum += durationSeconds;
    const bucketIndex = workflowHeartbeatNotificationDurationBucketsSeconds.findIndex(bound => durationSeconds <= bound);
    if (bucketIndex >= 0) series.buckets[bucketIndex] = (series.buckets[bucketIndex] ?? 0) + 1;
    this.workflowHeartbeatNotificationDispatchLatencies.set(key, series);
  }

  private workflowHeartbeatMetricNamespace(namespace: string): string {
    if (namespace === overflowWorkflowHeartbeatMetricNamespace ||
      this.workflowHeartbeatMetricNamespaces.has(namespace)) return namespace;
    if (this.workflowHeartbeatMetricNamespaces.size >= maximumWorkflowHeartbeatMetricNamespaces - 1) {
      return overflowWorkflowHeartbeatMetricNamespace;
    }
    this.workflowHeartbeatMetricNamespaces.add(namespace);
    return namespace;
  }

  private incrementWorkflowHeartbeatNotificationCounter(
    counters: Map<string, WorkflowHeartbeatNotificationCounterSeries>,
    metric: Omit<WorkflowHeartbeatNotificationCounterSeries, 'value'>,
  ): void {
    const key = workflowHeartbeatNotificationCounterKey(metric);
    const series = counters.get(key) ?? { ...metric, value: 0 };
    series.value += 1;
    counters.set(key, series);
  }

  recordWorkerDeploymentRoutingCacheRequest(result: 'hit' | 'miss'): void {
    this.workerDeploymentRoutingCacheRequests.set(
      result,
      (this.workerDeploymentRoutingCacheRequests.get(result) ?? 0) + 1,
    );
  }

  recordWorkerDeploymentRoutingCacheInvalidation(): void {
    this.workerDeploymentRoutingCacheInvalidations += 1;
  }

  recordWorkerDeploymentOneTimeOverrideFulfilled(): void {
    this.workerDeploymentOneTimeOverridesFulfilled += 1;
  }

  recordTaskQueueUserDataReplicationIncomingPerTypeDataDropped(_namespaceId: string): void {
    this.taskQueueUserDataReplicationDropped += 1;
  }

  /** Records one History store call (see `instrumentStoreLatency`). */
  recordPersistenceOperation(operation: string, durationSeconds: number, failed: boolean): void {
    this.recordStoreOperation(this.persistenceOperations, operation, durationSeconds, failed);
  }

  /** Records one Matching store call (see `instrumentStoreLatency`). */
  recordMatchingPersistenceOperation(operation: string, durationSeconds: number, failed: boolean): void {
    this.recordStoreOperation(this.matchingPersistenceOperations, operation, durationSeconds, failed);
  }

  /** Records one external Visibility store call (see `instrumentStoreLatency`). */
  recordVisibilityPersistenceOperation(operation: string, durationSeconds: number, failed: boolean): void {
    this.recordStoreOperation(this.visibilityPersistenceOperations, operation, durationSeconds, failed);
  }

  private recordStoreOperation(
    operations: Map<string, StoreOperationSeries>,
    operation: string,
    durationSeconds: number,
    failed: boolean,
  ): void {
    let series = operations.get(operation);
    if (!series) {
      series = { operation, count: 0, sum: 0, errors: 0, buckets: persistenceDurationBucketsSeconds.map(() => 0) };
      operations.set(operation, series);
    }
    const seconds = Number.isFinite(durationSeconds) ? Math.max(0, durationSeconds) : 0;
    series.count += 1;
    series.sum += seconds;
    if (failed) series.errors += 1;
    const bucketIndex = persistenceDurationBucketsSeconds.findIndex(bound => seconds <= bound);
    if (bucketIndex >= 0) series.buckets[bucketIndex] = (series.buckets[bucketIndex] ?? 0) + 1;
  }

  private renderPersistenceOperations(lines: string[]): void {
    this.renderStoreOperations(lines, this.persistenceOperations, 'temporal_persistence', 'History');
    this.renderStoreOperations(lines, this.matchingPersistenceOperations, 'temporal_matching_persistence', 'Matching');
    this.renderStoreOperations(lines, this.visibilityPersistenceOperations, 'temporal_visibility_persistence', 'Visibility');
  }

  private renderStoreOperations(
    lines: string[],
    operations: Map<string, StoreOperationSeries>,
    metricPrefix: string,
    storeName: string,
  ): void {
    const series = [...operations.values()].sort((left, right) => compareStringsOrdinal(left.operation, right.operation));
    lines.push(
      `# HELP ${metricPrefix}_latency_seconds Duration of ${storeName} store calls in seconds, by store method.`,
      `# TYPE ${metricPrefix}_latency_seconds histogram`,
    );
    for (const entry of series) {
      const labels = `operation="${escapeLabel(entry.operation)}"`;
      let cumulativeCount = 0;
      for (let index = 0; index < persistenceDurationBucketsSeconds.length; index += 1) {
        cumulativeCount += entry.buckets[index] ?? 0;
        lines.push(`${metricPrefix}_latency_seconds_bucket{${labels},le="${persistenceDurationBucketsSeconds[index]}"} ${cumulativeCount}`);
      }
      lines.push(`${metricPrefix}_latency_seconds_bucket{${labels},le="+Inf"} ${entry.count}`);
      lines.push(`${metricPrefix}_latency_seconds_sum{${labels}} ${labelValue(entry.sum)}`);
      lines.push(`${metricPrefix}_latency_seconds_count{${labels}} ${entry.count}`);
    }
    lines.push(
      `# HELP ${metricPrefix}_errors_total ${storeName} store calls that threw or rejected, by store method.`,
      `# TYPE ${metricPrefix}_errors_total counter`,
    );
    for (const entry of series) {
      lines.push(`${metricPrefix}_errors_total{operation="${escapeLabel(entry.operation)}"} ${entry.errors}`);
    }
  }

  render(): string {
    const nowSeconds = Date.now() / 1000;
    const lines = [
      '# HELP temporal_rpc_requests_total Completed gRPC requests by service, method, and status code.',
      '# TYPE temporal_rpc_requests_total counter',
    ];
    for (const series of [...this.requests.values()].sort(compareRpcSeries)) {
      lines.push(`temporal_rpc_requests_total{${rpcLabels(series)},code="${escapeLabel(series.code)}"} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_worker_deployment_routing_cache_requests_total Worker Deployment routing cache lookups by result.',
      '# TYPE temporal_worker_deployment_routing_cache_requests_total counter',
    );
    for (const result of ['hit', 'miss'] as const) {
      lines.push(
        'temporal_worker_deployment_routing_cache_requests_total{result="' + result + '"} ' +
          (this.workerDeploymentRoutingCacheRequests.get(result) ?? 0),
      );
    }
    lines.push(
      '# HELP temporal_worker_deployment_routing_cache_invalidations_total Local Worker Deployment routing cache invalidations.',
      '# TYPE temporal_worker_deployment_routing_cache_invalidations_total counter',
      'temporal_worker_deployment_routing_cache_invalidations_total ' +
        this.workerDeploymentRoutingCacheInvalidations,
    );
    lines.push(
      '# HELP temporal_worker_deployment_versioning_one_time_override_count Workflow tasks that fulfilled a one-time Worker Deployment version override.',
      '# TYPE temporal_worker_deployment_versioning_one_time_override_count counter',
      'temporal_worker_deployment_versioning_one_time_override_count ' +
        this.workerDeploymentOneTimeOverridesFulfilled,
    );

    lines.push(
      '# HELP temporal_poller_scale_decision_total Poller scaling decisions by task type, direction, and reason.',
      '# TYPE temporal_poller_scale_decision_total counter',
    );
    for (const series of [...this.pollerScaleDecisions.values()].sort((left, right) =>
      compareStringsOrdinal(left.task_type, right.task_type) ||
      compareStringsOrdinal(left.decision, right.decision) || compareStringsOrdinal(left.reason, right.reason))) {
      lines.push(`temporal_poller_scale_decision_total{${pollerScaleDecisionLabels(series)}} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_tasks_added_total Tasks added to durable Matching queues by task add result.',
      '# TYPE temporal_tasks_added_total counter',
    );
    for (const series of [...this.matchingTasksAdded.values()].sort((left, right) =>
      compareStringsOrdinal(left.taskAddResult, right.taskAddResult) || Number(left.forwarded) - Number(right.forwarded) ||
      compareStringsOrdinal(left.versioningBehavior, right.versioningBehavior))) {
      lines.push(`temporal_tasks_added_total{${matchingTaskAddedLabels(series)}} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_tasks_dropped_total Backlog tasks dropped from durable Matching queues by reason.',
      '# TYPE temporal_tasks_dropped_total counter',
    );
    for (const series of [...this.matchingTasksDropped.values()].sort((left, right) =>
      compareStringsOrdinal(left.reason, right.reason))) {
      lines.push(`temporal_tasks_dropped_total{${matchingTaskDroppedLabels(series)}} ${series.value}`);
    }

    const workflowHeartbeatNotificationCounters: Array<[
      string,
      string,
      Map<string, WorkflowHeartbeatNotificationCounterSeries>,
    ]> = [
      [
        'temporal_workflow_heartbeat_notification_buffered_input_total',
        'Events buffered during a started workflow task that could trigger a workflow heartbeat notification; namespaces beyond the per-process series limit share the __temporal_overflow__ label.',
        this.workflowHeartbeatNotificationBufferedInputs,
      ],
      [
        'temporal_workflow_heartbeat_notification_estimated_first_buffered_input_total',
        'Estimated first buffered inputs that can initiate a workflow heartbeat notification; namespaces beyond the per-process series limit share the __temporal_overflow__ label.',
        this.workflowHeartbeatNotificationEstimatedFirstInputs,
      ],
      [
        'temporal_workflow_heartbeat_notification_results_total',
        'Workflow heartbeat notification dispatch results by namespace, input type, and result; namespaces beyond the per-process series limit share the __temporal_overflow__ label.',
        this.workflowHeartbeatNotificationResults,
      ],
    ];
    for (const [name, help, counters] of workflowHeartbeatNotificationCounters) {
      lines.push(`# HELP ${name} ${help}`, `# TYPE ${name} counter`);
      for (const series of [...counters.values()].sort(compareWorkflowHeartbeatNotificationCounter)) {
        lines.push(`${name}{${workflowHeartbeatNotificationCounterLabels(series)}} ${series.value}`);
      }
    }

    const workflowHeartbeatNotificationDispatchLatencyName =
      'temporal_workflow_heartbeat_notification_dispatch_latency_seconds';
    lines.push(
      `# HELP ${workflowHeartbeatNotificationDispatchLatencyName} Matching dispatch latency for workflow heartbeat notifications, including errors and timeouts; namespaces beyond the per-process series limit share the __temporal_overflow__ label.`,
      `# TYPE ${workflowHeartbeatNotificationDispatchLatencyName} histogram`,
    );
    for (const series of [...this.workflowHeartbeatNotificationDispatchLatencies.values()].sort((left, right) =>
      compareStringsOrdinal(left.namespace, right.namespace) || compareStringsOrdinal(left.eventType, right.eventType))) {
      const labels = `namespace="${escapeLabel(series.namespace)}",event_type="${escapeLabel(series.eventType)}"`;
      let cumulativeCount = 0;
      for (let index = 0; index < workflowHeartbeatNotificationDurationBucketsSeconds.length; index += 1) {
        cumulativeCount += series.buckets[index] ?? 0;
        lines.push(
          `${workflowHeartbeatNotificationDispatchLatencyName}_bucket{${labels},le="${workflowHeartbeatNotificationDurationBucketsSeconds[index]}"} ${cumulativeCount}`,
        );
      }
      lines.push(
        `${workflowHeartbeatNotificationDispatchLatencyName}_bucket{${labels},le="+Inf"} ${series.count}`,
        `${workflowHeartbeatNotificationDispatchLatencyName}_sum{${labels}} ${labelValue(series.sum)}`,
        `${workflowHeartbeatNotificationDispatchLatencyName}_count{${labels}} ${series.count}`,
      );
    }

    lines.push(
      '# HELP temporal_task_queue_user_data_replication_incoming_per_type_data_dropped_total Replication merges that discarded non-empty incoming task queue type data.',
      '# TYPE temporal_task_queue_user_data_replication_incoming_per_type_data_dropped_total counter',
    );
    lines.push(`temporal_task_queue_user_data_replication_incoming_per_type_data_dropped_total ${this.taskQueueUserDataReplicationDropped}`);

    lines.push(
      '# HELP temporal_rpc_active_requests Current in-flight gRPC requests.',
      '# TYPE temporal_rpc_active_requests gauge',
    );
    for (const series of [...this.active.values()].sort(compareRpcSeries)) {
      lines.push(`temporal_rpc_active_requests{${rpcLabels(series)}} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_rpc_duration_seconds gRPC request duration in seconds.',
      '# TYPE temporal_rpc_duration_seconds histogram',
    );
    for (const series of [...this.durations.values()].sort(compareRpcSeries)) {
      let cumulativeCount = 0;
      for (let index = 0; index < durationBucketsSeconds.length; index += 1) {
        cumulativeCount += series.buckets[index] ?? 0;
        lines.push(
          `temporal_rpc_duration_seconds_bucket{${rpcLabels(series)},le="${durationBucketsSeconds[index]}"} ${cumulativeCount}`,
        );
      }
      lines.push(`temporal_rpc_duration_seconds_bucket{${rpcLabels(series)},le="+Inf"} ${series.count}`);
      lines.push(`temporal_rpc_duration_seconds_sum{${rpcLabels(series)}} ${labelValue(series.sum)}`);
      lines.push(`temporal_rpc_duration_seconds_count{${rpcLabels(series)}} ${series.count}`);
    }

    lines.push(
      '# HELP temporal_http_api_requests_total Completed HTTP API requests by method, API, and status code.',
      '# TYPE temporal_http_api_requests_total counter',
    );
    for (const series of [...this.httpRequests.values()].sort((left, right) =>
      compareHttpApi(left, right) || compareStringsOrdinal(left.code, right.code))) {
      lines.push(`temporal_http_api_requests_total{${httpApiCounterLabels(series)}} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_http_api_active_requests Current in-flight HTTP API requests.',
      '# TYPE temporal_http_api_active_requests gauge',
    );
    for (const series of [...this.activeHttp.values()].sort(compareHttpApi)) {
      lines.push(`temporal_http_api_active_requests{${httpApiLabels(series)}} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_http_api_request_duration_seconds HTTP API request duration in seconds.',
      '# TYPE temporal_http_api_request_duration_seconds histogram',
    );
    for (const series of [...this.httpDurations.values()].sort(compareHttpApi)) {
      let cumulativeCount = 0;
      for (let index = 0; index < durationBucketsSeconds.length; index += 1) {
        cumulativeCount += series.buckets[index] ?? 0;
        lines.push(
          `temporal_http_api_request_duration_seconds_bucket{${httpApiLabels(series)},le="${durationBucketsSeconds[index]}"} ${cumulativeCount}`,
        );
      }
      lines.push(`temporal_http_api_request_duration_seconds_bucket{${httpApiLabels(series)},le="+Inf"} ${series.count}`);
      lines.push(`temporal_http_api_request_duration_seconds_sum{${httpApiLabels(series)}} ${labelValue(series.sum)}`);
      lines.push(`temporal_http_api_request_duration_seconds_count{${httpApiLabels(series)}} ${series.count}`);
    }

    lines.push(
      '# HELP temporal_background_processor_runs_total Completed background processor runs by processor and outcome.',
      '# TYPE temporal_background_processor_runs_total counter',
    );
    for (const series of [...this.processorRuns.values()].sort((left, right) =>
      compareStringsOrdinal(left.processor, right.processor) || compareStringsOrdinal(left.outcome, right.outcome))) {
      lines.push(`temporal_background_processor_runs_total{${processorLabels(series.processor)},outcome="${series.outcome}"} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_background_processor_active Current in-flight background processor runs.',
      '# TYPE temporal_background_processor_active gauge',
    );
    for (const series of [...this.activeProcessors.values()].sort((left, right) =>
      compareStringsOrdinal(left.processor, right.processor))) {
      lines.push(`temporal_background_processor_active{${processorLabels(series.processor)}} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_background_processor_duration_seconds Background processor run duration in seconds.',
      '# TYPE temporal_background_processor_duration_seconds histogram',
    );
    for (const series of [...this.processorDurations.values()].sort((left, right) =>
      compareStringsOrdinal(left.processor, right.processor))) {
      let cumulativeCount = 0;
      for (let index = 0; index < durationBucketsSeconds.length; index += 1) {
        cumulativeCount += series.buckets[index] ?? 0;
        lines.push(
          `temporal_background_processor_duration_seconds_bucket{${processorLabels(series.processor)},le="${durationBucketsSeconds[index]}"} ${cumulativeCount}`,
        );
      }
      lines.push(`temporal_background_processor_duration_seconds_bucket{${processorLabels(series.processor)},le="+Inf"} ${series.count}`);
      lines.push(`temporal_background_processor_duration_seconds_sum{${processorLabels(series.processor)}} ${labelValue(series.sum)}`);
      lines.push(`temporal_background_processor_duration_seconds_count{${processorLabels(series.processor)}} ${series.count}`);
    }

    lines.push(
      '# HELP temporal_background_processor_items_total Items attempted by background processors.',
      '# TYPE temporal_background_processor_items_total counter',
    );
    for (const series of [...this.processorItems.values()].sort((left, right) =>
      compareStringsOrdinal(left.processor, right.processor))) {
      lines.push(`temporal_background_processor_items_total{${processorLabels(series.processor)}} ${series.value}`);
    }

    lines.push(
      '# HELP temporal_background_processor_last_success_timestamp_seconds Unix timestamp of the last successful processor run.',
      '# TYPE temporal_background_processor_last_success_timestamp_seconds gauge',
    );
    for (const series of [...this.activeProcessors.values()].sort((left, right) =>
      compareStringsOrdinal(left.processor, right.processor))) {
      lines.push(
        `temporal_background_processor_last_success_timestamp_seconds{${processorLabels(series.processor)}} ${labelValue(this.processorLastSuccess.get(series.processor) ?? 0)}`,
      );
    }
    lines.push(
      '# HELP temporal_background_processor_success_age_seconds Seconds since the last successful processor run.',
      '# TYPE temporal_background_processor_success_age_seconds gauge',
    );
    for (const series of [...this.activeProcessors.values()].sort((left, right) =>
      compareStringsOrdinal(left.processor, right.processor))) {
      const lastSuccess = this.processorLastSuccess.get(series.processor) ?? this.startedAtSeconds;
      lines.push(
        `temporal_background_processor_success_age_seconds{${processorLabels(series.processor)}} ` +
        `${labelValue(Math.max(0, nowSeconds - lastSuccess))}`,
      );
    }

    lines.push(
      '# HELP temporal_background_processor_last_error_timestamp_seconds Unix timestamp of the last failed processor run.',
      '# TYPE temporal_background_processor_last_error_timestamp_seconds gauge',
    );
    for (const series of [...this.activeProcessors.values()].sort((left, right) =>
      compareStringsOrdinal(left.processor, right.processor))) {
      lines.push(
        `temporal_background_processor_last_error_timestamp_seconds{${processorLabels(series.processor)}} ${labelValue(this.processorLastError.get(series.processor) ?? 0)}`,
      );
    }

    lines.push(
      '# HELP temporal_background_queue_depth Ready items waiting in each background queue.',
      '# TYPE temporal_background_queue_depth gauge',
    );
    for (const [queue, depth] of [...this.backgroundQueueDepths.entries()].sort(([left], [right]) =>
      compareStringsOrdinal(left, right))) {
      lines.push(`temporal_background_queue_depth{queue="${escapeLabel(queue)}"} ${depth}`);
    }
    if (this.matchingBacklogAgeSeconds !== undefined) {
      lines.push(
        '# HELP temporal_matching_backlog_age_seconds Age since creation of the oldest ready Matching task.',
        '# TYPE temporal_matching_backlog_age_seconds gauge',
        `temporal_matching_backlog_age_seconds ${labelValue(this.matchingBacklogAgeSeconds)}`,
      );
    }
    lines.push(
      '# HELP temporal_background_queue_snapshot_timestamp_seconds Unix timestamp of the last successful background queue snapshot.',
      '# TYPE temporal_background_queue_snapshot_timestamp_seconds gauge',
      `temporal_background_queue_snapshot_timestamp_seconds ${labelValue(this.backgroundQueueSnapshotAtSeconds)}`,
      '# HELP temporal_background_queue_snapshot_failures_total Failed background queue snapshot refreshes.',
      '# TYPE temporal_background_queue_snapshot_failures_total counter',
      `temporal_background_queue_snapshot_failures_total ${this.backgroundQueueSnapshotFailures}`,
    );
    if (this.historyShardsOwned !== undefined) {
      lines.push(
        '# HELP temporal_history_shards_owned Number of History shard leases currently held by this process.',
        '# TYPE temporal_history_shards_owned gauge',
        `temporal_history_shards_owned ${this.historyShardsOwned}`,
      );
    }

    lines.push(
      '# HELP temporal_outbound_circuit_breaker_blocked_total Outbound tasks deferred while a destination circuit breaker is open.',
      '# TYPE temporal_outbound_circuit_breaker_blocked_total counter',
      `temporal_outbound_circuit_breaker_blocked_total ${this.outboundCircuitBreakerBlocked}`,
      '# HELP temporal_outbound_circuit_breaker_untracked_total Outbound requests allowed without circuit state because the tracked state limit was reached.',
      '# TYPE temporal_outbound_circuit_breaker_untracked_total counter',
      `temporal_outbound_circuit_breaker_untracked_total ${this.outboundCircuitBreakerUntracked}`,
    );

    const memory = process.memoryUsage();
    const processMetrics: Array<[string, string, number]> = [
      ['temporal_process_start_time_seconds', 'Process start time as a Unix timestamp.', this.startedAtSeconds],
      ['temporal_process_uptime_seconds', 'Process uptime in seconds.', process.uptime()],
      ['temporal_process_resident_memory_bytes', 'Process resident memory in bytes.', memory.rss],
      ['temporal_process_heap_used_bytes', 'Process heap used in bytes.', memory.heapUsed],
      ['temporal_process_heap_total_bytes', 'Process heap allocated in bytes.', memory.heapTotal],
    ];
    for (const [name, help, value] of processMetrics) {
      lines.push(`# HELP ${name} ${help}`, `# TYPE ${name} gauge`, `${name} ${labelValue(value)}`);
    }
    this.renderPersistenceOperations(lines);
    return `${lines.join('\n')}\n`;
  }
}

function compareRpcSeries(left: RpcIdentity, right: RpcIdentity): number {
  return compareStringsOrdinal(left.service, right.service) || compareStringsOrdinal(left.method, right.method);
}

export function prometheusServerInterceptor(metrics: PrometheusRpcMetrics): ServerInterceptor {
  return (methodDescriptor, call) => {
    const [, service = 'unknown', method = 'unknown'] = methodDescriptor.path.split('/');
    const finish = metrics.begin(service, method);
    const interceptedCall = new ServerInterceptingCall(call, new ResponderBuilder()
      .withSendStatus((responseStatus, next) => {
        try {
          next(responseStatus);
        } finally {
          finish(responseStatus.code);
        }
      })
      .build());
    const start = interceptedCall.start.bind(interceptedCall);
    // Delegate explicitly: an outer interceptor passes a class instance whose methods a spread would drop.
    interceptedCall.start = listener => start({
      onReceiveMetadata: metadata => listener.onReceiveMetadata(metadata),
      onReceiveMessage: (message: unknown) => listener.onReceiveMessage(message),
      onReceiveHalfClose: () => listener.onReceiveHalfClose(),
      onCancel: () => {
        try {
          listener.onCancel();
        } finally {
          finish(status.CANCELLED);
        }
      },
    });
    return interceptedCall;
  };
}

export interface PrometheusHttpConfig {
  enabled?: boolean;
  host: string;
  port: number;
  bearerToken: string | undefined;
}

export function prometheusHttpConfigFromEnvironment(environment: Readonly<Record<string, string | undefined>> = process.env): PrometheusHttpConfig {
  const enabled = envBoolean('TEMPORAL_METRICS_ENABLED', true, environment);
  const host = (environment.TEMPORAL_METRICS_HOST ?? '127.0.0.1').trim();
  const port = Number(environment.TEMPORAL_METRICS_PORT ?? 9090);
  const bearerToken = environment.TEMPORAL_METRICS_BEARER_TOKEN?.trim() || undefined;
  if (!host) throw new Error('TEMPORAL_METRICS_HOST must not be empty');
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) {
    throw new Error('TEMPORAL_METRICS_PORT must be an integer from 1 to 65535');
  }
  if (bearerToken && Buffer.byteLength(bearerToken, 'utf8') < 32) {
    throw new Error('TEMPORAL_METRICS_BEARER_TOKEN must contain at least 32 bytes');
  }
  if (!isLoopbackHost(host) && !bearerToken) {
    throw new Error('A non-loopback TEMPORAL_METRICS_HOST requires TEMPORAL_METRICS_BEARER_TOKEN');
  }
  return { enabled, host, port, bearerToken };
}

function hasValidBearerToken(request: IncomingMessage, token: string | undefined): boolean {
  if (!token) return true;
  const authorization = request.headers.authorization;
  if (typeof authorization !== 'string') return false;
  const match = /^Bearer\s+([^\s]+)$/i.exec(authorization);
  if (!match?.[1]) return false;
  const expected = Buffer.from(token, 'utf8');
  const provided = Buffer.from(match[1], 'utf8');
  return expected.length === provided.length && timingSafeEqual(expected, provided);
}

export function createPrometheusHttpServer(
  metrics: PrometheusRpcMetrics,
  config: PrometheusHttpConfig,
): HttpServer {
  return createServer((request, response) => {
    const path = request.url?.split('?')[0] ?? '/';
    if (path !== '/metrics') {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(request.method === 'GET' ? 404 : 405, { allow: 'GET' }).end();
      return;
    }
    if (request.method !== 'GET') {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(405, { allow: 'GET' }).end();
      return;
    }
    if (!hasValidBearerToken(request, config.bearerToken)) {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(401, {
        'cache-control': 'no-store',
        'www-authenticate': 'Bearer',
      }).end();
      return;
    }
    if (httpRequestHasBody(request)) {
      closeHttpRequestAfterResponse(request, response);
      response.writeHead(400, { 'cache-control': 'no-store' }).end();
      return;
    }
    response.writeHead(200, {
      'cache-control': 'no-store',
      'content-type': 'text/plain; version=0.0.4; charset=utf-8',
    }).end(metrics.render());
  });
}
