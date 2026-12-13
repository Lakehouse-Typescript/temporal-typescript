import { pollerScalingFairnessBand } from '../config/runtime-settings.js';

export interface PollerScalingDecision {
  pollRequestDeltaSuggestion: number;
}

export type PollerScalingTaskType = 'workflow' | 'activity' | 'nexus';
export type PollerScalingDecisionDirection = 'scale_up' | 'scale_down' | 'hold';
export type PollerScalingDecisionReason = 'idle' | 'backlog' | 'task_rate' | 'rate_limited' | 'task_queue_rate_limited';

export interface PollerScalingDecisionMetric {
  namespace: string;
  taskqueue: string;
  task_type: PollerScalingTaskType;
  partition: string;
  decision: PollerScalingDecisionDirection;
  reason: PollerScalingDecisionReason;
}

export interface PollerScalingObservation {
  namespaceId: string;
  taskQueue: string;
  taskQueueType: number;
  workerInstanceKey: string;
  targetPollers: number;
  queueTargetPollerTotal?: number;
  queuePollerCount?: number;
  pollWaitMs: number;
  taskDeliveredFromBacklog?: boolean;
  backlogCount: number;
  backlogAgeMs: number;
  tasksAddRate?: number;
  tasksDispatchRate?: number;
  taskAddToDispatchRatio?: number;
  enablePollerScalingDecisionMetrics?: boolean;
  namespaceName?: string;
  taskType?: PollerScalingTaskType;
  partition?: string;
}

interface PollerTargetReport {
  namespaceId: string;
  workerInstanceKey: string;
  targetPollers: number;
  lastReportedAt: number;
}

const reportTtlMs = 5 * 60_000;
const taskQueueRateLimitWindowMs = 30_000;
const reportLimit = 100_000;
const queueControlStateLimit = 100_000;
const perQueueReportLimit = 1_000;
const scaleUpBacklogAgeMs = 200;
const scaleDownIdleMs = 1_000;

export class PollerScalingController {
  private readonly reports = new Map<string, Map<string, PollerTargetReport>>();
  private readonly lastDecisionAt = new Map<string, number>();
  private readonly lastTaskQueueRateLimitAt = new Map<string, number>();
  private readonly fairnessBand: number;
  private readonly recordDecisionMetric: ((metric: PollerScalingDecisionMetric) => void) | undefined;
  private lastCleanupAt = 0;
  private reportCount = 0;

  constructor(
    fairnessBand = pollerScalingFairnessBand(),
    recordDecisionMetric?: (metric: PollerScalingDecisionMetric) => void,
  ) {
    this.fairnessBand = Number.isFinite(fairnessBand) ? fairnessBand : 0;
    this.recordDecisionMetric = recordDecisionMetric;
  }

  record(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
    targetPollers: number,
    now = Date.now(),
  ): void {
    if (!workerInstanceKey || !Number.isSafeInteger(targetPollers) || targetPollers <= 0) return;
    this.cleanup(now);

    const queueKey = this.queueKey(namespaceId, taskQueue, taskQueueType);
    const queueReports = this.reports.get(queueKey) ?? new Map<string, PollerTargetReport>();
    if (!queueReports.has(workerInstanceKey)) {
      if (queueReports.size >= perQueueReportLimit) {
        const oldestWorkerKey = queueReports.keys().next().value as string | undefined;
        if (oldestWorkerKey) {
          queueReports.delete(oldestWorkerKey);
          this.reportCount--;
        }
      }
      if (this.reportCount >= reportLimit) this.evictOldestReport();
      this.reportCount++;
    }
    queueReports.delete(workerInstanceKey);
    queueReports.set(workerInstanceKey, { namespaceId, workerInstanceKey, targetPollers, lastReportedAt: now });
    this.reports.delete(queueKey);
    this.reports.set(queueKey, queueReports);
  }

  recordTaskQueueRateLimit(namespaceId: string, taskQueue: string, taskQueueType: number, now = Date.now()): void {
    this.cleanup(now);
    this.rememberQueueTimestamp(
      this.lastTaskQueueRateLimitAt,
      this.queueKey(namespaceId, taskQueue, taskQueueType),
      now,
    );
  }

  decide(observation: PollerScalingObservation, now = Date.now()): PollerScalingDecision | undefined {
    if (!Number.isSafeInteger(observation.targetPollers) || observation.targetPollers <= 0) return undefined;

    const queueKey = this.queueKey(observation.namespaceId, observation.taskQueue, observation.taskQueueType);
    const taskAddToDispatchRatio = Number.isFinite(observation.taskAddToDispatchRatio)
      ? Math.max(0, observation.taskAddToDispatchRatio!)
      : 1.2;
    const scaleUpByRates = Number.isFinite(observation.tasksAddRate) &&
      Number.isFinite(observation.tasksDispatchRate) &&
      observation.tasksAddRate! > observation.tasksDispatchRate! * taskAddToDispatchRatio;
    const scaleUpByBacklog = observation.backlogCount > 0 && observation.backlogAgeMs >= scaleUpBacklogAgeMs;
    const scaleDownByIdle = !observation.taskDeliveredFromBacklog &&
      observation.backlogCount === 0 && observation.pollWaitMs >= scaleDownIdleMs;
    const delta = scaleUpByBacklog || scaleUpByRates ? 1 : scaleDownByIdle ? -1 : 0;
    if (delta === 0) return undefined;
    const reason: PollerScalingDecisionReason = scaleUpByBacklog
      ? 'backlog'
      : scaleUpByRates
        ? 'task_rate'
        : 'idle';

    this.cleanup(now);
    const reports = this.reportsForQueue(queueKey);
    const reportedTotal = observation.queueTargetPollerTotal;
    const reportedCount = observation.queuePollerCount;
    const totalTargetPollers = Number.isSafeInteger(reportedTotal) && reportedTotal! >= 0
      ? reportedTotal! : reports.reduce((total, report) => total + report.targetPollers, 0);
    const pollerCount = Number.isSafeInteger(reportedCount) && reportedCount! >= 0
      ? reportedCount! : reports.length;
    const totalPollerTarget = Math.max(1, totalTargetPollers);
    const minDecisionIntervalMs = 1_000 / totalPollerTarget;
    const lastDecision = this.lastDecisionAt.get(queueKey) ?? 0;
    if (now - lastDecision < minDecisionIntervalMs) {
      this.emitDecisionMetric(observation, 'hold', 'rate_limited');
      return undefined;
    }
    this.rememberQueueTimestamp(this.lastDecisionAt, queueKey, now);

    if (this.fairnessBand > 1 && observation.workerInstanceKey && pollerCount > 1) {
      const own = reports.find(report => report.workerInstanceKey === observation.workerInstanceKey);
      const ownTargetPollers = own?.targetPollers ?? observation.targetPollers;
      const fleetMean = totalTargetPollers / pollerCount;
      const overShare = ownTargetPollers > fleetMean * this.fairnessBand;
      const underShare = ownTargetPollers * this.fairnessBand < fleetMean;
      if ((overShare && delta > 0) || (underShare && delta < 0)) return undefined;
    }

    if (delta > 0 && this.taskQueueRateLimitIsActive(queueKey, now)) {
      this.emitDecisionMetric(observation, 'hold', 'task_queue_rate_limited');
      return undefined;
    }

    this.emitDecisionMetric(observation, delta > 0 ? 'scale_up' : 'scale_down', reason);
    return { pollRequestDeltaSuggestion: delta };
  }

  private emitDecisionMetric(
    observation: PollerScalingObservation,
    decision: PollerScalingDecisionDirection,
    reason: PollerScalingDecisionReason,
  ): void {
    if (observation.enablePollerScalingDecisionMetrics !== true || !observation.namespaceName ||
      !observation.taskType || !observation.partition) return;
    this.recordDecisionMetric?.({
      namespace: observation.namespaceName,
      taskqueue: observation.taskQueue,
      task_type: observation.taskType,
      partition: observation.partition,
      decision,
      reason,
    });
  }

  forgetWorker(namespaceId: string, workerInstanceKey: string): void {
    if (!workerInstanceKey) return;
    for (const [queueKey, queueReports] of this.reports) {
      const report = queueReports.get(workerInstanceKey);
      if (report?.namespaceId === namespaceId) {
        queueReports.delete(workerInstanceKey);
        this.reportCount--;
        if (queueReports.size === 0) this.reports.delete(queueKey);
      }
    }
  }

  private reportsForQueue(queueKey: string): PollerTargetReport[] {
    return [...(this.reports.get(queueKey)?.values() ?? [])];
  }

  private cleanup(now: number): void {
    if (now - this.lastCleanupAt < 60_000) return;
    this.lastCleanupAt = now;
    for (const [queueKey, queueReports] of this.reports) {
      for (const [workerInstanceKey, report] of queueReports) {
        if (now - report.lastReportedAt >= reportTtlMs) {
          queueReports.delete(workerInstanceKey);
          this.reportCount--;
        }
      }
      if (queueReports.size === 0) this.reports.delete(queueKey);
    }
    for (const [key, decisionAt] of this.lastDecisionAt) {
      if (now - decisionAt >= reportTtlMs) this.lastDecisionAt.delete(key);
    }
    for (const [key, rateLimitedAt] of this.lastTaskQueueRateLimitAt) {
      if (now - rateLimitedAt >= taskQueueRateLimitWindowMs) this.lastTaskQueueRateLimitAt.delete(key);
    }
  }

  private taskQueueRateLimitIsActive(queueKey: string, now: number): boolean {
    const lastRateLimitedAt = this.lastTaskQueueRateLimitAt.get(queueKey);
    return lastRateLimitedAt !== undefined && now - lastRateLimitedAt < taskQueueRateLimitWindowMs;
  }

  private rememberQueueTimestamp(target: Map<string, number>, queueKey: string, timestamp: number): void {
    target.delete(queueKey);
    target.set(queueKey, timestamp);
    while (target.size > queueControlStateLimit) {
      const oldestQueueKey = target.keys().next().value as string | undefined;
      if (oldestQueueKey === undefined) return;
      target.delete(oldestQueueKey);
    }
  }

  private queueKey(namespaceId: string, taskQueue: string, taskQueueType: number): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType]);
  }

  private evictOldestReport(): void {
    for (const [queueKey, queueReports] of this.reports) {
      const oldestWorkerKey = queueReports.keys().next().value as string | undefined;
      if (!oldestWorkerKey) continue;
      queueReports.delete(oldestWorkerKey);
      this.reportCount--;
      if (queueReports.size === 0) this.reports.delete(queueKey);
      return;
    }
  }
}
