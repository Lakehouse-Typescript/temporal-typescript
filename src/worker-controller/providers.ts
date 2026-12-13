export type WorkerComputeConfig = Record<string, unknown>;

export interface WorkerControllerRequestContext {
  namespaceId: string;
  namespaceName: string;
  deploymentName: string;
  buildId: string;
  scalingGroup: string;
  /**
   * Stable for every retry of one reconcile decision (instance run, reconcile task, scaling group), so a
   * provider that supports request deduplication can make a retried launch a no-op.
   */
  idempotencyKey?: string;
}

export type WorkerComputeLaunchStrategy = 'invocation' | 'worker-set';
export type WorkerScalingStatus = Record<string, number>;

export interface WorkerComputeProvider {
  readonly type: string;
  readonly launchStrategy: WorkerComputeLaunchStrategy;
  validateConfig(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<void>;
  invokeWorker?(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<void>;
  getWorkerSetSize?(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<number>;
  updateWorkerSetSize?(config: WorkerComputeConfig, context: WorkerControllerRequestContext, size: number): Promise<void>;
  close?(): void | Promise<void>;
}

export interface WorkerComputeProviderModule {
  registerWorkerComputeProviders(registry: WorkerComputeProviderRegistry): void | Promise<void>;
}

export class WorkerComputeProviderRegistry {
  private readonly providers = new Map<string, WorkerComputeProvider>();

  register(provider: WorkerComputeProvider): void {
    const type = provider.type.trim();
    if (!type) throw new Error('Worker compute provider type must not be empty');
    if (this.providers.has(type)) throw new Error(`Worker compute provider ${type} is already registered`);
    this.providers.set(type, provider);
  }

  get(type: string): WorkerComputeProvider | undefined {
    return this.providers.get(type);
  }

  types(): string[] {
    return [...this.providers.keys()].sort();
  }

  values(): WorkerComputeProvider[] {
    return [...this.providers.values()];
  }
}

export interface WorkerScalingDecisionContext {
  backlogCount: number;
  backlogAgeMs: number;
  tasksAddRate: number;
  tasksDispatchRate: number;
  lastInvokedAt?: number;
  now: number;
}

export interface WorkerSetScalingDecisionContext extends WorkerScalingDecisionContext {
  currentWorkerCount: number;
  lastTaskArrivalAt?: number;
  lastTaskArrivalRevision?: number;
  hasMetrics: boolean;
  status: WorkerScalingStatus;
}

export interface WorkerSetScalingDecision {
  desiredWorkerCount: number;
  status: WorkerScalingStatus;
}

export interface WorkerScalingAlgorithm {
  readonly type: string;
  readonly launchStrategy: WorkerComputeLaunchStrategy;
  validateConfig(config: WorkerComputeConfig): void;
  shouldInvoke?(config: WorkerComputeConfig, context: WorkerScalingDecisionContext): boolean;
  reconcileWorkerSet?(
    config: WorkerComputeConfig,
    context: WorkerSetScalingDecisionContext,
  ): WorkerSetScalingDecision;
  pollIntervalMs(config: WorkerComputeConfig): number;
}

export interface WorkerScalingAlgorithmModule {
  registerWorkerScalingAlgorithms(registry: WorkerScalingAlgorithmRegistry): void | Promise<void>;
}

export class WorkerScalingAlgorithmRegistry {
  private readonly algorithms = new Map<string, WorkerScalingAlgorithm>();

  register(algorithm: WorkerScalingAlgorithm): void {
    const type = algorithm.type.trim();
    if (!type) throw new Error('Worker scaling algorithm type must not be empty');
    if (this.algorithms.has(type)) throw new Error(`Worker scaling algorithm ${type} is already registered`);
    this.algorithms.set(type, algorithm);
  }

  get(type: string): WorkerScalingAlgorithm | undefined {
    return this.algorithms.get(type);
  }

  types(): string[] {
    return [...this.algorithms.keys()].sort();
  }
}

export class NoSyncWorkerScalingAlgorithm implements WorkerScalingAlgorithm {
  readonly type = 'no-sync';
  readonly launchStrategy = 'invocation';

  validateConfig(config: WorkerComputeConfig): void {
    for (const key of [
      'scale_up_backlog_threshold',
      'scale_up_cooloff_ms',
      'max_worker_lifetime_ms',
      'metrics_poll_interval_ms',
    ]) {
      if (config[key] === undefined) continue;
      const value = Number(config[key]);
      if (!Number.isSafeInteger(value) || value < 0 || (key !== 'scale_up_backlog_threshold' && value < 1)) {
        throw new Error(`no-sync scaler ${key} must be a ${key === 'scale_up_backlog_threshold' ? 'non-negative' : 'positive'} integer`);
      }
    }
  }

  shouldInvoke(config: WorkerComputeConfig, context: WorkerScalingDecisionContext): boolean {
    const threshold = numericConfig(config, 'scale_up_backlog_threshold', 0);
    const cooloffMs = numericConfig(config, 'scale_up_cooloff_ms', 100);
    const maximumWorkerLifetimeMs = numericConfig(config, 'max_worker_lifetime_ms', 600_000);
    const elapsed = context.lastInvokedAt === undefined ? Number.POSITIVE_INFINITY : context.now - context.lastInvokedAt;
    if (context.backlogCount > threshold && elapsed >= cooloffMs) return true;
    return context.backlogCount > 0 && elapsed >= maximumWorkerLifetimeMs;
  }

  pollIntervalMs(config: WorkerComputeConfig): number {
    return numericConfig(config, 'metrics_poll_interval_ms', 60_000);
  }
}

const rateBasedDefaults = {
  min_count: 0,
  max_count: 30,
  initial_count: 0,
  metrics_poll_interval_ms: 60_000,
  ewma_alpha: 0.45,
  initial_per_consumer_capacity: 2,
  target_backlog_drain_rate: 2,
  material_backlog_threshold: 50,
  utilization_target: 0.8,
  halfin_whitt_beta: 0.5,
  max_scale_up_step: 4,
  scale_up_cooldown_ms: 2_000,
  scale_down_cooldown_ms: 60_000,
  no_sync_quiet_ms: 90_000,
} as const;

const rateBasedConfigKeys = new Set(Object.keys(rateBasedDefaults));
const rateBasedStateKeys = new Set([
  'worker_count',
  'pending_worker_count',
  'ewma_arrival_rate',
  'ewma_dispatch_rate',
  'ewma_per_consumer_capacity',
  'last_scale_up_time_ms',
  'last_scale_down_time_ms',
  'last_metrics_sample_time_ms',
  'last_task_arrival_time_ms',
  'last_task_arrival_revision',
]);

function rateBasedNumber(config: WorkerComputeConfig, key: keyof typeof rateBasedDefaults): number {
  const value = config[key];
  if (value === undefined) return rateBasedDefaults[key];
  if (typeof value !== 'number') throw new Error(`rate-based scaler ${key} must be a number`);
  return value;
}

function requireFiniteNumber(config: WorkerComputeConfig, key: keyof typeof rateBasedDefaults): number {
  const value = rateBasedNumber(config, key);
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new Error(`rate-based scaler ${key} must be a finite number`);
  }
  return value;
}

function requireInteger(config: WorkerComputeConfig, key: keyof typeof rateBasedDefaults, min: number): number {
  const value = requireFiniteNumber(config, key);
  if (!Number.isSafeInteger(value) || value < min || value > 2_147_483_647) {
    throw new Error(`rate-based scaler ${key} must be an integer between ${min} and 2147483647`);
  }
  return value;
}

function validRateBasedStatus(value: WorkerScalingStatus): WorkerScalingStatus {
  const status: WorkerScalingStatus = {};
  for (const [key, raw] of Object.entries(value)) {
    if (!rateBasedStateKeys.has(key) || !Number.isFinite(raw) || raw < 0) continue;
    if (key === 'worker_count' || key.endsWith('_time_ms') || key.endsWith('_revision')) {
      if (!Number.isSafeInteger(raw) || raw > 2_147_483_647 && key === 'worker_count') continue;
    }
    if (key === 'ewma_per_consumer_capacity' && raw <= 0) continue;
    status[key] = raw;
  }
  return status;
}

export class RateBasedWorkerScalingAlgorithm implements WorkerScalingAlgorithm {
  readonly type = 'rate-based';
  readonly launchStrategy = 'worker-set';

  validateConfig(config: WorkerComputeConfig): void {
    for (const key of Object.keys(config)) {
      if (!rateBasedConfigKeys.has(key)) throw new Error(`Unknown config key "${key}" for rate-based scaling algorithm`);
    }

    for (const key of ['min_count', 'initial_count', 'material_backlog_threshold', 'scale_up_cooldown_ms',
      'scale_down_cooldown_ms', 'no_sync_quiet_ms'] as const) requireInteger(config, key, 0);
    for (const key of ['max_count', 'metrics_poll_interval_ms', 'max_scale_up_step'] as const) {
      requireInteger(config, key, key === 'metrics_poll_interval_ms' ? 30_000 : 1);
    }
    for (const key of ['ewma_alpha', 'initial_per_consumer_capacity', 'target_backlog_drain_rate',
      'utilization_target', 'halfin_whitt_beta'] as const) requireFiniteNumber(config, key);

    const minCount = rateBasedNumber(config, 'min_count');
    const maxCount = rateBasedNumber(config, 'max_count');
    const initialCount = rateBasedNumber(config, 'initial_count');
    const alpha = rateBasedNumber(config, 'ewma_alpha');
    const capacity = rateBasedNumber(config, 'initial_per_consumer_capacity');
    const utilization = rateBasedNumber(config, 'utilization_target');
    const pollMs = rateBasedNumber(config, 'metrics_poll_interval_ms');
    if (minCount > maxCount) throw new Error('rate-based scaler min_count must not exceed max_count');
    if (initialCount < minCount || initialCount > maxCount) {
      throw new Error('rate-based scaler initial_count must be between min_count and max_count');
    }
    if (alpha <= 0 || alpha > 1) throw new Error('rate-based scaler ewma_alpha must be in (0, 1]');
    if (capacity <= 0) throw new Error('rate-based scaler initial_per_consumer_capacity must be positive');
    if (rateBasedNumber(config, 'target_backlog_drain_rate') < 0) {
      throw new Error('rate-based scaler target_backlog_drain_rate must be non-negative');
    }
    if (rateBasedNumber(config, 'halfin_whitt_beta') < 0) {
      throw new Error('rate-based scaler halfin_whitt_beta must be non-negative');
    }
    if (utilization <= 0 || utilization > 1) throw new Error('rate-based scaler utilization_target must be in (0, 1]');
    for (const key of ['scale_up_cooldown_ms', 'scale_down_cooldown_ms'] as const) {
      const cooldown = rateBasedNumber(config, key);
      if (cooldown > 0 && cooldown > pollMs) {
        throw new Error(`rate-based scaler metrics_poll_interval_ms must be at least ${key}`);
      }
    }
  }

  reconcileWorkerSet(config: WorkerComputeConfig, context: WorkerSetScalingDecisionContext): WorkerSetScalingDecision {
    const status = validRateBasedStatus(context.status);
    if (!Number.isSafeInteger(context.currentWorkerCount) || context.currentWorkerCount < 0) {
      throw new Error('rate-based scaler current worker count must be a non-negative integer');
    }
    const observedCount = context.currentWorkerCount;
    const minCount = rateBasedNumber(config, 'min_count');
    const maxCount = rateBasedNumber(config, 'max_count');
    const alpha = rateBasedNumber(config, 'ewma_alpha');
    const priorWorkerCount = status.worker_count;
    const currentCount = observedCount;
    const priorTaskArrivalRevision = status.last_task_arrival_revision ?? 0;
    const hasNewTaskArrival = (context.lastTaskArrivalRevision ?? 0) > priorTaskArrivalRevision;
    status.worker_count = currentCount;
    if (context.lastTaskArrivalAt !== undefined) {
      status.last_task_arrival_time_ms = Math.max(status.last_task_arrival_time_ms ?? 0, context.lastTaskArrivalAt);
    }
    if (context.lastTaskArrivalRevision !== undefined) {
      status.last_task_arrival_revision = Math.max(priorTaskArrivalRevision, context.lastTaskArrivalRevision);
    }

    if (currentCount === 0 && (priorWorkerCount === undefined ||
      (priorWorkerCount === 0 && status.last_metrics_sample_time_ms === undefined)) &&
      rateBasedNumber(config, 'initial_count') > 0) {
      const initialCount = Math.max(minCount, Math.min(maxCount, rateBasedNumber(config, 'initial_count')));
      status.worker_count = initialCount;
      status.last_scale_up_time_ms = context.now;
      return { desiredWorkerCount: initialCount, status };
    }

    const metricsPollIntervalMs = rateBasedNumber(config, 'metrics_poll_interval_ms');
    const metricsPollDue = context.hasMetrics && (status.last_metrics_sample_time_ms === undefined ||
      context.now - status.last_metrics_sample_time_ms >= metricsPollIntervalMs);
    if (metricsPollDue) {
      status.ewma_arrival_rate = updateRateBasedEwma(status.ewma_arrival_rate, alpha, context.tasksAddRate);
      status.ewma_dispatch_rate = updateRateBasedEwma(status.ewma_dispatch_rate, alpha, context.tasksDispatchRate);
      status.last_metrics_sample_time_ms = context.now;
      if (context.backlogCount === 0 && context.tasksAddRate === 0 && context.tasksDispatchRate === 0) {
        status.ewma_arrival_rate = 0;
        status.ewma_dispatch_rate = 0;
      }
      if (context.backlogCount >= rateBasedNumber(config, 'material_backlog_threshold') && currentCount > 0 &&
        context.tasksDispatchRate > 0) {
        const observedCapacity = context.tasksDispatchRate / currentCount;
        if (Number.isFinite(observedCapacity) && observedCapacity > 0) {
          const previousCapacity = status.ewma_per_consumer_capacity ??
            rateBasedNumber(config, 'initial_per_consumer_capacity');
          status.ewma_per_consumer_capacity = alpha * observedCapacity + (1 - alpha) * previousCapacity;
        }
      }
    }

    const scaleUpCooldown = rateBasedNumber(config, 'scale_up_cooldown_ms');
    const step = rateBasedNumber(config, 'max_scale_up_step');
    const materialBacklog = rateBasedNumber(config, 'material_backlog_threshold');
    const utilizationTarget = rateBasedNumber(config, 'utilization_target');
    const capacity = status.ewma_per_consumer_capacity ?? rateBasedNumber(config, 'initial_per_consumer_capacity');
    const elapsedSinceScaleUp = context.now - (status.last_scale_up_time_ms ?? 0);
    const desiredForLoad = (arrivalRate: number, backlogCount: number): number => {
      const catchUpRate = backlogCount > 0 ? rateBasedNumber(config, 'target_backlog_drain_rate') : 0;
      const offeredLoad = Math.max(0, arrivalRate + catchUpRate) / capacity;
      const utilizationDesired = offeredLoad > 0 ? Math.ceil(offeredLoad / utilizationTarget) : 0;
      const halfinWhittDesired = offeredLoad > 0
        ? Math.ceil(offeredLoad + rateBasedNumber(config, 'halfin_whitt_beta') * Math.sqrt(offeredLoad)) : 0;
      return Math.max(minCount, Math.min(maxCount, Math.max(utilizationDesired, halfinWhittDesired)));
    };

    if (hasNewTaskArrival) {
      // A task arrival alone is not evidence that more workers are needed: idle workers absorb a steady
      // trickle. Scale up on arrival only to leave zero, or when the backlog shows current workers are
      // falling behind (a material backlog, or arrivals exceeding the estimated capacity).
      let arrivalTarget = currentCount;
      if (currentCount === 0) {
        arrivalTarget = Math.min(maxCount, Math.max(1, minCount));
      } else if (context.hasMetrics && context.backlogCount > 0 &&
        (context.backlogCount >= materialBacklog ||
          context.tasksAddRate > currentCount * capacity * utilizationTarget)) {
        arrivalTarget = Math.min(currentCount + step,
          Math.max(currentCount + 1, desiredForLoad(context.tasksAddRate, context.backlogCount)), maxCount);
      }
      if (arrivalTarget > currentCount && elapsedSinceScaleUp >= scaleUpCooldown) {
        status.worker_count = arrivalTarget;
        status.last_scale_up_time_ms = context.now;
        return { desiredWorkerCount: arrivalTarget, status };
      }
    }
    if (!metricsPollDue) return { desiredWorkerCount: currentCount, status };

    const desiredCount = desiredForLoad(status.ewma_arrival_rate ?? 0, context.backlogCount);
    const scaleDownCooldown = rateBasedNumber(config, 'scale_down_cooldown_ms');
    const quietPeriod = rateBasedNumber(config, 'no_sync_quiet_ms');
    const elapsedSinceScaleDown = context.now - (status.last_scale_down_time_ms ?? 0);
    const elapsedSinceArrival = context.now - (status.last_task_arrival_time_ms ?? 0);
    let nextCount = currentCount;

    if (desiredCount > currentCount && elapsedSinceScaleUp >= scaleUpCooldown) {
      nextCount = Math.min(desiredCount, currentCount + step);
      status.last_scale_up_time_ms = context.now;
    } else if (desiredCount < currentCount && elapsedSinceScaleDown >= scaleDownCooldown &&
      elapsedSinceScaleUp >= scaleDownCooldown) {
      // Under light steady load the backlog stays below the material threshold, so surplus workers are
      // released even though tasks keep arriving. Only the last worker waits for the quiet period, so a
      // trickle never pays a cold start for every task.
      const quiet = elapsedSinceArrival >= quietPeriod;
      const floor = quiet ? desiredCount : Math.max(desiredCount, 1);
      if (floor < currentCount && (quiet || context.backlogCount < materialBacklog)) {
        nextCount = Math.max(minCount, floor, currentCount - 1);
        status.last_scale_down_time_ms = context.now;
      }
    }

    status.worker_count = nextCount;
    return { desiredWorkerCount: nextCount, status };
  }

  pollIntervalMs(config: WorkerComputeConfig): number {
    return rateBasedNumber(config, 'metrics_poll_interval_ms');
  }
}

function updateRateBasedEwma(previous: number | undefined, alpha: number, sample: number): number {
  if (!Number.isFinite(sample) || sample < 0) return previous ?? 0;
  return previous === undefined ? sample : alpha * sample + (1 - alpha) * previous;
}

function numericConfig(config: WorkerComputeConfig, key: string, fallback: number): number {
  const value = config[key];
  return value === undefined ? fallback : Number(value);
}

