/**
 * Settings that can change while the server runs: the dynamic config file and the Nexus retry policy and
 * circuit breaker files, plus the limiters built on them.
 */
import { BusinessIdReuseLimiter } from '../history/business-id-reuse-limiter.js';
import {
  NexusCircuitBreakerSettingsProvider,
  NexusDestinationCircuitBreaker,
  nexusCircuitBreakerSettingsFromEnvironment,
} from '../history/nexus-circuit-breaker.js';
import { NexusRetryPolicyProvider, nexusRetryPolicyFromEnvironment } from '../history/nexus-retry-policy.js';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../history/workflow-task-completion-pagination.js';
import { EnvironmentConfigError } from '../config/env.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { FrontendRateLimiter } from '../transport/frontend-rate-limiter.js';
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import type { ServerConfig } from './config.js';
import type { RegisterStartupCleanup } from './startup-resources.js';

export interface DynamicConfig {
  /** Per-namespace dynamic config (TEMPORAL_DYNAMIC_CONFIG_FILE_PATH); not watched until startDynamicSettings. */
  provider: WorkflowTaskCompletionPaginationConfigProvider;
  businessIdReuseLimiter: BusinessIdReuseLimiter;
  frontendRateLimiter: FrontendRateLimiter;
}

/**
 * Builds the dynamic config provider and the limiters that read it. The frontend rate limiter divides its global
 * limits by the live frontend host count, which is only known once frontend membership starts.
 */
export function createDynamicConfig(frontendHostCount: () => number): DynamicConfig {
  const provider = new WorkflowTaskCompletionPaginationConfigProvider();
  const businessIdReuseLimiter = new BusinessIdReuseLimiter(provider);
  const frontendRateLimiter = new FrontendRateLimiter(provider, frontendHostCount);
  return { provider, businessIdReuseLimiter, frontendRateLimiter };
}

export interface NexusSettings {
  nexusRetryPolicyProvider: NexusRetryPolicyProvider | undefined;
  nexusCircuitBreakerSettingsProvider: NexusCircuitBreakerSettingsProvider | undefined;
  nexusCircuitBreaker: NexusDestinationCircuitBreaker | undefined;
}

/** Loads a settings file and watches it for changes. A file that cannot be loaded at startup is a configuration error. */
function watchSettingsFile(provider: { watch(filePath: string): void }, setting: string, filePath: string): void {
  try {
    provider.watch(filePath);
  } catch (error) {
    if (!(error instanceof Error)) throw error;
    // The YAML parser follows its first line with an excerpt of the file.
    const cause = error.cause instanceof Error ? `: ${error.cause.message.split('\n', 1)[0]}` : '';
    throw new EnvironmentConfigError(setting, `${setting} cannot be loaded from ${filePath}: ${error.message}${cause}`);
  }
}

/**
 * Starts the settings file watchers. The Nexus providers exist only on roles with a History store; the dynamic
 * config file is watched on every role.
 */
export function startDynamicSettings(
  config: ServerConfig,
  dynamicConfig: DynamicConfig,
  asyncStore: NativeAsyncEventStore | undefined,
  prometheusMetrics: PrometheusRpcMetrics,
  registerCleanup?: RegisterStartupCleanup,
): NexusSettings {
  const nexusRetryPolicyProvider = asyncStore
    ? new NexusRetryPolicyProvider(nexusRetryPolicyFromEnvironment())
    : undefined;
  if (nexusRetryPolicyProvider) registerCleanup?.(() => nexusRetryPolicyProvider.close());
  const nexusRetryPolicyFile = config.nexus.retryPolicyFile;
  if (nexusRetryPolicyProvider && nexusRetryPolicyFile) {
    watchSettingsFile(nexusRetryPolicyProvider, 'TEMPORAL_NEXUS_RETRY_POLICY_FILE', nexusRetryPolicyFile);
  }
  const nexusCircuitBreakerSettingsProvider = asyncStore
    ? new NexusCircuitBreakerSettingsProvider(nexusCircuitBreakerSettingsFromEnvironment())
    : undefined;
  if (nexusCircuitBreakerSettingsProvider) registerCleanup?.(() => nexusCircuitBreakerSettingsProvider.close());
  const dynamicConfigFilePath = config.dynamicConfigFilePath;
  if (dynamicConfigFilePath) {
    watchSettingsFile(dynamicConfig.provider, 'TEMPORAL_DYNAMIC_CONFIG_FILE_PATH', dynamicConfigFilePath);
  }
  dynamicConfig.businessIdReuseLimiter.initializeCacheSettings();
  const nexusCircuitBreakerSettingsFile = config.nexus.circuitBreakerSettingsFile;
  if (nexusCircuitBreakerSettingsProvider && nexusCircuitBreakerSettingsFile) {
    watchSettingsFile(nexusCircuitBreakerSettingsProvider, 'TEMPORAL_NEXUS_CIRCUIT_BREAKER_SETTINGS_FILE',
      nexusCircuitBreakerSettingsFile);
  }
  const nexusCircuitBreaker = nexusCircuitBreakerSettingsProvider
    ? new NexusDestinationCircuitBreaker(
      nexusCircuitBreakerSettingsProvider,
      () => prometheusMetrics.recordOutboundCircuitBreakerBlocked(),
      () => prometheusMetrics.recordOutboundCircuitBreakerUntracked(),
    )
    : undefined;
  return { nexusRetryPolicyProvider, nexusCircuitBreakerSettingsProvider, nexusCircuitBreaker };
}
