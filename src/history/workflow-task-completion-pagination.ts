import { readFileSync, unwatchFile, watchFile, type Stats } from 'node:fs';
import { callbackRequestTimeoutMs } from '../config/runtime-settings.js';
import { resolve } from 'node:path';
import type { temporal as Temporal } from '@temporalio/proto';
import type { LeasedTask } from '../domain.js';
import { temporal } from '../temporal-proto.js';
import { maxWorkerBuildIdLengthBytes } from '../transport/identifier-limits.js';
import type { ApiRequest } from '../transport/grpc.js';
import { parse as parseYaml } from 'yaml';
import {
  defaultWorkflowHistoryLimits,
  type WorkflowHistoryLimitOverrides,
  type WorkflowHistoryLimits,
} from './workflow-history-limits.js';
import {
  defaultWorkflowTaskRetryMaxIntervalMs,
  maximumWorkflowTaskRetryIntervalMs,
} from './workflow-task-retry-timeout.js';
import {
  defaultScheduleSpecMaxIterations,
  maximumScheduleSpecMaxIterations,
} from './schedule-engine.js';

const maximumWorkflowTaskCompletionPages = 1_024;
const paginationBufferSweepIntervalMs = 30_000;
const maximumFileWatchIntervalMs = 0xffff_ffff;

export interface WorkflowTaskCompletionPaginationSettings {
  enabled: boolean;
  workflowSizeLimitBytes: number;
  totalSizeLimitBytes: number;
  namespaceRatio: number;
  newPaginationRatio: number;
  workflowTaskHeartbeatTimeoutMs: number;
}

export interface SearchAttributeValidationLimits {
  numberOfKeys: number;
  valueSizeBytes: number;
  totalSizeBytes: number;
}

export interface WorkflowExecutionLimits {
  maximumSignalsPerExecution: number;
  blobSizeLimitWarnBytes: number;
  blobSizeLimitErrorBytes: number;
  memoSizeLimitWarnBytes: number;
  memoSizeLimitErrorBytes: number;
}

export type CompletionCallbackKind = 'nexus' | 'nexusHandler';

export interface CallbackAllowedAddressRule {
  pattern: string;
  allowInsecure: boolean;
}

type Command = Temporal.api.command.v1.ICommand;

/** The pagination fields of a RespondWorkflowTaskCompleted request. */
export type WorkflowTaskCompletionPageRequest = Pick<
  ApiRequest<Temporal.api.workflowservice.v1.IRespondWorkflowTaskCompletedRequest>,
  'pageNumber' | 'intermediatePage' | 'commands'
>;

interface BufferedTaskCompletion {
  taskToken: string;
  namespaceId: string;
  workflowId: string;
  runId: string;
  scheduledEventId: number;
  attempt: number;
  expiresAt: number;
  pages: Map<number, Command[]>;
  totalSizeBytes: number;
  state: 'buffered' | 'detached';
}

export class WorkflowTaskCompletionBufferLostError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'WorkflowTaskCompletionBufferLostError';
  }
}

export class WorkflowTaskCompletionBufferSizeExceededError extends Error {
  constructor() {
    super('workflow task completion buffer size exceeds the per-workflow limit');
    this.name = 'WorkflowTaskCompletionBufferSizeExceededError';
  }
}

export class WorkflowTaskCompletionInvalidPageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'WorkflowTaskCompletionInvalidPageError';
  }
}

export interface MergedWorkflowTaskCompletionPages {
  commands: Command[];
  release(): void;
}

export type WorkflowTaskCompletionPaginationSettingsProvider =
  (namespaceName: string) => WorkflowTaskCompletionPaginationSettings;

type WorkflowTaskCompletionPaginationNamespaceOverrides =
  Partial<Pick<WorkflowTaskCompletionPaginationSettings,
    'enabled' | 'workflowSizeLimitBytes' | 'namespaceRatio' | 'workflowTaskHeartbeatTimeoutMs'>>;

type WorkflowTaskCompletionDynamicOverrides =
  Partial<Pick<WorkflowTaskCompletionPaginationSettings,
    'enabled' | 'workflowSizeLimitBytes' | 'totalSizeLimitBytes' | 'namespaceRatio' | 'newPaginationRatio' |
    'workflowTaskHeartbeatTimeoutMs'>> &
  WorkflowHistoryLimitOverrides & {
    workflowHeartbeatNotificationRolloutPercent?: number;
    workflowHeartbeatNotificationDispatchTimeoutMs?: number;
    workflowTaskRetryMaxIntervalMs?: number;
    frontendRps?: number;
    frontendGlobalRps?: number;
    operatorRpsRatio?: number;
    crossNamespaceCommandsEnabled?: boolean;
    pollWaitForNamespaceRateLimitToken?: boolean;
    frontendNamespaceRps?: number;
    frontendGlobalNamespaceRps?: number;
    frontendNamespaceBurstRatio?: number;
    frontendNamespaceVisibilityRps?: number;
    frontendGlobalNamespaceVisibilityRps?: number;
    frontendNamespaceVisibilityBurstRatio?: number;
    frontendNamespaceReplicationInducingApisRps?: number;
    frontendGlobalNamespaceReplicationInducingApisRps?: number;
    frontendNamespaceReplicationInducingApisBurstRatio?: number;
    frontendNamespaceReplicationInducingApisHostRps?: number;
    frontendGlobalNamespaceWorkerDeploymentReadRps?: number;
    frontendGlobalNamespaceWorkerDeploymentReadBurstRatio?: number;
    frontendNamespaceCount?: number;
    frontendGlobalNamespaceCount?: number;
    frontendInternalPerNSNamespaceCount?: number;
    frontendGlobalInternalPerNSNamespaceCount?: number;
    frontendMaxBadBinaries?: number;
    numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute?: number;
    batcherRPS?: number;
    batcherConcurrency?: number;
    maxConcurrentBatchOperation?: number;
    maxConcurrentAdminBatchOperation?: number;
    maxExecutionCountBatchOperation?: number;
    standaloneActivitiesEnabled?: boolean;
    standaloneActivityStartDelayEnabled?: boolean;
    standaloneActivityOperatorCommandsEnabled?: boolean;
    batchOperationsForStandaloneActivitiesEnabled?: boolean;
    standaloneActivityCallbacksEnabled?: boolean;
    standaloneActivityEnabledCallbackKinds?: CompletionCallbackKind[];
    historyChasmEnabled?: boolean;
    standaloneNexusOperationsEnabled?: boolean;
    standaloneNexusOperationEnabledCallbackKinds?: CompletionCallbackKind[];
    batchOperationsForStandaloneNexusOperationsEnabled?: boolean;
    workflowEnabledCallbackKinds?: CompletionCallbackKind[];
    workflowRulesApisEnabled?: boolean;
    maxWorkflowRulesPerNamespace?: number;
    workflowPauseEnabled?: boolean;
    workerVersioningWorkflowApisEnabled?: boolean;
    workerVersioningDataApisEnabled?: boolean;
    workerVersioningRuleApisEnabled?: boolean;
    workerBuildIdSizeLimit?: number;
    versionCompatibleSetLimitPerQueue?: number;
    versionBuildIdLimitPerQueue?: number;
    taskQueuesPerBuildIdLimit?: number;
    assignmentRuleLimitPerQueue?: number;
    redirectRuleLimitPerQueue?: number;
    redirectRuleMaxUpstreamBuildIdsPerQueue?: number;
    reachabilityQueryBuildIdLimit?: number;
    reachabilityTaskQueueScanLimit?: number;
    activityEagerExecutionEnabled?: boolean;
    cancelActivityWorkerCommandEnabled?: boolean;
    eagerWorkflowStartEnabled?: boolean;
    workerControllerEnabled?: boolean;
    workerControllerMaxInstances?: number;
    workerControllerEnabledComputeProviders?: string[];
    workerControllerEnabledScalingAlgorithms?: string[];
    workerControllerAwsRequireRoleAndExternalId?: boolean;
    callbackMaxPerExecution?: number;
    callbackNexusHandlerSourceContextMaxSize?: number;
    frontendCallbackURLMaxLength?: number;
    frontendCallbackHeaderMaxSize?: number;
    frontendLinkMaxSize?: number;
    frontendMaxLinksPerRequest?: number;
    nexusOperationMaxServiceNameLength?: number;
    nexusOperationMaxOperationNameLength?: number;
    workflowTimeSkippingEnabled?: boolean;
    workflowTimeSkippingMaxSessionSkipCount?: number;
    chasmSchedulerTimeSkippingEnabled?: boolean;
    pollerAutoscalingAutoEnroll?: boolean;
    maxFairnessWeightOverrideConfigLimit?: number;
    searchAttributesNumberOfKeysLimit?: number;
    searchAttributesSizeOfValueLimit?: number;
    searchAttributesTotalSizeLimit?: number;
    visibilityAllowList?: boolean;
    historyMaxAutoResetPoints?: number;
    versionReactivationSignalsEnabled?: boolean;
    versionDrainageVisibilityGracePeriodMs?: number;
    versionDrainageRefreshIntervalMs?: number;
    routingInfoCacheTTL?: number;
    routingInfoCacheMaxSize?: number;
    workflowIdReuseMinimalIntervalMs?: number;
    workflowIdReuseStartTimeValidationEnabled?: boolean;
    businessIdReuseRate?: number;
    businessIdReuseBurstRatio?: number;
    businessIdReuseLimiterCacheSize?: number;
    businessIdReuseLimiterCacheTTL?: number;
    scheduleSpecMaxIterations?: number;
    callbackAllowedAddresses?: CallbackAllowedAddressRule[];
    callbackRequestTimeoutMs?: number;
    callbackRetryPolicyInitialIntervalMs?: number;
    callbackRetryPolicyMaximumIntervalMs?: number;
    workerRegistryEntryTtlMs?: number;
    automaticActivityReschedulingEnabled?: boolean;
    workerHeartbeatLeaseTimeoutMs?: number;
    blobSizeLimitErrorBytes?: number;
    blobSizeLimitWarnBytes?: number;
    memoSizeLimitErrorBytes?: number;
    memoSizeLimitWarnBytes?: number;
    maximumSignalsPerExecution?: number;
  };

interface FairnessWeightOverrideConfigLimit {
  value: number;
  namespace?: string;
  taskQueueName?: string;
  taskQueueType?: number;
}

interface FairnessEnablementOverride {
  value: boolean;
  namespace?: string;
  taskQueueName?: string;
  taskQueueType?: number;
}

interface PollerScalingTaskAddToDispatchRatio {
  value: number;
  namespace?: string;
  taskQueueName?: string;
  taskQueueType?: number;
}

interface TaskQueueDynamicConfigScope {
  namespace?: string;
  taskQueueName?: string;
  taskQueueType?: number;
}

interface CallbackRequestTimeoutOverride {
  namespace?: string;
  destination: string;
  timeoutMs: number;
}

interface WorkflowTaskCompletionDynamicConfig {
  defaults: WorkflowTaskCompletionDynamicOverrides;
  namespaces: Map<string, WorkflowTaskCompletionDynamicOverrides>;
  callbackRequestTimeoutOverrides: CallbackRequestTimeoutOverride[];
  fairnessWeightOverrideConfigLimits: FairnessWeightOverrideConfigLimit[];
  fairnessEnablementOverrides: FairnessEnablementOverride[];
  fairnessPassDitherOverrides: FairnessEnablementOverride[];
  pollerScalingTaskAddToDispatchRatios: PollerScalingTaskAddToDispatchRatio[];
  pollerScalingDecisionMetricsOverrides: FairnessEnablementOverride[];
}

const emptyDynamicConfig: WorkflowTaskCompletionDynamicConfig = {
  defaults: {},
  namespaces: new Map(),
  callbackRequestTimeoutOverrides: [],
  fairnessWeightOverrideConfigLimits: [],
  fairnessEnablementOverrides: [],
  fairnessPassDitherOverrides: [],
  pollerScalingTaskAddToDispatchRatios: [],
  pollerScalingDecisionMetricsOverrides: [],
};

function parseTaskQueueDynamicConfigScope(
  constraints: unknown,
  context: string,
  allowNexus: boolean,
): TaskQueueDynamicConfigScope {
  if (constraints !== undefined &&
    (constraints === null || typeof constraints !== 'object' || Array.isArray(constraints))) {
    throw new Error(`${context}.constraints must be an object`);
  }
  const taskQueueTypes = temporal.api.enums.v1.TaskQueueType;
  const allowedTypes: Record<string, number> = {
    workflow: taskQueueTypes.TASK_QUEUE_TYPE_WORKFLOW,
    activity: taskQueueTypes.TASK_QUEUE_TYPE_ACTIVITY,
    ...(allowNexus ? { nexus: taskQueueTypes.TASK_QUEUE_TYPE_NEXUS } : {}),
  };
  const allowedTypeValues = new Set(Object.values(allowedTypes));
  let namespace: string | undefined;
  let taskQueueName: string | undefined;
  let taskQueueType: number | undefined;
  for (const [name, value] of constraints === undefined ? [] : Object.entries(constraints)) {
    if (name === 'namespace') {
      if (typeof value !== 'string' || !value.trim()) {
        throw new Error(`${context}.constraints.namespace must be a non-empty string`);
      }
      namespace = value;
    } else if (name === 'taskQueueName') {
      if (typeof value !== 'string' || !value.trim()) {
        throw new Error(`${context}.constraints.taskQueueName must be a non-empty string`);
      }
      taskQueueName = value;
    } else if (name === 'taskType') {
      if (typeof value === 'string') {
        taskQueueType = allowedTypes[value.toLowerCase()];
      } else if (typeof value === 'number' && allowedTypeValues.has(value)) {
        taskQueueType = value;
      }
      if (taskQueueType === undefined) {
        throw new Error(`${context}.constraints.taskType contains an unsupported task type`);
      }
    } else {
      throw new Error(`${context}.constraints contains unsupported filter ${name}`);
    }
  }
  if (taskQueueType !== undefined && taskQueueName === undefined) {
    throw new Error(`${context}.constraints.taskType requires taskQueueName`);
  }
  return {
    ...(namespace === undefined ? {} : { namespace }),
    ...(taskQueueName === undefined ? {} : { taskQueueName }),
    ...(taskQueueType === undefined ? {} : { taskQueueType }),
  };
}

function configuredBoolean(name: string, defaultValue: boolean): boolean {
  const raw = process.env[name]?.trim().toLowerCase();
  if (raw === undefined || raw === '') return defaultValue;
  if (raw === 'true') return true;
  if (raw === 'false') return false;
  throw new Error(`${name} must be either true or false`);
}

function configuredInteger(name: string, defaultValue: number, allowZero: boolean): number {
  const raw = process.env[name]?.trim();
  if (raw === undefined || raw === '') return defaultValue;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < (allowZero ? 0 : 1)) {
    throw new Error(`${name} must be a ${allowZero ? 'non-negative' : 'positive'} safe integer`);
  }
  return value;
}

function configuredRatio(name: string, defaultValue: number): number {
  const raw = process.env[name]?.trim();
  if (raw === undefined || raw === '') return defaultValue;
  const value = Number(raw);
  if (!Number.isFinite(value) || value < 0 || value > 1) {
    throw new Error(`${name} must be between 0 and 1`);
  }
  return value;
}

const defaultCallbackRequestTimeoutMs = 10_000;
const maximumCallbackRequestTimeoutMs = 300_000;
const defaultCallbackRetryPolicyInitialIntervalMs = 1_000;
const defaultCallbackRetryPolicyMaximumIntervalMs = 60 * 60 * 1_000;

function normalizeCallbackRequestTimeoutMs(value: number): number {
  return Number.isFinite(value)
    ? Math.min(maximumCallbackRequestTimeoutMs, Math.max(1, value))
    : defaultCallbackRequestTimeoutMs;
}

function callbackRequestTimeoutMsFromEnvironment(): number {
  return callbackRequestTimeoutMs();
}

function callbackAllowedAddressRulesFromEnvironment(): CallbackAllowedAddressRule[] {
  const allowInsecure = ['1', 'true', 'yes'].includes(
    String(process.env.TEMPORAL_CALLBACK_ALLOW_INSECURE ?? '').toLowerCase(),
  );
  return (process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES ?? '')
    .split(',')
    .map(rawPattern => rawPattern.trim().toLowerCase())
    .filter(Boolean)
    .map(rawPattern => ({
      pattern: rawPattern.replace(/^[a-z][a-z0-9+.-]*:\/\//, '').split('/')[0] ?? '',
      allowInsecure,
    }))
    .filter(rule => Boolean(rule.pattern));
}

export function callbackAddressPatternMatchesHost(pattern: string, host: string): boolean {
  const escapedPattern = pattern.replace(/[.+?^${}()|[\]\\]/g, '\\$&').replaceAll('*', '.*');
  return new RegExp(`^${escapedPattern}$`).test(host);
}

/** Matches callback address rules against the URL host and its effective port. */
export function callbackAddressPatternMatchesUrl(pattern: string, url: URL): boolean {
  const host = url.host.toLowerCase();
  const port = url.port || (url.protocol === 'https:' ? '443' : '80');
  const hostWithPort = `${url.hostname.toLowerCase()}:${port}`;
  return callbackAddressPatternMatchesHost(pattern, host) || callbackAddressPatternMatchesHost(pattern, hostWithPort);
}

export function workflowTaskCompletionPaginationSettingsFromEnvironment(): WorkflowTaskCompletionPaginationSettings {
  return {
    enabled: configuredBoolean('TEMPORAL_ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION', false),
    workflowSizeLimitBytes: configuredInteger('TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_SIZE_LIMIT', 40 * 1024 * 1024, true),
    totalSizeLimitBytes: configuredInteger('TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_TOTAL_SIZE_LIMIT', 1024 * 1024 * 1024, true),
    namespaceRatio: configuredRatio('TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_NAMESPACE_RATIO', 0.5),
    newPaginationRatio: configuredRatio('TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_NEW_PAGINATION_RATIO', 0.75),
    workflowTaskHeartbeatTimeoutMs: dynamicDurationMilliseconds(
      process.env.TEMPORAL_WORKFLOW_TASK_HEARTBEAT_TIMEOUT?.trim() || '30m',
      'TEMPORAL_WORKFLOW_TASK_HEARTBEAT_TIMEOUT',
    ),
  };
}

function parseNamespaceOverrides(value: unknown, context: string): WorkflowTaskCompletionPaginationNamespaceOverrides {
  if (value === undefined) return {};
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error(`${context} must be a JSON object`);
  }

  const overrides: WorkflowTaskCompletionPaginationNamespaceOverrides = {};
  for (const [key, setting] of Object.entries(value)) {
    if (key === 'enabled') {
      if (typeof setting !== 'boolean') throw new Error(`${context}.${key} must be a boolean`);
      overrides.enabled = setting;
      continue;
    }
    if (key === 'workflowSizeLimitBytes') {
      if (typeof setting !== 'number' || !Number.isSafeInteger(setting) || setting < 0) {
        throw new Error(`${context}.${key} must be a non-negative safe integer`);
      }
      overrides.workflowSizeLimitBytes = setting;
      continue;
    }
    if (key === 'namespaceRatio') {
      if (typeof setting !== 'number' || !Number.isFinite(setting) || setting < 0 || setting > 1) {
        throw new Error(`${context}.${key} must be between 0 and 1`);
      }
      overrides.namespaceRatio = setting;
      continue;
    }
    if (key === 'workflowTaskHeartbeatTimeoutMs') {
      overrides.workflowTaskHeartbeatTimeoutMs = dynamicDurationMilliseconds(setting, `${context}.${key}`);
      continue;
    }
    throw new Error(`${context} contains unknown setting ${key}`);
  }
  return overrides;
}

export function workflowTaskCompletionPaginationSettingsProviderFromJson(
  rawConfig: string | undefined,
  baseSettings = workflowTaskCompletionPaginationSettingsFromEnvironment(),
): WorkflowTaskCompletionPaginationSettingsProvider {
  if (!rawConfig?.trim()) return () => ({ ...baseSettings });

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawConfig);
  } catch (error) {
    throw new Error('TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG must contain valid JSON', { cause: error });
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG must be a JSON object');
  }

  const config = parsed as Record<string, unknown>;
  for (const key of Object.keys(config)) {
    if (key !== 'defaults' && key !== 'namespaces') {
      throw new Error(`TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG contains unknown section ${key}`);
    }
  }
  const defaults = {
    ...baseSettings,
    ...parseNamespaceOverrides(config.defaults, 'TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG.defaults'),
  };
  const namespaceOverrides = new Map<string, WorkflowTaskCompletionPaginationNamespaceOverrides>();
  if (config.namespaces !== undefined) {
    if (config.namespaces === null || typeof config.namespaces !== 'object' || Array.isArray(config.namespaces)) {
      throw new Error('TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG.namespaces must be a JSON object');
    }
    for (const [namespaceName, overrides] of Object.entries(config.namespaces)) {
      if (!namespaceName.trim()) {
        throw new Error('TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG namespace names must not be empty');
      }
      namespaceOverrides.set(namespaceName, parseNamespaceOverrides(
        overrides,
        `TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG.namespaces.${namespaceName}`,
      ));
    }
  }

  return namespaceName => ({ ...defaults, ...(namespaceOverrides.get(namespaceName) ?? {}) });
}

function dynamicDurationMilliseconds(raw: unknown, context: string): number {
  if (typeof raw === 'number' && Number.isFinite(raw) && raw >= 0) return raw;
  if (typeof raw !== 'string' || !raw.trim()) {
    throw new Error(context + ' must be a non-negative duration');
  }

  const value = raw.trim();
  if (value === '0') return 0;
  const durationPart = /(\d+(?:\.\d+)?)(ns|us|µs|μs|ms|s|m|h)/gy;
  const unitMilliseconds: Record<string, number> = {
    ns: 0.000001,
    us: 0.001,
    'µs': 0.001,
    'μs': 0.001,
    ms: 1,
    s: 1_000,
    m: 60_000,
    h: 3_600_000,
  };
  let offset = 0;
  let totalMilliseconds = 0;
  while (offset < value.length) {
    durationPart.lastIndex = offset;
    const match = durationPart.exec(value);
    if (!match) throw new Error(context + ' must be a non-negative duration such as 1s or 500ms');
    totalMilliseconds += Number(match[1]) * unitMilliseconds[match[2]!]!;
    offset = durationPart.lastIndex;
  }
  if (!Number.isFinite(totalMilliseconds)) {
    throw new Error(context + ' must be a finite duration');
  }
  return totalMilliseconds;
}

function dynamicSettingValue(
  raw: unknown,
  field: keyof WorkflowTaskCompletionDynamicOverrides,
  context: string,
): boolean | number | string[] | CallbackAllowedAddressRule[] {
  if (field === 'workflowTaskRetryMaxIntervalMs') {
    const intervalMs = dynamicDurationMilliseconds(raw, context);
    if (intervalMs > maximumWorkflowTaskRetryIntervalMs) {
      throw new Error(`${context} exceeds the maximum supported duration`);
    }
    return intervalMs;
  }
  if (field === 'workflowHeartbeatNotificationDispatchTimeoutMs') {
    const timeoutMs = dynamicDurationMilliseconds(raw, context);
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 100 || timeoutMs > 30_000) {
      throw new Error(`${context} must be an integer duration between 100ms and 30s`);
    }
    return timeoutMs;
  }
  if (field === 'workflowHeartbeatNotificationRolloutPercent') {
    if (typeof raw !== 'number' || !Number.isSafeInteger(raw) || raw < 0 || raw > 100) {
      throw new Error(`${context} must be an integer between 0 and 100`);
    }
    return raw;
  }
  if (field === 'routingInfoCacheTTL' || field === 'workflowIdReuseMinimalIntervalMs' ||
    field === 'businessIdReuseLimiterCacheTTL' ||
    field === 'versionDrainageVisibilityGracePeriodMs' || field === 'versionDrainageRefreshIntervalMs' ||
    field === 'workflowTaskHeartbeatTimeoutMs' || field === 'workerRegistryEntryTtlMs' ||
    field === 'workerHeartbeatLeaseTimeoutMs' ||
    field === 'callbackRequestTimeoutMs' ||
    field === 'callbackRetryPolicyInitialIntervalMs' || field === 'callbackRetryPolicyMaximumIntervalMs') {
    return dynamicDurationMilliseconds(raw, context);
  }
  if (field === 'businessIdReuseLimiterCacheSize') {
    if (typeof raw !== 'number' || !Number.isSafeInteger(raw) || raw < 1) {
      throw new Error(`${context} must be a positive safe integer`);
    }
    return raw;
  }
  if (field === 'scheduleSpecMaxIterations') {
    if (typeof raw !== 'number' || !Number.isSafeInteger(raw) || raw < 1 || raw > maximumScheduleSpecMaxIterations) {
      throw new Error(`${context} must be an integer between 1 and ${maximumScheduleSpecMaxIterations}`);
    }
    return raw;
  }
  if (field === 'workflowTimeSkippingMaxSessionSkipCount') {
    if (typeof raw !== 'number' || !Number.isSafeInteger(raw) || raw < 1 || raw > 2_147_483_647) {
      throw new Error(`${context} must be an integer between 1 and 2147483647`);
    }
    return raw;
  }
  if (field === 'workerBuildIdSizeLimit' || field === 'versionCompatibleSetLimitPerQueue' ||
    field === 'versionBuildIdLimitPerQueue' || field === 'taskQueuesPerBuildIdLimit' ||
    field === 'assignmentRuleLimitPerQueue' || field === 'redirectRuleLimitPerQueue' ||
    field === 'redirectRuleMaxUpstreamBuildIdsPerQueue') {
    if (typeof raw !== 'number' || !Number.isSafeInteger(raw) || raw < 1) {
      throw new Error(`${context} must be a positive safe integer`);
    }
    return raw;
  }
  if (field === 'enabled' || field === 'crossNamespaceCommandsEnabled' || field === 'standaloneActivitiesEnabled' ||
    field === 'standaloneActivityStartDelayEnabled' || field === 'standaloneActivityOperatorCommandsEnabled' ||
    field === 'standaloneActivityCallbacksEnabled' ||
    field === 'pollWaitForNamespaceRateLimitToken' ||
    field === 'batchOperationsForStandaloneActivitiesEnabled' ||
    field === 'historyChasmEnabled' || field === 'standaloneNexusOperationsEnabled' ||
    field === 'batchOperationsForStandaloneNexusOperationsEnabled' ||
    field === 'workflowRulesApisEnabled' || field === 'workflowPauseEnabled' ||
    field === 'workerVersioningWorkflowApisEnabled' ||
    field === 'workerVersioningDataApisEnabled' || field === 'workerVersioningRuleApisEnabled' ||
    field === 'automaticActivityReschedulingEnabled' ||
    field === 'versionReactivationSignalsEnabled' ||
    field === 'workflowIdReuseStartTimeValidationEnabled' ||
    field === 'activityEagerExecutionEnabled' || field === 'cancelActivityWorkerCommandEnabled' ||
    field === 'eagerWorkflowStartEnabled' ||
    field === 'workerControllerEnabled' ||
    field === 'workerControllerAwsRequireRoleAndExternalId' ||
    field === 'workflowTimeSkippingEnabled' || field === 'chasmSchedulerTimeSkippingEnabled' ||
    field === 'pollerAutoscalingAutoEnroll' || field === 'visibilityAllowList') {
    if (typeof raw !== 'boolean') throw new Error(`${context} must be a boolean`);
    return raw;
  }
  if (field === 'workerControllerEnabledComputeProviders' || field === 'workerControllerEnabledScalingAlgorithms') {
    if (!Array.isArray(raw) || raw.some(value => typeof value !== 'string' || !value.trim())) {
      throw new Error(`${context} must be a list of non-empty strings`);
    }
    const values = raw as string[];
    if (new Set(values).size !== values.length) throw new Error(`${context} must not contain duplicates`);
    return [...values];
  }
  if (field === 'standaloneActivityEnabledCallbackKinds' ||
    field === 'standaloneNexusOperationEnabledCallbackKinds' || field === 'workflowEnabledCallbackKinds') {
    const allowedKinds = new Set(['nexus', 'nexusHandler']);
    if (!Array.isArray(raw) || raw.some(value => typeof value !== 'string' || !allowedKinds.has(value))) {
      throw new Error(`${context} must contain callback kinds from [nexus, nexusHandler]`);
    }
    return [...new Set(raw as string[])];
  }
  if (field === 'callbackAllowedAddresses') {
    if (!Array.isArray(raw)) throw new Error(`${context} must contain a list of address rules`);
    const rules: CallbackAllowedAddressRule[] = [];
    for (const [index, rawRule] of raw.entries()) {
      const ruleContext = `${context}[${index}]`;
      if (!rawRule || typeof rawRule !== 'object' || Array.isArray(rawRule)) {
        throw new Error(`${ruleContext} must be an object`);
      }
      const rule = rawRule as Record<string, unknown>;
      const pattern = rule.Pattern ?? rule.pattern ?? '';
      const allowInsecure = rule.AllowInsecure ?? rule.allowInsecure ?? false;
      if (typeof pattern !== 'string') throw new Error(`${ruleContext}.Pattern must be a string`);
      if (typeof allowInsecure !== 'boolean') {
        throw new Error(`${ruleContext}.AllowInsecure must be a boolean`);
      }
      if (!pattern.trim()) continue;
      rules.push({ pattern: pattern.toLowerCase(), allowInsecure });
    }
    return rules;
  }
  if (field === 'operatorRpsRatio') {
    if (typeof raw !== 'number' || !Number.isFinite(raw) || raw <= 0 || raw > 1) {
      throw new Error(`${context} must be greater than 0 and at most 1`);
    }
    return raw;
  }
  if (field === 'frontendNamespaceBurstRatio' || field === 'frontendNamespaceVisibilityBurstRatio' ||
    field === 'frontendNamespaceReplicationInducingApisBurstRatio' ||
    field === 'frontendGlobalNamespaceWorkerDeploymentReadBurstRatio') {
    if (typeof raw !== 'number' || !Number.isFinite(raw) || raw < 1) {
      throw new Error(`${context} must be a finite number of at least 1`);
    }
    return raw;
  }
  if (field === 'businessIdReuseBurstRatio') {
    if (typeof raw !== 'number' || !Number.isFinite(raw) || raw <= 0) {
      throw new Error(`${context} must be a finite positive number`);
    }
    return raw;
  }
  if (field !== 'namespaceRatio' && field !== 'newPaginationRatio') {
    if (typeof raw !== 'number' || !Number.isSafeInteger(raw) || raw < 0) {
      throw new Error(`${context} must be a non-negative safe integer`);
    }
    return raw;
  }
  if (typeof raw !== 'number' || !Number.isFinite(raw) || raw < 0 || raw > 1) {
    throw new Error(`${context} must be between 0 and 1`);
  }
  return raw;
}

let warnedForRemovedWorkerVersioningApiSettings = false;

function parseTemporalDynamicConfig(raw: string): WorkflowTaskCompletionDynamicConfig {
  let parsed: unknown;
  try {
    parsed = parseYaml(raw);
  } catch (error) {
    throw new Error('Temporal dynamic configuration must contain valid YAML', { cause: error });
  }
  if (parsed === null || parsed === undefined) {
    return {
      defaults: {}, namespaces: new Map(), callbackRequestTimeoutOverrides: [],
      fairnessWeightOverrideConfigLimits: [], fairnessEnablementOverrides: [],
      fairnessPassDitherOverrides: [],
      pollerScalingTaskAddToDispatchRatios: [],
      pollerScalingDecisionMetricsOverrides: [],
    };
  }
  if (typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('Temporal dynamic configuration must be a YAML object');
  }

  const config = parsed as Record<string, unknown>;
  const defaults: WorkflowTaskCompletionDynamicOverrides = {};
  const namespaces = new Map<string, WorkflowTaskCompletionDynamicOverrides>();
  const callbackRequestTimeoutOverrides: CallbackRequestTimeoutOverride[] = [];
  const fairnessWeightOverrideConfigLimits: FairnessWeightOverrideConfigLimit[] = [];
  const fairnessEnablementOverrides: FairnessEnablementOverride[] = [];
  const fairnessPassDitherOverrides: FairnessEnablementOverride[] = [];
  const pollerScalingTaskAddToDispatchRatios: PollerScalingTaskAddToDispatchRatio[] = [];
  const pollerScalingDecisionMetricsOverrides: FairnessEnablementOverride[] = [];
  const removedWorkerVersioningApiSettings = new Set([
    'frontend.workerVersioningDataAPIs',
    'frontend.workerVersioningRuleAPIs',
  ]);
  const enabledRemovedWorkerVersioningApiSettings = new Set<string>();
  const dynamicSettings: Array<{
    key: string;
    field: keyof WorkflowTaskCompletionDynamicOverrides;
    namespaceScoped: boolean;
  }> = [
    { key: 'frontend.rps', field: 'frontendRps', namespaceScoped: false },
    { key: 'frontend.globalRPS', field: 'frontendGlobalRps', namespaceScoped: false },
    { key: 'system.operatorRPSRatio', field: 'operatorRpsRatio', namespaceScoped: false },
    { key: 'system.enableCrossNamespaceCommands', field: 'crossNamespaceCommandsEnabled', namespaceScoped: false },
    {
      key: 'system.pollWaitForNamespaceRateLimitToken',
      field: 'pollWaitForNamespaceRateLimitToken',
      namespaceScoped: true,
    },
    { key: 'frontend.namespaceRPS', field: 'frontendNamespaceRps', namespaceScoped: true },
    { key: 'frontend.globalNamespaceRPS', field: 'frontendGlobalNamespaceRps', namespaceScoped: true },
    { key: 'frontend.namespaceBurstRatio', field: 'frontendNamespaceBurstRatio', namespaceScoped: true },
    { key: 'frontend.namespaceRPS.visibility', field: 'frontendNamespaceVisibilityRps', namespaceScoped: true },
    {
      key: 'frontend.globalNamespaceRPS.visibility',
      field: 'frontendGlobalNamespaceVisibilityRps',
      namespaceScoped: true,
    },
    {
      key: 'frontend.namespaceBurstRatio.visibility',
      field: 'frontendNamespaceVisibilityBurstRatio',
      namespaceScoped: true,
    },
    {
      key: 'frontend.namespaceRPS.namespaceReplicationInducingAPIs',
      field: 'frontendNamespaceReplicationInducingApisRps',
      namespaceScoped: true,
    },
    {
      key: 'frontend.globalNamespaceRPS.namespaceReplicationInducingAPIs',
      field: 'frontendGlobalNamespaceReplicationInducingApisRps',
      namespaceScoped: true,
    },
    {
      key: 'frontend.namespaceBurstRatio.namespaceReplicationInducingAPIs',
      field: 'frontendNamespaceReplicationInducingApisBurstRatio',
      namespaceScoped: true,
    },
    {
      key: 'frontend.rps.namespaceReplicationInducingAPIs',
      field: 'frontendNamespaceReplicationInducingApisHostRps',
      namespaceScoped: false,
    },
    {
      key: 'frontend.globalNamespaceWorkerDeploymentReadRPS',
      field: 'frontendGlobalNamespaceWorkerDeploymentReadRps',
      namespaceScoped: true,
    },
    {
      key: 'frontend.globalNamespaceWorkerDeploymentReadBurstRatio',
      field: 'frontendGlobalNamespaceWorkerDeploymentReadBurstRatio',
      namespaceScoped: true,
    },
    { key: 'frontend.namespaceCount', field: 'frontendNamespaceCount', namespaceScoped: true },
    { key: 'frontend.globalNamespaceCount', field: 'frontendGlobalNamespaceCount', namespaceScoped: true },
    {
      key: 'frontend.internalPerNSNamespaceCount',
      field: 'frontendInternalPerNSNamespaceCount',
      namespaceScoped: true,
    },
    {
      key: 'frontend.globalInternalPerNSNamespaceCount',
      field: 'frontendGlobalInternalPerNSNamespaceCount',
      namespaceScoped: true,
    },
    { key: 'frontend.maxBadBinaries', field: 'frontendMaxBadBinaries', namespaceScoped: true },
    { key: 'history.enableWorkflowTaskCompletionPagination', field: 'enabled', namespaceScoped: true },
    { key: 'history.workflowTaskHeartbeatTimeout', field: 'workflowTaskHeartbeatTimeoutMs', namespaceScoped: true },
    { key: 'history.workflowTaskRetryMaxInterval', field: 'workflowTaskRetryMaxIntervalMs', namespaceScoped: false },
    {
      key: 'history.workflowHeartbeatNotificationRolloutPercent',
      field: 'workflowHeartbeatNotificationRolloutPercent',
      namespaceScoped: true,
    },
    {
      key: 'history.workflowHeartbeatNotificationDispatchTimeout',
      field: 'workflowHeartbeatNotificationDispatchTimeoutMs',
      namespaceScoped: true,
    },
    { key: 'matching.workerRegistryEntryTTL', field: 'workerRegistryEntryTtlMs', namespaceScoped: false },
    {
      key: 'history.enableAutomaticActivityRescheduling',
      field: 'automaticActivityReschedulingEnabled',
      namespaceScoped: true,
    },
    {
      key: 'matching.workerHeartbeatLeaseTimeout',
      field: 'workerHeartbeatLeaseTimeoutMs',
      namespaceScoped: true,
    },
    {
      key: 'history.enableVersionReactivationSignals',
      field: 'versionReactivationSignalsEnabled',
      namespaceScoped: false,
    },
    {
      key: 'matching.wv.VersionDrainageStatusVisibilityGracePeriod',
      field: 'versionDrainageVisibilityGracePeriodMs',
      namespaceScoped: true,
    },
    {
      key: 'matching.wv.VersionDrainageStatusRefreshInterval',
      field: 'versionDrainageRefreshIntervalMs',
      namespaceScoped: true,
    },
    { key: 'history.routingInfoCacheTTL', field: 'routingInfoCacheTTL', namespaceScoped: false },
    { key: 'history.routingInfoCacheMaxSize', field: 'routingInfoCacheMaxSize', namespaceScoped: false },
    {
      key: 'history.workflowIdReuseMinimalInterval',
      field: 'workflowIdReuseMinimalIntervalMs',
      namespaceScoped: true,
    },
    {
      key: 'history.enableWorkflowIdReuseStartTimeValidation',
      field: 'workflowIdReuseStartTimeValidationEnabled',
      namespaceScoped: true,
    },
    { key: 'history.businessIDReuseRate', field: 'businessIdReuseRate', namespaceScoped: true },
    { key: 'history.businessIDReuseBurstRatio', field: 'businessIdReuseBurstRatio', namespaceScoped: true },
    {
      key: 'history.businessIDReuseLimiterCacheSize',
      field: 'businessIdReuseLimiterCacheSize',
      namespaceScoped: false,
    },
    {
      key: 'history.businessIDReuseLimiterCacheTTL',
      field: 'businessIdReuseLimiterCacheTTL',
      namespaceScoped: false,
    },
    { key: 'scheduler.specMaxIterations', field: 'scheduleSpecMaxIterations', namespaceScoped: false },
    {
      key: 'callback.retryPolicy.initialInterval',
      field: 'callbackRetryPolicyInitialIntervalMs',
      namespaceScoped: false,
    },
    {
      key: 'callback.retryPolicy.maxInterval',
      field: 'callbackRetryPolicyMaximumIntervalMs',
      namespaceScoped: false,
    },
    { key: 'history.workflowTaskCompletionBufferSizeLimit', field: 'workflowSizeLimitBytes', namespaceScoped: true },
    { key: 'history.workflowTaskCompletionBufferTotalSizeLimit', field: 'totalSizeLimitBytes', namespaceScoped: false },
    { key: 'history.workflowTaskCompletionBufferNamespaceRatio', field: 'namespaceRatio', namespaceScoped: true },
    { key: 'history.workflowTaskCompletionBufferNewPaginationRatio', field: 'newPaginationRatio', namespaceScoped: false },
    { key: 'limit.historySize.warn', field: 'sizeWarnBytes', namespaceScoped: true },
    { key: 'limit.historySize.error', field: 'sizeErrorBytes', namespaceScoped: true },
    { key: 'limit.historySize.suggestContinueAsNew', field: 'sizeSuggestContinueAsNewBytes', namespaceScoped: true },
    { key: 'limit.historyCount.warn', field: 'countWarn', namespaceScoped: true },
    { key: 'limit.historyCount.error', field: 'countError', namespaceScoped: true },
    { key: 'limit.historyCount.suggestContinueAsNew', field: 'countSuggestContinueAsNew', namespaceScoped: true },
    { key: 'limit.blobSize.error', field: 'blobSizeLimitErrorBytes', namespaceScoped: true },
    { key: 'limit.blobSize.warn', field: 'blobSizeLimitWarnBytes', namespaceScoped: true },
    { key: 'limit.memoSize.error', field: 'memoSizeLimitErrorBytes', namespaceScoped: true },
    { key: 'limit.memoSize.warn', field: 'memoSizeLimitWarnBytes', namespaceScoped: true },
    { key: 'history.maximumSignalsPerExecution', field: 'maximumSignalsPerExecution', namespaceScoped: true },
    { key: 'worker.batcherRPS', field: 'batcherRPS', namespaceScoped: true },
    { key: 'worker.batcherConcurrency', field: 'batcherConcurrency', namespaceScoped: true },
    { key: 'frontend.MaxConcurrentBatchOperationPerNamespace', field: 'maxConcurrentBatchOperation', namespaceScoped: true },
    { key: 'frontend.MaxConcurrentAdminBatchOperation', field: 'maxConcurrentAdminBatchOperation', namespaceScoped: false },
    { key: 'frontend.MaxExecutionCountBatchOperationPerNamespace', field: 'maxExecutionCountBatchOperation', namespaceScoped: true },
    {
      key: 'activity.enableStandalone',
      field: 'standaloneActivitiesEnabled',
      namespaceScoped: true,
    },
    {
      key: 'activity.startDelayEnabled',
      field: 'standaloneActivityStartDelayEnabled',
      namespaceScoped: true,
    },
    {
      key: 'history.enableStandaloneActivityOperatorCommands',
      field: 'standaloneActivityOperatorCommandsEnabled',
      namespaceScoped: true,
    },
    {
      key: 'frontend.enableBatchOperationsForStandaloneActivities',
      field: 'batchOperationsForStandaloneActivitiesEnabled',
      namespaceScoped: true,
    },
    { key: 'callback.maxPerExecution', field: 'callbackMaxPerExecution', namespaceScoped: true },
    {
      key: 'callback.nexusHandler.sourceContext.maxSize',
      field: 'callbackNexusHandlerSourceContextMaxSize',
      namespaceScoped: true,
    },
    { key: 'callback.allowedAddresses', field: 'callbackAllowedAddresses', namespaceScoped: true },
    { key: 'frontend.callbackURLMaxLength', field: 'frontendCallbackURLMaxLength', namespaceScoped: true },
    { key: 'frontend.callbackHeaderMaxLength', field: 'frontendCallbackHeaderMaxSize', namespaceScoped: true },
    { key: 'frontend.linkMaxSize', field: 'frontendLinkMaxSize', namespaceScoped: true },
    { key: 'frontend.maxlinksPerRequest', field: 'frontendMaxLinksPerRequest', namespaceScoped: true },
    { key: 'activity.enableCallbacks', field: 'standaloneActivityCallbacksEnabled', namespaceScoped: true },
    {
      key: 'activity.enabledCallbackKinds',
      field: 'standaloneActivityEnabledCallbackKinds',
      namespaceScoped: true,
    },
    { key: 'system.visibilityAllowList', field: 'visibilityAllowList', namespaceScoped: true },
    { key: 'history.enableChasm', field: 'historyChasmEnabled', namespaceScoped: true },
    { key: 'nexusoperation.enableStandalone', field: 'standaloneNexusOperationsEnabled', namespaceScoped: true },
    {
      key: 'nexusoperation.enabledCallbackKinds',
      field: 'standaloneNexusOperationEnabledCallbackKinds',
      namespaceScoped: true,
    },
    {
      key: 'nexusoperation.limit.service.name.length',
      field: 'nexusOperationMaxServiceNameLength',
      namespaceScoped: true,
    },
    {
      key: 'nexusoperation.limit.operation.name.length',
      field: 'nexusOperationMaxOperationNameLength',
      namespaceScoped: true,
    },
    {
      key: 'workflow.enabledCallbackKinds',
      field: 'workflowEnabledCallbackKinds',
      namespaceScoped: true,
    },
    {
      key: 'frontend.enableBatchOperationsForStandaloneNexusOperations',
      field: 'batchOperationsForStandaloneNexusOperationsEnabled',
      namespaceScoped: true,
    },
    { key: 'frontend.workflowRulesAPIsEnabled', field: 'workflowRulesApisEnabled', namespaceScoped: true },
    { key: 'frontend.maxWorkflowRulesPerNamespace', field: 'maxWorkflowRulesPerNamespace', namespaceScoped: true },
    { key: 'frontend.WorkflowPauseEnabled', field: 'workflowPauseEnabled', namespaceScoped: true },
    { key: 'frontend.workerVersioningWorkflowAPIs', field: 'workerVersioningWorkflowApisEnabled', namespaceScoped: true },
    { key: 'frontend.workerVersioningDataAPIs', field: 'workerVersioningDataApisEnabled', namespaceScoped: true },
    { key: 'frontend.workerVersioningRuleAPIs', field: 'workerVersioningRuleApisEnabled', namespaceScoped: true },
    { key: 'limit.workerBuildIdSize', field: 'workerBuildIdSizeLimit', namespaceScoped: false },
    { key: 'limit.versionCompatibleSetLimitPerQueue', field: 'versionCompatibleSetLimitPerQueue', namespaceScoped: true },
    { key: 'limit.versionBuildIdLimitPerQueue', field: 'versionBuildIdLimitPerQueue', namespaceScoped: true },
    { key: 'limit.taskQueuesPerBuildId', field: 'taskQueuesPerBuildIdLimit', namespaceScoped: true },
    { key: 'limit.wv.AssignmentRuleLimitPerQueue', field: 'assignmentRuleLimitPerQueue', namespaceScoped: true },
    { key: 'limit.wv.RedirectRuleLimitPerQueue', field: 'redirectRuleLimitPerQueue', namespaceScoped: true },
    {
      key: 'limit.wv.RedirectRuleMaxUpstreamBuildIDsPerQueue',
      field: 'redirectRuleMaxUpstreamBuildIdsPerQueue',
      namespaceScoped: true,
    },
    { key: 'limit.reachabilityQueryBuildIds', field: 'reachabilityQueryBuildIdLimit', namespaceScoped: false },
    { key: 'limit.reachabilityTaskQueueScan', field: 'reachabilityTaskQueueScanLimit', namespaceScoped: false },
    { key: 'system.enableActivityEagerExecution', field: 'activityEagerExecutionEnabled', namespaceScoped: true },
    {
      key: 'system.enableCancelActivityWorkerCommand',
      field: 'cancelActivityWorkerCommandEnabled',
      namespaceScoped: true,
    },
    { key: 'system.enableEagerWorkflowStart', field: 'eagerWorkflowStartEnabled', namespaceScoped: true },
    { key: 'workercontroller.enabled', field: 'workerControllerEnabled', namespaceScoped: true },
    { key: 'workercontroller.maxInstances', field: 'workerControllerMaxInstances', namespaceScoped: true },
    { key: 'workercontroller.compute_providers.enabled', field: 'workerControllerEnabledComputeProviders', namespaceScoped: true },
    { key: 'workercontroller.scaling_algorithms.enabled', field: 'workerControllerEnabledScalingAlgorithms', namespaceScoped: false },
    { key: 'workercontroller.compute_providers.aws.require_role_and_external_id', field: 'workerControllerAwsRequireRoleAndExternalId', namespaceScoped: false },
    { key: 'system.workflowTimeSkippingEnabled', field: 'workflowTimeSkippingEnabled', namespaceScoped: true },
    {
      key: 'system.workflowTimeSkippingMaxSessionSkipCount',
      field: 'workflowTimeSkippingMaxSessionSkipCount',
      namespaceScoped: true,
    },
    {
      key: 'system.chasmSchedulerTimeSkippingEnabled',
      field: 'chasmSchedulerTimeSkippingEnabled',
      namespaceScoped: true,
    },
    {
      key: 'frontend.pollerAutoscalingAutoEnroll',
      field: 'pollerAutoscalingAutoEnroll',
      namespaceScoped: true,
    },
    {
      key: 'system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute',
      field: 'numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute',
      namespaceScoped: true,
    },
    { key: 'frontend.searchAttributesNumberOfKeysLimit', field: 'searchAttributesNumberOfKeysLimit', namespaceScoped: true },
    { key: 'frontend.searchAttributesSizeOfValueLimit', field: 'searchAttributesSizeOfValueLimit', namespaceScoped: true },
    { key: 'frontend.searchAttributesTotalSizeLimit', field: 'searchAttributesTotalSizeLimit', namespaceScoped: true },
    { key: 'history.historyMaxAutoResetPoints', field: 'historyMaxAutoResetPoints', namespaceScoped: true },
  ];

  for (const { key, field, namespaceScoped } of dynamicSettings) {
    const entries = config[key];
    if (entries === undefined) continue;
    if (!Array.isArray(entries)) throw new Error(`${key} must contain a list of values`);
    const configuredScopes = new Set<string>();
    for (const [index, rawEntry] of entries.entries()) {
      const context = `${key}[${index}]`;
      if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
        throw new Error(`${context} must be an object`);
      }
      const entry = rawEntry as Record<string, unknown>;
      if (!Object.hasOwn(entry, 'value')) throw new Error(`${context}.value is required`);
      const constraints = entry.constraints;
      if (constraints !== undefined &&
        (constraints === null || typeof constraints !== 'object' || Array.isArray(constraints))) {
        throw new Error(`${context}.constraints must be an object`);
      }
      const constraintEntries = constraints === undefined ? [] : Object.entries(constraints);
      let namespaceName: string | undefined;
      if (constraintEntries.length === 0) {
        namespaceName = undefined;
      } else if (namespaceScoped && constraintEntries.length === 1 &&
        constraintEntries[0]![0] === 'namespace' && typeof constraintEntries[0]![1] === 'string' &&
        constraintEntries[0]![1].trim()) {
        namespaceName = constraintEntries[0]![1] as string;
      } else {
        throw new Error(`${context}.constraints contains a filter unsupported by ${key}`);
      }
      const scopeKey = namespaceName ?? '*';
      if (configuredScopes.has(scopeKey)) throw new Error(`${key} has more than one value for ${scopeKey}`);
      configuredScopes.add(scopeKey);
      const value = dynamicSettingValue(entry.value, field, `${context}.value`);
      if (value === true && removedWorkerVersioningApiSettings.has(key)) {
        enabledRemovedWorkerVersioningApiSettings.add(key);
      }
      if (namespaceName === undefined) {
        (defaults as Record<string, unknown>)[field] = value;
      } else {
        const overrides = namespaces.get(namespaceName) ?? {};
        (overrides as Record<string, unknown>)[field] = value;
        namespaces.set(namespaceName, overrides);
      }
    }
  }

  const callbackRequestTimeoutKey = 'callback.request.timeout';
  const callbackRequestTimeoutEntries = config[callbackRequestTimeoutKey];
  if (callbackRequestTimeoutEntries !== undefined) {
    if (!Array.isArray(callbackRequestTimeoutEntries)) {
      throw new Error(callbackRequestTimeoutKey + ' must contain a list of values');
    }
    const configuredScopes = new Set<string>();
    for (const [index, rawEntry] of callbackRequestTimeoutEntries.entries()) {
      const context = callbackRequestTimeoutKey + '[' + index + ']';
      if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
        throw new Error(context + ' must be an object');
      }
      const entry = rawEntry as Record<string, unknown>;
      if (!Object.hasOwn(entry, 'value')) throw new Error(context + '.value is required');
      const constraints = entry.constraints;
      if (constraints !== undefined &&
        (constraints === null || typeof constraints !== 'object' || Array.isArray(constraints))) {
        throw new Error(context + '.constraints must be an object');
      }
      let namespaceName: string | undefined;
      let destination: string | undefined;
      for (const [filter, value] of constraints === undefined ? [] : Object.entries(constraints)) {
        if (filter === 'namespace' && typeof value === 'string' && value.trim()) {
          namespaceName = value;
        } else if (filter === 'destination' && typeof value === 'string' && value.trim()) {
          destination = value.trim().toLowerCase();
        } else {
          throw new Error(context + '.constraints contains an unsupported filter');
        }
      }
      const timeoutMs = dynamicDurationMilliseconds(entry.value, context + '.value');
      if (timeoutMs <= 0) throw new Error(context + '.value must be a positive duration');
      const scopeKey = JSON.stringify([namespaceName ?? null, destination ?? null]);
      if (configuredScopes.has(scopeKey)) {
        throw new Error(callbackRequestTimeoutKey + ' has more than one value for ' + scopeKey);
      }
      configuredScopes.add(scopeKey);
      if (destination !== undefined) {
        callbackRequestTimeoutOverrides.push({
          ...(namespaceName === undefined ? {} : { namespace: namespaceName }),
          destination,
          timeoutMs,
        });
      } else if (namespaceName !== undefined) {
        const overrides = namespaces.get(namespaceName) ?? {};
        overrides.callbackRequestTimeoutMs = timeoutMs;
        namespaces.set(namespaceName, overrides);
      } else {
        defaults.callbackRequestTimeoutMs = timeoutMs;
      }
    }
  }

  const fairnessWeightLimitKey = 'matching.maxFairnessKeyWeightOverrides';
  const fairnessWeightLimitEntries = config[fairnessWeightLimitKey];
  if (fairnessWeightLimitEntries !== undefined) {
    if (!Array.isArray(fairnessWeightLimitEntries)) {
      throw new Error(`${fairnessWeightLimitKey} must contain a list of values`);
    }
    const configuredScopes = new Set<string>();
    for (const [index, rawEntry] of fairnessWeightLimitEntries.entries()) {
      const context = `${fairnessWeightLimitKey}[${index}]`;
      if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
        throw new Error(`${context} must be an object`);
      }
      const entry = rawEntry as Record<string, unknown>;
      if (!Object.hasOwn(entry, 'value')) throw new Error(`${context}.value is required`);
      const scope = parseTaskQueueDynamicConfigScope(entry.constraints, context, false);
      const scopeKey = JSON.stringify([scope.namespace ?? null, scope.taskQueueName ?? null, scope.taskQueueType ?? null]);
      if (configuredScopes.has(scopeKey)) {
        throw new Error(`${fairnessWeightLimitKey} has more than one value for its task queue scope`);
      }
      configuredScopes.add(scopeKey);
      const value = dynamicSettingValue(entry.value, 'maxFairnessWeightOverrideConfigLimit', `${context}.value`);
      fairnessWeightOverrideConfigLimits.push({
        value: Number(value),
        ...scope,
      });
    }
  }

  const fairnessEnabledKey = 'matching.enableFairness';
  const fairnessEnabledEntries = config[fairnessEnabledKey];
  if (fairnessEnabledEntries !== undefined) {
    if (!Array.isArray(fairnessEnabledEntries)) {
      throw new Error(`${fairnessEnabledKey} must contain a list of values`);
    }
    const configuredScopes = new Set<string>();
    for (const [index, rawEntry] of fairnessEnabledEntries.entries()) {
      const context = `${fairnessEnabledKey}[${index}]`;
      if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
        throw new Error(`${context} must be an object`);
      }
      const entry = rawEntry as Record<string, unknown>;
      if (typeof entry.value !== 'boolean') throw new Error(`${context}.value must be a boolean`);
      const scope = parseTaskQueueDynamicConfigScope(entry.constraints, context, true);
      const scopeKey = JSON.stringify([scope.namespace ?? null, scope.taskQueueName ?? null, scope.taskQueueType ?? null]);
      if (configuredScopes.has(scopeKey)) {
        throw new Error(`${fairnessEnabledKey} has more than one value for its task queue scope`);
      }
      configuredScopes.add(scopeKey);
      fairnessEnablementOverrides.push({ value: entry.value, ...scope });
    }
  }

  const fairnessPassDitherKey = 'matching.fairnessPassDither';
  const fairnessPassDitherEntries = config[fairnessPassDitherKey];
  if (fairnessPassDitherEntries !== undefined) {
    if (!Array.isArray(fairnessPassDitherEntries)) {
      throw new Error(`${fairnessPassDitherKey} must contain a list of values`);
    }
    const configuredScopes = new Set<string>();
    for (const [index, rawEntry] of fairnessPassDitherEntries.entries()) {
      const context = `${fairnessPassDitherKey}[${index}]`;
      if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
        throw new Error(`${context} must be an object`);
      }
      const entry = rawEntry as Record<string, unknown>;
      if (typeof entry.value !== 'boolean') throw new Error(`${context}.value must be a boolean`);
      const scope = parseTaskQueueDynamicConfigScope(entry.constraints, context, true);
      const scopeKey = JSON.stringify([scope.namespace ?? null, scope.taskQueueName ?? null, scope.taskQueueType ?? null]);
      if (configuredScopes.has(scopeKey)) {
        throw new Error(`${fairnessPassDitherKey} has more than one value for its task queue scope`);
      }
      configuredScopes.add(scopeKey);
      fairnessPassDitherOverrides.push({ value: entry.value, ...scope });
    }
  }

  const pollerScalingRatioKey = 'matching.pollerScalingTaskAddToDispatchRatio';
  const pollerScalingRatioEntries = config[pollerScalingRatioKey];
  if (pollerScalingRatioEntries !== undefined) {
    if (!Array.isArray(pollerScalingRatioEntries)) {
      throw new Error(`${pollerScalingRatioKey} must contain a list of values`);
    }
    const configuredScopes = new Set<string>();
    for (const [index, rawEntry] of pollerScalingRatioEntries.entries()) {
      const context = `${pollerScalingRatioKey}[${index}]`;
      if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
        throw new Error(`${context} must be an object`);
      }
      const entry = rawEntry as Record<string, unknown>;
      if (typeof entry.value !== 'number' || !Number.isFinite(entry.value) || entry.value < 0) {
        throw new Error(`${context}.value must be a finite non-negative number`);
      }
      const scope = parseTaskQueueDynamicConfigScope(entry.constraints, context, true);
      if (!scope.taskQueueName) throw new Error(`${context}.constraints.taskQueueName is required`);
      const scopeKey = JSON.stringify([scope.namespace ?? null, scope.taskQueueName, scope.taskQueueType ?? null]);
      if (configuredScopes.has(scopeKey)) {
        throw new Error(`${pollerScalingRatioKey} has more than one value for its task queue scope`);
      }
      configuredScopes.add(scopeKey);
      pollerScalingTaskAddToDispatchRatios.push({ value: entry.value, ...scope });
    }
  }

  const pollerScalingDecisionMetricsKey = 'matching.enablePollerScalingDecisionMetrics';
  const pollerScalingDecisionMetricsEntries = config[pollerScalingDecisionMetricsKey];
  if (pollerScalingDecisionMetricsEntries !== undefined) {
    if (!Array.isArray(pollerScalingDecisionMetricsEntries)) {
      throw new Error(`${pollerScalingDecisionMetricsKey} must contain a list of values`);
    }
    const configuredScopes = new Set<string>();
    for (const [index, rawEntry] of pollerScalingDecisionMetricsEntries.entries()) {
      const context = `${pollerScalingDecisionMetricsKey}[${index}]`;
      if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
        throw new Error(`${context} must be an object`);
      }
      const entry = rawEntry as Record<string, unknown>;
      if (typeof entry.value !== 'boolean') throw new Error(`${context}.value must be a boolean`);
      const scope = parseTaskQueueDynamicConfigScope(entry.constraints, context, true);
      const scopeKey = JSON.stringify([scope.namespace ?? null, scope.taskQueueName ?? null, scope.taskQueueType ?? null]);
      if (configuredScopes.has(scopeKey)) {
        throw new Error(`${pollerScalingDecisionMetricsKey} has more than one value for its task queue scope`);
      }
      configuredScopes.add(scopeKey);
      pollerScalingDecisionMetricsOverrides.push({ value: entry.value, ...scope });
    }
  }

  if (enabledRemovedWorkerVersioningApiSettings.size && !warnedForRemovedWorkerVersioningApiSettings) {
    console.warn(`Ignoring removed Worker Versioning API settings: ${[...enabledRemovedWorkerVersioningApiSettings].join(', ')}. ` +
      'Their RPCs return UNIMPLEMENTED; remove these entries from dynamic configuration.');
    warnedForRemovedWorkerVersioningApiSettings = true;
  }

  return {
    defaults,
    namespaces,
    callbackRequestTimeoutOverrides,
    fairnessWeightOverrideConfigLimits,
    fairnessEnablementOverrides,
    fairnessPassDitherOverrides,
    pollerScalingTaskAddToDispatchRatios,
    pollerScalingDecisionMetricsOverrides,
  };
}

function dynamicConfigPollIntervalFromEnvironment(environment: NodeJS.ProcessEnv = process.env): number {
  const raw = environment.TEMPORAL_DYNAMIC_CONFIG_POLL_INTERVAL_MS?.trim();
  if (!raw) return 60_000;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 5_000 || value > maximumFileWatchIntervalMs) {
    throw new Error(`TEMPORAL_DYNAMIC_CONFIG_POLL_INTERVAL_MS must be an integer between 5000 and ${maximumFileWatchIntervalMs}`);
  }
  return value;
}

function versionReactivationSignalsEnabledFromEnvironment(environment: NodeJS.ProcessEnv = process.env): boolean {
  const value = environment.TEMPORAL_ENABLE_VERSION_REACTIVATION_SIGNALS;
  if (value === undefined || value.trim() === '') return true;
  if (/^(true|1|yes)$/i.test(value.trim())) return true;
  if (/^(false|0|no)$/i.test(value.trim())) return false;
  throw new Error('TEMPORAL_ENABLE_VERSION_REACTIVATION_SIGNALS must be true or false');
}

export class WorkflowTaskCompletionPaginationConfigProvider {
  private dynamicConfig = emptyDynamicConfig;
  private dynamicConfigFile: string | undefined;
  private baseVersionReactivationSignalsEnabled: boolean | undefined;
  private readonly baseSettingsProvider: WorkflowTaskCompletionPaginationSettingsProvider;

  private readonly onFileChange = (current: Stats, previous: Stats): void => {
    if (current.mtimeMs === previous.mtimeMs && current.ctimeMs === previous.ctimeMs &&
      current.size === previous.size && current.ino === previous.ino) return;
    if (!this.dynamicConfigFile) return;
    try {
      this.loadFile(this.dynamicConfigFile);
    } catch (error) {
      console.error('Temporal dynamic configuration reload rejected; keeping the last valid settings', error);
    }
  };

  constructor(
    baseSettings: WorkflowTaskCompletionPaginationSettings = workflowTaskCompletionPaginationSettingsFromEnvironment(),
    rawJsonConfig = process.env.TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG,
  ) {
    this.baseSettingsProvider = workflowTaskCompletionPaginationSettingsProviderFromJson(rawJsonConfig, baseSettings);
  }

  settingsForNamespace(namespaceName: string): WorkflowTaskCompletionPaginationSettings {
    return {
      ...this.baseSettingsProvider(namespaceName),
      ...this.dynamicConfig.defaults,
      ...(this.dynamicConfig.namespaces.get(namespaceName) ?? {}),
    };
  }

  historyLimitsForNamespace(namespaceName: string): WorkflowHistoryLimits {
    const defaults = this.dynamicConfig.defaults;
    const namespaceOverrides = this.dynamicConfig.namespaces.get(namespaceName);
    return {
      ...defaultWorkflowHistoryLimits,
      ...(defaults?.sizeWarnBytes === undefined ? {} : { sizeWarnBytes: defaults.sizeWarnBytes }),
      ...(defaults?.sizeErrorBytes === undefined ? {} : { sizeErrorBytes: defaults.sizeErrorBytes }),
      ...(defaults?.sizeSuggestContinueAsNewBytes === undefined
        ? {} : { sizeSuggestContinueAsNewBytes: defaults.sizeSuggestContinueAsNewBytes }),
      ...(defaults?.countWarn === undefined ? {} : { countWarn: defaults.countWarn }),
      ...(defaults?.countError === undefined ? {} : { countError: defaults.countError }),
      ...(defaults?.countSuggestContinueAsNew === undefined
        ? {} : { countSuggestContinueAsNew: defaults.countSuggestContinueAsNew }),
      ...(namespaceOverrides?.sizeWarnBytes === undefined ? {} : { sizeWarnBytes: namespaceOverrides.sizeWarnBytes }),
      ...(namespaceOverrides?.sizeErrorBytes === undefined ? {} : { sizeErrorBytes: namespaceOverrides.sizeErrorBytes }),
      ...(namespaceOverrides?.sizeSuggestContinueAsNewBytes === undefined
        ? {} : { sizeSuggestContinueAsNewBytes: namespaceOverrides.sizeSuggestContinueAsNewBytes }),
      ...(namespaceOverrides?.countWarn === undefined ? {} : { countWarn: namespaceOverrides.countWarn }),
      ...(namespaceOverrides?.countError === undefined ? {} : { countError: namespaceOverrides.countError }),
      ...(namespaceOverrides?.countSuggestContinueAsNew === undefined
        ? {} : { countSuggestContinueAsNew: namespaceOverrides.countSuggestContinueAsNew }),
    };
  }

  workflowExecutionLimitsForNamespace(namespaceName: string): WorkflowExecutionLimits {
    const defaults = this.dynamicConfig.defaults;
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    return {
      maximumSignalsPerExecution: namespace?.maximumSignalsPerExecution ??
        defaults.maximumSignalsPerExecution ?? 10_000,
      blobSizeLimitWarnBytes: namespace?.blobSizeLimitWarnBytes ?? defaults.blobSizeLimitWarnBytes ?? 512 * 1024,
      blobSizeLimitErrorBytes: namespace?.blobSizeLimitErrorBytes ?? defaults.blobSizeLimitErrorBytes ?? 2 * 1024 * 1024,
      memoSizeLimitWarnBytes: namespace?.memoSizeLimitWarnBytes ?? defaults.memoSizeLimitWarnBytes ?? 2 * 1024,
      memoSizeLimitErrorBytes: namespace?.memoSizeLimitErrorBytes ?? defaults.memoSizeLimitErrorBytes ?? 2 * 1024 * 1024,
    };
  }

  numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute ??
      this.dynamicConfig.defaults.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute ?? 5;
  }

  workflowTaskRetryMaxIntervalMs(): number {
    return this.dynamicConfig.defaults.workflowTaskRetryMaxIntervalMs ?? defaultWorkflowTaskRetryMaxIntervalMs;
  }

  searchAttributeValidationLimitsForNamespace(namespaceName: string): SearchAttributeValidationLimits {
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    const defaults = this.dynamicConfig.defaults;
    return {
      numberOfKeys: namespace?.searchAttributesNumberOfKeysLimit ??
        defaults.searchAttributesNumberOfKeysLimit ?? 100,
      valueSizeBytes: namespace?.searchAttributesSizeOfValueLimit ??
        defaults.searchAttributesSizeOfValueLimit ?? 2 * 1024,
      totalSizeBytes: namespace?.searchAttributesTotalSizeLimit ??
        defaults.searchAttributesTotalSizeLimit ?? 40 * 1024,
    };
  }

  visibilityAllowListForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.visibilityAllowList ??
      this.dynamicConfig.defaults.visibilityAllowList ?? false;
  }

  maxAutoResetPointsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.historyMaxAutoResetPoints ??
      this.dynamicConfig.defaults.historyMaxAutoResetPoints ?? 20;
  }

  maxBadBinariesForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendMaxBadBinaries ??
      this.dynamicConfig.defaults.frontendMaxBadBinaries ?? 10;
  }

  frontendRps(): number {
    return this.dynamicConfig.defaults.frontendRps ?? 2400;
  }

  frontendGlobalRps(): number {
    return this.dynamicConfig.defaults.frontendGlobalRps ?? 0;
  }

  operatorRpsRatio(): number {
    return this.dynamicConfig.defaults.operatorRpsRatio ?? 0.2;
  }

  pollWaitForNamespaceRateLimitTokenForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.pollWaitForNamespaceRateLimitToken ??
      this.dynamicConfig.defaults.pollWaitForNamespaceRateLimitToken ?? false;
  }

  frontendNamespaceRpsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendNamespaceRps ??
      this.dynamicConfig.defaults.frontendNamespaceRps ?? 2400;
  }

  frontendGlobalNamespaceRpsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendGlobalNamespaceRps ??
      this.dynamicConfig.defaults.frontendGlobalNamespaceRps ?? 0;
  }

  frontendNamespaceBurstRatioForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendNamespaceBurstRatio ??
      this.dynamicConfig.defaults.frontendNamespaceBurstRatio ?? 2;
  }

  frontendNamespaceVisibilityRpsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendNamespaceVisibilityRps ??
      this.dynamicConfig.defaults.frontendNamespaceVisibilityRps ?? 10;
  }

  frontendGlobalNamespaceVisibilityRpsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendGlobalNamespaceVisibilityRps ??
      this.dynamicConfig.defaults.frontendGlobalNamespaceVisibilityRps ?? 0;
  }

  frontendNamespaceVisibilityBurstRatioForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendNamespaceVisibilityBurstRatio ??
      this.dynamicConfig.defaults.frontendNamespaceVisibilityBurstRatio ?? 1;
  }

  frontendNamespaceReplicationInducingApisRpsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendNamespaceReplicationInducingApisRps ??
      this.dynamicConfig.defaults.frontendNamespaceReplicationInducingApisRps ?? 1;
  }

  frontendGlobalNamespaceReplicationInducingApisRpsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendGlobalNamespaceReplicationInducingApisRps ??
      this.dynamicConfig.defaults.frontendGlobalNamespaceReplicationInducingApisRps ?? 10;
  }

  frontendNamespaceReplicationInducingApisBurstRatioForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendNamespaceReplicationInducingApisBurstRatio ??
      this.dynamicConfig.defaults.frontendNamespaceReplicationInducingApisBurstRatio ?? 10;
  }

  frontendNamespaceReplicationInducingApisHostRps(): number {
    return this.dynamicConfig.defaults.frontendNamespaceReplicationInducingApisHostRps ?? 20;
  }

  frontendGlobalNamespaceWorkerDeploymentReadRpsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendGlobalNamespaceWorkerDeploymentReadRps ??
      this.dynamicConfig.defaults.frontendGlobalNamespaceWorkerDeploymentReadRps ?? 50;
  }

  frontendGlobalNamespaceWorkerDeploymentReadBurstRatioForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendGlobalNamespaceWorkerDeploymentReadBurstRatio ??
      this.dynamicConfig.defaults.frontendGlobalNamespaceWorkerDeploymentReadBurstRatio ?? 10;
  }

  frontendNamespaceCountForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendNamespaceCount ??
      this.dynamicConfig.defaults.frontendNamespaceCount ?? 1200;
  }

  frontendGlobalNamespaceCountForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendGlobalNamespaceCount ??
      this.dynamicConfig.defaults.frontendGlobalNamespaceCount ?? 0;
  }

  frontendInternalPerNSNamespaceCountForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendInternalPerNSNamespaceCount ??
      this.dynamicConfig.defaults.frontendInternalPerNSNamespaceCount ?? 1200;
  }

  frontendGlobalInternalPerNSNamespaceCountForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendGlobalInternalPerNSNamespaceCount ??
      this.dynamicConfig.defaults.frontendGlobalInternalPerNSNamespaceCount ?? 0;
  }

  batcherRPSForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.batcherRPS ??
      this.dynamicConfig.defaults.batcherRPS ?? 50;
  }

  batcherConcurrencyForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.batcherConcurrency ??
      this.dynamicConfig.defaults.batcherConcurrency ?? 5;
  }

  maxFairnessWeightOverrideConfigLimitForTaskQueue(
    namespaceName: string,
    taskQueueName: string,
    taskQueueType: number,
  ): number {
    const scopes: Array<[string | undefined, string | undefined, number | undefined]> = [
      [namespaceName, taskQueueName, taskQueueType],
      [namespaceName, taskQueueName, undefined],
      [undefined, taskQueueName, undefined],
      [namespaceName, undefined, undefined],
      [undefined, undefined, undefined],
    ];
    for (const [namespace, queue, type] of scopes) {
      const override = this.dynamicConfig.fairnessWeightOverrideConfigLimits.find(value =>
        value.namespace === namespace && value.taskQueueName === queue && value.taskQueueType === type,
      );
      if (override) return override.value;
    }
    return 1_000;
  }

  fairnessEnabledForTaskQueue(namespaceName: string, taskQueueName: string, taskQueueType: number): boolean {
    const scopes: Array<[string | undefined, string | undefined, number | undefined]> = [
      [namespaceName, taskQueueName, taskQueueType],
      [namespaceName, taskQueueName, undefined],
      [undefined, taskQueueName, undefined],
      [namespaceName, undefined, undefined],
      [undefined, undefined, undefined],
    ];
    for (const [namespace, queue, type] of scopes) {
      const override = this.dynamicConfig.fairnessEnablementOverrides.find(value =>
        value.namespace === namespace && value.taskQueueName === queue && value.taskQueueType === type,
      );
      if (override) return override.value;
    }
    return false;
  }

  fairnessPassDitherForTaskQueue(namespaceName: string, taskQueueName: string, taskQueueType: number): boolean {
    const scopes: Array<[string | undefined, string | undefined, number | undefined]> = [
      [namespaceName, taskQueueName, taskQueueType],
      [namespaceName, taskQueueName, undefined],
      [undefined, taskQueueName, taskQueueType],
      [undefined, taskQueueName, undefined],
      [namespaceName, undefined, undefined],
      [undefined, undefined, undefined],
    ];
    for (const [namespace, queue, type] of scopes) {
      const override = this.dynamicConfig.fairnessPassDitherOverrides.find(value =>
        value.namespace === namespace && value.taskQueueName === queue && value.taskQueueType === type,
      );
      if (override) return override.value;
    }
    return false;
  }

  pollerScalingTaskAddToDispatchRatioForTaskQueue(
    namespaceName: string,
    taskQueueName: string,
    taskQueueType: number,
  ): number {
    const scopes: Array<[string | undefined, string | undefined, number | undefined]> = [
      [namespaceName, taskQueueName, taskQueueType],
      [namespaceName, taskQueueName, undefined],
      [undefined, taskQueueName, taskQueueType],
      [undefined, taskQueueName, undefined],
      [namespaceName, undefined, undefined],
      [undefined, undefined, undefined],
    ];
    for (const [namespace, queue, type] of scopes) {
      const override = this.dynamicConfig.pollerScalingTaskAddToDispatchRatios.find(value =>
        value.namespace === namespace && value.taskQueueName === queue && value.taskQueueType === type,
      );
      if (override) return override.value;
    }
    return 1.2;
  }

  pollerScalingDecisionMetricsEnabledForTaskQueue(
    namespaceName: string,
    taskQueueName: string,
    taskQueueType: number,
  ): boolean {
    const scopes: Array<[string | undefined, string | undefined, number | undefined]> = [
      [namespaceName, taskQueueName, taskQueueType],
      [namespaceName, taskQueueName, undefined],
      [undefined, taskQueueName, taskQueueType],
      [undefined, taskQueueName, undefined],
      [namespaceName, undefined, undefined],
      [undefined, undefined, undefined],
    ];
    for (const [namespace, queue, type] of scopes) {
      const override = this.dynamicConfig.pollerScalingDecisionMetricsOverrides.find(value =>
        value.namespace === namespace && value.taskQueueName === queue && value.taskQueueType === type,
      );
      if (override) return override.value;
    }
    return false;
  }

  pollerAutoscalingAutoEnrollForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.pollerAutoscalingAutoEnroll ??
      this.dynamicConfig.defaults.pollerAutoscalingAutoEnroll ?? false;
  }

  maxConcurrentBatchOperationForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.maxConcurrentBatchOperation ??
      this.dynamicConfig.defaults.maxConcurrentBatchOperation ?? 1;
  }

  maxConcurrentAdminBatchOperation(): number {
    return this.dynamicConfig.defaults.maxConcurrentAdminBatchOperation ?? 10;
  }

  maxExecutionCountBatchOperationForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.maxExecutionCountBatchOperation ??
      this.dynamicConfig.defaults.maxExecutionCountBatchOperation ?? 1000;
  }

  crossNamespaceCommandsEnabled(): boolean {
    return this.dynamicConfig.defaults.crossNamespaceCommandsEnabled ?? false;
  }

  standaloneActivitiesEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.standaloneActivitiesEnabled ??
      this.dynamicConfig.defaults.standaloneActivitiesEnabled ?? true;
  }

  standaloneActivityStartDelayEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.standaloneActivityStartDelayEnabled ??
      this.dynamicConfig.defaults.standaloneActivityStartDelayEnabled ?? true;
  }

  standaloneActivityOperatorCommandsEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.standaloneActivityOperatorCommandsEnabled ??
      this.dynamicConfig.defaults.standaloneActivityOperatorCommandsEnabled ?? false;
  }

  batchOperationsForStandaloneActivitiesEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.batchOperationsForStandaloneActivitiesEnabled ??
      this.dynamicConfig.defaults.batchOperationsForStandaloneActivitiesEnabled ?? false;
  }

  standaloneActivityCallbacksEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.standaloneActivityCallbacksEnabled ??
      this.dynamicConfig.defaults.standaloneActivityCallbacksEnabled ?? false;
  }

  callbackMaxPerExecutionForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.callbackMaxPerExecution ??
      this.dynamicConfig.defaults.callbackMaxPerExecution ?? 2_000;
  }

  callbackNexusHandlerSourceContextMaxSizeForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.callbackNexusHandlerSourceContextMaxSize ??
      this.dynamicConfig.defaults.callbackNexusHandlerSourceContextMaxSize ?? 1024 * 1024;
  }

  callbackAllowedAddressesForNamespace(namespaceName: string): CallbackAllowedAddressRule[] {
    const configured = this.dynamicConfig.namespaces.get(namespaceName)?.callbackAllowedAddresses ??
      this.dynamicConfig.defaults.callbackAllowedAddresses;
    return (configured ?? callbackAllowedAddressRulesFromEnvironment()).map(rule => ({ ...rule }));
  }

  callbackRequestTimeoutMsForDestination(namespaceName: string, destination: string | readonly string[]): number {
    const destinations = typeof destination === 'string' ? [destination] : destination;
    const findDestinationOverride = (namespace: string | undefined) => {
      for (const candidate of destinations) {
        const override = this.dynamicConfig.callbackRequestTimeoutOverrides.find(rule =>
          rule.namespace === namespace && rule.destination === candidate);
        if (override) return override;
      }
      return undefined;
    };
    const destinationOverride = findDestinationOverride(namespaceName) ?? findDestinationOverride(undefined);
    const configured = destinationOverride?.timeoutMs ??
      this.dynamicConfig.namespaces.get(namespaceName)?.callbackRequestTimeoutMs ??
      this.dynamicConfig.defaults.callbackRequestTimeoutMs;
    return normalizeCallbackRequestTimeoutMs(configured ?? callbackRequestTimeoutMsFromEnvironment());
  }

  callbackRequestTimeoutLeaseMsForNamespace(namespaceName: string): number {
    const namespaceOverrides = this.dynamicConfig.namespaces.get(namespaceName);
    const fallbackOrGlobal = this.dynamicConfig.defaults.callbackRequestTimeoutMs ??
      callbackRequestTimeoutMsFromEnvironment();
    const configuredValues = [
      namespaceOverrides?.callbackRequestTimeoutMs ?? fallbackOrGlobal,
      ...this.dynamicConfig.callbackRequestTimeoutOverrides
        .filter(rule => rule.namespace === undefined || rule.namespace === namespaceName)
        .map(rule => rule.timeoutMs),
    ];
    return Math.max(...configuredValues.map(normalizeCallbackRequestTimeoutMs));
  }

  callbackRetryDelayMs(previousAttempts: number): number {
    const initialInterval = this.dynamicConfig.defaults.callbackRetryPolicyInitialIntervalMs ??
      defaultCallbackRetryPolicyInitialIntervalMs;
    const maximumInterval = this.dynamicConfig.defaults.callbackRetryPolicyMaximumIntervalMs ??
      defaultCallbackRetryPolicyMaximumIntervalMs;
    const exponentialDelay = initialInterval * 2 ** Math.max(0, Math.floor(previousAttempts));
    if (!Number.isFinite(exponentialDelay)) return maximumInterval > 0 ? maximumInterval : Number.MAX_SAFE_INTEGER;
    return maximumInterval > 0 ? Math.min(maximumInterval, exponentialDelay) : exponentialDelay;
  }

  callbackUrlMaxLengthForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendCallbackURLMaxLength ??
      this.dynamicConfig.defaults.frontendCallbackURLMaxLength ?? 1_000;
  }

  callbackHeaderMaxSizeForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendCallbackHeaderMaxSize ??
      this.dynamicConfig.defaults.frontendCallbackHeaderMaxSize ?? 8 * 1024;
  }

  linkMaxSizeForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendLinkMaxSize ??
      this.dynamicConfig.defaults.frontendLinkMaxSize ?? 4_000;
  }

  maxLinksPerRequestForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.frontendMaxLinksPerRequest ??
      this.dynamicConfig.defaults.frontendMaxLinksPerRequest ?? 10;
  }

  nexusOperationMaxServiceNameLengthForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.nexusOperationMaxServiceNameLength ??
      this.dynamicConfig.defaults.nexusOperationMaxServiceNameLength ?? 1_000;
  }

  nexusOperationMaxOperationNameLengthForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.nexusOperationMaxOperationNameLength ??
      this.dynamicConfig.defaults.nexusOperationMaxOperationNameLength ?? 1_000;
  }

  standaloneActivityEnabledCallbackKindsForNamespace(namespaceName: string): CompletionCallbackKind[] {
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    const defaults = this.dynamicConfig.defaults;
    return [...(namespace?.standaloneActivityEnabledCallbackKinds ??
      defaults.standaloneActivityEnabledCallbackKinds ?? ['nexus'])];
  }

  standaloneNexusOperationsEnabledForNamespace(namespaceName: string): boolean {
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    const defaults = this.dynamicConfig.defaults;
    return (namespace?.historyChasmEnabled ?? defaults.historyChasmEnabled ?? true) &&
      (namespace?.standaloneNexusOperationsEnabled ?? defaults.standaloneNexusOperationsEnabled ?? true);
  }

  standaloneNexusOperationEnabledCallbackKindsForNamespace(
    namespaceName: string,
  ): CompletionCallbackKind[] {
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    const defaults = this.dynamicConfig.defaults;
    return [...(namespace?.standaloneNexusOperationEnabledCallbackKinds ??
      defaults.standaloneNexusOperationEnabledCallbackKinds ?? [])];
  }

  workflowEnabledCallbackKindsForNamespace(namespaceName: string): CompletionCallbackKind[] {
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    const defaults = this.dynamicConfig.defaults;
    return [...(namespace?.workflowEnabledCallbackKinds ?? defaults.workflowEnabledCallbackKinds ?? ['nexus'])];
  }

  batchOperationsForStandaloneNexusOperationsEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.batchOperationsForStandaloneNexusOperationsEnabled ??
      this.dynamicConfig.defaults.batchOperationsForStandaloneNexusOperationsEnabled ?? false;
  }

  workflowRulesApisEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workflowRulesApisEnabled ??
      this.dynamicConfig.defaults.workflowRulesApisEnabled ?? false;
  }

  maxWorkflowRulesPerNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.maxWorkflowRulesPerNamespace ??
      this.dynamicConfig.defaults.maxWorkflowRulesPerNamespace ?? 10;
  }

  workflowHeartbeatNotificationRolloutPercentForNamespace(namespaceName: string): number {
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    const defaults = this.dynamicConfig.defaults;
    return namespace?.workflowHeartbeatNotificationRolloutPercent ??
      defaults.workflowHeartbeatNotificationRolloutPercent ?? 0;
  }

  workflowHeartbeatNotificationDispatchTimeoutMsForNamespace(namespaceName: string): number {
    const namespace = this.dynamicConfig.namespaces.get(namespaceName);
    const defaults = this.dynamicConfig.defaults;
    return namespace?.workflowHeartbeatNotificationDispatchTimeoutMs ??
      defaults.workflowHeartbeatNotificationDispatchTimeoutMs ?? 1_500;
  }

  workflowPauseEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workflowPauseEnabled ??
      this.dynamicConfig.defaults.workflowPauseEnabled ?? false;
  }

  workerVersioningWorkflowApisEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workerVersioningWorkflowApisEnabled ??
      this.dynamicConfig.defaults.workerVersioningWorkflowApisEnabled ?? true;
  }

  workerVersioningDataApisEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workerVersioningDataApisEnabled ??
      this.dynamicConfig.defaults.workerVersioningDataApisEnabled ?? false;
  }

  workerVersioningRuleApisEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workerVersioningRuleApisEnabled ??
      this.dynamicConfig.defaults.workerVersioningRuleApisEnabled ?? false;
  }

  workerBuildIdSizeLimit(): number {
    return Math.min(this.dynamicConfig.defaults.workerBuildIdSizeLimit ?? 255, maxWorkerBuildIdLengthBytes);
  }

  versionCompatibleSetLimitPerQueueForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.versionCompatibleSetLimitPerQueue ??
      this.dynamicConfig.defaults.versionCompatibleSetLimitPerQueue ?? 10;
  }

  versionBuildIdLimitPerQueueForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.versionBuildIdLimitPerQueue ??
      this.dynamicConfig.defaults.versionBuildIdLimitPerQueue ?? 100;
  }

  taskQueuesPerBuildIdLimitForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.taskQueuesPerBuildIdLimit ??
      this.dynamicConfig.defaults.taskQueuesPerBuildIdLimit ?? 20;
  }

  assignmentRuleLimitPerQueueForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.assignmentRuleLimitPerQueue ??
      this.dynamicConfig.defaults.assignmentRuleLimitPerQueue ?? 100;
  }

  redirectRuleLimitPerQueueForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.redirectRuleLimitPerQueue ??
      this.dynamicConfig.defaults.redirectRuleLimitPerQueue ?? 500;
  }

  redirectRuleMaxUpstreamBuildIdsPerQueueForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.redirectRuleMaxUpstreamBuildIdsPerQueue ??
      this.dynamicConfig.defaults.redirectRuleMaxUpstreamBuildIdsPerQueue ?? 50;
  }

  reachabilityQueryBuildIdLimit(): number {
    return this.dynamicConfig.defaults.reachabilityQueryBuildIdLimit ?? 5;
  }

  reachabilityTaskQueueScanLimit(): number {
    return this.dynamicConfig.defaults.reachabilityTaskQueueScanLimit ?? 20;
  }

  activityEagerExecutionEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.activityEagerExecutionEnabled ??
      this.dynamicConfig.defaults.activityEagerExecutionEnabled ?? true;
  }

  cancelActivityWorkerCommandEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.cancelActivityWorkerCommandEnabled ??
      this.dynamicConfig.defaults.cancelActivityWorkerCommandEnabled ?? false;
  }

  eagerWorkflowStartEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.eagerWorkflowStartEnabled ??
      this.dynamicConfig.defaults.eagerWorkflowStartEnabled ?? true;
  }

  workerControllerEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workerControllerEnabled ??
      this.dynamicConfig.defaults.workerControllerEnabled ?? false;
  }

  workerControllerMaxInstancesForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workerControllerMaxInstances ??
      this.dynamicConfig.defaults.workerControllerMaxInstances ?? 100;
  }

  workerControllerEnabledComputeProvidersForNamespace(namespaceName: string): string[] {
    return [
      ...(this.dynamicConfig.namespaces.get(namespaceName)?.workerControllerEnabledComputeProviders ??
        this.dynamicConfig.defaults.workerControllerEnabledComputeProviders ?? []),
    ];
  }

  workerControllerEnabledScalingAlgorithms(): string[] {
    return [...(this.dynamicConfig.defaults.workerControllerEnabledScalingAlgorithms ?? [])];
  }

  workerControllerAwsRequireRoleAndExternalId(): boolean {
    return this.dynamicConfig.defaults.workerControllerAwsRequireRoleAndExternalId ?? true;
  }

  workflowTimeSkippingEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workflowTimeSkippingEnabled ??
      this.dynamicConfig.defaults.workflowTimeSkippingEnabled ?? false;
  }

  workflowTimeSkippingMaxSessionSkipCountForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workflowTimeSkippingMaxSessionSkipCount ??
      this.dynamicConfig.defaults.workflowTimeSkippingMaxSessionSkipCount ?? 100;
  }

  chasmSchedulerTimeSkippingEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.chasmSchedulerTimeSkippingEnabled ??
      this.dynamicConfig.defaults.chasmSchedulerTimeSkippingEnabled ?? false;
  }

  versionReactivationSignalsEnabled(): boolean {
    return this.dynamicConfig.defaults.versionReactivationSignalsEnabled ??
      (this.baseVersionReactivationSignalsEnabled ??=
        versionReactivationSignalsEnabledFromEnvironment());
  }

  versionDrainageVisibilityGracePeriodMsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.versionDrainageVisibilityGracePeriodMs ??
      this.dynamicConfig.defaults.versionDrainageVisibilityGracePeriodMs ?? 3 * 60_000;
  }

  versionDrainageRefreshIntervalMsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.versionDrainageRefreshIntervalMs ??
      this.dynamicConfig.defaults.versionDrainageRefreshIntervalMs ?? 3 * 60_000;
  }

  workerRegistryEntryTTL(): number {
    return this.dynamicConfig.defaults.workerRegistryEntryTtlMs ?? 5 * 60_000;
  }

  automaticActivityReschedulingEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.automaticActivityReschedulingEnabled ??
      this.dynamicConfig.defaults.automaticActivityReschedulingEnabled ?? true;
  }

  workerHeartbeatLeaseTimeoutMsForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workerHeartbeatLeaseTimeoutMs ??
      this.dynamicConfig.defaults.workerHeartbeatLeaseTimeoutMs ?? 30_000;
  }

  routingInfoCacheTTL(): number {
    return this.dynamicConfig.defaults.routingInfoCacheTTL ?? 1_000;
  }

  routingInfoCacheMaxSize(): number {
    return this.dynamicConfig.defaults.routingInfoCacheMaxSize ?? 10_000;
  }

  workflowIdReuseMinimalIntervalForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workflowIdReuseMinimalIntervalMs ??
      this.dynamicConfig.defaults.workflowIdReuseMinimalIntervalMs ?? 1_000;
  }

  workflowIdReuseStartTimeValidationEnabledForNamespace(namespaceName: string): boolean {
    return this.dynamicConfig.namespaces.get(namespaceName)?.workflowIdReuseStartTimeValidationEnabled ??
      this.dynamicConfig.defaults.workflowIdReuseStartTimeValidationEnabled ?? false;
  }

  businessIdReuseRateForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.businessIdReuseRate ??
      this.dynamicConfig.defaults.businessIdReuseRate ?? 0;
  }

  businessIdReuseBurstRatioForNamespace(namespaceName: string): number {
    return this.dynamicConfig.namespaces.get(namespaceName)?.businessIdReuseBurstRatio ??
      this.dynamicConfig.defaults.businessIdReuseBurstRatio ?? 1;
  }

  businessIdReuseLimiterCacheSize(): number {
    return this.dynamicConfig.defaults.businessIdReuseLimiterCacheSize ?? 10_000;
  }

  businessIdReuseLimiterCacheTTL(): number {
    return this.dynamicConfig.defaults.businessIdReuseLimiterCacheTTL ?? 60_000;
  }

  scheduleSpecMaxIterations(): number {
    return this.dynamicConfig.defaults.scheduleSpecMaxIterations ?? defaultScheduleSpecMaxIterations;
  }

  watch(filePath: string, pollIntervalMs = dynamicConfigPollIntervalFromEnvironment()): void {
    if (this.dynamicConfigFile) throw new Error('Temporal dynamic configuration file is already being watched');
    if (!Number.isSafeInteger(pollIntervalMs) || pollIntervalMs < 5_000 || pollIntervalMs > maximumFileWatchIntervalMs) {
      throw new Error(`Temporal dynamic configuration poll interval must be between 5000 and ${maximumFileWatchIntervalMs} milliseconds`);
    }
    const resolvedPath = resolve(filePath);
    this.loadFile(resolvedPath);
    this.dynamicConfigFile = resolvedPath;
    try {
      watchFile(resolvedPath, { interval: pollIntervalMs, persistent: false }, this.onFileChange);
    } catch (error) {
      unwatchFile(resolvedPath, this.onFileChange);
      this.dynamicConfigFile = undefined;
      throw error;
    }
  }

  close(): void {
    if (!this.dynamicConfigFile) return;
    unwatchFile(this.dynamicConfigFile, this.onFileChange);
    this.dynamicConfigFile = undefined;
  }

  private loadFile(filePath: string): void {
    const contents = readFileSync(filePath, 'utf8');
    this.dynamicConfig = parseTemporalDynamicConfig(contents);
  }
}

export class WorkflowTaskCompletionPagination {
  private readonly buffersByToken = new Map<string, BufferedTaskCompletion>();
  private readonly tokenByWorkflowTask = new Map<string, string>();
  private readonly namespaceBytes = new Map<string, number>();
  private totalBytes = 0;
  private cleanupTimer: ReturnType<typeof setInterval> | undefined;

  constructor(
    readonly settings = workflowTaskCompletionPaginationSettingsFromEnvironment(),
    private readonly settingsProvider = workflowTaskCompletionPaginationSettingsProviderFromJson(
      process.env.TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG,
      settings,
    ),
  ) {}

  settingsForNamespace(namespaceName: string): WorkflowTaskCompletionPaginationSettings {
    return this.settingsProvider(namespaceName);
  }

  validatePageRequest(request: WorkflowTaskCompletionPageRequest): void {
    const pageNumber = Number(request.pageNumber ?? 0);
    if (!Number.isSafeInteger(pageNumber) || pageNumber < 0) {
      throw new WorkflowTaskCompletionInvalidPageError(
        'workflow task completion pagination page number must be a non-negative integer',
      );
    }
    const minimumPageCount = pageNumber + (request.intermediatePage ? 2 : 1);
    if (minimumPageCount > maximumWorkflowTaskCompletionPages) {
      throw new WorkflowTaskCompletionInvalidPageError(
        `workflow task completion pagination supports at most ${maximumWorkflowTaskCompletionPages} pages`,
      );
    }
    if (request.intermediatePage && (!Array.isArray(request.commands) || request.commands.length === 0)) {
      throw new WorkflowTaskCompletionInvalidPageError('intermediate workflow task page must carry at least one command');
    }
    if (request.commands !== undefined && !Array.isArray(request.commands)) {
      throw new WorkflowTaskCompletionInvalidPageError('workflow task completion commands must be a list');
    }
  }

  appendIntermediatePage(
    task: LeasedTask,
    request: WorkflowTaskCompletionPageRequest,
    namespaceSettings = this.settings,
  ): void {
    if (!request.intermediatePage) {
      throw new Error('appendIntermediatePage requires an intermediate page');
    }
    this.validatePageRequest(request);
    this.removeExpiredBuffers(Date.now());

    const token = task.taskToken;
    const taskKey = this.workflowTaskKey(task);
    const previousToken = this.tokenByWorkflowTask.get(taskKey);
    if (previousToken && previousToken !== token) this.clearByToken(previousToken);

    const previous = this.buffersByToken.get(token);
    if (previous?.state === 'detached') {
      throw new WorkflowTaskCompletionBufferLostError(
        'workflow task completion buffer is already being committed',
      );
    }
    const buffer = previous ?? this.newBuffer(task);
    const settings = namespaceSettings;
    const pageNumber = Number(request.pageNumber ?? 0);
    if (buffer.pages.has(pageNumber)) return;

    const pageBytes = temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode({
      commands: request.commands ?? [],
    }).len;
    if (settings.workflowSizeLimitBytes > 0 &&
      buffer.totalSizeBytes + pageBytes > settings.workflowSizeLimitBytes) {
      this.clearByToken(token);
      throw new WorkflowTaskCompletionBufferSizeExceededError();
    }

    const isNewPagination = previous === undefined;
    if (!this.canReserve(buffer.namespaceId, pageBytes, isNewPagination, settings)) {
      this.clearByToken(token);
      const message = isNewPagination
        ? 'workflow task completion buffer memory limit for new paginations reached'
        : `workflow task completion buffer memory limit reached while buffering page ${pageNumber}`;
      throw new WorkflowTaskCompletionBufferLostError(message);
    }

    if (!previous) {
      this.buffersByToken.set(token, buffer);
      this.tokenByWorkflowTask.set(taskKey, token);
      this.ensureCleanupTimer();
    }
    buffer.pages.set(pageNumber, request.commands ?? []);
    buffer.totalSizeBytes += pageBytes;
    this.totalBytes += pageBytes;
    this.namespaceBytes.set(buffer.namespaceId, (this.namespaceBytes.get(buffer.namespaceId) ?? 0) + pageBytes);
  }

  mergeFinalPage(task: LeasedTask, request: WorkflowTaskCompletionPageRequest): MergedWorkflowTaskCompletionPages {
    if (request.intermediatePage) throw new Error('mergeFinalPage requires a final page');
    this.validatePageRequest(request);
    if (Number(request.pageNumber ?? 0) < 1) {
      throw new WorkflowTaskCompletionInvalidPageError('a paginated final page must have a positive page number');
    }
    this.removeExpiredBuffers(Date.now());

    const buffer = this.buffersByToken.get(task.taskToken);
    if (!buffer || buffer.state !== 'buffered' || buffer.attempt !== task.attempt ||
      buffer.scheduledEventId !== task.scheduledEventId) {
      throw new WorkflowTaskCompletionBufferLostError(
        `workflow task completion buffer lost for scheduled event ${task.scheduledEventId} attempt ${task.attempt}`,
      );
    }

    const finalPageNumber = Number(request.pageNumber);
    const commands: Command[] = [];
    for (let pageNumber = 0; pageNumber < finalPageNumber; pageNumber++) {
      const page = buffer.pages.get(pageNumber);
      if (!page) {
        this.releaseBuffer(buffer);
        throw new WorkflowTaskCompletionBufferLostError(
          `workflow task completion buffer missing page ${pageNumber} of ${finalPageNumber}`,
        );
      }
      for (const command of page) commands.push(command);
    }

    buffer.state = 'detached';
    this.tokenByWorkflowTask.delete(this.workflowTaskKey(task));
    return {
      commands,
      release: () => this.releaseBuffer(buffer),
    };
  }

  clearByToken(taskToken: string): void {
    const buffer = this.buffersByToken.get(taskToken);
    if (buffer?.state === 'buffered') this.releaseBuffer(buffer);
  }

  hasBuffer(taskToken: string): boolean {
    return this.buffersByToken.has(taskToken);
  }

  clearWorkflowTask(task: Pick<LeasedTask,
    'namespaceId' | 'workflowId' | 'runId' | 'scheduledEventId' | 'attempt'>): void {
    const token = this.tokenByWorkflowTask.get(this.workflowTaskKey(task));
    const buffer = token ? this.buffersByToken.get(token) : undefined;
    if (buffer?.attempt === task.attempt) this.clearByToken(token!);
  }

  clearWorkflow(namespaceId: string, workflowId: string, runId: string): void {
    for (const buffer of this.buffersByToken.values()) {
      if (buffer.namespaceId === namespaceId && buffer.workflowId === workflowId && buffer.runId === runId &&
        buffer.state === 'buffered') {
        this.releaseBuffer(buffer);
      }
    }
  }

  private canReserve(
    namespaceId: string,
    bytes: number,
    isNewPagination: boolean,
    settings: WorkflowTaskCompletionPaginationSettings,
  ): boolean {
    const totalLimit = settings.totalSizeLimitBytes;
    if (totalLimit === 0) return true;

    const admissionRatio = isNewPagination ? settings.newPaginationRatio : 1;
    const processLimit = Math.ceil(totalLimit * admissionRatio);
    const namespaceLimit = Math.ceil(totalLimit * settings.namespaceRatio * admissionRatio);
    if (this.totalBytes + bytes > processLimit) return false;
    return (this.namespaceBytes.get(namespaceId) ?? 0) + bytes <= namespaceLimit;
  }

  private newBuffer(task: LeasedTask): BufferedTaskCompletion {
    return {
      taskToken: task.taskToken,
      namespaceId: task.namespaceId,
      workflowId: task.workflowId,
      runId: task.runId,
      scheduledEventId: task.scheduledEventId,
      attempt: task.attempt,
      expiresAt: task.leaseUntil || Date.now() + 60_000,
      pages: new Map(),
      totalSizeBytes: 0,
      state: 'buffered',
    };
  }

  private workflowTaskKey(task: Pick<LeasedTask,
    'namespaceId' | 'workflowId' | 'runId' | 'scheduledEventId'>): string {
    return JSON.stringify([task.namespaceId, task.workflowId, task.runId, task.scheduledEventId]);
  }

  private removeExpiredBuffers(now: number): void {
    for (const buffer of this.buffersByToken.values()) {
      if (buffer.state === 'buffered' && buffer.expiresAt <= now) this.releaseBuffer(buffer);
    }
  }

  private ensureCleanupTimer(): void {
    if (this.cleanupTimer) return;
    this.cleanupTimer = setInterval(() => this.removeExpiredBuffers(Date.now()), paginationBufferSweepIntervalMs);
    this.cleanupTimer.unref();
  }

  private releaseBuffer(buffer: BufferedTaskCompletion): void {
    if (this.buffersByToken.get(buffer.taskToken) !== buffer) return;
    this.buffersByToken.delete(buffer.taskToken);
    const taskKey = this.workflowTaskKey(buffer);
    if (this.tokenByWorkflowTask.get(taskKey) === buffer.taskToken) this.tokenByWorkflowTask.delete(taskKey);
    this.totalBytes = Math.max(0, this.totalBytes - buffer.totalSizeBytes);
    const namespaceBytes = Math.max(0, (this.namespaceBytes.get(buffer.namespaceId) ?? 0) - buffer.totalSizeBytes);
    if (namespaceBytes === 0) this.namespaceBytes.delete(buffer.namespaceId);
    else this.namespaceBytes.set(buffer.namespaceId, namespaceBytes);
    if (this.buffersByToken.size === 0 && this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
      this.cleanupTimer = undefined;
    }
  }
}
