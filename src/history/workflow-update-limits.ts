export interface WorkflowUpdateLimits {
  maxInFlightUpdates: number;
  maxInFlightUpdatePayloads: number;
  maxTotalUpdates: number;
  maxTotalUpdatesSuggestContinueAsNewThreshold: number;
}

export type WorkflowUpdateLimitOverrides = Partial<WorkflowUpdateLimits>;
export type WorkflowUpdateLimitProvider = (namespaceName: string) => WorkflowUpdateLimits;

export const defaultWorkflowUpdateLimits: Readonly<WorkflowUpdateLimits> = Object.freeze({
  maxInFlightUpdates: 10,
  maxInFlightUpdatePayloads: 20 * 1024 * 1024,
  maxTotalUpdates: 2_000,
  maxTotalUpdatesSuggestContinueAsNewThreshold: 0.9,
});

const limitFields = new Set<keyof WorkflowUpdateLimits>([
  'maxInFlightUpdates',
  'maxInFlightUpdatePayloads',
  'maxTotalUpdates',
  'maxTotalUpdatesSuggestContinueAsNewThreshold',
]);

function parseOverrides(value: unknown, context: string): WorkflowUpdateLimitOverrides {
  if (value === undefined) return {};
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error(`${context} must be a JSON object`);
  }

  const overrides: WorkflowUpdateLimitOverrides = {};
  for (const [key, setting] of Object.entries(value)) {
    if (!limitFields.has(key as keyof WorkflowUpdateLimits)) {
      throw new Error(`${context} contains unknown setting ${key}`);
    }
    if (key === 'maxTotalUpdatesSuggestContinueAsNewThreshold') {
      const threshold = setting;
      if (typeof threshold !== 'number') {
        throw new Error(`${context}.${key} must be a number between 0 and 1`);
      }
      if (!Number.isFinite(threshold) || threshold < 0 || threshold > 1) {
        throw new Error(`${context}.${key} must be between 0 and 1`);
      }
      overrides[key] = threshold;
      continue;
    }
    const limit = setting;
    if (typeof limit !== 'number') {
      throw new Error(`${context}.${key} must be a non-negative safe integer`);
    }
    if (!Number.isSafeInteger(limit) || limit < 0) {
      throw new Error(`${context}.${key} must be a non-negative safe integer`);
    }
    overrides[key as 'maxInFlightUpdates' | 'maxInFlightUpdatePayloads' | 'maxTotalUpdates'] = limit;
  }
  return overrides;
}

export function workflowUpdateLimitProviderFromJson(rawConfig: string | undefined): WorkflowUpdateLimitProvider {
  if (!rawConfig?.trim()) return () => ({ ...defaultWorkflowUpdateLimits });

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawConfig);
  } catch (error) {
    throw new Error('TEMPORAL_WORKFLOW_UPDATE_LIMITS must contain valid JSON', { cause: error });
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('TEMPORAL_WORKFLOW_UPDATE_LIMITS must be a JSON object');
  }

  const config = parsed as Record<string, unknown>;
  for (const key of Object.keys(config)) {
    if (key !== 'defaults' && key !== 'namespaces') {
      throw new Error(`TEMPORAL_WORKFLOW_UPDATE_LIMITS contains unknown section ${key}`);
    }
  }
  const defaults = {
    ...defaultWorkflowUpdateLimits,
    ...parseOverrides(config.defaults, 'TEMPORAL_WORKFLOW_UPDATE_LIMITS.defaults'),
  };
  const namespaceOverrides = new Map<string, WorkflowUpdateLimitOverrides>();
  if (config.namespaces !== undefined) {
    if (config.namespaces === null || typeof config.namespaces !== 'object' || Array.isArray(config.namespaces)) {
      throw new Error('TEMPORAL_WORKFLOW_UPDATE_LIMITS.namespaces must be a JSON object');
    }
    for (const [namespaceName, overrides] of Object.entries(config.namespaces)) {
      if (!namespaceName.trim()) throw new Error('TEMPORAL_WORKFLOW_UPDATE_LIMITS namespace names must not be empty');
      namespaceOverrides.set(namespaceName, parseOverrides(
        overrides,
        `TEMPORAL_WORKFLOW_UPDATE_LIMITS.namespaces.${namespaceName}`,
      ));
    }
  }

  return namespaceName => ({ ...defaults, ...(namespaceOverrides.get(namespaceName) ?? {}) });
}
