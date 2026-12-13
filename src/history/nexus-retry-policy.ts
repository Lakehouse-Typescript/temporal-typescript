import { readFileSync, unwatchFile, watchFile, type Stats } from 'node:fs';
import { resolve } from 'node:path';

export interface NexusRetryPolicy {
  initialIntervalMs: number;
  maximumIntervalMs: number;
}

export const defaultNexusRetryPolicy: Readonly<NexusRetryPolicy> = Object.freeze({
  initialIntervalMs: 1_000,
  maximumIntervalMs: 60 * 60 * 1_000,
});

function positiveInteger(value: unknown, field: string, fallback?: number): number {
  const parsed = value === undefined ? fallback : value;
  if (typeof parsed !== 'number' || !Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`${field} must be a positive safe integer`);
  }
  return parsed;
}

function validatePolicy(policy: NexusRetryPolicy, context: string): NexusRetryPolicy {
  const initialIntervalMs = positiveInteger(policy.initialIntervalMs, `${context}.initialIntervalMs`);
  const maximumIntervalMs = positiveInteger(policy.maximumIntervalMs, `${context}.maximumIntervalMs`);
  if (maximumIntervalMs < initialIntervalMs) {
    throw new Error(`${context}.maximumIntervalMs must be greater than or equal to initialIntervalMs`);
  }
  return { initialIntervalMs, maximumIntervalMs };
}

export function nexusRetryPolicyFromEnvironment(environment: NodeJS.ProcessEnv = process.env): NexusRetryPolicy {
  const initialIntervalMs = positiveInteger(
    environment.TEMPORAL_NEXUS_RETRY_INITIAL_INTERVAL_MS === undefined
      ? undefined
      : Number(environment.TEMPORAL_NEXUS_RETRY_INITIAL_INTERVAL_MS),
    'TEMPORAL_NEXUS_RETRY_INITIAL_INTERVAL_MS',
    defaultNexusRetryPolicy.initialIntervalMs,
  );
  const maximumIntervalMs = positiveInteger(
    environment.TEMPORAL_NEXUS_RETRY_MAX_INTERVAL_MS === undefined
      ? undefined
      : Number(environment.TEMPORAL_NEXUS_RETRY_MAX_INTERVAL_MS),
    'TEMPORAL_NEXUS_RETRY_MAX_INTERVAL_MS',
    defaultNexusRetryPolicy.maximumIntervalMs,
  );
  return validatePolicy({ initialIntervalMs, maximumIntervalMs }, 'Nexus retry policy');
}

function nexusRetryPolicyFromJson(value: unknown, fallback: NexusRetryPolicy): NexusRetryPolicy {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('Nexus retry policy file must contain a JSON object');
  }
  const config = value as Record<string, unknown>;
  for (const key of Object.keys(config)) {
    if (key !== 'initialIntervalMs' && key !== 'maximumIntervalMs') {
      throw new Error(`Nexus retry policy file contains unknown setting ${key}`);
    }
  }
  return validatePolicy({
    initialIntervalMs: positiveInteger(config.initialIntervalMs, 'initialIntervalMs', fallback.initialIntervalMs),
    maximumIntervalMs: positiveInteger(config.maximumIntervalMs, 'maximumIntervalMs', fallback.maximumIntervalMs),
  }, 'Nexus retry policy');
}

export class NexusRetryPolicyProvider {
  private policy: Readonly<NexusRetryPolicy>;
  private readonly basePolicy: Readonly<NexusRetryPolicy>;
  private policyFile: string | undefined;

  private readonly onFileChange = (current: Stats, previous: Stats): void => {
    if (current.mtimeMs === previous.mtimeMs && current.ctimeMs === previous.ctimeMs &&
      current.size === previous.size && current.ino === previous.ino) return;
    if (!this.policyFile) return;
    try {
      this.loadFile(this.policyFile);
    } catch (error) {
      console.error('Nexus retry policy reload rejected; keeping the last valid policy', error);
    }
  };

  constructor(initialPolicy: NexusRetryPolicy = nexusRetryPolicyFromEnvironment()) {
    this.basePolicy = Object.freeze(validatePolicy(initialPolicy, 'Nexus retry policy'));
    this.policy = this.basePolicy;
  }

  get(): NexusRetryPolicy {
    return { ...this.policy };
  }

  watch(filePath: string): void {
    if (this.policyFile) throw new Error('Nexus retry policy file is already being watched');
    const resolvedPath = resolve(filePath);
    this.loadFile(resolvedPath);
    this.policyFile = resolvedPath;
    watchFile(resolvedPath, { interval: 1_000, persistent: false }, this.onFileChange);
  }

  close(): void {
    if (!this.policyFile) return;
    unwatchFile(this.policyFile, this.onFileChange);
    this.policyFile = undefined;
  }

  private loadFile(filePath: string): void {
    const parsed = JSON.parse(readFileSync(filePath, 'utf8')) as unknown;
    this.policy = Object.freeze(nexusRetryPolicyFromJson(parsed, this.basePolicy as NexusRetryPolicy));
  }
}
