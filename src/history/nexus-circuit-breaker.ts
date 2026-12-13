import { readFileSync, unwatchFile, watchFile, type Stats } from 'node:fs';
import { resolve } from 'node:path';

export interface NexusCircuitBreakerSettings {
  failureThreshold: number;
  openIntervalMs: number;
}

export const defaultNexusCircuitBreakerSettings: Readonly<NexusCircuitBreakerSettings> = Object.freeze({
  failureThreshold: 5,
  openIntervalMs: 60_000,
});

function positiveInteger(value: unknown, field: string, fallback?: number): number {
  const parsed = value === undefined ? fallback : value;
  if (typeof parsed !== 'number' || !Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`${field} must be a positive safe integer`);
  }
  return parsed;
}

function validateSettings(settings: NexusCircuitBreakerSettings, context: string): NexusCircuitBreakerSettings {
  return {
    failureThreshold: positiveInteger(settings.failureThreshold, `${context}.failureThreshold`),
    openIntervalMs: positiveInteger(settings.openIntervalMs, `${context}.openIntervalMs`),
  };
}

export function nexusCircuitBreakerSettingsFromEnvironment(
  environment: NodeJS.ProcessEnv = process.env,
): NexusCircuitBreakerSettings {
  return validateSettings({
    failureThreshold: positiveInteger(
      environment.TEMPORAL_NEXUS_CIRCUIT_BREAKER_FAILURE_THRESHOLD === undefined
        ? undefined : Number(environment.TEMPORAL_NEXUS_CIRCUIT_BREAKER_FAILURE_THRESHOLD),
      'TEMPORAL_NEXUS_CIRCUIT_BREAKER_FAILURE_THRESHOLD',
      defaultNexusCircuitBreakerSettings.failureThreshold,
    ),
    openIntervalMs: positiveInteger(
      environment.TEMPORAL_NEXUS_CIRCUIT_BREAKER_OPEN_INTERVAL_MS === undefined
        ? undefined : Number(environment.TEMPORAL_NEXUS_CIRCUIT_BREAKER_OPEN_INTERVAL_MS),
      'TEMPORAL_NEXUS_CIRCUIT_BREAKER_OPEN_INTERVAL_MS',
      defaultNexusCircuitBreakerSettings.openIntervalMs,
    ),
  }, 'Nexus circuit breaker settings');
}

function settingsFromJson(value: unknown, fallback: NexusCircuitBreakerSettings): NexusCircuitBreakerSettings {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('Nexus circuit breaker settings file must contain a JSON object');
  }
  const config = value as Record<string, unknown>;
  for (const key of Object.keys(config)) {
    if (key !== 'failureThreshold' && key !== 'openIntervalMs') {
      throw new Error(`Nexus circuit breaker settings file contains unknown setting ${key}`);
    }
  }
  return validateSettings({
    failureThreshold: positiveInteger(config.failureThreshold, 'failureThreshold', fallback.failureThreshold),
    openIntervalMs: positiveInteger(config.openIntervalMs, 'openIntervalMs', fallback.openIntervalMs),
  }, 'Nexus circuit breaker settings');
}

export class NexusCircuitBreakerSettingsProvider {
  private settings: Readonly<NexusCircuitBreakerSettings>;
  private readonly baseSettings: Readonly<NexusCircuitBreakerSettings>;
  private settingsFile: string | undefined;

  private readonly onFileChange = (current: Stats, previous: Stats): void => {
    if (current.mtimeMs === previous.mtimeMs && current.ctimeMs === previous.ctimeMs &&
      current.size === previous.size && current.ino === previous.ino) return;
    if (!this.settingsFile) return;
    try {
      this.loadFile(this.settingsFile);
    } catch (error) {
      console.error('Nexus circuit breaker settings reload rejected; keeping the last valid settings', error);
    }
  };

  constructor(initialSettings: NexusCircuitBreakerSettings = nexusCircuitBreakerSettingsFromEnvironment()) {
    this.baseSettings = Object.freeze(validateSettings(initialSettings, 'Nexus circuit breaker settings'));
    this.settings = this.baseSettings;
  }

  get(): NexusCircuitBreakerSettings {
    return { ...this.settings };
  }

  watch(filePath: string): void {
    if (this.settingsFile) throw new Error('Nexus circuit breaker settings file is already being watched');
    const resolvedPath = resolve(filePath);
    this.loadFile(resolvedPath);
    this.settingsFile = resolvedPath;
    watchFile(resolvedPath, { interval: 1_000, persistent: false }, this.onFileChange);
  }

  close(): void {
    if (!this.settingsFile) return;
    unwatchFile(this.settingsFile, this.onFileChange);
    this.settingsFile = undefined;
  }

  private loadFile(filePath: string): void {
    const parsed = JSON.parse(readFileSync(filePath, 'utf8')) as unknown;
    this.settings = Object.freeze(settingsFromJson(parsed, this.baseSettings as NexusCircuitBreakerSettings));
  }
}

export interface NexusCircuitBreakerPermit {
  key: string;
  generation: number;
  probe: boolean;
  tracked?: boolean;
}

export type NexusCircuitBreakerAdmission =
  | { allowed: true; permit: NexusCircuitBreakerPermit }
  | { allowed: false; retryAt: number };

type CircuitState = {
  mode: 'closed' | 'open' | 'half-open';
  consecutiveFailures: number;
  openUntil: number;
  probeInFlight: boolean;
  probeLeaseUntil: number;
  generation: number;
  lastTouchedAt: number;
};

const circuitCleanupThreshold = 10_000;
const maxTrackedCircuits = 50_000;
const idleCircuitTtlMs = 10 * 60_000;
const circuitCleanupIntervalMs = 60_000;

export class NexusDestinationCircuitBreaker {
  private readonly circuits = new Map<string, CircuitState>();
  private nextCleanupAt = 0;

  constructor(
    private readonly settingsProvider: NexusCircuitBreakerSettingsProvider,
    private readonly onBlocked: () => void = () => undefined,
    private readonly onUntracked: () => void = () => undefined,
  ) {}

  acquire(
    namespaceId: string,
    destination: string,
    permitLeaseMs: number,
    now = Date.now(),
  ): NexusCircuitBreakerAdmission {
    const key = JSON.stringify([namespaceId, destination]);
    const state = this.stateFor(key, now);
    if (!state) {
      this.onUntracked();
      return { allowed: true, permit: { key, generation: 0, probe: false, tracked: false } };
    }
    state.lastTouchedAt = now;

    if (state.mode === 'open') {
      if (now < state.openUntil) {
        this.onBlocked();
        return { allowed: false, retryAt: state.openUntil };
      }
      state.mode = 'half-open';
      state.probeInFlight = false;
      state.probeLeaseUntil = 0;
      state.generation += 1;
    }

    if (state.mode === 'half-open') {
      if (state.probeInFlight && now < state.probeLeaseUntil) {
        this.onBlocked();
        return { allowed: false, retryAt: state.probeLeaseUntil };
      }
      if (state.probeInFlight) {
        this.open(state, now);
        this.onBlocked();
        return { allowed: false, retryAt: state.openUntil };
      }
      state.probeInFlight = true;
      state.probeLeaseUntil = now + Math.max(1_000, permitLeaseMs);
      return { allowed: true, permit: { key, generation: state.generation, probe: true } };
    }

    return { allowed: true, permit: { key, generation: state.generation, probe: false } };
  }

  recordSuccess(permit: NexusCircuitBreakerPermit, now = Date.now()): void {
    if (permit.tracked === false) return;
    const state = this.circuits.get(permit.key);
    if (!state || state.generation !== permit.generation) return;
    state.lastTouchedAt = now;
    if (permit.probe && state.mode === 'half-open') {
      state.mode = 'closed';
      state.consecutiveFailures = 0;
      state.probeInFlight = false;
      state.probeLeaseUntil = 0;
      state.openUntil = 0;
      state.generation += 1;
      return;
    }
    if (state.mode === 'closed') state.consecutiveFailures = 0;
  }

  recordRetryableFailure(permit: NexusCircuitBreakerPermit, now = Date.now()): void {
    if (permit.tracked === false) return;
    const state = this.circuits.get(permit.key);
    if (!state || state.generation !== permit.generation) return;
    state.lastTouchedAt = now;
    if (permit.probe && state.mode === 'half-open') {
      this.open(state, now);
      return;
    }
    if (state.mode !== 'closed') return;
    state.consecutiveFailures += 1;
    if (state.consecutiveFailures >= this.settingsProvider.get().failureThreshold) this.open(state, now);
  }

  blockedUntil(namespaceId: string, destination: string, now = Date.now()): number | undefined {
    const key = JSON.stringify([namespaceId, destination]);
    const state = this.circuits.get(key);
    if (!state) return undefined;
    state.lastTouchedAt = now;
    if (state.mode === 'open') return now < state.openUntil ? state.openUntil : undefined;
    if (state.mode === 'half-open' && state.probeInFlight) {
      if (now < state.probeLeaseUntil) return state.probeLeaseUntil;
      this.open(state, now);
      return state.openUntil;
    }
    return undefined;
  }

  private stateFor(key: string, now: number): CircuitState | undefined {
    const existing = this.circuits.get(key);
    if (existing) return existing;
    if (this.circuits.size >= circuitCleanupThreshold && now >= this.nextCleanupAt) {
      this.evictIdleCircuits(now);
      this.nextCleanupAt = now + circuitCleanupIntervalMs;
    }
    if (this.circuits.size >= maxTrackedCircuits) return undefined;
    const state: CircuitState = {
      mode: 'closed',
      consecutiveFailures: 0,
      openUntil: 0,
      probeInFlight: false,
      probeLeaseUntil: 0,
      generation: 0,
      lastTouchedAt: now,
    };
    this.circuits.set(key, state);
    return state;
  }

  private open(state: CircuitState, now: number): void {
    state.mode = 'open';
    state.consecutiveFailures = 0;
    state.openUntil = now + this.settingsProvider.get().openIntervalMs;
    state.probeInFlight = false;
    state.probeLeaseUntil = 0;
    state.generation += 1;
  }

  private evictIdleCircuits(now: number): void {
    for (const [key, state] of this.circuits) {
      const expired = state.lastTouchedAt + idleCircuitTtlMs <= now;
      const openAndExpired = state.mode === 'open' && state.openUntil <= now;
      const halfOpenProbeExpired = state.mode === 'half-open' &&
        (!state.probeInFlight || state.probeLeaseUntil <= now);
      if (expired && (state.mode === 'closed' || openAndExpired || halfOpenProbeExpired)) this.circuits.delete(key);
    }
  }
}
