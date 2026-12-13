/**
 * Numeric settings that are read where they are used, at request time or when a component is built, rather than in
 * the server's config (src/server/config.ts). Each accessor parses its variable strictly and throws
 * EnvironmentConfigError for a malformed or out-of-range value; validateRuntimeSettings calls them all at startup,
 * so a bad value stops the server with a message naming the variable instead of falling back to the default.
 */
import { envDecimal, envInteger, type Environment } from './env.js';

/** Per-request timeout for Nexus HTTP dispatch and internal Nexus callbacks. */
export function nexusRequestTimeoutMs(env: Environment = process.env): number {
  return envInteger('TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS', 10_000, { min: 1, max: 300_000 }, env);
}

/** The largest Nexus HTTP response body read. */
export function nexusMaxResponseBytes(env: Environment = process.env): number {
  return envInteger('TEMPORAL_NEXUS_MAX_RESPONSE_BYTES', 10 * 1024 * 1024, { min: 1, max: 1024 * 1024 * 1024 }, env);
}

/** Maximum time to receive and apply an inbound replication snapshot. */
export function replicationRequestTimeoutMs(env: Environment = process.env): number {
  return envInteger('TEMPORAL_REPLICATION_REQUEST_TIMEOUT_MS', 300_000, { min: 1, max: 300_000 }, env);
}

/** The largest JWKS response body read for bearer-token verification. */
export function authJwksMaxResponseBytes(env: Environment = process.env): number {
  return envInteger('TEMPORAL_AUTH_JWKS_MAX_RESPONSE_BYTES', 1024 * 1024, { min: 1, max: 64 * 1024 * 1024 }, env);
}

/** The fallback per-request timeout for completion callbacks. */
export function callbackRequestTimeoutMs(env: Environment = process.env): number {
  return envInteger('TEMPORAL_CALLBACK_REQUEST_TIMEOUT_MS', 10_000, { min: 1, max: 300_000 }, env);
}

/** The idle interval before a multi-session worker binding is released. */
export function sessionWorkerHeartbeatTimeoutMs(env: Environment = process.env): number {
  return envInteger('TEMPORAL_SESSION_WORKER_HEARTBEAT_TIMEOUT_MS', 120_000, { min: 1 }, env);
}

/** The fair-share band for poller scaling hints; 0 turns the band off. */
export function pollerScalingFairnessBand(env: Environment = process.env): number {
  return envDecimal('TEMPORAL_MATCHING_POLLER_SCALING_FAIRNESS_BAND', 0, { min: 0, max: 1_000 }, env);
}

/** Reads every setting above, throwing EnvironmentConfigError for the first malformed one. */
export function validateRuntimeSettings(env: Environment = process.env): void {
  nexusRequestTimeoutMs(env);
  nexusMaxResponseBytes(env);
  replicationRequestTimeoutMs(env);
  authJwksMaxResponseBytes(env);
  callbackRequestTimeoutMs(env);
  sessionWorkerHeartbeatTimeoutMs(env);
  pollerScalingFairnessBand(env);
}
