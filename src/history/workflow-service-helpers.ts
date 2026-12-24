import { status } from '@grpc/grpc-js';
import { syntheticWorkflowTypes } from '../chasm/archetypes.js';
import type { WorkflowKey, WorkflowStatus } from '../domain.js';
import { RpcError } from '../transport/grpc.js';
import { validateVisibilityQueryLength, VisibilityQueryError } from '../visibility-query.js';

/**
 * Small pure helpers shared by `TemporalWorkflowService` and the subsystem modules extracted from it
 * (schedules, batch operations, archival, time skipping, Nexus, callbacks, ...). Everything here is
 * stateless; anything that needs persistence or service state belongs behind a subsystem's explicit
 * dependency interface instead.
 */

/** Name of the system namespace that owns cross-namespace (admin) batch jobs. */
export const temporalSystemNamespaceName = 'temporal-system';

export const durationSeconds = (milliseconds: number): { seconds: number; nanos: number } => {
  const seconds = Math.floor(milliseconds / 1000);
  return { seconds, nanos: (milliseconds - seconds * 1000) * 1_000_000 };
};

export function isOpenWorkflow(statusValue: WorkflowStatus): boolean {
  return statusValue === 'running' || statusValue === 'paused';
}

export interface ProtobufMessageCodec {
  encode(value: unknown): { finish(): Uint8Array };
  decode(data: Uint8Array): unknown;
}

export function encodeMessage(codec: ProtobufMessageCodec, value: unknown): Uint8Array {
  return codec.encode(value).finish();
}

export function decodeMessage<T>(codec: ProtobufMessageCodec, data: Uint8Array): T {
  return codec.decode(data) as T;
}

export function required(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0) throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  return value;
}

/** The workflow type of a client's start request, which cannot be one the server stores its own executions under. */
export function requiredWorkflowType(type: { name?: string | null } | null | undefined, field: string): string {
  const name = required(type?.name, `${field}.name`);
  if (Object.values<string>(syntheticWorkflowTypes).includes(name)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.name ${name} is reserved for the server`);
  }
  return name;
}

export function validatePolicyValue(value: unknown, field: string, defaultValue: number, validValues: readonly number[]): number {
  const normalized = Number(value ?? defaultValue);
  if (!validValues.includes(normalized)) {
    throw new RpcError(status.INVALID_ARGUMENT, `Invalid ${field} ${normalized}`);
  }
  return normalized;
}

const maximumProtobufDurationSeconds = 315_576_000_000n;
const minimumProtobufTimestampSeconds = -62_135_596_800n;
const maximumProtobufTimestampSeconds = 253_402_300_799n;
const minimumProtobufTimestampMilliseconds = -62_135_596_800_000;
const maximumProtobufTimestampMillisecondsExclusive = 253_402_300_800_000;

export interface ProtobufDurationValue {
  seconds: number;
  nanos: number;
}

export function validateProtobufDuration(value: unknown, field: string): ProtobufDurationValue | undefined {
  if (value == null) return undefined;
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a protobuf Duration`);
  }
  const duration = value as { seconds?: unknown; nanos?: unknown };
  const secondsText = String(duration.seconds ?? 0);
  if (!/^-?\d+$/.test(secondsText)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.seconds must be an integer`);
  }
  const seconds = BigInt(secondsText);
  const minimumInt64 = -(1n << 63n);
  const maximumInt64 = (1n << 63n) - 1n;
  if (seconds < minimumInt64 || seconds > maximumInt64) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.seconds is outside the int64 range`);
  }
  if (seconds < -maximumProtobufDurationSeconds || seconds > maximumProtobufDurationSeconds) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.seconds is outside the protobuf Duration range`);
  }
  const nanosText = String(duration.nanos ?? 0);
  if (!/^-?\d+$/.test(nanosText)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.nanos must be an integer`);
  }
  const nanos = Number(nanosText);
  if (!Number.isSafeInteger(nanos) || nanos < -999_999_999 || nanos > 999_999_999) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.nanos is outside the protobuf Duration range`);
  }
  if (seconds > 0n && nanos < 0 || seconds < 0n && nanos > 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} seconds and nanos must have matching signs`);
  }
  return { seconds: Number(seconds), nanos };
}

export function validateNonNegativeProtobufDuration(value: unknown, field: string): ProtobufDurationValue | undefined {
  const duration = validateProtobufDuration(value, field);
  if (duration && (duration.seconds < 0 || duration.nanos < 0)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} cannot be negative`);
  }
  return duration;
}

export function validateProtobufTimestamp(value: unknown, field: string): { seconds: number; nanos: number } | undefined {
  if (value == null) return undefined;
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a protobuf Timestamp`);
  }
  const timestamp = value as { seconds?: unknown; nanos?: unknown };
  const secondsText = String(timestamp.seconds ?? 0);
  if (!/^-?\d+$/.test(secondsText)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.seconds must be an integer`);
  }
  const seconds = BigInt(secondsText);
  if (seconds < minimumProtobufTimestampSeconds || seconds > maximumProtobufTimestampSeconds) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.seconds is outside the protobuf Timestamp range`);
  }
  const nanosText = String(timestamp.nanos ?? 0);
  if (!/^\d+$/.test(nanosText)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.nanos must be a non-negative integer`);
  }
  const nanos = Number(nanosText);
  if (!Number.isSafeInteger(nanos) || nanos > 999_999_999) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field}.nanos is outside the protobuf Timestamp range`);
  }
  return { seconds: Number(seconds), nanos };
}

export function validateTimestampMilliseconds(value: number, field: string): number {
  if (!Number.isFinite(value) || value < minimumProtobufTimestampMilliseconds ||
    value >= maximumProtobufTimestampMillisecondsExclusive) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} is outside the protobuf Timestamp range`);
  }
  return value;
}

export { historyEventType } from './events.js';

export function timestampMilliseconds(value: { seconds?: unknown; nanos?: number | null } | null | undefined): number {
  return Number(value?.seconds ?? 0) * 1000 + Number(value?.nanos ?? 0) / 1_000_000;
}

export function timestampNanoseconds(value: { seconds?: unknown; nanos?: number | null } | null | undefined): bigint {
  const seconds = BigInt(String(value?.seconds ?? 0));
  const nanos = BigInt(Math.trunc(Number(value?.nanos ?? 0)));
  return seconds * 1_000_000_000n + nanos;
}

/** Task tokens travel as bytes on the wire and as base64url strings in the store. */
export const taskTokenString = (taskToken: Uint8Array): string => Buffer.from(taskToken).toString('base64url');
export const taskTokenBytes = (taskToken: string): Uint8Array => Buffer.from(taskToken, 'base64url');

/** Strips a workflow record (or any superset of a key) down to its identifying `WorkflowKey`. */
export function workflowKey(value: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>): WorkflowKey {
  return { namespaceId: value.namespaceId, workflowId: value.workflowId, runId: value.runId };
}

/** Returns the index of a top-level (unquoted) `ORDER BY` clause in a visibility query, if any. */
export function visibilityOrderByIndex(query: string): number | undefined {
  return visibilityClauseIndex(query, 'ORDER BY');
}

/** Returns the index of a top-level (unquoted) `GROUP BY` clause in a count query, if any. */
export function visibilityGroupByIndex(query: string): number | undefined {
  return visibilityClauseIndex(query, 'GROUP BY');
}

function visibilityClauseIndex(query: string, clause: 'GROUP BY' | 'ORDER BY'): number | undefined {
  try {
    validateVisibilityQueryLength(query);
  } catch (error) {
    if (error instanceof VisibilityQueryError) throw new RpcError(status.INVALID_ARGUMENT, error.message);
    throw error;
  }

  const clausePattern = clause === 'ORDER BY' ? /^ORDER\s+BY\b/i : /^GROUP\s+BY\b/i;
  let quote: string | undefined;
  for (let index = 0; index < query.length; index++) {
    const character = query[index]!;
    if (quote) {
      if (quote !== '`' && character === '\\') {
        index++;
      } else if (character === quote) {
        if (query[index + 1] === quote) index++;
        else quote = undefined;
      }
      continue;
    }
    if (character === "'" || character === '"' || character === '`') {
      quote = character;
      continue;
    }
    if (index > 0 && !/\s/.test(query[index - 1]!)) continue;
    if (clausePattern.test(query.slice(index))) return index;
  }
  return undefined;
}
