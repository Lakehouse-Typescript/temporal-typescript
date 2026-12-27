import { randomUUID } from 'node:crypto';
import { isTransientStoreError } from '../persistence/transient-store-errors.js';
import {
  Metadata,
  status,
  type ServiceError,
  type ServerUnaryCall,
  type sendUnaryData,
} from '@grpc/grpc-js';
import {
  HistoryShardOwnershipLostError,
  NamespaceConfigConflictError,
  NamespaceFailoverFenceLostError,
  NamespaceFailoverPendingError,
  NamespaceProgressStoppedError,
  NamespaceReplicationPendingError,
  WorkflowHistoryConflictError,
  WorkflowHistoryLimitExceededError,
} from '../domain.js';
import { temporalProtoRoot } from '../temporal-proto.js';
import { temporalClientCompatibilityError } from '../temporal-client-compatibility.js';
import { recordTemporalSdkVersion } from './sdk-version-recorder.js';
import { withLogContext } from '../logging.js';
import { configuredByteLimit, maxWorkerBuildIdLengthBytes } from './identifier-limits.js';
import { envBytes, envDuration, envInteger, envString } from '../config/env.js';
import type { OutgoingRequest } from './proto-types.js';

export interface RpcErrorDetail {
  typeUrl: string;
  value: Uint8Array;
}

export class RpcError extends Error {
  constructor(readonly code: number, message: string, readonly protoDetails: RpcErrorDetail[] = []) {
    super(message);
    this.name = 'RpcError';
  }
}

const maximumGrpcMessageBytes = 1024 * 1024 * 1024;
export const maxTemporalPayloadBytes = envBytes(
  'TEMPORAL_MAX_PAYLOAD_BYTES', 2 * 1024 * 1024, { min: 1, max: maximumGrpcMessageBytes },
);
/**
 * Whether the operator set the payload limit. Unset, a large payload sent over gRPC is left to the blob size limit of
 * the RPC (`limit.blobSize.error`, also 2 MiB), which fails the request or the task the way Temporal does.
 */
export const temporalPayloadLimitConfigured = envString('TEMPORAL_MAX_PAYLOAD_BYTES') !== undefined;
export const matchingMaxPendingDispatchBytes = envBytes(
  'TEMPORAL_MATCHING_MAX_PENDING_DISPATCH_BYTES', 128 * 1024 * 1024,
  { min: 1, max: maximumGrpcMessageBytes },
);
export const matchingMaxPendingDispatches = envInteger(
  'TEMPORAL_MATCHING_MAX_PENDING_DISPATCHES', 10_000, { min: 1, max: 10_000_000 },
);
export const replicationMaxRequestBytes = envBytes(
  'TEMPORAL_REPLICATION_MAX_REQUEST_BYTES', 64 * 1024 * 1024, { min: 1, max: maximumGrpcMessageBytes },
);
export const nexusMaxRequestBytes = envBytes(
  'TEMPORAL_NEXUS_MAX_REQUEST_BYTES', 10 * 1024 * 1024, { min: 1, max: maximumGrpcMessageBytes },
);
const nexusMaxResponseBytes = envInteger(
  'TEMPORAL_NEXUS_MAX_RESPONSE_BYTES', 10 * 1024 * 1024, { min: 1, max: maximumGrpcMessageBytes },
);
const grpcMessageLimit = Math.min(maximumGrpcMessageBytes,
  Math.max(64 * 1024 * 1024, replicationMaxRequestBytes, nexusMaxRequestBytes, nexusMaxResponseBytes) + 1024 * 1024);

/** Message limits for internal listeners and the channels between this cluster's services. */
export const grpcMessageSizeOptions = {
  'grpc.max_send_message_length': grpcMessageLimit,
  'grpc.max_receive_message_length': grpcMessageLimit,
} as const;

/**
 * The public frontend accepts messages before authorization, so its receive limit is much smaller than the
 * internal one. It still covers Nexus task responses, which workers return through the frontend.
 */
export const frontendGrpcMaxReceiveMessageBytes = envBytes(
  'TEMPORAL_FRONTEND_GRPC_MAX_RECEIVE_MESSAGE_BYTES',
  Math.min(grpcMessageLimit, Math.max(16 * 1024 * 1024, nexusMaxResponseBytes + 1024 * 1024)),
  { min: 64 * 1024, max: grpcMessageLimit },
);

export const frontendGrpcMessageSizeOptions = {
  'grpc.max_send_message_length': grpcMessageLimit,
  'grpc.max_receive_message_length': frontendGrpcMaxReceiveMessageBytes,
} as const;

export interface GrpcServerTransportOptions {
  'grpc.max_send_message_length': number;
  'grpc.max_receive_message_length': number;
  'grpc.keepalive_time_ms': number;
  'grpc.keepalive_timeout_ms': number;
  'grpc.max_concurrent_streams'?: number;
  'grpc.max_connection_idle_ms'?: number;
  'grpc.max_connection_age_ms'?: number;
  'grpc.max_connection_age_grace_ms'?: number;
}

/**
 * Transport limits for gRPC listeners. Every listener pings idle peers so dead connections are reclaimed; the
 * public frontend also caps concurrent streams per connection and closes idle connections. Internal listeners
 * keep unlimited streams because one channel multiplexes every poll a frontend forwards.
 */
export function grpcServerTransportOptions(listener: 'frontend' | 'internal'): GrpcServerTransportOptions {
  const keepalive = {
    'grpc.keepalive_time_ms': envDuration('TEMPORAL_GRPC_KEEPALIVE_TIME', 60_000, { min: 1_000 }),
    'grpc.keepalive_timeout_ms': envDuration('TEMPORAL_GRPC_KEEPALIVE_TIMEOUT', 20_000, { min: 1_000 }),
  };
  if (listener === 'internal') return { ...grpcMessageSizeOptions, ...keepalive };
  const idleMs = envDuration('TEMPORAL_FRONTEND_GRPC_MAX_CONNECTION_IDLE', 5 * 60_000, { min: 0 });
  const ageMs = envDuration('TEMPORAL_FRONTEND_GRPC_MAX_CONNECTION_AGE', 0, { min: 0 });
  return {
    ...frontendGrpcMessageSizeOptions,
    ...keepalive,
    'grpc.max_concurrent_streams': envInteger(
      'TEMPORAL_FRONTEND_GRPC_MAX_CONCURRENT_STREAMS', 1000, { min: 1, max: 2_147_483_647 },
    ),
    ...(idleMs > 0 ? { 'grpc.max_connection_idle_ms': idleMs } : {}),
    // Long polls last up to 50 seconds, so connections past their maximum age get 70 seconds to finish.
    ...(ageMs > 0 ? { 'grpc.max_connection_age_ms': ageMs, 'grpc.max_connection_age_grace_ms': 70_000 } : {}),
  };
}

const maxIdentifierLengthBytes = configuredByteLimit('TEMPORAL_MAX_ID_LENGTH', 1000, 1000);
const opaqueMapFields = new Set(['fields', 'indexedFields', 'metadata']);
const explicitIdentifierFields = new Set([
  'activityType', 'cancelCause', 'errorReason', 'failureReason', 'identity', 'namespace', 'reason', 'signalName',
  'operation', 'service', 'taskQueue', 'timerId', 'workflowType',
]);

/**
 * An untyped decoded request message. New handlers should take a generated proto interface (`I...Request`) or a
 * local request type instead; this alias stays loose because many existing handlers still read fields from it.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- legacy alias, narrowed per handler over time
export type RpcRequest = Record<string, any>;

/**
 * A generated request type as a handler receives it: decoded from the wire, where an unset field is null or absent, or
 * built by another server component as an `OutgoingRequest`, where it may be undefined.
 */
export type ApiRequest<T> = OutgoingRequest<T>;
export interface RpcCallContext {
  metadata: Metadata;
  deadline: Date | number;
  onCancelled?(listener: () => void): () => void;
}

/** Runs an RPC operation with an abort signal tied to transport cancellation. */
export async function withRpcCancellationSignal<T>(
  cancelled: () => boolean,
  onCancelled: RpcCallContext['onCancelled'],
  operation: (signal: AbortSignal) => Promise<T>,
): Promise<T> {
  const controller = new AbortController();
  let removeCancellationListener = (): void => undefined;
  try {
    removeCancellationListener = onCancelled?.(() => controller.abort()) ?? (() => undefined);
    if (cancelled()) controller.abort();
    return await operation(controller.signal);
  } finally {
    removeCancellationListener();
    controller.abort();
  }
}

export type RpcOperation = (
  request: RpcRequest,
  isCancelled: () => boolean,
  context?: RpcCallContext,
) => Promise<unknown> | unknown;

/** Log fields that identify what an RPC acts on, from the request fields most Temporal requests share. */
export function rpcLogFields(path: string, request: unknown): Record<string, unknown> {
  const fields: Record<string, unknown> = { rpc: path };
  if (!request || typeof request !== 'object') return fields;
  const record = request as Record<string, unknown>;
  const text = (value: unknown) => typeof value === 'string' && value ? value : undefined;
  const execution = [record.workflowExecution, record.execution]
    .find(value => value && typeof value === 'object') as Record<string, unknown> | undefined;
  fields.namespace = text(record.namespace);
  fields.workflowId = text(execution?.workflowId) ?? text(record.workflowId);
  fields.runId = text(execution?.runId) ?? text(record.runId);
  fields.taskQueue = text((record.taskQueue as Record<string, unknown> | undefined)?.name);
  return fields;
}

export function unary(operation: RpcOperation) {
  return (call: ServerUnaryCall<RpcRequest, unknown>, callback: sendUnaryData<unknown>): void => {
    withLogContext(rpcLogFields(call.getPath(), call.request), () => handleUnary(operation, call, callback));
  };
}

function handleUnary(
  operation: RpcOperation,
  call: ServerUnaryCall<RpcRequest, unknown>,
  callback: sendUnaryData<unknown>,
): void {
  try {
    const clientName = call.metadata.get('client-name')[0];
    const clientVersion = call.metadata.get('client-version')[0];
    if (typeof clientName === 'string' && typeof clientVersion === 'string') {
      recordTemporalSdkVersion(clientName, clientVersion);
    }
    const compatibilityError = temporalClientCompatibilityError(call.metadata);
    if (compatibilityError) {
      throw new RpcError(compatibilityError.code, compatibilityError.message, compatibilityError.protoDetails);
    }
    validateRequestIdentifierLengths(call.request);
    const result = operation(call.request, () => call.cancelled, {
      metadata: call.metadata,
      deadline: call.getDeadline(),
      onCancelled: listener => {
        if (call.cancelled) {
          listener();
          return () => {};
        }
        call.on('cancelled', listener);
        return () => call.removeListener('cancelled', listener);
      },
    });
    void Promise.resolve(result).then(
      response => callback(null, response),
      error => callback(asServiceError(error, call.getPath())),
    );
  } catch (error) {
    callback(asServiceError(error, call.getPath()));
  }
}

function validateRequestIdentifierLengths(request: RpcRequest): void {
  const visited = new WeakSet<object>();
  const pending: Array<{ value: unknown; field: string; path: string }> = [
    { value: request, field: '', path: 'request' },
  ];
  while (pending.length > 0) {
    const { value, field, path } = pending.pop()!;
    if (typeof value === 'string') {
      if (isIdentifierField(field)) validateIdentifierLength(value, path, field);
      continue;
    }
    if (!value || typeof value !== 'object' || value instanceof Uint8Array || visited.has(value)) continue;
    visited.add(value);
    if (Array.isArray(value)) {
      for (let index = value.length - 1; index >= 0; index -= 1) {
        pending.push({ value: value[index], field, path: `${path}[${index}]` });
      }
      continue;
    }
    for (const [childField, child] of Object.entries(value)) {
      if (opaqueMapFields.has(childField)) continue;
      pending.push({ value: child, field: childField, path: `${path}.${childField}` });
    }
  }
}

export function validateIdentifierLength(value: string, field: string, fieldName = field): void {
  const workerBuildId = /buildids?$/i.test(fieldName.replaceAll('_', ''));
  const maximum = workerBuildId ? maxWorkerBuildIdLengthBytes : maxIdentifierLengthBytes;
  if (Buffer.byteLength(value, 'utf8') > maximum) {
    const identifierType = workerBuildId ? 'worker build ID' : 'identifier';
    throw new RpcError(status.INVALID_ARGUMENT,
      `${field} exceeds the maximum ${identifierType} length of ${maximum} UTF-8 bytes`);
  }
}

function isIdentifierField(field: string): boolean {
  const camelField = field.replace(/_([a-z])/g, (_match, letter: string) => letter.toUpperCase());
  return explicitIdentifierFields.has(camelField) || camelField === 'name' || camelField.endsWith('Name') ||
    camelField === 'id' || camelField === 'ID' || camelField.endsWith('Id') || camelField.endsWith('ID') ||
    camelField.endsWith('Ids') || camelField.endsWith('IDs');
}

export function reportUnexpectedError(error: unknown, operation: string): string {
  const errorId = randomUUID();
  const exception = error instanceof Error
    ? { name: error.name, message: error.message, stack: error.stack }
    : { type: typeof error };
  console.error(JSON.stringify({
    severity: 'ERROR',
    event: 'temporal.unexpected_error',
    errorId,
    operation,
    exception,
  }));
  return errorId;
}

function serviceErrorFromRpcError(rpcError: RpcError, errorId?: string): ServiceError {
  const metadata = new Metadata();
  if (rpcError.protoDetails.length > 0) {
    const statusDetails = temporalProtoRoot.google.rpc.Status.encode({
      code: rpcError.code,
      message: rpcError.message,
      details: rpcError.protoDetails.map(detail => ({
        type_url: detail.typeUrl,
        value: Buffer.from(detail.value),
      })),
    }).finish();
    metadata.add('grpc-status-details-bin', Buffer.from(statusDetails));
  }
  if (errorId) metadata.set('temporal-error-id', errorId);
  return Object.assign(new Error(rpcError.message), {
    name: 'ServiceError',
    code: rpcError.code,
    details: rpcError.message,
    metadata,
  });
}

export function asServiceError(error: unknown, operation = 'unknown RPC'): ServiceError {
  if (error instanceof RpcError) return serviceErrorFromRpcError(error);
  if (error instanceof Error &&
    typeof (error as ServiceError).code === 'number' &&
    (error as ServiceError).metadata instanceof Metadata) {
    const serviceError = error as ServiceError;
    if (serviceError.code !== status.INTERNAL || serviceError.metadata.get('temporal-error-id').length > 0) {
      return serviceError;
    }
    const errorId = reportUnexpectedError(error, operation);
    return serviceErrorFromRpcError(new RpcError(status.INTERNAL, 'Internal server error'), errorId);
  }
  const rpcError = error instanceof NamespaceProgressStoppedError
    ? new RpcError(status.FAILED_PRECONDITION, error.message)
    : error instanceof NamespaceConfigConflictError
      ? new RpcError(status.ABORTED, error.message)
    : error instanceof NamespaceReplicationPendingError
      ? new RpcError(status.FAILED_PRECONDITION, error.message)
      : error instanceof NamespaceFailoverFenceLostError || error instanceof NamespaceFailoverPendingError
        ? new RpcError(status.UNAVAILABLE, error.message)
    : error instanceof WorkflowHistoryConflictError
      ? new RpcError(status.ABORTED, error.message)
    : error instanceof WorkflowHistoryLimitExceededError
      ? new RpcError(status.INVALID_ARGUMENT, error.message)
    : error instanceof HistoryShardOwnershipLostError
      ? new RpcError(status.UNAVAILABLE, error.message)
    : error instanceof Error && error.message.includes('History shard ownership lost')
      ? new RpcError(status.UNAVAILABLE, error.message)
      : undefined;
  if (rpcError) return serviceErrorFromRpcError(rpcError);
  const errorId = reportUnexpectedError(error, operation);
  // A lost connection or an aborted transaction clears on retry: UNAVAILABLE lets SDKs retry it. The client sees
  // only the error ID; the database's message is in the log.
  if (isTransientStoreError(error)) {
    return serviceErrorFromRpcError(new RpcError(status.UNAVAILABLE, 'Persistence is temporarily unavailable'), errorId);
  }
  return serviceErrorFromRpcError(new RpcError(status.INTERNAL, 'Internal server error'), errorId);
}

export const unimplementedOperation = (): never => {
  throw new RpcError(status.UNIMPLEMENTED, 'Operation is not available in this Temporal service version');
};

export function requiredString(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  }
  return value;
}

export function namespaceName(request: RpcRequest): string {
  return requiredString(request.namespace, 'namespace');
}

/** Match RpcError and optionally narrow its code. */
export function isRpcError<
  Value extends RpcError['code'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is RpcError & { readonly code: Value };
export function isRpcError(
  error: unknown, ...codes: RpcError['code'][]
): error is RpcError;
export function isRpcError(
  error: unknown, ...codes: RpcError['code'][]
): error is RpcError {
  return error instanceof RpcError &&
    (codes.length === 0 || codes.includes(error.code));
}
