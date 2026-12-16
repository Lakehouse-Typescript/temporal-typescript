/**
 * Encoding and decoding of forward and reverse GetWorkflowExecutionHistory page tokens, and run ID validation.
 *
 * State: none.
 */
import { status } from '@grpc/grpc-js';
import type { WorkflowKey } from '../../domain.js';
import { RpcError } from '../../transport/grpc.js';

const reverseHistoryPageTokenPrefix = 'rh1.';
const historyPageTokenPrefix = 'hp1.';

/** A forward History page token: the run it pages and how many events were already returned. */
export function encodeHistoryPageToken(key: WorkflowKey, offset: number): Uint8Array {
  const payload = Buffer.from(JSON.stringify({
    namespaceId: key.namespaceId,
    workflowId: key.workflowId,
    runId: key.runId,
    offset,
  })).toString('base64url');
  return Buffer.from(`${historyPageTokenPrefix}${payload}`);
}

/** Decodes a forward History page token; undefined for no token or a reverse one. */
export function decodeHistoryPageToken(token: Uint8Array | null | undefined): (WorkflowKey & { offset: number }) | undefined {
  if (!token?.byteLength) return undefined;
  const tokenText = Buffer.from(token).toString('utf8');
  if (tokenText.startsWith(reverseHistoryPageTokenPrefix)) return undefined;
  let payload: unknown;
  try {
    if (!tokenText.startsWith(historyPageTokenPrefix)) throw new Error('unknown token');
    payload = JSON.parse(Buffer.from(tokenText.slice(historyPageTokenPrefix.length), 'base64url').toString('utf8')) as unknown;
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  const cursor = payload && typeof payload === 'object' && !Array.isArray(payload)
    ? payload as Record<string, unknown>
    : {};
  if (typeof cursor.namespaceId !== 'string' || typeof cursor.workflowId !== 'string' ||
    typeof cursor.runId !== 'string' || !Number.isSafeInteger(cursor.offset) || Number(cursor.offset) < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  return {
    namespaceId: cursor.namespaceId,
    workflowId: cursor.workflowId,
    runId: cursor.runId,
    offset: Number(cursor.offset),
  };
}

const runIdPattern = /^(?:urn:uuid:)?\{?[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}\}?$/i;

/** As in Temporal (validateExecution): a run ID, when given, must be a UUID. */
export function assertRunIdFormat(runId: unknown): void {
  if (typeof runId === 'string' && runId !== '' && !runIdPattern.test(runId)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid RunId.');
  }
}

export function encodeReverseHistoryPageToken(key: WorkflowKey, filterType: number, beforeEventId: number): Uint8Array {
  if (!Number.isSafeInteger(beforeEventId) || beforeEventId < 1) {
    throw new RangeError('Reverse History page cursor must be a positive safe integer event ID');
  }
  const payload = Buffer.from(JSON.stringify({
    version: 1,
    namespaceId: key.namespaceId,
    workflowId: key.workflowId,
    runId: key.runId,
    filterType,
    beforeEventId,
  })).toString('base64url');
  return Buffer.from(`${reverseHistoryPageTokenPrefix}${payload}`);
}

export function decodeReverseHistoryPageToken(
  token: Uint8Array | null | undefined,
): (WorkflowKey & { filterType: number; beforeEventId: number }) | undefined {
  if (!token?.byteLength) return undefined;
  const tokenText = Buffer.from(token).toString('utf8');
  if (!tokenText.startsWith(reverseHistoryPageTokenPrefix)) return undefined;

  let payload: unknown;
  try {
    const encodedPayload = tokenText.slice(reverseHistoryPageTokenPrefix.length);
    payload = JSON.parse(Buffer.from(encodedPayload, 'base64url').toString('utf8')) as unknown;
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  const cursor = payload as Record<string, unknown>;
  if (cursor.version !== 1 || typeof cursor.namespaceId !== 'string' || !cursor.namespaceId ||
    typeof cursor.workflowId !== 'string' || !cursor.workflowId || typeof cursor.runId !== 'string' || !cursor.runId ||
    !Number.isSafeInteger(cursor.filterType) ||
    !Number.isSafeInteger(cursor.beforeEventId) || Number(cursor.beforeEventId) < 1) {
    throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
  }
  return {
    namespaceId: cursor.namespaceId,
    workflowId: cursor.workflowId,
    runId: cursor.runId,
    filterType: Number(cursor.filterType),
    beforeEventId: Number(cursor.beforeEventId),
  };
}
