import { createHash } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { RpcError } from './grpc.js';

export function hashPageRequestIdentity(requestIdentity: string): string {
  return createHash('sha256').update(requestIdentity).digest('hex');
}

export function encodeOffsetPageToken(offset: number, requestIdentity: string): Uint8Array {
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new RpcError(status.INTERNAL, 'Cannot encode an invalid page offset');
  }
  return Buffer.from(JSON.stringify({ version: 1, requestHash: hashPageRequestIdentity(requestIdentity), offset }));
}

export function decodeOffsetPageToken(
  token: Uint8Array | null | undefined,
  requestIdentity: string,
): number {
  if (!token?.byteLength) return 0;
  const value = Buffer.from(token).toString('utf8');
  if (/^\d+$/.test(value)) {
    const offset = Number(value);
    if (Number.isSafeInteger(offset)) return offset;
  } else {
    try {
      const parsed = JSON.parse(value) as unknown;
      if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
        const cursor = parsed as Record<string, unknown>;
        const matchesRequest = cursor.requestHash === hashPageRequestIdentity(requestIdentity) ||
          cursor.request === requestIdentity;
        if (cursor.version === 1 && matchesRequest &&
          Number.isSafeInteger(cursor.offset) && Number(cursor.offset) >= 0) {
          return cursor.offset as number;
        }
      }
    } catch {
      // Report malformed tokens through the shared validation error below.
    }
  }
  throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
}
