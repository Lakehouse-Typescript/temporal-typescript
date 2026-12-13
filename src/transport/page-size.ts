import { status } from '@grpc/grpc-js';
import { RpcError } from './grpc.js';

export function boundedPageSize(
  value: unknown,
  defaultSize = 100,
  maximumSize = 1_000,
  field = 'pageSize',
): number {
  if (!Number.isSafeInteger(defaultSize) || defaultSize < 1 ||
    !Number.isSafeInteger(maximumSize) || maximumSize < defaultSize) {
    throw new RangeError('Page size defaults and maximum must be positive safe integers');
  }
  const requestedSize = Number(value ?? defaultSize);
  if (!Number.isSafeInteger(requestedSize) || requestedSize < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be a non-negative integer`);
  }
  return Math.min(requestedSize || defaultSize, maximumSize);
}
