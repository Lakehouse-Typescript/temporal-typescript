/** Error mapping and early-rejection helpers shared by the HTTP ingress routes. */
import type { IncomingMessage, ServerResponse } from 'node:http';
import { status } from '@grpc/grpc-js';
import { reportUnexpectedError, RpcError } from '../transport/grpc.js';
import { closeHttpRequestAfterResponse } from '../transport/http-request-lifecycle.js';

export type HttpRequest = IncomingMessage;
export type HttpResponse = ServerResponse;

/** The gRPC status code of an error, if it carries one; lost History shard ownership counts as UNAVAILABLE. */
export function rpcCode(error: unknown): number | undefined {
  if (error instanceof RpcError) return error.code;
  if (error instanceof Error && error.message.includes('History shard ownership lost')) return status.UNAVAILABLE;
  if (!error || typeof error !== 'object') return undefined;
  const code = Number((error as { code?: unknown }).code);
  return Number.isInteger(code) ? code : undefined;
}

/** The message safe to show an HTTP client; unexpected errors are reported and answered with an error ID. */
export function httpErrorResponse(error: unknown, operation: string): { message: string; errorId: string | undefined } {
  if (error instanceof RpcError) return { message: error.message, errorId: undefined };
  const code = rpcCode(error);
  if (error instanceof Error && code !== undefined && code !== status.INTERNAL) {
    return { message: error.message, errorId: undefined };
  }
  const metadata = error && typeof error === 'object'
    ? (error as { metadata?: { get?: (key: string) => unknown } }).metadata
    : undefined;
  const propagatedIds = metadata?.get?.('temporal-error-id');
  if (error instanceof Error && Array.isArray(propagatedIds) && typeof propagatedIds[0] === 'string') {
    return { message: error.message, errorId: propagatedIds[0] };
  }
  return {
    message: 'Internal server error',
    errorId: reportUnexpectedError(error, operation),
  };
}

/** Ends a response without reading the request body; the connection closes so the body is never buffered. */
export function rejectWithoutReadingBody(
  request: HttpRequest,
  response: HttpResponse,
  httpStatus: number,
  body: string,
  headers: Record<string, string> = {},
): void {
  closeHttpRequestAfterResponse(request, response);
  response.writeHead(httpStatus, {
    'content-type': 'application/json',
    'cache-control': 'no-store',
    connection: 'close',
    ...headers,
  }).end(body);
}
