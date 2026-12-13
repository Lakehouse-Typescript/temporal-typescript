import type { IncomingMessage, ServerResponse } from 'node:http';

const closeAfterResponse = new WeakSet<ServerResponse>();

export function httpRequestHasBody(request: IncomingMessage): boolean {
  const contentLengthHeader = request.headers['content-length'];
  const contentLength = typeof contentLengthHeader === 'string' ? Number(contentLengthHeader) : 0;
  return contentLength > 0 || request.headers['transfer-encoding'] !== undefined;
}

export function closeHttpRequestAfterResponse(request: IncomingMessage, response: ServerResponse): void {
  if (closeAfterResponse.has(response)) return;
  closeAfterResponse.add(response);
  request.pause();
  if (!response.headersSent) response.setHeader('connection', 'close');
  response.once('finish', () => request.socket.destroy());
}

export function drainOrCloseRejectedHttpRequest(request: IncomingMessage, response: ServerResponse): void {
  if (closeAfterResponse.has(response)) return;
  if (httpRequestHasBody(request) && !request.readableEnded) closeHttpRequestAfterResponse(request, response);
  else request.resume();
}
