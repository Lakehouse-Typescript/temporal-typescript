/**
 * A node:http stand-in for an Elasticsearch / OpenSearch endpoint. It records every request
 * (method, path, query string, headers, raw and parsed body) and answers from canned responses:
 *
 *  - `enqueue(method, path, ...responses)` queues one-shot responses consumed in order (they win
 *    over routes), for scripting a sequence of answers to the same endpoint;
 *  - `route(method, path, response | handler)` installs a persistent answer; a handler receives
 *    the recorded request and can compute a response (for example, to page through a dataset).
 *
 * Paths match either exactly (the pathname, without the query string) or by RegExp. A request
 * that matches nothing is answered with HTTP 599 and recorded in `unmatched`, so a test can assert
 * the store sent nothing unexpected. Bodies are parsed as NDJSON when the content type is
 * `application/x-ndjson` (an array, one entry per line) and as JSON otherwise.
 */
import { createServer, type IncomingHttpHeaders, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';

export interface RecordedSearchRequest {
  method: string;
  /** Pathname as received (still percent-encoded). */
  path: string;
  /** Query string parameters. */
  query: Record<string, string>;
  headers: IncomingHttpHeaders;
  rawBody: string;
  /** Parsed JSON, an array of NDJSON lines, or undefined for an empty body. */
  body: unknown;
}

export interface FakeSearchResponse {
  status?: number;
  /** Serialized as JSON unless `rawBody` is given. */
  body?: unknown;
  rawBody?: string;
  headers?: Record<string, string>;
  /** Never answer (the connection is destroyed when the server closes). */
  hang?: boolean;
}

export type FakeSearchHandler = (request: RecordedSearchRequest) => FakeSearchResponse | Promise<FakeSearchResponse>;

interface Route {
  method: string;
  path: string | RegExp;
  answer: FakeSearchResponse | FakeSearchHandler;
}

function matches(route: Pick<Route, 'method' | 'path'>, request: RecordedSearchRequest): boolean {
  if (route.method !== request.method) return false;
  return typeof route.path === 'string' ? route.path === request.path : route.path.test(request.path);
}

function parseBody(rawBody: string, contentType: string | undefined): unknown {
  if (!rawBody) return undefined;
  if (contentType?.startsWith('application/x-ndjson')) {
    return rawBody.split('\n').filter(line => line.length > 0).map(line => JSON.parse(line) as unknown);
  }
  try {
    return JSON.parse(rawBody) as unknown;
  } catch {
    return rawBody;
  }
}

export class FakeSearchServer {
  readonly requests: RecordedSearchRequest[] = [];
  readonly unmatched: RecordedSearchRequest[] = [];
  private readonly routes: Route[] = [];
  private readonly queued: Array<Route & { answer: FakeSearchResponse | FakeSearchHandler }> = [];
  private readonly server: Server;
  url = '';

  constructor() {
    this.server = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on('data', (chunk: Buffer) => chunks.push(chunk));
      request.on('end', () => {
        void this.answer(request.method ?? 'GET', request.url ?? '/', request.headers, Buffer.concat(chunks).toString('utf8'),
          response);
      });
    });
  }

  async listen(): Promise<this> {
    await new Promise<void>(resolve => this.server.listen(0, '127.0.0.1', resolve));
    const { port } = this.server.address() as AddressInfo;
    this.url = `http://127.0.0.1:${port}`;
    return this;
  }

  /** Installs a persistent answer for `method path`. Later routes take precedence over earlier ones. */
  route(method: string, path: string | RegExp, answer: FakeSearchResponse | FakeSearchHandler): this {
    this.routes.unshift({ method, path, answer });
    return this;
  }

  /** Queues one-shot answers for `method path`, consumed in order before any route. */
  enqueue(method: string, path: string | RegExp, ...answers: Array<FakeSearchResponse | FakeSearchHandler>): this {
    for (const answer of answers) this.queued.push({ method, path, answer });
    return this;
  }

  /** Requests recorded since `mark` (an index into `requests`). */
  since(mark: number): RecordedSearchRequest[] {
    return this.requests.slice(mark);
  }

  /** Recorded requests whose method and path match. */
  requestsTo(method: string, path: string | RegExp): RecordedSearchRequest[] {
    return this.requests.filter(request => matches({ method, path }, request));
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise<void>(resolve => this.server.close(() => resolve()));
  }

  private async answer(
    method: string,
    rawUrl: string,
    headers: IncomingHttpHeaders,
    rawBody: string,
    response: ServerResponse,
  ): Promise<void> {
    const url = new URL(rawUrl, 'http://fake.invalid');
    const recorded: RecordedSearchRequest = {
      method,
      path: url.pathname,
      query: Object.fromEntries(url.searchParams.entries()),
      headers,
      rawBody,
      body: parseBody(rawBody, headers['content-type']),
    };
    this.requests.push(recorded);
    const queuedIndex = this.queued.findIndex(route => matches(route, recorded));
    let answer: FakeSearchResponse | FakeSearchHandler | undefined;
    if (queuedIndex >= 0) {
      answer = this.queued[queuedIndex]!.answer;
      this.queued.splice(queuedIndex, 1);
    } else {
      answer = this.routes.find(route => matches(route, recorded))?.answer;
    }
    if (!answer) {
      this.unmatched.push(recorded);
      response.writeHead(599, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ error: { type: 'fake_unmatched', reason: `${method} ${url.pathname}` } }));
      return;
    }
    let resolved: FakeSearchResponse;
    try {
      resolved = typeof answer === 'function' ? await answer(recorded) : answer;
    } catch (error) {
      response.writeHead(598, { 'content-type': 'text/plain' });
      response.end(`fake handler failed: ${String(error)}`);
      return;
    }
    if (resolved.hang) return;
    const status = resolved.status ?? 200;
    const text = resolved.rawBody ?? (resolved.body === undefined ? '' : JSON.stringify(resolved.body));
    response.writeHead(status, {
      ...(resolved.rawBody === undefined && resolved.body !== undefined ? { 'content-type': 'application/json' } : {}),
      ...resolved.headers,
    });
    response.end(method === 'HEAD' ? undefined : text);
  }
}

export async function startFakeSearchServer(): Promise<FakeSearchServer> {
  return new FakeSearchServer().listen();
}
