import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import { after, before, test } from 'node:test';
import { fetchPublicDestination } from '../src/transport/guarded-fetch.js';
import { NonPublicDestinationError, type ResolvedAddress } from '../src/transport/ssrf-guard.js';

let server: Server;
let port = 0;
const received: Array<{ method: string; url: string; body: string; header: string | undefined }> = [];

before(async () => {
  server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk as Buffer));
    request.on('end', () => {
      received.push({
        method: request.method ?? '', url: request.url ?? '', body: Buffer.concat(chunks).toString('utf8'),
        header: request.headers['x-test'] as string | undefined,
      });
      if (request.url === '/redirect') response.writeHead(302, { Location: 'http://169.254.169.254/' }).end();
      else if (request.url === '/empty') response.writeHead(204).end();
      else if (request.url === '/headers') response.end(JSON.stringify([
        Buffer.from(request.headers['content-disposition'] ?? '', 'latin1').toString('hex'),
        Buffer.from(request.headers['content-language'] ?? '', 'latin1').toString('hex'),
      ]));
      else response.writeHead(200, { 'Content-Type': 'text/plain', 'X-Multi': ['a', 'b'] }).end('pong');
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  port = (server.address() as { port: number }).port;
});

after(() => new Promise<void>(resolve => server.close(() => resolve())));

const post = (body = 'ping') => ({
  method: 'POST', headers: new Headers({ 'X-Test': 'yes' }), body: Buffer.from(body),
});

test('a connection is refused when DNS answers the connection with a non-public address (rebinding)', async () => {
  received.length = 0;
  // The pre-check would have seen 93.184.216.34; the connection-time lookup returns loopback.
  const lookup = async (): Promise<ResolvedAddress[]> => [{ address: '127.0.0.1', family: 4 }];
  await assert.rejects(fetchPublicDestination(`http://rebind.example:${port}/x`, post(), { lookup }),
    (error: unknown) => error instanceof NonPublicDestinationError && !error.transient &&
      /resolves to non-public address 127\.0\.0\.1/.test(error.message));
  await assert.rejects(fetchPublicDestination(`http://[::ffff:127.0.0.1]:${port}/x`, post()), NonPublicDestinationError);
  assert.deepEqual(received, []);
});

test('an exactly allow-listed host is reached, and the response is a standard Response', async () => {
  received.length = 0;
  const response = await fetchPublicDestination(`http://127.0.0.1:${port}/ping`, post(), { allowedExactHosts: ['127.0.0.1'] });
  assert.equal(response.status, 200);
  assert.equal(await response.text(), 'pong');
  assert.equal(response.headers.get('x-multi'), 'a, b');
  assert.deepEqual(received, [{ method: 'POST', url: '/ping', body: 'ping', header: 'yes' }]);

  const hostname = await fetchPublicDestination(`http://LOCALHOST:${port}/ping`, post(), { allowedExactHosts: ['localhost'] });
  assert.equal(hostname.status, 200);
  await hostname.body?.cancel();
});

test('redirects are returned, not followed, and null-body statuses have no body', async () => {
  const options = { allowedExactHosts: ['127.0.0.1'] };
  const redirect = await fetchPublicDestination(`http://127.0.0.1:${port}/redirect`, post(), options);
  assert.equal(redirect.status, 302);
  assert.equal(redirect.headers.get('location'), 'http://169.254.169.254/');
  await redirect.body?.cancel();
  const empty = await fetchPublicDestination(`http://127.0.0.1:${port}/empty`, post(), options);
  assert.equal(empty.status, 204);
  assert.equal(empty.body, null);
});

test('HTTP header bytes survive requests with a body', async () => {
  const response = await fetchPublicDestination(`http://127.0.0.1:${port}/headers`, {
    method: 'POST', body: Buffer.from('body'),
    headers: new Headers({ 'content-disposition': 'caf\u00c3\u00a9', 'content-language': 'caf\u00e9' }),
  }, { allowedExactHosts: ['127.0.0.1'] });
  assert.deepEqual(await response.json(), ['636166c3a9', '636166e9']);
});

test('a DNS failure is transient; a timeout aborts the request', async () => {
  const failing = async (): Promise<ResolvedAddress[]> => [];
  await assert.rejects(fetchPublicDestination('http://nothing.example/', post(), { lookup: failing }),
    (error: unknown) => error instanceof NonPublicDestinationError && error.transient);
  const hang = createServer(() => { /* never responds */ });
  await new Promise<void>(resolve => hang.listen(0, '127.0.0.1', resolve));
  const hangPort = (hang.address() as { port: number }).port;
  try {
    await assert.rejects(fetchPublicDestination(`http://127.0.0.1:${hangPort}/`, { ...post(), signal: AbortSignal.timeout(100) },
      { allowedExactHosts: ['127.0.0.1'] }), (error: unknown) => error instanceof Error &&
      (error.name === 'TimeoutError' || error.name === 'AbortError'));
  } finally {
    hang.closeAllConnections();
    await new Promise<void>(resolve => hang.close(() => resolve()));
  }
});
