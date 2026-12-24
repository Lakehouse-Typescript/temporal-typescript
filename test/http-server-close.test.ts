/** Closing an HTTP listener on shutdown: requests in progress finish, and connections without one do not delay it. */
import assert from 'node:assert/strict';
import { createServer, type ServerResponse } from 'node:http';
import { connect, type AddressInfo } from 'node:net';
import { test } from 'node:test';
import { httpServerCloser } from '../src/server/shutdown.js';

test('closing waits for the request in progress and drops connections that sent no complete request', { timeout: 20_000 }, async t => {
  let answer: ((response: ServerResponse) => void) | undefined;
  const requestStarted = new Promise<ServerResponse>(resolve => { answer = resolve; });
  const server = createServer((_request, response) => answer?.(response));
  const close = httpServerCloser(server);
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;

  const silent = connect(port, '127.0.0.1');
  const partial = connect(port, '127.0.0.1');
  t.after(() => {
    silent.destroy();
    partial.destroy();
  });
  partial.write('GET / HTTP/1.1\r\nHost:');
  const reply = fetch(`http://127.0.0.1:${port}/`);
  const response = await requestStarted;

  let closed = false;
  const closing = close().then(() => { closed = true; });
  await new Promise(resolve => setTimeout(resolve, 400));
  assert.equal(closed, false, 'the request is still in progress');
  response.end('finished');
  assert.equal(await (await reply).text(), 'finished');
  await closing;
});

test('closing a listener that never started does nothing', async () => {
  await httpServerCloser(createServer())();
});
