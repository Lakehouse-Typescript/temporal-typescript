import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readBoundedBody } from '../src/transport/response-body.js';

test('HTTP response size limits count bytes across chunks and release the reader', async () => {
  const response = new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(Uint8Array.of(1));
      controller.enqueue(Uint8Array.of(2, 3));
      controller.close();
    },
  }));
  assert.deepEqual(await readBoundedBody(response, 3, () => new RangeError()), Uint8Array.of(1, 2, 3));
  assert.equal(response.body!.locked, false);
});

test('stalled cleanup keeps the caller’s response limit error', async () => {
  const response = new Response(new ReadableStream({
    start(controller) { controller.enqueue(Uint8Array.of(1, 2)); },
    cancel() { return new Promise<void>(() => {}); },
  }));
  const error = new RangeError('response limit');
  await assert.rejects(readBoundedBody(response, 1, () => error), (cause) => cause === error);
  assert.equal(response.body!.locked, false);
});
