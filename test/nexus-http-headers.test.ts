import assert from 'node:assert/strict';
import { test } from 'node:test';
import { isForwardableNexusHeader, isHopByHopHeader } from '../src/history/nexus-http-headers.js';

test('Nexus forwarding drops caller credentials, proxy identity, and hop-by-hop headers', () => {
  for (const name of [
    'Authorization', 'cookie', 'Proxy-Authorization', 'X-Forwarded-For', 'forwarded', 'x-real-ip',
    'temporal-forwarded-principal-name-bin', 'Connection', 'host', 'content-length', 'x-api-key',
  ]) {
    assert.equal(isForwardableNexusHeader(name), false, name);
  }
  for (const name of ['nexus-operation-id', 'x-request-id', 'traceparent', 'my-app-header']) {
    assert.equal(isForwardableNexusHeader(name), true, name);
  }
  assert.equal(isHopByHopHeader('Transfer-Encoding'), true);
  assert.equal(isHopByHopHeader('authorization'), false);
});
