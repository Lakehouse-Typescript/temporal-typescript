import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseServiceAddress } from '../src/transport/cluster-membership.js';

test('parses IPv4, hostname, and bracketed IPv6 service addresses', () => {
  assert.deepEqual(parseServiceAddress('127.0.0.1:7233'), { rpcAddress: '127.0.0.1', rpcPort: 7233 });
  assert.deepEqual(parseServiceAddress(' history.internal:7234 '), { rpcAddress: 'history.internal', rpcPort: 7234 });
  assert.deepEqual(parseServiceAddress('[::1]:7235'), { rpcAddress: '::1', rpcPort: 7235 });
});

test('rejects service addresses that are not host:port', () => {
  for (const address of ['127.0.0.1', '127.0.0.1:0', 'host:70000', 'user@host:1', 'host:1/path', 'host:1?x=1', 'host:1#x', '']) {
    assert.throws(() => parseServiceAddress(address), /must use host:port format/, address);
  }
});
