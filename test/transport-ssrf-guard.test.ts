import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  assertPublicDestination,
  exactIpAllowList,
  isNonPublicAddress,
  NonPublicDestinationError,
} from '../src/transport/ssrf-guard.js';

test('classifies non-public IPv4 and IPv6 addresses', () => {
  for (const address of [
    '127.0.0.1', '10.1.2.3', '172.16.0.1', '172.31.255.255', '192.168.1.1', '169.254.169.254', '100.64.0.1',
    '0.0.0.0', '224.0.0.1', '255.255.255.255', '198.18.0.1', '::1', '::', 'fe80::1', 'fd00::1', 'fc00::1',
    'ff02::1', '::ffff:127.0.0.1', '::ffff:169.254.169.254', '::ffff:7f00:1', '64:ff9b::a9fe:a9fe', '2001:db8::1',
    '2002:a9fe:a9fe::1',
  ]) {
    assert.equal(isNonPublicAddress(address), true, address);
  }
  for (const address of ['8.8.8.8', '1.1.1.1', '172.32.0.1', '2606:4700:4700::1111', '::ffff:8.8.8.8']) {
    assert.equal(isNonPublicAddress(address), false, address);
  }
});

test('classifies registered globally reachable IPv6 special-purpose ranges', () => {
  for (const address of [
    '2001:20::1', '2001:2f:ffff::1', '2001:30::1', '2001:3f:ffff::1',
    '2001:4:112::1', '2620:4f:8000::1',
  ]) {
    assert.equal(isNonPublicAddress(address), false, address);
  }
  assert.equal(isNonPublicAddress('2001:40::1'), true, 'unallocated 2001 space stays non-public');
});

test('extracts only exact IP literals from allow-list patterns', () => {
  assert.deepEqual([...exactIpAllowList([
    '10.0.0.5:8443', 'https://192.168.1.20', '[fd00::1]:443', '10.0.*.*:80', 'callbacks.internal:443', '*',
  ])].sort(), ['10.0.0.5', '192.168.1.20', 'fd00:0:0:0:0:0:0:1'].sort());
});

test('rejects destinations that resolve to private, loopback, link-local, or metadata addresses', async () => {
  const lookup = (answers: Record<string, string[]>) => async (hostname: string) =>
    (answers[hostname] ?? []).map(address => ({ address, family: address.includes(':') ? 6 : 4 }));
  const resolver = lookup({
    'public.example': ['93.184.216.34'],
    'rebind.example': ['93.184.216.34', '169.254.169.254'],
    'internal.example': ['10.0.0.5'],
    'empty.example': [],
  });
  await assertPublicDestination('https://public.example/callback', { lookup: resolver });
  await assert.rejects(assertPublicDestination('https://rebind.example/', { lookup: resolver }), NonPublicDestinationError);
  await assert.rejects(assertPublicDestination('http://169.254.169.254/latest/meta-data/'), /non-public address/);
  await assert.rejects(assertPublicDestination('http://[::1]:7243/'), NonPublicDestinationError);
  await assert.rejects(assertPublicDestination('https://empty.example/', { lookup: resolver }), /no addresses/);
  await assert.rejects(assertPublicDestination('file:///etc/passwd'), /protocol/);
  await assert.rejects(assertPublicDestination('https://internal.example/', {
    lookup: resolver,
    allowedExactIps: ['10.0.0.5'],
  }), NonPublicDestinationError, 'hostnames never unlock private addresses, even if the IP is allow-listed');
});

test('allows a private destination only when its IP literal is allow-listed exactly', async () => {
  const allowedExactIps = exactIpAllowList(['10.0.0.5:8443', '[fd00::1]:443']);
  await assertPublicDestination('https://10.0.0.5:8443/callback', { allowedExactIps });
  await assertPublicDestination('https://[fd00::1]/callback', { allowedExactIps });
  await assert.rejects(assertPublicDestination('https://10.0.0.6:8443/', { allowedExactIps }), NonPublicDestinationError);
});
