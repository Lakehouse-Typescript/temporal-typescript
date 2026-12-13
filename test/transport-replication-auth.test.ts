import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import type { IncomingHttpHeaders } from 'node:http';
import { test } from 'node:test';
import {
  replicationAuthConfigFromEnvironment,
  replicationHeaderNames,
  ReplicationBodyVerifier,
  ReplicationRequestVerifier,
  signReplicationRequest,
  type ReplicationAuthConfig,
} from '../src/transport/replication-auth.js';

const secret = 'a'.repeat(32);
const previousSecret = 'b'.repeat(32);
const config: ReplicationAuthConfig = {
  signingSecret: secret,
  verificationSecrets: [secret, previousSecret],
  maxClockSkewMs: 60_000,
  maxConcurrentRequests: 2,
  maxRequestBytes: 1024,
  nonceCacheSize: 1_000,
};

function requestHeaders(signed: Record<string, string>, body: string): IncomingHttpHeaders {
  return { ...signed, 'content-length': String(Buffer.byteLength(body)) };
}

test('accepts a correctly signed request and verifies the body digest while streaming', () => {
  const verifier = new ReplicationRequestVerifier(config);
  const body = '{"senderClusterName":"east","snapshotSequence":1,"snapshot":{}}';
  const now = Date.now();
  const verified = verifier.verifyHeaders(requestHeaders(signReplicationRequest(secret, 'east', body, now), body), now);
  assert.equal(verified.ok, true);
  if (!verified.ok) return;
  assert.equal(verified.sender, 'east');
  const bodyVerifier = new ReplicationBodyVerifier(verified.contentLength, verified.contentSha256);
  assert.equal(bodyVerifier.update(Buffer.from(body.slice(0, 10))), true);
  assert.equal(bodyVerifier.update(Buffer.from(body.slice(10))), true);
  assert.equal(bodyVerifier.matches(), true);
});

test('rejects a tampered body even when its length is unchanged', () => {
  const verifier = new ReplicationRequestVerifier(config);
  const body = '{"snapshot":1}';
  const verified = verifier.verifyHeaders(requestHeaders(signReplicationRequest(secret, 'east', body), body));
  assert.equal(verified.ok, true);
  if (!verified.ok) return;
  const bodyVerifier = new ReplicationBodyVerifier(verified.contentLength, verified.contentSha256);
  bodyVerifier.update(Buffer.from('{"snapshot":2}'));
  assert.equal(bodyVerifier.matches(), false);
  const longer = new ReplicationBodyVerifier(verified.contentLength, verified.contentSha256);
  assert.equal(longer.update(Buffer.from(`${body} `)), false, 'bodies longer than signed stop immediately');
});

test('rejects bad signatures, unknown secrets, and the legacy body-only signature before reading the body', () => {
  const verifier = new ReplicationRequestVerifier(config);
  const body = '{}';
  const signed = signReplicationRequest(secret, 'east', body);
  const forged = { ...signed, [replicationHeaderNames.signature]: '0'.repeat(64) };
  assert.deepEqual(verifier.verifyHeaders(requestHeaders(forged, body)), {
    ok: false, httpStatus: 401, message: 'Invalid replication signature',
  });
  const otherSecret = signReplicationRequest('c'.repeat(32), 'east', body);
  assert.equal(verifier.verifyHeaders(requestHeaders(otherSecret, body)).ok, false);
  const legacy = { [replicationHeaderNames.signature]: createHash('sha256').update(body).digest('hex') };
  assert.equal(verifier.verifyHeaders(requestHeaders(legacy, body)).ok, false);
  const relabeled = { ...signReplicationRequest(secret, 'east', body), [replicationHeaderNames.sender]: 'west' };
  assert.equal(verifier.verifyHeaders(requestHeaders(relabeled, body)).ok, false, 'the sender is covered by the signature');
});

test('accepts the previous secret during rotation', () => {
  const verifier = new ReplicationRequestVerifier(config);
  const body = '{}';
  assert.equal(verifier.verifyHeaders(requestHeaders(signReplicationRequest(previousSecret, 'east', body), body)).ok, true);
});

test('rejects replays and requests outside the clock-skew window', () => {
  const verifier = new ReplicationRequestVerifier(config);
  const body = '{}';
  const now = Date.now();
  const headers = requestHeaders(signReplicationRequest(secret, 'east', body, now), body);
  assert.equal(verifier.verifyHeaders(headers, now).ok, true);
  const replay = verifier.verifyHeaders(headers, now + 1_000);
  assert.equal(replay.ok, false);
  assert.match(replay.ok ? '' : replay.message, /already received/);
  const stale = verifier.verifyHeaders(requestHeaders(signReplicationRequest(secret, 'east', body, now - 120_000), body), now);
  assert.equal(stale.ok, false);
  assert.match(stale.ok ? '' : stale.message, /clock skew/);
  const future = verifier.verifyHeaders(requestHeaders(signReplicationRequest(secret, 'east', body, now + 120_000), body), now);
  assert.equal(future.ok, false);
});

test('enforces Content-Length and the size limit from headers alone', () => {
  const verifier = new ReplicationRequestVerifier(config);
  const body = 'x'.repeat(2048);
  const signed = signReplicationRequest(secret, 'east', body);
  const tooLarge = verifier.verifyHeaders(requestHeaders(signed, body));
  assert.deepEqual(tooLarge.ok ? undefined : tooLarge.httpStatus, 413);
  const chunked = verifier.verifyHeaders({ ...signReplicationRequest(secret, 'east', '{}'), 'transfer-encoding': 'chunked' });
  assert.equal(chunked.ok ? undefined : chunked.httpStatus, 411);
});

test('limits concurrent replication requests', () => {
  const verifier = new ReplicationRequestVerifier(config);
  const first = verifier.tryAcquire();
  const second = verifier.tryAcquire();
  assert.ok(first && second);
  assert.equal(verifier.tryAcquire(), undefined);
  first();
  first();
  assert.equal(verifier.activeRequests, 1, 'releasing twice frees only one slot');
  assert.ok(verifier.tryAcquire());
});

test('reads secrets and limits from the environment', () => {
  assert.equal(replicationAuthConfigFromEnvironment(1024, {}), undefined);
  assert.throws(() => replicationAuthConfigFromEnvironment(1024, { TEMPORAL_REPLICATION_SHARED_SECRET: 'short' }),
    /at least 32 bytes/);
  assert.throws(() => replicationAuthConfigFromEnvironment(1024, {
    TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS: previousSecret,
  }), /requires TEMPORAL_REPLICATION_SHARED_SECRET/);
  const loaded = replicationAuthConfigFromEnvironment(1024, {
    TEMPORAL_REPLICATION_SHARED_SECRET: secret,
    TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS: `${previousSecret},${secret}`,
    TEMPORAL_REPLICATION_MAX_CLOCK_SKEW: '2m',
    TEMPORAL_REPLICATION_MAX_CONCURRENT_REQUESTS: '8',
  });
  assert.deepEqual(loaded?.verificationSecrets, [secret, previousSecret]);
  assert.equal(loaded?.maxClockSkewMs, 120_000);
  assert.equal(loaded?.maxConcurrentRequests, 8);
});
