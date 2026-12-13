import assert from 'node:assert/strict';
import type { IncomingHttpHeaders } from 'node:http';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import {
  replicationAuthConfigFromEnvironment,
  replicationClusterSecretsVariable,
  replicationRequestPath,
  ReplicationRequestVerifier,
  replicationSecretConfiguredFor,
  replicationSigningSecret,
  signReplicationRequest,
  type ReplicationAuthConfig,
} from '../src/transport/replication-auth.js';
import { launchServer, temporaryDataDirectory, type ServerProcess } from './support/server-process.js';

const eastKey = 'e'.repeat(40);
const westKey = 'w'.repeat(40);
const westPreviousKey = 'p'.repeat(40);
const sharedSecret = 's'.repeat(40);

function verifier(overrides: Partial<ReplicationAuthConfig> = {}): ReplicationRequestVerifier {
  return new ReplicationRequestVerifier({
    verificationSecrets: [],
    clusterSecrets: new Map([['east', [eastKey]], ['west', [westKey, westPreviousKey]]]),
    maxClockSkewMs: 60_000,
    maxConcurrentRequests: 2,
    maxRequestBytes: 1024,
    nonceCacheSize: 1_000,
    ...overrides,
  });
}

function signed(secret: string, sender: string, body = '{}'): IncomingHttpHeaders {
  return { ...signReplicationRequest(secret, sender, body), 'content-length': String(Buffer.byteLength(body)) };
}

function outcome(result: ReturnType<ReplicationRequestVerifier['verifyHeaders']>): string {
  return result.ok ? `ok:${result.sender}` : `${result.httpStatus}:${result.message}`;
}

test('a request signed with one cluster\'s key cannot authenticate as another cluster', () => {
  const inbound = verifier();
  assert.equal(outcome(inbound.verifyHeaders(signed(eastKey, 'west'))), '401:Invalid replication signature',
    'east cannot claim to be west');
  assert.equal(outcome(inbound.verifyHeaders(signed(westKey, 'east'))), '401:Invalid replication signature',
    'west cannot claim to be east');
  assert.equal(outcome(inbound.verifyHeaders(signed(eastKey, 'north'))), '401:Invalid replication signature',
    'a key does not authenticate a cluster that is not configured');
  assert.equal(outcome(inbound.verifyHeaders(signed(eastKey, 'east'))), 'ok:east');
  assert.equal(outcome(inbound.verifyHeaders(signed(westKey, 'west'))), 'ok:west');
});

test('per-cluster keys rotate: the first key signs and every listed key verifies', () => {
  const inbound = verifier();
  assert.equal(outcome(inbound.verifyHeaders(signed(westPreviousKey, 'west'))), 'ok:west', 'the previous key still verifies');
  const config = replicationAuthConfigFromEnvironment(1024, {
    [replicationClusterSecretsVariable]: JSON.stringify({ west: [westKey, westPreviousKey] }),
  })!;
  assert.equal(replicationSigningSecret(config, 'west'), westKey);
  assert.equal(replicationSigningSecret(config, 'east'), undefined, 'no key and no shared secret: nothing to sign with');
});

test('the legacy shared secret still authenticates clusters without their own key, and never one that has a key', () => {
  const inbound = verifier({ signingSecret: sharedSecret, verificationSecrets: [sharedSecret] });
  assert.equal(outcome(inbound.verifyHeaders(signed(sharedSecret, 'north'))), 'ok:north');
  assert.equal(outcome(inbound.verifyHeaders(signed(sharedSecret, 'west'))), '401:Invalid replication signature',
    'the shared secret cannot impersonate a cluster that has its own key');
  assert.equal(outcome(inbound.verifyHeaders(signed(westKey, 'north'))), '401:Invalid replication signature');

  const legacyOnly = replicationAuthConfigFromEnvironment(1024, { TEMPORAL_REPLICATION_SHARED_SECRET: sharedSecret })!;
  const legacy = new ReplicationRequestVerifier(legacyOnly);
  assert.equal(outcome(legacy.verifyHeaders(signed(sharedSecret, 'east'))), 'ok:east');
  assert.equal(replicationSigningSecret(legacyOnly, 'east'), sharedSecret);
  const mixed = replicationAuthConfigFromEnvironment(1024, {
    TEMPORAL_REPLICATION_SHARED_SECRET: sharedSecret,
    [replicationClusterSecretsVariable]: JSON.stringify({ west: westKey }),
  })!;
  assert.equal(replicationSigningSecret(mixed, 'west'), westKey);
  assert.equal(replicationSigningSecret(mixed, 'north'), sharedSecret);
});

test('reads per-cluster keys from TEMPORAL_REPLICATION_CLUSTER_SECRETS and rejects invalid entries without echoing keys', () => {
  const config = replicationAuthConfigFromEnvironment(1024, {
    [replicationClusterSecretsVariable]: JSON.stringify({ west: westKey, east: [eastKey, westPreviousKey, eastKey] }),
  }, { localClusterName: 'south' });
  assert.ok(config);
  assert.deepEqual([...config.clusterSecrets!], [['west', [westKey]], ['east', [eastKey, westPreviousKey]]]);
  assert.equal(config.signingSecret, undefined);
  assert.deepEqual(config.verificationSecrets, []);

  const shortKey = 'short-key-value';
  for (const [value, pattern] of [
    ['not json', /must be a JSON object/],
    ['["west"]', /must be a JSON object/],
    [JSON.stringify({ west: shortKey }), /"west" has a secret shorter than 32 bytes/],
    [JSON.stringify({ west: [] }), /"west" must be a secret or a non-empty list/],
    [JSON.stringify({ west: [westKey, 7] }), /"west" must be a secret or a non-empty list/],
    [JSON.stringify({ ' west': westKey }), /without surrounding whitespace/],
    [JSON.stringify({ south: westKey }), /names the local cluster/],
  ] as const) {
    assert.throws(() => replicationAuthConfigFromEnvironment(1024, { [replicationClusterSecretsVariable]: value },
      { localClusterName: 'south' }), (error: unknown) => error instanceof Error && pattern.test(error.message) &&
      !error.message.includes(shortKey) && !error.message.includes(westKey), value);
  }

  assert.equal(replicationSecretConfiguredFor('west', { [replicationClusterSecretsVariable]: JSON.stringify({ west: westKey }) }), true);
  assert.equal(replicationSecretConfiguredFor('east', { [replicationClusterSecretsVariable]: JSON.stringify({ west: westKey }) }), false);
  assert.equal(replicationSecretConfiguredFor('east', { TEMPORAL_REPLICATION_SHARED_SECRET: sharedSecret }), true);
  assert.equal(replicationSecretConfiguredFor('east', {}), false);
});

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      server.close(() => {
        if (address && typeof address === 'object') resolve(address.port);
        else reject(new Error('Unable to allocate a test port'));
      });
    });
  });
}

describe('replication endpoint with per-cluster keys', () => {
  const data = temporaryDataDirectory();
  let httpPort = 0;
  let server: ServerProcess | undefined;

  before(async () => {
    httpPort = await freePort();
    server = await launchServer({
      dataDirectory: data.path,
      environment: {
        TEMPORAL_PERSISTENCE_DRIVER: 'sqlite',
        TEMPORAL_DATABASE: join(data.path, 'temporal.sqlite'),
        TEMPORAL_HTTP_PORT: String(httpPort),
        TEMPORAL_REPLICATION_SHARED_SECRET: sharedSecret,
        [replicationClusterSecretsVariable]: JSON.stringify({ east: eastKey, west: [westKey, westPreviousKey] }),
      },
    });
  });

  after(async () => {
    await server?.stop('SIGKILL');
    data.remove();
  });

  /** Sends a signed but incomplete snapshot: 400 means it authenticated, 401 that it did not. */
  async function send(secret: string, sender: string): Promise<number> {
    const body = JSON.stringify({ senderClusterName: sender, snapshotSequence: 1 });
    const response = await fetch(`http://127.0.0.1:${httpPort}${replicationRequestPath}`, {
      method: 'POST',
      body,
      headers: { 'content-type': 'application/json', ...signReplicationRequest(secret, sender, body) },
    });
    await response.arrayBuffer();
    return response.status;
  }

  test('refuses cross-cluster impersonation and accepts each cluster\'s own key and the legacy shared secret', async () => {
    assert.equal(await send(eastKey, 'west'), 401, 'east\'s key cannot authenticate as west');
    assert.equal(await send(sharedSecret, 'west'), 401, 'the shared secret cannot authenticate a cluster with its own key');
    assert.equal(await send(eastKey, 'east'), 400);
    assert.equal(await send(westKey, 'west'), 400);
    assert.equal(await send(westPreviousKey, 'west'), 400, 'a previous key is accepted during rotation');
    assert.equal(await send(sharedSecret, 'north'), 400, 'the shared secret still authenticates unlisted clusters');
  });
});
