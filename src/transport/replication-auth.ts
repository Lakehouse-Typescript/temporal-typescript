import { createHash, createHmac, randomBytes, timingSafeEqual, type Hash } from 'node:crypto';
import type { IncomingHttpHeaders } from 'node:http';
import { envDuration, envInteger, envList, type Environment } from '../config/env.js';
import { monotonicNow } from '../timers.js';

export const replicationSignatureVersion = 'v2';
export const replicationRequestPath = '/internal/replication/v1/snapshot';

export const replicationHeaderNames = {
  version: 'x-temporal-replication-signature-version',
  signature: 'x-temporal-replication-signature',
  timestamp: 'x-temporal-replication-timestamp',
  nonce: 'x-temporal-replication-nonce',
  sender: 'x-temporal-replication-sender',
  contentSha256: 'x-temporal-replication-content-sha256',
} as const;

export interface ReplicationAuthConfig {
  /**
   * Legacy shared secret (TEMPORAL_REPLICATION_SHARED_SECRET): signs outbound requests to clusters that have no key of
   * their own. Undefined when only per-cluster keys are configured.
   */
  signingSecret?: string;
  /**
   * Legacy shared secrets accepted from clusters that have no key of their own: the signing secret first, then
   * previous secrets during rotation.
   */
  verificationSecrets: string[];
  /**
   * Per-cluster keys (TEMPORAL_REPLICATION_CLUSTER_SECRETS), by remote cluster name. Each key is shared only by this
   * cluster and that remote cluster. The first key signs requests to the cluster; every key verifies requests that
   * claim to come from it, which allows rotation. The shared secret is never accepted for a cluster listed here.
   */
  clusterSecrets?: ReadonlyMap<string, readonly string[]>;
  maxClockSkewMs: number;
  maxConcurrentRequests: number;
  maxRequestBytes: number;
  nonceCacheSize: number;
}

export const replicationClusterSecretsVariable = 'TEMPORAL_REPLICATION_CLUSTER_SECRETS';

const minimumSecretBytes = 32;

/**
 * Parses TEMPORAL_REPLICATION_CLUSTER_SECRETS: a JSON object mapping each remote cluster name to its key, or to a list
 * of keys with the current key first, for example `{"west":"...","south":["<new>","<old>"]}`. Error messages never
 * include a key.
 */
function clusterSecretsFromEnvironment(env: Environment, localClusterName?: string): Map<string, string[]> {
  const raw = env[replicationClusterSecretsVariable]?.trim();
  const secrets = new Map<string, string[]>();
  if (!raw) return secrets;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`${replicationClusterSecretsVariable} must be a JSON object mapping cluster names to secrets`);
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`${replicationClusterSecretsVariable} must be a JSON object mapping cluster names to secrets`);
  }
  for (const [clusterName, value] of Object.entries(parsed)) {
    const label = `${replicationClusterSecretsVariable} entry ${JSON.stringify(clusterName)}`;
    if (!clusterName.trim() || clusterName !== clusterName.trim()) {
      throw new Error(`${label} must be a cluster name without surrounding whitespace`);
    }
    if (localClusterName !== undefined && clusterName === localClusterName) {
      throw new Error(`${label} names the local cluster; list only remote clusters`);
    }
    const keys = typeof value === 'string' ? [value] : value;
    if (!Array.isArray(keys) || keys.length === 0 || !keys.every(key => typeof key === 'string')) {
      throw new Error(`${label} must be a secret or a non-empty list of secrets`);
    }
    for (const key of keys as string[]) {
      if (Buffer.byteLength(key, 'utf8') < minimumSecretBytes) {
        throw new Error(`${label} has a secret shorter than ${minimumSecretBytes} bytes`);
      }
    }
    secrets.set(clusterName, [...new Set(keys as string[])]);
  }
  return secrets;
}

export function replicationAuthConfigFromEnvironment(
  maxRequestBytes: number,
  env: Environment = process.env,
  options: { localClusterName?: string } = {},
): ReplicationAuthConfig | undefined {
  const signingSecret = env.TEMPORAL_REPLICATION_SHARED_SECRET ?? '';
  const previousSecrets = envList('TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS', env);
  for (const [setting, secret] of [
    ['TEMPORAL_REPLICATION_SHARED_SECRET', signingSecret] as const,
    ...previousSecrets.map(secret => ['TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS', secret] as const),
  ]) {
    if (secret && Buffer.byteLength(secret, 'utf8') < minimumSecretBytes) {
      throw new Error(`${setting} must contain at least ${minimumSecretBytes} bytes`);
    }
  }
  if (!signingSecret && previousSecrets.length > 0) {
    throw new Error('TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS requires TEMPORAL_REPLICATION_SHARED_SECRET');
  }
  const clusterSecrets = clusterSecretsFromEnvironment(env, options.localClusterName);
  if (!signingSecret && clusterSecrets.size === 0) return undefined;
  return {
    ...(signingSecret ? { signingSecret } : {}),
    verificationSecrets: signingSecret
      ? [signingSecret, ...previousSecrets.filter(secret => secret !== signingSecret)]
      : [],
    clusterSecrets,
    maxClockSkewMs: envDuration('TEMPORAL_REPLICATION_MAX_CLOCK_SKEW', 5 * 60_000, { min: 1_000, max: 60 * 60_000 }, env),
    maxConcurrentRequests: envInteger('TEMPORAL_REPLICATION_MAX_CONCURRENT_REQUESTS', 4, { min: 1, max: 1024 }, env),
    maxRequestBytes,
    nonceCacheSize: envInteger('TEMPORAL_REPLICATION_NONCE_CACHE_SIZE', 200_000, { min: 1_000, max: 10_000_000 }, env),
  };
}

/**
 * The secret that signs requests to `peerClusterName`: its own current key, or the legacy shared secret when the
 * cluster has no key. Undefined when neither is configured.
 */
export function replicationSigningSecret(config: ReplicationAuthConfig, peerClusterName: string): string | undefined {
  return config.clusterSecrets?.get(peerClusterName)?.[0] ?? config.signingSecret;
}

/**
 * The secrets that may authenticate a request claiming to come from `senderClusterName`: its own keys when it has
 * any, so no other cluster's key or the shared secret can impersonate it, and otherwise the legacy shared secrets.
 */
export function replicationVerificationSecrets(config: ReplicationAuthConfig, senderClusterName: string): readonly string[] {
  return config.clusterSecrets?.get(senderClusterName) ?? config.verificationSecrets;
}

/**
 * True when this process can authenticate replication with `peerClusterName`, through a key of its own or the legacy
 * shared secret. Reads the environment; an invalid configuration has already stopped the server at startup.
 */
export function replicationSecretConfiguredFor(peerClusterName: string, env: Environment = process.env): boolean {
  const config = replicationAuthConfigFromEnvironment(0, env);
  return config !== undefined && replicationSigningSecret(config, peerClusterName) !== undefined;
}

function canonicalString(fields: {
  timestamp: string;
  nonce: string;
  sender: string;
  contentLength: number;
  contentSha256: string;
}): string {
  return [
    `TEMPORAL-REPLICATION-HMAC-SHA256-${replicationSignatureVersion.toUpperCase()}`,
    'POST',
    replicationRequestPath,
    fields.timestamp,
    fields.nonce,
    fields.sender,
    String(fields.contentLength),
    fields.contentSha256,
  ].join('\n');
}

function hmacHex(secret: string, value: string): string {
  return createHmac('sha256', secret).update(value).digest('hex');
}

/**
 * Signs a replication request. The signature covers a timestamp, a single-use nonce, the sender, and the body's
 * length and SHA-256 digest, so a receiver authenticates the request from its headers before reading the body.
 */
export function signReplicationRequest(
  secret: string,
  sender: string,
  body: string | Uint8Array,
  now = Date.now(),
  nonce = randomBytes(18).toString('base64url'),
): Record<string, string> {
  const bytes = typeof body === 'string' ? Buffer.from(body, 'utf8') : body;
  const contentSha256 = createHash('sha256').update(bytes).digest('hex');
  const timestamp = String(now);
  const signature = hmacHex(secret, canonicalString({
    timestamp,
    nonce,
    sender,
    contentLength: bytes.length,
    contentSha256,
  }));
  return {
    [replicationHeaderNames.version]: replicationSignatureVersion,
    [replicationHeaderNames.timestamp]: timestamp,
    [replicationHeaderNames.nonce]: nonce,
    // Cluster names are UTF-8; percent-encode so arbitrary names survive as HTTP header values.
    [replicationHeaderNames.sender]: encodeURIComponent(sender),
    [replicationHeaderNames.contentSha256]: contentSha256,
    [replicationHeaderNames.signature]: signature,
  };
}

export interface ReplicationRejection {
  ok: false;
  httpStatus: number;
  message: string;
}

export interface VerifiedReplicationHeaders {
  ok: true;
  sender: string;
  contentLength: number;
  contentSha256: Buffer;
}

function singleHeader(headers: IncomingHttpHeaders, name: string): string | undefined {
  const value = headers[name];
  if (Array.isArray(value)) return value.length === 1 ? value[0] : undefined;
  return value;
}

function reject(httpStatus: number, message: string): ReplicationRejection {
  return { ok: false, httpStatus, message };
}

/** Bounded set of recently seen nonces; expiry uses monotonic time for stable replay protection. */
class NonceCache {
  private readonly entryByNonce = new Map<string, NonceEntry>();
  private readonly expirationHeap: NonceEntry[] = [];

  constructor(private readonly capacity: number) {}

  /** Returns `replay` for a used nonce and `capacity` when no expired entry can be reclaimed. */
  remember(
    nonce: string,
    expiresAtMonotonicMs: number,
    nowMonotonicMs: number,
  ): 'remembered' | 'replay' | 'capacity' {
    this.removeExpired(nowMonotonicMs);
    if (this.entryByNonce.has(nonce)) return 'replay';
    if (this.entryByNonce.size >= this.capacity) return 'capacity';

    const entry = { nonce, expiresAtMonotonicMs };
    this.entryByNonce.set(nonce, entry);
    this.pushExpiration(entry);
    return 'remembered';
  }

  isReplay(nonce: string, nowMonotonicMs: number): boolean {
    this.removeExpired(nowMonotonicMs);
    return this.entryByNonce.has(nonce);
  }

  private removeExpired(nowMonotonicMs: number): void {
    while (this.expirationHeap[0] && this.expirationHeap[0].expiresAtMonotonicMs < nowMonotonicMs) {
      const expired = this.popEarliest()!;
      if (this.entryByNonce.get(expired.nonce) === expired) this.entryByNonce.delete(expired.nonce);
    }
  }

  private pushExpiration(entry: NonceEntry): void {
    let index = this.expirationHeap.length;
    this.expirationHeap.push(entry);
    while (index > 0) {
      const parentIndex = Math.floor((index - 1) / 2);
      const parent = this.expirationHeap[parentIndex]!;
      if (parent.expiresAtMonotonicMs <= entry.expiresAtMonotonicMs) break;
      this.expirationHeap[index] = parent;
      index = parentIndex;
    }
    this.expirationHeap[index] = entry;
  }

  private popEarliest(): NonceEntry | undefined {
    const earliest = this.expirationHeap[0];
    if (!earliest) return undefined;
    const last = this.expirationHeap.pop()!;
    if (this.expirationHeap.length === 0) return earliest;

    let index = 0;
    while (true) {
      const leftIndex = index * 2 + 1;
      const rightIndex = leftIndex + 1;
      if (leftIndex >= this.expirationHeap.length) break;
      const childIndex = rightIndex < this.expirationHeap.length &&
        this.expirationHeap[rightIndex]!.expiresAtMonotonicMs < this.expirationHeap[leftIndex]!.expiresAtMonotonicMs
        ? rightIndex : leftIndex;
      if (last.expiresAtMonotonicMs <= this.expirationHeap[childIndex]!.expiresAtMonotonicMs) break;
      this.expirationHeap[index] = this.expirationHeap[childIndex]!;
      index = childIndex;
    }
    this.expirationHeap[index] = last;
    return earliest;
  }

  get size(): number {
    return this.entryByNonce.size;
  }
}

/** Streams the body through SHA-256 and checks the signed length and digest once it ends. */
export class ReplicationBodyVerifier {
  private readonly hash: Hash = createHash('sha256');
  private received = 0;

  constructor(private readonly expectedLength: number, private readonly expectedSha256: Buffer) {}

  /** Returns false as soon as the body grows past its signed length. */
  update(chunk: Buffer): boolean {
    this.received += chunk.length;
    if (this.received > this.expectedLength) return false;
    this.hash.update(chunk);
    return true;
  }

  matches(): boolean {
    if (this.received !== this.expectedLength) return false;
    const digest = this.hash.digest();
    return digest.length === this.expectedSha256.length && timingSafeEqual(digest, this.expectedSha256);
  }
}

/**
 * Verifies inbound replication requests: authenticates the signed headers (timestamp window, nonce replay,
 * sender, length, digest) before any body bytes are buffered, and limits concurrent requests. The signature must
 * verify with a key of the cluster named as the sender (`replicationVerificationSecrets`).
 */
export class ReplicationRequestVerifier {
  private readonly nonces: NonceCache;
  private active = 0;

  constructor(private readonly config: ReplicationAuthConfig) {
    this.nonces = new NonceCache(config.nonceCacheSize);
  }

  get activeRequests(): number {
    return this.active;
  }

  /** Reserves a concurrency slot; returns undefined when every slot is in use. */
  tryAcquire(): (() => void) | undefined {
    if (this.active >= this.config.maxConcurrentRequests) return undefined;
    this.active += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.active -= 1;
    };
  }

  verifyHeaders(
    headers: IncomingHttpHeaders,
    now = Date.now(),
    admitBody?: (contentLength: number) => boolean,
  ): VerifiedReplicationHeaders | ReplicationRejection {
    if (singleHeader(headers, replicationHeaderNames.version) !== replicationSignatureVersion) {
      return reject(401, `Replication requests must use signature version ${replicationSignatureVersion}`);
    }
    const timestamp = singleHeader(headers, replicationHeaderNames.timestamp) ?? '';
    const nonce = singleHeader(headers, replicationHeaderNames.nonce) ?? '';
    const encodedSender = singleHeader(headers, replicationHeaderNames.sender) ?? '';
    const contentSha256 = (singleHeader(headers, replicationHeaderNames.contentSha256) ?? '').toLowerCase();
    const signature = singleHeader(headers, replicationHeaderNames.signature) ?? '';
    const lengthHeader = singleHeader(headers, 'content-length');
    if (!/^\d{1,16}$/.test(timestamp) || !/^[A-Za-z0-9_-]{16,128}$/.test(nonce) || !encodedSender ||
      encodedSender.length > 3_000 || !/^[\da-f]{64}$/.test(contentSha256) || !/^[\da-f]{64}$/i.test(signature)) {
      return reject(401, 'Replication request signature headers are missing or malformed');
    }
    if (lengthHeader === undefined || !/^\d{1,16}$/.test(lengthHeader)) {
      return reject(411, 'Replication requests require a Content-Length header');
    }
    if (headers['transfer-encoding'] !== undefined) {
      return reject(400, 'Replication requests must not use Transfer-Encoding');
    }
    const contentLength = Number(lengthHeader);
    if (contentLength > this.config.maxRequestBytes) {
      return reject(413, `Replication request exceeds ${this.config.maxRequestBytes} byte limit`);
    }
    let sender: string;
    try {
      sender = decodeURIComponent(encodedSender);
    } catch {
      return reject(401, 'Replication request signature headers are missing or malformed');
    }
    const canonical = canonicalString({ timestamp, nonce, sender, contentLength, contentSha256 });
    const provided = Buffer.from(signature, 'hex');
    // Only the claimed sender's own keys (or, for a cluster without keys, the legacy shared secrets) can authenticate
    // it, so a cluster cannot sign with its own key and claim another cluster's name.
    const authentic = replicationVerificationSecrets(this.config, sender).some(secret => {
      const expected = Buffer.from(hmacHex(secret, canonical), 'hex');
      return expected.length === provided.length && timingSafeEqual(expected, provided);
    });
    if (!authentic) return reject(401, 'Invalid replication signature');
    const signedAt = Number(timestamp);
    if (Math.abs(now - signedAt) > this.config.maxClockSkewMs) {
      return reject(401, 'Replication request timestamp is outside the allowed clock skew');
    }
    // Nonces stay remembered for the whole window in which the timestamp would still be accepted.
    const cacheKey = createHash('sha256').update(sender).update('\u0000').update(nonce).digest('base64url');
    const nonceNowMonotonicMs = monotonicNow();
    // Date.now() has millisecond resolution; retain the nonce through the last wall-clock tick that accepts its timestamp.
    const nonceExpiresAtMonotonicMs = nonceNowMonotonicMs +
      Math.max(0, signedAt + this.config.maxClockSkewMs - now) + 1;
    if (this.nonces.isReplay(cacheKey, nonceNowMonotonicMs)) {
      return reject(401, 'Replication request was already received');
    }
    if (admitBody && !admitBody(contentLength)) {
      return reject(503, 'Replication body capacity is full; retry later');
    }
    const nonceResult = this.nonces.remember(cacheKey, nonceExpiresAtMonotonicMs, nonceNowMonotonicMs);
    if (nonceResult === 'replay') {
      return reject(401, 'Replication request was already received');
    }
    if (nonceResult === 'capacity') {
      return reject(503, 'Replication replay protection is at capacity; retry later');
    }
    return { ok: true, sender, contentLength, contentSha256: Buffer.from(contentSha256, 'hex') };
  }
}

interface NonceEntry {
  nonce: string;
  expiresAtMonotonicMs: number;
}
