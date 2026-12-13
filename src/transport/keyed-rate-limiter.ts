import { performance } from 'node:perf_hooks';

interface Bucket {
  tokens: number;
  updatedAt: number;
}

export interface KeyedTokenBucketOptions {
  /** Tokens added per second. */
  ratePerSecond: number;
  /** Bucket capacity, i.e. the largest burst admitted after an idle period. */
  burst: number;
  /** Most keys tracked at once; the least recently used key is forgotten beyond this. */
  maxKeys?: number;
  now?: () => number;
}

/**
 * Token buckets keyed by caller-controlled strings (peers, namespace names). The key map is an LRU bounded by
 * `maxKeys`, so an attacker cycling through keys cannot grow memory without limit.
 */
export class KeyedTokenBucketLimiter {
  private readonly buckets = new Map<string, Bucket>();
  private readonly maxKeys: number;
  private readonly now: () => number;

  constructor(private readonly options: KeyedTokenBucketOptions) {
    if (!(options.ratePerSecond > 0) || !(options.burst >= 1)) {
      throw new Error('Token bucket limits require a positive rate and a burst of at least 1');
    }
    this.maxKeys = Math.max(1, options.maxKeys ?? 10_000);
    this.now = options.now ?? (() => performance.now());
  }

  get size(): number {
    return this.buckets.size;
  }

  /** Takes one token when available. */
  tryTake(key: string): boolean {
    const bucket = this.bucket(key);
    if (bucket.tokens < 1) return false;
    bucket.tokens -= 1;
    return true;
  }

  /** Whether the key has no token left, without consuming one. */
  isExhausted(key: string): boolean {
    const existing = this.buckets.get(key);
    if (!existing) return false;
    this.refill(existing);
    return existing.tokens < 1;
  }

  /** Consumes a token if one is left (recording an event such as a failed login). */
  record(key: string): void {
    const bucket = this.bucket(key);
    bucket.tokens = Math.max(0, bucket.tokens - 1);
  }

  /** Seconds until the next token is available for the key. */
  retryAfterSeconds(key: string): number {
    const bucket = this.buckets.get(key);
    if (!bucket || bucket.tokens >= 1) return 0;
    return Math.max(1, Math.ceil((1 - bucket.tokens) / this.options.ratePerSecond));
  }

  private bucket(key: string): Bucket {
    const existing = this.buckets.get(key);
    if (existing) {
      this.buckets.delete(key);
      this.buckets.set(key, existing);
      this.refill(existing);
      return existing;
    }
    while (this.buckets.size >= this.maxKeys) {
      const oldest = this.buckets.keys().next().value;
      if (oldest === undefined) break;
      this.buckets.delete(oldest);
    }
    const bucket = { tokens: this.options.burst, updatedAt: this.now() };
    this.buckets.set(key, bucket);
    return bucket;
  }

  private refill(bucket: Bucket): void {
    const now = this.now();
    const elapsedSeconds = Math.max(0, now - bucket.updatedAt) / 1000;
    bucket.tokens = Math.min(this.options.burst, bucket.tokens + elapsedSeconds * this.options.ratePerSecond);
    bucket.updatedAt = now;
  }
}

/** Removes the port from `host:port`, `[v6]:port`, or gRPC's unbracketed `v6:port` peer strings. */
export function peerHost(peer: string | undefined): string {
  if (!peer) return 'unknown';
  const value = peer.trim().replace(/^(?:ipv4|ipv6):/i, '');
  if (value.startsWith('[')) {
    const closing = value.indexOf(']');
    return closing > 0 ? value.slice(1, closing).toLowerCase() : value.toLowerCase();
  }
  const lastColon = value.lastIndexOf(':');
  if (lastColon < 0) return value.toLowerCase();
  return /^\d+$/.test(value.slice(lastColon + 1)) ? value.slice(0, lastColon).toLowerCase() : value.toLowerCase();
}
