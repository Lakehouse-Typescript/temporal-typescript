import { performance } from 'node:perf_hooks';
import { status } from '@grpc/grpc-js';
import { temporal } from '../temporal-proto.js';
import { RpcError } from '../transport/grpc.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from './workflow-task-completion-pagination.js';

interface BusinessIdBucket {
  tokens: number;
  updatedAt: number;
  lastUsedAt: number;
  rate: number;
  capacity: number;
  reservations: number;
}

export interface BusinessIdReuseReservation {
  commit(): void;
  release(): void;
}

const exhaustedFailureType = 'temporal.api.errordetails.v1.ResourceExhaustedFailure';
const maximumBurstCapacity = Number.MAX_SAFE_INTEGER;

export class BusinessIdReuseLimiter {
  private readonly buckets = new Map<string, BusinessIdBucket>();
  private nextSweepAt = 0;
  private lastSweepTtl = -1;
  private cacheSettings: { size: number; ttlMs: number } | undefined;

  constructor(private readonly config: WorkflowTaskCompletionPaginationConfigProvider) {}

  initializeCacheSettings(): void {
    this.cacheSettings ??= this.readCacheSettings();
  }

  reserve(
    namespaceId: string,
    namespaceName: string,
    businessId: string,
    archetype: string | number,
  ): BusinessIdReuseReservation | undefined {
    const rate = this.config.businessIdReuseRateForNamespace(namespaceName);
    if (rate <= 0) return undefined;

    const burstRatio = this.config.businessIdReuseBurstRatioForNamespace(namespaceName);
    const { size: cacheSize, ttlMs: cacheTtl } = this.cacheOptions();
    const capacity = this.capacityFor(rate, burstRatio);
    const now = performance.now();
    const key = JSON.stringify([namespaceId, businessId, archetype]);

    this.sweepExpired(now, cacheTtl, cacheSize);
    let bucket = this.buckets.get(key);
    if (bucket && cacheTtl > 0 && bucket.reservations === 0 && now - bucket.lastUsedAt >= cacheTtl) {
      this.buckets.delete(key);
      bucket = undefined;
    }
    if (!bucket) {
      this.evictForNewEntry(cacheSize);
      bucket = {
        tokens: capacity,
        updatedAt: now,
        lastUsedAt: now,
        rate,
        capacity,
        reservations: 0,
      };
      this.buckets.set(key, bucket);
    } else {
      this.refill(bucket, now);
      bucket.rate = rate;
      bucket.capacity = capacity;
      bucket.tokens = Math.min(bucket.tokens, capacity);
      bucket.lastUsedAt = now;
      this.buckets.delete(key);
      this.buckets.set(key, bucket);
    }

    if (bucket.tokens < 1) {
      throw this.rateLimitError(namespaceName, businessId);
    }
    bucket.tokens -= 1;
    bucket.reservations += 1;

    let settled = false;
    const finish = (restoreToken: boolean): void => {
      if (settled) return;
      settled = true;
      const settledAt = performance.now();
      this.refill(bucket!, settledAt);
      bucket!.reservations = Math.max(0, bucket!.reservations - 1);
      if (restoreToken) bucket!.tokens = Math.min(bucket!.capacity, bucket!.tokens + 1);
      bucket!.lastUsedAt = settledAt;
      this.trim(this.cacheOptions().size);
    };
    return {
      commit: () => finish(false),
      release: () => finish(true),
    };
  }

  private capacityFor(rate: number, burstRatio: number): number {
    return Math.min(maximumBurstCapacity, Math.max(1, Math.floor(rate * burstRatio)));
  }

  private cacheOptions(): { size: number; ttlMs: number } {
    this.cacheSettings ??= this.readCacheSettings();
    return this.cacheSettings;
  }

  private readCacheSettings(): { size: number; ttlMs: number } {
    return {
      size: this.config.businessIdReuseLimiterCacheSize(),
      ttlMs: this.config.businessIdReuseLimiterCacheTTL(),
    };
  }

  private refill(bucket: BusinessIdBucket, now: number): void {
    const elapsedMs = Math.max(0, now - bucket.updatedAt);
    bucket.tokens = Math.min(bucket.capacity, bucket.tokens + elapsedMs * bucket.rate / 1_000);
    bucket.updatedAt = now;
  }

  private sweepExpired(now: number, ttl: number, cacheSize: number): void {
    if (ttl !== this.lastSweepTtl || now >= this.nextSweepAt) {
      for (const [key, bucket] of this.buckets) {
        if (ttl > 0 && bucket.reservations === 0 && now - bucket.lastUsedAt >= ttl) this.buckets.delete(key);
      }
      this.lastSweepTtl = ttl;
      this.nextSweepAt = now + (ttl > 0 ? Math.min(30_000, ttl) : 30_000);
    }
    this.trim(cacheSize);
  }

  private evictForNewEntry(maximumSize: number): void {
    if (this.buckets.size < maximumSize) return;
    for (const [key, bucket] of this.buckets) {
      if (bucket.reservations > 0) continue;
      this.buckets.delete(key);
      return;
    }
  }

  private trim(maximumSize: number): void {
    let excess = this.buckets.size - maximumSize;
    if (excess <= 0) return;
    for (const [key, bucket] of this.buckets) {
      if (bucket.reservations > 0) continue;
      this.buckets.delete(key);
      excess -= 1;
      if (excess === 0) return;
    }
  }

  private rateLimitError(namespaceName: string, businessId: string): RpcError {
    const detail = temporal.api.errordetails.v1.ResourceExhaustedFailure.encode({
      cause: temporal.api.enums.v1.ResourceExhaustedCause.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT,
      scope: temporal.api.enums.v1.ResourceExhaustedScope.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
    }).finish();
    return new RpcError(status.RESOURCE_EXHAUSTED,
      `Business ID reuse rate limit exceeded for namespace ${namespaceName} and ID ${businessId}`, [{
        typeUrl: `type.googleapis.com/${exhaustedFailureType}`,
        value: detail,
      }]);
  }
}
