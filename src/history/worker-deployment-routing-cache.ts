import { performance } from 'node:perf_hooks';

interface RoutingCacheEntry<T> {
  namespaceId: string;
  createdAt: number;
  value: T;
}

export interface WorkerDeploymentRoutingCacheLookup<T> {
  value: T;
  cacheHit: boolean;
}

export class WorkerDeploymentRoutingCache<T> {
  private readonly entries = new Map<string, RoutingCacheEntry<T>>();
  private readonly namespaceGenerations = new Map<string, number>();
  private readonly inFlightLoads = new Map<string, Promise<T>>();
  private readonly inFlightLoadCountsByNamespace = new Map<string, number>();

  get(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    ttlMs: number,
    maxSize: number,
  ): T | undefined {
    this.trim(maxSize);
    if (ttlMs <= 0) {
      this.entries.clear();
      return undefined;
    }
    if (maxSize <= 0) return undefined;

    const key = this.key(namespaceId, taskQueue, taskQueueType);
    const entry = this.entries.get(key);
    if (!entry) return undefined;
    if (performance.now() - entry.createdAt >= ttlMs) {
      this.entries.delete(key);
      return undefined;
    }

    this.entries.delete(key);
    this.entries.set(key, entry);
    return entry.value;
  }

  set(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    value: T,
    ttlMs: number,
    maxSize: number,
  ): void {
    this.trim(maxSize);
    if (ttlMs <= 0 || maxSize <= 0) return;

    const key = this.key(namespaceId, taskQueue, taskQueueType);
    this.entries.delete(key);
    while (this.entries.size >= maxSize) {
      const oldestKey = this.entries.keys().next().value as string | undefined;
      if (oldestKey === undefined) break;
      this.entries.delete(oldestKey);
    }
    this.entries.set(key, { namespaceId, createdAt: performance.now(), value });
  }

  async getOrLoad(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    ttlMs: number,
    maxSize: number,
    load: () => Promise<T>,
  ): Promise<WorkerDeploymentRoutingCacheLookup<T>> {
    const key = this.key(namespaceId, taskQueue, taskQueueType);
    const cached = this.get(namespaceId, taskQueue, taskQueueType, ttlMs, maxSize);
    if (cached !== undefined) return { value: cached, cacheHit: true };
    if (ttlMs <= 0 || maxSize <= 0) return { value: await load(), cacheHit: false };

    const generation = this.namespaceGenerations.get(namespaceId) ?? 0;
    const loadKey = JSON.stringify([key, generation]);
    let pending = this.inFlightLoads.get(loadKey);
    if (!pending) {
      pending = Promise.resolve().then(load);
      this.inFlightLoads.set(loadKey, pending);
      this.inFlightLoadCountsByNamespace.set(namespaceId,
        (this.inFlightLoadCountsByNamespace.get(namespaceId) ?? 0) + 1);
    }

    try {
      const value = await pending;
      if ((this.namespaceGenerations.get(namespaceId) ?? 0) === generation) {
        this.set(namespaceId, taskQueue, taskQueueType, value, ttlMs, maxSize);
      }
      return { value, cacheHit: false };
    } finally {
      if (this.inFlightLoads.get(loadKey) === pending) {
        this.inFlightLoads.delete(loadKey);
        const remainingLoads = (this.inFlightLoadCountsByNamespace.get(namespaceId) ?? 1) - 1;
        if (remainingLoads === 0) {
          this.inFlightLoadCountsByNamespace.delete(namespaceId);
          this.namespaceGenerations.delete(namespaceId);
        } else {
          this.inFlightLoadCountsByNamespace.set(namespaceId, remainingLoads);
        }
      }
    }
  }

  invalidateNamespace(namespaceId: string): void {
    if (this.inFlightLoadCountsByNamespace.has(namespaceId)) {
      this.namespaceGenerations.set(namespaceId, (this.namespaceGenerations.get(namespaceId) ?? 0) + 1);
    } else {
      this.namespaceGenerations.delete(namespaceId);
    }
    for (const [key, entry] of this.entries) {
      if (entry.namespaceId === namespaceId) this.entries.delete(key);
    }
  }

  private trim(maxSize: number): void {
    const limit = Math.max(0, Math.floor(maxSize));
    while (this.entries.size > limit) {
      const oldestKey = this.entries.keys().next().value as string | undefined;
      if (oldestKey === undefined) break;
      this.entries.delete(oldestKey);
    }
  }

  private key(namespaceId: string, taskQueue: string, taskQueueType: number): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType]);
  }
}
