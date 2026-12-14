import { createHash, randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { forEachConcurrent } from '../async-concurrency.js';
import { HistoryShardOwnershipLostError } from '../domain.js';
import { leaseRefreshIntervalMs } from '../timers.js';
import { HistoryShardLeaseRefreshLogger } from './history-shard-lease-logging.js';
import {
  DEFAULT_HISTORY_SHARD_COUNT,
  HISTORY_SHARD_HASH_ALGORITHM,
  validateHistoryShardCount,
} from '../history/history-shards.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';
import { compareStringsOrdinal } from '../string-order.js';
import {
  CassandraHistoryShardStore,
  decodeCassandraHistoryShardInfo,
  encodeCassandraHistoryShardInfo,
} from './cassandra-history-shards.js';
import type { HistoryShardInfo } from './store.js';

const MEMBERSHIP_PARTITION = 0;
const HISTORY_HOST_READ_PAGE_SIZE = 500;
const CONFIG_ID = 1;
const INITIAL_SHARD_RANGE_ID = 0n;
const INITIAL_SHARD_OWNER = '';
const INSERT_CLUSTER_CONFIG = `INSERT INTO ts_history_cluster_config(
    config_id, history_shard_count, shard_hash_algorithm
  ) VALUES (?, ?, ?) IF NOT EXISTS`;
const GET_CLUSTER_CONFIG = `SELECT history_shard_count, shard_hash_algorithm
  FROM ts_history_cluster_config WHERE config_id = ?`;
const INSERT_HOST_IF_ABSENT = `INSERT INTO ts_history_hosts(
    membership_partition, owner_id, service_address, lease_until, runs_background_processors, instance_id
  ) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS USING TTL ?`;
const UPDATE_HOST_IF_CURRENT = `UPDATE ts_history_hosts USING TTL ?
  SET service_address = ?, lease_until = ?, runs_background_processors = ?, instance_id = ?
  WHERE membership_partition = ? AND owner_id = ? IF lease_until = ?`;
const LIST_HOSTS = `SELECT owner_id, service_address, lease_until, runs_background_processors, instance_id
  FROM ts_history_hosts WHERE membership_partition = ?`;
const GET_HOST = `SELECT owner_id, service_address, lease_until, runs_background_processors, instance_id
  FROM ts_history_hosts WHERE membership_partition = ? AND owner_id = ?`;
const DELETE_HOST_IF_CURRENT = `DELETE FROM ts_history_hosts
  WHERE membership_partition = ? AND owner_id = ? IF lease_until = ? AND instance_id = ?`;
const DELETE_HOST_IF_INSTANCE = `DELETE FROM ts_history_hosts
  WHERE membership_partition = ? AND owner_id = ? IF instance_id = ?`;

interface CassandraHistoryHost {
  ownerId: string;
  serviceAddress: string;
  leaseUntil: number;
  runsBackgroundProcessors: boolean;
  instanceId: string;
}

export interface CassandraHistoryShardCoordinatorOptions {
  historyShardCount?: number;
  ownerId?: string;
  serviceAddress?: string;
  backgroundProcessor?: boolean;
  leaseMs?: number;
  debug?: boolean;
}

function timestampMs(value: unknown, field: string): number {
  if (value instanceof Date) {
    const time = value.getTime();
    if (Number.isSafeInteger(time)) return time;
  } else if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return value;
  }
  throw new TypeError(`Cassandra History ${field} must be a valid timestamp`);
}

function hostRecord(row: Record<string, unknown> | undefined, now = Date.now()): CassandraHistoryHost | undefined {
  if (!row) return undefined;
  if (row.lease_until === null || row.lease_until === undefined) return undefined;
  const leaseUntil = timestampMs(row.lease_until, 'host lease');
  if (leaseUntil <= now) return undefined;
  if (typeof row.owner_id !== 'string' || typeof row.service_address !== 'string' ||
    typeof row.runs_background_processors !== 'boolean') {
    throw new TypeError('Cassandra History membership row has invalid host fields');
  }
  return {
    ownerId: row.owner_id,
    serviceAddress: row.service_address,
    leaseUntil,
    runsBackgroundProcessors: row.runs_background_processors,
    instanceId: typeof row.instance_id === 'string' ? row.instance_id : '',
  };
}

function shardRangeAfter(rangeId: bigint): bigint {
  const current = cassandraInt64(rangeId, 'shard range_id');
  const next = current + 1n;
  return cassandraInt64(next, 'next shard range_id');
}

/** Assigns History shards across live TypeScript History hosts using Cassandra-backed leases and range fencing. */
export class CassandraHistoryShardCoordinator {
  private readonly historyShardCount: number;
  private readonly ownerId: string;
  private readonly ownerInstanceId = randomUUID();
  private readonly serviceAddress: string;
  private readonly backgroundProcessor: boolean;
  private readonly leaseMs: number;
  private readonly debug: boolean;
  private readonly shardStore: CassandraHistoryShardStore;
  private readonly refreshLogger = new HistoryShardLeaseRefreshLogger('cassandra-history-shards');
  private readonly leases = new Map<number, bigint>();
  private hasCompleteLeaseSnapshot = false;
  private refreshTimer: ReturnType<typeof setInterval> | undefined;
  private leaseRefresh: Promise<void> | undefined;
  private hostLeaseUntil = 0;
  private hostRegistered = false;
  private closed = false;

  constructor(
    private readonly connection: CassandraConnection,
    options: CassandraHistoryShardCoordinatorOptions = {},
  ) {
    this.historyShardCount = options.historyShardCount ?? DEFAULT_HISTORY_SHARD_COUNT;
    this.ownerId = (options.ownerId ?? process.env.TEMPORAL_HISTORY_HOST_ID ??
      `${hostname()}-${process.pid}-${randomUUID()}`).trim();
    this.serviceAddress = options.serviceAddress?.trim() ?? '';
    this.backgroundProcessor = options.backgroundProcessor ?? true;
    this.leaseMs = options.leaseMs ?? Number(process.env.TEMPORAL_HISTORY_SHARD_LEASE_MS ?? 15_000);
    this.debug = options.debug ?? process.env.TEMPORAL_HISTORY_SHARD_DEBUG === 'true';
    this.shardStore = new CassandraHistoryShardStore(connection);
    validateHistoryShardCount(this.historyShardCount);
    if (!this.ownerId) throw new Error('TEMPORAL_HISTORY_HOST_ID must not be empty');
    if (!Number.isSafeInteger(this.leaseMs) || this.leaseMs < 3_000) {
      throw new Error('TEMPORAL_HISTORY_SHARD_LEASE_MS must be an integer of at least 3000');
    }
  }

  get numberOfShards(): number {
    return this.historyShardCount;
  }

  get hostId(): string {
    return this.ownerId;
  }

  async start(): Promise<void> {
    if (this.closed) throw new Error('Cassandra History shard coordinator is closed');
    if (this.refreshTimer) return;
    await this.initialize();
    await this.refreshLeases();
    if (this.closed) throw new Error('Cassandra History shard coordinator is closed');
    this.refreshTimer = setInterval(() => {
      void this.refreshLeases().catch(() => undefined);
    }, leaseRefreshIntervalMs(this.leaseMs));
    this.refreshTimer.unref();
  }

  async ownsShard(shardId: number): Promise<boolean> {
    return (await this.ownedShardRangeId(shardId)) !== undefined;
  }

  async ownedShardRangeId(shardId: number): Promise<bigint | undefined> {
    this.assertValidShardId(shardId);
    const rangeId = this.leases.get(shardId);
    if (rangeId === undefined || this.closed || this.hostLeaseUntil <= Date.now()) return undefined;
    const info = await this.shardStore.getShardInfo(shardId);
    const verifiedAt = Date.now();
    const owned = !this.closed && this.hostLeaseUntil > verifiedAt && this.leases.get(shardId) === rangeId &&
      info?.owner === this.ownerId && info.rangeId === rangeId;
    if (!owned) this.leases.delete(shardId);
    return owned ? rangeId : undefined;
  }

  async ownsAllShards(): Promise<boolean> {
    if (this.closed || this.hostLeaseUntil <= Date.now() || this.leases.size !== this.historyShardCount) return false;
    const expectedLeases = [...this.leases];
    for (const [shardId, rangeId] of expectedLeases) {
      if (this.closed || this.hostLeaseUntil <= Date.now()) return false;
      const info = await this.shardStore.getShardInfo(shardId);
      if (info?.owner !== this.ownerId || info.rangeId !== rangeId || this.leases.get(shardId) !== rangeId) {
        if (this.leases.get(shardId) === rangeId) this.leases.delete(shardId);
        return false;
      }
    }
    return !this.closed && this.hostLeaseUntil > Date.now() && this.leases.size === this.historyShardCount &&
      expectedLeases.every(([shardId, rangeId]) => this.leases.get(shardId) === rangeId);
  }

  async ownsAnyShard(): Promise<boolean> {
    if (this.closed || this.hostLeaseUntil <= Date.now()) return false;
    for (const shardId of [...this.leases.keys()]) {
      if (await this.ownsShard(shardId)) return true;
    }
    return false;
  }

  async isClusterLeader(): Promise<boolean> {
    const now = Date.now();
    if (this.closed || this.hostLeaseUntil <= now) return false;
    const owners = await this.activeHosts(now, false);
    const verifiedAt = Date.now();
    if (this.closed || this.hostLeaseUntil <= verifiedAt) return false;
    const activeOwners = owners.filter(host => host.leaseUntil > verifiedAt);
    const currentHost = activeOwners.find(host => host.ownerId === this.ownerId);
    if (!currentHost || currentHost.instanceId !== this.ownerInstanceId || !currentHost.runsBackgroundProcessors) {
      return false;
    }
    const leader = activeOwners.find(host => host.runsBackgroundProcessors);
    return leader?.ownerId === this.ownerId && leader.instanceId === this.ownerInstanceId;
  }

  async ownedShardIds(): Promise<number[]> {
    if (this.closed || this.hostLeaseUntil <= Date.now()) return [];
    const shardIds = [...this.leases.keys()].sort((left, right) => left - right);
    return !this.closed && this.hostLeaseUntil > Date.now() ? shardIds : [];
  }

  async getShardOwnerAddress(shardId: number): Promise<string | undefined> {
    this.assertValidShardId(shardId);
    const info = await this.shardStore.getShardInfo(shardId);
    if (!info?.owner) return undefined;
    const result = await this.connection.execute(GET_HOST, [MEMBERSHIP_PARTITION, info.owner]);
    const host = hostRecord(result.rows[0] as Record<string, unknown> | undefined);
    if (this.closed || !host || host.leaseUntil <= Date.now() || !host.serviceAddress) return undefined;
    return host.serviceAddress;
  }

  async getHistoryShardInfo(shardId: number): Promise<HistoryShardInfo | undefined> {
    this.assertValidShardId(shardId);
    const info = await this.shardStore.getShardInfo(shardId);
    if (!info) return undefined;
    const result = info.owner
      ? await this.connection.execute(GET_HOST, [MEMBERSHIP_PARTITION, info.owner])
      : undefined;
    const host = result ? hostRecord(result.rows[0] as Record<string, unknown> | undefined) : undefined;
    const rangeId = Number(info.rangeId);
    if (!Number.isSafeInteger(rangeId)) throw new RangeError(`Cassandra History shard ${shardId} range_id exceeds the History API limit`);
    return {
      shardId,
      rangeId,
      ownerId: info.owner,
      leaseUntil: host && host.leaseUntil > Date.now() ? host.leaseUntil : 0,
    };
  }

  async refreshLeases(): Promise<void> {
    if (this.closed) throw new Error('Cassandra History shard coordinator is closed');
    if (this.leaseRefresh) return this.leaseRefresh;
    const refresh = this.refreshLeasesOnce();
    this.leaseRefresh = refresh;
    try {
      await refresh;
      this.refreshLogger.recovered(this.ownerId);
    } catch (error) {
      this.refreshLogger.failure(this.ownerId, error);
      throw error;
    } finally {
      if (this.leaseRefresh === refresh) this.leaseRefresh = undefined;
    }
  }

  private async registerHostLease(leaseUntil: number, now: number): Promise<void> {
    const ttlSeconds = Math.max(1, Math.ceil((this.leaseMs * 3) / 1_000));
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const inserted = await this.connection.execute(INSERT_HOST_IF_ABSENT, [
        MEMBERSHIP_PARTITION,
        this.ownerId,
        this.serviceAddress,
        new Date(leaseUntil),
        this.backgroundProcessor,
        this.ownerInstanceId,
        ttlSeconds,
      ], this.connection.conditionalOptions());
      if (inserted.wasApplied()) {
        this.hostRegistered = true;
        this.hostLeaseUntil = leaseUntil;
        return;
      }

      const current = await this.connection.execute(GET_HOST, [MEMBERSHIP_PARTITION, this.ownerId]);
      const row = current.rows[0] as Record<string, unknown> | undefined;
      if (!row) continue;
      const currentLeaseUntil = timestampMs(row.lease_until, 'host lease');
      const currentInstanceId = typeof row.instance_id === 'string' ? row.instance_id : '';
      if (currentLeaseUntil > now && currentInstanceId !== this.ownerInstanceId) {
        throw new Error(`History host ID ${this.ownerId} is already active in another process; configure a unique TEMPORAL_HISTORY_HOST_ID`);
      }
      const updated = await this.connection.execute(UPDATE_HOST_IF_CURRENT, [
        ttlSeconds,
        this.serviceAddress,
        new Date(leaseUntil),
        this.backgroundProcessor,
        this.ownerInstanceId,
        MEMBERSHIP_PARTITION,
        this.ownerId,
        new Date(currentLeaseUntil),
      ], this.connection.conditionalOptions());
      if (updated.wasApplied()) {
        this.hostRegistered = true;
        this.hostLeaseUntil = leaseUntil;
        return;
      }
    }
    throw new Error(`History host lease changed repeatedly while registering ${this.ownerId}`);
  }

  private async refreshLeasesOnce(): Promise<void> {
    if (this.closed) throw new Error('Cassandra History shard coordinator is closed');
    const now = Date.now();
    const leaseUntil = now + this.leaseMs;
    const previousLeaseUntil = this.hostLeaseUntil;
    const nextLeases = new Map<number, bigint>();
    try {
      await this.registerHostLease(leaseUntil, now);
      const owners = await this.activeHosts(now);
      const ownerIds = owners.map(host => host.ownerId);
      const activeOwnerIds = new Set(ownerIds);
      const shardIds = this.hasCompleteLeaseSnapshot
        ? [...new Set([
          ...this.leases.keys(),
          ...Array.from({ length: this.historyShardCount }, (_, index) => index + 1)
            .filter(shardId => this.ownerForShard(shardId, ownerIds) === this.ownerId),
        ])].sort((left, right) => left - right)
        : Array.from({ length: this.historyShardCount }, (_, index) => index + 1);
      await forEachConcurrent(shardIds, 16, async shardId => {
        const record = await this.shardStore.getOrCreateShard(shardId, () => {
          const data = encodeCassandraHistoryShardInfo({
            shardId,
            rangeId: INITIAL_SHARD_RANGE_ID,
            owner: INITIAL_SHARD_OWNER,
          });
          return { rangeId: INITIAL_SHARD_RANGE_ID, data, encoding: 'proto3' };
        });
        const info = decodeCassandraHistoryShardInfo(record.data);
        const desiredOwnerId = this.ownerForShard(shardId, ownerIds);
        if (info.owner === this.ownerId) {
          if (desiredOwnerId === this.ownerId) {
            if (!this.hasCompleteLeaseSnapshot) {
              const bumped = await this.tryUpdateShardInfo(shardId, info.rangeId, {
                shardId,
                rangeId: shardRangeAfter(info.rangeId),
                owner: this.ownerId,
              });
              if (bumped) nextLeases.set(shardId, bumped.rangeId);
            } else {
              nextLeases.set(shardId, info.rangeId);
            }
          } else {
            await this.tryUpdateShardOwner(shardId, info.rangeId, INITIAL_SHARD_OWNER);
          }
          return;
        }
        if (desiredOwnerId !== this.ownerId || info.owner && activeOwnerIds.has(info.owner)) return;
        const nextRangeId = shardRangeAfter(info.rangeId);
        const updated = await this.tryUpdateShardInfo(shardId, info.rangeId, {
          shardId,
          rangeId: nextRangeId,
          owner: this.ownerId,
        });
        if (updated) nextLeases.set(shardId, updated.rangeId);
      });
      this.leases.clear();
      for (const [shardId, rangeId] of nextLeases) this.leases.set(shardId, rangeId);
      this.hasCompleteLeaseSnapshot = true;
    } catch (error) {
      this.leases.clear();
      this.hasCompleteLeaseSnapshot = false;
      this.hostLeaseUntil = 0;
      let cleanupError: unknown;
      for (const expectedLeaseUntil of new Set([leaseUntil, previousLeaseUntil].filter(value => value > 0))) {
        try {
          const removed = await this.connection.execute(DELETE_HOST_IF_CURRENT, [
            MEMBERSHIP_PARTITION,
            this.ownerId,
            new Date(expectedLeaseUntil),
            this.ownerInstanceId,
          ], this.connection.conditionalOptions());
          if (removed.wasApplied()) break;
        } catch (expireError) {
          cleanupError ??= expireError;
        }
      }
      if (cleanupError && this.debug) {
        console.error(`[cassandra-history-shards] unable to remove failed host lease for host=${this.ownerId}`, cleanupError);
      }
      throw error;
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.refreshTimer) clearInterval(this.refreshTimer);
    await this.leaseRefresh?.catch(() => undefined);
    const leases = [...this.leases];
    this.leases.clear();
    let closeError: unknown;
    for (const [shardId, rangeId] of leases) {
      try {
        await this.tryUpdateShardOwner(shardId, rangeId, INITIAL_SHARD_OWNER);
      } catch (error) {
        closeError ??= error;
      }
    }
    if (this.hostRegistered) {
      try {
        await this.connection.execute(DELETE_HOST_IF_INSTANCE, [
          MEMBERSHIP_PARTITION,
          this.ownerId,
          this.ownerInstanceId,
        ], this.connection.conditionalOptions());
        this.hostLeaseUntil = 0;
      } catch (error) {
        closeError ??= error;
      }
    }
    if (closeError) throw closeError;
  }

  private async initialize(): Promise<void> {
    const inserted = await this.connection.execute(INSERT_CLUSTER_CONFIG, [
      CONFIG_ID,
      this.historyShardCount,
      HISTORY_SHARD_HASH_ALGORITHM,
    ], this.connection.conditionalOptions());
    if (inserted.wasApplied()) {
      return;
    }
    const result = await this.connection.execute(GET_CLUSTER_CONFIG, [CONFIG_ID]);
    const row = result.rows[0];
    const storedShardCount = Number(row?.history_shard_count);
    const storedHashAlgorithm = row?.shard_hash_algorithm;
    if (storedShardCount !== this.historyShardCount || storedHashAlgorithm !== HISTORY_SHARD_HASH_ALGORITHM) {
      throw new Error(`History shard configuration mismatch: Cassandra uses ${storedShardCount || 'unknown'} shards with ${String(storedHashAlgorithm ?? 'unknown')}, process requested ${this.historyShardCount} shards with ${HISTORY_SHARD_HASH_ALGORITHM}`);
    }
  }

  private async activeHosts(now: number, includeLocalIfMissing = true): Promise<CassandraHistoryHost[]> {
    const hosts: CassandraHistoryHost[] = [];
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(LIST_HOSTS, [MEMBERSHIP_PARTITION], {
        fetchSize: HISTORY_HOST_READ_PAGE_SIZE,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows) {
        const host = hostRecord(row as Record<string, unknown>, now);
        if (host) hosts.push(host);
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    if (includeLocalIfMissing && this.hostLeaseUntil > now && !hosts.some(host => host.ownerId === this.ownerId)) {
      hosts.push({
        ownerId: this.ownerId,
        serviceAddress: this.serviceAddress,
        leaseUntil: this.hostLeaseUntil,
        runsBackgroundProcessors: this.backgroundProcessor,
        instanceId: this.ownerInstanceId,
      });
    }
    return hosts.sort((left, right) => compareStringsOrdinal(left.ownerId, right.ownerId));
  }

  private async tryUpdateShardOwner(
    shardId: number,
    rangeId: bigint,
    owner: string,
  ): Promise<void> {
    const nextRangeId = shardRangeAfter(rangeId);
    await this.tryUpdateShardInfo(shardId, rangeId, { shardId, rangeId: nextRangeId, owner });
  }

  private async tryUpdateShardInfo(
    shardId: number,
    rangeId: bigint,
    next: { shardId: number; rangeId: bigint; owner: string },
  ): Promise<{ rangeId: bigint } | undefined> {
    try {
      const updated = await this.shardStore.updateShardInfo(shardId, rangeId, next);
      return { rangeId: updated.rangeId };
    } catch (error) {
      if (error instanceof HistoryShardOwnershipLostError) return undefined;
      throw error;
    }
  }

  private ownerForShard(shardId: number, ownerIds: string[]): string | undefined {
    let selectedOwner: string | undefined;
    let selectedScore: Buffer | undefined;
    for (const ownerId of ownerIds) {
      const score = createHash('sha256').update(`${shardId}\0${ownerId}`).digest();
      if (!selectedScore || Buffer.compare(score, selectedScore) > 0) {
        selectedOwner = ownerId;
        selectedScore = score;
      }
    }
    return selectedOwner;
  }

  private assertValidShardId(shardId: number): void {
    if (!Number.isSafeInteger(shardId) || shardId < 1 || shardId > this.historyShardCount) {
      throw new RangeError(`History shard ID ${shardId} is outside the configured range`);
    }
  }
}
