import { createHash, randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { Pool, type PoolClient } from 'pg';
import { HistoryShardOwnershipLostError } from '../domain.js';
import { leaseRefreshIntervalMs } from '../timers.js';
import {
  DEFAULT_HISTORY_SHARD_COUNT,
  HISTORY_SHARD_HASH_ALGORITHM,
  validateHistoryShardCount,
} from '../history/history-shards.js';
import { HistoryShardLeaseRefreshLogger } from './history-shard-lease-logging.js';
import { createPostgresPool, withPostgresTransaction } from './postgres.js';
import type { HistoryShardRange } from './store.js';

interface HistoryShardRow {
  shard_id: string | number;
  range_id: string | number;
  owner_id: string;
  lease_until: string | number;
  host_lease_until?: string | number;
}

interface HistoryHostRow {
  instance_id: string;
  lease_until: string | number;
}

export interface PostgresHistoryShardOptions {
  historyShardCount?: number;
  ownerId?: string;
  serviceAddress?: string;
  backgroundProcessor?: boolean;
  leaseMs?: number;
  debug?: boolean;
  ownsPool?: boolean;
}

export class PostgresHistoryShardCoordinator {
  private readonly leases = new Map<number, number>();
  private readonly everOwnedShardIds = new Set<number>();
  private readonly historyShardCount: number;
  private readonly ownerId: string;
  private readonly ownerInstanceId = randomUUID();
  private readonly serviceAddress: string | undefined;
  private readonly backgroundProcessor: boolean;
  private readonly leaseMs: number;
  private readonly ownsPool: boolean;
  private readonly refreshLogger = new HistoryShardLeaseRefreshLogger('history-shards');
  private refreshTimer: ReturnType<typeof setInterval> | undefined;
  private leaseRefresh: Promise<void> | undefined;
  private hasCompletedFirstRefresh = false;
  /** Set before the first statement that may register this host or claim a shard, whatever becomes of it. */
  private leaseRegistrationStarted = false;
  private closed = false;

  constructor(
    private readonly pool: Pool,
    options: PostgresHistoryShardOptions = {},
  ) {
    this.historyShardCount = options.historyShardCount ?? DEFAULT_HISTORY_SHARD_COUNT;
    this.ownerId = (options.ownerId ?? process.env.TEMPORAL_HISTORY_HOST_ID ??
      `${hostname()}-${process.pid}-${randomUUID()}`).trim();
    this.serviceAddress = options.serviceAddress?.trim() || undefined;
    this.backgroundProcessor = options.backgroundProcessor ?? true;
    this.leaseMs = options.leaseMs ?? Number(process.env.TEMPORAL_HISTORY_SHARD_LEASE_MS ?? 15_000);
    this.ownsPool = options.ownsPool ?? false;
    validateHistoryShardCount(this.historyShardCount);
    if (!this.ownerId) throw new Error('TEMPORAL_HISTORY_HOST_ID must not be empty');
    if (!Number.isSafeInteger(this.leaseMs) || this.leaseMs < 3_000) {
      throw new Error('TEMPORAL_HISTORY_SHARD_LEASE_MS must be an integer of at least 3000');
    }
  }

  static async connect(
    connectionString: string,
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
  ): Promise<PostgresHistoryShardCoordinator> {
    const poolSize = Number(process.env.TEMPORAL_HISTORY_PG_POOL_SIZE ?? 10);
    if (!Number.isSafeInteger(poolSize) || poolSize < 1) {
      throw new Error('TEMPORAL_HISTORY_PG_POOL_SIZE must be a positive safe integer');
    }
    const pool = createPostgresPool({
      connectionString,
      maxConnections: poolSize,
      applicationName: 'temporal-typescript-history',
      onIdleClientError: error => console.error('Unexpected idle PostgreSQL History client error', error),
    });
    const coordinator = new PostgresHistoryShardCoordinator(pool, { historyShardCount, ownsPool: true });
    try {
      await coordinator.start();
      return coordinator;
    } catch (error) {
      await coordinator.close();
      throw error;
    }
  }

  get numberOfShards(): number {
    return this.historyShardCount;
  }

  get hostId(): string {
    return this.ownerId;
  }

  async start(): Promise<void> {
    if (this.closed) throw new Error('History shard coordinator is closed');
    if (this.refreshTimer) return;
    await this.initialize();
    await this.refreshLeases();
    this.startLeaseRefresh();
  }

  ownsShard(shardId: number): Promise<boolean> {
    this.assertValidShardId(shardId);
    const rangeId = this.leases.get(shardId);
    if (rangeId === undefined || this.closed) return Promise.resolve(false);
    const query = this.serviceAddress
      ? this.pool.query<HistoryShardRow>(`SELECT shards.shard_id, shards.range_id, shards.owner_id, shards.lease_until,
          hosts.lease_until AS host_lease_until
        FROM history_shards AS shards JOIN history_hosts AS hosts
          ON hosts.owner_id = shards.owner_id AND hosts.instance_id = $2 AND hosts.lease_until > $3
        WHERE shards.shard_id = $1`, [shardId, this.ownerInstanceId, Date.now()])
      : this.pool.query<HistoryShardRow>(`SELECT shard_id, range_id, owner_id, lease_until
        FROM history_shards WHERE shard_id = $1`, [shardId]);
    return query.then(result => {
      const row = result.rows[0];
      const verifiedAt = Date.now();
      return Boolean(!this.closed && row && Number(row.range_id) === rangeId && row.owner_id === this.ownerId &&
        Number(row.lease_until) > verifiedAt &&
        (!this.serviceAddress || Number(row.host_lease_until) > verifiedAt));
    });
  }

  async ownsAllShards(): Promise<boolean> {
    if (this.closed || this.leases.size !== this.historyShardCount) return false;
    const now = Date.now();
    const result = this.serviceAddress
      ? await this.pool.query<HistoryShardRow>(`SELECT shards.shard_id, shards.range_id, shards.owner_id, shards.lease_until,
          hosts.lease_until AS host_lease_until
        FROM history_shards AS shards JOIN history_hosts AS hosts
          ON hosts.owner_id = shards.owner_id AND hosts.instance_id = $3 AND hosts.lease_until > $2
        WHERE shards.owner_id = $1 AND shards.lease_until > $2`, [this.ownerId, now, this.ownerInstanceId])
      : await this.pool.query<HistoryShardRow>(`SELECT shard_id, range_id, owner_id, lease_until
        FROM history_shards WHERE owner_id = $1 AND lease_until > $2`, [this.ownerId, now]);
    const verifiedAt = Date.now();
    if (this.closed || result.rowCount !== this.historyShardCount) return false;
    return result.rows.every(row => Number(row.lease_until) > verifiedAt &&
      (!this.serviceAddress || Number(row.host_lease_until) > verifiedAt) &&
      row.owner_id === this.ownerId &&
      this.leases.get(Number(row.shard_id)) === Number(row.range_id));
  }

  async ownsAnyShard(): Promise<boolean> {
    if (this.closed || this.leases.size === 0) return false;
    const now = Date.now();
    const sql = this.serviceAddress
      ? `SELECT shards.shard_id, shards.range_id, shards.owner_id, shards.lease_until,
          hosts.lease_until AS host_lease_until
        FROM history_shards AS shards JOIN history_hosts AS hosts
          ON hosts.owner_id = shards.owner_id AND hosts.instance_id = $3 AND hosts.lease_until > $2
        WHERE shards.owner_id = $1 AND shards.lease_until > $2`
      : `SELECT shard_id, range_id, owner_id, lease_until
        FROM history_shards WHERE owner_id = $1 AND lease_until > $2`;
    const values = this.serviceAddress ? [this.ownerId, now, this.ownerInstanceId] : [this.ownerId, now];
    const isOwned = (row: HistoryShardRow, verifiedAt: number): boolean => Number(row.lease_until) > verifiedAt &&
      (!this.serviceAddress || Number(row.host_lease_until) > verifiedAt) &&
      this.leases.get(Number(row.shard_id)) === Number(row.range_id);
    const first = await this.pool.query<HistoryShardRow>(`${sql} LIMIT 1`, values);
    if (this.closed || !first.rows.length) return false;
    if (isOwned(first.rows[0]!, Date.now())) return true;
    // A stale first lease can coexist with another shard that is still owned.
    const remaining = await this.pool.query<HistoryShardRow>(sql, values);
    const verifiedAt = Date.now();
    return !this.closed && remaining.rows.some(row => isOwned(row, verifiedAt));
  }

  async isClusterLeader(): Promise<boolean> {
    if (this.closed) return false;
    const result = await this.pool.query<{ owner_id: string; instance_id: string; lease_until: string | number }>(`SELECT owner_id, instance_id, lease_until FROM history_hosts
      WHERE runs_background_processors AND lease_until > $1 ORDER BY owner_id LIMIT 1`, [Date.now()]);
    const verifiedAt = Date.now();
    if (this.closed) return false;
    if (result.rows[0]) return Number(result.rows[0].lease_until) > verifiedAt &&
      result.rows[0].owner_id === this.ownerId && result.rows[0].instance_id === this.ownerInstanceId;
    return !this.serviceAddress && this.backgroundProcessor && await this.ownsAnyShard() && !this.closed;
  }

  async ownedShardIds(): Promise<number[]> {
    return (await this.ownedShardRanges()).map(range => range.shardId);
  }

  async ownedShardRanges(): Promise<HistoryShardRange[]> {
    if (this.closed || this.leases.size === 0) return [];
    const now = Date.now();
    const result = this.serviceAddress
      ? await this.pool.query<HistoryShardRow>(`SELECT shards.shard_id, shards.range_id, shards.owner_id, shards.lease_until,
          hosts.lease_until AS host_lease_until
        FROM history_shards AS shards JOIN history_hosts AS hosts
          ON hosts.owner_id = shards.owner_id AND hosts.instance_id = $3 AND hosts.lease_until > $2
        WHERE shards.owner_id = $1 AND shards.lease_until > $2 ORDER BY shards.shard_id`,
      [this.ownerId, now, this.ownerInstanceId])
      : await this.pool.query<HistoryShardRow>(`SELECT shard_id, range_id, owner_id, lease_until
        FROM history_shards WHERE owner_id = $1 AND lease_until > $2 ORDER BY shard_id`, [this.ownerId, now]);
    const verifiedAt = Date.now();
    if (this.closed) return [];
    return result.rows.filter(row => Number(row.lease_until) > verifiedAt &&
      (!this.serviceAddress || Number(row.host_lease_until) > verifiedAt) &&
      row.owner_id === this.ownerId && this.leases.get(Number(row.shard_id)) === Number(row.range_id))
      .map(row => ({ shardId: Number(row.shard_id), rangeId: Number(row.range_id) }));
  }

  async getShardOwnerAddress(shardId: number): Promise<string | undefined> {
    this.assertValidShardId(shardId);
    if (this.closed) return undefined;
    const result = await this.pool.query<{
      owner_id: string;
      service_address: string;
      shard_lease_until: string | number;
      host_lease_until: string | number;
    }>(`SELECT shards.owner_id, hosts.service_address,
        shards.lease_until AS shard_lease_until, hosts.lease_until AS host_lease_until
      FROM history_shards AS shards
      JOIN history_hosts AS hosts ON hosts.owner_id = shards.owner_id
      WHERE shards.shard_id = $1 AND shards.lease_until > $2 AND hosts.lease_until > $2`,
    [shardId, Date.now()]);
    const row = result.rows[0];
    const verifiedAt = Date.now();
    if (this.closed || !row || Number(row.shard_lease_until) <= verifiedAt ||
      Number(row.host_lease_until) <= verifiedAt) return undefined;
    return row.service_address;
  }

  async assertShardOwnership(client: PoolClient, shardId: number): Promise<void> {
    await this.assertShardLease(client, shardId, false);
  }

  private async assertShardLease(client: PoolClient, shardId: number, allowRemoteOwner: boolean): Promise<boolean> {
    this.assertValidShardId(shardId);
    const expectedRangeId = this.leases.get(shardId);
    if (this.closed) {
      throw new HistoryShardOwnershipLostError(shardId);
    }
    const result = await client.query<HistoryShardRow>(`SELECT shard_id, range_id, owner_id, lease_until
      FROM history_shards WHERE shard_id = $1 FOR UPDATE`, [shardId]);
    const now = Date.now();
    const row = result.rows[0];
    if (!row || Number(row.lease_until) <= now) {
      this.leases.delete(shardId);
      throw new HistoryShardOwnershipLostError(shardId, row?.owner_id);
    }
    const locallyOwned = expectedRangeId !== undefined && row.owner_id === this.ownerId &&
      Number(row.range_id) === expectedRangeId;
    if (!locallyOwned && (this.everOwnedShardIds.has(shardId) || !allowRemoteOwner || row.owner_id === this.ownerId)) {
      this.leases.delete(shardId);
      throw new HistoryShardOwnershipLostError(shardId, row.owner_id);
    }
    if (locallyOwned && this.serviceAddress) {
      const host = await client.query<HistoryHostRow>(`SELECT instance_id, lease_until FROM history_hosts
        WHERE owner_id = $1`, [this.ownerId]);
      const currentHost = host.rows[0];
      if (currentHost?.instance_id !== this.ownerInstanceId || Number(currentHost.lease_until) <= now) {
        this.leases.delete(shardId);
        throw new HistoryShardOwnershipLostError(shardId, row.owner_id);
      }
    }
    if (!locallyOwned) {
      const owner = await client.query<{ owner_id: string }>(`SELECT owner_id FROM history_hosts
        WHERE owner_id = $1 AND lease_until > $2`, [row.owner_id, now]);
      if (owner.rowCount !== 1) throw new HistoryShardOwnershipLostError(shardId, row.owner_id);
    }
    // Background refresh usually keeps the lease fresh. Renew here only as it approaches expiry.
    if (Number(row.lease_until) <= now + this.leaseMs / 2) {
      await client.query(`UPDATE history_shards SET lease_until = $1
        WHERE shard_id = $2 AND range_id = $3 AND owner_id = $4`, [now + this.leaseMs, shardId, row.range_id, row.owner_id]);
    }
    if (locallyOwned) this.leases.set(shardId, Number(row.range_id));
    return locallyOwned;
  }

  async withOwnedShardTransaction<T>(
    shardId: number,
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    return this.withOwnedShardsTransaction([shardId], operation);
  }

  async withOwnedShardsTransaction<T>(
    shardIds: number[],
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    const orderedShardIds = [...new Set(shardIds)].sort((left, right) => left - right);
    if (orderedShardIds.length === 0) throw new Error('At least one History shard is required for an owned transaction');
    for (const shardId of orderedShardIds) this.assertValidShardId(shardId);
    return withPostgresTransaction(this.pool, async client => {
      let ownsAtLeastOneShard = false;
      for (const shardId of orderedShardIds) {
        ownsAtLeastOneShard = await this.assertShardLease(client, shardId, orderedShardIds.length > 1) || ownsAtLeastOneShard;
      }
      if (!ownsAtLeastOneShard) {
        throw new HistoryShardOwnershipLostError(orderedShardIds[0]!);
      }
      return operation(client);
    });
  }

  /** Locks a set of locally owned shards in order and verifies every lease. */
  async withLocallyOwnedShardsTransaction<T>(
    shardIds: readonly number[],
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    const ids = [...new Set(shardIds)].sort((left, right) => left - right);
    if (ids.length === 0) throw new Error('At least one History shard is required for an owned transaction');
    for (const id of ids) this.assertValidShardId(id);
    return withPostgresTransaction(this.pool, async client => {
      if (this.closed) throw new HistoryShardOwnershipLostError(ids[0]!);
      const parameters = ids.map((_, index) => `$${index + 1}`).join(', ');
      const result = await client.query<HistoryShardRow>(`SELECT shard_id, range_id, owner_id, lease_until
        FROM history_shards WHERE shard_id IN (${parameters}) ORDER BY shard_id FOR UPDATE`, ids);
      const rows = new Map(result.rows.map(row => [Number(row.shard_id), row]));
      const now = Date.now();
      const renew: number[] = [];
      for (const id of ids) {
        const row = rows.get(id);
        const range = this.leases.get(id);
        if (!row || Number(row.lease_until) <= now || range === undefined ||
          row.owner_id !== this.ownerId || Number(row.range_id) !== range) {
          this.leases.delete(id);
          throw new HistoryShardOwnershipLostError(id, row?.owner_id);
        }
        if (Number(row.lease_until) <= now + this.leaseMs / 2) renew.push(id);
      }
      if (this.serviceAddress) {
        const host = await client.query<HistoryHostRow>(`SELECT instance_id, lease_until FROM history_hosts
          WHERE owner_id = $1`, [this.ownerId]);
        const current = host.rows[0];
        if (current?.instance_id !== this.ownerInstanceId || Number(current.lease_until) <= now) {
          for (const id of ids) this.leases.delete(id);
          throw new HistoryShardOwnershipLostError(ids[0]!, this.ownerId);
        }
      }
      if (renew.length > 0) {
        const renewedIds = renew.map((_, index) => `$${index + 3}`).join(', ');
        await client.query(`UPDATE history_shards SET lease_until = $1
          WHERE owner_id = $2 AND shard_id IN (${renewedIds})`, [now + this.leaseMs, this.ownerId, ...renew]);
      }
      return operation(client);
    });
  }

  async withActiveShardLeasesTransaction<T>(
    shardIds: number[],
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    const orderedShardIds = [...new Set(shardIds)].sort((left, right) => left - right);
    if (orderedShardIds.length === 0) throw new Error('At least one History shard is required for an active-owner transaction');
    for (const shardId of orderedShardIds) this.assertValidShardId(shardId);
    return withPostgresTransaction(this.pool, async client => {
      for (const shardId of orderedShardIds) await this.assertShardLease(client, shardId, true);
      return operation(client);
    });
  }

  async refreshLeases(): Promise<void> {
    if (this.closed) throw new Error('History shard coordinator is closed');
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

  private async refreshLeasesOnce(): Promise<void> {
    if (this.closed) throw new Error('History shard coordinator is closed');
    const now = Date.now();
    const leaseUntil = now + this.leaseMs;
    const nextLeases = new Map<number, number>();
    try {
      await withPostgresTransaction(this.pool, async client => {
        this.leaseRegistrationStarted = true;
        let fenceOwnedRanges = !this.hasCompletedFirstRefresh;
        if (this.serviceAddress) {
          await client.query(`INSERT INTO history_hosts(owner_id, service_address, lease_until, runs_background_processors, instance_id)
            VALUES ($1, $2, $3, $4, $5) ON CONFLICT(owner_id) DO NOTHING`,
          [this.ownerId, this.serviceAddress, leaseUntil, this.backgroundProcessor, this.ownerInstanceId]);
          const hostResult = await client.query<HistoryHostRow>(`SELECT instance_id, lease_until FROM history_hosts
            WHERE owner_id = $1 FOR UPDATE`, [this.ownerId]);
          const host = hostResult.rows[0];
          if (!host) throw new Error(`History host ${this.ownerId} could not register its lease`);
          if (host.instance_id !== this.ownerInstanceId && Number(host.lease_until) > now) {
            throw new Error(`History host ID ${this.ownerId} is already active in another process; configure a unique TEMPORAL_HISTORY_HOST_ID`);
          }
          fenceOwnedRanges ||= host.instance_id !== this.ownerInstanceId;
          await client.query(`UPDATE history_hosts SET service_address = $2, lease_until = $3,
              runs_background_processors = $4, instance_id = $5
            WHERE owner_id = $1`,
          [this.ownerId, this.serviceAddress, leaseUntil, this.backgroundProcessor, this.ownerInstanceId]);
        }
        await client.query('DELETE FROM history_hosts WHERE lease_until <= $1', [now]);
        const hostResult = await client.query<{ owner_id: string }>(`SELECT owner_id FROM history_hosts
          WHERE lease_until > $1 ORDER BY owner_id`, [now]);
        const ownerIds = hostResult.rows.map(row => row.owner_id);
        if (ownerIds.length === 0 && !this.serviceAddress) ownerIds.push(this.ownerId);
        const activeOwners = new Set(ownerIds);
        const assignedShardIds: number[] = [];
        for (let shardId = 1; shardId <= this.historyShardCount; shardId += 1) {
          if (this.ownerForShard(shardId, ownerIds) === this.ownerId) assignedShardIds.push(shardId);
        }
        const result = await client.query<HistoryShardRow>(`SELECT shard_id, range_id, owner_id, lease_until
          FROM history_shards WHERE owner_id = $1 OR shard_id = ANY($2::bigint[])
          ORDER BY shard_id FOR UPDATE`, [this.ownerId, assignedShardIds]);
        // The rows are locked, so each group below is renewed, released or claimed with one
        // statement instead of one per shard; the guards in each WHERE repeat what was read.
        const renew: number[] = [];
        const release: number[] = [];
        const claim: number[] = [];
        for (const row of result.rows) {
          const shardId = Number(row.shard_id);
          const desiredOwnerId = this.ownerForShard(shardId, ownerIds);
          if (row.owner_id === this.ownerId && desiredOwnerId === this.ownerId) renew.push(shardId);
          else if (row.owner_id === this.ownerId) release.push(shardId);
          else if (desiredOwnerId === this.ownerId && (Number(row.lease_until) <= now || !activeOwners.has(row.owner_id))) {
            claim.push(shardId);
          }
        }
        if (renew.length > 0) {
          const renewed = await client.query<HistoryShardRow>(`UPDATE history_shards SET lease_until = $1,
              range_id = range_id + ${fenceOwnedRanges ? '1' : '0'}
            WHERE owner_id = $2 AND shard_id = ANY($3::bigint[])
            RETURNING shard_id, range_id, owner_id, lease_until`,
          [leaseUntil, this.ownerId, renew]);
          for (const row of renewed.rows) nextLeases.set(Number(row.shard_id), Number(row.range_id));
        }
        if (release.length > 0) {
          await client.query(`UPDATE history_shards SET lease_until = 0
            WHERE owner_id = $1 AND shard_id = ANY($2::bigint[])`, [this.ownerId, release]);
        }
        if (claim.length > 0) {
          const claimed = await client.query<HistoryShardRow>(`UPDATE history_shards
            SET range_id = range_id + 1, owner_id = $1, lease_until = $2
            WHERE shard_id = ANY($3::bigint[]) AND owner_id <> $1
              AND (lease_until <= $4 OR NOT EXISTS (
                SELECT 1 FROM history_hosts
                WHERE history_hosts.owner_id = history_shards.owner_id AND history_hosts.lease_until > $4))
            RETURNING shard_id, range_id, owner_id, lease_until`,
          [this.ownerId, leaseUntil, claim, now]);
          for (const row of claimed.rows) nextLeases.set(Number(row.shard_id), Number(row.range_id));
        }
      });
      this.leases.clear();
      for (const [shardId, rangeId] of nextLeases) {
        this.leases.set(shardId, rangeId);
        this.everOwnedShardIds.add(shardId);
      }
      this.hasCompletedFirstRefresh = true;
    } catch (error) {
      this.leases.clear();
      throw error;
    }
  }

  /**
   * Stops renewing and hands every shard this owner holds back immediately: leases and the host
   * registration are expired (lease_until = 0, independent of clock skew between hosts), so a
   * successor claims the shards on its first refresh instead of waiting for the lease to run out.
   * Shard rows are matched by the range this process last owned, so a stale process cannot release
   * a successor's lease after a takeover. Without a started registration there is nothing to release.
   */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.refreshTimer) clearInterval(this.refreshTimer);
    try {
      await this.leaseRefresh?.catch(() => undefined);
      const leases = [...this.leases];
      this.leases.clear();
      if (this.leaseRegistrationStarted) {
        await this.releaseLeases(leases).catch(error => {
          console.error(`[history-shards] lease release failed for host=${this.ownerId}`, error);
        });
      }
    } finally {
      if (this.ownsPool) await this.pool.end();
    }
  }

  private async releaseLeases(leases: readonly (readonly [number, number])[]): Promise<void> {
    await withPostgresTransaction(this.pool, async client => {
      if (leases.length > 0) {
        const pairs = leases.map((_, index) => `($${index * 2 + 2}, $${index * 2 + 3})`).join(', ');
        const values: unknown[] = [this.ownerId];
        for (const [shardId, rangeId] of leases) values.push(shardId, rangeId);
        await client.query(`UPDATE history_shards SET lease_until = 0 WHERE owner_id = $1
          AND (shard_id, range_id) IN (${pairs})`, values);
      }
      if (this.serviceAddress) {
        await client.query(`UPDATE history_hosts SET lease_until = 0 WHERE owner_id = $1 AND service_address = $2
          AND instance_id = $3`, [this.ownerId, this.serviceAddress, this.ownerInstanceId]);
      }
    });
  }

  /**
   * Creates the shard tables once per schema fingerprint. On an up-to-date database a start only
   * reads the cluster configuration: `CREATE INDEX/ALTER TABLE … IF NOT EXISTS` still lock the
   * (hot) lease tables in PostgreSQL even when there is nothing to do.
   */
  private async initialize(): Promise<void> {
    const marker = `history-shards-schema:${createHash('sha256')
      .update(String(PostgresHistoryShardCoordinator.prototype.applyShardSchema)).digest('hex').slice(0, 40)}`;
    let stored: { number_of_shards: string | number; hash_algorithm: string; marked: string | number } | undefined;
    // Connects outside the try block: a database that cannot be reached is not one without tables.
    const client = await this.pool.connect();
    try {
      const result = await client.query<{ number_of_shards: string | number; hash_algorithm: string; marked: string | number }>(
        `SELECT number_of_shards, hash_algorithm,
          (SELECT COUNT(*) FROM temporal_history_schema_migrations WHERE migration_id = $1) AS marked
        FROM history_cluster_config WHERE singleton_id = 1`, [marker]);
      stored = result.rows[0];
    } catch {
      // The shard tables or the migrations table do not exist yet.
    } finally {
      client.release();
    }
    if (stored && Number(stored.marked) > 0) {
      this.assertClusterConfig(stored);
      return;
    }
    await withPostgresTransaction(this.pool, async client => {
      // Hosts starting together on an empty database would otherwise race in CREATE TABLE IF NOT
      // EXISTS (PostgreSQL reports a duplicate pg_type row). Same lock as the History schema setup.
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', ['temporal-typescript-history-schema']);
      await this.applyShardSchema(client);
      await client.query(`CREATE TABLE IF NOT EXISTS temporal_history_schema_migrations (
        migration_id text PRIMARY KEY,
        completed_at bigint NOT NULL
      )`);
      await client.query(`INSERT INTO temporal_history_schema_migrations(migration_id, completed_at)
        VALUES ($1, $2) ON CONFLICT(migration_id) DO NOTHING`, [marker, Date.now()]);
    });
  }

  private assertClusterConfig(row: { number_of_shards: string | number; hash_algorithm: string } | undefined): void {
    if (!row || Number(row.number_of_shards) !== this.historyShardCount ||
      row.hash_algorithm !== HISTORY_SHARD_HASH_ALGORITHM) {
      throw new Error(`History shard configuration mismatch: database uses ${row?.number_of_shards ?? 'unknown'} shards with ${row?.hash_algorithm ?? 'unknown'}, process requested ${this.historyShardCount} shards with ${HISTORY_SHARD_HASH_ALGORITHM}`);
    }
  }

  private async applyShardSchema(client: PoolClient): Promise<void> {
    {
      await client.query(`CREATE TABLE IF NOT EXISTS history_cluster_config (
        singleton_id integer PRIMARY KEY CHECK (singleton_id = 1),
        number_of_shards bigint NOT NULL,
        hash_algorithm text NOT NULL
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS history_shards (
        shard_id bigint PRIMARY KEY,
        range_id bigint NOT NULL,
        owner_id text NOT NULL,
        lease_until bigint NOT NULL
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS history_hosts (
        owner_id text PRIMARY KEY,
        service_address text NOT NULL,
        lease_until bigint NOT NULL,
        runs_background_processors boolean NOT NULL DEFAULT false,
        instance_id text NOT NULL DEFAULT ''
      )`);
      await client.query(`ALTER TABLE history_hosts
        ADD COLUMN IF NOT EXISTS runs_background_processors boolean NOT NULL DEFAULT false`);
      await client.query(`ALTER TABLE history_hosts
        ADD COLUMN IF NOT EXISTS instance_id text NOT NULL DEFAULT ''`);
      await client.query(`CREATE INDEX IF NOT EXISTS history_hosts_lease
        ON history_hosts(lease_until, owner_id)`);
      await client.query(`INSERT INTO history_cluster_config(singleton_id, number_of_shards, hash_algorithm)
        VALUES (1, $1, $2) ON CONFLICT(singleton_id) DO NOTHING`,
      [this.historyShardCount, HISTORY_SHARD_HASH_ALGORITHM]);
      const stored = await client.query<{ number_of_shards: string | number; hash_algorithm: string }>(
        `SELECT number_of_shards, hash_algorithm FROM history_cluster_config WHERE singleton_id = 1 FOR UPDATE`,
      );
      this.assertClusterConfig(stored.rows[0]);
      await client.query(`INSERT INTO history_shards(shard_id, range_id, owner_id, lease_until)
        SELECT shard_id, 0, '', 0 FROM generate_series(1, $1::bigint) AS shards(shard_id)
        ON CONFLICT(shard_id) DO NOTHING`, [this.historyShardCount]);
      await client.query(`CREATE INDEX IF NOT EXISTS history_shards_owner_lease
        ON history_shards(owner_id, lease_until, shard_id)`);
    }
  }

  private startLeaseRefresh(): void {
    this.refreshTimer = setInterval(() => {
      void this.refreshLeases().catch(() => undefined);
    }, leaseRefreshIntervalMs(this.leaseMs));
    this.refreshTimer.unref();
  }

  private assertValidShardId(shardId: number): void {
    if (!Number.isSafeInteger(shardId) || shardId < 1 || shardId > this.historyShardCount) {
      throw new RangeError(`History shard ID ${shardId} is outside the configured range`);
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
}
