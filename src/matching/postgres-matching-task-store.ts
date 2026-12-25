import { randomBytes } from 'node:crypto';
import { hostname } from 'node:os';
import { Pool, type PoolClient } from 'pg';
import type { LeasedTask, MatchingTaskKind, MatchingTaskSnapshot } from '../domain.js';
import { compareStringsOrdinal } from '../string-order.js';
import { leaseRefreshIntervalMs } from '../timers.js';
import { chasmActivityTaskToken, parseChasmActivityTaskId } from './chasm-activity-task.js';
import {
  DEFAULT_HISTORY_SHARD_COUNT,
  HISTORY_SHARD_HASH_ALGORITHM,
  validateHistoryShardCount,
  workflowHistoryShardId,
} from '../history/history-shards.js';
import { createPostgresPool, ensurePostgresColumns, withPostgresTransaction } from '../persistence/postgres.js';
import {
  allocateMatchingTaskPass,
  MatchingFairnessProbeCache,
  matchingFairCandidates,
  matchingFairnessCandidatePageSize,
  isValidMatchingTaskFairnessWeight,
  matchingTaskFairnessFinish,
  matchingTaskFairnessPassDitherOffset,
  matchingTaskFairnessVirtualTime,
  matchingTaskFairnessVirtualTimeKey,
  matchingTaskFairnessWeight,
  matchingTaskKindsForQueueType,
  matchingTaskQueueType,
  matchingTaskPollerHistoryMs,
  type MatchingTaskCandidatePage,
  type MatchingTaskCandidatePageQuery,
  type AsyncMatchingTaskStore,
  type MatchingTaskLeaseOptions,
  type MatchingTaskPollerOptions,
  type MatchingTaskQueueQuery,
  type MatchingTaskQueueRecord,
  type MatchingTaskQueueUserDataRecord,
  type MatchingTaskQueueUserDataReplicationOutboxRecord,
  type WorkerVersioningProjectionApplyResult,
} from './matching-task-store.js';
import {
  matchingTaskQueueNearestActiveAncestor,
  matchingTaskPartitionIndex,
  matchingTaskQueueParentPartitionIndex,
  matchingTaskQueuePartitionCount,
} from './task-queue-partitions.js';
import { MatchingTaskQueueChangeNotifier } from './task-queue-change-notifier.js';
import {
  matchingPartitionOwnerFor,
  type MatchingPartitionOwner,
  type MatchingServiceHost,
} from './matching-partition-ownership.js';

export interface PostgresMatchingHostOptions {
  hostId?: string;
  hostName?: string;
  address?: string;
  leaseMs?: number;
}

const defaultMatchingHostLeaseMs = 15_000;

interface MatchingTaskRow {
  id: string;
  temporal_task_id: string | number | null;
  namespace_id: string;
  poll_namespace_id: string;
  workflow_id: string;
  run_id: string;
  history_shard_id: number;
  task_kind: MatchingTaskKind;
  task_queue: string;
  scheduled_event_id: number;
  available_at: number;
  created_at: number;
  attempt: number;
  priority_key: number;
  partition_id: number;
  subqueue_index: number;
  task_pass: string | number;
  fairness_key: string;
  fairness_weight: number;
  state: 'queued' | 'leased' | 'started';
  task_token: string | null;
  lease_owner: string | null;
  lease_until: number | null;
  started_event_id: number | null;
  history_revision: number;
  timeout_type: NonNullable<MatchingTaskSnapshot['timeoutType']> | null;
  trigger_event_id: number | null;
  query_id: string | null;
  callback_delivery_id: string | null;
  callback_delivery_attempt: number | null;
  reset_attempt: number;
  versioning_revision_number: number;
}

const matchingCandidateTaskColumns = `id, namespace_id, poll_namespace_id, workflow_id, run_id, history_shard_id,
  task_kind, task_queue, scheduled_event_id, available_at, created_at, attempt, priority_key, partition_id,
  fairness_key, started_event_id, history_revision, timeout_type, trigger_event_id, query_id,
  callback_delivery_id, callback_delivery_attempt, reset_attempt, versioning_revision_number`;

interface BucketState {
  tokens: number;
  updatedAt: number;
}

const numericTaskFields = [
  'history_shard_id', 'scheduled_event_id', 'available_at', 'created_at', 'attempt', 'priority_key',
  'partition_id', 'subqueue_index', 'fairness_weight', 'started_event_id', 'history_revision', 'trigger_event_id',
  'callback_delivery_attempt', 'reset_attempt', 'versioning_revision_number', 'lease_until',
] as const;

function taskRow(row: Record<string, unknown>): MatchingTaskRow {
  const result = { ...row } as unknown as MatchingTaskRow;
  for (const field of numericTaskFields) {
    const value = result[field];
    if (value !== null && value !== undefined) {
      (result as unknown as Record<string, unknown>)[field] = Number(value);
    }
  }
  return result;
}

const toLeasedTask = (row: MatchingTaskRow, token: string, owner: string, leaseUntil: number, attempt: number): LeasedTask => ({
  id: row.id,
  partitionId: row.partition_id,
  historyShardId: row.history_shard_id,
  namespaceId: row.namespace_id,
  workflowId: row.workflow_id,
  runId: row.run_id,
  kind: row.task_kind,
  taskQueue: row.task_queue,
  ...(row.poll_namespace_id !== row.namespace_id ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
  scheduledEventId: row.scheduled_event_id,
  availableAt: row.available_at,
  taskToken: token,
  leaseOwner: owner,
  leaseUntil,
  attempt,
  matchingTaskRevision: row.history_revision,
  ...(row.started_event_id === null ? {} : { startedEventId: row.started_event_id }),
  ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type }),
  ...(row.trigger_event_id === null ? {} : { triggerEventId: row.trigger_event_id }),
  ...(row.query_id === null ? {} : { queryId: row.query_id }),
  ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
  ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: row.callback_delivery_attempt }),
  ...(row.reset_attempt ? { resetAttempt: true } : {}),
  versioningRevisionNumber: row.versioning_revision_number,
});

function positiveInt64(value: unknown): boolean {
  if (typeof value !== 'string' || !/^[1-9][0-9]*$/.test(value)) return false;
  try { return BigInt(value) <= 9_223_372_036_854_775_807n; } catch { return false; }
}

const taskKinds = ['workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback'] as const;

export class PostgresMatchingTaskStore implements AsyncMatchingTaskStore {
  readonly supportsSmallFifoCandidateReads = true;
  private readonly pool: Pool;
  private readonly ownsPool: boolean;
  private readonly historyShardCount: number;
  private readonly taskQueueChanges = new MatchingTaskQueueChangeNotifier();
  private readonly fairnessProbes = new MatchingFairnessProbeCache();
  private notificationPool: Pool | undefined = undefined;
  private notificationClient: PoolClient | undefined = undefined;
  private notificationReconnectTimer: ReturnType<typeof setTimeout> | undefined = undefined;
  private matchingHostLeaseTimer: ReturnType<typeof setInterval> | undefined = undefined;
  private matchingHostLeaseRefresh: Promise<void> | undefined;
  /** Set before the first statement that may register this host, whatever becomes of it. */
  private matchingHostRegistrationStarted = false;
  private readonly matchingHostId: string;
  private readonly matchingHostInstanceId = randomBytes(16).toString('hex');
  private readonly matchingHostName: string;
  private readonly matchingServiceAddress: string;
  private readonly matchingHostLeaseMs: number;
  private closed = false;

  constructor(
    pool: Pool,
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
    ownsPool = false,
    hostOptions: PostgresMatchingHostOptions = {},
  ) {
    validateHistoryShardCount(historyShardCount);
    this.pool = pool;
    this.historyShardCount = historyShardCount;
    this.ownsPool = ownsPool;
    this.matchingHostId = (hostOptions.hostId ?? process.env.TEMPORAL_MATCHING_HOST_ID ??
      `${hostname()}-${process.pid}-${randomBytes(12).toString('hex')}`).trim();
    this.matchingHostName = (hostOptions.hostName ?? process.env.TEMPORAL_MATCHING_OWNER_HOSTNAME ?? hostname()).trim();
    this.matchingServiceAddress = (hostOptions.address ?? process.env.TEMPORAL_MATCHING_SERVICE_ADVERTISE_ADDRESS ??
      process.env.TEMPORAL_MATCHING_ADDRESS ?? '127.0.0.1:7235').trim();
    this.matchingHostLeaseMs = hostOptions.leaseMs ?? Number(process.env.TEMPORAL_MATCHING_HOST_LEASE_MS ?? defaultMatchingHostLeaseMs);
    if (!this.matchingHostId || !this.matchingHostName || !this.matchingServiceAddress) {
      throw new Error('Matching host ID, name, and service address must be configured');
    }
    if (!Number.isSafeInteger(this.matchingHostLeaseMs) || this.matchingHostLeaseMs < 3_000) {
      throw new Error('TEMPORAL_MATCHING_HOST_LEASE_MS must be an integer of at least 3000');
    }
  }

  static async connect(
    connectionString: string,
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
    hostOptions: PostgresMatchingHostOptions = {},
  ): Promise<PostgresMatchingTaskStore> {
    const poolSize = Number(process.env.TEMPORAL_MATCHING_PG_POOL_SIZE ?? 10);
    if (!Number.isSafeInteger(poolSize) || poolSize < 1) {
      throw new Error('TEMPORAL_MATCHING_PG_POOL_SIZE must be a positive safe integer');
    }
    const pool = createPostgresPool({
      connectionString,
      maxConnections: poolSize,
      applicationName: 'temporal-typescript-matching',
      onIdleClientError: error => console.error('Unexpected idle PostgreSQL Matching client error', error),
    });
    const notificationPool = createPostgresPool({
      connectionString,
      maxConnections: 1,
      applicationName: 'temporal-typescript-matching-listener',
      onIdleClientError: error => console.error('Unexpected PostgreSQL Matching listener error', error),
    });
    return PostgresMatchingTaskStore.connectWithPool(pool, historyShardCount, hostOptions, {
      ownsPool: true,
      notificationPool,
    });
  }

  static async connectWithPool(
    pool: Pool,
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
    hostOptions: PostgresMatchingHostOptions = {},
    options: { ownsPool?: boolean; notificationPool?: Pool } = {},
  ): Promise<PostgresMatchingTaskStore> {
    let store: PostgresMatchingTaskStore | undefined;
    try {
      store = new PostgresMatchingTaskStore(pool, historyShardCount, options.ownsPool ?? false, hostOptions);
      store.notificationPool = options.notificationPool;
      await store.initialize();
      await store.refreshMatchingHostLease();
      store.startMatchingHostLeaseRefresh();
      if (store.notificationPool) await store.startNotificationListener();
      return store;
    } catch (error) {
      if (store) await store.close();
      else {
        await options.notificationPool?.end();
        if (options.ownsPool) await pool.end();
      }
      throw error;
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.taskQueueChanges.close();
    if (this.matchingHostLeaseTimer) clearInterval(this.matchingHostLeaseTimer);
    this.matchingHostLeaseTimer = undefined;
    try {
      await this.matchingHostLeaseRefresh?.catch(() => undefined);
      if (this.matchingHostRegistrationStarted) await this.releaseMatchingHostLease();
    } catch (error) {
      console.error('Unable to release PostgreSQL Matching host lease', error);
    }
    if (this.notificationReconnectTimer) clearTimeout(this.notificationReconnectTimer);
    this.notificationReconnectTimer = undefined;
    const notificationClient = this.notificationClient;
    this.notificationClient = undefined;
    notificationClient?.release(true);
    await this.notificationPool?.end();
    if (this.ownsPool) await this.pool.end();
  }

  async getTaskQueueChangeVersion(namespaceId: string, taskQueue: string): Promise<number> {
    return this.taskQueueChanges.getVersion(namespaceId, taskQueue);
  }

  waitForTaskQueueChange(
    namespaceId: string,
    taskQueue: string,
    afterVersion: number,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<void> {
    return this.taskQueueChanges.waitForChange(namespaceId, taskQueue, afterVersion, timeoutMs, signal);
  }

  async getTaskQueuePartitionOwners(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<MatchingPartitionOwner[]> {
    return this.transaction(async client => {
      if (!await this.ensureNamespaceActiveInsideTransaction(client, namespaceId)) return [];
      const ownerMapLockKey = JSON.stringify([namespaceId, taskQueue, taskQueueType]);
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        `temporal-typescript-matching-partition-owners:${ownerMapLockKey}`,
      ]);
      const now = Date.now();
      const hostResult = await client.query<{
        host_id: string;
        host_name: string;
        service_address: string;
        lease_until: string | number;
      }>(`SELECT host_id, host_name, service_address, lease_until
        FROM matching_service_hosts WHERE lease_until > $1 ORDER BY host_id FOR SHARE`, [now]);
      const hosts: MatchingServiceHost[] = hostResult.rows.map(host => ({
        hostId: host.host_id,
        hostName: host.host_name,
        address: host.service_address,
        leaseUntil: Number(host.lease_until),
      }));
      if (hosts.length === 0) throw new Error('No live PostgreSQL Matching hosts are registered');

      for (let partitionId = 0; partitionId < matchingTaskQueuePartitionCount; partitionId += 1) {
        const partitionOwnerLockKey = JSON.stringify([namespaceId, taskQueue, taskQueueType, partitionId]);
        await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
          `temporal-typescript-matching-partition-owner:${partitionOwnerLockKey}`,
        ]);
        const owner = matchingPartitionOwnerFor(namespaceId, taskQueue, taskQueueType, partitionId, hosts);
        if (!owner) throw new Error(`Matching partition ${partitionId} has no live owner`);
        await client.query(`INSERT INTO matching_partition_owners(
            namespace_id, task_queue, task_queue_type, partition_id, owner_id, updated_at
          ) VALUES ($1, $2, $3, $4, $5, $6)
          ON CONFLICT(namespace_id, task_queue, task_queue_type, partition_id) DO UPDATE
            SET owner_id = EXCLUDED.owner_id, updated_at = EXCLUDED.updated_at
            WHERE matching_partition_owners.owner_id <> EXCLUDED.owner_id`,
        [namespaceId, taskQueue, taskQueueType, partitionId, owner.hostId, now]);
      }

      const ownersResult = await client.query<{
        partition_id: number;
        host_id: string;
        host_name: string;
        service_address: string;
        lease_until: string | number;
      }>(`SELECT owners.partition_id, hosts.host_id, hosts.host_name, hosts.service_address, hosts.lease_until
        FROM matching_partition_owners AS owners
        JOIN matching_service_hosts AS hosts ON hosts.host_id = owners.owner_id
        WHERE owners.namespace_id = $1 AND owners.task_queue = $2 AND owners.task_queue_type = $3
          AND hosts.lease_until > $4
        ORDER BY owners.partition_id`, [namespaceId, taskQueue, taskQueueType, now]);
      return ownersResult.rows.map(owner => {
        const partitionId = Number(owner.partition_id);
        const parentPartitionId = matchingTaskQueueParentPartitionIndex(partitionId);
        return {
          partitionId,
          ...(parentPartitionId === undefined ? {} : { parentPartitionId }),
          hostId: owner.host_id,
          hostName: owner.host_name,
          address: owner.service_address,
          leaseUntil: Number(owner.lease_until),
        };
      });
    });
  }

  async getOwnedTaskQueuePartitions(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<number[]> {
    if (await this.isNamespaceDeleted(namespaceId)) return [];
    const result = await this.pool.query<{ partition_id: number | string }>(`SELECT owners.partition_id
      FROM matching_partition_owners AS owners
      JOIN matching_service_hosts AS hosts ON hosts.host_id = owners.owner_id
      WHERE owners.namespace_id = $1 AND owners.task_queue = $2 AND owners.task_queue_type = $3
        AND owners.owner_id = $4 AND hosts.lease_until > $5 AND hosts.instance_id = $6
      ORDER BY owners.partition_id`, [namespaceId, taskQueue, taskQueueType, this.matchingHostId, Date.now(),
      this.matchingHostInstanceId]);
    return result.rows.map(row => Number(row.partition_id)).filter(Number.isSafeInteger);
  }

  async registerTaskQueuePoller(options: MatchingTaskPollerOptions): Promise<void> {
    if (!options.pollerId || !Number.isSafeInteger(options.partitionId) || options.partitionId < 0 ||
      options.partitionId >= matchingTaskQueuePartitionCount || !options.identity ||
      !Number.isSafeInteger(options.leaseMs) || options.leaseMs < 1_000) {
      throw new Error('Matching poller registration is invalid');
    }
    const now = Date.now();
    const queueKey = JSON.stringify([options.namespaceId, options.taskQueue, options.taskQueueType]);
    let pollerBecameActive = false;
    await this.transaction(async client => {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        `temporal-typescript-matching-pollers:${queueKey}`,
      ]);
      if (!await this.ensureNamespaceActiveInsideTransaction(client, options.namespaceId)) return;
      if (!await this.assertMatchingHostSession(client, now)) {
        throw new Error('Matching host ownership lease is not active in this process');
      }
      const existing = await client.query<{ host_id: string; host_instance_id: string; lease_until: string | number }>(`SELECT host_id, host_instance_id, lease_until
        FROM matching_task_pollers WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
          AND partition_id = $4 AND poller_id = $5`, [
        options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId, options.pollerId,
      ]);
      pollerBecameActive = !existing.rows[0] || existing.rows[0].host_id !== this.matchingHostId ||
        existing.rows[0].host_instance_id !== this.matchingHostInstanceId ||
        Number(existing.rows[0].lease_until) <= now;
      await client.query('DELETE FROM matching_task_pollers WHERE history_until <= $1', [now]);
      await client.query(`INSERT INTO matching_task_pollers(
          namespace_id, task_queue, task_queue_type, partition_id, poller_id, host_id, lease_until, history_until,
          identity, worker_instance_key, host_instance_id
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        ON CONFLICT(namespace_id, task_queue, task_queue_type, partition_id, poller_id) DO UPDATE SET
          host_id = EXCLUDED.host_id, lease_until = EXCLUDED.lease_until, history_until = EXCLUDED.history_until,
          identity = EXCLUDED.identity, worker_instance_key = EXCLUDED.worker_instance_key,
          host_instance_id = EXCLUDED.host_instance_id`, [
        options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId,
        options.pollerId, this.matchingHostId, now + options.leaseMs, now + matchingTaskPollerHistoryMs,
        options.identity, options.workerInstanceKey, this.matchingHostInstanceId,
      ]);
    });
    if (pollerBecameActive) await this.publishTaskQueueChange(options.namespaceId, options.taskQueue);
  }

  async unregisterTaskQueuePoller(options: MatchingTaskPollerOptions): Promise<void> {
    const now = Date.now();
    const queueKey = JSON.stringify([options.namespaceId, options.taskQueue, options.taskQueueType]);
    let pollerWasActive = false;
    await this.transaction(async client => {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        `temporal-typescript-matching-pollers:${queueKey}`,
      ]);
      if (!await this.assertMatchingHostSession(client, now)) {
        throw new Error('Matching host ownership lease is not active in this process');
      }
      const updated = await client.query(`UPDATE matching_task_pollers SET lease_until = $7
        WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND partition_id = $4
          AND poller_id = $5 AND host_id = $6 AND lease_until > $8 AND host_instance_id = $9`, [
        options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId,
        options.pollerId, this.matchingHostId, now, now, this.matchingHostInstanceId,
      ]);
      pollerWasActive = (updated.rowCount ?? 0) > 0;
    });
    if (pollerWasActive) await this.publishTaskQueueChange(options.namespaceId, options.taskQueue);
  }

  async getTaskQueuePollerPartitions(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<number[]> {
    const now = Date.now();
    await this.pool.query('DELETE FROM matching_task_pollers WHERE history_until <= $1', [now]);
    const result = await this.pool.query<{ partition_id: number }>(`SELECT DISTINCT pollers.partition_id
      FROM matching_task_pollers AS pollers
      JOIN matching_service_hosts AS hosts ON hosts.host_id = pollers.host_id
        AND hosts.instance_id = pollers.host_instance_id
      WHERE pollers.namespace_id = $1 AND pollers.task_queue = $2 AND pollers.task_queue_type = $3
        AND pollers.lease_until > $4 AND hosts.lease_until > $4
      ORDER BY pollers.partition_id`, [namespaceId, taskQueue, taskQueueType, now]);
    return result.rows.map(row => Number(row.partition_id));
  }

  async listTaskQueuePartitionPollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): Promise<Array<{ identity: string; workerInstanceKey: string }>> {
    if (!Number.isSafeInteger(partitionId) || partitionId < 0 || partitionId >= matchingTaskQueuePartitionCount ||
      !Number.isSafeInteger(now) || now < 0) {
      throw new RangeError('Matching partition poller query is invalid');
    }
    const result = await this.pool.query<{
      identity: string;
      worker_instance_key: string;
    }>(`SELECT identity, worker_instance_key FROM matching_task_pollers
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND partition_id = $4 AND history_until > $5
      ORDER BY identity, worker_instance_key`, [namespaceId, taskQueue, taskQueueType, partitionId, now]);
    return result.rows.filter(row => row.identity.length > 0).map(row => ({
      identity: row.identity,
      workerInstanceKey: row.worker_instance_key,
    }));
  }

  async getTaskQueuePartitionBacklogStats(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): Promise<{ approximateBacklogCount: number; approximateBacklogAgeMs: number }> {
    const kinds = matchingTaskKindsForQueueType(taskQueueType);
    if (kinds.length === 0 || !Number.isSafeInteger(partitionId) || partitionId < 0 ||
      partitionId >= matchingTaskQueuePartitionCount || !Number.isSafeInteger(now) || now < 0) {
      throw new RangeError('Matching partition backlog query is invalid');
    }
    const result = await this.pool.query<{
      backlog_count: string | number;
      oldest_backlog_at: string | number | null;
    }>(`SELECT COUNT(*) AS backlog_count, MIN(created_at) AS oldest_backlog_at
      FROM matching_tasks
      WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = ANY($3::text[])
        AND partition_id = $4 AND available_at <= $5
        AND (state = 'queued' OR (state = 'leased' AND lease_until <= $5))`,
    [namespaceId, taskQueue, kinds, partitionId, now]);
    const row = result.rows[0];
    return {
      approximateBacklogCount: Number(row?.backlog_count ?? 0),
      approximateBacklogAgeMs: row?.oldest_backlog_at === null || row?.oldest_backlog_at === undefined
        ? 0 : Math.max(0, now - Number(row.oldest_backlog_at)),
    };
  }

  async healthCheck(): Promise<void> {
    if (this.closed) throw new Error('PostgreSQL Matching task store is closed');
    const result = await this.pool.query<{ bootstrap_complete: string | number }>(
      'SELECT bootstrap_complete FROM matching_task_store_state WHERE id = 1',
    );
    if (Number(result.rows[0]?.bootstrap_complete) !== 1) {
      throw new Error('Matching task store is not ready');
    }
    const host = await this.pool.query<{ lease_until: string | number; instance_id: string }>(
      'SELECT lease_until, instance_id FROM matching_service_hosts WHERE host_id = $1', [this.matchingHostId],
    );
    if (Number(host.rows[0]?.lease_until ?? 0) <= Date.now() ||
      host.rows[0]?.instance_id !== this.matchingHostInstanceId) {
      throw new Error('Matching host ownership lease is not active');
    }
  }

  async getQueueDepth(now: number): Promise<number> {
    return (await this.getQueueBacklogStats(now)).approximateBacklogCount;
  }

  async getQueueBacklogStats(now: number) {
    const result = await this.pool.query<{ count: string | number; oldest: string | number | null }>(`SELECT COUNT(*) AS count, MIN(created_at) AS oldest
      FROM matching_tasks WHERE available_at <= $1
        AND (state = 'queued' OR (state = 'leased' AND lease_until <= $1))`, [now]);
    const row = result.rows[0];
    return {
      approximateBacklogCount: Number(row?.count ?? 0),
      approximateBacklogAgeMs: Math.max(0, now - Number(row?.oldest ?? now)),
    };
  }

  async getTaskQueueUserDataReplicationOutboxDepth(now: number): Promise<number> {
    const result = await this.pool.query<{ count: string | number }>(`SELECT COUNT(*) AS count
      FROM matching_task_queue_user_data_replication_outbox
      WHERE sent_revision < revision AND available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)`, [now]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async getTaskQueueUserData(namespaceId: string, taskQueue: string): Promise<MatchingTaskQueueUserDataRecord | undefined> {
    const result = await this.pool.query<{
      version: string | number;
      data_base64: string;
      updated_at: string | number;
    }>(`SELECT version, data_base64, updated_at FROM matching_task_queue_user_data
      WHERE namespace_id = $1 AND task_queue = $2`, [namespaceId, taskQueue]);
    const row = result.rows[0];
    return row ? {
      namespaceId,
      taskQueue,
      version: Number(row.version),
      dataBase64: row.data_base64,
      updatedAt: Number(row.updated_at),
    } : undefined;
  }

  async isNamespaceDeleted(namespaceId: string): Promise<boolean> {
    const result = await this.pool.query<{ deleted: boolean | number }>(`SELECT deleted
      FROM matching_namespace_lifecycle WHERE namespace_id = $1`, [namespaceId]);
    return result.rows[0]?.deleted === true || result.rows[0]?.deleted === 1;
  }

  async deleteNamespaceUserData(namespaceId: string): Promise<void> {
    const taskQueues = await this.transaction(async client => {
      await client.query(`INSERT INTO matching_namespace_lifecycle(namespace_id, deleted) VALUES ($1, true)
        ON CONFLICT(namespace_id) DO UPDATE SET deleted = true`, [namespaceId]);
      const rows = await client.query<{ task_queue: string }>(`SELECT task_queue FROM matching_task_queue_user_data
        WHERE namespace_id = $1 UNION SELECT task_queue FROM matching_worker_versioning_projection
        WHERE namespace_id = $1`, [namespaceId]);
      await client.query('DELETE FROM matching_task_queue_user_data WHERE namespace_id = $1', [namespaceId]);
      await client.query('DELETE FROM matching_task_queue_user_data_replication_outbox WHERE namespace_id = $1', [namespaceId]);
      await client.query('DELETE FROM matching_worker_versioning_projection WHERE namespace_id = $1', [namespaceId]);
      for (const table of [
        'matching_partition_owners',
        'matching_task_pollers',
        'matching_task_fairness_state',
        'matching_task_fairness_state_v2',
        'matching_task_queues',
        'matching_task_subqueues',
        'matching_task_rate_limit_buckets',
      ]) {
        await client.query(`DELETE FROM ${table} WHERE namespace_id = $1`, [namespaceId]);
      }
      return rows.rows.map(row => row.task_queue);
    });
    for (const taskQueue of taskQueues) await this.publishTaskQueueChange(namespaceId, taskQueue);
  }

  async updateTaskQueueUserData(
    namespaceId: string,
    taskQueue: string,
    expectedVersion: number,
    dataBase64: string,
    updatedAt: number,
    replicate = true,
  ): Promise<MatchingTaskQueueUserDataRecord | undefined> {
    if (!Number.isSafeInteger(expectedVersion) || expectedVersion < 0) {
      throw new Error('Task queue user data version must be a non-negative safe integer');
    }
    if (!Number.isSafeInteger(expectedVersion + 1)) {
      throw new Error('Task queue user data version exceeded the safe integer range');
    }
    if (!Number.isSafeInteger(updatedAt) || updatedAt < 0) {
      throw new Error('Task queue user data updatedAt must be a non-negative safe integer');
    }
    const applied = await this.transaction(async client => {
      if (!await this.ensureNamespaceActiveInsideTransaction(client, namespaceId)) return false;
      const current = await client.query<{ version: string | number }>(`SELECT version
        FROM matching_task_queue_user_data WHERE namespace_id = $1 AND task_queue = $2 FOR UPDATE`,
      [namespaceId, taskQueue]);
      if (!current.rows.length) {
        if (expectedVersion !== 0) return false;
        const inserted = await client.query(`INSERT INTO matching_task_queue_user_data(
            namespace_id, task_queue, version, data_base64, updated_at
          ) VALUES ($1, $2, 1, $3, $4) ON CONFLICT(namespace_id, task_queue) DO NOTHING`,
        [namespaceId, taskQueue, dataBase64, updatedAt]);
        if (inserted.rowCount !== 1) return false;
      } else {
        if (Number(current.rows[0]!.version) !== expectedVersion) return false;
        const updated = await client.query(`UPDATE matching_task_queue_user_data
          SET version = $1, data_base64 = $2, updated_at = $3
          WHERE namespace_id = $4 AND task_queue = $5 AND version = $6`,
        [expectedVersion + 1, dataBase64, updatedAt, namespaceId, taskQueue, expectedVersion]);
        if (updated.rowCount !== 1) return false;
      }
      if (replicate) {
        await client.query(`INSERT INTO matching_task_queue_user_data_replication_outbox(
            namespace_id, task_queue, revision, sent_revision, user_data_version, data_base64, attempts,
            available_at, lease_until, last_error
          ) VALUES ($1, $2, 1, 0, $3, $4, 0, $5, NULL, NULL)
          ON CONFLICT(namespace_id, task_queue) DO UPDATE SET
            revision = matching_task_queue_user_data_replication_outbox.revision + 1,
            user_data_version = EXCLUDED.user_data_version,
            data_base64 = EXCLUDED.data_base64,
            attempts = 0,
            available_at = EXCLUDED.available_at,
            lease_until = NULL,
            last_error = NULL`, [namespaceId, taskQueue, expectedVersion + 1, dataBase64, updatedAt]);
      }
      return true;
    });
    if (!applied) return undefined;
    await this.publishTaskQueueChange(namespaceId, taskQueue);
    return { namespaceId, taskQueue, version: expectedVersion + 1, dataBase64, updatedAt };
  }

  async claimTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<MatchingTaskQueueUserDataReplicationOutboxRecord[]> {
    const leaseUntil = now + leaseMs;
    // A locking SELECT and per-namespace UPDATEs instead of UPDATE … FROM a CTE, which MySQL cannot run:
    // the selected rows stay locked until commit, so the UPDATEs lease exactly the claimed rows.
    return this.transaction(async client => {
      const candidates = await client.query<{
        namespace_id: string;
        task_queue: string;
        revision: string | number;
        user_data_version: string | number;
        data_base64: string;
        attempts: number;
      }>(`SELECT namespace_id, task_queue, revision, user_data_version, data_base64, attempts
        FROM matching_task_queue_user_data_replication_outbox
        WHERE sent_revision < revision AND available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)
        ORDER BY available_at, namespace_id, task_queue
        LIMIT $2 FOR UPDATE SKIP LOCKED`, [now, Math.max(1, Math.min(500, limit))]);
      const queuesByNamespace = new Map<string, string[]>();
      for (const row of candidates.rows) {
        queuesByNamespace.set(row.namespace_id, [...queuesByNamespace.get(row.namespace_id) ?? [], row.task_queue]);
      }
      for (const [namespaceId, taskQueues] of queuesByNamespace) {
        await client.query(`UPDATE matching_task_queue_user_data_replication_outbox SET lease_until = $1
          WHERE namespace_id = $2 AND task_queue = ANY($3::text[])`, [leaseUntil, namespaceId, taskQueues]);
      }
      return candidates.rows.map(row => ({
        namespaceId: row.namespace_id,
        taskQueue: row.task_queue,
        revision: Number(row.revision),
        leaseUntil,
        version: Number(row.user_data_version),
        dataBase64: row.data_base64,
        attempts: Number(row.attempts),
      }));
    });
  }

  async completeTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    const result = await this.pool.query(`UPDATE matching_task_queue_user_data_replication_outbox
      SET sent_revision = GREATEST(sent_revision, $1), lease_until = NULL
      WHERE namespace_id = $2 AND task_queue = $3 AND revision >= $1 AND sent_revision < $1 AND lease_until = $4`,
    [revision, namespaceId, taskQueue, leaseUntil]);
    return result.rowCount === 1;
  }

  async retryTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    const result = await this.pool.query(`UPDATE matching_task_queue_user_data_replication_outbox
      SET attempts = attempts + 1, available_at = $1, lease_until = NULL, last_error = $2
      WHERE namespace_id = $3 AND task_queue = $4 AND revision = $5 AND sent_revision < revision AND lease_until = $6`,
    [availableAt, error.slice(0, 2000), namespaceId, taskQueue, revision, leaseUntil]);
    return result.rowCount === 1;
  }

  async applyWorkerVersioningProjection(
    namespaceId: string,
    taskQueue: string,
    sourceRevision: number,
    expectedUserDataVersion: number,
    dataBase64: string,
    updatedAt: number,
  ): Promise<WorkerVersioningProjectionApplyResult> {
    if (!Number.isSafeInteger(sourceRevision) || sourceRevision < 1) {
      throw new Error('Worker versioning projection revision must be a positive safe integer');
    }
    if (!Number.isSafeInteger(expectedUserDataVersion) || expectedUserDataVersion < 0 ||
      !Number.isSafeInteger(expectedUserDataVersion + 1)) {
      throw new Error('Task queue user data version must be a non-negative safe integer');
    }
    if (!Number.isSafeInteger(updatedAt) || updatedAt < 0) {
      throw new Error('Task queue user data updatedAt must be a non-negative safe integer');
    }
    const result = await this.transaction(async client => {
      if (!await this.ensureNamespaceActiveInsideTransaction(client, namespaceId)) return 'stale';
      await client.query(`INSERT INTO matching_worker_versioning_projection(namespace_id, task_queue, source_revision)
        VALUES ($1, $2, 0) ON CONFLICT(namespace_id, task_queue) DO NOTHING`, [namespaceId, taskQueue]);
      const projection = await client.query<{ source_revision: string | number }>(`SELECT source_revision
        FROM matching_worker_versioning_projection WHERE namespace_id = $1 AND task_queue = $2 FOR UPDATE`,
      [namespaceId, taskQueue]);
      if (Number(projection.rows[0]?.source_revision ?? 0) >= sourceRevision) return 'stale';

      const current = await client.query<{ version: string | number }>(`SELECT version
        FROM matching_task_queue_user_data WHERE namespace_id = $1 AND task_queue = $2 FOR UPDATE`,
      [namespaceId, taskQueue]);
      if (Number(current.rows[0]?.version ?? 0) !== expectedUserDataVersion) return 'conflict';
      if (current.rows.length) {
        const updated = await client.query(`UPDATE matching_task_queue_user_data
          SET version = $1, data_base64 = $2, updated_at = $3
          WHERE namespace_id = $4 AND task_queue = $5 AND version = $6`,
        [expectedUserDataVersion + 1, dataBase64, updatedAt, namespaceId, taskQueue, expectedUserDataVersion]);
        if (updated.rowCount !== 1) return 'conflict';
      } else {
        const inserted = await client.query(`INSERT INTO matching_task_queue_user_data(
            namespace_id, task_queue, version, data_base64, updated_at
          ) VALUES ($1, $2, 1, $3, $4) ON CONFLICT(namespace_id, task_queue) DO NOTHING`,
        [namespaceId, taskQueue, dataBase64, updatedAt]);
        if (inserted.rowCount !== 1) return 'conflict';
      }
      await client.query(`UPDATE matching_worker_versioning_projection SET source_revision = $1
        WHERE namespace_id = $2 AND task_queue = $3`, [sourceRevision, namespaceId, taskQueue]);
      return 'applied';
    });
    if (result === 'applied') await this.publishTaskQueueChange(namespaceId, taskQueue);
    return result;
  }

  async needsBootstrap(): Promise<boolean> {
    const result = await this.pool.query<{ bootstrap_complete: string | number }>(
      'SELECT bootstrap_complete FROM matching_task_store_state WHERE id = 1',
    );
    if (!result.rows[0]) throw new Error('Matching task store state is missing');
    return Number(result.rows[0].bootstrap_complete) === 0;
  }

  async completeBootstrap(): Promise<void> {
    await this.pool.query('UPDATE matching_task_store_state SET bootstrap_complete = 1 WHERE id = 1');
  }

  async applySnapshot(snapshot: MatchingTaskSnapshot): Promise<{ changed: boolean; added: boolean }> {
    if (!snapshot || !snapshot.id || !Number.isSafeInteger(snapshot.revision) || snapshot.revision < 1) {
      throw new Error('Matching task snapshot is incomplete');
    }
    if (!['queued', 'leased', 'completed', 'deleted'].includes(snapshot.state)) {
      throw new Error('Matching task snapshot has an invalid state');
    }
    const removesTask = snapshot.state === 'deleted' || snapshot.state === 'completed';
    if (!removesTask && (!taskKinds.includes(snapshot.kind as typeof taskKinds[number]) ||
      !snapshot.namespaceId || !snapshot.pollNamespaceId || !snapshot.workflowId || !snapshot.runId ||
      !snapshot.taskQueue || !Number.isSafeInteger(snapshot.scheduledEventId) ||
      !Number.isSafeInteger(snapshot.availableAt) || !Number.isSafeInteger(snapshot.createdAt) ||
      !Number.isSafeInteger(snapshot.attempt) || !Number.isSafeInteger(snapshot.priorityKey) ||
      snapshot.priorityKey < 1 || snapshot.priorityKey > 5 ||
      typeof snapshot.fairnessKey !== 'string' || !isValidMatchingTaskFairnessWeight(snapshot.fairnessWeight) ||
      (snapshot.kind === 'workflow-query' && !snapshot.queryId))) {
      throw new Error('Matching task snapshot has invalid task metadata');
    }
    if (!removesTask && !positiveInt64(snapshot.temporalTaskId)) {
      throw new Error('Matching task snapshot has an invalid Temporal task ID');
    }
    let historyShardId = 0;
    if (!removesTask) {
      const expectedHistoryShardId = workflowHistoryShardId(snapshot.namespaceId, snapshot.workflowId, this.historyShardCount);
      historyShardId = snapshot.historyShardId ?? expectedHistoryShardId;
      if (!Number.isSafeInteger(historyShardId) || historyShardId !== expectedHistoryShardId) {
        throw new Error('Matching task snapshot has an invalid History shard ID');
      }
    }

    let changedNamespaceId: string | undefined = snapshot.pollNamespaceId;
    let changedTaskQueue: string | undefined = snapshot.taskQueue;
    let activeLeaseDeferred = false;
    let activeLeaseAvailabilityChanged = false;
    let activeLeaseNamespaceId: string | undefined;
    let activeLeaseTaskQueue: string | undefined;
    const outcome = await this.transaction(async client => {
      if (!removesTask) {
        for (const namespaceId of new Set([snapshot.namespaceId, snapshot.pollNamespaceId].sort())) {
          if (!await this.ensureNamespaceActiveInsideTransaction(client, namespaceId)) {
            return { changed: false, added: false };
          }
        }
      }
      const version = await client.query<{ revision: string | number }>(
        'SELECT revision FROM matching_task_versions WHERE task_id = $1 FOR UPDATE', [snapshot.id]);
      const existingVersion = version.rows[0] ? Number(version.rows[0].revision) : undefined;
      const existingResult = await client.query('SELECT * FROM matching_tasks WHERE id = $1 FOR UPDATE', [snapshot.id]);
      const existing = existingResult.rows[0]
        ? taskRow(existingResult.rows[0] as Record<string, unknown>)
        : undefined;
      changedNamespaceId = snapshot.pollNamespaceId || existing?.poll_namespace_id;
      changedTaskQueue = snapshot.taskQueue || existing?.task_queue;
      const needsMetadataRefresh = Boolean(existing &&
        (existing.temporal_task_id === null || BigInt(existing.task_pass) === 0n));
      if (existingVersion !== undefined && existingVersion >= snapshot.revision && !needsMetadataRefresh) {
        return { changed: false, added: false };
      }
      const hasActiveLease = existing && (existing.state === 'leased' || existing.state === 'started') &&
        existing.task_token !== null && existing.lease_until !== null && existing.lease_until > Date.now();
      if (snapshot.state === 'queued' && hasActiveLease) {
        // Keep the active token valid and let the outbox retry this projection after the lease ends.
        const nextAvailableAt = Math.min(existing.available_at, snapshot.availableAt!);
        if (nextAvailableAt < existing.available_at) {
          await client.query('UPDATE matching_tasks SET available_at = $1 WHERE id = $2',
            [nextAvailableAt, snapshot.id]);
          activeLeaseAvailabilityChanged = true;
        }
        activeLeaseNamespaceId = existing.poll_namespace_id;
        activeLeaseTaskQueue = existing.task_queue;
        activeLeaseDeferred = true;
        return { changed: false, added: false };
      }
      if (existingVersion === undefined) {
        await client.query('INSERT INTO matching_task_versions(task_id, revision) VALUES ($1, $2)', [snapshot.id, snapshot.revision]);
      } else if (existingVersion < snapshot.revision) {
        await client.query('UPDATE matching_task_versions SET revision = $2 WHERE task_id = $1', [snapshot.id, snapshot.revision]);
      }
      if (removesTask) {
        if (existing) await this.advanceSubqueueAck(client, existing);
        await client.query('DELETE FROM matching_tasks WHERE id = $1', [snapshot.id]);
        return { changed: true, added: false };
      }

      const state = snapshot.state === 'leased' && snapshot.startedEventId !== undefined && snapshot.startedEventId !== null
        ? 'started' : snapshot.state === 'leased' ? 'leased' : 'queued';
      const taskQueueType = matchingTaskQueueType(snapshot.kind);
      const taskMetadataChanged = existing && (existing.poll_namespace_id !== snapshot.pollNamespaceId ||
        existing.task_queue !== snapshot.taskQueue || matchingTaskQueueType(existing.task_kind) !== taskQueueType ||
        existing.priority_key !== snapshot.priorityKey || existing.fairness_key !== snapshot.fairnessKey ||
        existing.fairness_weight !== snapshot.fairnessWeight);
      const partitionId = existing?.partition_id ?? matchingTaskPartitionIndex(snapshot.id);
      if (taskMetadataChanged) await this.advanceSubqueueAck(client, existing);
      const subqueueIndex = existing && !taskMetadataChanged && BigInt(existing.task_pass) !== 0n
        ? existing.subqueue_index
        : await this.ensureSubqueue(client, snapshot.pollNamespaceId, snapshot.taskQueue, taskQueueType, snapshot.priorityKey);
      const taskPass = existing && !taskMetadataChanged && BigInt(existing.task_pass) !== 0n
        ? BigInt(existing.task_pass)
        : await this.allocateTaskPass(client, snapshot.pollNamespaceId, snapshot.taskQueue, taskQueueType,
          snapshot.priorityKey, snapshot.fairnessKey, snapshot.fairnessWeight);
      await client.query(`INSERT INTO matching_tasks(
          id, temporal_task_id, namespace_id, poll_namespace_id, workflow_id, run_id, history_shard_id, task_kind, task_queue,
          scheduled_event_id, available_at, created_at, attempt, priority_key, partition_id, subqueue_index, task_pass, fairness_key,
          fairness_weight, state, task_token, lease_owner, lease_until, started_event_id,
          history_revision, timeout_type, trigger_event_id, query_id, callback_delivery_id,
          callback_delivery_attempt, reset_attempt, versioning_revision_number
        ) VALUES (
          $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
          $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32
        )
        ON CONFLICT(id) DO UPDATE SET
          temporal_task_id = EXCLUDED.temporal_task_id,
          namespace_id = EXCLUDED.namespace_id,
          poll_namespace_id = EXCLUDED.poll_namespace_id,
          workflow_id = EXCLUDED.workflow_id,
          run_id = EXCLUDED.run_id,
          history_shard_id = EXCLUDED.history_shard_id,
          task_kind = EXCLUDED.task_kind,
          task_queue = EXCLUDED.task_queue,
          scheduled_event_id = EXCLUDED.scheduled_event_id,
          available_at = EXCLUDED.available_at,
          created_at = EXCLUDED.created_at,
          attempt = EXCLUDED.attempt,
          priority_key = EXCLUDED.priority_key,
          partition_id = EXCLUDED.partition_id,
          subqueue_index = EXCLUDED.subqueue_index,
          task_pass = EXCLUDED.task_pass,
          fairness_key = EXCLUDED.fairness_key,
          fairness_weight = EXCLUDED.fairness_weight,
          state = EXCLUDED.state,
          task_token = EXCLUDED.task_token,
          lease_owner = EXCLUDED.lease_owner,
          lease_until = EXCLUDED.lease_until,
          started_event_id = EXCLUDED.started_event_id,
          history_revision = EXCLUDED.history_revision,
          timeout_type = EXCLUDED.timeout_type,
          trigger_event_id = EXCLUDED.trigger_event_id,
          query_id = EXCLUDED.query_id,
          callback_delivery_id = EXCLUDED.callback_delivery_id,
          callback_delivery_attempt = EXCLUDED.callback_delivery_attempt,
          reset_attempt = EXCLUDED.reset_attempt,
          versioning_revision_number = EXCLUDED.versioning_revision_number`, [
        snapshot.id,
        snapshot.temporalTaskId ?? null,
        snapshot.namespaceId,
        snapshot.pollNamespaceId,
        snapshot.workflowId,
        snapshot.runId,
        historyShardId,
        snapshot.kind,
        snapshot.taskQueue,
        snapshot.scheduledEventId,
        snapshot.availableAt,
        snapshot.createdAt,
        snapshot.attempt,
        snapshot.priorityKey,
        partitionId,
        subqueueIndex,
        taskPass.toString(),
        snapshot.fairnessKey,
        snapshot.fairnessWeight,
        state,
        snapshot.taskToken ?? null,
        snapshot.leaseOwner ?? null,
        snapshot.leaseUntil ?? null,
        snapshot.startedEventId ?? null,
        snapshot.revision,
        snapshot.timeoutType ?? null,
        snapshot.triggerEventId ?? null,
        snapshot.queryId ?? null,
        snapshot.callbackDeliveryId ?? null,
        snapshot.callbackDeliveryAttempt ?? null,
        Number(snapshot.resetAttempt ?? false),
        snapshot.versioningRevisionNumber ?? 0,
      ]);
      return { changed: true, added: !existing };
    });
    if (activeLeaseAvailabilityChanged && activeLeaseNamespaceId && activeLeaseTaskQueue) {
      await this.publishTaskQueueChange(activeLeaseNamespaceId, activeLeaseTaskQueue);
    }
    if (activeLeaseDeferred) {
      throw new Error('Task snapshot update is waiting for its active Matching lease to finish');
    }
    if (outcome.changed && changedNamespaceId && changedTaskQueue) {
      await this.publishTaskQueueChange(changedNamespaceId, changedTaskQueue);
    }
    return outcome;
  }

  private async ensureSubqueue(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    priorityKey: number,
  ): Promise<number> {
    await client.query(`INSERT INTO matching_task_queues(namespace_id, task_queue, task_queue_type, next_subqueue_index)
      VALUES ($1, $2, $3, 0) ON CONFLICT(namespace_id, task_queue, task_queue_type) DO NOTHING`,
    [namespaceId, taskQueue, taskQueueType]);
    const queue = await client.query<{ next_subqueue_index: number }>(`SELECT next_subqueue_index FROM matching_task_queues
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 FOR UPDATE`,
    [namespaceId, taskQueue, taskQueueType]);
    const existing = await client.query<{ subqueue_index: number }>(`SELECT subqueue_index FROM matching_task_subqueues
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND priority_key = $4`,
    [namespaceId, taskQueue, taskQueueType, priorityKey]);
    if (existing.rows[0]) return Number(existing.rows[0].subqueue_index);
    const subqueueIndex = Number(queue.rows[0]?.next_subqueue_index ?? 0);
    await client.query(`INSERT INTO matching_task_subqueues(
      namespace_id, task_queue, task_queue_type, subqueue_index, priority_key, ack_pass
    ) VALUES ($1, $2, $3, $4, $5, 0)`, [namespaceId, taskQueue, taskQueueType, subqueueIndex, priorityKey]);
    await client.query(`UPDATE matching_task_queues SET next_subqueue_index = $4
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3`,
    [namespaceId, taskQueue, taskQueueType, subqueueIndex + 1]);
    return subqueueIndex;
  }

  private async allocateTaskPass(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    priorityKey: number,
    fairnessKey: string,
    fairnessWeight: number,
  ): Promise<bigint> {
    const subqueue = await client.query<{ ack_pass: string | number }>(`SELECT ack_pass FROM matching_task_subqueues
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND priority_key = $4 FOR UPDATE`,
    [namespaceId, taskQueue, taskQueueType, priorityKey]);
    const now = Date.now();
    await client.query(`INSERT INTO matching_task_fairness_state(
        namespace_id, task_queue, task_queue_type, priority_key, fairness_key, virtual_finish, next_pass, updated_at
      ) VALUES ($1, $2, $3, $4, $5, 0, 0, $6)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, priority_key, fairness_key) DO NOTHING`,
    [namespaceId, taskQueue, taskQueueType, priorityKey, fairnessKey, now]);
    const state = await client.query<{ next_pass: string | number }>(`SELECT next_pass FROM matching_task_fairness_state
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
        AND priority_key = $4 AND fairness_key = $5 FOR UPDATE`,
    [namespaceId, taskQueue, taskQueueType, priorityKey, fairnessKey]);
    const taskPass = allocateMatchingTaskPass(BigInt(subqueue.rows[0]?.ack_pass ?? 0),
      BigInt(state.rows[0]?.next_pass ?? 0), fairnessWeight);
    await client.query(`UPDATE matching_task_fairness_state SET next_pass = $6, updated_at = $7
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
        AND priority_key = $4 AND fairness_key = $5`,
    [namespaceId, taskQueue, taskQueueType, priorityKey, fairnessKey, taskPass.toString(), now]);
    return taskPass;
  }

  private async advanceSubqueueAck(client: PoolClient, row: MatchingTaskRow): Promise<void> {
    if (BigInt(row.task_pass ?? 0) <= 0n) return;
    const taskQueueType = matchingTaskQueueType(row.task_kind);
    const kinds = matchingTaskKindsForQueueType(taskQueueType);
    const existing = await client.query<{ ack_pass: string | number }>(`SELECT ack_pass FROM matching_task_subqueues
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND subqueue_index = $4 FOR UPDATE`,
    [row.poll_namespace_id, row.task_queue, taskQueueType, row.subqueue_index]);
    if (!existing.rows[0]) return;
    const pending = await client.query<{ min_pass: string | number | null }>(`SELECT MIN(task_pass) AS min_pass
      FROM matching_tasks WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = ANY($3::text[])
        AND subqueue_index = $4 AND id <> $5`,
    [row.poll_namespace_id, row.task_queue, kinds, row.subqueue_index, row.id]);
    const taskPass = BigInt(row.task_pass);
    const pendingPass = pending.rows[0]?.min_pass;
    if (pendingPass !== undefined && pendingPass !== null && BigInt(pendingPass) < taskPass) return;
    const ackPass = BigInt(existing.rows[0].ack_pass);
    let nextAckPass = taskPass > ackPass ? taskPass : ackPass;
    if (pendingPass === null || pendingPass === undefined) {
      const latest = await client.query<{ max_pass: string | null }>(`SELECT MAX(next_pass)::text AS max_pass
        FROM matching_task_fairness_state
        WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND priority_key = $4`,
      [row.poll_namespace_id, row.task_queue, taskQueueType, row.priority_key]);
      const latestPass = latest.rows[0]?.max_pass;
      if (latestPass !== null && latestPass !== undefined && BigInt(latestPass) > nextAckPass) {
        nextAckPass = BigInt(latestPass);
      }
    }
    await client.query(`UPDATE matching_task_subqueues SET ack_pass = $5
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND subqueue_index = $4`,
    [row.poll_namespace_id, row.task_queue, taskQueueType, row.subqueue_index, nextAckPass.toString()]);
  }

  async listTaskQueueTasks(query: MatchingTaskQueueQuery): Promise<MatchingTaskQueueRecord[]> {
    const kinds = matchingTaskKindsForQueueType(query.taskQueueType);
    if (kinds.length === 0 || query.limit <= 0) return [];
    const values: unknown[] = [query.namespaceId, query.taskQueue, kinds, query.subqueue, query.inclusiveMinPass];
    const conditions = [
      'poll_namespace_id = $1',
      'task_queue = $2',
      'task_kind = ANY($3::text[])',
      "state IN ('queued', 'leased')",
      'subqueue_index = $4',
      'temporal_task_id IS NOT NULL',
      'task_pass >= $5::bigint',
    ];
    const addValue = (value: string): string => {
      values.push(value);
      return `$${values.length}`;
    };
    if (query.inclusiveMinTaskId && query.inclusiveMinTaskId !== '0') {
      conditions.push(`temporal_task_id >= ${addValue(query.inclusiveMinTaskId)}::bigint`);
    }
    if (query.exclusiveMaxTaskId && query.exclusiveMaxTaskId !== '0') {
      conditions.push(`temporal_task_id < ${addValue(query.exclusiveMaxTaskId)}::bigint`);
    }
    if (query.afterTaskPass !== undefined && query.afterTaskId !== undefined) {
      const afterPass = addValue(query.afterTaskPass);
      const afterTaskId = addValue(query.afterTaskId);
      conditions.push(`(task_pass > ${afterPass}::bigint OR (task_pass = ${afterPass}::bigint AND temporal_task_id > ${afterTaskId}::bigint))`);
    }
    values.push(Math.max(1, Math.min(1_001, Math.floor(query.limit))));
    // ORDER BY names the table columns: a bare task_pass would bind the ::text alias and sort 1000 before 500.
    const result = await this.pool.query<{
      namespace_id: string;
      workflow_id: string;
      run_id: string;
      scheduled_event_id: string | number;
      created_at: string | number;
      priority_key: number;
      fairness_key: string;
      fairness_weight: string | number;
      task_id: string;
      task_pass: string;
    }>(`SELECT namespace_id, workflow_id, run_id, scheduled_event_id, created_at, priority_key,
        fairness_key, fairness_weight, temporal_task_id::text AS task_id, task_pass::text AS task_pass
      FROM matching_tasks WHERE ${conditions.join(' AND ')}
      ORDER BY matching_tasks.task_pass, matching_tasks.temporal_task_id LIMIT $${values.length}`, values);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      scheduledEventId: Number(row.scheduled_event_id),
      createdAt: Number(row.created_at),
      priorityKey: row.priority_key,
      fairnessKey: row.fairness_key,
      fairnessWeight: Number(row.fairness_weight),
      taskId: row.task_id,
      taskPass: row.task_pass,
    }));
  }

  async listCandidates(
    namespaceId: string,
    taskQueue: string,
    kind: MatchingTaskKind,
    limit = 512,
    partitionId?: number,
    partitionIds?: readonly number[],
  ): Promise<LeasedTask[]> {
    return (await this.listCandidatePage({ namespaceId, taskQueue, kind, limit,
      ...(partitionId === undefined ? {} : { partitionId }),
      ...(partitionIds === undefined ? {} : { partitionIds }),
    })).candidates;
  }

  async listCandidatePage(query: MatchingTaskCandidatePageQuery): Promise<MatchingTaskCandidatePage> {
    const now = Date.now();
    const boundedLimit = Math.max(1, Math.min(512, Math.floor(query.limit ?? 512)));
    if (query.partitionId !== undefined && query.partitionIds !== undefined) {
      throw new Error('Specify either one Matching partition or a partition set');
    }
    if (query.partitionIds?.length === 0) return { candidates: [] };
    const selectedPartitionIds = query.partitionIds === undefined ? undefined : [...new Set(query.partitionIds)];
    if (query.orderByFifo && query.after?.afterFairnessKey) throw new Error('FIFO cursors cannot skip fairness keys');
    const order = query.orderByFifo ? 'priority_key, created_at, id' : 'priority_key, fairness_key, created_at, id';
    let resultRows: Array<Record<string, unknown>>;
    if (query.preferOrderedScan) {
      const values: unknown[] = [];
      const add = (value: unknown): string => {
        values.push(value);
        return `$${values.length}`;
      };
      const branch = (stateFilter: (parameter: (value: unknown) => string) => string, alias: string) => {
        const namespaceId = add(query.namespaceId);
        const taskQueue = add(query.taskQueue);
        const kind = add(query.kind);
        const partitionFilter = query.partitionId !== undefined
          ? `AND partition_id = ${add(query.partitionId)}`
          : selectedPartitionIds
            ? `AND partition_id = ANY(${add(selectedPartitionIds)}::integer[])`
            : '';
        let afterFilter = '';
        if (query.after) {
          const cursor = [add(query.after.priorityKey)];
          if (!query.orderByFifo) cursor.push(add(query.after.fairnessKey));
          if (!query.after.afterFairnessKey) cursor.push(add(query.after.createdAt), add(query.after.taskId));
          afterFilter = `AND (${query.after.afterFairnessKey ? 'priority_key, fairness_key' : order}) > (${cursor.join(', ')})`;
        }
        const limit = add(boundedLimit);
        return `SELECT * FROM (SELECT ${matchingCandidateTaskColumns} FROM matching_tasks
          WHERE poll_namespace_id = ${namespaceId} AND task_queue = ${taskQueue} AND task_kind = ${kind}
            ${stateFilter(add)} ${partitionFilter} ${afterFilter}
          ORDER BY ${order} LIMIT ${limit}) AS ${alias}`;
      };
      const queued = branch(parameter => `AND state = 'queued' AND available_at <= ${parameter(now)}`,
        'queued_candidates');
      const expired = branch(parameter => `AND state = 'leased' AND lease_until <= ${parameter(now)} ` +
        `AND available_at <= ${parameter(now)}`, 'expired_candidates');
      const outerLimit = add(boundedLimit);
      const result = await this.pool.query(`SELECT * FROM (${queued} UNION ALL ${expired}) AS matching_candidates
        ORDER BY ${order} LIMIT ${outerLimit}`, values);
      resultRows = result.rows as Array<Record<string, unknown>>;
    } else {
      const values: unknown[] = [query.namespaceId, query.taskQueue, query.kind, now];
      const partitionFilter = query.partitionId !== undefined
        ? `AND partition_id = $${values.push(query.partitionId)}`
        : selectedPartitionIds
          ? `AND partition_id = ANY($${values.push(selectedPartitionIds)}::integer[])`
          : '';
      let afterFilter = '';
      if (query.after) {
        const cursor = [`$${values.push(query.after.priorityKey)}`];
        if (!query.orderByFifo) cursor.push(`$${values.push(query.after.fairnessKey)}`);
        if (!query.after.afterFairnessKey) {
          cursor.push(`$${values.push(query.after.createdAt)}`, `$${values.push(query.after.taskId)}`);
        }
        afterFilter = `AND (${query.after.afterFairnessKey ? 'priority_key, fairness_key' : order}) > (${cursor.join(', ')})`;
      }
      values.push(boundedLimit);
      const result = await this.pool.query(`SELECT ${matchingCandidateTaskColumns} FROM matching_tasks
        WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = $3
          AND ((state = 'queued' AND available_at <= $4) OR
            (state = 'leased' AND lease_until <= $4 AND available_at <= $4)) ${partitionFilter} ${afterFilter}
        ORDER BY ${order} LIMIT $${values.length}`, values);
      resultRows = result.rows as Array<Record<string, unknown>>;
    }
    const rows = resultRows.map(row => taskRow(row));
    const last = rows.at(-1);
    return {
      candidates: rows.map(row => toLeasedTask(row, 'eligibility-check', 'matching', now + 60_000, row.attempt + 1)),
      ...(query.includeCursors ? { cursors: rows.map(row => ({
        priorityKey: row.priority_key, fairnessKey: row.fairness_key, createdAt: row.created_at, taskId: row.id,
      })) } : {}),
      ...(last ? { nextCursor: {
        priorityKey: last.priority_key,
        fairnessKey: last.fairness_key,
        createdAt: last.created_at,
        taskId: last.id,
      } } : {}),
    };
  }

  async leaseTask(options: MatchingTaskLeaseOptions): Promise<LeasedTask | undefined> {
    if (options.candidateIds?.length === 0) return undefined;
    if (options.queueConfig.fairnessEnabled === true && options.candidateIds === undefined) {
      if (options.partitionId === undefined) return undefined;
      const query: MatchingTaskCandidatePageQuery = { namespaceId: options.namespaceId, taskQueue: options.taskQueue,
        kind: options.kind, limit: matchingFairnessCandidatePageSize, partitionId: options.partitionId };
      const first = await this.listCandidatePage(query);
      const collected = await matchingFairCandidates(query, first, probe => this.listCandidatePage(probe), this.fairnessProbes.get(query));
      this.fairnessProbes.set(query, collected.probes);
      const page = collected.page;
      if (!page.candidates.length) return undefined;
      options = { ...options, candidateIds: page.candidates.map(candidate => candidate.id) };
    }
    const now = Date.now();
    return this.transaction(async client => {
      if (!await this.ensureNamespaceActiveInsideTransaction(client, options.namespaceId)) return undefined;
      if (options.partitionId === undefined) return undefined;
      if (!await this.assertMatchingHostSession(client, now)) return undefined;
      if (options.pollerPartitionId !== undefined) {
        if (!options.pollerId) return undefined;
        const queueKey = JSON.stringify([options.namespaceId, options.taskQueue, options.taskQueueType]);
        await client.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))', [
          `temporal-typescript-matching-pollers:${queueKey}`,
        ]);
      }
      const partitionOwnerLockKey = JSON.stringify([
        options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId,
      ]);
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        `temporal-typescript-matching-partition-owner:${partitionOwnerLockKey}`,
      ]);
      const partitionOwner = await client.query<{ owner_id: string }>(`SELECT owners.owner_id
        FROM matching_partition_owners AS owners
        JOIN matching_service_hosts AS hosts ON hosts.host_id = owners.owner_id
        WHERE owners.namespace_id = $1 AND owners.task_queue = $2 AND owners.task_queue_type = $3
          AND owners.partition_id = $4 AND hosts.lease_until > $5`, [
        options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId, now,
      ]);
      if (options.pollerPartitionId !== undefined) {
        if (!options.pollerId) return undefined;
        const pollerOwner = await client.query<{ owner_id: string }>(`SELECT owners.owner_id
          FROM matching_partition_owners AS owners
          JOIN matching_service_hosts AS hosts ON hosts.host_id = owners.owner_id
          WHERE owners.namespace_id = $1 AND owners.task_queue = $2 AND owners.task_queue_type = $3
            AND owners.partition_id = $4 AND hosts.lease_until > $5`, [
          options.namespaceId, options.taskQueue, options.taskQueueType, options.pollerPartitionId, now,
        ]);
        if (pollerOwner.rows[0]?.owner_id !== this.matchingHostId) return undefined;
        const registeredPoller = await client.query(`SELECT 1 FROM matching_task_pollers
          WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3 AND partition_id = $4
            AND poller_id = $5 AND host_id = $6 AND lease_until > $7 AND host_instance_id = $8`, [
          options.namespaceId, options.taskQueue, options.taskQueueType, options.pollerPartitionId,
          options.pollerId, this.matchingHostId, now, this.matchingHostInstanceId,
        ]);
        if (!registeredPoller.rowCount) return undefined;
        const activePollers = await client.query<{ partition_id: number }>(`SELECT DISTINCT pollers.partition_id
          FROM matching_task_pollers AS pollers
          JOIN matching_service_hosts AS hosts ON hosts.host_id = pollers.host_id
            AND hosts.instance_id = pollers.host_instance_id
          WHERE pollers.namespace_id = $1 AND pollers.task_queue = $2 AND pollers.task_queue_type = $3
            AND pollers.lease_until > $4 AND hosts.lease_until > $4`, [
          options.namespaceId, options.taskQueue, options.taskQueueType, now,
        ]);
        const activePartitions = new Set(activePollers.rows.map(row => Number(row.partition_id)));
        if (matchingTaskQueueNearestActiveAncestor(options.partitionId, activePartitions) !== options.pollerPartitionId) {
          return undefined;
        }
      } else if (partitionOwner.rows[0]?.owner_id !== this.matchingHostId) return undefined;

      const concurrencyLimit = Number(options.queueConfig.queueConcurrencyLimit?.concurrencyLimit?.concurrentTasks);
      const lockPartition = Number.isFinite(concurrencyLimit) ? -1 : options.partitionId ?? -1;
      const queueLockKey = JSON.stringify([options.namespaceId, options.taskQueue, options.taskQueueType, lockPartition]);
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [queueLockKey]);

      if (Number.isFinite(concurrencyLimit)) {
        const activeKinds = options.kind === 'activity' ? ['activity']
          : options.kind === 'workflow' || options.kind === 'workflow-query' ? ['workflow', 'workflow-query']
            : ['nexus', 'nexus-cancel', 'nexus-handler-callback'];
        const active = await client.query<{ count: string }>(`SELECT COUNT(*) AS count FROM matching_tasks
          WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = ANY($3::text[])
            AND (state = 'started' OR (state = 'leased' AND (lease_until IS NULL OR lease_until > $4)))`,
        [options.namespaceId, options.taskQueue, activeKinds, now]);
        if (Number(active.rows[0]?.count ?? 0) >= Math.max(0, concurrencyLimit)) return undefined;
      }

      const queueRate = options.queueConfig.queueRateLimit?.rateLimit?.requestsPerSecond;
      const queueRateState = typeof queueRate === 'number' && Number.isFinite(queueRate)
        ? await this.rateBucket(client, options.namespaceId, options.taskQueue, options.taskQueueType, 0, '', Math.max(0, queueRate), now)
        : undefined;
      if (queueRateState && queueRateState.tokens < 1) {
        options.onRateLimited?.();
        return undefined;
      }

      const candidateValues: unknown[] = [options.namespaceId, options.taskQueue, options.kind, now];
      const partitionFilter = options.partitionId === undefined ? '' : `AND partition_id = $${candidateValues.push(options.partitionId)}`;
      const candidateIds = options.candidateIds === undefined ? undefined : [...new Set(options.candidateIds)];
      const candidateIdFilter = candidateIds
        ? `AND id = ANY($${candidateValues.push(candidateIds)}::text[])`
        : '';
      const order = options.queueConfig.fairnessEnabled !== true && options.partitionId !== undefined
        ? 'priority_key, created_at, id' : 'priority_key, fairness_key, created_at, id';
      const rows = await client.query(`SELECT * FROM matching_tasks
        WHERE poll_namespace_id = $1 AND task_queue = $2 AND task_kind = $3
          AND ((state = 'queued' AND available_at <= $4) OR
            (state = 'leased' AND lease_until <= $4 AND available_at <= $4)) ${partitionFilter} ${candidateIdFilter}
        ORDER BY ${order}
        LIMIT 512 FOR UPDATE SKIP LOCKED`, candidateValues);
      const eligible: Array<{ row: MatchingTaskRow; leaseMs: number }> = [];
      for (const rawRow of rows.rows) {
        const row = taskRow(rawRow as Record<string, unknown>);
        const decision = options.eligibleTasks?.get(row.id);
        if (decision) {
          if (decision.eligible) eligible.push({ row, leaseMs: decision.leaseMs ?? options.leaseMs });
          continue;
        }
        if (!options.eligible) continue;
        const provisional = toLeasedTask(row, 'eligibility-check', options.owner, now + 60_000, row.attempt + 1);
        const fallbackDecision = options.eligible(provisional);
        if (fallbackDecision?.eligible) eligible.push({ row, leaseMs: fallbackDecision.leaseMs ?? options.leaseMs });
      }
      if (!eligible.length) return undefined;

      const fairnessEnabled = options.queueConfig.fairnessEnabled === true;
      const weightOverrides = (options.queueConfig.fairnessWeightOverrides ?? {}) as Record<string, number>;
      const fairnessRate = fairnessEnabled
        ? options.queueConfig.fairnessKeysRateLimitDefault?.rateLimit?.requestsPerSecond
        : undefined;
      const fairnessPassDither = fairnessEnabled && options.queueConfig.fairnessPassDither === true;
      const initialDitherOffsets = new Map<string, number>();
      const byPriority = new Map<number, Array<{
        row: MatchingTaskRow;
        fairnessKey: string;
        leaseMs: number;
        weight: number;
        virtualFinish: number;
        hasFairnessState: boolean;
        initialVirtualFinishOffset: number;
      }>>();
      const fairnessStateCache = new Map<string, number | undefined>();
      const recentVirtualFinish = async (partitionId: number, priority: number, fairnessKey: string): Promise<number | undefined> => {
        const stateKey = JSON.stringify([partitionId, priority, fairnessKey]);
        if (!fairnessStateCache.has(stateKey)) {
          const state = await client.query<{ virtual_finish: string | number }>(`SELECT virtual_finish
            FROM matching_task_fairness_state_v2
            WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
              AND partition_id = $4 AND priority_key = $5 AND fairness_key = $6 AND updated_at >= $7 FOR UPDATE`,
          [options.namespaceId, options.taskQueue, options.taskQueueType, partitionId, priority, fairnessKey, now - 60_000]);
          fairnessStateCache.set(stateKey, state.rows[0] ? Number(state.rows[0].virtual_finish) : undefined);
        }
        return fairnessStateCache.get(stateKey);
      };
      for (const item of eligible) {
        const priority = item.row.priority_key;
        const group = byPriority.get(priority) ?? [];
        const fairnessKey = fairnessEnabled ? item.row.fairness_key : '';
        const weight = fairnessEnabled
          ? matchingTaskFairnessWeight(Number(weightOverrides[item.row.fairness_key] ?? item.row.fairness_weight))
          : 1;
        const virtualFinish = await recentVirtualFinish(item.row.partition_id, priority, fairnessKey);
        const hasFairnessState = virtualFinish !== undefined;
        const ditherKey = JSON.stringify([fairnessKey, weight]);
        let initialVirtualFinishOffset = 0;
        if (fairnessPassDither && !hasFairnessState) {
          initialVirtualFinishOffset = initialDitherOffsets.get(ditherKey) ??
            matchingTaskFairnessPassDitherOffset(fairnessKey, weight);
          initialDitherOffsets.set(ditherKey, initialVirtualFinishOffset);
        }
        group.push({ row: item.row, fairnessKey, leaseMs: Math.max(1_000, item.leaseMs), weight,
          virtualFinish: virtualFinish ?? 0, hasFairnessState,
          initialVirtualFinishOffset });
        byPriority.set(priority, group);
      }

      const priorities = [...byPriority.keys()].sort((left, right) => left - right);
      let selected: { row: MatchingTaskRow; fairnessKey: string; leaseMs: number; weight: number; virtualFinish: number } | undefined;
      let selectedFairnessBucket: BucketState | undefined;
      for (const priority of priorities) {
        const groups = byPriority.get(priority)!;
        const storedVirtualTime = fairnessEnabled
          ? await recentVirtualFinish(groups[0]!.row.partition_id, priority, matchingTaskFairnessVirtualTimeKey) : undefined;
        const activeVirtualTime = matchingTaskFairnessVirtualTime(groups, storedVirtualTime);
        if (!fairnessEnabled && options.partitionId !== undefined) {
          let earliest = groups[0]!;
          for (let index = 1; index < groups.length; index += 1) {
            const item = groups[index]!;
            if (item.row.created_at < earliest.row.created_at ||
              (item.row.created_at === earliest.row.created_at &&
                compareStringsOrdinal(item.row.id, earliest.row.id) < 0)) earliest = item;
          }
          selected = {
            ...earliest,
            virtualFinish: Math.max(activeVirtualTime, earliest.virtualFinish) +
              earliest.initialVirtualFinishOffset + 1 / earliest.weight,
          };
        } else {
          const scored = groups.map(item => ({
            ...item,
            virtualFinish: matchingTaskFairnessFinish(activeVirtualTime, item),
          })).sort((left, right) => left.virtualFinish - right.virtualFinish ||
            compareStringsOrdinal(left.fairnessKey, right.fairnessKey) ||
            left.row.created_at - right.row.created_at || compareStringsOrdinal(left.row.id, right.row.id));
          for (const item of scored) {
            if (typeof fairnessRate === 'number' && Number.isFinite(fairnessRate)) {
              const bucket = await this.rateBucket(client, options.namespaceId, options.taskQueue, options.taskQueueType, 1,
                item.fairnessKey, Math.max(0, fairnessRate) * item.weight, now);
              if (bucket.tokens < 1) {
                options.onRateLimited?.();
                continue;
              }
              selectedFairnessBucket = bucket;
            } else {
              selectedFairnessBucket = undefined;
            }
            selected = item;
            break;
          }
        }
        if (selected) break;
      }
      if (!selected) return undefined;

      if (queueRateState) await this.consumeRateBucket(client, options.namespaceId, options.taskQueue, options.taskQueueType,
        0, '', queueRateState, now);
      if (selectedFairnessBucket) await this.consumeRateBucket(client, options.namespaceId, options.taskQueue,
        options.taskQueueType, 1, selected.fairnessKey, selectedFairnessBucket, now);
      await client.query(`INSERT INTO matching_task_fairness_state_v2(
          namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key, virtual_finish, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)${fairnessEnabled ? ', ($1, $2, $3, $4, $5, $9, $7, $8)' : ''}
        ON CONFLICT(namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key)
        DO UPDATE SET virtual_finish = EXCLUDED.virtual_finish, updated_at = EXCLUDED.updated_at`,
      [options.namespaceId, options.taskQueue, options.taskQueueType, selected.row.partition_id,
        selected.row.priority_key, selected.fairnessKey, selected.virtualFinish, now,
        ...(fairnessEnabled ? [matchingTaskFairnessVirtualTimeKey] : [])]);

      const token = parseChasmActivityTaskId(selected.row.id)
        ? chasmActivityTaskToken(selected.row.id)
        : randomBytes(32).toString('base64url');
      const leaseUntil = now + selected.leaseMs;
      const update = await client.query(`UPDATE matching_tasks SET state = 'leased', task_token = $1, lease_owner = $2,
          lease_until = $3, attempt = attempt + 1, started_event_id = NULL
        WHERE id = $4 AND (state = 'queued' OR (state = 'leased' AND lease_until <= $5)) RETURNING *`,
      [token, options.owner, leaseUntil, selected.row.id, now]);
      if (update.rowCount !== 1) return undefined;
      const leased = taskRow(update.rows[0] as Record<string, unknown>);
      return toLeasedTask(leased, token, options.owner, leaseUntil, leased.attempt);
    });
  }

  async dropQueuedTask(taskId: string): Promise<{ namespaceId: string; taskQueue: string } | undefined> {
    const now = Date.now();
    const changedQueue = await this.transaction(async client => {
      const result = await client.query(`SELECT * FROM matching_tasks
        WHERE id = $1 AND (state = 'queued' OR (state = 'leased' AND lease_until <= $2)) FOR UPDATE`, [taskId, now]);
      const row = result.rows[0] ? taskRow(result.rows[0] as Record<string, unknown>) : undefined;
      if (!row) return undefined;
      await this.advanceSubqueueAck(client, row);
      const deleted = await client.query(`DELETE FROM matching_tasks WHERE id = $1
        AND (state = 'queued' OR (state = 'leased' AND lease_until <= $2))`, [taskId, now]);
      return deleted.rowCount === 1 ? { namespaceId: row.poll_namespace_id, taskQueue: row.task_queue } : undefined;
    });
    if (changedQueue) await this.publishTaskQueueChange(changedQueue.namespaceId, changedQueue.taskQueue);
    return changedQueue;
  }

  async completeTask(taskId: string, taskToken?: string): Promise<void> {
    const changedQueue = await this.transaction(async client => {
      const result = await client.query('SELECT * FROM matching_tasks WHERE id = $1 FOR UPDATE', [taskId]);
      const row = result.rows[0] ? taskRow(result.rows[0] as Record<string, unknown>) : undefined;
      if (!row || (taskToken !== undefined && row.task_token !== taskToken)) return undefined;
      await this.advanceSubqueueAck(client, row);
      await client.query('DELETE FROM matching_tasks WHERE id = $1', [taskId]);
      return { namespaceId: row.poll_namespace_id, taskQueue: row.task_queue };
    });
    if (changedQueue) await this.publishTaskQueueChange(changedQueue.namespaceId, changedQueue.taskQueue);
  }

  async releaseTask(taskId: string, taskToken: string): Promise<void> {
    const changedQueue = await this.transaction(async client => {
      const result = await client.query<{ poll_namespace_id: string; task_queue: string }>(`SELECT poll_namespace_id, task_queue
        FROM matching_tasks WHERE id = $1 AND task_token = $2 AND state = 'leased' FOR UPDATE`, [taskId, taskToken]);
      const task = result.rows[0];
      if (!task) return undefined;
      const update = await client.query(`UPDATE matching_tasks SET state = 'queued', task_token = NULL, lease_owner = NULL, lease_until = NULL
        WHERE id = $1 AND task_token = $2 AND state = 'leased'`, [taskId, taskToken]);
      return update.rowCount === 1 ? { namespaceId: task.poll_namespace_id, taskQueue: task.task_queue } : undefined;
    });
    if (changedQueue) await this.publishTaskQueueChange(changedQueue.namespaceId, changedQueue.taskQueue);
  }

  private async initialize(): Promise<void> {
    await this.transaction(async client => {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', ['temporal-typescript-matching-schema']);
      await client.query(`
      CREATE TABLE IF NOT EXISTS temporal_matching_schema_migrations (
        migration_id text PRIMARY KEY,
        completed_at bigint NOT NULL
      );
      CREATE TABLE IF NOT EXISTS matching_cluster_config (
        singleton_id integer PRIMARY KEY CHECK (singleton_id = 1),
        number_of_history_shards bigint NOT NULL,
        history_shard_hash_algorithm text NOT NULL
      );
      CREATE TABLE IF NOT EXISTS matching_task_store_state (
        id integer PRIMARY KEY CHECK (id = 1),
        bootstrap_complete integer NOT NULL DEFAULT 0,
        partition_count integer NOT NULL DEFAULT ${matchingTaskQueuePartitionCount}
      );
      CREATE TABLE IF NOT EXISTS matching_task_queue_user_data (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        version bigint NOT NULL CHECK (version > 0),
        data_base64 text NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE TABLE IF NOT EXISTS matching_task_queue_user_data_replication_outbox (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        revision bigint NOT NULL DEFAULT 1,
        sent_revision bigint NOT NULL DEFAULT 0,
        user_data_version bigint NOT NULL,
        data_base64 text NOT NULL,
        attempts integer NOT NULL DEFAULT 0,
        available_at bigint NOT NULL,
        lease_until bigint,
        last_error text,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE TABLE IF NOT EXISTS matching_worker_versioning_projection (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        source_revision bigint NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE TABLE IF NOT EXISTS matching_namespace_lifecycle (
        namespace_id text PRIMARY KEY,
        deleted boolean NOT NULL DEFAULT false
      );
      CREATE TABLE IF NOT EXISTS matching_service_hosts (
        host_id text PRIMARY KEY,
        host_name text NOT NULL,
        service_address text NOT NULL,
        lease_until bigint NOT NULL,
        updated_at bigint NOT NULL,
        instance_id text NOT NULL DEFAULT ''
      );
      CREATE INDEX IF NOT EXISTS matching_service_hosts_lease
        ON matching_service_hosts(lease_until, host_id);
      CREATE TABLE IF NOT EXISTS matching_partition_owners (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        partition_id integer NOT NULL,
        owner_id text NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, task_queue, task_queue_type, partition_id)
      );
      CREATE INDEX IF NOT EXISTS matching_partition_owners_owner
        ON matching_partition_owners(owner_id);
      CREATE TABLE IF NOT EXISTS matching_task_pollers (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        partition_id integer NOT NULL,
        poller_id text NOT NULL,
        host_id text NOT NULL,
        lease_until bigint NOT NULL,
        history_until bigint NOT NULL DEFAULT 0,
        identity text NOT NULL DEFAULT '',
        worker_instance_key text NOT NULL DEFAULT '',
        host_instance_id text NOT NULL DEFAULT '',
        PRIMARY KEY(namespace_id, task_queue, task_queue_type, partition_id, poller_id)
      );
      CREATE INDEX IF NOT EXISTS matching_task_pollers_lease
        ON matching_task_pollers(namespace_id, task_queue, task_queue_type, lease_until, partition_id);
      CREATE TABLE IF NOT EXISTS matching_task_versions (
        task_id text PRIMARY KEY,
        revision bigint NOT NULL
      );
      CREATE TABLE IF NOT EXISTS matching_tasks (
        id text PRIMARY KEY,
        temporal_task_id bigint,
        namespace_id text NOT NULL,
        poll_namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        history_shard_id bigint NOT NULL DEFAULT 0,
        task_kind text NOT NULL CHECK (task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')),
        task_queue text NOT NULL,
        scheduled_event_id bigint NOT NULL,
        available_at bigint NOT NULL,
        created_at bigint NOT NULL,
        attempt bigint NOT NULL,
        priority_key integer NOT NULL,
        partition_id integer NOT NULL DEFAULT 0,
        subqueue_index integer NOT NULL DEFAULT 0,
        task_pass bigint NOT NULL DEFAULT 0,
        fairness_key text NOT NULL,
        fairness_weight double precision NOT NULL,
        state text NOT NULL CHECK (state IN ('queued', 'leased', 'started')),
        task_token text UNIQUE,
        lease_owner text,
        lease_until bigint,
        started_event_id bigint,
        history_revision bigint NOT NULL,
        timeout_type text,
        trigger_event_id bigint,
        query_id text,
        callback_delivery_id text,
        callback_delivery_attempt bigint,
        reset_attempt integer NOT NULL DEFAULT 0,
        versioning_revision_number bigint NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS matching_tasks_poll
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, state, available_at, priority_key, fairness_key, created_at, id);
      CREATE INDEX IF NOT EXISTS matching_tasks_ready_depth
        ON matching_tasks(available_at) WHERE state = 'queued';
      CREATE INDEX IF NOT EXISTS matching_tasks_expired_lease
        ON matching_tasks(lease_until) WHERE state = 'leased';
      CREATE INDEX IF NOT EXISTS matching_tasks_lease
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, state, lease_until);
      CREATE TABLE IF NOT EXISTS matching_task_fairness_state (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        priority_key integer NOT NULL,
        fairness_key text NOT NULL,
        virtual_finish double precision NOT NULL,
        next_pass bigint NOT NULL DEFAULT 0,
        updated_at bigint NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, priority_key, fairness_key)
      );
      CREATE TABLE IF NOT EXISTS matching_task_fairness_state_v2 (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        partition_id integer NOT NULL,
        priority_key integer NOT NULL,
        fairness_key text NOT NULL,
        virtual_finish double precision NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key)
      );
      CREATE TABLE IF NOT EXISTS matching_task_queues (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        next_subqueue_index integer NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type)
      );
      CREATE TABLE IF NOT EXISTS matching_task_subqueues (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        subqueue_index integer NOT NULL,
        priority_key integer NOT NULL,
        ack_pass bigint NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, subqueue_index),
        UNIQUE (namespace_id, task_queue, task_queue_type, priority_key)
      );
      CREATE TABLE IF NOT EXISTS matching_task_rate_limit_buckets (
        namespace_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        bucket_scope integer NOT NULL,
        fairness_key text NOT NULL,
        tokens double precision NOT NULL,
        updated_at double precision NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      );
    `);
      await ensurePostgresColumns(client, 'matching_task_queue_user_data_replication_outbox', [
        ['sent_revision', 'bigint NOT NULL DEFAULT 0'],
      ]);
      await client.query(`INSERT INTO matching_task_queue_user_data_replication_outbox(
          namespace_id, task_queue, revision, sent_revision, user_data_version, data_base64,
          attempts, available_at, lease_until, last_error
        ) SELECT namespace_id, task_queue, 1, 0, version, data_base64, 0, updated_at, NULL, NULL
          FROM matching_task_queue_user_data ON CONFLICT(namespace_id, task_queue) DO NOTHING`);
      await ensurePostgresColumns(client, 'matching_task_store_state', [
        ['partition_count', `integer NOT NULL DEFAULT ${matchingTaskQueuePartitionCount}`],
      ]);
      await ensurePostgresColumns(client, 'matching_task_pollers', [
        ['identity', "text NOT NULL DEFAULT ''"],
        ['worker_instance_key', "text NOT NULL DEFAULT ''"],
        ['history_until', 'bigint NOT NULL DEFAULT 0'],
        ['host_instance_id', "text NOT NULL DEFAULT ''"],
      ]);
      await ensurePostgresColumns(client, 'matching_service_hosts', [
        ['instance_id', "text NOT NULL DEFAULT ''"],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_task_pollers_history
        ON matching_task_pollers(namespace_id, task_queue, task_queue_type, partition_id, history_until)`);
      await client.query(`INSERT INTO matching_task_store_state(id, bootstrap_complete, partition_count)
        VALUES (1, 0, ${matchingTaskQueuePartitionCount}) ON CONFLICT (id) DO NOTHING`);
      const columnsMigration = await client.query(`SELECT 1 FROM temporal_matching_schema_migrations
        WHERE migration_id = 'matching-columns-v1'`);
      if (!columnsMigration.rowCount) {
        await ensurePostgresColumns(client, 'matching_tasks', [['history_shard_id', 'bigint NOT NULL DEFAULT 0']]);
        await client.query(`INSERT INTO temporal_matching_schema_migrations(migration_id, completed_at)
          VALUES ('matching-columns-v1', $1) ON CONFLICT(migration_id) DO NOTHING`, [Date.now()]);
      }
      await ensurePostgresColumns(client, 'matching_tasks', [
        ['temporal_task_id', 'bigint'],
        ['partition_id', 'integer NOT NULL DEFAULT 0'],
        ['subqueue_index', 'integer NOT NULL DEFAULT 0'],
        ['task_pass', 'bigint NOT NULL DEFAULT 0'],
      ]);
      await ensurePostgresColumns(client, 'matching_task_fairness_state', [['next_pass', 'bigint NOT NULL DEFAULT 0']]);
      const introspectionMigration = await client.query(`SELECT 1 FROM temporal_matching_schema_migrations
        WHERE migration_id = 'matching-task-introspection-v1'`);
      if (!introspectionMigration.rowCount) {
        await client.query('UPDATE matching_task_store_state SET bootstrap_complete = 0 WHERE id = 1');
        await client.query(`INSERT INTO temporal_matching_schema_migrations(migration_id, completed_at)
          VALUES ('matching-task-introspection-v1', $1) ON CONFLICT(migration_id) DO NOTHING`, [Date.now()]);
      }
      await client.query(`CREATE INDEX IF NOT EXISTS matching_tasks_history_shard
        ON matching_tasks(history_shard_id, task_kind, state, available_at, id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_tasks_partition_poll
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, partition_id, state, available_at, priority_key, fairness_key, created_at, id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_tasks_partition_expired_lease
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, partition_id, lease_until, available_at, priority_key, fairness_key, created_at, id)
        WHERE state = 'leased'`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_tasks_ready_order
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, priority_key, fairness_key, created_at, id)
        WHERE state = 'queued'`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_tasks_ready_fifo
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, priority_key, created_at, id)
        WHERE state = 'queued'`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_tasks_admin_queue
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, subqueue_index, task_pass, temporal_task_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_tasks_missing_metadata
        ON matching_tasks(id) WHERE temporal_task_id IS NULL OR task_pass = 0`);
      await client.query(`UPDATE matching_task_store_state SET bootstrap_complete = 0
        WHERE id = 1 AND EXISTS (SELECT 1 FROM matching_tasks
          WHERE temporal_task_id IS NULL OR task_pass = 0)`);
      await client.query(`INSERT INTO matching_cluster_config(
          singleton_id, number_of_history_shards, history_shard_hash_algorithm
        ) VALUES (1, $1, $2) ON CONFLICT(singleton_id) DO NOTHING`,
      [this.historyShardCount, HISTORY_SHARD_HASH_ALGORITHM]);
      const stored = await client.query<{ number_of_history_shards: string | number; history_shard_hash_algorithm: string }>(
        `SELECT number_of_history_shards, history_shard_hash_algorithm
          FROM matching_cluster_config WHERE singleton_id = 1 FOR UPDATE`,
      );
      const row = stored.rows[0];
      if (!row || Number(row.number_of_history_shards) !== this.historyShardCount ||
        row.history_shard_hash_algorithm !== HISTORY_SHARD_HASH_ALGORITHM) {
        throw new Error(`Matching shard configuration mismatch: database uses ${row?.number_of_history_shards ?? 'unknown'} History shards with ${row?.history_shard_hash_algorithm ?? 'unknown'}, process requested ${this.historyShardCount} with ${HISTORY_SHARD_HASH_ALGORITHM}`);
      }

      const partitionConfig = await client.query<{ partition_count: number }>(
        'SELECT partition_count FROM matching_task_store_state WHERE id = 1 FOR UPDATE',
      );
      const storedPartitionCount = Number(partitionConfig.rows[0]?.partition_count);
      if (storedPartitionCount !== matchingTaskQueuePartitionCount) {
        const activeTaskCount = await client.query<{ count: string }>('SELECT COUNT(*) AS count FROM matching_tasks');
        if (Number(activeTaskCount.rows[0]?.count ?? 0) > 0) {
          throw new Error(`Matching task queue partition configuration mismatch: database uses ${storedPartitionCount} partitions, process requested ${matchingTaskQueuePartitionCount}; drain all task queues before changing the configured count`);
        }
        await client.query('UPDATE matching_task_store_state SET partition_count = $1 WHERE id = 1', [matchingTaskQueuePartitionCount]);
      }

      const partitionMigration = await client.query(`SELECT 1 FROM temporal_matching_schema_migrations
        WHERE migration_id = 'matching-task-partitions-v1'`);
      if (!partitionMigration.rowCount) {
        const tasks = await client.query<{ id: string }>('SELECT id FROM matching_tasks');
        for (let offset = 0; offset < tasks.rows.length; offset += 1_000) {
          const batch = tasks.rows.slice(offset, offset + 1_000);
          await client.query(`UPDATE matching_tasks AS task SET partition_id = mapping.partition_id
            FROM unnest($1::text[], $2::integer[]) AS mapping(id, partition_id)
            WHERE task.id = mapping.id`, [
            batch.map(task => task.id),
            batch.map(task => matchingTaskPartitionIndex(task.id)),
          ]);
        }
        await client.query(`INSERT INTO temporal_matching_schema_migrations(migration_id, completed_at)
          VALUES ('matching-task-partitions-v1', $1) ON CONFLICT(migration_id) DO NOTHING`, [Date.now()]);
      }

      const shardMigration = await client.query(`SELECT 1 FROM temporal_matching_schema_migrations
        WHERE migration_id = 'matching-history-shards-v1'`);
      if (!shardMigration.rowCount) {
        const tasks = await client.query<{ id: string; namespace_id: string; workflow_id: string }>(
          'SELECT id, namespace_id, workflow_id FROM matching_tasks WHERE history_shard_id = 0',
        );
        for (const task of tasks.rows) {
          await client.query(`UPDATE matching_tasks SET history_shard_id = $1
            WHERE id = $2 AND history_shard_id = 0`, [
            workflowHistoryShardId(task.namespace_id, task.workflow_id, this.historyShardCount), task.id,
          ]);
        }
        await client.query(`INSERT INTO temporal_matching_schema_migrations(migration_id, completed_at)
          VALUES ('matching-history-shards-v1', $1) ON CONFLICT(migration_id) DO NOTHING`, [Date.now()]);
      }

      const taskKindMigration = await client.query(`SELECT 1 FROM temporal_matching_schema_migrations
        WHERE migration_id = 'matching-task-kinds-v1'`);
      if (!taskKindMigration.rowCount) {
        await client.query('ALTER TABLE matching_tasks DROP CONSTRAINT IF EXISTS matching_tasks_task_kind_check');
        await client.query(`ALTER TABLE matching_tasks ADD CONSTRAINT matching_tasks_task_kind_check
          CHECK (task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback'))`);
        await client.query(`INSERT INTO temporal_matching_schema_migrations(migration_id, completed_at)
          VALUES ('matching-task-kinds-v1', $1) ON CONFLICT(migration_id) DO NOTHING`, [Date.now()]);
      }
    });
  }

  private async rateBucket(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
  ): Promise<BucketState> {
    await client.query(`INSERT INTO matching_task_rate_limit_buckets(
        namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key, tokens, updated_at
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key) DO NOTHING`,
    [namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey,
      Math.max(1, requestsPerSecond), now]);
    const result = await client.query<{ tokens: string | number; updated_at: string | number }>(`SELECT tokens, updated_at
      FROM matching_task_rate_limit_buckets
      WHERE namespace_id = $1 AND task_queue = $2 AND task_queue_type = $3
        AND bucket_scope = $4 AND fairness_key = $5 FOR UPDATE`,
    [namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey]);
    const row = result.rows[0];
    if (!row) throw new Error('Matching task rate limit bucket could not be initialized');
    const capacity = Math.max(1, requestsPerSecond);
    const storedTokens = Number(row.tokens);
    const updatedAt = Number(row.updated_at);
    const replenished = storedTokens + Math.max(0, now - updatedAt) / 1000 * requestsPerSecond;
    return { tokens: requestsPerSecond === 0 ? 0 : Math.min(capacity, replenished), updatedAt: Math.max(now, updatedAt) };
  }

  private async consumeRateBucket(
    client: PoolClient,
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    bucket: BucketState,
    now: number,
  ): Promise<void> {
    await client.query(`INSERT INTO matching_task_rate_limit_buckets(
        namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key, tokens, updated_at
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      DO UPDATE SET tokens = EXCLUDED.tokens, updated_at = EXCLUDED.updated_at`,
    [namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey,
      Math.max(0, bucket.tokens - 1), Math.max(now, bucket.updatedAt)]);
  }

  private startMatchingHostLeaseRefresh(): void {
    if (this.matchingHostLeaseTimer || this.closed) return;
    const refreshIntervalMs = leaseRefreshIntervalMs(this.matchingHostLeaseMs);
    this.matchingHostLeaseTimer = setInterval(() => {
      if (this.matchingHostLeaseRefresh || this.closed) return;
      const refresh = this.refreshMatchingHostLease();
      this.matchingHostLeaseRefresh = refresh;
      void refresh
        .catch(error => console.error('Unable to refresh PostgreSQL Matching host lease', error))
        .finally(() => {
          if (this.matchingHostLeaseRefresh === refresh) this.matchingHostLeaseRefresh = undefined;
        });
    }, refreshIntervalMs);
    this.matchingHostLeaseTimer.unref();
  }

  private async refreshMatchingHostLease(): Promise<void> {
    if (this.closed) return;
    const now = Date.now();
    await this.transaction(async client => {
      this.matchingHostRegistrationStarted = true;
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        'temporal-typescript-matching-host-membership',
      ]);
      await client.query(`INSERT INTO matching_service_hosts(
          host_id, host_name, service_address, lease_until, updated_at, instance_id
        ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT(host_id) DO NOTHING`, [
        this.matchingHostId,
        this.matchingHostName,
        this.matchingServiceAddress,
        now + this.matchingHostLeaseMs,
        now,
        this.matchingHostInstanceId,
      ]);
      const host = await client.query<{ lease_until: string | number; instance_id: string }>(`SELECT lease_until, instance_id
        FROM matching_service_hosts WHERE host_id = $1 FOR UPDATE`, [this.matchingHostId]);
      const current = host.rows[0];
      if (!current) throw new Error(`Matching host ${this.matchingHostId} could not register its lease`);
      if (current.instance_id !== this.matchingHostInstanceId && Number(current.lease_until) > now) {
        throw new Error(`Matching host ID ${this.matchingHostId} is already active in another process; configure a unique TEMPORAL_MATCHING_HOST_ID`);
      }
      await client.query(`UPDATE matching_service_hosts SET host_name = $2, service_address = $3,
          lease_until = $4, updated_at = $5, instance_id = $6 WHERE host_id = $1`, [
        this.matchingHostId,
        this.matchingHostName,
        this.matchingServiceAddress,
        now + this.matchingHostLeaseMs,
        now,
        this.matchingHostInstanceId,
      ]);
      await client.query('DELETE FROM matching_service_hosts WHERE lease_until <= $1', [now]);
    });
  }

  private async assertMatchingHostSession(client: PoolClient, now: number): Promise<boolean> {
    const host = await client.query<{ lease_until: string | number; instance_id: string }>(`SELECT lease_until, instance_id
      FROM matching_service_hosts WHERE host_id = $1 FOR SHARE`, [this.matchingHostId]);
    return host.rows[0]?.instance_id === this.matchingHostInstanceId && Number(host.rows[0].lease_until) > now;
  }

  /** Runs from close(), after `closed` is set, so it bypasses the closed-store guard in transaction(). */
  private async releaseMatchingHostLease(): Promise<void> {
    await withPostgresTransaction(this.pool, async client => {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        'temporal-typescript-matching-host-membership',
      ]);
      const released = await client.query('DELETE FROM matching_service_hosts WHERE host_id = $1 AND instance_id = $2',
        [this.matchingHostId, this.matchingHostInstanceId]);
      if (released.rowCount) {
        await client.query('DELETE FROM matching_partition_owners WHERE owner_id = $1', [this.matchingHostId]);
      }
    });
  }

  private async startNotificationListener(): Promise<void> {
    if (this.closed || !this.notificationPool || this.notificationClient) return;
    let client: PoolClient | undefined;
    try {
      client = await this.notificationPool.connect();
      this.notificationClient = client;
      client.on('notification', notification => this.handleTaskQueueNotification(notification.payload));
      client.on('error', error => this.handleNotificationListenerError(client!, error));
      client.on('end', () => this.handleNotificationListenerError(client!, new Error('PostgreSQL notification connection ended')));
      await client.query('LISTEN temporal_matching_task_updates');
    } catch (error) {
      if (client) this.handleNotificationListenerError(client, error instanceof Error ? error : new Error(String(error)));
      else this.scheduleNotificationListenerReconnect();
    }
  }

  private handleNotificationListenerError(client: PoolClient, error: Error): void {
    if (this.notificationClient !== client) return;
    this.notificationClient = undefined;
    client.release(true);
    if (!this.closed) {
      console.error('PostgreSQL Matching task notifications disconnected; polling fallback remains active', error);
      this.scheduleNotificationListenerReconnect();
    }
  }

  private scheduleNotificationListenerReconnect(): void {
    if (this.closed || !this.notificationPool || this.notificationReconnectTimer) return;
    this.notificationReconnectTimer = setTimeout(() => {
      this.notificationReconnectTimer = undefined;
      void this.startNotificationListener();
    }, 1_000);
    this.notificationReconnectTimer.unref();
  }

  private handleTaskQueueNotification(payload: string | undefined): void {
    if (!payload) return;
    try {
      const message = JSON.parse(payload) as { namespaceId?: unknown; taskQueue?: unknown };
      if (typeof message.namespaceId === 'string' && typeof message.taskQueue === 'string') {
        this.taskQueueChanges.notify(message.namespaceId, message.taskQueue);
      }
    } catch {
      // Ignore malformed notifications and let the poll recheck its durable queue.
    }
  }

  private async ensureNamespaceActiveInsideTransaction(client: PoolClient, namespaceId: string): Promise<boolean> {
    await client.query(`INSERT INTO matching_namespace_lifecycle(namespace_id, deleted) VALUES ($1, false)
      ON CONFLICT(namespace_id) DO NOTHING`, [namespaceId]);
    const state = await client.query<{ deleted: boolean | number }>(`SELECT deleted FROM matching_namespace_lifecycle
      WHERE namespace_id = $1 FOR SHARE`, [namespaceId]);
    return state.rows[0]?.deleted !== true && state.rows[0]?.deleted !== 1;
  }

  private async publishTaskQueueChange(namespaceId: string, taskQueue: string): Promise<void> {
    this.taskQueueChanges.notify(namespaceId, taskQueue);
    if (!this.notificationPool) return;
    await this.pool.query('SELECT pg_notify($1, $2)', [
      'temporal_matching_task_updates', JSON.stringify({ namespaceId, taskQueue }),
    ]);
  }

  private async transaction<T>(operation: (client: PoolClient) => Promise<T>): Promise<T> {
    if (this.closed) throw new Error('PostgreSQL Matching task store is closed');
    return withPostgresTransaction(this.pool, operation);
  }
}
