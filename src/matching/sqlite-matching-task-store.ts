import { randomBytes } from 'node:crypto';
import { hostname } from 'node:os';
import Database from 'better-sqlite3';
import { cacheStatements } from '../persistence/sqlite-statement-cache.js';
import { assertSqliteRuntimeSupported } from '../persistence/sqlite-runtime.js';
import type { LeasedTask, MatchingTaskKind, MatchingTaskSnapshot } from '../domain.js';
import { compareStringsOrdinal } from '../string-order.js';
import { chasmActivityTaskToken, parseChasmActivityTaskId } from './chasm-activity-task.js';
import {
  DEFAULT_HISTORY_SHARD_COUNT,
  HISTORY_SHARD_HASH_ALGORITHM,
  validateHistoryShardCount,
  workflowHistoryShardId,
} from '../history/history-shards.js';
import {
  allocateMatchingTaskPass,
  MatchingFairnessProbeCache,
  matchingFairCandidatesSync,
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
  type MatchingTaskLeaseOptions,
  type MatchingTaskPollerOptions,
  type MatchingTaskQueueQuery,
  type MatchingTaskQueueRecord,
  type MatchingTaskQueueUserDataRecord,
  type MatchingTaskQueueUserDataReplicationOutboxRecord,
  type MatchingTaskStore,
  type WorkerVersioningProjectionApplyResult,
} from './matching-task-store.js';
import {
  matchingTaskQueueNearestActiveAncestor,
  matchingTaskPartitionIndex,
  matchingTaskQueueParentPartitionIndex,
  matchingTaskQueuePartitionCount,
} from './task-queue-partitions.js';
import type { MatchingPartitionOwner } from './matching-partition-ownership.js';
import { MatchingTaskQueueChangeNotifier } from './task-queue-change-notifier.js';

interface MatchingTaskRow {
  id: string;
  temporal_task_id: number | bigint | string | null;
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
  task_pass: number | bigint | string;
  task_pass_text?: string;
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

interface FairnessRow {
  virtual_finish: number;
  updated_at: number;
}

interface BucketState {
  tokens: number;
  updatedAt: number;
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

function taskPassValue(row: MatchingTaskRow): bigint {
  return BigInt(row.task_pass_text ?? row.task_pass);
}

export interface SQLiteMatchingHostOptions {
  hostName?: string;
  address?: string;
}

export class SQLiteMatchingTaskStore implements MatchingTaskStore {
  readonly supportsSmallFifoCandidateReads = true;
  private readonly db: Database.Database;
  private readonly historyShardCount: number;
  private readonly matchingHostName: string;
  private readonly matchingServiceAddress: string;
  private readonly taskQueueChanges = new MatchingTaskQueueChangeNotifier();
  private readonly fairnessProbes = new MatchingFairnessProbeCache();

  constructor(
    filename: string,
    historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
    hostOptions: SQLiteMatchingHostOptions = {},
  ) {
    validateHistoryShardCount(historyShardCount);
    this.historyShardCount = historyShardCount;
    this.matchingHostName = (hostOptions.hostName ?? process.env.TEMPORAL_MATCHING_OWNER_HOSTNAME ?? hostname()).trim();
    this.matchingServiceAddress = (hostOptions.address ?? process.env.TEMPORAL_MATCHING_SERVICE_ADVERTISE_ADDRESS ??
      process.env.TEMPORAL_MATCHING_ADDRESS ?? '127.0.0.1:7235').trim();
    assertSqliteRuntimeSupported();
    this.db = cacheStatements(new Database(filename));
    this.db.pragma('journal_mode = WAL');
    this.db.pragma('busy_timeout = 5000');
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS matching_cluster_config (
        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        number_of_history_shards INTEGER NOT NULL,
        history_shard_hash_algorithm TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS matching_task_store_state (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        bootstrap_complete INTEGER NOT NULL DEFAULT 0
      );
      INSERT OR IGNORE INTO matching_task_store_state(id, bootstrap_complete) VALUES (1, 0);
      CREATE TABLE IF NOT EXISTS matching_task_queue_user_data (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        version INTEGER NOT NULL CHECK (version > 0),
        data_base64 TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE TABLE IF NOT EXISTS matching_task_queue_user_data_replication_outbox (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        revision INTEGER NOT NULL DEFAULT 1,
        sent_revision INTEGER NOT NULL DEFAULT 0,
        user_data_version INTEGER NOT NULL,
        data_base64 TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        available_at INTEGER NOT NULL,
        lease_until INTEGER,
        last_error TEXT,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE TABLE IF NOT EXISTS matching_worker_versioning_projection (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        source_revision INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE TABLE IF NOT EXISTS matching_namespace_lifecycle (
        namespace_id TEXT PRIMARY KEY,
        deleted INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE IF NOT EXISTS matching_task_versions (
        task_id TEXT PRIMARY KEY,
        revision INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS matching_task_pollers (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        partition_id INTEGER NOT NULL,
        poller_id TEXT NOT NULL,
        host_id TEXT NOT NULL,
        lease_until INTEGER NOT NULL,
        history_until INTEGER NOT NULL DEFAULT 0,
        identity TEXT NOT NULL DEFAULT '',
        worker_instance_key TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, partition_id, poller_id)
      );
      CREATE INDEX IF NOT EXISTS matching_task_pollers_lease
        ON matching_task_pollers(namespace_id, task_queue, task_queue_type, lease_until, partition_id);
      CREATE TABLE IF NOT EXISTS matching_tasks (
        id TEXT PRIMARY KEY,
        temporal_task_id INTEGER,
        namespace_id TEXT NOT NULL,
        poll_namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        history_shard_id INTEGER NOT NULL DEFAULT 0,
        task_kind TEXT NOT NULL CHECK (task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')),
        task_queue TEXT NOT NULL,
        scheduled_event_id INTEGER NOT NULL,
        available_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        attempt INTEGER NOT NULL,
        priority_key INTEGER NOT NULL,
        partition_id INTEGER NOT NULL DEFAULT 0,
        subqueue_index INTEGER NOT NULL DEFAULT 0,
        task_pass INTEGER NOT NULL DEFAULT 0,
        fairness_key TEXT NOT NULL,
        fairness_weight REAL NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('queued', 'leased', 'started')),
        task_token TEXT,
        lease_owner TEXT,
        lease_until INTEGER,
        started_event_id INTEGER,
        history_revision INTEGER NOT NULL,
        timeout_type TEXT,
        trigger_event_id INTEGER,
        query_id TEXT,
        callback_delivery_id TEXT,
        callback_delivery_attempt INTEGER,
        reset_attempt INTEGER NOT NULL DEFAULT 0,
        versioning_revision_number INTEGER NOT NULL DEFAULT 0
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
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        priority_key INTEGER NOT NULL,
        fairness_key TEXT NOT NULL,
        virtual_finish REAL NOT NULL,
        next_pass INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, priority_key, fairness_key)
      );
      CREATE TABLE IF NOT EXISTS matching_task_fairness_state_v2 (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        partition_id INTEGER NOT NULL,
        priority_key INTEGER NOT NULL,
        fairness_key TEXT NOT NULL,
        virtual_finish REAL NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key)
      );
      CREATE TABLE IF NOT EXISTS matching_task_queues (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        next_subqueue_index INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type)
      );
      CREATE TABLE IF NOT EXISTS matching_task_subqueues (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        subqueue_index INTEGER NOT NULL,
        priority_key INTEGER NOT NULL,
        ack_pass INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, subqueue_index),
        UNIQUE (namespace_id, task_queue, task_queue_type, priority_key)
      );
      CREATE TABLE IF NOT EXISTS matching_task_rate_limit_buckets (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        bucket_scope INTEGER NOT NULL,
        fairness_key TEXT NOT NULL,
        tokens REAL NOT NULL,
        updated_at REAL NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      );
    `);
    const userDataReplicationOutboxColumns = this.db.prepare(
      'PRAGMA table_info(matching_task_queue_user_data_replication_outbox)',
    ).all() as Array<{ name: string }>;
    if (!userDataReplicationOutboxColumns.some(column => column.name === 'sent_revision')) {
      this.db.exec(`ALTER TABLE matching_task_queue_user_data_replication_outbox
        ADD COLUMN sent_revision INTEGER NOT NULL DEFAULT 0`);
    }
    this.db.exec(`INSERT OR IGNORE INTO matching_task_queue_user_data_replication_outbox(
        namespace_id, task_queue, revision, sent_revision, user_data_version, data_base64, attempts,
        available_at, lease_until, last_error
      ) SELECT namespace_id, task_queue, 1, 0, version, data_base64, 0, updated_at, NULL, NULL
        FROM matching_task_queue_user_data`);
    const initializeShardConfig = this.db.transaction(() => {
      this.db.prepare(`INSERT OR IGNORE INTO matching_cluster_config(
        singleton_id, number_of_history_shards, history_shard_hash_algorithm
      ) VALUES (1, ?, ?)`).run(this.historyShardCount, HISTORY_SHARD_HASH_ALGORITHM);
      const stored = this.db.prepare(`SELECT number_of_history_shards, history_shard_hash_algorithm
        FROM matching_cluster_config WHERE singleton_id = 1`).get() as {
          number_of_history_shards: number;
          history_shard_hash_algorithm: string;
        } | undefined;
      if (!stored || stored.number_of_history_shards !== this.historyShardCount ||
        stored.history_shard_hash_algorithm !== HISTORY_SHARD_HASH_ALGORITHM) {
        throw new Error(`Matching shard configuration mismatch: database uses ${stored?.number_of_history_shards ?? 'unknown'} History shards with ${stored?.history_shard_hash_algorithm ?? 'unknown'}, process requested ${this.historyShardCount} with ${HISTORY_SHARD_HASH_ALGORITHM}`);
      }
    });
    initializeShardConfig.immediate();
    this.migrateMatchingTaskKinds();
    this.migrateHistoryShards();
    this.migrateTaskQueueIntrospection();
  }

  private migrateMatchingTaskKinds(): void {
    const migrate = this.db.transaction(() => {
      const table = this.db.prepare(`SELECT sql FROM sqlite_master
        WHERE type = 'table' AND name = 'matching_tasks'`).get() as { sql: string } | undefined;
      if (!table || table.sql.includes("'nexus'")) return;
      this.db.exec(`
        CREATE TABLE matching_tasks_v2 (
          id TEXT PRIMARY KEY,
          temporal_task_id INTEGER,
          namespace_id TEXT NOT NULL,
          poll_namespace_id TEXT NOT NULL,
          workflow_id TEXT NOT NULL,
          run_id TEXT NOT NULL,
          history_shard_id INTEGER NOT NULL DEFAULT 0,
          task_kind TEXT NOT NULL CHECK (task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')),
          task_queue TEXT NOT NULL,
          scheduled_event_id INTEGER NOT NULL,
          available_at INTEGER NOT NULL,
          created_at INTEGER NOT NULL,
          attempt INTEGER NOT NULL,
          priority_key INTEGER NOT NULL,
          partition_id INTEGER NOT NULL DEFAULT 0,
          subqueue_index INTEGER NOT NULL DEFAULT 0,
          task_pass INTEGER NOT NULL DEFAULT 0,
          fairness_key TEXT NOT NULL,
          fairness_weight REAL NOT NULL,
          state TEXT NOT NULL CHECK (state IN ('queued', 'leased', 'started')),
          task_token TEXT,
          lease_owner TEXT,
          lease_until INTEGER,
          started_event_id INTEGER,
          history_revision INTEGER NOT NULL,
          timeout_type TEXT,
          trigger_event_id INTEGER,
          query_id TEXT,
          callback_delivery_id TEXT,
          callback_delivery_attempt INTEGER,
          reset_attempt INTEGER NOT NULL DEFAULT 0,
          versioning_revision_number INTEGER NOT NULL DEFAULT 0
        );
        INSERT INTO matching_tasks_v2(
          id, temporal_task_id, namespace_id, poll_namespace_id, workflow_id, run_id, task_kind, task_queue,
          scheduled_event_id, available_at, created_at, attempt, priority_key, fairness_key,
          fairness_weight, state, task_token, lease_owner, lease_until, started_event_id,
          history_revision, timeout_type, trigger_event_id, query_id, callback_delivery_id,
          callback_delivery_attempt, reset_attempt, versioning_revision_number
        ) SELECT
          id, NULL, namespace_id, poll_namespace_id, workflow_id, run_id, task_kind, task_queue,
          scheduled_event_id, available_at, created_at, attempt, priority_key, fairness_key,
          fairness_weight, state, task_token, lease_owner, lease_until, started_event_id,
          history_revision, timeout_type, trigger_event_id, query_id, callback_delivery_id,
          callback_delivery_attempt, reset_attempt, versioning_revision_number
        FROM matching_tasks;
        DROP TABLE matching_tasks;
        ALTER TABLE matching_tasks_v2 RENAME TO matching_tasks;
        CREATE INDEX matching_tasks_poll
          ON matching_tasks(poll_namespace_id, task_queue, task_kind, state, available_at, priority_key, fairness_key, created_at, id);
        CREATE INDEX matching_tasks_lease
          ON matching_tasks(poll_namespace_id, task_queue, task_kind, state, lease_until);
      `);
    });
    migrate.immediate();
  }

  private migrateHistoryShards(): void {
    const columns = this.db.prepare('PRAGMA table_info(matching_tasks)').all() as Array<{ name: string }>;
    if (!columns.some(column => column.name === 'history_shard_id')) {
      this.db.exec('ALTER TABLE matching_tasks ADD COLUMN history_shard_id INTEGER NOT NULL DEFAULT 0');
    }
    const backfill = this.db.transaction(() => {
      const rows = this.db.prepare(`SELECT id, namespace_id, workflow_id FROM matching_tasks
        WHERE history_shard_id = 0`).all() as Array<{ id: string; namespace_id: string; workflow_id: string }>;
      const update = this.db.prepare('UPDATE matching_tasks SET history_shard_id = ? WHERE id = ? AND history_shard_id = 0');
      for (const row of rows) {
        update.run(workflowHistoryShardId(row.namespace_id, row.workflow_id, this.historyShardCount), row.id);
      }
    });
    backfill.immediate();
    this.db.exec(`CREATE INDEX IF NOT EXISTS matching_tasks_history_shard
      ON matching_tasks(history_shard_id, task_kind, state, available_at, id)`);
  }

  private migrateTaskQueueIntrospection(): void {
    const taskColumns = this.db.prepare('PRAGMA table_info(matching_tasks)').all() as Array<{ name: string }>;
    let schemaChanged = false;
    if (!taskColumns.some(column => column.name === 'temporal_task_id')) {
      this.db.exec('ALTER TABLE matching_tasks ADD COLUMN temporal_task_id INTEGER');
      schemaChanged = true;
    }
    if (!taskColumns.some(column => column.name === 'partition_id')) {
      this.db.exec('ALTER TABLE matching_tasks ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0');
      schemaChanged = true;
    }
    if (!taskColumns.some(column => column.name === 'subqueue_index')) {
      this.db.exec('ALTER TABLE matching_tasks ADD COLUMN subqueue_index INTEGER NOT NULL DEFAULT 0');
      schemaChanged = true;
    }
    if (!taskColumns.some(column => column.name === 'task_pass')) {
      this.db.exec('ALTER TABLE matching_tasks ADD COLUMN task_pass INTEGER NOT NULL DEFAULT 0');
      schemaChanged = true;
    }
    const fairnessColumns = this.db.prepare('PRAGMA table_info(matching_task_fairness_state)').all() as Array<{ name: string }>;
    if (!fairnessColumns.some(column => column.name === 'next_pass')) {
      this.db.exec('ALTER TABLE matching_task_fairness_state ADD COLUMN next_pass INTEGER NOT NULL DEFAULT 0');
      schemaChanged = true;
    }
    this.db.exec(`CREATE TABLE IF NOT EXISTS matching_task_queues (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        next_subqueue_index INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type)
      );
      CREATE TABLE IF NOT EXISTS matching_task_subqueues (
        namespace_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        subqueue_index INTEGER NOT NULL,
        priority_key INTEGER NOT NULL,
        ack_pass INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, subqueue_index),
        UNIQUE (namespace_id, task_queue, task_queue_type, priority_key)
      );
      CREATE INDEX IF NOT EXISTS matching_tasks_admin_queue
        ON matching_tasks(poll_namespace_id, task_queue, task_kind, subqueue_index, task_pass, temporal_task_id);`);
    this.db.exec(`CREATE INDEX IF NOT EXISTS matching_tasks_partition_poll
      ON matching_tasks(poll_namespace_id, task_queue, task_kind, partition_id, state, available_at, priority_key, fairness_key, created_at, id)`);
    this.db.exec(`CREATE INDEX IF NOT EXISTS matching_tasks_partition_expired_lease
      ON matching_tasks(poll_namespace_id, task_queue, task_kind, partition_id, lease_until, available_at, priority_key, fairness_key, created_at, id)
      WHERE state = 'leased'`);
    this.db.exec(`CREATE INDEX IF NOT EXISTS matching_tasks_ready_order
      ON matching_tasks(poll_namespace_id, task_queue, task_kind, priority_key, fairness_key, created_at, id)
      WHERE state = 'queued'`);
    this.db.exec(`CREATE INDEX IF NOT EXISTS matching_tasks_ready_fifo
      ON matching_tasks(poll_namespace_id, task_queue, task_kind, priority_key, created_at, id)
      WHERE state = 'queued'`);
    const pollerColumns = this.db.prepare('PRAGMA table_info(matching_task_pollers)').all() as Array<{ name: string }>;
    if (!pollerColumns.some(column => column.name === 'identity')) {
      this.db.exec("ALTER TABLE matching_task_pollers ADD COLUMN identity TEXT NOT NULL DEFAULT ''");
    }
    if (!pollerColumns.some(column => column.name === 'worker_instance_key')) {
      this.db.exec("ALTER TABLE matching_task_pollers ADD COLUMN worker_instance_key TEXT NOT NULL DEFAULT ''");
    }
    if (!pollerColumns.some(column => column.name === 'history_until')) {
      this.db.exec('ALTER TABLE matching_task_pollers ADD COLUMN history_until INTEGER NOT NULL DEFAULT 0');
    }
    this.db.exec(`CREATE INDEX IF NOT EXISTS matching_task_pollers_history
      ON matching_task_pollers(namespace_id, task_queue, task_queue_type, partition_id, history_until)`);
    if (schemaChanged) {
      this.db.prepare('UPDATE matching_task_store_state SET bootstrap_complete = 0 WHERE id = 1').run();
    }
    const storeStateColumns = this.db.prepare('PRAGMA table_info(matching_task_store_state)').all() as Array<{ name: string }>;
    if (!storeStateColumns.some(column => column.name === 'partition_count')) {
      this.db.exec(`ALTER TABLE matching_task_store_state ADD COLUMN partition_count INTEGER NOT NULL DEFAULT ${matchingTaskQueuePartitionCount}`);
      const rows = this.db.prepare('SELECT id FROM matching_tasks').all() as Array<{ id: string }>;
      const updatePartition = this.db.prepare('UPDATE matching_tasks SET partition_id = ? WHERE id = ?');
      const backfill = this.db.transaction(() => {
        for (const row of rows) updatePartition.run(matchingTaskPartitionIndex(row.id), row.id);
      });
      backfill.immediate();
    }
    const partitionConfig = this.db.prepare('SELECT partition_count FROM matching_task_store_state WHERE id = 1')
      .get() as { partition_count: number } | undefined;
    if (!partitionConfig) throw new Error('Matching task queue partition configuration is missing');
    if (partitionConfig.partition_count !== matchingTaskQueuePartitionCount) {
      const activeTaskCount = this.db.prepare('SELECT COUNT(*) AS count FROM matching_tasks').get() as { count: number };
      if (activeTaskCount.count > 0) {
        throw new Error(`Matching task queue partition configuration mismatch: database uses ${partitionConfig.partition_count} partitions, process requested ${matchingTaskQueuePartitionCount}; drain all task queues before changing the configured count`);
      }
      this.db.prepare('UPDATE matching_task_store_state SET partition_count = ? WHERE id = 1')
        .run(matchingTaskQueuePartitionCount);
    }
    this.db.exec(`CREATE INDEX IF NOT EXISTS matching_tasks_missing_metadata
      ON matching_tasks(id) WHERE temporal_task_id IS NULL OR task_pass = 0`);
    const missingMetadata = this.db.prepare(`SELECT 1 FROM matching_tasks
      WHERE temporal_task_id IS NULL OR task_pass = 0 LIMIT 1`).get();
    if (missingMetadata) {
      this.db.prepare('UPDATE matching_task_store_state SET bootstrap_complete = 0 WHERE id = 1').run();
    }
  }

  close(): void {
    this.taskQueueChanges.close();
    this.db.close();
  }

  healthCheck(): void {
    const row = this.db.prepare('SELECT bootstrap_complete FROM matching_task_store_state WHERE id = 1')
      .get() as { bootstrap_complete: number } | undefined;
    if (!row || row.bootstrap_complete !== 1) throw new Error('Matching task store is not ready');
  }

  getQueueDepth(now: number): number {
    return (this.getQueueBacklogStats(now)).approximateBacklogCount;
  }

  getQueueBacklogStats(now: number) {
    const row = this.db.prepare(`SELECT COUNT(*) AS count, MIN(created_at) AS oldest
      FROM matching_tasks WHERE available_at <= ?
        AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?))`).get(now, now) as { count: string | number; oldest: string | number | null };
    return {
      approximateBacklogCount: Number(row?.count ?? 0),
      approximateBacklogAgeMs: Math.max(0, now - Number(row?.oldest ?? now)),
    };
  }

  getTaskQueueUserDataReplicationOutboxDepth(now: number): number {
    return (this.db.prepare(`SELECT COUNT(*) AS count FROM matching_task_queue_user_data_replication_outbox
      WHERE sent_revision < revision AND available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)`).get(now, now) as { count: number }).count;
  }

  getTaskQueueUserData(namespaceId: string, taskQueue: string): MatchingTaskQueueUserDataRecord | undefined {
    const row = this.db.prepare(`SELECT version, data_base64, updated_at
      FROM matching_task_queue_user_data WHERE namespace_id = ? AND task_queue = ?`)
      .get(namespaceId, taskQueue) as { version: number; data_base64: string; updated_at: number } | undefined;
    return row ? {
      namespaceId,
      taskQueue,
      version: row.version,
      dataBase64: row.data_base64,
      updatedAt: row.updated_at,
    } : undefined;
  }

  isNamespaceDeleted(namespaceId: string): boolean {
    const row = this.db.prepare(`SELECT deleted FROM matching_namespace_lifecycle WHERE namespace_id = ?`)
      .get(namespaceId) as { deleted: number } | undefined;
    return row?.deleted === 1;
  }

  deleteNamespaceUserData(namespaceId: string): void {
    const taskQueues = this.db.transaction(() => {
      this.db.prepare(`INSERT INTO matching_namespace_lifecycle(namespace_id, deleted) VALUES (?, 1)
        ON CONFLICT(namespace_id) DO UPDATE SET deleted = 1`).run(namespaceId);
      const rows = this.db.prepare(`SELECT task_queue FROM matching_task_queue_user_data
        WHERE namespace_id = ? UNION SELECT task_queue FROM matching_worker_versioning_projection
        WHERE namespace_id = ?`).all(namespaceId, namespaceId) as Array<{ task_queue: string }>;
      this.db.prepare('DELETE FROM matching_task_queue_user_data WHERE namespace_id = ?').run(namespaceId);
      this.db.prepare('DELETE FROM matching_task_queue_user_data_replication_outbox WHERE namespace_id = ?').run(namespaceId);
      this.db.prepare('DELETE FROM matching_worker_versioning_projection WHERE namespace_id = ?').run(namespaceId);
      for (const table of [
        'matching_task_pollers',
        'matching_task_fairness_state',
        'matching_task_fairness_state_v2',
        'matching_task_queues',
        'matching_task_subqueues',
        'matching_task_rate_limit_buckets',
      ]) {
        this.db.prepare(`DELETE FROM ${table} WHERE namespace_id = ?`).run(namespaceId);
      }
      return rows.map(row => row.task_queue);
    }).immediate();
    for (const taskQueue of taskQueues) this.taskQueueChanges.notify(namespaceId, taskQueue);
  }

  updateTaskQueueUserData(
    namespaceId: string,
    taskQueue: string,
    expectedVersion: number,
    dataBase64: string,
    updatedAt: number,
    replicate = true,
  ): MatchingTaskQueueUserDataRecord | undefined {
    if (!Number.isSafeInteger(expectedVersion) || expectedVersion < 0) {
      throw new Error('Task queue user data version must be a non-negative safe integer');
    }
    if (!Number.isSafeInteger(expectedVersion + 1)) {
      throw new Error('Task queue user data version exceeded the safe integer range');
    }
    if (!Number.isSafeInteger(updatedAt) || updatedAt < 0) {
      throw new Error('Task queue user data updatedAt must be a non-negative safe integer');
    }
    const applyUpdate = this.db.transaction(() => {
      if (!this.ensureNamespaceActiveInsideTransaction(namespaceId)) return false;
      const current = this.db.prepare(`SELECT version FROM matching_task_queue_user_data
        WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as { version: number } | undefined;
      if ((current?.version ?? 0) !== expectedVersion) return false;
      let changed: boolean;
      if (current) {
        const result = this.db.prepare(`UPDATE matching_task_queue_user_data
          SET version = ?, data_base64 = ?, updated_at = ?
          WHERE namespace_id = ? AND task_queue = ? AND version = ?`)
          .run(expectedVersion + 1, dataBase64, updatedAt, namespaceId, taskQueue, expectedVersion);
        changed = result.changes === 1;
      } else {
        const result = this.db.prepare(`INSERT INTO matching_task_queue_user_data(
            namespace_id, task_queue, version, data_base64, updated_at
          ) VALUES (?, ?, 1, ?, ?)`)
          .run(namespaceId, taskQueue, dataBase64, updatedAt);
        changed = result.changes === 1;
      }
      if (!changed) return false;
      if (replicate) {
        this.db.prepare(`INSERT INTO matching_task_queue_user_data_replication_outbox(
            namespace_id, task_queue, revision, sent_revision, user_data_version, data_base64, attempts,
            available_at, lease_until, last_error
          ) VALUES (?, ?, 1, 0, ?, ?, 0, ?, NULL, NULL)
          ON CONFLICT(namespace_id, task_queue) DO UPDATE SET
            revision = matching_task_queue_user_data_replication_outbox.revision + 1,
            user_data_version = excluded.user_data_version,
            data_base64 = excluded.data_base64,
            attempts = 0,
            available_at = excluded.available_at,
            lease_until = NULL,
            last_error = NULL`)
          .run(namespaceId, taskQueue, expectedVersion + 1, dataBase64, updatedAt);
      }
      return true;
    });
    const applied = applyUpdate.immediate();
    if (!applied) return undefined;
    this.taskQueueChanges.notify(namespaceId, taskQueue);
    return { namespaceId, taskQueue, version: expectedVersion + 1, dataBase64, updatedAt };
  }

  claimTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): MatchingTaskQueueUserDataReplicationOutboxRecord[] {
    return this.db.transaction(() => {
      const rows = this.db.prepare(`SELECT * FROM matching_task_queue_user_data_replication_outbox
        WHERE sent_revision < revision AND available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)
        ORDER BY available_at, namespace_id, task_queue LIMIT ?`)
        .all(now, now, Math.max(1, Math.min(500, limit))) as Array<{
          namespace_id: string;
          task_queue: string;
          revision: number;
          user_data_version: number;
          data_base64: string;
          attempts: number;
        }>;
      const claim = this.db.prepare(`UPDATE matching_task_queue_user_data_replication_outbox SET lease_until = ?
        WHERE namespace_id = ? AND task_queue = ? AND revision = ?
          AND (lease_until IS NULL OR lease_until <= ?)`);
      const claimed: MatchingTaskQueueUserDataReplicationOutboxRecord[] = [];
      for (const row of rows) {
        if (claim.run(now + leaseMs, row.namespace_id, row.task_queue, row.revision, now).changes !== 1) continue;
        claimed.push({
          namespaceId: row.namespace_id,
          taskQueue: row.task_queue,
          revision: row.revision,
          leaseUntil: now + leaseMs,
          version: row.user_data_version,
          dataBase64: row.data_base64,
          attempts: row.attempts,
        });
      }
      return claimed;
    }).immediate();
  }

  completeTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): boolean {
    return this.db.prepare(`UPDATE matching_task_queue_user_data_replication_outbox
      SET sent_revision = MAX(sent_revision, ?), lease_until = NULL
      WHERE namespace_id = ? AND task_queue = ? AND revision >= ? AND sent_revision < ? AND lease_until = ?`)
      .run(revision, namespaceId, taskQueue, revision, revision, leaseUntil).changes === 1;
  }

  retryTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean {
    return this.db.prepare(`UPDATE matching_task_queue_user_data_replication_outbox
      SET attempts = attempts + 1, available_at = ?, lease_until = NULL, last_error = ?
      WHERE namespace_id = ? AND task_queue = ? AND revision = ? AND sent_revision < revision AND lease_until = ?`)
      .run(availableAt, error.slice(0, 2000), namespaceId, taskQueue, revision, leaseUntil).changes === 1;
  }

  applyWorkerVersioningProjection(
    namespaceId: string,
    taskQueue: string,
    sourceRevision: number,
    expectedUserDataVersion: number,
    dataBase64: string,
    updatedAt: number,
  ): WorkerVersioningProjectionApplyResult {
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
    const result = this.db.transaction((): WorkerVersioningProjectionApplyResult => {
      if (!this.ensureNamespaceActiveInsideTransaction(namespaceId)) return 'stale';
      this.db.prepare(`INSERT INTO matching_worker_versioning_projection(namespace_id, task_queue, source_revision)
        VALUES (?, ?, 0) ON CONFLICT(namespace_id, task_queue) DO NOTHING`).run(namespaceId, taskQueue);
      const projection = this.db.prepare(`SELECT source_revision FROM matching_worker_versioning_projection
        WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as { source_revision: number };
      if (projection.source_revision >= sourceRevision) return 'stale';

      const current = this.db.prepare(`SELECT version FROM matching_task_queue_user_data
        WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as { version: number } | undefined;
      if ((current?.version ?? 0) !== expectedUserDataVersion) return 'conflict';
      if (current) {
        const updated = this.db.prepare(`UPDATE matching_task_queue_user_data SET version = ?, data_base64 = ?, updated_at = ?
          WHERE namespace_id = ? AND task_queue = ? AND version = ?`)
          .run(expectedUserDataVersion + 1, dataBase64, updatedAt, namespaceId, taskQueue, expectedUserDataVersion);
        if (updated.changes !== 1) return 'conflict';
      } else {
        const inserted = this.db.prepare(`INSERT INTO matching_task_queue_user_data(
            namespace_id, task_queue, version, data_base64, updated_at
          ) VALUES (?, ?, 1, ?, ?)`)
          .run(namespaceId, taskQueue, dataBase64, updatedAt);
        if (inserted.changes !== 1) return 'conflict';
      }
      this.db.prepare(`UPDATE matching_worker_versioning_projection SET source_revision = ?
        WHERE namespace_id = ? AND task_queue = ?`)
        .run(sourceRevision, namespaceId, taskQueue);
      return 'applied';
    });
    const applied = result.immediate();
    if (applied === 'applied') this.taskQueueChanges.notify(namespaceId, taskQueue);
    return applied;
  }

  needsBootstrap(): boolean {
    const row = this.db.prepare('SELECT bootstrap_complete FROM matching_task_store_state WHERE id = 1')
      .get() as { bootstrap_complete: number };
    return row.bootstrap_complete === 0;
  }

  completeBootstrap(): void {
    this.db.prepare('UPDATE matching_task_store_state SET bootstrap_complete = 1 WHERE id = 1').run();
  }

  getTaskQueueChangeVersion(namespaceId: string, taskQueue: string): number {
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

  getTaskQueuePartitionOwners(
    namespaceId: string,
    _taskQueue: string,
    _taskQueueType: number,
  ): MatchingPartitionOwner[] {
    if (this.isNamespaceDeleted(namespaceId)) return [];
    return Array.from({ length: matchingTaskQueuePartitionCount }, (_, partitionId) => {
      const parentPartitionId = matchingTaskQueueParentPartitionIndex(partitionId);
      return {
        partitionId,
        ...(parentPartitionId === undefined ? {} : { parentPartitionId }),
        hostId: 'sqlite-local',
        hostName: this.matchingHostName,
        address: this.matchingServiceAddress,
        leaseUntil: Number.MAX_SAFE_INTEGER,
      };
    });
  }

  getOwnedTaskQueuePartitions(namespaceId: string, _taskQueue: string, _taskQueueType: number): number[] {
    if (this.isNamespaceDeleted(namespaceId)) return [];
    return Array.from({ length: matchingTaskQueuePartitionCount }, (_, partitionId) => partitionId);
  }

  registerTaskQueuePoller(options: MatchingTaskPollerOptions): void {
    if (!options.pollerId || !Number.isSafeInteger(options.partitionId) || options.partitionId < 0 ||
      options.partitionId >= matchingTaskQueuePartitionCount || !options.identity ||
      !Number.isSafeInteger(options.leaseMs) || options.leaseMs < 1_000) {
      throw new Error('Matching poller registration is invalid');
    }
    if (this.isNamespaceDeleted(options.namespaceId)) return;
    const now = Date.now();
    const existing = this.db.prepare(`SELECT host_id, lease_until FROM matching_task_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? AND poller_id = ?`)
      .get(options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId, options.pollerId) as
      { host_id: string; lease_until: number } | undefined;
    this.db.prepare(`DELETE FROM matching_task_pollers WHERE history_until <= ?`).run(now);
    this.db.prepare(`INSERT INTO matching_task_pollers(
        namespace_id, task_queue, task_queue_type, partition_id, poller_id, host_id, lease_until, history_until,
        identity, worker_instance_key
      ) VALUES (?, ?, ?, ?, ?, 'sqlite-local', ?, ?, ?, ?)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, partition_id, poller_id) DO UPDATE SET
        host_id = excluded.host_id, lease_until = excluded.lease_until, history_until = excluded.history_until,
        identity = excluded.identity, worker_instance_key = excluded.worker_instance_key`)
      .run(options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId,
        options.pollerId, now + options.leaseMs, now + matchingTaskPollerHistoryMs,
        options.identity, options.workerInstanceKey);
    if (!existing || existing.host_id !== 'sqlite-local' || existing.lease_until <= now) {
      this.taskQueueChanges.notify(options.namespaceId, options.taskQueue);
    }
  }

  unregisterTaskQueuePoller(options: MatchingTaskPollerOptions): void {
    const now = Date.now();
    const result = this.db.prepare(`UPDATE matching_task_pollers SET lease_until = ?
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? AND poller_id = ?
        AND host_id = 'sqlite-local' AND lease_until > ?`)
      .run(now, options.namespaceId, options.taskQueue, options.taskQueueType, options.partitionId, options.pollerId, now);
    if (result.changes > 0) this.taskQueueChanges.notify(options.namespaceId, options.taskQueue);
  }

  getTaskQueuePollerPartitions(namespaceId: string, taskQueue: string, taskQueueType: number): number[] {
    const now = Date.now();
    const rows = this.db.prepare(`SELECT DISTINCT partition_id FROM matching_task_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND lease_until > ? AND history_until > ?
      ORDER BY partition_id`).all(namespaceId, taskQueue, taskQueueType, now, now) as Array<{ partition_id: number }>;
    return rows.map(row => row.partition_id);
  }

  listTaskQueuePartitionPollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): Array<{ identity: string; workerInstanceKey: string }> {
    if (!Number.isSafeInteger(partitionId) || partitionId < 0 || partitionId >= matchingTaskQueuePartitionCount ||
      !Number.isSafeInteger(now) || now < 0) {
      throw new RangeError('Matching partition poller query is invalid');
    }
    const rows = this.db.prepare(`SELECT identity, worker_instance_key FROM matching_task_pollers
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ? AND history_until > ?
      ORDER BY identity, worker_instance_key`)
      .all(namespaceId, taskQueue, taskQueueType, partitionId, now) as Array<{
        identity: string;
        worker_instance_key: string;
      }>;
    return rows.filter(row => row.identity.length > 0).map(row => ({
      identity: row.identity,
      workerInstanceKey: row.worker_instance_key,
    }));
  }

  getTaskQueuePartitionBacklogStats(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): { approximateBacklogCount: number; approximateBacklogAgeMs: number } {
    const kinds = matchingTaskKindsForQueueType(taskQueueType);
    if (kinds.length === 0 || !Number.isSafeInteger(partitionId) || partitionId < 0 ||
      partitionId >= matchingTaskQueuePartitionCount || !Number.isSafeInteger(now) || now < 0) {
      throw new RangeError('Matching partition backlog query is invalid');
    }
    const result = this.db.prepare(`SELECT COUNT(*) AS backlog_count, MIN(created_at) AS oldest_backlog_at
      FROM matching_tasks
      WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${kinds.map(() => '?').join(', ')})
        AND partition_id = ? AND available_at <= ?
        AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?))`)
      .get(namespaceId, taskQueue, ...kinds, partitionId, now, now) as {
        backlog_count: number;
        oldest_backlog_at: number | null;
      };
    return {
      approximateBacklogCount: result.backlog_count,
      approximateBacklogAgeMs: result.oldest_backlog_at === null ? 0 : Math.max(0, now - result.oldest_backlog_at),
    };
  }

  applySnapshot(snapshot: MatchingTaskSnapshot): { changed: boolean; added: boolean } {
    if (!snapshot || !snapshot.id || !Number.isSafeInteger(snapshot.revision) || snapshot.revision < 1) {
      throw new Error('Matching task snapshot is incomplete');
    }
    if (!['queued', 'leased', 'completed', 'deleted'].includes(snapshot.state)) {
      throw new Error('Matching task snapshot has an invalid state');
    }
    const removesTask = snapshot.state === 'deleted' || snapshot.state === 'completed';
    if (!removesTask && (!['workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback'].includes(snapshot.kind) ||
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
    let changedNamespaceId: string | undefined;
    let changedTaskQueue: string | undefined;
    let activeLeaseDeferred = false;
    let activeLeaseAvailabilityChanged = false;
    let activeLeaseNamespaceId: string | undefined;
    let activeLeaseTaskQueue: string | undefined;
    const outcome = this.db.transaction(() => {
      if (!removesTask) {
        for (const namespaceId of new Set([snapshot.namespaceId, snapshot.pollNamespaceId].sort())) {
          if (!this.ensureNamespaceActiveInsideTransaction(namespaceId)) {
            return { changed: false, added: false };
          }
        }
      }
      const current = this.db.prepare('SELECT revision FROM matching_task_versions WHERE task_id = ?')
        .get(snapshot.id) as { revision: number } | undefined;
      const existing = this.db.prepare(`SELECT *, CAST(task_pass AS TEXT) AS task_pass_text
        FROM matching_tasks WHERE id = ?`).get(snapshot.id) as MatchingTaskRow | undefined;
      changedNamespaceId = snapshot.pollNamespaceId || existing?.poll_namespace_id;
      changedTaskQueue = snapshot.taskQueue || existing?.task_queue;
      const needsMetadataRefresh = Boolean(existing &&
        (existing.temporal_task_id === null || taskPassValue(existing) === 0n));
      if (current && current.revision >= snapshot.revision && !needsMetadataRefresh) {
        return { changed: false, added: false };
      }
      const hasActiveLease = existing && (existing.state === 'leased' || existing.state === 'started') &&
        existing.task_token !== null && existing.lease_until !== null && existing.lease_until > Date.now();
      if (snapshot.state === 'queued' && hasActiveLease) {
        // Keep the active token valid and let the outbox retry this projection after the lease ends.
        const nextAvailableAt = Math.min(existing.available_at, snapshot.availableAt!);
        if (nextAvailableAt < existing.available_at) {
          this.db.prepare(`UPDATE matching_tasks SET available_at = ?
            WHERE id = ? AND state = ? AND task_token = ? AND lease_until = ?`)
            .run(nextAvailableAt, snapshot.id, existing.state, existing.task_token, existing.lease_until);
          activeLeaseAvailabilityChanged = true;
        }
        activeLeaseNamespaceId = existing.poll_namespace_id;
        activeLeaseTaskQueue = existing.task_queue;
        activeLeaseDeferred = true;
        return { changed: false, added: false };
      }
      if (!current || current.revision < snapshot.revision) {
        this.db.prepare(`INSERT INTO matching_task_versions(task_id, revision) VALUES (?, ?)
          ON CONFLICT(task_id) DO UPDATE SET revision = excluded.revision`)
          .run(snapshot.id, snapshot.revision);
      }

      if (removesTask) {
        if (existing) this.advanceSubqueueAck(existing);
        this.db.prepare('DELETE FROM matching_tasks WHERE id = ?').run(snapshot.id);
        return { changed: true, added: false };
      }

      const state = snapshot.state === 'leased' && snapshot.startedEventId !== undefined && snapshot.startedEventId !== null ? 'started'
        : snapshot.state === 'leased' ? 'leased' : 'queued';
      const taskQueueType = matchingTaskQueueType(snapshot.kind);
      const taskMetadataChanged = existing && (existing.poll_namespace_id !== snapshot.pollNamespaceId ||
        existing.task_queue !== snapshot.taskQueue || matchingTaskQueueType(existing.task_kind) !== taskQueueType ||
        existing.priority_key !== snapshot.priorityKey || existing.fairness_key !== snapshot.fairnessKey ||
        existing.fairness_weight !== snapshot.fairnessWeight);
      const partitionId = existing?.partition_id ?? matchingTaskPartitionIndex(snapshot.id);
      if (taskMetadataChanged) this.advanceSubqueueAck(existing);
      const subqueueIndex = existing && !taskMetadataChanged && taskPassValue(existing) !== 0n
        ? existing.subqueue_index
        : this.ensureSubqueue(snapshot.pollNamespaceId, snapshot.taskQueue, taskQueueType, snapshot.priorityKey);
      const taskPass = existing && !taskMetadataChanged && taskPassValue(existing) !== 0n
        ? taskPassValue(existing)
        : this.allocateTaskPass(snapshot.pollNamespaceId, snapshot.taskQueue, taskQueueType,
          snapshot.priorityKey, snapshot.fairnessKey, snapshot.fairnessWeight);
      this.db.prepare(`INSERT INTO matching_tasks(
          id, temporal_task_id, namespace_id, poll_namespace_id, workflow_id, run_id, history_shard_id, task_kind, task_queue,
          scheduled_event_id, available_at, created_at, attempt, priority_key, partition_id, subqueue_index, task_pass, fairness_key,
          fairness_weight, state, task_token, lease_owner, lease_until, started_event_id,
          history_revision, timeout_type, trigger_event_id, query_id, callback_delivery_id,
          callback_delivery_attempt, reset_attempt, versioning_revision_number
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          temporal_task_id = excluded.temporal_task_id,
          namespace_id = excluded.namespace_id,
          poll_namespace_id = excluded.poll_namespace_id,
          workflow_id = excluded.workflow_id,
          run_id = excluded.run_id,
          history_shard_id = excluded.history_shard_id,
          task_kind = excluded.task_kind,
          task_queue = excluded.task_queue,
          scheduled_event_id = excluded.scheduled_event_id,
          available_at = excluded.available_at,
          created_at = excluded.created_at,
          attempt = excluded.attempt,
          priority_key = excluded.priority_key,
          partition_id = excluded.partition_id,
          subqueue_index = excluded.subqueue_index,
          task_pass = excluded.task_pass,
          fairness_key = excluded.fairness_key,
          fairness_weight = excluded.fairness_weight,
          state = excluded.state,
          task_token = excluded.task_token,
          lease_owner = excluded.lease_owner,
          lease_until = excluded.lease_until,
          started_event_id = excluded.started_event_id,
          history_revision = excluded.history_revision,
          timeout_type = excluded.timeout_type,
          trigger_event_id = excluded.trigger_event_id,
          query_id = excluded.query_id,
          callback_delivery_id = excluded.callback_delivery_id,
          callback_delivery_attempt = excluded.callback_delivery_attempt,
          reset_attempt = excluded.reset_attempt,
          versioning_revision_number = excluded.versioning_revision_number`)
        .run(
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
          taskPass,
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
        );
      return { changed: true, added: !existing };
    })();
    if (activeLeaseAvailabilityChanged && activeLeaseNamespaceId && activeLeaseTaskQueue) {
      this.taskQueueChanges.notify(activeLeaseNamespaceId, activeLeaseTaskQueue);
    }
    if (activeLeaseDeferred) {
      throw new Error('Task snapshot update is waiting for its active Matching lease to finish');
    }
    if (outcome.changed && changedNamespaceId && changedTaskQueue) {
      this.taskQueueChanges.notify(changedNamespaceId, changedTaskQueue);
    }
    return outcome;
  }

  private ensureNamespaceActiveInsideTransaction(namespaceId: string): boolean {
    this.db.prepare(`INSERT OR IGNORE INTO matching_namespace_lifecycle(namespace_id, deleted) VALUES (?, 0)`)
      .run(namespaceId);
    const row = this.db.prepare(`SELECT deleted FROM matching_namespace_lifecycle WHERE namespace_id = ?`)
      .get(namespaceId) as { deleted: number } | undefined;
    return row?.deleted === 0;
  }

  private ensureSubqueue(namespaceId: string, taskQueue: string, taskQueueType: number, priorityKey: number): number {
    this.db.prepare(`INSERT OR IGNORE INTO matching_task_queues(
      namespace_id, task_queue, task_queue_type, next_subqueue_index
    ) VALUES (?, ?, ?, 0)`).run(namespaceId, taskQueue, taskQueueType);
    const current = this.db.prepare(`SELECT subqueue_index FROM matching_task_subqueues
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ?`)
      .get(namespaceId, taskQueue, taskQueueType, priorityKey) as { subqueue_index: number } | undefined;
    if (current) return current.subqueue_index;
    const queue = this.db.prepare(`SELECT next_subqueue_index FROM matching_task_queues
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`)
      .get(namespaceId, taskQueue, taskQueueType) as { next_subqueue_index: number };
    const subqueueIndex = queue.next_subqueue_index;
    this.db.prepare(`INSERT INTO matching_task_subqueues(
      namespace_id, task_queue, task_queue_type, subqueue_index, priority_key, ack_pass
    ) VALUES (?, ?, ?, ?, ?, 0)`).run(namespaceId, taskQueue, taskQueueType, subqueueIndex, priorityKey);
    this.db.prepare(`UPDATE matching_task_queues SET next_subqueue_index = ?
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ?`)
      .run(subqueueIndex + 1, namespaceId, taskQueue, taskQueueType);
    return subqueueIndex;
  }

  private allocateTaskPass(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    priorityKey: number,
    fairnessKey: string,
    fairnessWeight: number,
  ): bigint {
    const subqueue = this.db.prepare(`SELECT CAST(ack_pass AS TEXT) AS ack_pass FROM matching_task_subqueues
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ?`)
      .get(namespaceId, taskQueue, taskQueueType, priorityKey) as { ack_pass: string };
    this.db.prepare(`INSERT OR IGNORE INTO matching_task_fairness_state(
      namespace_id, task_queue, task_queue_type, priority_key, fairness_key, virtual_finish, next_pass, updated_at
    ) VALUES (?, ?, ?, ?, ?, 0, 0, ?)`)
      .run(namespaceId, taskQueue, taskQueueType, priorityKey, fairnessKey, Date.now());
    const state = this.db.prepare(`SELECT CAST(next_pass AS TEXT) AS next_pass FROM matching_task_fairness_state
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ? AND fairness_key = ?`)
      .get(namespaceId, taskQueue, taskQueueType, priorityKey, fairnessKey) as { next_pass: string };
    const taskPass = allocateMatchingTaskPass(BigInt(subqueue.ack_pass), BigInt(state.next_pass), fairnessWeight);
    this.db.prepare(`UPDATE matching_task_fairness_state SET next_pass = ?, updated_at = ?
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ? AND fairness_key = ?`)
      .run(taskPass, Date.now(), namespaceId, taskQueue, taskQueueType, priorityKey, fairnessKey);
    return taskPass;
  }

  private advanceSubqueueAck(row: MatchingTaskRow): void {
    if (taskPassValue(row) <= 0n) return;
    const taskQueueType = matchingTaskQueueType(row.task_kind);
    const kinds = matchingTaskKindsForQueueType(taskQueueType);
    const existing = this.db.prepare(`SELECT CAST(ack_pass AS TEXT) AS ack_pass FROM matching_task_subqueues
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`)
      .get(row.poll_namespace_id, row.task_queue, taskQueueType, row.subqueue_index) as { ack_pass: string } | undefined;
    if (!existing) return;
    const otherKinds = kinds.map(() => '?').join(', ');
    const pending = this.db.prepare(`SELECT CAST(MIN(task_pass) AS TEXT) AS min_pass FROM matching_tasks
      WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${otherKinds})
        AND subqueue_index = ? AND id <> ?`)
      .get(row.poll_namespace_id, row.task_queue, ...kinds, row.subqueue_index, row.id) as { min_pass: string | null };
    const taskPass = taskPassValue(row);
    if (pending.min_pass !== null && BigInt(pending.min_pass) < taskPass) return;
    const ackPass = BigInt(existing.ack_pass);
    let nextAckPass = taskPass > ackPass ? taskPass : ackPass;
    if (pending.min_pass === null) {
      const latest = this.db.prepare(`SELECT CAST(MAX(next_pass) AS TEXT) AS max_pass FROM matching_task_fairness_state
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND priority_key = ?`)
        .get(row.poll_namespace_id, row.task_queue, taskQueueType, row.priority_key) as { max_pass: string | null };
      if (latest.max_pass !== null && BigInt(latest.max_pass) > nextAckPass) nextAckPass = BigInt(latest.max_pass);
    }
    this.db.prepare(`UPDATE matching_task_subqueues SET ack_pass = ?
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND subqueue_index = ?`)
      .run(nextAckPass, row.poll_namespace_id, row.task_queue, taskQueueType, row.subqueue_index);
  }

  listTaskQueueTasks(query: MatchingTaskQueueQuery): MatchingTaskQueueRecord[] {
    const kinds = matchingTaskKindsForQueueType(query.taskQueueType);
    if (kinds.length === 0 || query.limit <= 0) return [];
    const conditions = [
      'poll_namespace_id = ?',
      'task_queue = ?',
      `task_kind IN (${kinds.map(() => '?').join(', ')})`,
      'state IN (\'queued\', \'leased\')',
      'subqueue_index = ?',
      'temporal_task_id IS NOT NULL',
      'task_pass >= ?',
    ];
    const values: Array<string | number> = [query.namespaceId, query.taskQueue, ...kinds, query.subqueue, query.inclusiveMinPass];
    if (query.inclusiveMinTaskId && query.inclusiveMinTaskId !== '0') {
      conditions.push('temporal_task_id >= ?');
      values.push(query.inclusiveMinTaskId);
    }
    if (query.exclusiveMaxTaskId && query.exclusiveMaxTaskId !== '0') {
      conditions.push('temporal_task_id < ?');
      values.push(query.exclusiveMaxTaskId);
    }
    if (query.afterTaskPass !== undefined && query.afterTaskId !== undefined) {
      conditions.push('(task_pass > ? OR (task_pass = ? AND temporal_task_id > ?))');
      values.push(query.afterTaskPass, query.afterTaskPass, query.afterTaskId);
    }
    const limit = Math.max(1, Math.min(1_001, Math.floor(query.limit)));
    // ORDER BY names the table columns: a bare task_pass would bind the TEXT alias and sort 1000 before 500.
    const rows = this.db.prepare(`SELECT namespace_id, workflow_id, run_id, scheduled_event_id, created_at,
        priority_key, fairness_key, fairness_weight, CAST(temporal_task_id AS TEXT) AS task_id,
        CAST(task_pass AS TEXT) AS task_pass
      FROM matching_tasks WHERE ${conditions.join(' AND ')}
      ORDER BY matching_tasks.task_pass, matching_tasks.temporal_task_id LIMIT ?`).all(...values, limit) as Array<{
        namespace_id: string;
        workflow_id: string;
        run_id: string;
        scheduled_event_id: number;
        created_at: number;
        priority_key: number;
        fairness_key: string;
        fairness_weight: number;
        task_id: string;
        task_pass: string;
      }>;
    return rows.map(row => ({
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      scheduledEventId: row.scheduled_event_id,
      createdAt: row.created_at,
      priorityKey: row.priority_key,
      fairnessKey: row.fairness_key,
      fairnessWeight: row.fairness_weight,
      taskId: row.task_id,
      taskPass: row.task_pass,
    }));
  }

  listCandidates(
    namespaceId: string,
    taskQueue: string,
    kind: MatchingTaskKind,
    limit = 512,
    partitionId?: number,
    partitionIds?: readonly number[],
  ): LeasedTask[] {
    return this.listCandidatePage({ namespaceId, taskQueue, kind, limit,
      ...(partitionId === undefined ? {} : { partitionId }),
      ...(partitionIds === undefined ? {} : { partitionIds }),
    }).candidates;
  }

  hasReadyTasks(namespaceId: string, taskQueue: string, taskQueueType: number): boolean {
    const kinds = matchingTaskKindsForQueueType(taskQueueType);
    if (!kinds.length) return false;
    const now = Date.now();
    const queue = `poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${kinds.map(() => '?').join(', ')})`;
    // Separate branches let SQLite seek by available_at and lease_until, respectively.
    return this.db.prepare(`SELECT 1 FROM matching_tasks WHERE ${queue} AND state = 'queued' AND available_at <= ?
      UNION ALL
      SELECT 1 FROM matching_tasks INDEXED BY matching_tasks_lease
        WHERE ${queue} AND state = 'leased' AND lease_until <= ? AND available_at <= ?
      LIMIT 1`).get(namespaceId, taskQueue, ...kinds, now, namespaceId, taskQueue, ...kinds, now, now) !== undefined;
  }

  listCandidatePage(query: MatchingTaskCandidatePageQuery): MatchingTaskCandidatePage {
    const now = Date.now();
    const boundedLimit = Math.max(1, Math.min(512, Math.floor(query.limit ?? 512)));
    if (query.partitionId !== undefined && query.partitionIds !== undefined) {
      throw new Error('Specify either one Matching partition or a partition set');
    }
    if (query.partitionIds?.length === 0) return { candidates: [] };
    const selectedPartitionIds = query.partitionIds === undefined ? undefined : [...new Set(query.partitionIds)];
    if (query.orderByFifo && query.after?.afterFairnessKey) throw new Error('FIFO cursors cannot skip fairness keys');
    const partitionFilter = query.partitionId !== undefined ? 'AND partition_id = ?'
      : selectedPartitionIds ? `AND partition_id IN (${selectedPartitionIds.map(() => '?').join(', ')})` : '';
    const order = query.orderByFifo ? 'priority_key, created_at, id' : 'priority_key, fairness_key, created_at, id';
    const afterFilter = query.after
      ? query.after.afterFairnessKey ? 'AND (priority_key, fairness_key) > (?, ?)'
        : `AND (${order}) > (${query.orderByFifo ? '?, ?, ?' : '?, ?, ?, ?'})` : '';
    const addCursor = (values: unknown[]) => {
      if (!query.after) return;
      values.push(query.after.priorityKey);
      if (!query.orderByFifo) values.push(query.after.fairnessKey);
      if (query.after.afterFairnessKey) return;
      values.push(query.after.createdAt, query.after.taskId);
    };
    let rows: MatchingTaskRow[];
    if (query.preferOrderedScan) {
      const branch = (stateFilter: string, stateValues: number[], alias: string) => {
        const values: unknown[] = [query.namespaceId, query.taskQueue, query.kind, ...stateValues];
        if (query.partitionId !== undefined) values.push(query.partitionId);
        else if (selectedPartitionIds) values.push(...selectedPartitionIds);
        addCursor(values);
        values.push(boundedLimit);
        return {
          sql: `SELECT * FROM (SELECT ${matchingCandidateTaskColumns} FROM matching_tasks
            WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ? ${stateFilter}
              ${partitionFilter} ${afterFilter}
            ORDER BY ${order} LIMIT ?) AS ${alias}`,
          values,
        };
      };
      const queued = branch("AND state = 'queued' AND available_at <= ?", [now], 'queued_candidates');
      const expired = branch("AND state = 'leased' AND lease_until <= ? AND available_at <= ?",
        [now, now], 'expired_candidates');
      rows = this.db.prepare(`SELECT * FROM (${queued.sql} UNION ALL ${expired.sql}) AS matching_candidates
        ORDER BY ${order} LIMIT ?`)
        .all(...queued.values, ...expired.values, boundedLimit) as MatchingTaskRow[];
    } else {
      const values: unknown[] = [query.namespaceId, query.taskQueue, query.kind, now, now, now];
      if (query.partitionId !== undefined) values.push(query.partitionId);
      else if (selectedPartitionIds) values.push(...selectedPartitionIds);
      addCursor(values);
      values.push(boundedLimit);
      rows = this.db.prepare(`SELECT ${matchingCandidateTaskColumns} FROM matching_tasks
        WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ?
          AND ((state = 'queued' AND available_at <= ?) OR
            (state = 'leased' AND lease_until <= ? AND available_at <= ?)) ${partitionFilter} ${afterFilter}
        ORDER BY ${order} LIMIT ?`)
        .all(...values) as MatchingTaskRow[];
    }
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

  leaseTask(options: MatchingTaskLeaseOptions): LeasedTask | undefined {
    if (options.candidateIds?.length === 0) return undefined;
    const directFairness = options.queueConfig.fairnessEnabled === true && options.candidateIds === undefined;
    const now = Date.now();
    return this.db.transaction(() => {
      if (!this.ensureNamespaceActiveInsideTransaction(options.namespaceId)) return undefined;
      if (options.pollerPartitionId !== undefined) {
        if (!options.pollerId || options.partitionId === undefined) return undefined;
        const registered = this.db.prepare(`SELECT 1 FROM matching_task_pollers
          WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
            AND poller_id = ? AND host_id = 'sqlite-local' AND lease_until > ?`)
          .get(options.namespaceId, options.taskQueue, options.taskQueueType, options.pollerPartitionId,
            options.pollerId, now);
        if (!registered) return undefined;
        const activeRows = this.db.prepare(`SELECT DISTINCT partition_id FROM matching_task_pollers
          WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND lease_until > ?`)
          .all(options.namespaceId, options.taskQueue, options.taskQueueType, now) as Array<{ partition_id: number }>;
        const activePartitions = new Set(activeRows.map(row => row.partition_id));
        if (matchingTaskQueueNearestActiveAncestor(options.partitionId, activePartitions) !== options.pollerPartitionId) {
          return undefined;
        }
      }
      const taskQueueType = options.taskQueueType;
      const concurrencyLimit = Number(options.queueConfig.queueConcurrencyLimit?.concurrencyLimit?.concurrentTasks);
      if (Number.isFinite(concurrencyLimit)) {
        const activeKinds = options.kind === 'activity' ? ['activity']
          : options.kind === 'workflow' || options.kind === 'workflow-query' ? ['workflow', 'workflow-query']
            : ['nexus', 'nexus-cancel', 'nexus-handler-callback'];
        const active = this.db.prepare(`SELECT COUNT(*) AS count FROM matching_tasks
          WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind IN (${activeKinds.map(() => '?').join(', ')})
            AND (state = 'started' OR (state = 'leased' AND (lease_until IS NULL OR lease_until > ?)))`)
          .get(options.namespaceId, options.taskQueue, ...activeKinds, now) as { count: number };
        if (active.count >= Math.max(0, concurrencyLimit)) return undefined;
      }

      const queueRate = options.queueConfig.queueRateLimit?.rateLimit?.requestsPerSecond;
      const queueRateState = typeof queueRate === 'number' && Number.isFinite(queueRate)
        ? this.rateBucket(options.namespaceId, options.taskQueue, taskQueueType, 0, '', Math.max(0, queueRate), now)
        : undefined;
      if (queueRateState && queueRateState.tokens < 1) {
        options.onRateLimited?.();
        return undefined;
      }

      const partitionFilter = options.partitionId === undefined ? '' : 'AND partition_id = ?';
      const candidateIds = options.candidateIds === undefined ? undefined : [...new Set(options.candidateIds)];
      const candidateIdFilter = candidateIds ? `AND id IN (${candidateIds.map(() => '?').join(', ')})` : '';
      const order = options.queueConfig.fairnessEnabled !== true && options.partitionId !== undefined
        ? 'priority_key, created_at, id' : 'priority_key, fairness_key, created_at, id';
      const values: unknown[] = [options.namespaceId, options.taskQueue, options.kind, now, now, now];
      if (options.partitionId !== undefined) values.push(options.partitionId);
      if (candidateIds) values.push(...candidateIds);
      const limit = directFairness ? matchingFairnessCandidatePageSize : 512;
      const rows = this.db.prepare(`SELECT * FROM matching_tasks
        WHERE poll_namespace_id = ? AND task_queue = ? AND task_kind = ?
          AND ((state = 'queued' AND available_at <= ?) OR
            (state = 'leased' AND lease_until <= ? AND available_at <= ?)) ${partitionFilter} ${candidateIdFilter}
        ORDER BY ${order} LIMIT ${limit}`)
        .all(...values) as MatchingTaskRow[];
      if (directFairness && rows.length === matchingFairnessCandidatePageSize) {
        const query: MatchingTaskCandidatePageQuery = { namespaceId: options.namespaceId, taskQueue: options.taskQueue,
          kind: options.kind, limit, ...(options.partitionId === undefined ? {} : { partitionId: options.partitionId }) };
        const last = rows.at(-1)!;
        const first: MatchingTaskCandidatePage<{ id: string }> = {
          candidates: rows,
          nextCursor: { priorityKey: last.priority_key, fairnessKey: last.fairness_key, createdAt: last.created_at, taskId: last.id },
        };
        const collected = matchingFairCandidatesSync(query, first, probe => this.listCandidatePage(probe), this.fairnessProbes.get(query));
        this.fairnessProbes.set(query, collected.probes);
        const extraIds = collected.page.candidates.slice(rows.length).map(candidate => candidate.id);
        if (extraIds.length) {
          const extraRows = this.db.prepare(`SELECT * FROM matching_tasks WHERE id IN (${extraIds.map(() => '?').join(', ')})
            AND ((state = 'queued' AND available_at <= ?) OR
              (state = 'leased' AND lease_until <= ? AND available_at <= ?))`)
            .all(...extraIds, now, now, now) as MatchingTaskRow[];
          rows.push(...extraRows);
        }
      }
      const eligible: Array<{ row: MatchingTaskRow; leaseMs: number }> = [];
      for (const row of rows) {
        const decision = options.eligibleTasks?.get(row.id);
        if (decision) {
          if (decision.eligible) eligible.push({ row, leaseMs: decision.leaseMs ?? options.leaseMs });
          continue;
        }
        if (!options.eligible) continue;
        const provisional = toLeasedTask(row, 'eligibility-check', options.owner, now + 60_000, row.attempt + 1);
        const fallbackDecision = options.eligible(provisional);
        if (fallbackDecision?.eligible) {
          eligible.push({ row, leaseMs: fallbackDecision.leaseMs ?? options.leaseMs });
        }
      }
      if (!eligible.length) return undefined;

      const fairnessEnabled = options.queueConfig.fairnessEnabled === true;
      const singlePartitionFifo = !fairnessEnabled && options.partitionId !== undefined;
      let selected: { row: MatchingTaskRow; fairnessKey: string; leaseMs: number; weight: number; virtualFinish: number } | undefined;
      let selectedFairnessBucket: BucketState | undefined;
      if (singlePartitionFifo) {
        let earliest = eligible[0]!;
        for (let index = 1; index < eligible.length; index += 1) {
          const item = eligible[index]!;
          if (item.row.priority_key < earliest.row.priority_key ||
            (item.row.priority_key === earliest.row.priority_key &&
              (item.row.created_at < earliest.row.created_at ||
                (item.row.created_at === earliest.row.created_at && compareStringsOrdinal(item.row.id, earliest.row.id) < 0)))) {
            earliest = item;
          }
        }
        selected = { row: earliest.row, leaseMs: Math.max(1_000, earliest.leaseMs), fairnessKey: '', weight: 1, virtualFinish: 1 };
      } else {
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
        const fairnessStateCache = new Map<string, FairnessRow | undefined>();
        const recentFairnessState = (partitionId: number, priority: number, fairnessKey: string): FairnessRow | undefined => {
          const stateKey = JSON.stringify([partitionId, priority, fairnessKey]);
          if (!fairnessStateCache.has(stateKey)) {
            fairnessStateCache.set(stateKey, this.db.prepare(`SELECT virtual_finish, updated_at FROM matching_task_fairness_state_v2
              WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND partition_id = ?
                AND priority_key = ? AND fairness_key = ? AND updated_at >= ?`)
              .get(options.namespaceId, options.taskQueue, taskQueueType, partitionId, priority, fairnessKey, now - 60_000) as
              FairnessRow | undefined);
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
          const state = recentFairnessState(item.row.partition_id, priority, fairnessKey);
          const hasFairnessState = state !== undefined;
          let initialVirtualFinishOffset = 0;
          if (fairnessPassDither && !hasFairnessState) {
            const ditherKey = JSON.stringify([fairnessKey, weight]);
            initialVirtualFinishOffset = initialDitherOffsets.get(ditherKey) ??
              matchingTaskFairnessPassDitherOffset(fairnessKey, weight);
            initialDitherOffsets.set(ditherKey, initialVirtualFinishOffset);
          }
          group.push({ row: item.row, fairnessKey, leaseMs: Math.max(1_000, item.leaseMs), weight,
            virtualFinish: state?.virtual_finish ?? 0, hasFairnessState,
            initialVirtualFinishOffset });
          byPriority.set(priority, group);
        }

        const priorities = [...byPriority.keys()].sort((left, right) => left - right);
        for (const priority of priorities) {
          const groups = byPriority.get(priority)!;
          const storedVirtualTime = fairnessEnabled ? Math.max(...groups.map(item => recentFairnessState(
            item.row.partition_id, priority, matchingTaskFairnessVirtualTimeKey)?.virtual_finish ?? 0)) : 0;
          const activeVirtualTime = matchingTaskFairnessVirtualTime(groups, storedVirtualTime);
          const scored = groups.map(item => ({ ...item,
            virtualFinish: matchingTaskFairnessFinish(activeVirtualTime, item) }))
            .sort((left, right) => left.virtualFinish - right.virtualFinish ||
              compareStringsOrdinal(left.fairnessKey, right.fairnessKey) ||
              left.row.created_at - right.row.created_at || compareStringsOrdinal(left.row.id, right.row.id));
          for (const item of scored) {
            if (typeof fairnessRate === 'number' && Number.isFinite(fairnessRate)) {
              const bucket = this.rateBucket(options.namespaceId, options.taskQueue, taskQueueType, 1,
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
          if (selected) break;
        }
      }
      if (!selected) return undefined;

      if (queueRateState) this.consumeRateBucket(options.namespaceId, options.taskQueue, taskQueueType, 0, '', queueRateState, now);
      if (selectedFairnessBucket) this.consumeRateBucket(options.namespaceId, options.taskQueue, taskQueueType, 1,
        selected.fairnessKey, selectedFairnessBucket, now);
      if (singlePartitionFifo) {
        // FIFO selection does not depend on virtual time. Advance its durable state in the same write.
        this.db.prepare(`INSERT INTO matching_task_fairness_state_v2(
            namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key, virtual_finish, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, 1, ?)
          ON CONFLICT(namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key)
          DO UPDATE SET virtual_finish = CASE WHEN updated_at >= ? THEN MAX(0, virtual_finish) + 1 ELSE 1 END,
            updated_at = excluded.updated_at`)
          .run(options.namespaceId, options.taskQueue, taskQueueType, selected.row.partition_id,
            selected.row.priority_key, selected.fairnessKey, now, now - 60_000);
      } else {
        const saveFairnessState = this.db.prepare(`INSERT INTO matching_task_fairness_state_v2(
            namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key, virtual_finish, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(namespace_id, task_queue, task_queue_type, partition_id, priority_key, fairness_key)
          DO UPDATE SET virtual_finish = excluded.virtual_finish, updated_at = excluded.updated_at`);
        for (const fairnessKey of [selected.fairnessKey, ...(fairnessEnabled ? [matchingTaskFairnessVirtualTimeKey] : [])]) {
          saveFairnessState.run(options.namespaceId, options.taskQueue, taskQueueType, selected.row.partition_id,
            selected.row.priority_key, fairnessKey, selected.virtualFinish, now);
        }
      }

      const token = parseChasmActivityTaskId(selected.row.id)
        ? chasmActivityTaskToken(selected.row.id)
        : randomBytes(32).toString('base64url');
      const leaseUntil = now + selected.leaseMs;
      const update = this.db.prepare(`UPDATE matching_tasks SET state = 'leased', task_token = ?, lease_owner = ?,
        lease_until = ?, attempt = attempt + 1, started_event_id = NULL
        WHERE id = ? AND (state = 'queued' OR (state = 'leased' AND lease_until <= ?))`)
        .run(token, options.owner, leaseUntil, selected.row.id, now);
      if (update.changes !== 1) return undefined;
      const leased = this.db.prepare('SELECT * FROM matching_tasks WHERE id = ?').get(selected.row.id) as MatchingTaskRow;
      return toLeasedTask(leased, token, options.owner, leaseUntil, leased.attempt);
    })();
  }

  dropQueuedTask(taskId: string): { namespaceId: string; taskQueue: string } | undefined {
    const now = Date.now();
    const changedQueue = this.db.transaction(() => {
      const task = this.db.prepare(`SELECT *, CAST(task_pass AS TEXT) AS task_pass_text
        FROM matching_tasks WHERE id = ? AND
          (state = 'queued' OR (state = 'leased' AND lease_until <= ?))`).get(taskId, now) as MatchingTaskRow | undefined;
      if (!task) return undefined;
      this.advanceSubqueueAck(task);
      const deleted = this.db.prepare(`DELETE FROM matching_tasks WHERE id = ? AND
        (state = 'queued' OR (state = 'leased' AND lease_until <= ?))`).run(taskId, now);
      return deleted.changes === 1 ? { namespaceId: task.poll_namespace_id, taskQueue: task.task_queue } : undefined;
    })();
    if (changedQueue) this.taskQueueChanges.notify(changedQueue.namespaceId, changedQueue.taskQueue);
    return changedQueue;
  }

  completeTask(taskId: string, taskToken?: string): void {
    const changedQueue = this.db.transaction(() => {
      const task = this.db.prepare(`SELECT *, CAST(task_pass AS TEXT) AS task_pass_text
        FROM matching_tasks WHERE id = ?`).get(taskId) as MatchingTaskRow | undefined;
      if (!task || (taskToken !== undefined && task.task_token !== taskToken)) return undefined;
      this.advanceSubqueueAck(task);
      this.db.prepare('DELETE FROM matching_tasks WHERE id = ?').run(taskId);
      return { namespaceId: task.poll_namespace_id, taskQueue: task.task_queue };
    })();
    if (changedQueue) this.taskQueueChanges.notify(changedQueue.namespaceId, changedQueue.taskQueue);
  }

  releaseTask(taskId: string, taskToken: string): void {
    const changedQueue = this.db.transaction(() => {
      const task = this.db.prepare(`SELECT poll_namespace_id, task_queue FROM matching_tasks
        WHERE id = ? AND task_token = ? AND state = 'leased'`).get(taskId, taskToken) as
          { poll_namespace_id: string; task_queue: string } | undefined;
      if (!task) return undefined;
      const update = this.db.prepare(`UPDATE matching_tasks SET state = 'queued', task_token = NULL, lease_owner = NULL, lease_until = NULL
        WHERE id = ? AND task_token = ? AND state = 'leased'`).run(taskId, taskToken);
      return update.changes === 1 ? { namespaceId: task.poll_namespace_id, taskQueue: task.task_queue } : undefined;
    })();
    if (changedQueue) this.taskQueueChanges.notify(changedQueue.namespaceId, changedQueue.taskQueue);
  }

  private rateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    requestsPerSecond: number,
    now: number,
  ): BucketState {
    const row = this.db.prepare(`SELECT tokens, updated_at FROM matching_task_rate_limit_buckets
      WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket_scope = ? AND fairness_key = ?`)
      .get(namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey) as { tokens: number; updated_at: number } | undefined;
    const capacity = Math.max(1, requestsPerSecond);
    if (!row) return { tokens: requestsPerSecond === 0 ? 0 : capacity, updatedAt: now };
    const replenished = row.tokens + Math.max(0, now - row.updated_at) / 1000 * requestsPerSecond;
    return { tokens: requestsPerSecond === 0 ? 0 : Math.min(capacity, replenished), updatedAt: Math.max(now, row.updated_at) };
  }

  private consumeRateBucket(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    bucketScope: number,
    fairnessKey: string,
    bucket: BucketState,
    now: number,
  ): void {
    this.db.prepare(`INSERT INTO matching_task_rate_limit_buckets(
        namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key, tokens, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      DO UPDATE SET tokens = excluded.tokens, updated_at = excluded.updated_at`)
      .run(namespaceId, taskQueue, taskQueueType, bucketScope, fairnessKey,
        Math.max(0, bucket.tokens - 1), Math.max(now, bucket.updatedAt));
  }
}

export { asyncifyMatchingTaskStore } from './matching-task-store.js';
export type { AsyncMatchingTaskStore, MatchingTaskLeaseOptions, MatchingTaskStore } from './matching-task-store.js';
