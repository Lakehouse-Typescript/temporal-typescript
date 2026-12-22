/**
 * Creates and upgrades the PostgreSQL History schema: the DDL, the column and index migrations, and
 * the data backfills that follow them.
 *
 * Invariants:
 * - Setup runs at most once per schema fingerprint. The fingerprint hashes the source text of the
 *   methods named in HISTORY_SCHEMA_METHODS (read from PostgresHistorySchema.prototype), the
 *   revision, the dialect salt and the matching-outbox mode. When the current fingerprint's marker
 *   row exists, initializeSchema issues one read and does no DDL. Changing the text of any of those
 *   methods therefore re-runs setup once on the next start.
 * - Otherwise the whole setup runs in one transaction that holds the schema advisory lock
 *   (pg_advisory_xact_lock on 'temporal-typescript-history-schema') with the statement timeout
 *   lifted, re-checks the marker after taking the lock, and replaces the previous fingerprint
 *   marker on success.
 * - It sets host.matchingTaskOutboxTriggersEnabled on every path, so callers may rely on it after
 *   initialize().
 * - Called from the store's initialize(), before the shard coordinator starts and before any other
 *   component runs.
 */
import { createHash } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import {
  type NewTask,
  type WorkflowStatus,
  workerHeartbeatGroupExpiryScanTime,
  type WorkerHeartbeatGroupRecord,
} from '../domain.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  historyEventRetrySuccessorRunId,
} from '../history/events.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { systemSearchAttributes } from '../search-attributes.js';
import { scheduleIsPaused } from './schedule-query.js';
import { ensurePostgresColumns, withPostgresTransaction } from './postgres.js';
import { type TaskRow, workflowPriority, workflowTimeSkippingState } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/**
 * Bump when a schema change is not visible in the source of the methods named in
 * HISTORY_SCHEMA_METHODS (for example a change in a helper function they call).
 */
export const HISTORY_SCHEMA_REVISION = 1;

/** Methods whose source defines the History schema; their text is part of the schema fingerprint. */
export const HISTORY_SCHEMA_METHODS = [
  'applyHistorySchema', 'runSchemaMigration', 'backfillWorkflowHistoryShards', 'backfillWorkflowHistoryBatches',
  'backfillWorkflowExecutionTimes',
  'backfillWorkflowPriorities', 'backfillTaskSchedulingMetadata', 'backfillWorkflowSearchAttributeValues',
  'backfillRootWorkflowSearchAttributes',
  'backfillWorkflowTimeSkipping', 'backfillCallbackDeliveries',
] as const;

export const HISTORY_SCHEMA_MARKER_PREFIX = 'history-schema-fingerprint:';

export async function hasPostgresColumn(client: PoolClient, table: string, column: string): Promise<boolean> {
  const result = await client.query<{ present: boolean }>(`SELECT EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2
    ) AS present`, [table, column]);
  return result.rows[0]?.present === true;
}

export async function isPostgresColumnNotNull(client: PoolClient, table: string, column: string): Promise<boolean> {
  const result = await client.query<{ is_nullable: string }>(`SELECT is_nullable FROM information_schema.columns
    WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2`, [table, column]);
  return result.rows[0]?.is_nullable === 'NO';
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresHistorySchemaHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'localClusterName' | 'initialFailoverVersion' | 'matchingTaskOutboxEnabled'
  | 'matchingTaskOutboxTriggersSupported' | 'matchingTaskOutboxTriggersEnabled' | 'schemaFingerprintSalt'
  | 'pool' | 'rebuildWorkflowSearchAttributeValuesInsideTransaction'
  | 'registerCallbackDeliveriesFromEventInsideTransaction'
  | 'triggerCallbackDeliveriesFromEventInsideTransaction' | 'carryWorkflowCallbacksInsideTransaction'
  | 'taskPriority' | 'writeMatchingTaskSnapshot'
>;

export class PostgresHistorySchema {
  constructor(private readonly host: PostgresHistorySchemaHost) {}

  /**
   * Identifies the schema this build would create: the source of the schema methods, a manual
   * revision, the dialect salt, and the matching-outbox mode (which creates or drops triggers).
   */
  private historySchemaMarker(): string {
    const prototype = PostgresHistorySchema.prototype as unknown as Record<string, unknown>;
    const fingerprint = createHash('sha256').update(JSON.stringify({
      revision: HISTORY_SCHEMA_REVISION,
      salt: this.host.schemaFingerprintSalt,
      matchingTaskOutbox: this.host.matchingTaskOutboxEnabled
        ? this.host.matchingTaskOutboxTriggersSupported ? 'triggers' : 'snapshot'
        : 'disabled',
      sources: HISTORY_SCHEMA_METHODS.map(name => String(prototype[name])),
    })).digest('hex').slice(0, 40);
    return `${HISTORY_SCHEMA_MARKER_PREFIX}${fingerprint}`;
  }

  private async historySchemaMarkerPresent(
    client: Pick<Pool, 'query'> | PoolClient,
    marker: string,
  ): Promise<boolean> {
    const result = await client.query('SELECT 1 FROM temporal_history_schema_migrations WHERE migration_id = $1', [marker]);
    return Boolean(result.rowCount);
  }

  /**
   * Creates or upgrades the History schema. Schema setup, its DDL and its backfills run once per
   * schema fingerprint: when the marker of the current fingerprint is present, a host start does no
   * DDL, takes no schema lock and issues a single read. Otherwise the whole setup runs in one
   * transaction under the schema advisory lock, with the statement timeout lifted for it, and
   * replaces the previous fingerprint marker on success. Only the latest fingerprint is kept, so a
   * host whose build or options differ from the last one to set up the schema (a rollback, a
   * mixed-version rollout, or a changed matching-outbox mode) re-applies its own schema on start.
   */
  async initializeSchema(): Promise<void> {
    const marker = this.historySchemaMarker();
    const triggersEnabled = this.host.matchingTaskOutboxEnabled && this.host.matchingTaskOutboxTriggersSupported;
    let current = false;
    try {
      current = await this.historySchemaMarkerPresent(this.host.pool, marker);
    } catch {
      // A database without the migrations table has never been set up.
    }
    if (current) {
      this.host.matchingTaskOutboxTriggersEnabled = triggersEnabled;
      return;
    }
    await withPostgresTransaction(this.host.pool, async client => {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', ['temporal-typescript-history-schema']);
      // CREATE INDEX and backfills over large tables can outlast the pool's statement timeout;
      // a timeout would roll the whole setup back and fail every start.
      await client.query('SET LOCAL statement_timeout = 0');
      await client.query(`CREATE TABLE IF NOT EXISTS temporal_history_schema_migrations (
        migration_id text PRIMARY KEY,
        completed_at bigint NOT NULL
      )`);
      if (await this.historySchemaMarkerPresent(client, marker)) {
        // Another host finished the same setup while this one waited for the lock.
        this.host.matchingTaskOutboxTriggersEnabled = triggersEnabled;
        return;
      }
      await this.applyHistorySchema(client);
      await client.query('DELETE FROM temporal_history_schema_migrations WHERE migration_id LIKE $1',
        [`${HISTORY_SCHEMA_MARKER_PREFIX}%`]);
      await client.query(`INSERT INTO temporal_history_schema_migrations(migration_id, completed_at)
        VALUES ($1, $2) ON CONFLICT(migration_id) DO NOTHING`, [marker, Date.now()]);
    });
  }

  private async applyHistorySchema(client: PoolClient): Promise<void> {
    { // The block keeps the schema statements at their original indentation.
      await client.query(`CREATE TABLE IF NOT EXISTS temporal_test_service_clock (
        singleton_id integer PRIMARY KEY CHECK (singleton_id = 1),
        is_enabled boolean NOT NULL,
        lock_count integer NOT NULL,
        logical_time_ms bigint NOT NULL,
        wall_time_at_logical_time_ms bigint NOT NULL
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS temporal_test_service_sleeps (
        sleep_id text PRIMARY KEY,
        target_time bigint NOT NULL
      )`);
      const columnsMigration = await client.query(`SELECT 1 FROM temporal_history_schema_migrations
        WHERE migration_id = 'history-columns-v1'`);
      const upgradeLegacyColumns = columnsMigration.rowCount === 0;
      await client.query(`CREATE TABLE IF NOT EXISTS namespaces (
        id text PRIMARY KEY,
        name text NOT NULL UNIQUE,
        description text NOT NULL,
        owner_email text NOT NULL,
        retention_seconds bigint NOT NULL,
        config_version bigint NOT NULL DEFAULT 1,
        state integer NOT NULL DEFAULT 1,
        created_at bigint NOT NULL,
        data_json jsonb NOT NULL DEFAULT '{}'::jsonb,
        bad_binaries_json jsonb NOT NULL DEFAULT '{}'::jsonb,
        active_cluster_name text NOT NULL,
        clusters_json jsonb NOT NULL,
        failover_version bigint NOT NULL,
        failover_history_json jsonb NOT NULL DEFAULT '[]'::jsonb,
        is_global_namespace boolean NOT NULL DEFAULT false,
        history_archival_state integer NOT NULL DEFAULT 0,
        history_archival_uri text NOT NULL DEFAULT '',
        visibility_archival_state integer NOT NULL DEFAULT 0,
        visibility_archival_uri text NOT NULL DEFAULT '',
        custom_search_attribute_aliases_json jsonb NOT NULL DEFAULT '{}'::jsonb
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS frontend_service_hosts (
        host_id text PRIMARY KEY,
        service_address text NOT NULL,
        lease_until bigint NOT NULL
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS frontend_service_hosts_lease
        ON frontend_service_hosts(lease_until, host_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS cluster_service_members (
        host_id text PRIMARY KEY,
        service_role text NOT NULL,
        rpc_address text NOT NULL,
        rpc_port integer NOT NULL,
        session_started_at bigint NOT NULL,
        last_heartbeat_at bigint NOT NULL,
        lease_until bigint NOT NULL
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS temporal_server_version_info (
        singleton_id integer PRIMARY KEY CHECK (singleton_id = 1),
        version_info_json text NOT NULL
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS cluster_service_members_role_lease
        ON cluster_service_members(service_role, lease_until, host_id)`);
      await ensurePostgresColumns(client, 'namespaces', [
        ['config_version', 'bigint NOT NULL DEFAULT 1'],
        ['bad_binaries_json', "jsonb NOT NULL DEFAULT '{}'::jsonb"],
        ['history_archival_state', 'integer NOT NULL DEFAULT 0'],
        ['history_archival_uri', "text NOT NULL DEFAULT ''"],
        ['visibility_archival_state', 'integer NOT NULL DEFAULT 0'],
        ['visibility_archival_uri', "text NOT NULL DEFAULT ''"],
        ['custom_search_attribute_aliases_json', "jsonb NOT NULL DEFAULT '{}'::jsonb"],
      ]);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'namespaces', [
        ['data_json', "jsonb NOT NULL DEFAULT '{}'::jsonb"],
        ['active_cluster_name', "text NOT NULL DEFAULT ''"],
        ['clusters_json', "jsonb NOT NULL DEFAULT '[]'::jsonb"],
        ['failover_version', 'bigint NOT NULL DEFAULT 0'],
        ['failover_history_json', "jsonb NOT NULL DEFAULT '[]'::jsonb"],
        ['is_global_namespace', 'boolean NOT NULL DEFAULT false'],
      ]);
      if (upgradeLegacyColumns) {
        await client.query(`UPDATE namespaces SET active_cluster_name = $1
          WHERE active_cluster_name IS NULL OR active_cluster_name = ''`, [this.host.localClusterName]);
        await client.query(`UPDATE namespaces SET clusters_json = $1::jsonb
          WHERE clusters_json IS NULL OR clusters_json = '[]'::jsonb`, [JSON.stringify([{ clusterName: this.host.localClusterName }])]);
        await client.query(`UPDATE namespaces SET failover_version = $1
          WHERE failover_version IS NULL OR failover_version = 0`, [this.host.initialFailoverVersion]);
        await client.query(`UPDATE namespaces SET failover_history_json = '[]'::jsonb
          WHERE failover_history_json IS NULL`);
        await client.query(`UPDATE namespaces SET is_global_namespace = false WHERE is_global_namespace IS NULL`);
      }
      await client.query(`CREATE TABLE IF NOT EXISTS schedules (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        schedule_id text NOT NULL,
        schedule_data bytea NOT NULL,
        paused smallint NOT NULL,
        info_data bytea NOT NULL,
        memo_data bytea NOT NULL,
        search_attributes_data bytea NOT NULL,
        conflict_token bytea NOT NULL,
        next_scheduled_time bigint,
        next_scheduled_action_time bigint,
        next_action_time bigint,
        buffered_time bigint,
        buffered_scheduled_time bigint,
        manual_actions_data text NOT NULL DEFAULT '{}',
        action_count bigint NOT NULL DEFAULT 0,
        created_at bigint NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, schedule_id)
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'schedules', [
        ['buffered_time', 'bigint'],
      ]);
      await ensurePostgresColumns(client, 'schedules', [
        ['next_scheduled_action_time', 'bigint'],
        ['buffered_scheduled_time', 'bigint'],
        ['manual_actions_data', "text NOT NULL DEFAULT '{}'"],
        ['paused', 'smallint'],
      ]);
      for (;;) {
        const unindexedSchedules = await client.query<{ namespace_id: string; schedule_id: string; schedule_data: Buffer }>(`
          SELECT namespace_id, schedule_id, schedule_data FROM schedules
          WHERE paused IS NULL ORDER BY namespace_id, schedule_id LIMIT 500`);
        if (unindexedSchedules.rows.length === 0) break;
        for (const schedule of unindexedSchedules.rows) {
          await client.query(`UPDATE schedules SET paused = $1
            WHERE namespace_id = $2 AND schedule_id = $3 AND paused IS NULL`, [
            Number(scheduleIsPaused(schedule.schedule_data)), schedule.namespace_id, schedule.schedule_id,
          ]);
        }
      }
      await client.query(`ALTER TABLE schedules ALTER COLUMN paused SET NOT NULL`);
      await client.query(`CREATE INDEX IF NOT EXISTS schedules_due
        ON schedules(next_action_time, namespace_id, schedule_id) WHERE next_action_time IS NOT NULL`);
      await client.query(`CREATE INDEX IF NOT EXISTS schedules_by_paused
        ON schedules(namespace_id, paused, schedule_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS batch_operations (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        job_id text NOT NULL,
        request_data bytea NOT NULL,
        executions_data bytea NOT NULL,
        progress_data bytea NOT NULL,
        operation_type integer NOT NULL,
        state integer NOT NULL,
        start_time bigint NOT NULL,
        close_time bigint,
        next_action_time bigint,
        reason text NOT NULL DEFAULT '',
        PRIMARY KEY(namespace_id, job_id)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS batch_operations_due
        ON batch_operations(state, next_action_time, namespace_id, job_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS batch_operations_list
        ON batch_operations(namespace_id, start_time DESC, job_id ASC)`);
      await client.query(`CREATE INDEX IF NOT EXISTS batch_operations_active
        ON batch_operations(namespace_id, state, operation_type)`);
      await client.query(`CREATE TABLE IF NOT EXISTS nexus_endpoints (
        id text PRIMARY KEY,
        name text NOT NULL UNIQUE,
        endpoint_data bytea NOT NULL,
        version bigint NOT NULL,
        created_at bigint NOT NULL,
        updated_at bigint
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS nexus_endpoints_name_order
        ON nexus_endpoints(name, id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS remote_clusters (
        cluster_name text PRIMARY KEY,
        cluster_id text NOT NULL UNIQUE,
        initial_failover_version bigint NOT NULL DEFAULT 0,
        failover_version_increment bigint NOT NULL DEFAULT 1,
        history_shard_count bigint NOT NULL DEFAULT 0,
        frontend_address text NOT NULL,
        admin_address text NOT NULL DEFAULT '',
        frontend_http_address text NOT NULL DEFAULT '',
        connection_enabled boolean NOT NULL,
        replication_enabled boolean NOT NULL,
        created_at bigint NOT NULL,
        updated_at bigint NOT NULL
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'remote_clusters', [
        ['initial_failover_version', 'bigint NOT NULL DEFAULT 0'],
        ['failover_version_increment', 'bigint NOT NULL DEFAULT 1'],
        ['history_shard_count', 'bigint NOT NULL DEFAULT 0'],
        ['frontend_http_address', "text NOT NULL DEFAULT ''"],
      ]);
      await ensurePostgresColumns(client, 'remote_clusters', [
        ['admin_address', "text NOT NULL DEFAULT ''"],
      ]);
      await client.query('CREATE INDEX IF NOT EXISTS remote_clusters_order ON remote_clusters(cluster_name)');
      await client.query(`CREATE TABLE IF NOT EXISTS namespace_lifecycle (
        namespace_id text PRIMARY KEY REFERENCES namespaces(id) ON DELETE CASCADE,
        delete_after bigint,
        delete_delay_ms bigint NOT NULL DEFAULT 0,
        resources_deleted boolean NOT NULL DEFAULT false,
        restore_data_json jsonb
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'namespace_lifecycle', [
        ['delete_after', 'bigint'],
        ['delete_delay_ms', 'bigint NOT NULL DEFAULT 0'],
        ['resources_deleted', 'boolean NOT NULL DEFAULT false'],
        ['restore_data_json', 'jsonb'],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS namespace_lifecycle_pending
        ON namespace_lifecycle(namespace_id) WHERE resources_deleted = false`);
      await client.query(`CREATE INDEX IF NOT EXISTS namespace_lifecycle_due
        ON namespace_lifecycle(delete_after, namespace_id)
        WHERE resources_deleted = true AND delete_after IS NOT NULL`);
      await client.query(`CREATE TABLE IF NOT EXISTS replication_outbox_sequences (
        peer_cluster_name text NOT NULL,
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id text NOT NULL DEFAULT '',
        run_id text NOT NULL DEFAULT '',
        sequence bigint NOT NULL,
        PRIMARY KEY(peer_cluster_name, namespace_id, workflow_id, run_id)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS replication_outbox (
        id bigserial PRIMARY KEY,
        peer_cluster_name text NOT NULL,
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id text NOT NULL DEFAULT '',
        run_id text NOT NULL DEFAULT '',
        revision bigint NOT NULL DEFAULT 1,
        snapshot_sequence bigint NOT NULL DEFAULT 1,
        attempts integer NOT NULL DEFAULT 0,
        snapshot_json jsonb NOT NULL,
        available_at bigint NOT NULL,
        lease_until bigint,
        last_error text,
        created_at bigint NOT NULL,
        UNIQUE(peer_cluster_name, namespace_id, workflow_id, run_id)
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'replication_outbox', [
        ['snapshot_sequence', 'bigint NOT NULL DEFAULT 1'],
      ]);
      if (upgradeLegacyColumns) {
        await client.query(`INSERT INTO replication_outbox_sequences(
            peer_cluster_name, namespace_id, workflow_id, run_id, sequence
          ) SELECT peer_cluster_name, namespace_id, workflow_id, run_id, snapshot_sequence
            FROM replication_outbox ON CONFLICT(peer_cluster_name, namespace_id, workflow_id, run_id)
            DO NOTHING`);
      }
      await client.query(`CREATE INDEX IF NOT EXISTS replication_outbox_due
        ON replication_outbox(available_at, lease_until, id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS replication_snapshot_receipts (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id text NOT NULL DEFAULT '',
        run_id text NOT NULL DEFAULT '',
        source_cluster_name text NOT NULL,
        failover_version bigint NOT NULL,
        snapshot_sequence bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS task_queue_user_data_replication_sources (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        source_version bigint NOT NULL DEFAULT 0,
        PRIMARY KEY(namespace_id, task_queue)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS inbound_task_queue_user_data_replication_outbox (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        revision bigint NOT NULL DEFAULT 1,
        data_base64 text NOT NULL,
        attempts integer NOT NULL DEFAULT 0,
        available_at bigint NOT NULL,
        lease_until bigint,
        last_error text,
        PRIMARY KEY(namespace_id, task_queue)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS inbound_task_queue_user_data_replication_outbox_due
        ON inbound_task_queue_user_data_replication_outbox(available_at, lease_until)`);
      await client.query(`INSERT INTO namespace_lifecycle(namespace_id)
        SELECT id FROM namespaces WHERE true ON CONFLICT(namespace_id) DO NOTHING`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_executions (
        namespace_id text NOT NULL REFERENCES namespaces(id),
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        history_shard_id integer NOT NULL,
        workflow_type text NOT NULL,
        task_queue text NOT NULL,
        sticky_task_queue text NOT NULL DEFAULT '',
        sticky_schedule_to_start_timeout_ms bigint NOT NULL DEFAULT 0,
        priority_key integer NOT NULL DEFAULT 3,
        fairness_key text NOT NULL DEFAULT '',
        fairness_weight double precision NOT NULL DEFAULT 1,
        request_id text NOT NULL DEFAULT '',
        status text NOT NULL,
        next_event_id bigint NOT NULL,
        start_time bigint NOT NULL,
        start_failover_version bigint,
        execution_time bigint NOT NULL DEFAULT 0,
        close_time bigint,
        history_size_bytes bigint NOT NULL DEFAULT 0,
        state_transition_count bigint,
        workflow_task_attempts_since_last_success bigint NOT NULL DEFAULT 0,
        workflow_task_heartbeat_started_at bigint,
        reported_problems_json text,
        versioning_revision_number bigint NOT NULL DEFAULT 0,
        versioning_behavior integer NOT NULL DEFAULT 0,
        versioning_transition_active boolean NOT NULL DEFAULT false,
        versioning_transition_target jsonb,
        transient_workflow_task_json jsonb,
        PRIMARY KEY(namespace_id, workflow_id, run_id)
      )`);
      const workflowHistorySizeNeedsBackfill = !await hasPostgresColumn(client, 'workflow_executions', 'history_size_bytes');
      await ensurePostgresColumns(client, 'workflow_executions', [
        ['start_failover_version', 'bigint'],
        ['transient_workflow_task_json', 'jsonb'],
        ['versioning_behavior', 'integer NOT NULL DEFAULT 0'],
        ['history_size_bytes', 'bigint NOT NULL DEFAULT 0'],
        ['state_transition_count', 'bigint'],
        ['workflow_task_attempts_since_last_success', 'bigint NOT NULL DEFAULT 0'],
        ['workflow_task_heartbeat_started_at', 'bigint'],
        ['reported_problems_json', 'text'],
      ]);
      const workflowPriorityNeedsBackfill = upgradeLegacyColumns && (
        !await hasPostgresColumn(client, 'workflow_executions', 'priority_key') ||
        !await hasPostgresColumn(client, 'workflow_executions', 'fairness_key') ||
        !await hasPostgresColumn(client, 'workflow_executions', 'fairness_weight'));
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'workflow_executions', [
        ['history_shard_id', 'integer NOT NULL DEFAULT 0'],
        ['sticky_task_queue', "text NOT NULL DEFAULT ''"],
        ['sticky_schedule_to_start_timeout_ms', 'bigint NOT NULL DEFAULT 0'],
        ['priority_key', 'integer NOT NULL DEFAULT 3'],
        ['fairness_key', "text NOT NULL DEFAULT ''"],
        ['fairness_weight', 'double precision NOT NULL DEFAULT 1'],
        ['request_id', "text NOT NULL DEFAULT ''"],
        ['execution_time', 'bigint NOT NULL DEFAULT 0'],
        ['versioning_revision_number', 'bigint NOT NULL DEFAULT 0'],
        ['versioning_transition_active', 'boolean NOT NULL DEFAULT false'],
        ['versioning_transition_target', 'jsonb'],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_current
        ON workflow_executions(namespace_id, workflow_id, start_time DESC, run_id DESC)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_sticky_task_queue
        ON workflow_executions(namespace_id, task_queue)
        WHERE sticky_task_queue <> ''`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_visibility_type_start
        ON workflow_executions(namespace_id, workflow_type, start_time DESC, workflow_id ASC, run_id ASC)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_visibility_type_status_start
        ON workflow_executions(namespace_id, workflow_type, status, start_time DESC, workflow_id ASC, run_id ASC)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_visibility_type_close
        ON workflow_executions(namespace_id, workflow_type, close_time, start_time DESC, workflow_id ASC, run_id ASC)`);
      await client.query(`CREATE UNIQUE INDEX IF NOT EXISTS workflow_start_request
        ON workflow_executions(namespace_id, workflow_id, request_id) WHERE request_id <> ''`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_history_shard
        ON workflow_executions(history_shard_id, namespace_id, workflow_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_history_size
        ON workflow_executions(namespace_id, history_size_bytes)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_state_transition_count
        ON workflow_executions(namespace_id, state_transition_count)`);
      await client.query(`CREATE TABLE IF NOT EXISTS chasm_executions (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        archetype_id bigint NOT NULL,
        business_id text NOT NULL,
        run_id text NOT NULL,
        history_shard_id integer NOT NULL,
        create_request_id text NOT NULL DEFAULT '',
        state text NOT NULL,
        transition_count bigint NOT NULL,
        start_time bigint NOT NULL,
        last_update_time bigint NOT NULL,
        close_time bigint,
        data bytea,
        data_encoding text NOT NULL DEFAULT '',
        PRIMARY KEY(namespace_id, archetype_id, business_id, run_id)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_executions_current
        ON chasm_executions(namespace_id, archetype_id, business_id, start_time DESC, run_id DESC)`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_executions_retention
        ON chasm_executions(state, close_time, history_shard_id)`);
      await client.query(`CREATE UNIQUE INDEX IF NOT EXISTS chasm_executions_active_business
        ON chasm_executions(namespace_id, archetype_id, business_id)
        WHERE state IN ('running', 'paused')`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_executions_active_list
        ON chasm_executions(namespace_id, archetype_id, start_time DESC,
          business_id COLLATE "C" ASC, run_id COLLATE "C" ASC)
        WHERE state IN ('running', 'paused')`);
      await client.query(`CREATE UNIQUE INDEX IF NOT EXISTS chasm_executions_create_request
        ON chasm_executions(namespace_id, archetype_id, business_id, create_request_id)
        WHERE create_request_id <> ''`);
      await client.query(`CREATE TABLE IF NOT EXISTS chasm_execution_visibility (
        namespace_id text NOT NULL,
        archetype_id bigint NOT NULL,
        business_id text NOT NULL,
        run_id text NOT NULL,
        memo bytea,
        search_attributes_json jsonb NOT NULL DEFAULT '{}'::jsonb,
        search_attribute_types_json jsonb NOT NULL DEFAULT '{}'::jsonb,
        PRIMARY KEY(namespace_id, archetype_id, business_id, run_id),
        FOREIGN KEY(namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      )`);
      await ensurePostgresColumns(client, 'chasm_execution_visibility', [
        ['search_attribute_types_json', "jsonb NOT NULL DEFAULT '{}'::jsonb"],
      ]);
      await client.query(`CREATE TABLE IF NOT EXISTS chasm_search_attribute_values (
        namespace_id text NOT NULL,
        archetype_id bigint NOT NULL,
        business_id text NOT NULL,
        run_id text NOT NULL,
        attribute_name text NOT NULL,
        attribute_type integer NOT NULL,
        value_index integer NOT NULL,
        value_text text,
        text_token text,
        number_value double precision,
        bool_value boolean,
        PRIMARY KEY(namespace_id, archetype_id, business_id, run_id, attribute_name, value_index),
        FOREIGN KEY(namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_search_attribute_text
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, value_text, business_id, run_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_search_attribute_text_token
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, text_token, business_id, run_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_search_attribute_number
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, number_value, business_id, run_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_search_attribute_bool
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, bool_value, business_id, run_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS chasm_update_requests (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        archetype_id bigint NOT NULL,
        business_id text NOT NULL,
        request_id text NOT NULL,
        run_id text NOT NULL,
        created boolean NOT NULL,
        PRIMARY KEY(namespace_id, archetype_id, business_id, request_id),
        FOREIGN KEY(namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS chasm_nodes (
        namespace_id text NOT NULL,
        archetype_id bigint NOT NULL,
        business_id text NOT NULL,
        run_id text NOT NULL,
        path_json text NOT NULL,
        type_id bigint NOT NULL,
        kind text NOT NULL,
        initial_transition_count bigint NOT NULL,
        last_update_transition_count bigint NOT NULL,
        metadata bytea NOT NULL,
        metadata_encoding text NOT NULL DEFAULT '',
        data bytea,
        data_encoding text NOT NULL DEFAULT '',
        PRIMARY KEY(namespace_id, archetype_id, business_id, run_id, path_json),
        FOREIGN KEY(namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_nodes_execution
        ON chasm_nodes(namespace_id, archetype_id, business_id, run_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS chasm_tasks (
        id text PRIMARY KEY,
        namespace_id text NOT NULL,
        archetype_id bigint NOT NULL,
        business_id text NOT NULL,
        run_id text NOT NULL,
        path_json text NOT NULL,
        task_type_id bigint NOT NULL,
        kind text NOT NULL,
        destination text NOT NULL DEFAULT '',
        scheduled_time bigint,
        available_at bigint NOT NULL,
        transition_count bigint NOT NULL,
        transition_offset bigint NOT NULL,
        state text NOT NULL DEFAULT 'queued',
        attempt integer NOT NULL DEFAULT 0,
        data bytea,
        data_encoding text NOT NULL DEFAULT '',
        lease_owner text,
        lease_until bigint,
        UNIQUE(namespace_id, archetype_id, business_id, run_id, transition_count, transition_offset),
        FOREIGN KEY(namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_tasks_dispatch
        ON chasm_tasks(state, available_at, scheduled_time)`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_tasks_lease_dispatch
        ON chasm_tasks(state, lease_until, available_at, task_type_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS chasm_tasks_execution
        ON chasm_tasks(namespace_id, archetype_id, business_id, run_id, transition_count, transition_offset)`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_events (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        event_id bigint NOT NULL,
        event_data bytea NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_history_batches (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        first_event_id bigint NOT NULL,
        last_event_id bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, first_event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_history_batches_end
        ON workflow_history_batches(namespace_id, workflow_id, run_id, last_event_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_buffered_events (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        sequence_id bigint NOT NULL,
        event_data bytea NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, sequence_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_update_admissions (
        history_shard_id integer NOT NULL,
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        update_id text NOT NULL,
        admitted_event_id bigint NOT NULL,
        admitted_at bigint NOT NULL,
        PRIMARY KEY(history_shard_id, namespace_id, workflow_id, run_id, update_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_update_admission_index_versions (
        shard_id integer PRIMARY KEY,
        version integer NOT NULL
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS cassandra_history_outbox (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        revision bigint NOT NULL DEFAULT 1,
        target_event_id bigint NOT NULL,
        projected_event_id bigint NOT NULL DEFAULT 0,
        attempts integer NOT NULL DEFAULT 0,
        available_at bigint NOT NULL,
        lease_until bigint,
        lease_token text,
        last_error text,
        PRIMARY KEY(namespace_id, workflow_id, run_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS cassandra_history_outbox_due
        ON cassandra_history_outbox(projected_event_id, target_event_id, available_at, lease_until)`);
      await client.query(`CREATE TABLE IF NOT EXISTS cassandra_history_deletion_outbox (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        revision bigint NOT NULL DEFAULT 1,
        attempts integer NOT NULL DEFAULT 0,
        available_at bigint NOT NULL,
        lease_until bigint,
        lease_token text,
        last_error text,
        PRIMARY KEY(namespace_id, workflow_id, run_id)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS cassandra_history_deletion_outbox_due
        ON cassandra_history_deletion_outbox(available_at, lease_until)`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_task_started_events (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        event_id bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_time_skipping (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS tasks (
        id text PRIMARY KEY,
        temporal_task_id bigint,
        namespace_id text NOT NULL,
        poll_namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        history_shard_id integer NOT NULL,
        task_kind text NOT NULL,
        task_queue text NOT NULL,
        scheduled_event_id bigint NOT NULL,
        task_version bigint,
        available_at bigint NOT NULL,
        state text NOT NULL DEFAULT 'queued',
        task_token text UNIQUE,
        lease_owner text,
        lease_until bigint,
        attempt integer NOT NULL DEFAULT 0,
        started_event_id bigint,
        start_request_id text NOT NULL DEFAULT '',
        transient_history_json text,
        timeout_type text,
        trigger_event_id bigint,
        trigger_attempt integer,
        query_id text,
        callback_delivery_id text,
        callback_delivery_attempt integer,
        worker_command_task_token text,
        priority_key integer NOT NULL DEFAULT 3,
        fairness_key text NOT NULL DEFAULT '',
        fairness_weight double precision NOT NULL DEFAULT 1,
        reset_attempt boolean NOT NULL DEFAULT false,
        versioning_revision_number bigint NOT NULL DEFAULT 0,
        created_at bigint NOT NULL,
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await ensurePostgresColumns(client, 'tasks', [
        ['task_version', 'bigint'],
        ['transient_history_json', 'text'],
        ['trigger_attempt', 'integer'],
        ['worker_command_task_token', 'text'],
      ]);
      await client.query(`CREATE SEQUENCE IF NOT EXISTS temporal_history_task_id_seq AS bigint`);
      await ensurePostgresColumns(client, 'tasks', [['temporal_task_id', 'bigint']]);
      await client.query(`UPDATE tasks SET temporal_task_id = nextval('temporal_history_task_id_seq')
        WHERE temporal_task_id IS NULL`);
      if (!await isPostgresColumnNotNull(client, 'tasks', 'temporal_task_id')) {
        await client.query('ALTER TABLE tasks ALTER COLUMN temporal_task_id SET NOT NULL');
      }
      await client.query(`CREATE UNIQUE INDEX IF NOT EXISTS tasks_temporal_task_id
        ON tasks(temporal_task_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_history_task_range
        ON tasks(history_shard_id, task_kind, temporal_task_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_timer_range
        ON tasks(history_shard_id, task_kind, available_at, temporal_task_id)`);
      const taskSchedulingMetadataNeedsBackfill = upgradeLegacyColumns && (
        !await hasPostgresColumn(client, 'tasks', 'priority_key') ||
        !await hasPostgresColumn(client, 'tasks', 'fairness_key') ||
        !await hasPostgresColumn(client, 'tasks', 'fairness_weight'));
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'tasks', [
        ['poll_namespace_id', "text NOT NULL DEFAULT ''"],
        ['history_shard_id', 'integer NOT NULL DEFAULT 0'],
        ['start_request_id', "text NOT NULL DEFAULT ''"],
        ['timeout_type', 'text'],
        ['trigger_event_id', 'bigint'],
        ['trigger_attempt', 'integer'],
        ['query_id', 'text'],
        ['callback_delivery_id', 'text'],
        ['callback_delivery_attempt', 'integer'],
        ['worker_command_task_token', 'text'],
        ['priority_key', 'integer NOT NULL DEFAULT 3'],
        ['fairness_key', "text NOT NULL DEFAULT ''"],
        ['fairness_weight', 'double precision NOT NULL DEFAULT 1'],
        ['reset_attempt', 'boolean NOT NULL DEFAULT false'],
        ['versioning_revision_number', 'bigint NOT NULL DEFAULT 0'],
      ]);
      if (upgradeLegacyColumns) {
        await client.query(`UPDATE tasks SET poll_namespace_id = namespace_id
          WHERE poll_namespace_id IS NULL OR poll_namespace_id = ''`);
      }
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_poll
        ON tasks(poll_namespace_id, task_queue, task_kind, state, available_at, created_at)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_queue_leases
        ON tasks(poll_namespace_id, task_queue, task_kind, state, lease_until, available_at, priority_key, created_at)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_task_queue_admin
        ON tasks(poll_namespace_id, task_queue, task_kind, state, priority_key, temporal_task_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_queued_task_queue_id
        ON tasks(poll_namespace_id, task_queue, task_kind, temporal_task_id)
        WHERE state = 'queued' AND temporal_task_id IS NOT NULL`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_queued_workflow_queries_by_namespace
        ON tasks(poll_namespace_id, history_shard_id, query_id)
        WHERE task_kind = 'workflow-query' AND state = 'queued'`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_executions_sticky_task_queue_page
        ON workflow_executions(namespace_id, task_queue, workflow_id, run_id)
        WHERE sticky_task_queue <> ''`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_workflow_execution
        ON tasks(namespace_id, workflow_id, run_id, state, task_kind, available_at)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_scheduled_event_lookup
        ON tasks(namespace_id, workflow_id, run_id, task_kind, scheduled_event_id, state, created_at)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_workflow_invalidation
        ON tasks(namespace_id, workflow_id, run_id, task_kind, scheduled_event_id)
        WHERE state IN ('queued', 'leased')`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_history_shard
        ON tasks(history_shard_id, task_kind, state, available_at, created_at)`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_timer_due
        ON tasks(available_at) WHERE task_kind = 'timer' AND state = 'queued'`);
      await client.query(`CREATE INDEX IF NOT EXISTS tasks_timer_expired_lease
        ON tasks(lease_until) WHERE task_kind = 'timer' AND state = 'leased'`);
      await client.query(`CREATE TABLE IF NOT EXISTS callback_deliveries (
        id text PRIMARY KEY,
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        registration_event_id bigint NOT NULL,
        callback_index integer NOT NULL,
        trigger_kind text NOT NULL,
        update_id text,
        callback_json jsonb NOT NULL,
        state text NOT NULL DEFAULT 'standby',
        attempt integer NOT NULL DEFAULT 0,
        registration_time bigint NOT NULL,
        last_attempt_complete_time bigint,
        last_attempt_failure_json jsonb,
        next_attempt_schedule_time bigint,
        blocked_reason text NOT NULL DEFAULT '',
        request_id text NOT NULL,
        trigger_event_id bigint,
        lease_owner text,
        lease_until bigint,
        created_at bigint NOT NULL,
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query('ALTER TABLE callback_deliveries ADD COLUMN IF NOT EXISTS update_id text');
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'callback_deliveries', [
        ['registration_event_id', 'bigint NOT NULL DEFAULT 0'],
        ['callback_index', 'integer NOT NULL DEFAULT 0'],
        ['trigger_kind', "text NOT NULL DEFAULT 'workflow-closed'"],
        ['update_id', 'text'],
        ['callback_json', "jsonb NOT NULL DEFAULT '{}'::jsonb"],
        ['state', "text NOT NULL DEFAULT 'standby'"],
        ['attempt', 'integer NOT NULL DEFAULT 0'],
        ['registration_time', 'bigint NOT NULL DEFAULT 0'],
        ['last_attempt_complete_time', 'bigint'],
        ['last_attempt_failure_json', 'jsonb'],
        ['next_attempt_schedule_time', 'bigint'],
        ['blocked_reason', "text NOT NULL DEFAULT ''"],
        ['request_id', "text NOT NULL DEFAULT ''"],
        ['trigger_event_id', 'bigint'],
        ['lease_owner', 'text'],
        ['lease_until', 'bigint'],
        ['created_at', 'bigint NOT NULL DEFAULT 0'],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS callback_deliveries_due
        ON callback_deliveries(namespace_id, state, next_attempt_schedule_time, lease_until, created_at)`);
      await client.query(`CREATE INDEX IF NOT EXISTS callback_deliveries_execution
        ON callback_deliveries(namespace_id, workflow_id, run_id, trigger_kind, registration_event_id, callback_index)`);
      await client.query(`CREATE INDEX IF NOT EXISTS callback_deliveries_update_id
        ON callback_deliveries(namespace_id, workflow_id, run_id, update_id, state)
        WHERE update_id IS NOT NULL`);
      await client.query(`CREATE UNIQUE INDEX IF NOT EXISTS callback_deliveries_registration
        ON callback_deliveries(namespace_id, workflow_id, run_id, registration_event_id, callback_index)`);
      await client.query(`CREATE TABLE IF NOT EXISTS task_queue_metric_events (
        id bigserial PRIMARY KEY,
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        priority_key integer NOT NULL DEFAULT 3,
        event_type text NOT NULL CHECK (event_type IN ('add', 'dispatch')),
        event_time bigint NOT NULL,
        task_id text
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'task_queue_metric_events', [
        ['priority_key', 'integer NOT NULL DEFAULT 3'],
        ['task_id', 'text'],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS task_queue_metric_events_window
        ON task_queue_metric_events(namespace_id, task_queue, task_queue_type, event_time, priority_key, event_type)`);
      await client.query(`CREATE INDEX IF NOT EXISTS task_queue_metric_events_expiry
        ON task_queue_metric_events(event_time)`);
      await client.query(`CREATE TABLE IF NOT EXISTS task_queue_rate_limit_buckets (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        bucket_scope integer NOT NULL,
        fairness_key text NOT NULL,
        tokens double precision NOT NULL,
        updated_at double precision NOT NULL,
        PRIMARY KEY(namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS task_queue_fairness_state (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        priority_key integer NOT NULL,
        fairness_key text NOT NULL,
        virtual_finish double precision NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, task_queue, task_queue_type, priority_key, fairness_key)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS matching_task_outbox (
        task_id text PRIMARY KEY,
        revision bigint NOT NULL,
        payload_json jsonb NOT NULL,
        available_at bigint NOT NULL,
        lease_until bigint,
        attempts integer NOT NULL DEFAULT 0,
        sent_revision bigint NOT NULL DEFAULT 0,
        last_error text
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_task_outbox_due
        ON matching_task_outbox(sent_revision, available_at, lease_until)`);
      // Outbox rows stay after delivery, and the due index cannot narrow sent_revision < revision (two columns),
      // so without a pending-only index every claim scanned every row ever written. MySQL has no partial indexes;
      // there these become full indexes on the same columns (mysql-pg-compat.ts).
      await client.query(`CREATE INDEX IF NOT EXISTS matching_task_outbox_pending
        ON matching_task_outbox(available_at, task_id) WHERE sent_revision < revision`);
      await client.query(`CREATE INDEX IF NOT EXISTS matching_task_outbox_snapshot_cursor
        ON matching_task_outbox(COALESCE((payload_json ->> 'temporalTaskId')::bigint, 0), task_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_visibility_projection_outbox (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        revision bigint NOT NULL DEFAULT 1,
        available_at bigint NOT NULL,
        lease_until bigint,
        attempts integer NOT NULL DEFAULT 0,
        sent_revision bigint NOT NULL DEFAULT 0,
        last_error text,
        PRIMARY KEY(namespace_id, workflow_id, run_id)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_visibility_projection_outbox_due
        ON workflow_visibility_projection_outbox(sent_revision, available_at, lease_until)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_visibility_projection_outbox_pending
        ON workflow_visibility_projection_outbox(available_at, namespace_id, workflow_id, run_id)
        WHERE sent_revision < revision`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_visibility_projection_state (
        state_key text PRIMARY KEY
      )`);
      if (this.host.matchingTaskOutboxEnabled && this.host.matchingTaskOutboxTriggersSupported) {
        await client.query(`CREATE OR REPLACE FUNCTION temporal_matching_task_payload(
            task_row jsonb, task_state text, task_versioning_behavior integer
          )
          RETURNS jsonb LANGUAGE sql IMMUTABLE AS $function$
            SELECT jsonb_strip_nulls(jsonb_build_object(
              'id', task_row -> 'id',
              'temporalTaskId', task_row ->> 'temporal_task_id',
              'historyShardId', task_row -> 'history_shard_id',
              'namespaceId', task_row -> 'namespace_id',
              'pollNamespaceId', task_row -> 'poll_namespace_id',
              'workflowId', task_row -> 'workflow_id',
              'runId', task_row -> 'run_id',
              'kind', task_row -> 'task_kind',
              'taskQueue', task_row -> 'task_queue',
              'scheduledEventId', task_row -> 'scheduled_event_id',
              'availableAt', task_row -> 'available_at',
              'attempt', task_row -> 'attempt',
              'priorityKey', task_row -> 'priority_key',
              'fairnessKey', task_row -> 'fairness_key',
              'fairnessWeight', task_row -> 'fairness_weight',
              'createdAt', task_row -> 'created_at',
              'state', to_jsonb(task_state),
              'taskToken', task_row -> 'task_token',
              'leaseOwner', task_row -> 'lease_owner',
              'leaseUntil', task_row -> 'lease_until',
              'startedEventId', task_row -> 'started_event_id',
              'timeoutType', task_row -> 'timeout_type',
              'triggerEventId', task_row -> 'trigger_event_id',
              'queryId', task_row -> 'query_id',
              'callbackDeliveryId', task_row -> 'callback_delivery_id',
              'callbackDeliveryAttempt', task_row -> 'callback_delivery_attempt',
              'resetAttempt', task_row -> 'reset_attempt',
              'versioningRevisionNumber', task_row -> 'versioning_revision_number',
              'versioningBehavior', to_jsonb(task_versioning_behavior)
            ))
          $function$`);
        await client.query(`CREATE OR REPLACE FUNCTION temporal_sync_matching_task_outbox() RETURNS trigger
          LANGUAGE plpgsql AS $function$
          DECLARE
            selected_task_id text;
            selected_snapshot jsonb;
            selected_available_at bigint;
            selected_versioning_behavior integer;
          BEGIN
            IF TG_OP = 'DELETE' THEN
              IF OLD.task_kind NOT IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback') THEN
                RETURN OLD;
              END IF;
              selected_task_id := OLD.id;
              -- Matching routes a snapshot by namespace, task queue and kind, and claims join on its shard.
              selected_snapshot := temporal_matching_task_payload(to_jsonb(OLD), 'deleted', NULL);
              selected_available_at := OLD.created_at;
            ELSE
              IF NEW.task_kind NOT IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback') THEN
                RETURN NEW;
              END IF;
              selected_task_id := NEW.id;
              SELECT versioning_behavior INTO selected_versioning_behavior FROM workflow_executions
                WHERE namespace_id = NEW.namespace_id AND workflow_id = NEW.workflow_id AND run_id = NEW.run_id;
              selected_snapshot := temporal_matching_task_payload(to_jsonb(NEW), NEW.state, selected_versioning_behavior);
              selected_available_at := NEW.created_at;
            END IF;

            INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at)
            VALUES (selected_task_id, 1, selected_snapshot, selected_available_at)
            ON CONFLICT(task_id) DO UPDATE SET
              revision = matching_task_outbox.revision + 1,
              payload_json = EXCLUDED.payload_json,
              available_at = EXCLUDED.available_at,
              lease_until = NULL,
              attempts = 0,
              last_error = NULL;
            RETURN NULL;
          END
          $function$`);
        await client.query('DROP TRIGGER IF EXISTS temporal_matching_task_outbox ON tasks');
        await client.query(`CREATE TRIGGER temporal_matching_task_outbox
          AFTER INSERT OR UPDATE OR DELETE ON tasks
          FOR EACH ROW EXECUTE FUNCTION temporal_sync_matching_task_outbox()`);
        await client.query(`INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at)
          SELECT tasks.id, 1,
            temporal_matching_task_payload(to_jsonb(tasks), tasks.state, workflow.versioning_behavior), tasks.created_at
          FROM tasks JOIN workflow_executions AS workflow
            ON workflow.namespace_id = tasks.namespace_id AND workflow.workflow_id = tasks.workflow_id
              AND workflow.run_id = tasks.run_id
          WHERE tasks.task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')
          ON CONFLICT(task_id) DO UPDATE SET
            revision = matching_task_outbox.revision + 1,
            payload_json = EXCLUDED.payload_json,
            available_at = EXCLUDED.available_at,
            lease_until = NULL,
            attempts = 0,
            last_error = NULL
          WHERE matching_task_outbox.payload_json IS DISTINCT FROM EXCLUDED.payload_json`);
        // Older builds wrote a deleted task's snapshot as only its ID. No claim selects it (claims join on its
        // shard) and Matching could not route it, so it stayed pending forever. Retire those rows: a Matching task
        // whose History task is gone is dropped when it is started.
        await client.query(`UPDATE matching_task_outbox SET sent_revision = revision, lease_until = NULL,
            last_error = 'undeliverable: deleted task snapshot written without routing fields by an older version'
          WHERE sent_revision < revision AND payload_json ->> 'state' = 'deleted'
            AND payload_json ->> 'namespaceId' IS NULL`);
        this.host.matchingTaskOutboxTriggersEnabled = true;
      } else if (this.host.matchingTaskOutboxEnabled) {
        await this.runSchemaMigration(client, 'matching-task-outbox-snapshot-v1', async () => {
          const tasks = await client.query<TaskRow>(`SELECT * FROM tasks WHERE task_kind IN
            ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')`);
          for (const task of tasks.rows) await this.host.writeMatchingTaskSnapshot(client, task);
        });
        this.host.matchingTaskOutboxTriggersEnabled = false;
      } else {
        await client.query('DROP TRIGGER IF EXISTS temporal_matching_task_outbox ON tasks');
        await client.query('DROP FUNCTION IF EXISTS temporal_sync_matching_task_outbox()');
        await client.query('DROP FUNCTION IF EXISTS temporal_matching_task_payload(jsonb, text, integer)');
        await client.query('DROP FUNCTION IF EXISTS temporal_matching_task_payload(jsonb, text)');
        this.host.matchingTaskOutboxTriggersEnabled = false;
      }
      await client.query(`CREATE TABLE IF NOT EXISTS custom_search_attributes (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        attribute_name text NOT NULL,
        indexed_value_type integer NOT NULL,
        created_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, attribute_name)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS cluster_custom_search_attributes (
        singleton_id integer PRIMARY KEY CHECK (singleton_id = 1),
        attributes_json jsonb NOT NULL,
        conflict_version bigint NOT NULL
      )`);
      await client.query(`INSERT INTO cluster_custom_search_attributes(singleton_id, attributes_json, conflict_version)
        VALUES (1, '{}'::jsonb, 0) ON CONFLICT(singleton_id) DO NOTHING`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_search_attribute_values (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        attribute_name text NOT NULL,
        attribute_type integer NOT NULL,
        value_index integer NOT NULL,
        value_text text,
        text_token text,
        number_value double precision,
        bool_value boolean,
        PRIMARY KEY(namespace_id, workflow_id, run_id, attribute_name, value_index),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'workflow_search_attribute_values', [
        ['attribute_type', 'integer NOT NULL DEFAULT 0'],
        ['value_index', 'integer NOT NULL DEFAULT 0'],
        ['value_text', 'text'],
        ['text_token', 'text'],
        ['number_value', 'double precision'],
        ['bool_value', 'boolean'],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_search_attribute_text
        ON workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, value_text, workflow_id, run_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_search_attribute_number
        ON workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, number_value, workflow_id, run_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_search_attribute_tokens
        ON workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, text_token, workflow_id, run_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS archived_workflow_executions (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        history_shard_id integer NOT NULL DEFAULT 0,
        workflow_type text NOT NULL,
        task_queue text NOT NULL,
        sticky_task_queue text NOT NULL DEFAULT '',
        sticky_schedule_to_start_timeout_ms bigint NOT NULL DEFAULT 0,
        priority_key integer NOT NULL DEFAULT 3,
        fairness_key text NOT NULL DEFAULT '',
        fairness_weight double precision NOT NULL DEFAULT 1,
        request_id text NOT NULL DEFAULT '',
        status text NOT NULL,
        next_event_id bigint NOT NULL,
        start_time bigint NOT NULL,
        start_failover_version bigint,
        execution_time bigint NOT NULL DEFAULT 0,
        close_time bigint,
        history_size_bytes bigint NOT NULL DEFAULT 0,
        state_transition_count bigint,
        workflow_task_attempts_since_last_success bigint NOT NULL DEFAULT 0,
        reported_problems_json text,
        archived_at bigint NOT NULL,
        versioning_revision_number bigint NOT NULL DEFAULT 0,
        versioning_transition_active boolean NOT NULL DEFAULT false,
        versioning_transition_target jsonb,
        PRIMARY KEY(namespace_id, workflow_id, run_id)
      )`);
      const archivedHistorySizeNeedsBackfill = !await hasPostgresColumn(client, 'archived_workflow_executions', 'history_size_bytes');
      await ensurePostgresColumns(client, 'archived_workflow_executions', [
        ['start_failover_version', 'bigint'],
        ['history_size_bytes', 'bigint NOT NULL DEFAULT 0'],
        ['state_transition_count', 'bigint'],
        ['workflow_task_attempts_since_last_success', 'bigint NOT NULL DEFAULT 0'],
        ['reported_problems_json', 'text'],
      ]);
      const archivedPriorityNeedsBackfill = upgradeLegacyColumns && (
        !await hasPostgresColumn(client, 'archived_workflow_executions', 'priority_key') ||
        !await hasPostgresColumn(client, 'archived_workflow_executions', 'fairness_key') ||
        !await hasPostgresColumn(client, 'archived_workflow_executions', 'fairness_weight'));
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'archived_workflow_executions', [
        ['history_shard_id', 'integer NOT NULL DEFAULT 0'],
        ['sticky_task_queue', "text NOT NULL DEFAULT ''"],
        ['sticky_schedule_to_start_timeout_ms', 'bigint NOT NULL DEFAULT 0'],
        ['priority_key', 'integer NOT NULL DEFAULT 3'],
        ['fairness_key', "text NOT NULL DEFAULT ''"],
        ['fairness_weight', 'double precision NOT NULL DEFAULT 1'],
        ['request_id', "text NOT NULL DEFAULT ''"],
        ['execution_time', 'bigint NOT NULL DEFAULT 0'],
        ['versioning_revision_number', 'bigint NOT NULL DEFAULT 0'],
        ['versioning_transition_active', 'boolean NOT NULL DEFAULT false'],
        ['versioning_transition_target', 'jsonb'],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_list
        ON archived_workflow_executions(namespace_id, start_time DESC, workflow_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_status
        ON archived_workflow_executions(namespace_id, status, start_time DESC)`);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_history_shard
        ON archived_workflow_executions(history_shard_id, namespace_id, workflow_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_history_size
        ON archived_workflow_executions(namespace_id, history_size_bytes)`);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_state_transition_count
        ON archived_workflow_executions(namespace_id, state_transition_count)`);
      await client.query(`CREATE TABLE IF NOT EXISTS archived_workflow_events (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        event_id bigint NOT NULL,
        event_data bytea NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES archived_workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS archived_workflow_history_batches (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        first_event_id bigint NOT NULL,
        last_event_id bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, first_event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES archived_workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_history_batches_end
        ON archived_workflow_history_batches(namespace_id, workflow_id, run_id, last_event_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS archived_workflow_search_attribute_values (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        attribute_name text NOT NULL,
        attribute_type integer NOT NULL,
        value_index integer NOT NULL,
        value_text text,
        text_token text,
        number_value double precision,
        bool_value boolean,
        PRIMARY KEY(namespace_id, workflow_id, run_id, attribute_name, value_index),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES archived_workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'archived_workflow_search_attribute_values', [
        ['attribute_type', 'integer NOT NULL DEFAULT 0'],
        ['value_index', 'integer NOT NULL DEFAULT 0'],
        ['value_text', 'text'],
        ['text_token', 'text'],
        ['number_value', 'double precision'],
        ['bool_value', 'boolean'],
      ]);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_search_attribute_text
        ON archived_workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, value_text, workflow_id, run_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_search_attribute_number
        ON archived_workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, number_value, workflow_id, run_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS archived_workflow_search_attribute_tokens
        ON archived_workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, text_token, workflow_id, run_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_deployments (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        deployment_name text NOT NULL,
        info_data bytea NOT NULL,
        conflict_version bigint NOT NULL DEFAULT 1,
        create_request_id text NOT NULL DEFAULT '',
        created_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, deployment_name)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_deployment_versions (
        namespace_id text NOT NULL,
        deployment_name text NOT NULL,
        build_id text NOT NULL,
        info_data bytea NOT NULL,
        create_request_id text NOT NULL DEFAULT '',
        created_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, deployment_name, build_id),
        FOREIGN KEY(namespace_id, deployment_name)
          REFERENCES worker_deployments(namespace_id, deployment_name) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS worker_deployment_versions_order
        ON worker_deployment_versions(namespace_id, deployment_name, created_at DESC, build_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_deployment_pollers (
        namespace_id text NOT NULL,
        deployment_name text NOT NULL,
        build_id text NOT NULL,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        identity text NOT NULL DEFAULT '',
        worker_instance_key text NOT NULL,
        last_poll_time bigint NOT NULL,
        PRIMARY KEY(namespace_id, deployment_name, build_id, task_queue, task_queue_type, worker_instance_key),
        FOREIGN KEY(namespace_id, deployment_name, build_id)
          REFERENCES worker_deployment_versions(namespace_id, deployment_name, build_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS worker_deployment_pollers_version
        ON worker_deployment_pollers(namespace_id, deployment_name, build_id, task_queue)`);
      await client.query(`CREATE INDEX IF NOT EXISTS worker_deployment_pollers_queue
        ON worker_deployment_pollers(namespace_id, task_queue, task_queue_type, deployment_name, build_id, worker_instance_key)`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_heartbeats (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        worker_instance_key text NOT NULL,
        worker_grouping_key text NOT NULL DEFAULT '',
        system_worker boolean,
        heartbeat_data bytea NOT NULL,
        heartbeat_time bigint NOT NULL,
        PRIMARY KEY(namespace_id, worker_instance_key)
      )`);
      await ensurePostgresColumns(client, 'worker_heartbeats', [['system_worker', 'boolean']]);
      await client.query(`CREATE INDEX IF NOT EXISTS worker_heartbeats_order
        ON worker_heartbeats(namespace_id, heartbeat_time DESC, worker_instance_key)`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_heartbeat_groups (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        worker_grouping_key text NOT NULL,
        revision bigint NOT NULL,
        state text NOT NULL,
        lease_expires_at bigint,
        expiry_scan_at bigint,
        group_data jsonb NOT NULL,
        PRIMARY KEY(namespace_id, worker_grouping_key)
      )`);
      await ensurePostgresColumns(client, 'worker_heartbeat_groups', [['expiry_scan_at', 'bigint']]);
      const workerHeartbeatGroups = await client.query<{
        namespace_id: string;
        worker_grouping_key: string;
        expiry_scan_at: string | number | null;
        group_data: WorkerHeartbeatGroupRecord | string;
      }>(`SELECT namespace_id, worker_grouping_key, expiry_scan_at, group_data FROM worker_heartbeat_groups
        WHERE (expiry_scan_at IS NULL AND lease_expires_at IS NOT NULL) OR state = 'expiring'`);
      for (const row of workerHeartbeatGroups.rows) {
        let group = row.group_data;
        if (typeof group === 'string') {
          try {
            group = JSON.parse(group) as WorkerHeartbeatGroupRecord;
          } catch (error) {
            throw new TypeError('Postgres Worker Heartbeat Group contains invalid JSON', { cause: error });
          }
        }
        const migrateExpiringGroup = group.state === 'expiring' && group.activityTaskTokens.length > 0 &&
          (!Array.isArray(group.pendingExpiryRuns) || group.pendingExpiryRuns.length === 0);
        const normalizedGroup: WorkerHeartbeatGroupRecord = {
          ...group,
          state: migrateExpiringGroup ? 'expiring' : group.state,
          activityTaskTokens: migrateExpiringGroup ? [] : group.activityTaskTokens,
          pendingExpiryRuns: migrateExpiringGroup ? [{
            runId: group.runId,
            heartbeatTimeoutMs: group.heartbeatTimeoutMs,
            leaseExpiresAt: group.heartbeatTime + Math.max(1, group.heartbeatTimeoutMs),
            activityTaskTokens: [...group.activityTaskTokens],
          }] : Array.isArray(group.pendingExpiryRuns) ? group.pendingExpiryRuns : [],
          expiryScanAt: null,
        };
        normalizedGroup.expiryScanAt = workerHeartbeatGroupExpiryScanTime(normalizedGroup);
        if (!migrateExpiringGroup && Array.isArray(group.pendingExpiryRuns) &&
          group.expiryScanAt === normalizedGroup.expiryScanAt &&
          (row.expiry_scan_at === null ? null : Number(row.expiry_scan_at)) === normalizedGroup.expiryScanAt) continue;
        await client.query(`UPDATE worker_heartbeat_groups SET expiry_scan_at = $1, group_data = $2::jsonb
          WHERE namespace_id = $3 AND worker_grouping_key = $4`, [
          normalizedGroup.expiryScanAt, JSON.stringify(normalizedGroup), row.namespace_id, row.worker_grouping_key,
        ]);
      }
      await client.query(`CREATE INDEX IF NOT EXISTS worker_heartbeat_groups_expiry_scan
        ON worker_heartbeat_groups(expiry_scan_at, namespace_id, worker_grouping_key)
        WHERE state IN ('active', 'expiring') AND expiry_scan_at IS NOT NULL`);
      await client.query(`CREATE TABLE IF NOT EXISTS task_queue_pollers (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        identity text NOT NULL,
        worker_instance_key text NOT NULL,
        last_poll_time bigint NOT NULL,
        target_pollers integer NOT NULL DEFAULT 0,
        rate_per_second double precision NOT NULL DEFAULT 0,
        worker_version_capabilities_data bytea,
        deployment_options_data bytea,
        PRIMARY KEY(namespace_id, task_queue, task_queue_type, worker_instance_key)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS task_queue_pollers_recent
        ON task_queue_pollers(namespace_id, task_queue, task_queue_type, last_poll_time DESC)`);
      await ensurePostgresColumns(client, 'task_queue_pollers', [
        ['target_pollers', 'integer NOT NULL DEFAULT 0'],
      ]);
      await client.query(`CREATE TABLE IF NOT EXISTS task_queue_configs (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        task_queue_type integer NOT NULL,
        config_json jsonb NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, task_queue, task_queue_type)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_configs (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        resource_id text NOT NULL,
        worker_instance_key text NOT NULL DEFAULT '',
        config_json jsonb NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, resource_id, worker_instance_key)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_build_id_compatibility (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        sets_json jsonb NOT NULL DEFAULT '[]'::jsonb,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, task_queue)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_versioning_rules (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        assignment_rules_json jsonb NOT NULL DEFAULT '[]'::jsonb,
        compatible_redirect_rules_json jsonb NOT NULL DEFAULT '[]'::jsonb,
        conflict_version bigint NOT NULL DEFAULT 0,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, task_queue)
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_versioning_projection_outbox (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        revision bigint NOT NULL,
        payload_json jsonb NOT NULL,
        available_at bigint NOT NULL,
        lease_until bigint,
        attempts integer NOT NULL DEFAULT 0,
        sent_revision bigint NOT NULL DEFAULT 0,
        last_error text,
        PRIMARY KEY(namespace_id, task_queue)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS worker_versioning_projection_outbox_due
        ON worker_versioning_projection_outbox(sent_revision, available_at, lease_until)`);
      await client.query(`CREATE INDEX IF NOT EXISTS worker_versioning_projection_outbox_pending
        ON worker_versioning_projection_outbox(available_at, namespace_id, task_queue) WHERE sent_revision < revision`);
      await client.query(`CREATE TABLE IF NOT EXISTS worker_build_id_pollers (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue text NOT NULL,
        build_id text NOT NULL,
        task_queue_type integer NOT NULL,
        identity text NOT NULL DEFAULT '',
        worker_instance_key text NOT NULL,
        last_poll_time bigint NOT NULL,
        PRIMARY KEY(namespace_id, task_queue, build_id, task_queue_type, worker_instance_key)
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS worker_build_id_pollers_lookup
        ON worker_build_id_pollers(namespace_id, build_id, task_queue, last_poll_time DESC)`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_rules (
        namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        rule_id text NOT NULL,
        rule_data bytea NOT NULL,
        create_request_id text NOT NULL DEFAULT '',
        scan_job_id text NOT NULL DEFAULT '',
        created_at bigint NOT NULL,
        expiration_time bigint,
        PRIMARY KEY(namespace_id, rule_id)
      )`);
      await ensurePostgresColumns(client, 'workflow_rules', [['expiration_time', 'bigint']]);
      await client.query(`CREATE UNIQUE INDEX IF NOT EXISTS workflow_rule_create_request
        ON workflow_rules(namespace_id, create_request_id) WHERE create_request_id <> ''`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_rule_expiration_due
        ON workflow_rules(expiration_time, namespace_id, rule_id)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_rule_list_order
        ON workflow_rules(namespace_id, created_at, rule_id)`);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_rule_applications (
        namespace_id text NOT NULL,
        rule_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        scheduled_event_id bigint NOT NULL,
        applied_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, rule_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY(namespace_id, rule_id)
          REFERENCES workflow_rules(namespace_id, rule_id) ON DELETE CASCADE,
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS activity_execution_options (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        options_data bytea NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS scheduled_activity_options (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        scheduled_event_id bigint NOT NULL,
        options_data bytea NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS activity_pause_states (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        scheduled_event_id bigint NOT NULL,
        paused boolean NOT NULL,
        reset_attempts boolean NOT NULL DEFAULT false,
        paused_at bigint NOT NULL DEFAULT 0,
        identity text NOT NULL DEFAULT '',
        reason text NOT NULL DEFAULT '',
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE TABLE IF NOT EXISTS activity_execution_states (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        scheduled_event_id bigint NOT NULL,
        state_json jsonb NOT NULL,
        updated_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'activity_pause_states', [
        ['reset_attempts', 'boolean NOT NULL DEFAULT false'],
        ['paused_at', 'bigint NOT NULL DEFAULT 0'],
        ['identity', "text NOT NULL DEFAULT ''"],
        ['reason', "text NOT NULL DEFAULT ''"],
      ]);
      await client.query(`CREATE TABLE IF NOT EXISTS activity_heartbeats (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        scheduled_event_id bigint NOT NULL,
        details bytea NOT NULL,
        updated_at bigint NOT NULL,
        heartbeat_count bigint NOT NULL DEFAULT 1,
        PRIMARY KEY(namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'activity_heartbeats', [
        ['heartbeat_count', 'bigint NOT NULL DEFAULT 1'],
      ]);
      await client.query(`CREATE TABLE IF NOT EXISTS activity_execution_requests (
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        request_type text NOT NULL,
        request_id text NOT NULL,
        request_data bytea,
        created_at bigint NOT NULL,
        PRIMARY KEY(namespace_id, workflow_id, run_id, request_type, request_id),
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      if (upgradeLegacyColumns) await ensurePostgresColumns(client, 'activity_execution_requests', [
        ['request_data', 'bytea'],
      ]);
      await client.query(`CREATE TABLE IF NOT EXISTS workflow_queries (
        query_id text PRIMARY KEY,
        namespace_id text NOT NULL,
        workflow_id text NOT NULL,
        run_id text NOT NULL,
        query_data bytea NOT NULL,
        result_data bytea,
        state text NOT NULL DEFAULT 'pending',
        expires_at bigint NOT NULL,
        created_at bigint NOT NULL DEFAULT 0,
        FOREIGN KEY(namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      )`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_queries_pending
        ON workflow_queries(namespace_id, workflow_id, run_id, state, expires_at)`);
      await client.query(`CREATE INDEX IF NOT EXISTS workflow_queries_expiry
        ON workflow_queries(namespace_id, expires_at) WHERE state = 'pending'`);
      await this.backfillWorkflowHistoryShards(client);
      await this.backfillWorkflowHistoryBatches(client);
      await this.backfillWorkflowExecutionTimes(client);
      await this.backfillWorkflowPriorities(client, workflowPriorityNeedsBackfill, archivedPriorityNeedsBackfill);
      if (workflowHistorySizeNeedsBackfill) await client.query(`UPDATE workflow_executions
        SET history_size_bytes = COALESCE((SELECT SUM(OCTET_LENGTH(event_data)) FROM workflow_events
          WHERE workflow_events.namespace_id = workflow_executions.namespace_id
            AND workflow_events.workflow_id = workflow_executions.workflow_id
            AND workflow_events.run_id = workflow_executions.run_id), 0)`);
      if (archivedHistorySizeNeedsBackfill) await client.query(`UPDATE archived_workflow_executions
        SET history_size_bytes = COALESCE((SELECT SUM(OCTET_LENGTH(event_data)) FROM archived_workflow_events
          WHERE archived_workflow_events.namespace_id = archived_workflow_executions.namespace_id
            AND archived_workflow_events.workflow_id = archived_workflow_executions.workflow_id
            AND archived_workflow_events.run_id = archived_workflow_executions.run_id), 0)`);
      await this.backfillTaskSchedulingMetadata(client, taskSchedulingMetadataNeedsBackfill);
      await this.backfillWorkflowSearchAttributeValues(client);
      await this.backfillRootWorkflowSearchAttributes(client);
      await this.backfillWorkflowTimeSkipping(client);
      await this.backfillCallbackDeliveries(client);
      if (upgradeLegacyColumns) {
        await client.query(`INSERT INTO temporal_history_schema_migrations(migration_id, completed_at)
          VALUES ('history-columns-v1', $1) ON CONFLICT(migration_id) DO NOTHING`, [Date.now()]);
      }
    }
  }

  private async runSchemaMigration(
    client: PoolClient,
    migrationId: string,
    migrate: () => Promise<void>,
  ): Promise<void> {
    const completed = await client.query('SELECT 1 FROM temporal_history_schema_migrations WHERE migration_id = $1', [migrationId]);
    if (completed.rowCount) return;
    await migrate();
    await client.query(`INSERT INTO temporal_history_schema_migrations(migration_id, completed_at)
      VALUES ($1, $2) ON CONFLICT(migration_id) DO NOTHING`, [migrationId, Date.now()]);
  }

  private async backfillWorkflowHistoryBatches(client: PoolClient): Promise<void> {
    await this.runSchemaMigration(client, 'workflow-history-batches-v1', async () => {
      await client.query(`INSERT INTO workflow_history_batches(
          namespace_id, workflow_id, run_id, first_event_id, last_event_id
        ) SELECT namespace_id, workflow_id, run_id, event_id, event_id FROM workflow_events
        ON CONFLICT DO NOTHING`);
      await client.query(`INSERT INTO archived_workflow_history_batches(
          namespace_id, workflow_id, run_id, first_event_id, last_event_id
        ) SELECT namespace_id, workflow_id, run_id, event_id, event_id FROM archived_workflow_events
        ON CONFLICT DO NOTHING`);
    });
  }

  private async backfillWorkflowHistoryShards(client: PoolClient): Promise<void> {
    await this.runSchemaMigration(client, 'workflow-history-shards-v1', async () => {
      for (const table of ['workflow_executions', 'archived_workflow_executions'] as const) {
        const executions = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(
          `SELECT namespace_id, workflow_id, run_id FROM ${table} WHERE history_shard_id = 0`,
        );
        for (const execution of executions.rows) {
          await client.query(`UPDATE ${table} SET history_shard_id = $1
            WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND history_shard_id = 0`, [
            workflowHistoryShardId(execution.namespace_id, execution.workflow_id, this.host.historyShardCount),
            execution.namespace_id,
            execution.workflow_id,
            execution.run_id,
          ]);
        }
      }
      await client.query(`UPDATE tasks AS task SET history_shard_id = execution.history_shard_id
        FROM workflow_executions AS execution
        WHERE task.namespace_id = execution.namespace_id AND task.workflow_id = execution.workflow_id
          AND task.run_id = execution.run_id AND task.history_shard_id = 0`);
    });
  }

  private async backfillWorkflowExecutionTimes(client: PoolClient): Promise<void> {
    await this.runSchemaMigration(client, 'workflow-execution-times-v1', async () => {
      for (const [executionTable, eventTable] of [
        ['workflow_executions', 'workflow_events'],
        ['archived_workflow_executions', 'archived_workflow_events'],
      ] as const) {
        const executions = await client.query<{
          namespace_id: string; workflow_id: string; run_id: string;
          start_time: string | number; event_data: Buffer | null;
        }>(`SELECT execution.namespace_id, execution.workflow_id, execution.run_id, execution.start_time,
            event.event_data FROM ${executionTable} AS execution
          LEFT JOIN ${eventTable} AS event ON event.namespace_id = execution.namespace_id
            AND event.workflow_id = execution.workflow_id AND event.run_id = execution.run_id AND event.event_id = 1
          WHERE execution.execution_time = 0`);
        for (const execution of executions.rows) {
          const started = execution.event_data
            ? eventAttributes(execution.event_data, 'workflowExecutionStartedEventAttributes') : undefined;
          const executionTime = Number(execution.start_time) + durationMilliseconds(started?.firstWorkflowTaskBackoff);
          await client.query(`UPDATE ${executionTable} SET execution_time = $1
            WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND execution_time = 0`, [
            executionTime, execution.namespace_id, execution.workflow_id, execution.run_id,
          ]);
        }
      }
    });
  }

  private async backfillWorkflowPriorities(
    client: PoolClient,
    activeNeedsBackfill: boolean,
    archivedNeedsBackfill: boolean,
  ): Promise<void> {
    await this.runSchemaMigration(client, 'workflow-priority-metadata-v1', async () => {
      for (const [executionTable, eventTable, needed] of [
        ['workflow_executions', 'workflow_events', activeNeedsBackfill],
        ['archived_workflow_executions', 'archived_workflow_events', archivedNeedsBackfill],
      ] as const) {
        if (!needed) continue;
        const executions = await client.query<{
          namespace_id: string; workflow_id: string; run_id: string; event_data: Buffer | null;
        }>(`SELECT execution.namespace_id, execution.workflow_id, execution.run_id, event.event_data
          FROM ${executionTable} AS execution LEFT JOIN ${eventTable} AS event
            ON event.namespace_id = execution.namespace_id AND event.workflow_id = execution.workflow_id
            AND event.run_id = execution.run_id AND event.event_id = 1`);
        for (const execution of executions.rows) {
          const priority = workflowPriority(execution.event_data ?? undefined);
          await client.query(`UPDATE ${executionTable} SET priority_key = $1, fairness_key = $2,
              fairness_weight = $3 WHERE namespace_id = $4 AND workflow_id = $5 AND run_id = $6`, [
            priority.priorityKey, priority.fairnessKey, priority.fairnessWeight,
            execution.namespace_id, execution.workflow_id, execution.run_id,
          ]);
        }
      }
    });
  }

  private async backfillTaskSchedulingMetadata(client: PoolClient, needed: boolean): Promise<void> {
    await this.runSchemaMigration(client, 'task-scheduling-metadata-v1', async () => {
      if (!needed) return;
      const tasks = await client.query<{
        id: string; namespace_id: string; workflow_id: string; run_id: string;
        task_kind: string; task_queue: string; scheduled_event_id: string | number;
        workflow_priority_key: number; workflow_fairness_key: string; workflow_fairness_weight: number;
      }>(`SELECT task.id, task.namespace_id, task.workflow_id, task.run_id, task.task_kind,
          task.task_queue, task.scheduled_event_id, execution.priority_key AS workflow_priority_key,
          execution.fairness_key AS workflow_fairness_key,
          execution.fairness_weight AS workflow_fairness_weight
        FROM tasks AS task JOIN workflow_executions AS execution
          ON execution.namespace_id = task.namespace_id AND execution.workflow_id = task.workflow_id
          AND execution.run_id = task.run_id
        WHERE task.state IN ('queued', 'leased') AND task.task_kind IN
          ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')`);
      for (const row of tasks.rows) {
        const priority = await this.host.taskPriority(client, {
          namespaceId: row.namespace_id,
          workflowId: row.workflow_id,
          runId: row.run_id,
          kind: row.task_kind as NewTask['kind'],
          taskQueue: row.task_queue,
          scheduledEventId: Number(row.scheduled_event_id),
        }, {
          priorityKey: Number(row.workflow_priority_key),
          fairnessKey: row.workflow_fairness_key,
          fairnessWeight: Number(row.workflow_fairness_weight),
        }, false);
        await client.query(`UPDATE tasks SET priority_key = $1, fairness_key = $2, fairness_weight = $3
          WHERE id = $4`, [priority.priorityKey, priority.fairnessKey, priority.fairnessWeight, row.id]);
      }
    });
  }

  private async backfillRootWorkflowSearchAttributes(client: PoolClient): Promise<void> {
    await this.runSchemaMigration(client, 'root-workflow-search-attributes-v1', async () => {
      for (const [executions, values] of [
        ['workflow_executions', 'workflow_search_attribute_values'],
        ['archived_workflow_executions', 'archived_workflow_search_attribute_values'],
      ] as const) {
        for (const [name, column] of [['RootWorkflowId', 'workflow_id'], ['RootRunId', 'run_id']] as const) {
          await client.query(`INSERT INTO ${values}(
            namespace_id, workflow_id, run_id, attribute_name, attribute_type, value_index, value_text
          ) SELECT namespace_id, workflow_id, run_id, $1, $2, 0, ${column} FROM ${executions} WHERE 1 = 1
            ON CONFLICT DO NOTHING`, [name, systemSearchAttributes[name]]);
        }
      }
    });
  }

  private async backfillWorkflowSearchAttributeValues(client: PoolClient): Promise<void> {
    await this.runSchemaMigration(client, 'workflow-search-attribute-values-v2', async () => {
      for (const [table, archived] of [
        ['workflow_executions', false],
        ['archived_workflow_executions', true],
      ] as const) {
        const executions = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(
          `SELECT namespace_id, workflow_id, run_id FROM ${table}`,
        );
        for (const execution of executions.rows) {
          await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, {
            namespaceId: execution.namespace_id,
            workflowId: execution.workflow_id,
            runId: execution.run_id,
          }, archived);
        }
      }
    });
  }

  private async backfillWorkflowTimeSkipping(client: PoolClient): Promise<void> {
    await this.runSchemaMigration(client, 'workflow-time-skipping-enabled-index-v1', async () => {
      const executions = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(
        `SELECT namespace_id, workflow_id, run_id FROM workflow_executions WHERE status IN ('running', 'paused')`,
      );
      for (const execution of executions.rows) {
        const history = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
        [execution.namespace_id, execution.workflow_id, execution.run_id]);
        if (workflowTimeSkippingState(history.rows.map(row => row.event_data)) !== true) continue;
        await client.query(`INSERT INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
          VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [
          execution.namespace_id, execution.workflow_id, execution.run_id,
        ]);
      }
    });
  }

  private async backfillCallbackDeliveries(client: PoolClient): Promise<void> {
    await this.runSchemaMigration(client, 'callback-deliveries-v3', async () => {
      const executions = await client.query<{
        namespace_id: string; workflow_id: string; run_id: string; workflow_type: string; status: WorkflowStatus;
      }>(`SELECT execution.namespace_id, execution.workflow_id, execution.run_id,
          execution.workflow_type, execution.status FROM workflow_executions AS execution
        WHERE EXISTS (SELECT 1 FROM workflow_events AS event
          WHERE event.namespace_id = execution.namespace_id AND event.workflow_id = execution.workflow_id
            AND event.run_id = execution.run_id AND event.event_id = 1)
        ORDER BY execution.start_time`);
      for (const execution of executions.rows) {
        const key = {
          namespaceId: execution.namespace_id,
          workflowId: execution.workflow_id,
          runId: execution.run_id,
        };
        const history = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
        [key.namespaceId, key.workflowId, key.runId]);
        for (const { event_data: eventData } of history.rows) {
          await this.host.registerCallbackDeliveriesFromEventInsideTransaction(client, key, eventData, execution.workflow_type);
        }
        const count = await client.query<{ count: string | number }>(`SELECT COUNT(*) AS count FROM callback_deliveries
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [key.namespaceId, key.workflowId, key.runId]);
        if (Number(count.rows[0]?.count ?? 0) === 0) continue;
        for (const { event_data: eventData } of history.rows) {
          const event = decodeHistoryEvent(eventData);
          await this.host.triggerCallbackDeliveriesFromEventInsideTransaction(client, key, execution.workflow_type, eventData);
          const retrySuccessorRunId = historyEventRetrySuccessorRunId(eventData);
          const isContinuedAsNew = event.eventType ===
            temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW;
          if (!isContinuedAsNew && !retrySuccessorRunId) continue;
          const newRunId = retrySuccessorRunId ?? String(eventAttributes(eventData,
            'workflowExecutionContinuedAsNewEventAttributes')?.newExecutionRunId ?? '');
          if (!newRunId) continue;
          const successor = await client.query(`SELECT 1 FROM workflow_executions
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [key.namespaceId, key.workflowId, newRunId]);
          if (successor.rowCount) {
            await this.host.carryWorkflowCallbacksInsideTransaction(client, key, { ...key, runId: newRunId });
          }
        }
      }
    });
  }
}
