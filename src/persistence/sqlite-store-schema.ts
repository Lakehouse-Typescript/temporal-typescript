/**
 * Creates and migrates the SQLite schema: tables, indexes, column additions, backfills, and the
 * matching task and visibility outbox triggers.
 *
 * Invariants:
 * - initializeSchema runs once, from the store's constructor, after history_shard_lease_valid is
 *   registered and before the fixed statements are prepared. Every statement is idempotent (IF NOT
 *   EXISTS, guarded ALTERs), so it runs on every start.
 * - It claims the History shard leases and starts their refresh timer (host.historyShardLeaseTimer)
 *   part way through, before the backfills: fence triggers left by earlier runs reject writes to
 *   shards this process does not own. The store's close() clears the timer.
 * - The archived workflow backfill needs every shard; it runs once all shards are leased
 *   (runArchivedWorkflowBackfill is also called by the lease refresh) and records completion in
 *   archivedWorkflowBackfillComplete.
 */
import {
  decodeHistoryEvent,
  type HistoryEventDecoder,
  durationMilliseconds,
  eventAttributes,
  historyEventRetrySuccessorRunId,
} from '../history/events.js';
import { temporal } from '../temporal-proto.js';
import { systemSearchAttributes } from '../search-attributes.js';
import { scheduleIsPaused } from './schedule-query.js';
import { type WorkflowRecord, type WorkerHeartbeatGroupRecord, workerHeartbeatGroupExpiryScanTime } from '../domain.js';
import { HISTORY_SHARD_HASH_ALGORITHM, workflowHistoryShardId } from '../history/history-shards.js';
import { leaseRefreshIntervalMs } from '../timers.js';
import { type WorkerHeartbeatGroupRow, workflowPriorityValues, type TaskRow } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteStoreSchemaHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'initialFailoverVersion' | 'historyShardCount'
  | 'workflowVisibilityOutboxEnabled' | 'historyShardLeaseMs' | 'historyShardLeaseTimer'
  | 'initializeWorkflowVisibilityProjectionOutbox' | 'initializeWorkerVersioningProjectionOutbox'
  | 'rebuildWorkflowSearchAttributeValuesInsideTransaction' | 'refreshHistoryShardLeases'
  | 'taskSchedulingMetadata' | 'registerCallbackDeliveriesFromEventInsideTransaction'
  | 'triggerCallbackDeliveriesInsideTransaction' | 'triggerWorkflowUpdateCallbackDeliveriesInsideTransaction'
  | 'discardWorkflowUpdateCallbackDeliveriesInsideTransaction'
  | 'resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction'
  | 'setWorkflowCallbacksToStandbyInsideTransaction' | 'carryWorkflowCallbacksInsideTransaction'
>;

export class SQLiteStoreSchema {
  archivedWorkflowBackfillComplete = false;

  constructor(private readonly host: SQLiteStoreSchemaHost) {}

  /**
   * Creates the schema on a new database and migrates an existing one: tables, indexes, column
   * additions, backfills and the outbox triggers. Runs once, from the constructor, after the
   * history_shard_lease_valid SQL function is registered and before the fixed statements in
   * `statements` are prepared. It claims the history shard leases and starts their refresh timer
   * part way through, before the backfills, because fence triggers left by earlier runs reject
   * writes to shards this process does not own.
   */
  initializeSchema(
    clusterNameSql: string,
    localClustersJson: string,
    matchingTaskOutboxMode: 'enabled' | 'disabled' | 'leave',
  ): void {
    this.host.db.exec(`
      CREATE TABLE IF NOT EXISTS history_cluster_config (
        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        number_of_shards INTEGER NOT NULL,
        hash_algorithm TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS temporal_server_version_info (
        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        version_info_json TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS temporal_test_service_clock (
        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        is_enabled INTEGER NOT NULL,
        lock_count INTEGER NOT NULL,
        logical_time_ms INTEGER NOT NULL,
        wall_time_at_logical_time_ms INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS temporal_test_service_sleeps (
        sleep_id TEXT PRIMARY KEY,
        target_time INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS history_shards (
        shard_id INTEGER PRIMARY KEY,
        range_id INTEGER NOT NULL,
        owner_id TEXT NOT NULL,
        lease_until INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS frontend_service_hosts (
        host_id TEXT PRIMARY KEY,
        service_address TEXT NOT NULL,
        lease_until INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS frontend_service_hosts_lease
        ON frontend_service_hosts(lease_until, host_id);

      CREATE TABLE IF NOT EXISTS cluster_service_members (
        host_id TEXT PRIMARY KEY,
        service_role TEXT NOT NULL,
        rpc_address TEXT NOT NULL,
        rpc_port INTEGER NOT NULL,
        session_started_at INTEGER NOT NULL,
        last_heartbeat_at INTEGER NOT NULL,
        lease_until INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS cluster_service_members_role_lease
        ON cluster_service_members(service_role, lease_until, host_id);

      CREATE TABLE IF NOT EXISTS namespaces (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        description TEXT NOT NULL,
        owner_email TEXT NOT NULL,
        retention_seconds INTEGER NOT NULL,
        config_version INTEGER NOT NULL DEFAULT 1,
        state INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        data_json TEXT NOT NULL DEFAULT '{}',
        bad_binaries_json TEXT NOT NULL DEFAULT '{}',
        active_cluster_name TEXT NOT NULL DEFAULT ${clusterNameSql},
        clusters_json TEXT NOT NULL DEFAULT ${localClustersJson},
        failover_version INTEGER NOT NULL DEFAULT ${this.host.initialFailoverVersion},
        failover_history_json TEXT NOT NULL DEFAULT '[]',
        is_global_namespace INTEGER NOT NULL DEFAULT 0,
        history_archival_state INTEGER NOT NULL DEFAULT 0,
        history_archival_uri TEXT NOT NULL DEFAULT '',
        visibility_archival_state INTEGER NOT NULL DEFAULT 0,
        visibility_archival_uri TEXT NOT NULL DEFAULT '',
        custom_search_attribute_aliases_json TEXT NOT NULL DEFAULT '{}'
      );

      CREATE TABLE IF NOT EXISTS replication_outbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        peer_cluster_name TEXT NOT NULL,
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id TEXT NOT NULL DEFAULT '',
        run_id TEXT NOT NULL DEFAULT '',
        revision INTEGER NOT NULL DEFAULT 1,
        snapshot_sequence INTEGER NOT NULL DEFAULT 1,
        attempts INTEGER NOT NULL DEFAULT 0,
        snapshot_json TEXT NOT NULL,
        available_at INTEGER NOT NULL,
        lease_until INTEGER,
        last_error TEXT,
        created_at INTEGER NOT NULL,
        UNIQUE (peer_cluster_name, namespace_id, workflow_id, run_id)
      );
      CREATE INDEX IF NOT EXISTS replication_outbox_due
        ON replication_outbox(available_at, lease_until, id);

      CREATE TABLE IF NOT EXISTS replication_outbox_sequences (
        peer_cluster_name TEXT NOT NULL,
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id TEXT NOT NULL DEFAULT '',
        run_id TEXT NOT NULL DEFAULT '',
        sequence INTEGER NOT NULL,
        PRIMARY KEY (peer_cluster_name, namespace_id, workflow_id, run_id)
      );

      CREATE TABLE IF NOT EXISTS replication_snapshot_receipts (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id TEXT NOT NULL DEFAULT '',
        run_id TEXT NOT NULL DEFAULT '',
        source_cluster_name TEXT NOT NULL,
        failover_version INTEGER NOT NULL,
        snapshot_sequence INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id)
      );

      CREATE TABLE IF NOT EXISTS task_queue_user_data_replication_sources (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        source_version INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE TABLE IF NOT EXISTS inbound_task_queue_user_data_replication_outbox (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        revision INTEGER NOT NULL DEFAULT 1,
        data_base64 TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        available_at INTEGER NOT NULL,
        lease_until INTEGER,
        last_error TEXT,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE INDEX IF NOT EXISTS inbound_task_queue_user_data_replication_outbox_due
        ON inbound_task_queue_user_data_replication_outbox(available_at, lease_until);

      CREATE TABLE IF NOT EXISTS workflow_visibility_projection_outbox (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        revision INTEGER NOT NULL DEFAULT 1,
        available_at INTEGER NOT NULL,
        lease_until INTEGER,
        attempts INTEGER NOT NULL DEFAULT 0,
        sent_revision INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        PRIMARY KEY (namespace_id, workflow_id, run_id)
      );
      CREATE INDEX IF NOT EXISTS workflow_visibility_projection_outbox_due
        ON workflow_visibility_projection_outbox(sent_revision, available_at, lease_until);
      -- A projection row is deleted after its latest revision is acknowledged. Keep claims limited to pending rows.
      CREATE INDEX IF NOT EXISTS workflow_visibility_projection_outbox_pending
        ON workflow_visibility_projection_outbox(available_at, namespace_id, workflow_id, run_id)
        WHERE sent_revision < revision;
      CREATE TABLE IF NOT EXISTS workflow_visibility_projection_state (
        state_key TEXT PRIMARY KEY
      );

      CREATE TABLE IF NOT EXISTS custom_search_attributes (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        attribute_name TEXT NOT NULL,
        indexed_value_type INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, attribute_name)
      );
      CREATE TABLE IF NOT EXISTS cluster_custom_search_attributes (
        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        attributes_json TEXT NOT NULL,
        conflict_version INTEGER NOT NULL
      );
      INSERT OR IGNORE INTO cluster_custom_search_attributes(singleton_id, attributes_json, conflict_version)
        VALUES (1, '{}', 0);

      CREATE TABLE IF NOT EXISTS workflow_executions (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id),
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        history_shard_id INTEGER NOT NULL DEFAULT 0,
        workflow_type TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        sticky_task_queue TEXT NOT NULL DEFAULT '',
        sticky_schedule_to_start_timeout_ms INTEGER NOT NULL DEFAULT 0,
        priority_key INTEGER NOT NULL DEFAULT 3,
        fairness_key TEXT NOT NULL DEFAULT '',
        fairness_weight REAL NOT NULL DEFAULT 1.0,
        request_id TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL,
        next_event_id INTEGER NOT NULL,
        start_time INTEGER NOT NULL,
        start_failover_version INTEGER,
        execution_time INTEGER NOT NULL DEFAULT 0,
        close_time INTEGER,
        history_size_bytes INTEGER NOT NULL DEFAULT 0,
        state_transition_count INTEGER,
        workflow_task_attempts_since_last_success INTEGER NOT NULL DEFAULT 0,
        workflow_task_heartbeat_started_at INTEGER,
        reported_problems_json TEXT,
        versioning_revision_number INTEGER NOT NULL DEFAULT 0,
        versioning_behavior INTEGER NOT NULL DEFAULT 0,
        versioning_transition_active INTEGER NOT NULL DEFAULT 0,
        versioning_transition_target_json TEXT,
        transient_workflow_task_json TEXT,
        PRIMARY KEY (namespace_id, workflow_id, run_id)
      );

      CREATE INDEX IF NOT EXISTS workflow_executions_current
        ON workflow_executions(namespace_id, workflow_id, start_time DESC);
      CREATE INDEX IF NOT EXISTS workflow_executions_visibility_type_start
        ON workflow_executions(namespace_id, workflow_type, start_time DESC, workflow_id ASC, run_id ASC);
      CREATE INDEX IF NOT EXISTS workflow_executions_visibility_type_status_start
        ON workflow_executions(namespace_id, workflow_type, status, start_time DESC, workflow_id ASC, run_id ASC);
      CREATE INDEX IF NOT EXISTS workflow_executions_visibility_type_close
        ON workflow_executions(namespace_id, workflow_type, close_time, start_time DESC, workflow_id ASC, run_id ASC);
      CREATE UNIQUE INDEX IF NOT EXISTS workflow_start_request
        ON workflow_executions(namespace_id, workflow_id, request_id) WHERE request_id <> '';
      CREATE INDEX IF NOT EXISTS workflow_executions_retention
        ON workflow_executions(close_time, namespace_id);

      CREATE TABLE IF NOT EXISTS chasm_executions (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        archetype_id INTEGER NOT NULL,
        business_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        history_shard_id INTEGER NOT NULL,
        create_request_id TEXT NOT NULL DEFAULT '',
        state TEXT NOT NULL,
        transition_count INTEGER NOT NULL,
        start_time INTEGER NOT NULL,
        last_update_time INTEGER NOT NULL,
        close_time INTEGER,
        data BLOB,
        data_encoding TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (namespace_id, archetype_id, business_id, run_id)
      );
      CREATE TABLE IF NOT EXISTS chasm_execution_visibility (
        namespace_id TEXT NOT NULL,
        archetype_id INTEGER NOT NULL,
        business_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        memo BLOB,
        search_attributes_json TEXT NOT NULL DEFAULT '{}',
        search_attribute_types_json TEXT NOT NULL DEFAULT '{}',
        PRIMARY KEY (namespace_id, archetype_id, business_id, run_id),
        FOREIGN KEY (namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      );
      CREATE TABLE IF NOT EXISTS chasm_search_attribute_values (
        namespace_id TEXT NOT NULL,
        archetype_id INTEGER NOT NULL,
        business_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        attribute_name TEXT NOT NULL,
        attribute_type INTEGER NOT NULL,
        value_index INTEGER NOT NULL,
        value_text TEXT,
        text_token TEXT,
        number_value REAL,
        bool_value INTEGER,
        PRIMARY KEY (namespace_id, archetype_id, business_id, run_id, attribute_name, value_index),
        FOREIGN KEY (namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS chasm_search_attribute_text
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, value_text, business_id, run_id);
      CREATE INDEX IF NOT EXISTS chasm_search_attribute_text_token
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, text_token, business_id, run_id);
      CREATE INDEX IF NOT EXISTS chasm_search_attribute_number
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, number_value, business_id, run_id);
      CREATE INDEX IF NOT EXISTS chasm_search_attribute_bool
        ON chasm_search_attribute_values(namespace_id, archetype_id, attribute_name, attribute_type, bool_value, business_id, run_id);
      CREATE INDEX IF NOT EXISTS chasm_executions_current
        ON chasm_executions(namespace_id, archetype_id, business_id, start_time DESC, run_id DESC);
      CREATE INDEX IF NOT EXISTS chasm_executions_retention
        ON chasm_executions(state, close_time, history_shard_id);
      CREATE UNIQUE INDEX IF NOT EXISTS chasm_executions_active_business
        ON chasm_executions(namespace_id, archetype_id, business_id)
        WHERE state IN ('running', 'paused');
      CREATE INDEX IF NOT EXISTS chasm_executions_active_list
        ON chasm_executions(namespace_id, archetype_id, start_time DESC, business_id ASC, run_id ASC)
        WHERE state IN ('running', 'paused');
      CREATE UNIQUE INDEX IF NOT EXISTS chasm_executions_create_request
        ON chasm_executions(namespace_id, archetype_id, business_id, create_request_id)
        WHERE create_request_id <> '';
      CREATE TABLE IF NOT EXISTS chasm_update_requests (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        archetype_id INTEGER NOT NULL,
        business_id TEXT NOT NULL,
        request_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        created INTEGER NOT NULL,
        PRIMARY KEY(namespace_id, archetype_id, business_id, request_id),
        FOREIGN KEY(namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS chasm_nodes (
        namespace_id TEXT NOT NULL,
        archetype_id INTEGER NOT NULL,
        business_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        path_json TEXT NOT NULL,
        type_id INTEGER NOT NULL,
        kind TEXT NOT NULL,
        initial_transition_count INTEGER NOT NULL,
        last_update_transition_count INTEGER NOT NULL,
        metadata BLOB NOT NULL,
        metadata_encoding TEXT NOT NULL DEFAULT '',
        data BLOB,
        data_encoding TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (namespace_id, archetype_id, business_id, run_id, path_json),
        FOREIGN KEY (namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id)
          ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS chasm_nodes_execution
        ON chasm_nodes(namespace_id, archetype_id, business_id, run_id);

      CREATE TABLE IF NOT EXISTS chasm_tasks (
        id TEXT PRIMARY KEY,
        namespace_id TEXT NOT NULL,
        archetype_id INTEGER NOT NULL,
        business_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        path_json TEXT NOT NULL,
        task_type_id INTEGER NOT NULL,
        kind TEXT NOT NULL,
        destination TEXT NOT NULL DEFAULT '',
        scheduled_time INTEGER,
        available_at INTEGER NOT NULL,
        transition_count INTEGER NOT NULL,
        transition_offset INTEGER NOT NULL,
        state TEXT NOT NULL DEFAULT 'queued',
        attempt INTEGER NOT NULL DEFAULT 0,
        data BLOB,
        data_encoding TEXT NOT NULL DEFAULT '',
        lease_owner TEXT,
        lease_until INTEGER,
        UNIQUE(namespace_id, archetype_id, business_id, run_id, transition_count, transition_offset),
        FOREIGN KEY (namespace_id, archetype_id, business_id, run_id)
          REFERENCES chasm_executions(namespace_id, archetype_id, business_id, run_id)
          ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS chasm_tasks_dispatch
        ON chasm_tasks(state, available_at, scheduled_time);
      CREATE INDEX IF NOT EXISTS chasm_tasks_lease_dispatch
        ON chasm_tasks(state, lease_until, available_at, task_type_id);
      CREATE INDEX IF NOT EXISTS chasm_tasks_execution
        ON chasm_tasks(namespace_id, archetype_id, business_id, run_id, transition_count, transition_offset);

      CREATE TABLE IF NOT EXISTS workflow_events (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        event_id INTEGER NOT NULL,
        event_data BLOB NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS workflow_history_batches (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        first_event_id INTEGER NOT NULL,
        last_event_id INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, first_event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS workflow_history_batches_end
        ON workflow_history_batches(namespace_id, workflow_id, run_id, last_event_id);

      CREATE TABLE IF NOT EXISTS workflow_buffered_events (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        sequence_id INTEGER NOT NULL,
        event_data BLOB NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, sequence_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS workflow_update_admissions (
        history_shard_id INTEGER NOT NULL,
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        update_id TEXT NOT NULL,
        admitted_event_id INTEGER NOT NULL,
        admitted_at INTEGER NOT NULL,
        PRIMARY KEY (history_shard_id, namespace_id, workflow_id, run_id, update_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );
      CREATE TABLE IF NOT EXISTS workflow_update_admission_index_versions (
        shard_id INTEGER PRIMARY KEY,
        version INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS workflow_task_started_events (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        event_id INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS workflow_search_attribute_values (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        attribute_name TEXT NOT NULL,
        attribute_type INTEGER NOT NULL,
        value_index INTEGER NOT NULL,
        value_text TEXT,
        text_token TEXT,
        number_value REAL,
        bool_value INTEGER,
        PRIMARY KEY (namespace_id, workflow_id, run_id, attribute_name, value_index),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS workflow_search_attribute_text
        ON workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, value_text, workflow_id, run_id);
      CREATE INDEX IF NOT EXISTS workflow_search_attribute_text_token
        ON workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, text_token, workflow_id, run_id);
      CREATE INDEX IF NOT EXISTS workflow_search_attribute_number
        ON workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, number_value, workflow_id, run_id);
      CREATE INDEX IF NOT EXISTS workflow_search_attribute_bool
        ON workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, bool_value, workflow_id, run_id);

      CREATE TABLE IF NOT EXISTS workflow_time_skipping (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS workflow_time_skipping_execution
        ON workflow_time_skipping(namespace_id, workflow_id, run_id);
      CREATE TABLE IF NOT EXISTS workflow_time_skipping_migrations (
        migration_id TEXT PRIMARY KEY,
        completed_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS archived_workflow_executions (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        history_shard_id INTEGER NOT NULL DEFAULT 0,
        workflow_type TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        sticky_task_queue TEXT NOT NULL DEFAULT '',
        sticky_schedule_to_start_timeout_ms INTEGER NOT NULL DEFAULT 0,
        priority_key INTEGER NOT NULL DEFAULT 3,
        fairness_key TEXT NOT NULL DEFAULT '',
        fairness_weight REAL NOT NULL DEFAULT 1.0,
        request_id TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL,
        next_event_id INTEGER NOT NULL,
        start_time INTEGER NOT NULL,
        start_failover_version INTEGER,
        execution_time INTEGER NOT NULL DEFAULT 0,
        close_time INTEGER,
        history_size_bytes INTEGER NOT NULL DEFAULT 0,
        state_transition_count INTEGER,
        workflow_task_attempts_since_last_success INTEGER NOT NULL DEFAULT 0,
        reported_problems_json TEXT,
        archived_at INTEGER NOT NULL,
        versioning_revision_number INTEGER NOT NULL DEFAULT 0,
        versioning_transition_active INTEGER NOT NULL DEFAULT 0,
        versioning_transition_target_json TEXT,
        PRIMARY KEY (namespace_id, workflow_id, run_id)
      );
      CREATE INDEX IF NOT EXISTS archived_workflow_executions_list
        ON archived_workflow_executions(namespace_id, start_time DESC, workflow_id);
      CREATE INDEX IF NOT EXISTS archived_workflow_executions_status
        ON archived_workflow_executions(namespace_id, status, start_time DESC);

      CREATE TABLE IF NOT EXISTS archived_workflow_events (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        event_id INTEGER NOT NULL,
        event_data BLOB NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES archived_workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS archived_workflow_history_batches (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        first_event_id INTEGER NOT NULL,
        last_event_id INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, first_event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES archived_workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS archived_workflow_history_batches_end
        ON archived_workflow_history_batches(namespace_id, workflow_id, run_id, last_event_id);

      CREATE TABLE IF NOT EXISTS archived_workflow_search_attribute_values (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        attribute_name TEXT NOT NULL,
        attribute_type INTEGER NOT NULL,
        value_index INTEGER NOT NULL,
        value_text TEXT,
        text_token TEXT,
        number_value REAL,
        bool_value INTEGER,
        PRIMARY KEY (namespace_id, workflow_id, run_id, attribute_name, value_index),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES archived_workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS archived_workflow_search_attribute_text
        ON archived_workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, value_text, workflow_id, run_id);
      CREATE INDEX IF NOT EXISTS archived_workflow_search_attribute_text_token
        ON archived_workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, text_token, workflow_id, run_id);
      CREATE INDEX IF NOT EXISTS archived_workflow_search_attribute_number
        ON archived_workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, number_value, workflow_id, run_id);
      CREATE INDEX IF NOT EXISTS archived_workflow_search_attribute_bool
        ON archived_workflow_search_attribute_values(namespace_id, attribute_name, attribute_type, bool_value, workflow_id, run_id);
      CREATE TABLE IF NOT EXISTS workflow_search_attribute_migrations (
        migration_id TEXT PRIMARY KEY,
        completed_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        temporal_task_id INTEGER,
        namespace_id TEXT NOT NULL,
        poll_namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        history_shard_id INTEGER NOT NULL DEFAULT 0,
        task_kind TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        scheduled_event_id INTEGER NOT NULL,
        task_version INTEGER,
        available_at INTEGER NOT NULL,
        state TEXT NOT NULL DEFAULT 'queued',
        task_token TEXT UNIQUE,
        lease_owner TEXT,
        lease_until INTEGER,
        attempt INTEGER NOT NULL DEFAULT 0,
        started_event_id INTEGER,
        start_request_id TEXT NOT NULL DEFAULT '',
        transient_history_json TEXT,
        timeout_type TEXT,
        trigger_event_id INTEGER,
        trigger_attempt INTEGER,
        query_id TEXT,
        callback_delivery_id TEXT,
        callback_delivery_attempt INTEGER,
        worker_command_task_token TEXT,
        priority_key INTEGER NOT NULL DEFAULT 3,
        fairness_key TEXT NOT NULL DEFAULT '',
        fairness_weight REAL NOT NULL DEFAULT 1.0,
        reset_attempt INTEGER NOT NULL DEFAULT 0,
        versioning_revision_number INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL,
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );

      CREATE INDEX IF NOT EXISTS tasks_poll
        ON tasks(namespace_id, task_queue, task_kind, state, available_at, created_at);
      CREATE INDEX IF NOT EXISTS tasks_lease
        ON tasks(state, lease_until);
      CREATE INDEX IF NOT EXISTS tasks_workflow_execution
        ON tasks(namespace_id, workflow_id, run_id, state, task_kind, available_at);
      CREATE INDEX IF NOT EXISTS tasks_workflow_invalidation
        ON tasks(namespace_id, workflow_id, run_id, task_kind, scheduled_event_id)
        WHERE state IN ('queued', 'leased');

      CREATE TABLE IF NOT EXISTS callback_deliveries (
        id TEXT PRIMARY KEY,
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        registration_event_id INTEGER NOT NULL,
        callback_index INTEGER NOT NULL,
        trigger_kind TEXT NOT NULL,
        update_id TEXT,
        callback_json TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'standby',
        attempt INTEGER NOT NULL DEFAULT 0,
        registration_time INTEGER NOT NULL,
        last_attempt_complete_time INTEGER,
        last_attempt_failure_json TEXT,
        next_attempt_schedule_time INTEGER,
        blocked_reason TEXT NOT NULL DEFAULT '',
        request_id TEXT NOT NULL,
        trigger_event_id INTEGER,
        lease_owner TEXT,
        lease_until INTEGER,
        created_at INTEGER NOT NULL,
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS callback_deliveries_due
        ON callback_deliveries(namespace_id, state, next_attempt_schedule_time, lease_until, created_at);
      CREATE INDEX IF NOT EXISTS callback_deliveries_execution
        ON callback_deliveries(namespace_id, workflow_id, run_id, trigger_kind, registration_event_id, callback_index);
      CREATE UNIQUE INDEX IF NOT EXISTS callback_deliveries_registration
        ON callback_deliveries(namespace_id, workflow_id, run_id, registration_event_id, callback_index);
      CREATE TABLE IF NOT EXISTS callback_delivery_migrations (
        migration_id TEXT PRIMARY KEY,
        completed_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS nexus_endpoints (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        endpoint_data BLOB NOT NULL,
        version INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER
      );
      CREATE INDEX IF NOT EXISTS nexus_endpoints_name_order
        ON nexus_endpoints(name, id);

      CREATE TABLE IF NOT EXISTS remote_clusters (
        cluster_name TEXT PRIMARY KEY,
        cluster_id TEXT NOT NULL UNIQUE,
        initial_failover_version INTEGER NOT NULL DEFAULT 0,
        failover_version_increment INTEGER NOT NULL DEFAULT 1,
        history_shard_count INTEGER NOT NULL DEFAULT 0,
        frontend_address TEXT NOT NULL,
        admin_address TEXT NOT NULL DEFAULT '',
        frontend_http_address TEXT NOT NULL DEFAULT '',
        connection_enabled INTEGER NOT NULL,
        replication_enabled INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS remote_clusters_order ON remote_clusters(cluster_name);

      CREATE TABLE IF NOT EXISTS activity_heartbeats (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        scheduled_event_id INTEGER NOT NULL,
        details BLOB NOT NULL,
        updated_at INTEGER NOT NULL,
        heartbeat_count INTEGER NOT NULL DEFAULT 1,
        PRIMARY KEY (namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS activity_pause_states (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        scheduled_event_id INTEGER NOT NULL,
        paused INTEGER NOT NULL,
        reset_attempts INTEGER NOT NULL DEFAULT 0,
        paused_at INTEGER NOT NULL DEFAULT 0,
        identity TEXT NOT NULL DEFAULT '',
        reason TEXT NOT NULL DEFAULT '',
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS activity_execution_states (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        scheduled_event_id INTEGER NOT NULL,
        state_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS workflow_queries (
        query_id TEXT PRIMARY KEY,
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        query_data BLOB NOT NULL,
        result_data BLOB,
        state TEXT NOT NULL DEFAULT 'pending',
        expires_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id)
          ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS workflow_queries_pending
        ON workflow_queries(namespace_id, workflow_id, run_id, state, expires_at);
      CREATE INDEX IF NOT EXISTS workflow_queries_namespace_expiry
        ON workflow_queries(namespace_id, expires_at) WHERE state = 'pending';
      DROP INDEX IF EXISTS workflow_queries_expiry;
      CREATE INDEX IF NOT EXISTS tasks_query_cleanup
        ON tasks(query_id) WHERE task_kind = 'workflow-query' AND state = 'queued';
      CREATE INDEX IF NOT EXISTS tasks_query_cleanup_by_namespace
        ON tasks(namespace_id, query_id) WHERE task_kind = 'workflow-query' AND state = 'queued';

      CREATE TABLE IF NOT EXISTS schedules (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        schedule_id TEXT NOT NULL,
        schedule_data BLOB NOT NULL,
        paused INTEGER NOT NULL DEFAULT 0,
        info_data BLOB NOT NULL,
        memo_data BLOB NOT NULL,
        search_attributes_data BLOB NOT NULL,
        conflict_token BLOB NOT NULL,
        next_scheduled_time INTEGER,
        next_scheduled_action_time INTEGER,
        next_action_time INTEGER,
        buffered_time INTEGER,
        buffered_scheduled_time INTEGER,
        manual_actions_data TEXT NOT NULL DEFAULT '{}',
        action_count INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, schedule_id)
      );
      CREATE INDEX IF NOT EXISTS schedules_due ON schedules(next_action_time, namespace_id, schedule_id)
        WHERE next_action_time IS NOT NULL;

      CREATE TABLE IF NOT EXISTS batch_operations (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        job_id TEXT NOT NULL,
        request_data BLOB NOT NULL,
        executions_data BLOB NOT NULL,
        progress_data BLOB NOT NULL,
        operation_type INTEGER NOT NULL,
        state INTEGER NOT NULL,
        start_time INTEGER NOT NULL,
        close_time INTEGER,
        next_action_time INTEGER,
        reason TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (namespace_id, job_id)
      );
      CREATE INDEX IF NOT EXISTS batch_operations_due
        ON batch_operations(state, next_action_time, namespace_id, job_id);
      CREATE INDEX IF NOT EXISTS batch_operations_list
        ON batch_operations(namespace_id, start_time DESC, job_id ASC);
      CREATE INDEX IF NOT EXISTS batch_operations_active
        ON batch_operations(namespace_id, state, operation_type);

      CREATE TABLE IF NOT EXISTS worker_deployments (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        deployment_name TEXT NOT NULL,
        info_data BLOB NOT NULL,
        conflict_version INTEGER NOT NULL DEFAULT 1,
        create_request_id TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, deployment_name)
      );

      CREATE TABLE IF NOT EXISTS worker_deployment_versions (
        namespace_id TEXT NOT NULL,
        deployment_name TEXT NOT NULL,
        build_id TEXT NOT NULL,
        info_data BLOB NOT NULL,
        create_request_id TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, deployment_name, build_id),
        FOREIGN KEY (namespace_id, deployment_name)
          REFERENCES worker_deployments(namespace_id, deployment_name) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS worker_deployment_versions_order
        ON worker_deployment_versions(namespace_id, deployment_name, created_at DESC, build_id);

      CREATE TABLE IF NOT EXISTS worker_deployment_pollers (
        namespace_id TEXT NOT NULL,
        deployment_name TEXT NOT NULL,
        build_id TEXT NOT NULL,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        identity TEXT NOT NULL DEFAULT '',
        worker_instance_key TEXT NOT NULL,
        last_poll_time INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, deployment_name, build_id, task_queue, task_queue_type, worker_instance_key),
        FOREIGN KEY (namespace_id, deployment_name, build_id)
          REFERENCES worker_deployment_versions(namespace_id, deployment_name, build_id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS worker_deployment_pollers_version
        ON worker_deployment_pollers(namespace_id, deployment_name, build_id, task_queue);
      CREATE INDEX IF NOT EXISTS worker_deployment_pollers_queue
        ON worker_deployment_pollers(namespace_id, task_queue, task_queue_type, deployment_name, build_id, worker_instance_key);

      CREATE TABLE IF NOT EXISTS worker_heartbeats (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        worker_instance_key TEXT NOT NULL,
        worker_grouping_key TEXT NOT NULL DEFAULT '',
        system_worker INTEGER,
        heartbeat_data BLOB NOT NULL,
        heartbeat_time INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, worker_instance_key)
      );
      CREATE INDEX IF NOT EXISTS worker_heartbeats_order
        ON worker_heartbeats(namespace_id, heartbeat_time DESC, worker_instance_key);

      CREATE TABLE IF NOT EXISTS worker_heartbeat_groups (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        worker_grouping_key TEXT NOT NULL,
        revision INTEGER NOT NULL,
        state TEXT NOT NULL,
        lease_expires_at INTEGER,
        expiry_scan_at INTEGER,
        group_data TEXT NOT NULL,
        PRIMARY KEY (namespace_id, worker_grouping_key)
      );
      CREATE TABLE IF NOT EXISTS task_queue_pollers (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        identity TEXT NOT NULL,
        worker_instance_key TEXT NOT NULL,
        last_poll_time INTEGER NOT NULL,
        target_pollers INTEGER NOT NULL DEFAULT 0,
        rate_per_second REAL NOT NULL DEFAULT 0,
        worker_version_capabilities_data BLOB,
        deployment_options_data BLOB,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, worker_instance_key)
      );
      CREATE INDEX IF NOT EXISTS task_queue_pollers_recent
        ON task_queue_pollers(namespace_id, task_queue, task_queue_type, last_poll_time DESC);

      CREATE TABLE IF NOT EXISTS task_queue_metric_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        priority_key INTEGER NOT NULL DEFAULT 3,
        event_type TEXT NOT NULL CHECK (event_type IN ('add', 'dispatch')),
        event_time INTEGER NOT NULL,
        task_id TEXT
      );
      CREATE INDEX IF NOT EXISTS task_queue_metric_events_window
        ON task_queue_metric_events(namespace_id, task_queue, task_queue_type, event_time, priority_key, event_type);

      CREATE TABLE IF NOT EXISTS task_queue_configs (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        config_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type)
      );

      CREATE TABLE IF NOT EXISTS task_queue_rate_limit_buckets (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        bucket_scope INTEGER NOT NULL,
        fairness_key TEXT NOT NULL,
        tokens REAL NOT NULL,
        updated_at REAL NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, bucket_scope, fairness_key)
      );

      CREATE TABLE IF NOT EXISTS task_queue_fairness_state (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        priority_key INTEGER NOT NULL,
        fairness_key TEXT NOT NULL,
        virtual_finish REAL NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, task_queue_type, priority_key, fairness_key)
      );

      CREATE TABLE IF NOT EXISTS worker_configs (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        resource_id TEXT NOT NULL,
        worker_instance_key TEXT NOT NULL DEFAULT '',
        config_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, resource_id, worker_instance_key)
      );

      CREATE TABLE IF NOT EXISTS worker_build_id_compatibility (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        sets_json TEXT NOT NULL DEFAULT '[]',
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue)
      );

      CREATE TABLE IF NOT EXISTS worker_versioning_rules (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        assignment_rules_json TEXT NOT NULL DEFAULT '[]',
        compatible_redirect_rules_json TEXT NOT NULL DEFAULT '[]',
        conflict_version INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue)
      );

      CREATE TABLE IF NOT EXISTS worker_versioning_projection_outbox (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        revision INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        available_at INTEGER NOT NULL,
        lease_until INTEGER,
        attempts INTEGER NOT NULL DEFAULT 0,
        sent_revision INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        PRIMARY KEY (namespace_id, task_queue)
      );
      CREATE INDEX IF NOT EXISTS worker_versioning_projection_outbox_due
        ON worker_versioning_projection_outbox(sent_revision, available_at, lease_until);
      CREATE INDEX IF NOT EXISTS worker_versioning_projection_outbox_pending
        ON worker_versioning_projection_outbox(available_at, namespace_id, task_queue)
        WHERE sent_revision < revision;

      CREATE TABLE IF NOT EXISTS worker_build_id_pollers (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        task_queue TEXT NOT NULL,
        build_id TEXT NOT NULL,
        task_queue_type INTEGER NOT NULL,
        identity TEXT NOT NULL DEFAULT '',
        worker_instance_key TEXT NOT NULL,
        last_poll_time INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, task_queue, build_id, task_queue_type, worker_instance_key)
      );
      CREATE INDEX IF NOT EXISTS worker_build_id_pollers_lookup
        ON worker_build_id_pollers(namespace_id, build_id, task_queue, last_poll_time DESC);

      CREATE TABLE IF NOT EXISTS workflow_rules (
        namespace_id TEXT NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
        rule_id TEXT NOT NULL,
        rule_data BLOB NOT NULL,
        create_request_id TEXT NOT NULL DEFAULT '',
        scan_job_id TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL,
        expiration_time INTEGER,
        PRIMARY KEY (namespace_id, rule_id)
      );
      CREATE UNIQUE INDEX IF NOT EXISTS workflow_rule_create_request
        ON workflow_rules(namespace_id, create_request_id) WHERE create_request_id <> '';

      CREATE TABLE IF NOT EXISTS workflow_rule_applications (
        namespace_id TEXT NOT NULL,
        rule_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        scheduled_event_id INTEGER NOT NULL,
        applied_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, rule_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY (namespace_id, rule_id)
          REFERENCES workflow_rules(namespace_id, rule_id) ON DELETE CASCADE,
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS activity_execution_options (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        options_data BLOB NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS scheduled_activity_options (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        scheduled_event_id INTEGER NOT NULL,
        options_data BLOB NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, scheduled_event_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS activity_execution_requests (
        namespace_id TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        request_type TEXT NOT NULL,
        request_id TEXT NOT NULL,
        request_data BLOB,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, workflow_id, run_id, request_type, request_id),
        FOREIGN KEY (namespace_id, workflow_id, run_id)
          REFERENCES workflow_executions(namespace_id, workflow_id, run_id) ON DELETE CASCADE
      );
    `);
    const workerHeartbeatColumns = this.host.db.prepare('PRAGMA table_info(worker_heartbeats)').all() as Array<{ name: string }>;
    if (!workerHeartbeatColumns.some(column => column.name === 'system_worker')) {
      this.host.db.exec('ALTER TABLE worker_heartbeats ADD COLUMN system_worker INTEGER');
    }
    const workerHeartbeatGroupColumns = this.host.db.prepare('PRAGMA table_info(worker_heartbeat_groups)').all() as Array<{ name: string }>;
    if (!workerHeartbeatGroupColumns.some(column => column.name === 'expiry_scan_at')) {
      this.host.db.exec('ALTER TABLE worker_heartbeat_groups ADD COLUMN expiry_scan_at INTEGER');
    }
    this.host.db.exec(`CREATE TABLE IF NOT EXISTS temporal_sqlite_migrations (
      migration_id TEXT PRIMARY KEY,
      completed_at INTEGER NOT NULL
    )`);
    const workerHeartbeatMigrationId = 'worker-heartbeat-group-expiry-scan-v1';
    if (!this.host.db.prepare('SELECT 1 FROM temporal_sqlite_migrations WHERE migration_id = ?')
      .get(workerHeartbeatMigrationId)) {
      this.host.db.transaction(() => {
        if (this.host.db.prepare('SELECT 1 FROM temporal_sqlite_migrations WHERE migration_id = ?')
          .get(workerHeartbeatMigrationId)) return;
        const workerHeartbeatGroups = this.host.db.prepare(`SELECT * FROM worker_heartbeat_groups
          WHERE expiry_scan_at IS NULL AND lease_expires_at IS NOT NULL OR state = 'expiring'`)
          .all() as WorkerHeartbeatGroupRow[];
        const updateWorkerHeartbeatGroupExpiryScan = this.host.db.prepare(`UPDATE worker_heartbeat_groups
          SET expiry_scan_at = ?, group_data = ? WHERE namespace_id = ? AND worker_grouping_key = ?`);
        for (const row of workerHeartbeatGroups) {
          let group: WorkerHeartbeatGroupRecord;
          try {
            group = JSON.parse(row.group_data) as WorkerHeartbeatGroupRecord;
          } catch (error) {
            throw new TypeError('Worker heartbeat group contains invalid JSON', { cause: error });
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
            group.expiryScanAt === normalizedGroup.expiryScanAt && row.expiry_scan_at === normalizedGroup.expiryScanAt) continue;
          updateWorkerHeartbeatGroupExpiryScan.run(
            normalizedGroup.expiryScanAt, JSON.stringify(normalizedGroup), row.namespace_id, row.worker_grouping_key,
          );
        }
        this.host.db.prepare('INSERT INTO temporal_sqlite_migrations(migration_id, completed_at) VALUES (?, ?)')
          .run(workerHeartbeatMigrationId, Date.now());
      }).immediate();
    }
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS worker_heartbeat_groups_expiry_scan
      ON worker_heartbeat_groups(expiry_scan_at, namespace_id, worker_grouping_key)
      WHERE state IN ('active', 'expiring') AND expiry_scan_at IS NOT NULL`);
    const workflowRuleColumns = this.host.db.prepare('PRAGMA table_info(workflow_rules)').all() as Array<{ name: string }>;
    if (!workflowRuleColumns.some(column => column.name === 'expiration_time')) {
      this.host.db.exec('ALTER TABLE workflow_rules ADD COLUMN expiration_time INTEGER');
    }
    const chasmVisibilityColumns = this.host.db.prepare('PRAGMA table_info(chasm_execution_visibility)').all() as Array<{ name: string }>;
    if (!chasmVisibilityColumns.some(column => column.name === 'search_attribute_types_json')) {
      this.host.db.exec(`ALTER TABLE chasm_execution_visibility
        ADD COLUMN search_attribute_types_json TEXT NOT NULL DEFAULT '{}'`);
    }
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS workflow_rule_expiration_due
      ON workflow_rules(expiration_time, namespace_id, rule_id)
      WHERE expiration_time IS NOT NULL AND expiration_time > 0`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS workflow_rule_list_order
      ON workflow_rules(namespace_id, created_at, rule_id)`);
    const historyTaskColumns = this.host.db.prepare('PRAGMA table_info(tasks)').all() as Array<{ name: string }>;
    if (!historyTaskColumns.some(column => column.name === 'temporal_task_id')) {
      this.host.db.exec('ALTER TABLE tasks ADD COLUMN temporal_task_id INTEGER');
    }
    this.host.db.exec(`CREATE TABLE IF NOT EXISTS temporal_history_task_id_sequence (
      singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
      current_id INTEGER NOT NULL
    )`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_missing_temporal_task_id
      ON tasks(created_at, id) WHERE temporal_task_id IS NULL`);
    const initializeHistoryTaskIds = this.host.db.transaction(() => {
      this.host.db.prepare(`INSERT OR IGNORE INTO temporal_history_task_id_sequence(singleton_id, current_id)
        VALUES (1, 0)`).run();
      const maximum = this.host.db.prepare('SELECT COALESCE(MAX(temporal_task_id), 0) AS task_id FROM tasks')
        .get() as { task_id: number };
      this.host.db.prepare(`UPDATE temporal_history_task_id_sequence SET current_id = MAX(current_id, ?)
        WHERE singleton_id = 1`).run(maximum.task_id);
      const missing = this.host.db.prepare(`SELECT id FROM tasks WHERE temporal_task_id IS NULL
        ORDER BY created_at, id`).all() as Array<{ id: string }>;
      const next = this.host.db.prepare(`UPDATE temporal_history_task_id_sequence SET current_id = current_id + 1
        WHERE singleton_id = 1 RETURNING current_id`);
      const update = this.host.db.prepare('UPDATE tasks SET temporal_task_id = ? WHERE id = ? AND temporal_task_id IS NULL');
      for (const task of missing) {
        const result = next.get() as { current_id: number } | undefined;
        if (!result || !Number.isSafeInteger(result.current_id) || result.current_id < 1) {
          throw new Error('Unable to allocate a safe Temporal task ID');
        }
        update.run(result.current_id, task.id);
      }
    });
    initializeHistoryTaskIds.immediate();
    this.host.db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS tasks_temporal_task_id
      ON tasks(temporal_task_id) WHERE temporal_task_id IS NOT NULL;
      CREATE INDEX IF NOT EXISTS tasks_history_task_range
        ON tasks(history_shard_id, task_kind, temporal_task_id);
      CREATE INDEX IF NOT EXISTS tasks_timer_range
        ON tasks(history_shard_id, task_kind, available_at, temporal_task_id);`);
    const initializeHistoryConfig = this.host.db.transaction(() => {
      this.host.db.prepare(`INSERT OR IGNORE INTO history_cluster_config(singleton_id, number_of_shards, hash_algorithm)
        VALUES (1, ?, ?)`).run(this.host.historyShardCount, HISTORY_SHARD_HASH_ALGORITHM);
      const stored = this.host.db.prepare(`SELECT number_of_shards, hash_algorithm FROM history_cluster_config
        WHERE singleton_id = 1`).get() as { number_of_shards: number; hash_algorithm: string } | undefined;
      if (!stored || stored.number_of_shards !== this.host.historyShardCount ||
        stored.hash_algorithm !== HISTORY_SHARD_HASH_ALGORITHM) {
        throw new Error(`History shard configuration mismatch: database uses ${stored?.number_of_shards ?? 'unknown'} shards with ${stored?.hash_algorithm ?? 'unknown'}, process requested ${this.host.historyShardCount} shards with ${HISTORY_SHARD_HASH_ALGORITHM}`);
      }
    });
    initializeHistoryConfig.immediate();
    this.host.refreshHistoryShardLeases();
    this.host.historyShardLeaseTimer = setInterval(() => this.host.refreshHistoryShardLeases(),
      leaseRefreshIntervalMs(this.host.historyShardLeaseMs));
    this.host.historyShardLeaseTimer.unref();
    const taskQueueMetricEventColumns = this.host.db.prepare('PRAGMA table_info(task_queue_metric_events)').all() as Array<{ name: string }>;
    if (!taskQueueMetricEventColumns.some(column => column.name === 'task_id')) {
      this.host.db.exec('ALTER TABLE task_queue_metric_events ADD COLUMN task_id TEXT');
    }
    const replicationOutboxColumns = this.host.db.prepare('PRAGMA table_info(replication_outbox)').all() as Array<{ name: string }>;
    if (!replicationOutboxColumns.some(column => column.name === 'snapshot_sequence')) {
      this.host.db.exec('ALTER TABLE replication_outbox ADD COLUMN snapshot_sequence INTEGER NOT NULL DEFAULT 1');
    }
    const replicationSequenceMigrationId = 'replication-outbox-sequences-v1';
    if (!this.host.db.prepare('SELECT 1 FROM temporal_sqlite_migrations WHERE migration_id = ?')
      .get(replicationSequenceMigrationId)) {
      this.host.db.transaction(() => {
        if (this.host.db.prepare('SELECT 1 FROM temporal_sqlite_migrations WHERE migration_id = ?')
          .get(replicationSequenceMigrationId)) return;
        this.host.db.exec(`INSERT OR IGNORE INTO replication_outbox_sequences(
          peer_cluster_name, namespace_id, workflow_id, run_id, sequence
        ) SELECT peer_cluster_name, namespace_id, workflow_id, run_id, snapshot_sequence FROM replication_outbox`);
        this.host.db.prepare('INSERT INTO temporal_sqlite_migrations(migration_id, completed_at) VALUES (?, ?)')
          .run(replicationSequenceMigrationId, Date.now());
      }).immediate();
    }
    const namespaceColumns = this.host.db.prepare('PRAGMA table_info(namespaces)').all() as Array<{ name: string }>;
    if (!namespaceColumns.some(column => column.name === 'active_cluster_name')) {
      this.host.db.exec(`ALTER TABLE namespaces ADD COLUMN active_cluster_name TEXT NOT NULL DEFAULT ${clusterNameSql}`);
      this.host.db.prepare('UPDATE namespaces SET active_cluster_name = ?').run(this.host.localClusterName);
    }
    if (!namespaceColumns.some(column => column.name === 'clusters_json')) {
      this.host.db.exec(`ALTER TABLE namespaces ADD COLUMN clusters_json TEXT NOT NULL DEFAULT ${localClustersJson}`);
      this.host.db.prepare('UPDATE namespaces SET clusters_json = ?').run(JSON.stringify([{ clusterName: this.host.localClusterName }]));
    }
    if (!namespaceColumns.some(column => column.name === 'failover_version')) {
      this.host.db.exec(`ALTER TABLE namespaces ADD COLUMN failover_version INTEGER NOT NULL DEFAULT ${this.host.initialFailoverVersion}`);
      this.host.db.prepare('UPDATE namespaces SET failover_version = ?').run(this.host.initialFailoverVersion);
    }
    if (!namespaceColumns.some(column => column.name === 'failover_history_json')) {
      this.host.db.exec("ALTER TABLE namespaces ADD COLUMN failover_history_json TEXT NOT NULL DEFAULT '[]'");
    }
    if (!namespaceColumns.some(column => column.name === 'is_global_namespace')) {
      this.host.db.exec('ALTER TABLE namespaces ADD COLUMN is_global_namespace INTEGER NOT NULL DEFAULT 0');
    }
    if (!namespaceColumns.some(column => column.name === 'config_version')) {
      this.host.db.exec('ALTER TABLE namespaces ADD COLUMN config_version INTEGER NOT NULL DEFAULT 1');
    }
    if (!namespaceColumns.some(column => column.name === 'history_archival_state')) {
      this.host.db.exec('ALTER TABLE namespaces ADD COLUMN history_archival_state INTEGER NOT NULL DEFAULT 0');
    }
    if (!namespaceColumns.some(column => column.name === 'history_archival_uri')) {
      this.host.db.exec("ALTER TABLE namespaces ADD COLUMN history_archival_uri TEXT NOT NULL DEFAULT ''");
    }
    if (!namespaceColumns.some(column => column.name === 'visibility_archival_state')) {
      this.host.db.exec('ALTER TABLE namespaces ADD COLUMN visibility_archival_state INTEGER NOT NULL DEFAULT 0');
    }
    if (!namespaceColumns.some(column => column.name === 'visibility_archival_uri')) {
      this.host.db.exec("ALTER TABLE namespaces ADD COLUMN visibility_archival_uri TEXT NOT NULL DEFAULT ''");
    }
    if (!namespaceColumns.some(column => column.name === 'bad_binaries_json')) {
      this.host.db.exec("ALTER TABLE namespaces ADD COLUMN bad_binaries_json TEXT NOT NULL DEFAULT '{}'");
    }
    if (!namespaceColumns.some(column => column.name === 'custom_search_attribute_aliases_json')) {
      this.host.db.exec("ALTER TABLE namespaces ADD COLUMN custom_search_attribute_aliases_json TEXT NOT NULL DEFAULT '{}'");
    }
    const remoteClusterColumns = this.host.db.prepare('PRAGMA table_info(remote_clusters)').all() as Array<{ name: string }>;
    if (!remoteClusterColumns.some(column => column.name === 'initial_failover_version')) {
      this.host.db.exec('ALTER TABLE remote_clusters ADD COLUMN initial_failover_version INTEGER NOT NULL DEFAULT 0');
    }
    if (!remoteClusterColumns.some(column => column.name === 'failover_version_increment')) {
      this.host.db.exec('ALTER TABLE remote_clusters ADD COLUMN failover_version_increment INTEGER NOT NULL DEFAULT 1');
    }
    if (!remoteClusterColumns.some(column => column.name === 'history_shard_count')) {
      this.host.db.exec('ALTER TABLE remote_clusters ADD COLUMN history_shard_count INTEGER NOT NULL DEFAULT 0');
    }
    if (!remoteClusterColumns.some(column => column.name === 'admin_address')) {
      this.host.db.exec("ALTER TABLE remote_clusters ADD COLUMN admin_address TEXT NOT NULL DEFAULT ''");
    }
    this.host.db.exec('CREATE TABLE IF NOT EXISTS namespace_lifecycle (namespace_id TEXT PRIMARY KEY REFERENCES namespaces(id) ON DELETE CASCADE, delete_after INTEGER, delete_delay_ms INTEGER NOT NULL DEFAULT 0, resources_deleted INTEGER NOT NULL DEFAULT 0, restore_data_json TEXT)');
    const namespaceLifecycleColumns = this.host.db.prepare('PRAGMA table_info(namespace_lifecycle)').all() as Array<{ name: string }>;
    if (!namespaceLifecycleColumns.some(column => column.name === 'delete_delay_ms')) this.host.db.exec('ALTER TABLE namespace_lifecycle ADD COLUMN delete_delay_ms INTEGER NOT NULL DEFAULT 0');
    if (!namespaceLifecycleColumns.some(column => column.name === 'resources_deleted')) this.host.db.exec('ALTER TABLE namespace_lifecycle ADD COLUMN resources_deleted INTEGER NOT NULL DEFAULT 0');
    this.host.db.exec('INSERT OR IGNORE INTO namespace_lifecycle(namespace_id) SELECT id FROM namespaces');
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS namespace_lifecycle_pending
      ON namespace_lifecycle(namespace_id) WHERE resources_deleted = 0`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS namespace_lifecycle_due
      ON namespace_lifecycle(delete_after, namespace_id)
      WHERE resources_deleted = 1 AND delete_after IS NOT NULL`);
    const workflowExecutionColumns = this.host.db.prepare('PRAGMA table_info(workflow_executions)').all() as Array<{ name: string }>;
    const workflowHistorySizeNeedsBackfill = !workflowExecutionColumns.some(column => column.name === 'history_size_bytes');
    if (!workflowExecutionColumns.some(column => column.name === 'history_shard_id')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN history_shard_id INTEGER NOT NULL DEFAULT 0');
    }
    if (workflowHistorySizeNeedsBackfill) this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN history_size_bytes INTEGER NOT NULL DEFAULT 0');
    if (!workflowExecutionColumns.some(column => column.name === 'state_transition_count')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN state_transition_count INTEGER');
    }
    if (!workflowExecutionColumns.some(column => column.name === 'reported_problems_json')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN reported_problems_json TEXT');
    }
    if (!workflowExecutionColumns.some(column => column.name === 'workflow_task_attempts_since_last_success')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN workflow_task_attempts_since_last_success INTEGER NOT NULL DEFAULT 0');
    }
    if (!workflowExecutionColumns.some(column => column.name === 'workflow_task_heartbeat_started_at')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN workflow_task_heartbeat_started_at INTEGER');
    }
    if (!workflowExecutionColumns.some(column => column.name === 'versioning_revision_number')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN versioning_revision_number INTEGER NOT NULL DEFAULT 0');
    }
    if (!workflowExecutionColumns.some(column => column.name === 'versioning_transition_active')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN versioning_transition_active INTEGER NOT NULL DEFAULT 0');
    }
    if (!workflowExecutionColumns.some(column => column.name === 'versioning_transition_target_json')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN versioning_transition_target_json TEXT');
    }
  if (!workflowExecutionColumns.some(column => column.name === 'transient_workflow_task_json')) {
    this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN transient_workflow_task_json TEXT');
  }
    if (!workflowExecutionColumns.some(column => column.name === 'execution_time')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN execution_time INTEGER NOT NULL DEFAULT 0');
    }
    if (!workflowExecutionColumns.some(column => column.name === 'sticky_task_queue')) this.host.db.exec("ALTER TABLE workflow_executions ADD COLUMN sticky_task_queue TEXT NOT NULL DEFAULT ''");
    if (!workflowExecutionColumns.some(column => column.name === 'sticky_schedule_to_start_timeout_ms')) this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN sticky_schedule_to_start_timeout_ms INTEGER NOT NULL DEFAULT 0');
    const workflowPriorityNeedsBackfill = ['priority_key', 'fairness_key', 'fairness_weight']
      .some(name => !workflowExecutionColumns.some(column => column.name === name));
    if (!workflowExecutionColumns.some(column => column.name === 'priority_key')) this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN priority_key INTEGER NOT NULL DEFAULT 3');
    if (!workflowExecutionColumns.some(column => column.name === 'fairness_key')) this.host.db.exec("ALTER TABLE workflow_executions ADD COLUMN fairness_key TEXT NOT NULL DEFAULT ''");
    if (!workflowExecutionColumns.some(column => column.name === 'fairness_weight')) this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN fairness_weight REAL NOT NULL DEFAULT 1.0');
    const archivedWorkflowExecutionColumns = this.host.db.prepare('PRAGMA table_info(archived_workflow_executions)').all() as Array<{ name: string }>;
    const archivedHistorySizeNeedsBackfill = !archivedWorkflowExecutionColumns.some(column => column.name === 'history_size_bytes');
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'history_shard_id')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN history_shard_id INTEGER NOT NULL DEFAULT 0');
    }
    if (archivedHistorySizeNeedsBackfill) this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN history_size_bytes INTEGER NOT NULL DEFAULT 0');
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'state_transition_count')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN state_transition_count INTEGER');
    }
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'reported_problems_json')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN reported_problems_json TEXT');
    }
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'workflow_task_attempts_since_last_success')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN workflow_task_attempts_since_last_success INTEGER NOT NULL DEFAULT 0');
    }
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'versioning_revision_number')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN versioning_revision_number INTEGER NOT NULL DEFAULT 0');
    }
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'versioning_transition_active')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN versioning_transition_active INTEGER NOT NULL DEFAULT 0');
    }
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'versioning_transition_target_json')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN versioning_transition_target_json TEXT');
    }
    if (!archivedWorkflowExecutionColumns.some(column => column.name === 'execution_time')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN execution_time INTEGER NOT NULL DEFAULT 0');
    }
    if (workflowHistorySizeNeedsBackfill) this.host.db.exec(`UPDATE workflow_executions
      SET history_size_bytes = COALESCE((SELECT SUM(length(event_data)) FROM workflow_events
        WHERE workflow_events.namespace_id = workflow_executions.namespace_id
          AND workflow_events.workflow_id = workflow_executions.workflow_id
          AND workflow_events.run_id = workflow_executions.run_id), 0)`);
    if (archivedHistorySizeNeedsBackfill) this.host.db.exec(`UPDATE archived_workflow_executions
      SET history_size_bytes = COALESCE((SELECT SUM(length(event_data)) FROM archived_workflow_events
        WHERE archived_workflow_events.namespace_id = archived_workflow_executions.namespace_id
          AND archived_workflow_events.workflow_id = archived_workflow_executions.workflow_id
          AND archived_workflow_events.run_id = archived_workflow_executions.run_id), 0)`);
    const backfillHistoryShards = this.host.db.transaction(() => {
      const updateWorkflow = this.host.db.prepare(`UPDATE workflow_executions SET history_shard_id = ?
        WHERE namespace_id = ? AND workflow_id = ? AND history_shard_id = 0`);
      const workflows = this.host.db.prepare(`SELECT namespace_id, workflow_id FROM workflow_executions
        WHERE history_shard_id = 0`).all() as Array<{ namespace_id: string; workflow_id: string }>;
      for (const workflow of workflows) {
        updateWorkflow.run(workflowHistoryShardId(workflow.namespace_id, workflow.workflow_id, this.host.historyShardCount),
          workflow.namespace_id, workflow.workflow_id);
      }
      const updateArchived = this.host.db.prepare(`UPDATE archived_workflow_executions SET history_shard_id = ?
        WHERE namespace_id = ? AND workflow_id = ? AND history_shard_id = 0`);
      const archived = this.host.db.prepare(`SELECT namespace_id, workflow_id FROM archived_workflow_executions
        WHERE history_shard_id = 0`).all() as Array<{ namespace_id: string; workflow_id: string }>;
      for (const workflow of archived) {
        updateArchived.run(workflowHistoryShardId(workflow.namespace_id, workflow.workflow_id, this.host.historyShardCount),
          workflow.namespace_id, workflow.workflow_id);
      }
    });
    backfillHistoryShards.immediate();
    const workflowColumns = this.host.db.prepare('PRAGMA table_info(workflow_executions)').all() as Array<{ name: string }>;
    if (!workflowColumns.some(column => column.name === 'versioning_behavior')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN versioning_behavior INTEGER NOT NULL DEFAULT 0');
    }
    if (!workflowColumns.some(column => column.name === 'start_failover_version')) {
      this.host.db.exec('ALTER TABLE workflow_executions ADD COLUMN start_failover_version INTEGER');
    }
    const archivedWorkflowColumns = this.host.db.prepare('PRAGMA table_info(archived_workflow_executions)').all() as Array<{ name: string }>;
    if (!archivedWorkflowColumns.some(column => column.name === 'start_failover_version')) {
      this.host.db.exec('ALTER TABLE archived_workflow_executions ADD COLUMN start_failover_version INTEGER');
    }
    const taskVersionColumns = this.host.db.prepare('PRAGMA table_info(tasks)').all() as Array<{ name: string }>;
    if (!taskVersionColumns.some(column => column.name === 'task_version')) {
      this.host.db.exec('ALTER TABLE tasks ADD COLUMN task_version INTEGER');
    }
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS workflow_executions_sticky_task_queue
      ON workflow_executions(namespace_id, task_queue)
      WHERE sticky_task_queue <> ''`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS workflow_executions_sticky_task_queue_page
      ON workflow_executions(namespace_id, task_queue, workflow_id, run_id)
      WHERE sticky_task_queue <> ''`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS workflow_executions_history_shard
      ON workflow_executions(history_shard_id, namespace_id, workflow_id)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_history_shard
      ON archived_workflow_executions(history_shard_id, namespace_id, workflow_id)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS workflow_executions_history_size
      ON workflow_executions(namespace_id, history_size_bytes)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS workflow_executions_state_transition_count
      ON workflow_executions(namespace_id, state_transition_count)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_history_size
      ON archived_workflow_executions(namespace_id, history_size_bytes)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS archived_workflow_executions_state_transition_count
      ON archived_workflow_executions(namespace_id, state_transition_count)`);
    if (workflowPriorityNeedsBackfill) {
      const executions = this.host.db.prepare(`SELECT execution.namespace_id, execution.workflow_id, execution.run_id, event.event_data
        FROM workflow_executions AS execution LEFT JOIN workflow_events AS event
          ON event.namespace_id = execution.namespace_id AND event.workflow_id = execution.workflow_id
          AND event.run_id = execution.run_id AND event.event_id = 1`).all() as Array<{
            namespace_id: string;
            workflow_id: string;
            run_id: string;
            event_data: Buffer | null;
          }>;
      const updatePriority = this.host.db.prepare(`UPDATE workflow_executions
        SET priority_key = ?, fairness_key = ?, fairness_weight = ?
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`);
      for (const execution of executions) {
        const started = execution.event_data
          ? eventAttributes(execution.event_data, 'workflowExecutionStartedEventAttributes') : undefined;
        const priority = workflowPriorityValues(started?.priority as Record<string, unknown> | undefined);
        updatePriority.run(priority.priorityKey, priority.fairnessKey, priority.fairnessWeight,
          execution.namespace_id, execution.workflow_id, execution.run_id);
      }
    }
    const scheduleColumns = this.host.db.prepare('PRAGMA table_info(schedules)').all() as Array<{ name: string }>;
    if (!scheduleColumns.some(column => column.name === 'paused')) {
      this.host.db.exec('ALTER TABLE schedules ADD COLUMN paused INTEGER');
    }
    const loadUnindexedSchedules = this.host.db.prepare(`SELECT namespace_id, schedule_id, schedule_data
      FROM schedules WHERE paused IS NULL ORDER BY namespace_id, schedule_id LIMIT 500`);
    const updateSchedulePaused = this.host.db.prepare(`UPDATE schedules SET paused = ?
      WHERE namespace_id = ? AND schedule_id = ? AND paused IS NULL`);
    for (;;) {
      const unindexedSchedules = loadUnindexedSchedules.all() as Array<{
        namespace_id: string;
        schedule_id: string;
        schedule_data: Buffer;
      }>;
      if (unindexedSchedules.length === 0) break;
      for (const schedule of unindexedSchedules) {
        updateSchedulePaused.run(scheduleIsPaused(schedule.schedule_data) ? 1 : 0, schedule.namespace_id, schedule.schedule_id);
      }
    }
    this.host.db.exec('CREATE INDEX IF NOT EXISTS schedules_by_paused ON schedules(namespace_id, paused, schedule_id)');
    if (!scheduleColumns.some(column => column.name === 'buffered_time')) this.host.db.exec('ALTER TABLE schedules ADD COLUMN buffered_time INTEGER');
    if (!scheduleColumns.some(column => column.name === 'buffered_scheduled_time')) this.host.db.exec('ALTER TABLE schedules ADD COLUMN buffered_scheduled_time INTEGER');
    if (!scheduleColumns.some(column => column.name === 'next_scheduled_action_time')) this.host.db.exec('ALTER TABLE schedules ADD COLUMN next_scheduled_action_time INTEGER');
    if (!scheduleColumns.some(column => column.name === 'manual_actions_data')) this.host.db.exec("ALTER TABLE schedules ADD COLUMN manual_actions_data TEXT NOT NULL DEFAULT '{}'");
    const taskColumns = this.host.db.prepare('PRAGMA table_info(tasks)').all() as Array<{ name: string }>;
    if (!taskColumns.some(column => column.name === 'history_shard_id')) {
      this.host.db.exec('ALTER TABLE tasks ADD COLUMN history_shard_id INTEGER NOT NULL DEFAULT 0');
    }
    if (!taskColumns.some(column => column.name === 'start_request_id')) this.host.db.exec("ALTER TABLE tasks ADD COLUMN start_request_id TEXT NOT NULL DEFAULT ''");
    if (!taskColumns.some(column => column.name === 'transient_history_json')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN transient_history_json TEXT');
    if (!taskColumns.some(column => column.name === 'trigger_attempt')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN trigger_attempt INTEGER');
    if (!taskColumns.some(column => column.name === 'versioning_revision_number')) {
      this.host.db.exec('ALTER TABLE tasks ADD COLUMN versioning_revision_number INTEGER NOT NULL DEFAULT 0');
    }
    if (!taskColumns.some(column => column.name === 'poll_namespace_id')) {
      this.host.db.exec("ALTER TABLE tasks ADD COLUMN poll_namespace_id TEXT NOT NULL DEFAULT ''");
      this.host.db.exec('UPDATE tasks SET poll_namespace_id = namespace_id WHERE poll_namespace_id = \'\'');
    }
    if (!taskColumns.some(column => column.name === 'query_id')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN query_id TEXT');
    if (!taskColumns.some(column => column.name === 'reset_attempt')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN reset_attempt INTEGER NOT NULL DEFAULT 0');
    const schedulingMetadataNeedsBackfill = ['priority_key', 'fairness_key', 'fairness_weight']
      .some(name => !taskColumns.some(column => column.name === name));
    if (!taskColumns.some(column => column.name === 'priority_key')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN priority_key INTEGER NOT NULL DEFAULT 3');
    if (!taskColumns.some(column => column.name === 'fairness_key')) this.host.db.exec("ALTER TABLE tasks ADD COLUMN fairness_key TEXT NOT NULL DEFAULT ''");
    if (!taskColumns.some(column => column.name === 'fairness_weight')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN fairness_weight REAL NOT NULL DEFAULT 1.0');
    this.host.db.exec(`UPDATE tasks SET history_shard_id = (
      SELECT execution.history_shard_id FROM workflow_executions AS execution
      WHERE execution.namespace_id = tasks.namespace_id AND execution.workflow_id = tasks.workflow_id
        AND execution.run_id = tasks.run_id
    ) WHERE history_shard_id = 0`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_history_shard
      ON tasks(history_shard_id, task_kind, state, available_at, created_at)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_scheduled_event_lookup
      ON tasks(namespace_id, workflow_id, run_id, task_kind, scheduled_event_id, state, created_at)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_timer_due
      ON tasks(available_at) WHERE task_kind = 'timer' AND state = 'queued'`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_timer_expired_lease
      ON tasks(lease_until) WHERE task_kind = 'timer' AND state = 'leased'`);
    const expectedTaskPollColumns = [
      'poll_namespace_id', 'task_queue', 'task_kind', 'state', 'available_at', 'created_at',
    ];
    const taskIndexes = this.host.db.prepare('PRAGMA index_list(tasks)').all() as Array<{
      name: string;
      unique: number;
      partial: number;
    }>;
    const taskPollIndex = taskIndexes.find(index => index.name === 'tasks_poll');
    const taskPollKeyColumns = taskPollIndex
      ? this.host.db.prepare('PRAGMA index_xinfo(tasks_poll)').all() as Array<{
        name: string | null;
        desc: number;
        coll: string;
        key: number;
      }>
      : [];
    const taskPollIndexMatches = taskPollIndex !== undefined && taskPollIndex.unique === 0 &&
      taskPollIndex.partial === 0 && taskPollKeyColumns.filter(column => column.key === 1).every((column, index) =>
        column.name === expectedTaskPollColumns[index] && column.desc === 0 && column.coll === 'BINARY') &&
      taskPollKeyColumns.filter(column => column.key === 1).length === expectedTaskPollColumns.length;
    if (!taskPollIndexMatches) {
      this.host.db.exec('DROP INDEX IF EXISTS tasks_poll');
      this.host.db.exec(`CREATE INDEX tasks_poll
        ON tasks(poll_namespace_id, task_queue, task_kind, state, available_at, created_at)`);
    }
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_queue_leases
      ON tasks(poll_namespace_id, task_queue, task_kind, state, lease_until)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_worker_command_leases
      ON tasks(poll_namespace_id, lease_until)
      WHERE task_kind = 'worker-command' AND state = 'leased'`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_worker_command_poll
      ON tasks(poll_namespace_id, created_at, available_at, namespace_id, id)
      WHERE task_kind = 'worker-command' AND state = 'queued'`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_fair_dispatch
      ON tasks(poll_namespace_id, task_queue, task_kind, state, available_at, priority_key, fairness_key, created_at, id)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_task_queue_admin
      ON tasks(poll_namespace_id, task_queue, task_kind, state, priority_key, temporal_task_id)`);
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS tasks_queued_task_queue_id
      ON tasks(poll_namespace_id, task_queue, task_kind, temporal_task_id)
      WHERE state = 'queued' AND temporal_task_id IS NOT NULL`);
    if (schedulingMetadataNeedsBackfill) {
      const pendingTasks = this.host.db.prepare(`SELECT * FROM tasks
        WHERE state IN ('queued', 'leased') AND task_kind IN
          ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-external')`).all() as TaskRow[];
      const updateScheduling = this.host.db.prepare(`UPDATE tasks
        SET priority_key = ?, fairness_key = ?, fairness_weight = ? WHERE id = ?`);
      for (const task of pendingTasks) {
        const scheduling = this.host.taskSchedulingMetadata({
          namespaceId: task.namespace_id,
          workflowId: task.workflow_id,
          runId: task.run_id,
          kind: task.task_kind,
          taskQueue: task.task_queue,
          scheduledEventId: task.scheduled_event_id,
        }, false);
        updateScheduling.run(scheduling.priorityKey, scheduling.fairnessKey, scheduling.fairnessWeight, task.id);
      }
    }
    this.runArchivedWorkflowBackfill();
    this.backfillWorkflowHistoryBatches();
    this.backfillWorkflowExecutionTimes();
    const heartbeatColumns = this.host.db.prepare('PRAGMA table_info(activity_heartbeats)').all() as Array<{ name: string }>;
    if (!heartbeatColumns.some(column => column.name === 'heartbeat_count')) this.host.db.exec('ALTER TABLE activity_heartbeats ADD COLUMN heartbeat_count INTEGER NOT NULL DEFAULT 1');
    const activityRequestColumns = this.host.db.prepare('PRAGMA table_info(activity_execution_requests)').all() as Array<{ name: string }>;
    if (!activityRequestColumns.some(column => column.name === 'request_data')) this.host.db.exec('ALTER TABLE activity_execution_requests ADD COLUMN request_data BLOB');
    const activityPauseColumns = this.host.db.prepare('PRAGMA table_info(activity_pause_states)').all() as Array<{ name: string }>;
    if (!activityPauseColumns.some(column => column.name === 'reset_attempts')) this.host.db.exec('ALTER TABLE activity_pause_states ADD COLUMN reset_attempts INTEGER NOT NULL DEFAULT 0');
    const taskQueuePollerColumns = this.host.db.prepare('PRAGMA table_info(task_queue_pollers)').all() as Array<{ name: string }>;
    if (!taskQueuePollerColumns.some(column => column.name === 'target_pollers')) {
      this.host.db.exec('ALTER TABLE task_queue_pollers ADD COLUMN target_pollers INTEGER NOT NULL DEFAULT 0');
    }
    const callbackTaskColumns = this.host.db.prepare('PRAGMA table_info(tasks)').all() as Array<{ name: string }>;
    if (!callbackTaskColumns.some(column => column.name === 'callback_delivery_id')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN callback_delivery_id TEXT');
    if (!callbackTaskColumns.some(column => column.name === 'callback_delivery_attempt')) this.host.db.exec('ALTER TABLE tasks ADD COLUMN callback_delivery_attempt INTEGER');
    if (!callbackTaskColumns.some(column => column.name === 'worker_command_task_token')) {
      this.host.db.exec('ALTER TABLE tasks ADD COLUMN worker_command_task_token TEXT');
    }
    this.host.db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS tasks_callback_delivery_attempt
      ON tasks(callback_delivery_id, callback_delivery_attempt) WHERE callback_delivery_id IS NOT NULL`);

    const callbackDeliveryColumns = this.host.db.prepare('PRAGMA table_info(callback_deliveries)').all() as Array<{ name: string }>;
    if (!callbackDeliveryColumns.some(column => column.name === 'update_id')) {
      this.host.db.exec('ALTER TABLE callback_deliveries ADD COLUMN update_id TEXT');
    }
    this.host.db.exec(`CREATE INDEX IF NOT EXISTS callback_deliveries_update_id
      ON callback_deliveries(namespace_id, workflow_id, run_id, update_id, state)`);

    this.backfillWorkflowTimeSkippingIndex();
    this.backfillCallbackDeliveries();
    this.backfillWorkflowSearchAttributeValues();
    this.backfillRootWorkflowSearchAttributes();
    if (matchingTaskOutboxMode === 'enabled') this.initializeMatchingTaskOutbox();
    else if (matchingTaskOutboxMode === 'disabled') this.disableMatchingTaskOutbox();
    this.host.initializeWorkerVersioningProjectionOutbox();
    if (this.host.workflowVisibilityOutboxEnabled) this.host.initializeWorkflowVisibilityProjectionOutbox();
  }

  private initializeMatchingTaskOutbox(): void {
    const initialize = this.host.db.transaction(() => this.host.db.exec(`
      CREATE TABLE IF NOT EXISTS matching_task_outbox (
        task_id TEXT PRIMARY KEY,
        revision INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        available_at INTEGER NOT NULL,
        lease_until INTEGER,
        attempts INTEGER NOT NULL DEFAULT 0,
        sent_revision INTEGER NOT NULL DEFAULT 0,
        last_error TEXT
      );
      CREATE INDEX IF NOT EXISTS matching_task_outbox_due
        ON matching_task_outbox(sent_revision, available_at, lease_until);
      -- See workflow_visibility_projection_outbox_pending: claims read only the rows still to deliver.
      CREATE INDEX IF NOT EXISTS matching_task_outbox_pending
        ON matching_task_outbox(available_at, task_id) WHERE sent_revision < revision;
      CREATE INDEX IF NOT EXISTS matching_task_outbox_snapshot_cursor
        ON matching_task_outbox(
          CAST(COALESCE(json_extract(payload_json, '$.temporalTaskId'), '0') AS INTEGER), task_id
        );
      DROP TRIGGER IF EXISTS matching_task_outbox_insert;
      DROP TRIGGER IF EXISTS matching_task_outbox_update;
      DROP TRIGGER IF EXISTS matching_task_outbox_delete;
      DROP VIEW IF EXISTS matching_task_payloads;
      CREATE VIEW IF NOT EXISTS matching_task_payloads AS
        SELECT tasks.id AS id, json_object(
          'id', tasks.id,
          'temporalTaskId', CAST(tasks.temporal_task_id AS TEXT),
          'historyShardId', tasks.history_shard_id,
          'namespaceId', tasks.namespace_id,
          'pollNamespaceId', tasks.poll_namespace_id,
          'workflowId', tasks.workflow_id,
          'runId', tasks.run_id,
          'kind', tasks.task_kind,
          'taskQueue', tasks.task_queue,
          'scheduledEventId', tasks.scheduled_event_id,
          'availableAt', tasks.available_at,
          'attempt', tasks.attempt,
          'priorityKey', tasks.priority_key,
          'fairnessKey', tasks.fairness_key,
          'fairnessWeight', tasks.fairness_weight,
          'createdAt', tasks.created_at,
          'state', tasks.state,
          'taskToken', tasks.task_token,
          'leaseOwner', tasks.lease_owner,
          'leaseUntil', tasks.lease_until,
          'startedEventId', tasks.started_event_id,
          'timeoutType', tasks.timeout_type,
          'triggerEventId', tasks.trigger_event_id,
          'queryId', tasks.query_id,
          'callbackDeliveryId', tasks.callback_delivery_id,
          'callbackDeliveryAttempt', tasks.callback_delivery_attempt,
          'versioningRevisionNumber', tasks.versioning_revision_number,
          'versioningBehavior', workflow.versioning_behavior
        ) AS payload_json
        FROM tasks LEFT JOIN workflow_executions AS workflow
          ON workflow.namespace_id = tasks.namespace_id AND workflow.workflow_id = tasks.workflow_id
          AND workflow.run_id = tasks.run_id;
      CREATE TRIGGER IF NOT EXISTS matching_task_outbox_insert
        AFTER INSERT ON tasks WHEN NEW.task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')
        BEGIN
          INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at)
          SELECT NEW.id, 1, payload_json, NEW.created_at FROM matching_task_payloads WHERE id = NEW.id
          ON CONFLICT(task_id) DO UPDATE SET
            revision = matching_task_outbox.revision + 1,
            payload_json = excluded.payload_json,
            available_at = excluded.available_at,
            lease_until = NULL,
            attempts = 0,
            last_error = NULL;
        END;
      CREATE TRIGGER IF NOT EXISTS matching_task_outbox_update
        AFTER UPDATE OF namespace_id, poll_namespace_id, workflow_id, run_id, task_kind, task_queue,
          scheduled_event_id, available_at, state, task_token, lease_owner, lease_until, attempt,
          started_event_id, priority_key, fairness_key, fairness_weight, created_at, timeout_type,
          trigger_event_id, query_id, callback_delivery_id, callback_delivery_attempt, history_shard_id,
          reset_attempt, versioning_revision_number, temporal_task_id ON tasks
        WHEN NEW.task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')
        BEGIN
          INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at)
          SELECT NEW.id, 1, payload_json, NEW.created_at FROM matching_task_payloads WHERE id = NEW.id
          ON CONFLICT(task_id) DO UPDATE SET
            revision = matching_task_outbox.revision + 1,
            payload_json = excluded.payload_json,
            available_at = excluded.available_at,
            lease_until = NULL,
            attempts = 0,
            last_error = NULL;
        END;
      CREATE TRIGGER IF NOT EXISTS matching_task_outbox_delete
        AFTER DELETE ON tasks WHEN OLD.task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')
        BEGIN
          INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at)
          -- Matching routes a snapshot by namespace, task queue and kind, and History claims it by shard, so the
          -- deleted task's snapshot carries those along with its ID.
          VALUES (OLD.id, 1, json_object(
            'id', OLD.id,
            'state', 'deleted',
            'temporalTaskId', CAST(OLD.temporal_task_id AS TEXT),
            'historyShardId', OLD.history_shard_id,
            'namespaceId', OLD.namespace_id,
            'pollNamespaceId', OLD.poll_namespace_id,
            'workflowId', OLD.workflow_id,
            'runId', OLD.run_id,
            'kind', OLD.task_kind,
            'taskQueue', OLD.task_queue,
            'createdAt', OLD.created_at
          ), OLD.created_at)
          ON CONFLICT(task_id) DO UPDATE SET
            revision = matching_task_outbox.revision + 1,
            payload_json = excluded.payload_json,
            available_at = excluded.available_at,
            lease_until = NULL,
            attempts = 0,
            last_error = NULL;
        END;
      INSERT INTO matching_task_outbox(task_id, revision, payload_json, available_at)
        SELECT tasks.id, 1, matching_task_payloads.payload_json, tasks.created_at
        FROM tasks JOIN matching_task_payloads ON matching_task_payloads.id = tasks.id
        WHERE tasks.task_kind IN ('workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback')
        ON CONFLICT(task_id) DO UPDATE SET
          revision = matching_task_outbox.revision + 1,
          payload_json = excluded.payload_json,
          available_at = excluded.available_at,
          lease_until = NULL,
          attempts = 0,
          last_error = NULL
        WHERE matching_task_outbox.payload_json <> excluded.payload_json;
      -- Older builds wrote a deleted task's snapshot as only its ID, which Matching cannot route, so those rows were
      -- retried forever. Retire them: a Matching task whose History task is gone is dropped when it is started.
      UPDATE matching_task_outbox SET sent_revision = revision, lease_until = NULL,
          last_error = 'undeliverable: deleted task snapshot written without routing fields by an older version'
        WHERE sent_revision < revision AND json_extract(payload_json, '$.state') = 'deleted'
          AND json_extract(payload_json, '$.namespaceId') IS NULL;
    `));
    initialize.immediate();
  }

  private disableMatchingTaskOutbox(): void {
    this.host.db.exec(`DROP TRIGGER IF EXISTS matching_task_outbox_insert;
      DROP TRIGGER IF EXISTS matching_task_outbox_update;
      DROP TRIGGER IF EXISTS matching_task_outbox_delete;`);
  }

  private backfillWorkflowExecutionTimes(): void {
    for (const [executionTable, eventTable] of [
      ['workflow_executions', 'workflow_events'],
      ['archived_workflow_executions', 'archived_workflow_events'],
    ] as const) {
      const executions = this.host.db.prepare(`SELECT execution.namespace_id, execution.workflow_id, execution.run_id,
          execution.start_time, event.event_data
        FROM ${executionTable} AS execution
        LEFT JOIN ${eventTable} AS event ON event.namespace_id = execution.namespace_id
          AND event.workflow_id = execution.workflow_id AND event.run_id = execution.run_id AND event.event_id = 1
        WHERE execution.execution_time = 0`).all() as Array<{
          namespace_id: string;
          workflow_id: string;
          run_id: string;
          start_time: number;
          event_data: Buffer | null;
        }>;
      const update = this.host.db.prepare(`UPDATE ${executionTable} SET execution_time = ?
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND execution_time = 0`);
      for (const execution of executions) {
        const started = execution.event_data
          ? eventAttributes(execution.event_data, 'workflowExecutionStartedEventAttributes') : undefined;
        const executionTime = execution.start_time + durationMilliseconds(started?.firstWorkflowTaskBackoff);
        update.run(executionTime, execution.namespace_id, execution.workflow_id, execution.run_id);
      }
    }
  }

  private backfillRootWorkflowSearchAttributes(): void {
    const migrationId = 'root-workflow-search-attributes-v1';
    if (this.host.db.prepare('SELECT 1 FROM workflow_search_attribute_migrations WHERE migration_id = ?').get(migrationId)) return;
    this.host.db.transaction(() => {
      for (const [executions, values] of [
        ['workflow_executions', 'workflow_search_attribute_values'],
        ['archived_workflow_executions', 'archived_workflow_search_attribute_values'],
      ] as const) {
        for (const [name, column] of [['RootWorkflowId', 'workflow_id'], ['RootRunId', 'run_id']] as const) {
          this.host.db.exec(`INSERT OR IGNORE INTO ${values}(
            namespace_id, workflow_id, run_id, attribute_name, attribute_type, value_index, value_text
          ) SELECT namespace_id, workflow_id, run_id, '${name}', ${systemSearchAttributes[name]}, 0, ${column}
            FROM ${executions}`);
        }
      }
      this.host.db.prepare('INSERT INTO workflow_search_attribute_migrations(migration_id, completed_at) VALUES (?, ?)')
        .run(migrationId, Date.now());
    })();
  }

  private backfillWorkflowSearchAttributeValues(): void {
    const migrationId = 'workflow-search-attribute-values-v2';
    if (this.host.db.prepare('SELECT 1 FROM workflow_search_attribute_migrations WHERE migration_id = ?').get(migrationId)) return;
    this.host.db.transaction(() => {
      const active = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM workflow_executions`)
        .all() as Array<{ namespace_id: string; workflow_id: string; run_id: string }>;
      const archived = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM archived_workflow_executions`)
        .all() as Array<{ namespace_id: string; workflow_id: string; run_id: string }>;
      for (const row of active) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
        namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
      }, false);
      for (const row of archived) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
        namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
      }, true);
      this.host.db.prepare(`INSERT INTO workflow_search_attribute_migrations(migration_id, completed_at) VALUES (?, ?)`)
        .run(migrationId, Date.now());
    })();
  }

  workflowTimeSkippingEnabled(
    events: Iterable<Uint8Array>, decodeEvent: HistoryEventDecoder = decodeHistoryEvent,
  ): boolean | undefined {
    let enabled: boolean | undefined;
    let fastForwardCompleted = false;
    for (const data of events) {
      const event = decodeEvent(data);
      if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
        const attributes = event.workflowExecutionStartedEventAttributes;
        if (attributes?.timeSkippingConfig == null) continue;
        enabled = (attributes.timeSkippingConfig as Record<string, unknown>).enabled === true;
        fastForwardCompleted = false;
      } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) {
        const attributes = event.workflowExecutionOptionsUpdatedEventAttributes;
        if (!attributes?.timeSkippingConfigUpdated) continue;
        enabled = (attributes.timeSkippingConfig as Record<string, unknown> | undefined)?.enabled === true;
        fastForwardCompleted = false;
      } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED) {
        fastForwardCompleted ||= event.workflowExecutionTimeSkippingTransitionedEventAttributes?.disabledAfterFastForward === true;
      }
    }
    return enabled === true && fastForwardCompleted ? false : enabled;
  }

  private backfillWorkflowTimeSkippingIndex(): void {
    const migrationId = 'workflow-time-skipping-enabled-index-v1';
    if (this.host.db.prepare('SELECT 1 FROM workflow_time_skipping_migrations WHERE migration_id = ?').get(migrationId)) return;
    this.host.db.transaction(() => {
      const executions = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id
        FROM workflow_executions WHERE status IN ('running', 'paused')`)
        .all() as Array<{ namespace_id: string; workflow_id: string; run_id: string }>;
      const eventsForExecution = this.host.db.prepare(`SELECT event_data FROM workflow_events
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id ASC`);
      const add = this.host.db.prepare(`INSERT OR IGNORE INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
        VALUES (?, ?, ?)`);
      for (const execution of executions) {
        const events = eventsForExecution.all(execution.namespace_id, execution.workflow_id, execution.run_id)
          .map(row => (row as { event_data: Buffer }).event_data);
        if (this.workflowTimeSkippingEnabled(events) === true) {
          add.run(execution.namespace_id, execution.workflow_id, execution.run_id);
        }
      }
      this.host.db.prepare('INSERT INTO workflow_time_skipping_migrations(migration_id, completed_at) VALUES (?, ?)')
        .run(migrationId, Date.now());
    })();
  }

  /**
   * Copies closed executions created before the archived tables existed. It runs once per
   * database; when another process still holds shard leases the copy is retried on the next
   * lease refresh, because the shard fence triggers reject writes to unowned shards.
   */
  runArchivedWorkflowBackfill(): void {
    if (this.archivedWorkflowBackfillComplete) return;
    this.host.db.exec(`CREATE TABLE IF NOT EXISTS temporal_sqlite_migrations (
      migration_id TEXT PRIMARY KEY,
      completed_at INTEGER NOT NULL
    )`);
    const migrationId = 'archived-workflow-backfill-v1';
    if (this.host.db.prepare('SELECT 1 FROM temporal_sqlite_migrations WHERE migration_id = ?').get(migrationId)) {
      this.archivedWorkflowBackfillComplete = true;
      return;
    }
    try {
      this.host.db.transaction(() => {
        this.host.db.exec(`INSERT OR IGNORE INTO archived_workflow_executions(
          namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
          sticky_schedule_to_start_timeout_ms, priority_key, fairness_key, fairness_weight,
          request_id, status, next_event_id, start_time, execution_time, close_time, archived_at, versioning_revision_number,
          versioning_transition_active, versioning_transition_target_json, history_size_bytes, state_transition_count,
          reported_problems_json, workflow_task_attempts_since_last_success
        ) SELECT namespace_id, workflow_id, run_id, history_shard_id, workflow_type, task_queue, sticky_task_queue,
          sticky_schedule_to_start_timeout_ms, priority_key, fairness_key, fairness_weight,
          request_id, status, next_event_id, start_time, execution_time, close_time, COALESCE(close_time, start_time),
          versioning_revision_number, versioning_transition_active, versioning_transition_target_json,
          history_size_bytes, state_transition_count, reported_problems_json, workflow_task_attempts_since_last_success
        FROM workflow_executions WHERE status NOT IN ('running', 'paused')`);
        this.host.db.exec(`INSERT OR IGNORE INTO archived_workflow_events(namespace_id, workflow_id, run_id, event_id, event_data)
        SELECT events.namespace_id, events.workflow_id, events.run_id, events.event_id, events.event_data
        FROM workflow_events AS events JOIN archived_workflow_executions AS archived
          ON archived.namespace_id = events.namespace_id AND archived.workflow_id = events.workflow_id
          AND archived.run_id = events.run_id`);
        this.host.db.prepare('INSERT INTO temporal_sqlite_migrations(migration_id, completed_at) VALUES (?, ?)')
          .run(migrationId, Date.now());
      })();
      this.archivedWorkflowBackfillComplete = true;
    } catch (error) {
      if (!(error instanceof Error) || !error.message.includes('History shard ownership lost')) throw error;
    }
  }

  private backfillWorkflowHistoryBatches(): void {
    this.host.db.exec(`CREATE TABLE IF NOT EXISTS temporal_sqlite_migrations (
      migration_id TEXT PRIMARY KEY,
      completed_at INTEGER NOT NULL
    )`);
    const migrationId = 'workflow-history-batches-v1';
    if (this.host.db.prepare('SELECT 1 FROM temporal_sqlite_migrations WHERE migration_id = ?').get(migrationId)) return;
    this.host.db.transaction(() => {
      this.host.db.exec(`INSERT OR IGNORE INTO workflow_history_batches(
          namespace_id, workflow_id, run_id, first_event_id, last_event_id
        ) SELECT namespace_id, workflow_id, run_id, event_id, event_id FROM workflow_events`);
      this.host.db.exec(`INSERT OR IGNORE INTO archived_workflow_history_batches(
          namespace_id, workflow_id, run_id, first_event_id, last_event_id
        ) SELECT namespace_id, workflow_id, run_id, event_id, event_id FROM archived_workflow_events`);
      this.host.db.prepare('INSERT INTO temporal_sqlite_migrations(migration_id, completed_at) VALUES (?, ?)')
        .run(migrationId, Date.now());
    })();
  }

  private backfillCallbackDeliveries(): void {
    const migrationId = 'callback-deliveries-v3';
    if (this.host.db.prepare('SELECT 1 FROM callback_delivery_migrations WHERE migration_id = ?')
      .get(migrationId)) return;
    const transaction = this.host.db.transaction(() => {
      const executions = this.host.db.prepare(`SELECT execution.namespace_id, execution.workflow_id,
        execution.run_id, execution.workflow_type, execution.status, start_event.event_data
        FROM workflow_executions AS execution
        JOIN workflow_events AS start_event ON start_event.namespace_id = execution.namespace_id
          AND start_event.workflow_id = execution.workflow_id AND start_event.run_id = execution.run_id
          AND start_event.event_id = 1
        ORDER BY execution.start_time`).all() as Array<{
          namespace_id: string;
          workflow_id: string;
          run_id: string;
          workflow_type: string;
          status: WorkflowRecord['status'];
          event_data: Buffer;
        }>;
      const eventsForExecution = this.host.db.prepare(`SELECT event_data FROM workflow_events
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`);
      for (const execution of executions) {
        const key = {
          namespaceId: execution.namespace_id,
          workflowId: execution.workflow_id,
          runId: execution.run_id,
        };
        const history = eventsForExecution.all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
        for (const { event_data: eventData } of history) {
          this.host.registerCallbackDeliveriesFromEventInsideTransaction(key, eventData, execution.workflow_type);
        }
        const count = (this.host.db.prepare(`SELECT COUNT(*) AS count FROM callback_deliveries
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .get(key.namespaceId, key.workflowId, key.runId) as { count: number }).count;
        if (count === 0) continue;
        for (const { event_data: eventData } of history) {
          const event = decodeHistoryEvent(eventData);
          const eventId = Number(event.eventId ?? 0);
          const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
          const retrySuccessorRunId = historyEventRetrySuccessorRunId(eventData);
          const isContinuedAsNew = event.eventType ===
            temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW;
          if (isContinuedAsNew || retrySuccessorRunId) {
            this.host.setWorkflowCallbacksToStandbyInsideTransaction(key);
            this.host.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(key, eventId, eventTime);
            const newRunId = retrySuccessorRunId ?? String(eventAttributes(eventData,
              'workflowExecutionContinuedAsNewEventAttributes')?.newExecutionRunId ?? '');
            if (newRunId) {
              const successor = this.host.db.prepare(`SELECT 1 FROM workflow_executions
                WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
                .get(key.namespaceId, key.workflowId, newRunId);
              if (successor) this.host.carryWorkflowCallbacksInsideTransaction(key, { ...key, runId: newRunId });
            }
          } else if (execution.status !== 'continued-as-new' && (
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT
          )) {
            this.host.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(key, eventId, eventTime);
            this.host.triggerCallbackDeliveriesInsideTransaction(key, 'workflow-closed', eventId, eventTime);
          } else if (execution.workflow_type === '__temporal_standalone_activity__' && (
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
          )) {
            this.host.triggerCallbackDeliveriesInsideTransaction(key, 'activity-closed', eventId, eventTime);
          } else if (execution.workflow_type === '__temporal_standalone_nexus_operation__' && (
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
            event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT
          )) {
            this.host.triggerCallbackDeliveriesInsideTransaction(key, 'nexus-operation-completed', eventId, eventTime);
          } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
            const updateId = String(eventAttributes(eventData, 'workflowExecutionUpdateCompletedEventAttributes')?.meta?.updateId ?? '');
            if (updateId) this.host.triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(key, updateId, eventId, eventTime);
          } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
            const updateId = String(eventAttributes(eventData, 'workflowExecutionUpdateRejectedEventAttributes')?.protocolInstanceId ?? '');
            if (updateId) this.host.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(key, updateId);
          }
        }
      }
      this.host.db.prepare(`INSERT OR IGNORE INTO callback_delivery_migrations(migration_id, completed_at)
        VALUES (?, ?)`).run(migrationId, Date.now());
    });
    transaction();
  }
}
