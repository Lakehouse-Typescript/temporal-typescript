import type { CassandraConnection } from './cassandra.js';

const historySchemaStatements = [
  `CREATE TYPE IF NOT EXISTS serialized_event_batch (
    encoding_type text,
    version int,
    data blob
  )`,
  `CREATE TABLE IF NOT EXISTS executions (
    shard_id int,
    type int,
    namespace_id uuid,
    workflow_id text,
    run_id uuid,
    visibility_ts timestamp,
    task_id bigint,
    current_run_id uuid,
    shard blob,
    shard_encoding text,
    range_id bigint,
    execution blob,
    execution_encoding text,
    execution_state blob,
    execution_state_encoding text,
    next_event_id bigint,
    db_record_version bigint,
    activity_map map<bigint, blob>,
    activity_map_encoding text,
    timer_map map<text, blob>,
    timer_map_encoding text,
    child_executions_map map<bigint, blob>,
    child_executions_map_encoding text,
    request_cancel_map map<bigint, blob>,
    request_cancel_map_encoding text,
    signal_map map<bigint, blob>,
    signal_map_encoding text,
    signal_requested set<uuid>,
    chasm_node_map map<text, blob>,
    chasm_node_map_encoding text,
    buffered_events_list list<frozen<serialized_event_batch>>,
    workflow_last_write_version bigint,
    workflow_state int,
    checksum blob,
    checksum_encoding text,
    transfer blob,
    transfer_encoding text,
    replication blob,
    replication_encoding text,
    timer blob,
    timer_encoding text,
    visibility_task_data blob,
    visibility_task_encoding text,
    task_data blob,
    task_encoding text,
    PRIMARY KEY (shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id)
  )`,
  `CREATE TABLE IF NOT EXISTS history_node (
    tree_id uuid,
    branch_id uuid,
    node_id bigint,
    txn_id bigint,
    prev_txn_id bigint,
    data blob,
    data_encoding text,
    PRIMARY KEY ((tree_id), branch_id, node_id, txn_id)
  ) WITH CLUSTERING ORDER BY (branch_id ASC, node_id ASC, txn_id DESC)`,
  `CREATE TABLE IF NOT EXISTS history_tree (
    tree_id uuid,
    branch_id uuid,
    branch blob,
    branch_encoding text,
    PRIMARY KEY ((tree_id), branch_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_history_cluster_config (
    config_id int,
    history_shard_count int,
    shard_hash_algorithm text,
    PRIMARY KEY (config_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_server_version_info (
    singleton_id int,
    version_info_json text,
    PRIMARY KEY (singleton_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_history_hosts (
    membership_partition tinyint,
    owner_id text,
    service_address text,
    lease_until timestamp,
    runs_background_processors boolean,
    instance_id text,
    PRIMARY KEY ((membership_partition), owner_id)
  )`,
  'ALTER TABLE ts_history_hosts ADD IF NOT EXISTS instance_id text',
  `CREATE TABLE IF NOT EXISTS ts_frontend_service_hosts (
    membership_partition tinyint,
    host_id text,
    service_address text,
    lease_until timestamp,
    PRIMARY KEY ((membership_partition), host_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_cluster_service_members (
    membership_partition tinyint,
    host_id text,
    service_role text,
    rpc_address text,
    rpc_port int,
    session_started_at timestamp,
    last_heartbeat_at timestamp,
    lease_until timestamp,
    PRIMARY KEY ((membership_partition), host_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_remote_clusters_by_name (
    cluster_name text,
    cluster_id text,
    initial_failover_version bigint,
    failover_version_increment bigint,
    history_shard_count bigint,
    frontend_address text,
    admin_address text,
    frontend_http_address text,
    connection_enabled boolean,
    replication_enabled boolean,
    created_at bigint,
    updated_at bigint,
    PRIMARY KEY ((cluster_name))
  )`,
  'ALTER TABLE ts_remote_clusters_by_name ADD IF NOT EXISTS admin_address text',
  `CREATE TABLE IF NOT EXISTS ts_remote_clusters_by_id (
    cluster_id text,
    cluster_name text,
    PRIMARY KEY ((cluster_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_history_task_id_sequences (
    shard_id int,
    range_id bigint,
    next_task_id bigint,
    PRIMARY KEY ((shard_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_queries_by_id (
    query_id text,
    history_shard_id int,
    namespace_id uuid,
    workflow_id text,
    run_id uuid,
    task_queue text,
    query_data blob,
    result_data blob,
    state text,
    expires_at bigint,
    created_at bigint,
    outbox_task_id bigint,
    PRIMARY KEY ((query_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_queries_by_workflow (
    history_shard_id int,
    namespace_id uuid,
    workflow_id text,
    run_id uuid,
    created_at bigint,
    query_id text,
    PRIMARY KEY ((history_shard_id, namespace_id, workflow_id, run_id), created_at, query_id)
  ) WITH CLUSTERING ORDER BY (created_at ASC, query_id ASC)`,
  // Keyed lookup of a namespace's Workflow Query IDs, so namespace deletion never has to filter
  // ts_workflow_queries_by_id on its non-key namespace_id column.
  `CREATE TABLE IF NOT EXISTS ts_workflow_queries_by_namespace_bucket (
    namespace_id uuid,
    bucket int,
    query_id text,
    PRIMARY KEY ((namespace_id, bucket), query_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_task_queue_configs_by_namespace (
    namespace_id uuid,
    task_queue text,
    task_queue_type int,
    config_data blob,
    updated_at bigint,
    PRIMARY KEY ((namespace_id, task_queue), task_queue_type)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_deployments_by_namespace (
    namespace_id uuid,
    deployment_name text,
    info_data blob,
    conflict_version bigint,
    create_request_id text,
    created_at bigint,
    deleted boolean,
    PRIMARY KEY ((namespace_id), deployment_name)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_deployment_versions_by_deployment (
    namespace_id uuid,
    deployment_name text,
    build_id text,
    info_data blob,
    create_request_id text,
    deployment_create_request_id text,
    created_at bigint,
    PRIMARY KEY ((namespace_id, deployment_name), build_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_deployment_pollers_by_version (
    namespace_id uuid,
    deployment_name text,
    build_id text,
    task_queue text,
    task_queue_type int,
    worker_instance_key text,
    identity text,
    deployment_create_request_id text,
    last_poll_time bigint,
    PRIMARY KEY ((namespace_id, deployment_name, build_id), task_queue, task_queue_type, worker_instance_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_deployment_pollers_by_queue (
    namespace_id uuid,
    task_queue text,
    task_queue_type int,
    bucket int,
    deployment_name text,
    build_id text,
    deployment_create_request_id text,
    worker_instance_key text,
    identity text,
    last_poll_time bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, bucket), deployment_name, build_id,
      deployment_create_request_id, worker_instance_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_deployment_poller_queue_index_migrations (
    migration_id text,
    completed_at timestamp,
    PRIMARY KEY (migration_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_versioning_by_queue (
    namespace_id uuid,
    task_queue text,
    sets_json text,
    compatibility_updated_at bigint,
    assignment_rules_json text,
    compatible_redirect_rules_json text,
    conflict_version bigint,
    updated_at bigint,
    revision bigint,
    sent_revision bigint,
    payload_json text,
    available_at bigint,
    lease_until bigint,
    attempts int,
    last_error text,
    PRIMARY KEY ((namespace_id), task_queue)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_build_id_pollers_by_namespace_bucket (
    namespace_id uuid,
    bucket int,
    task_queue text,
    build_id text,
    task_queue_type int,
    worker_instance_key text,
    identity text,
    last_poll_time bigint,
    PRIMARY KEY ((namespace_id, bucket), task_queue, build_id, task_queue_type, worker_instance_key)
  ) WITH CLUSTERING ORDER BY (task_queue ASC, build_id ASC, task_queue_type ASC, worker_instance_key ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_worker_heartbeats_by_namespace_bucket (
    namespace_id uuid,
    bucket int,
    worker_instance_key text,
    worker_grouping_key text,
    system_worker boolean,
    heartbeat_data blob,
    heartbeat_time bigint,
    PRIMARY KEY ((namespace_id, bucket), worker_instance_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_heartbeat_groups_by_namespace_bucket (
    namespace_id uuid,
    bucket int,
    worker_grouping_key text,
    revision bigint,
    state text,
    lease_expires_at bigint,
    expiry_scan_at bigint,
    group_data text,
    PRIMARY KEY ((namespace_id, bucket), worker_grouping_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_worker_heartbeat_groups_by_expiry (
    bucket int,
    lease_expires_at bigint,
    namespace_id uuid,
    worker_grouping_key text,
    revision bigint,
    PRIMARY KEY ((bucket), lease_expires_at, namespace_id, worker_grouping_key, revision)
  ) WITH CLUSTERING ORDER BY (lease_expires_at ASC, namespace_id ASC, worker_grouping_key ASC, revision ASC)`,
  'ALTER TABLE ts_worker_heartbeat_groups_by_namespace_bucket ADD IF NOT EXISTS expiry_scan_at bigint',
  'ALTER TABLE ts_worker_heartbeats_by_namespace_bucket ADD IF NOT EXISTS system_worker boolean',
  `CREATE TABLE IF NOT EXISTS ts_task_queue_pollers_by_namespace_bucket (
    namespace_id uuid,
    bucket int,
    task_queue text,
    task_queue_type int,
    worker_instance_key text,
    identity text,
    last_poll_time bigint,
    target_pollers int,
    rate_per_second double,
    worker_version_capabilities_data blob,
    deployment_options_data blob,
    PRIMARY KEY ((namespace_id, bucket), task_queue, task_queue_type, worker_instance_key)
  ) WITH CLUSTERING ORDER BY (task_queue ASC, task_queue_type ASC, worker_instance_key ASC)`,
  'ALTER TABLE ts_task_queue_pollers_by_namespace_bucket ADD IF NOT EXISTS target_pollers int',
  `CREATE TABLE IF NOT EXISTS ts_worker_configs_by_resource (
    namespace_id uuid,
    resource_id text,
    worker_instance_key text,
    config_json text,
    updated_at bigint,
    PRIMARY KEY ((namespace_id, resource_id), worker_instance_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_nexus_endpoint_entries (
    partition_id int,
    row_kind tinyint,
    entry_key text,
    entry_data text,
    version bigint,
    PRIMARY KEY ((partition_id), row_kind, entry_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_visibility_by_namespace_bucket (
    namespace_id uuid,
    bucket int,
    workflow_id text,
    run_id uuid,
    revision bigint,
    deleted boolean,
    document_json text,
    PRIMARY KEY ((namespace_id, bucket), workflow_id, run_id)
  ) WITH CLUSTERING ORDER BY (workflow_id ASC, run_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_update_admissions_by_shard (
    history_shard_id int,
    namespace_id uuid,
    workflow_id text,
    run_id uuid,
    update_id text,
    admitted_event_id bigint,
    admitted_at bigint,
    PRIMARY KEY ((history_shard_id), namespace_id, workflow_id, run_id, update_id)
  ) WITH CLUSTERING ORDER BY (namespace_id ASC, workflow_id ASC, run_id ASC, update_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_update_admission_index_versions (
    shard_id int PRIMARY KEY,
    version int
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_sticky_queues_by_namespace_bucket (
    namespace_id uuid,
    queue_kind tinyint,
    queue_name text,
    bucket int,
    workflow_id text,
    run_id uuid,
    revision bigint,
    deleted boolean,
    workflow_record_json text,
    PRIMARY KEY ((namespace_id, queue_kind, queue_name, bucket), workflow_id, run_id)
  ) WITH CLUSTERING ORDER BY (workflow_id ASC, run_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_sticky_queue_index_state (
    namespace_id uuid,
    index_version int,
    PRIMARY KEY (namespace_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_visibility_sort_by_attribute_bucket_v2 (
    namespace_id uuid,
    dataset tinyint,
    attribute_name text,
    attribute_type int,
    bucket int,
    sort_value text,
    workflow_id text,
    run_id uuid,
    revision bigint,
    deleted boolean,
    PRIMARY KEY ((namespace_id, dataset, attribute_name, attribute_type, bucket), sort_value, workflow_id, run_id)
  ) WITH CLUSTERING ORDER BY (sort_value ASC, workflow_id ASC, run_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_visibility_sort_index_state (
    namespace_id uuid,
    index_version int,
    attribute_conflict_version bigint,
    PRIMARY KEY (namespace_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_visibility_sort_index_locks_by_namespace (
    namespace_id uuid,
    lock_owner text,
    lease_until bigint,
    PRIMARY KEY (namespace_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_archived_visibility_sort_index_state (
    namespace_id uuid,
    index_version int,
    attribute_conflict_version bigint,
    PRIMARY KEY (namespace_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_archived_keys_by_namespace_bucket (
    namespace_id uuid,
    bucket int,
    workflow_id text,
    run_id uuid,
    PRIMARY KEY ((namespace_id, bucket), workflow_id, run_id)
  ) WITH CLUSTERING ORDER BY (workflow_id ASC, run_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_batch_operations_by_namespace (
    namespace_id uuid,
    row_kind tinyint,
    entry_key text,
    entry_data text,
    active_count int,
    PRIMARY KEY ((namespace_id), row_kind, entry_key)
  ) WITH CLUSTERING ORDER BY (row_kind ASC, entry_key ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_worker_versioning_projection_work (
    bucket int,
    available_at bigint,
    namespace_id uuid,
    task_queue text,
    revision bigint,
    PRIMARY KEY ((bucket), available_at, namespace_id, task_queue, revision)
  ) WITH CLUSTERING ORDER BY (available_at ASC, namespace_id ASC, task_queue ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_rules_by_namespace (
    namespace_id uuid,
    rule_id text,
    rule_data blob,
    create_request_id text,
    scan_job_id text,
    created_at bigint,
    expiration_time bigint,
    generation text,
    deleted boolean,
    PRIMARY KEY ((namespace_id), rule_id)
  )`,
  'ALTER TABLE ts_workflow_rules_by_namespace ADD IF NOT EXISTS expiration_time bigint',
  `CREATE TABLE IF NOT EXISTS ts_workflow_rule_write_locks_by_namespace (
    namespace_id uuid,
    lock_owner text,
    lease_until bigint,
    PRIMARY KEY (namespace_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_rule_expirations_by_bucket (
    bucket int,
    expiration_time bigint,
    namespace_id uuid,
    rule_id text,
    PRIMARY KEY ((bucket), expiration_time, namespace_id, rule_id)
  ) WITH CLUSTERING ORDER BY (expiration_time ASC, namespace_id ASC, rule_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_custom_search_attributes_by_namespace (
    namespace_id uuid,
    attributes_json text,
    conflict_version bigint,
    PRIMARY KEY ((namespace_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_custom_search_attributes_by_cluster (
    cluster_id text,
    attributes_json text,
    conflict_version bigint,
    PRIMARY KEY ((cluster_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_cluster_search_attribute_replication_state (
    cluster_id text,
    completed_version bigint,
    scan_version bigint,
    namespace_cursor text,
    PRIMARY KEY ((cluster_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_cluster_search_attribute_replication_leases (
    cluster_id text,
    lock_owner text,
    lease_until bigint,
    PRIMARY KEY ((cluster_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_rule_requests_by_namespace (
    namespace_id uuid,
    create_request_id text,
    rule_id text,
    PRIMARY KEY ((namespace_id), create_request_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_workflow_rule_applications_by_rule (
    namespace_id uuid,
    rule_id text,
    rule_create_request_id text,
    workflow_id text,
    run_id uuid,
    scheduled_event_id bigint,
    applied_at bigint,
    PRIMARY KEY ((namespace_id, rule_id), rule_create_request_id, workflow_id, run_id, scheduled_event_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_schedules_by_namespace (
    namespace_id uuid,
    schedule_id text,
    schedule_data blob,
    info_data blob,
    memo_data blob,
    search_attributes_data blob,
    conflict_token blob,
    next_scheduled_time bigint,
    next_scheduled_action_time bigint,
    next_action_time bigint,
    buffered_time bigint,
    buffered_scheduled_time bigint,
    manual_actions_data text,
    action_count bigint,
    created_at bigint,
    updated_at bigint,
    PRIMARY KEY ((namespace_id), schedule_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_schedules_paused_by_namespace (
    namespace_id uuid,
    paused boolean,
    schedule_id text,
    PRIMARY KEY ((namespace_id), paused, schedule_id)
  ) WITH CLUSTERING ORDER BY (paused ASC, schedule_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_schedules_paused_index_state_by_namespace (
    namespace_id uuid PRIMARY KEY,
    completed_at bigint
  )`,
  `CREATE TABLE IF NOT EXISTS ts_schedules_due_by_namespace (
    namespace_id uuid,
    next_action_time bigint,
    schedule_id text,
    PRIMARY KEY ((namespace_id), next_action_time, schedule_id)
  ) WITH CLUSTERING ORDER BY (next_action_time ASC, schedule_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_test_service_clock (
    singleton_id int,
    is_enabled boolean,
    lock_count int,
    logical_time_ms bigint,
    wall_time_at_logical_time_ms bigint,
    revision bigint,
    PRIMARY KEY (singleton_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_test_service_sleeps_by_id (
    bucket tinyint,
    sleep_id text,
    target_time bigint,
    PRIMARY KEY ((bucket), sleep_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_test_service_sleeps_by_time (
    bucket tinyint,
    target_time bigint,
    sleep_id text,
    PRIMARY KEY ((bucket), target_time, sleep_id)
  ) WITH CLUSTERING ORDER BY (target_time ASC, sleep_id ASC)`,
] as const;

const requiredHistoryColumns: Record<string, readonly string[]> = {
  ts_remote_clusters_by_name: [
    'cluster_name', 'cluster_id', 'initial_failover_version', 'failover_version_increment', 'history_shard_count',
    'frontend_address', 'admin_address', 'frontend_http_address', 'connection_enabled', 'replication_enabled',
    'created_at', 'updated_at',
  ],
  ts_remote_clusters_by_id: ['cluster_id', 'cluster_name'],
  executions: [
    'shard_id', 'type', 'namespace_id', 'workflow_id', 'run_id', 'visibility_ts', 'task_id', 'current_run_id',
    'shard', 'shard_encoding', 'range_id', 'execution', 'execution_encoding', 'execution_state',
    'execution_state_encoding', 'next_event_id', 'db_record_version', 'activity_map', 'activity_map_encoding',
    'timer_map', 'timer_map_encoding', 'child_executions_map', 'child_executions_map_encoding', 'request_cancel_map',
    'request_cancel_map_encoding', 'signal_map', 'signal_map_encoding', 'signal_requested', 'chasm_node_map',
    'chasm_node_map_encoding', 'buffered_events_list', 'workflow_last_write_version', 'workflow_state', 'checksum',
    'checksum_encoding', 'transfer', 'transfer_encoding', 'replication', 'replication_encoding', 'timer',
    'timer_encoding', 'visibility_task_data', 'visibility_task_encoding', 'task_data', 'task_encoding',
  ],
  history_node: ['tree_id', 'branch_id', 'node_id', 'txn_id', 'prev_txn_id', 'data', 'data_encoding'],
  history_tree: ['tree_id', 'branch_id', 'branch', 'branch_encoding'],
  ts_history_cluster_config: ['config_id', 'history_shard_count', 'shard_hash_algorithm'],
  ts_history_hosts: [
    'membership_partition', 'owner_id', 'service_address', 'lease_until', 'runs_background_processors', 'instance_id',
  ],
  ts_frontend_service_hosts: ['membership_partition', 'host_id', 'service_address', 'lease_until'],
  ts_cluster_service_members: [
    'membership_partition', 'host_id', 'service_role', 'rpc_address', 'rpc_port',
    'session_started_at', 'last_heartbeat_at', 'lease_until',
  ],
  ts_history_task_id_sequences: ['shard_id', 'range_id', 'next_task_id'],
  ts_workflow_queries_by_id: [
    'query_id', 'history_shard_id', 'namespace_id', 'workflow_id', 'run_id', 'task_queue', 'query_data',
    'result_data', 'state', 'expires_at', 'created_at', 'outbox_task_id',
  ],
  ts_workflow_queries_by_workflow: [
    'history_shard_id', 'namespace_id', 'workflow_id', 'run_id', 'created_at', 'query_id',
  ],
  ts_workflow_queries_by_namespace_bucket: ['namespace_id', 'bucket', 'query_id'],
  ts_task_queue_configs_by_namespace: ['namespace_id', 'task_queue', 'task_queue_type', 'config_data', 'updated_at'],
  ts_worker_deployments_by_namespace: [
    'namespace_id', 'deployment_name', 'info_data', 'conflict_version', 'create_request_id', 'created_at', 'deleted',
  ],
  ts_worker_deployment_versions_by_deployment: [
    'namespace_id', 'deployment_name', 'build_id', 'info_data', 'create_request_id',
    'deployment_create_request_id', 'created_at',
  ],
  ts_worker_deployment_pollers_by_version: [
    'namespace_id', 'deployment_name', 'build_id', 'task_queue', 'task_queue_type', 'worker_instance_key',
    'identity', 'deployment_create_request_id', 'last_poll_time',
  ],
  ts_worker_deployment_pollers_by_queue: [
    'namespace_id', 'task_queue', 'task_queue_type', 'bucket', 'deployment_name', 'build_id',
    'deployment_create_request_id', 'worker_instance_key', 'identity', 'last_poll_time',
  ],
  ts_worker_deployment_poller_queue_index_migrations: ['migration_id', 'completed_at'],
  ts_worker_versioning_by_queue: [
    'namespace_id', 'task_queue', 'sets_json', 'compatibility_updated_at', 'assignment_rules_json',
    'compatible_redirect_rules_json', 'conflict_version', 'updated_at', 'revision', 'sent_revision',
    'payload_json', 'available_at', 'lease_until', 'attempts', 'last_error',
  ],
  ts_worker_build_id_pollers_by_namespace_bucket: [
    'namespace_id', 'bucket', 'task_queue', 'build_id', 'task_queue_type', 'worker_instance_key', 'identity', 'last_poll_time',
  ],
  ts_worker_heartbeats_by_namespace_bucket: [
    'namespace_id', 'bucket', 'worker_instance_key', 'worker_grouping_key', 'system_worker', 'heartbeat_data', 'heartbeat_time',
  ],
  ts_worker_heartbeat_groups_by_namespace_bucket: [
    'namespace_id', 'bucket', 'worker_grouping_key', 'revision', 'state', 'lease_expires_at', 'expiry_scan_at', 'group_data',
  ],
  ts_worker_heartbeat_groups_by_expiry: [
    'bucket', 'lease_expires_at', 'namespace_id', 'worker_grouping_key', 'revision',
  ],
  ts_task_queue_pollers_by_namespace_bucket: [
    'namespace_id', 'bucket', 'task_queue', 'task_queue_type', 'worker_instance_key', 'identity', 'last_poll_time',
    'target_pollers', 'rate_per_second', 'worker_version_capabilities_data', 'deployment_options_data',
  ],
  ts_worker_configs_by_resource: ['namespace_id', 'resource_id', 'worker_instance_key', 'config_json', 'updated_at'],
  ts_nexus_endpoint_entries: ['partition_id', 'row_kind', 'entry_key', 'entry_data', 'version'],
  ts_workflow_visibility_by_namespace_bucket: [
    'namespace_id', 'bucket', 'workflow_id', 'run_id', 'revision', 'deleted', 'document_json',
  ],
  ts_workflow_update_admissions_by_shard: [
    'history_shard_id', 'namespace_id', 'workflow_id', 'run_id', 'update_id', 'admitted_event_id', 'admitted_at',
  ],
  ts_workflow_update_admission_index_versions: ['shard_id', 'version'],
  ts_workflow_sticky_queues_by_namespace_bucket: [
    'namespace_id', 'queue_kind', 'queue_name', 'bucket', 'workflow_id', 'run_id', 'revision', 'deleted',
    'workflow_record_json',
  ],
  ts_workflow_sticky_queue_index_state: ['namespace_id', 'index_version'],
  ts_workflow_visibility_sort_by_attribute_bucket_v2: [
    'namespace_id', 'dataset', 'attribute_name', 'attribute_type', 'bucket', 'sort_value', 'workflow_id', 'run_id',
    'revision', 'deleted',
  ],
  ts_workflow_visibility_sort_index_state: ['namespace_id', 'index_version', 'attribute_conflict_version'],
  ts_workflow_visibility_sort_index_locks_by_namespace: ['namespace_id', 'lock_owner', 'lease_until'],
  ts_workflow_archived_visibility_sort_index_state: [
    'namespace_id', 'index_version', 'attribute_conflict_version',
  ],
  ts_workflow_archived_keys_by_namespace_bucket: ['namespace_id', 'bucket', 'workflow_id', 'run_id'],
  ts_batch_operations_by_namespace: ['namespace_id', 'row_kind', 'entry_key', 'entry_data', 'active_count'],
  ts_worker_versioning_projection_work: ['bucket', 'available_at', 'namespace_id', 'task_queue', 'revision'],
  ts_workflow_rules_by_namespace: [
    'namespace_id', 'rule_id', 'rule_data', 'create_request_id', 'scan_job_id', 'created_at', 'expiration_time',
    'generation', 'deleted',
  ],
  ts_workflow_rule_write_locks_by_namespace: ['namespace_id', 'lock_owner', 'lease_until'],
  ts_workflow_rule_expirations_by_bucket: ['bucket', 'expiration_time', 'namespace_id', 'rule_id'],
  ts_custom_search_attributes_by_namespace: ['namespace_id', 'attributes_json', 'conflict_version'],
  ts_cluster_search_attribute_replication_state: [
    'cluster_id', 'completed_version', 'scan_version', 'namespace_cursor',
  ],
  ts_cluster_search_attribute_replication_leases: ['cluster_id', 'lock_owner', 'lease_until'],
  ts_workflow_rule_requests_by_namespace: ['namespace_id', 'create_request_id', 'rule_id'],
  ts_workflow_rule_applications_by_rule: [
    'namespace_id', 'rule_id', 'rule_create_request_id', 'workflow_id', 'run_id', 'scheduled_event_id', 'applied_at',
  ],
  ts_schedules_by_namespace: [
    'namespace_id', 'schedule_id', 'schedule_data', 'info_data', 'memo_data', 'search_attributes_data',
    'conflict_token', 'next_scheduled_time', 'next_scheduled_action_time', 'next_action_time', 'buffered_time',
    'buffered_scheduled_time', 'manual_actions_data', 'action_count', 'created_at', 'updated_at',
  ],
  ts_schedules_paused_by_namespace: ['namespace_id', 'paused', 'schedule_id'],
  ts_schedules_paused_index_state_by_namespace: ['namespace_id', 'completed_at'],
  ts_schedules_due_by_namespace: ['namespace_id', 'next_action_time', 'schedule_id'],
  ts_test_service_clock: [
    'singleton_id', 'is_enabled', 'lock_count', 'logical_time_ms', 'wall_time_at_logical_time_ms', 'revision',
  ],
  ts_test_service_sleeps_by_id: ['bucket', 'sleep_id', 'target_time'],
  ts_test_service_sleeps_by_time: ['bucket', 'target_time', 'sleep_id'],
};

interface CassandraHistoryColumn {
  kind: string;
  position: number;
  type: string;
}

const requiredHistoryPrimaryKeys: Record<string, {
  partition: Record<string, string>;
  clustering: Record<string, string>;
}> = {
  ts_remote_clusters_by_name: {
    partition: { cluster_name: 'text' },
    clustering: {},
  },
  ts_remote_clusters_by_id: {
    partition: { cluster_id: 'text' },
    clustering: {},
  },
  ts_cluster_search_attribute_replication_state: {
    partition: { cluster_id: 'text' },
    clustering: {},
  },
  ts_cluster_search_attribute_replication_leases: {
    partition: { cluster_id: 'text' },
    clustering: {},
  },
  executions: {
    partition: { shard_id: 'int' },
    clustering: {
      type: 'int', namespace_id: 'uuid', workflow_id: 'text', run_id: 'uuid',
      visibility_ts: 'timestamp', task_id: 'bigint',
    },
  },
  history_node: {
    partition: { tree_id: 'uuid' },
    clustering: { branch_id: 'uuid', node_id: 'bigint', txn_id: 'bigint' },
  },
  history_tree: {
    partition: { tree_id: 'uuid' },
    clustering: { branch_id: 'uuid' },
  },
  ts_history_cluster_config: {
    partition: { config_id: 'int' },
    clustering: {},
  },
  ts_history_hosts: {
    partition: { membership_partition: 'tinyint' },
    clustering: { owner_id: 'text' },
  },
  ts_frontend_service_hosts: {
    partition: { membership_partition: 'tinyint' },
    clustering: { host_id: 'text' },
  },
  ts_cluster_service_members: {
    partition: { membership_partition: 'tinyint' },
    clustering: { host_id: 'text' },
  },
  ts_history_task_id_sequences: {
    partition: { shard_id: 'int' },
    clustering: {},
  },
  ts_workflow_queries_by_id: {
    partition: { query_id: 'text' },
    clustering: {},
  },
  ts_workflow_queries_by_workflow: {
    partition: { history_shard_id: 'int', namespace_id: 'uuid', workflow_id: 'text', run_id: 'uuid' },
    clustering: { created_at: 'bigint', query_id: 'text' },
  },
  ts_workflow_queries_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', bucket: 'int' },
    clustering: { query_id: 'text' },
  },
  ts_task_queue_configs_by_namespace: {
    partition: { namespace_id: 'uuid', task_queue: 'text' },
    clustering: { task_queue_type: 'int' },
  },
  ts_worker_deployments_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: { deployment_name: 'text' },
  },
  ts_worker_deployment_versions_by_deployment: {
    partition: { namespace_id: 'uuid', deployment_name: 'text' },
    clustering: { build_id: 'text' },
  },
  ts_worker_deployment_pollers_by_version: {
    partition: { namespace_id: 'uuid', deployment_name: 'text', build_id: 'text' },
    clustering: { task_queue: 'text', task_queue_type: 'int', worker_instance_key: 'text' },
  },
  ts_worker_deployment_pollers_by_queue: {
    partition: { namespace_id: 'uuid', task_queue: 'text', task_queue_type: 'int', bucket: 'int' },
    clustering: {
      deployment_name: 'text', build_id: 'text', deployment_create_request_id: 'text', worker_instance_key: 'text',
    },
  },
  ts_worker_deployment_poller_queue_index_migrations: {
    partition: { migration_id: 'text' },
    clustering: {},
  },
  ts_worker_versioning_by_queue: {
    partition: { namespace_id: 'uuid' },
    clustering: { task_queue: 'text' },
  },
  ts_worker_build_id_pollers_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', bucket: 'int' },
    clustering: { task_queue: 'text', build_id: 'text', task_queue_type: 'int', worker_instance_key: 'text' },
  },
  ts_worker_heartbeats_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', bucket: 'int' },
    clustering: { worker_instance_key: 'text' },
  },
  ts_worker_heartbeat_groups_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', bucket: 'int' },
    clustering: { worker_grouping_key: 'text' },
  },
  ts_worker_heartbeat_groups_by_expiry: {
    partition: { bucket: 'int' },
    clustering: { lease_expires_at: 'bigint', namespace_id: 'uuid', worker_grouping_key: 'text', revision: 'bigint' },
  },
  ts_task_queue_pollers_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', bucket: 'int' },
    clustering: { task_queue: 'text', task_queue_type: 'int', worker_instance_key: 'text' },
  },
  ts_worker_configs_by_resource: {
    partition: { namespace_id: 'uuid', resource_id: 'text' },
    clustering: { worker_instance_key: 'text' },
  },
  ts_nexus_endpoint_entries: {
    partition: { partition_id: 'int' },
    clustering: { row_kind: 'tinyint', entry_key: 'text' },
  },
  ts_workflow_visibility_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', bucket: 'int' },
    clustering: { workflow_id: 'text', run_id: 'uuid' },
  },
  ts_workflow_update_admissions_by_shard: {
    partition: { history_shard_id: 'int' },
    clustering: { namespace_id: 'uuid', workflow_id: 'text', run_id: 'uuid', update_id: 'text' },
  },
  ts_workflow_update_admission_index_versions: {
    partition: { shard_id: 'int' },
    clustering: {},
  },
  ts_workflow_sticky_queues_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', queue_kind: 'tinyint', queue_name: 'text', bucket: 'int' },
    clustering: { workflow_id: 'text', run_id: 'uuid' },
  },
  ts_workflow_sticky_queue_index_state: {
    partition: { namespace_id: 'uuid' },
    clustering: {},
  },
  ts_workflow_visibility_sort_by_attribute_bucket_v2: {
    partition: {
      namespace_id: 'uuid', dataset: 'tinyint', attribute_name: 'text', attribute_type: 'int', bucket: 'int',
    },
    clustering: { sort_value: 'text', workflow_id: 'text', run_id: 'uuid' },
  },
  ts_workflow_visibility_sort_index_state: {
    partition: { namespace_id: 'uuid' },
    clustering: {},
  },
  ts_workflow_visibility_sort_index_locks_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: {},
  },
  ts_workflow_archived_visibility_sort_index_state: {
    partition: { namespace_id: 'uuid' },
    clustering: {},
  },
  ts_workflow_archived_keys_by_namespace_bucket: {
    partition: { namespace_id: 'uuid', bucket: 'int' },
    clustering: { workflow_id: 'text', run_id: 'uuid' },
  },
  ts_batch_operations_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: { row_kind: 'tinyint', entry_key: 'text' },
  },
  ts_worker_versioning_projection_work: {
    partition: { bucket: 'int' },
    clustering: { available_at: 'bigint', namespace_id: 'uuid', task_queue: 'text', revision: 'bigint' },
  },
  ts_workflow_rules_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: { rule_id: 'text' },
  },
  ts_workflow_rule_write_locks_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: {},
  },
  ts_workflow_rule_expirations_by_bucket: {
    partition: { bucket: 'int' },
    clustering: { expiration_time: 'bigint', namespace_id: 'uuid', rule_id: 'text' },
  },
  ts_custom_search_attributes_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: {},
  },
  ts_workflow_rule_requests_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: { create_request_id: 'text' },
  },
  ts_workflow_rule_applications_by_rule: {
    partition: { namespace_id: 'uuid', rule_id: 'text' },
    clustering: { rule_create_request_id: 'text', workflow_id: 'text', run_id: 'uuid', scheduled_event_id: 'bigint' },
  },
  ts_schedules_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: { schedule_id: 'text' },
  },
  ts_schedules_paused_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: { paused: 'boolean', schedule_id: 'text' },
  },
  ts_schedules_paused_index_state_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: {},
  },
  ts_schedules_due_by_namespace: {
    partition: { namespace_id: 'uuid' },
    clustering: { next_action_time: 'bigint', schedule_id: 'text' },
  },
  ts_test_service_clock: {
    partition: { singleton_id: 'int' },
    clustering: {},
  },
  ts_test_service_sleeps_by_id: {
    partition: { bucket: 'tinyint' },
    clustering: { sleep_id: 'text' },
  },
  ts_test_service_sleeps_by_time: {
    partition: { bucket: 'tinyint' },
    clustering: { target_time: 'bigint', sleep_id: 'text' },
  },
};

function normalizedCqlType(type: string): string {
  const normalized = type.toLowerCase().replaceAll(' ', '');
  return normalized === 'varchar' ? 'text' : normalized;
}

function validatePrimaryKey(
  keyspace: string,
  tableName: string,
  columns: Map<string, CassandraHistoryColumn>,
  expected: { partition: Record<string, string>; clustering: Record<string, string> },
): void {
  const ordered = (kind: string): string[] => [...columns.entries()]
    .filter(([, column]) => column.kind === kind)
    .sort((left, right) => left[1].position - right[1].position)
    .map(([name]) => name);
  const actualPartition = ordered('partition_key');
  const actualClustering = ordered('clustering');
  const expectedPartition = Object.keys(expected.partition);
  const expectedClustering = Object.keys(expected.clustering);
  if (actualPartition.join('\0') !== expectedPartition.join('\0') ||
    actualClustering.join('\0') !== expectedClustering.join('\0')) {
    const actual = [...actualPartition, ...actualClustering].join(', ') || '(none)';
    const wanted = [...expectedPartition, ...expectedClustering].join(', ');
    throw new Error(`Cassandra keyspace ${keyspace} table ${tableName} has primary key (${actual}); expected (${wanted})`);
  }
  for (const [kind, names] of [['partition_key', expectedPartition], ['clustering', expectedClustering]] as const) {
    names.forEach((columnName, position) => {
      const column = columns.get(columnName);
      if (column?.kind !== kind || column.position !== position) {
        throw new Error(`Cassandra keyspace ${keyspace} table ${tableName} key column ${columnName} has invalid ${kind} position`);
      }
    });
  }
  for (const [columnName, expectedType] of Object.entries({ ...expected.partition, ...expected.clustering })) {
    const actualType = columns.get(columnName)?.type;
    if (!actualType || normalizedCqlType(actualType) !== expectedType) {
      throw new Error(`Cassandra keyspace ${keyspace} table ${tableName} key column ${columnName} has type ${actualType ?? 'unknown'}; expected ${expectedType}`);
    }
  }
}

/** Verifies the Cassandra tables and user type used by the History primitives. */
export async function verifyCassandraHistorySchema(connection: CassandraConnection): Promise<void> {
  const [columnResult, typeResult] = await Promise.all([
    connection.execute(
      'SELECT table_name, column_name, kind, position, type FROM system_schema.columns WHERE keyspace_name = ?',
      [connection.keyspace],
    ),
    connection.execute(
      'SELECT field_names FROM system_schema.types WHERE keyspace_name = ? AND type_name = ?',
      [connection.keyspace, 'serialized_event_batch'],
    ),
  ]);
  const columns = new Map<string, Map<string, CassandraHistoryColumn>>();
  for (const row of columnResult.rows) {
    const tableName = String(row.table_name ?? '');
    const columnName = String(row.column_name ?? '');
    if (!tableName || !columnName) continue;
    const kind = String(row.kind ?? '');
    const position = Number(row.position);
    const type = String(row.type ?? '');
    const tableColumns = columns.get(tableName) ?? new Map<string, CassandraHistoryColumn>();
    tableColumns.set(columnName, { kind, position, type });
    columns.set(tableName, tableColumns);
  }
  for (const [tableName, requiredColumns] of Object.entries(requiredHistoryColumns)) {
    const availableColumns = columns.get(tableName);
    const missing = requiredColumns.filter(columnName => !availableColumns?.has(columnName));
    if (missing.length > 0) {
      throw new Error(`Cassandra keyspace ${connection.keyspace} table ${tableName} is missing columns: ${missing.join(', ')}`);
    }
    validatePrimaryKey(connection.keyspace, tableName, availableColumns!, requiredHistoryPrimaryKeys[tableName]!);
  }
  const rawFields = typeResult.rows[0]?.field_names;
  const fieldNames = Array.isArray(rawFields) ? rawFields.map(String) : [];
  const expectedFields = ['encoding_type', 'version', 'data'];
  if (fieldNames.length !== expectedFields.length || fieldNames.some((field, index) => field !== expectedFields[index])) {
    throw new Error(`Cassandra keyspace ${connection.keyspace} has an incompatible serialized_event_batch type`);
  }
}

/** Creates and verifies the Cassandra tables used by the History primitives. */
export async function initializeCassandraHistorySchema(connection: CassandraConnection): Promise<void> {
  for (const statement of historySchemaStatements) {
    await connection.execute(statement, [], { prepare: false });
  }
  await verifyCassandraHistorySchema(connection);
}
