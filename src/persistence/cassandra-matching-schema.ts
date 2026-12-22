import type { CassandraConnection } from './cassandra.js';

const compaction = " WITH compaction = { 'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy' }";

const matchingSchemaStatements = [
  `CREATE TABLE IF NOT EXISTS ts_matching_schema_migrations (
    migration_id text,
    completed_at timestamp,
    PRIMARY KEY ((migration_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_cluster_config (
    config_id int,
    history_shard_count int,
    history_shard_hash_algorithm text,
    PRIMARY KEY ((config_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_store_state (
    state_id int,
    bootstrap_complete boolean,
    partition_count int,
    PRIMARY KEY ((state_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_user_data (
    namespace_id text,
    task_queue text,
    version bigint,
    data_base64 text,
    updated_at bigint,
    PRIMARY KEY ((namespace_id), task_queue)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_user_data_outbox (
    namespace_id text,
    task_queue text,
    revision bigint,
    sent_revision bigint,
    user_data_version bigint,
    data_base64 text,
    user_data_updated_at bigint,
    prepared boolean,
    attempts int,
    available_at bigint,
    lease_until bigint,
    last_error text,
    PRIMARY KEY ((namespace_id), task_queue)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_worker_versioning_projection (
    namespace_id text,
    task_queue text,
    source_revision bigint,
    PRIMARY KEY ((namespace_id), task_queue)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_namespace_lifecycle (
    namespace_id text,
    deleted boolean,
    PRIMARY KEY ((namespace_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_namespace_task_queues (
    namespace_id text,
    task_queue text,
    PRIMARY KEY ((namespace_id), task_queue)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_metadata_keys (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    key_kind text,
    key_first bigint,
    key_second bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type), key_kind, key_first, key_second)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_service_hosts (
    membership_partition int,
    host_id text,
    host_name text,
    service_address text,
    lease_until timestamp,
    updated_at timestamp,
    instance_id text,
    PRIMARY KEY ((membership_partition), host_id)
  )`,
  'ALTER TABLE ts_matching_service_hosts ADD IF NOT EXISTS instance_id text',
  `CREATE TABLE IF NOT EXISTS ts_matching_partition_owners (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    owner_id text,
    updated_at timestamp,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type), partition_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_pollers (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    poller_id text,
    host_id text,
    lease_until timestamp,
    history_until timestamp,
    identity text,
    worker_instance_key text,
    host_instance_id text,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type), partition_id, poller_id)
  )`,
  'ALTER TABLE ts_matching_task_pollers ADD IF NOT EXISTS host_instance_id text',
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_locks (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    owner_token text,
    lease_until bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, partition_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_id (
    task_id text,
    revision bigint,
    deleted boolean,
    temporal_task_id bigint,
    namespace_id text,
    poll_namespace_id text,
    workflow_id text,
    run_id text,
    history_shard_id int,
    task_kind text,
    task_queue text,
    scheduled_event_id bigint,
    available_at bigint,
    created_at bigint,
    attempt int,
    priority_key int,
    partition_id int,
    subqueue_index int,
    task_pass bigint,
    fairness_key text,
    fairness_weight double,
    state text,
    task_token text,
    lease_owner text,
    lease_until bigint,
    started_event_id bigint,
    history_revision bigint,
    timeout_type text,
    trigger_event_id bigint,
    query_id text,
    callback_delivery_id text,
    callback_delivery_attempt int,
    reset_attempt boolean,
    versioning_revision_number bigint,
    PRIMARY KEY ((task_id))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_token (
    task_token text,
    task_id text,
    PRIMARY KEY ((task_token))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_workflow (
    history_shard_id int,
    namespace_id text,
    workflow_id text,
    run_id text,
    task_kind text,
    scheduled_event_id bigint,
    task_id text,
    revision bigint,
    PRIMARY KEY ((history_shard_id, namespace_id, workflow_id, run_id), task_kind, scheduled_event_id, task_id, revision)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_queue (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    priority_key int,
    fairness_key text,
    created_at bigint,
    task_id text,
    revision bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, partition_id), priority_key, fairness_key, created_at, task_id, revision)
  ) WITH CLUSTERING ORDER BY (priority_key ASC, fairness_key ASC, created_at ASC, task_id ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_queue_fifo (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    priority_key int,
    created_at bigint,
    task_id text,
    revision bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, partition_id), priority_key, created_at, task_id, revision)
  ) WITH CLUSTERING ORDER BY (priority_key ASC, created_at ASC, task_id ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_queue_backlog (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    priority_key int,
    available_at bigint,
    task_id text,
    revision bigint,
    created_at bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, partition_id), priority_key, available_at, task_id, revision)
  ) WITH CLUSTERING ORDER BY (priority_key ASC, available_at ASC, task_id ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_queue_expiry (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    priority_key int,
    lease_until bigint,
    task_id text,
    revision bigint,
    created_at bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, partition_id), priority_key, lease_until, task_id, revision)
  ) WITH CLUSTERING ORDER BY (priority_key ASC, lease_until ASC, task_id ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_queue_kind_queued (
    namespace_id text,
    task_queue text,
    task_kind text,
    partition_id int,
    task_id text,
    PRIMARY KEY ((namespace_id, task_queue, task_kind, partition_id), task_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_subqueue (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    subqueue_index int,
    task_pass bigint,
    temporal_task_id bigint,
    task_id text,
    revision bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, subqueue_index), task_pass, temporal_task_id, task_id, revision)
  ) WITH CLUSTERING ORDER BY (task_pass ASC, temporal_task_id ASC, task_id ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_state (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    next_subqueue_index int,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_priority_subqueues (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    priority_key int,
    subqueue_index int,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type), priority_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_subqueues (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    subqueue_index int,
    priority_key int,
    ack_pass bigint,
    pending_pass_writes set<text>,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type), subqueue_index)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_fairness_state (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    priority_key int,
    fairness_key text,
    virtual_finish double,
    next_pass bigint,
    updated_at bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, priority_key), fairness_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_fairness_state_v2 (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    partition_id int,
    priority_key int,
    fairness_key text,
    virtual_finish double,
    updated_at bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, partition_id, priority_key), fairness_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_rate_limit_buckets (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    bucket_scope int,
    fairness_key text,
    tokens double,
    updated_at bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, bucket_scope), fairness_key)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_metric_buckets (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    bucket_start bigint,
    priority_key int,
    expires_at bigint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type), bucket_start, priority_key)
  ) WITH CLUSTERING ORDER BY (bucket_start ASC, priority_key ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_metric_events (
    namespace_id text,
    task_queue text,
    task_queue_type int,
    bucket_start bigint,
    priority_key int,
    event_type text,
    event_time bigint,
    event_id text,
    task_id text,
    event_marker tinyint,
    PRIMARY KEY ((namespace_id, task_queue, task_queue_type, bucket_start, priority_key), event_type, event_time, event_id)
  ) WITH CLUSTERING ORDER BY (event_type ASC, event_time ASC, event_id ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_queue_change_versions (
    namespace_id text,
    task_queue text,
    version bigint,
    PRIMARY KEY ((namespace_id, task_queue))
  )`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_state (
    bucket int,
    state text,
    available_at bigint,
    task_id text,
    revision bigint,
    PRIMARY KEY ((bucket, state), available_at, task_id, revision)
  ) WITH CLUSTERING ORDER BY (available_at ASC, task_id ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_tasks_by_expiry (
    bucket int,
    lease_until bigint,
    task_id text,
    revision bigint,
    PRIMARY KEY ((bucket), lease_until, task_id, revision)
  ) WITH CLUSTERING ORDER BY (lease_until ASC, task_id ASC, revision ASC)`,
  `CREATE TABLE IF NOT EXISTS ts_matching_task_user_data_outbox_work (
    bucket int,
    available_at bigint,
    namespace_id text,
    task_queue text,
    revision bigint,
    PRIMARY KEY ((bucket), available_at, namespace_id, task_queue, revision)
  ) WITH CLUSTERING ORDER BY (available_at ASC, namespace_id ASC, task_queue ASC, revision ASC)`,
] as const;

interface CassandraColumn {
  kind: string;
  position: number;
  type: string;
}

interface CassandraPrimaryKey {
  partition: Record<string, string>;
  clustering: Record<string, string>;
}

const requiredColumns: Record<string, readonly string[]> = {
  ts_matching_schema_migrations: ['migration_id', 'completed_at'],
  ts_matching_cluster_config: ['config_id', 'history_shard_count', 'history_shard_hash_algorithm'],
  ts_matching_task_store_state: ['state_id', 'bootstrap_complete', 'partition_count'],
  ts_matching_task_queue_user_data: ['namespace_id', 'task_queue', 'version', 'data_base64', 'updated_at'],
  ts_matching_task_queue_user_data_outbox: [
    'namespace_id', 'task_queue', 'revision', 'sent_revision', 'user_data_version', 'data_base64',
    'user_data_updated_at', 'prepared',
    'attempts', 'available_at', 'lease_until', 'last_error',
  ],
  ts_matching_worker_versioning_projection: ['namespace_id', 'task_queue', 'source_revision'],
  ts_matching_namespace_lifecycle: ['namespace_id', 'deleted'],
  ts_matching_namespace_task_queues: ['namespace_id', 'task_queue'],
  ts_matching_task_queue_metadata_keys: [
    'namespace_id', 'task_queue', 'task_queue_type', 'key_kind', 'key_first', 'key_second',
  ],
  ts_matching_service_hosts: ['membership_partition', 'host_id', 'host_name', 'service_address', 'lease_until', 'updated_at', 'instance_id'],
  ts_matching_partition_owners: ['namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'owner_id', 'updated_at'],
  ts_matching_task_pollers: [
    'namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'poller_id', 'host_id', 'lease_until',
    'history_until', 'identity', 'worker_instance_key', 'host_instance_id',
  ],
  ts_matching_task_queue_locks: ['namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'owner_token', 'lease_until'],
  ts_matching_tasks_by_id: [
    'task_id', 'revision', 'deleted', 'temporal_task_id', 'namespace_id', 'poll_namespace_id', 'workflow_id', 'run_id',
    'history_shard_id', 'task_kind', 'task_queue', 'scheduled_event_id', 'available_at', 'created_at', 'attempt',
    'priority_key', 'partition_id', 'subqueue_index', 'task_pass', 'fairness_key', 'fairness_weight', 'state',
    'task_token', 'lease_owner', 'lease_until', 'started_event_id', 'history_revision', 'timeout_type', 'trigger_event_id',
    'query_id', 'callback_delivery_id', 'callback_delivery_attempt', 'reset_attempt', 'versioning_revision_number',
  ],
  ts_matching_tasks_by_token: ['task_token', 'task_id'],
  ts_matching_tasks_by_workflow: [
    'history_shard_id', 'namespace_id', 'workflow_id', 'run_id', 'task_kind', 'scheduled_event_id', 'task_id', 'revision',
  ],
  ts_matching_tasks_by_queue: [
    'namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'priority_key', 'fairness_key', 'created_at', 'task_id', 'revision',
  ],
  ts_matching_tasks_by_queue_fifo: [
    'namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'priority_key', 'created_at', 'task_id', 'revision',
  ],
  ts_matching_tasks_by_queue_backlog: [
    'namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'priority_key', 'available_at', 'task_id',
    'revision', 'created_at',
  ],
  ts_matching_tasks_by_queue_expiry: [
    'namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'priority_key', 'lease_until', 'task_id',
    'revision', 'created_at',
  ],
  ts_matching_tasks_by_queue_kind_queued: [
    'namespace_id', 'task_queue', 'task_kind', 'partition_id', 'task_id',
  ],
  ts_matching_tasks_by_subqueue: [
    'namespace_id', 'task_queue', 'task_queue_type', 'subqueue_index', 'task_pass', 'temporal_task_id', 'task_id', 'revision',
  ],
  ts_matching_task_queue_state: ['namespace_id', 'task_queue', 'task_queue_type', 'next_subqueue_index'],
  ts_matching_task_priority_subqueues: ['namespace_id', 'task_queue', 'task_queue_type', 'priority_key', 'subqueue_index'],
  ts_matching_task_subqueues: [
    'namespace_id', 'task_queue', 'task_queue_type', 'subqueue_index', 'priority_key', 'ack_pass', 'pending_pass_writes',
  ],
  ts_matching_task_fairness_state: [
    'namespace_id', 'task_queue', 'task_queue_type', 'priority_key', 'fairness_key', 'virtual_finish', 'next_pass', 'updated_at',
  ],
  ts_matching_task_fairness_state_v2: [
    'namespace_id', 'task_queue', 'task_queue_type', 'partition_id', 'priority_key', 'fairness_key', 'virtual_finish', 'updated_at',
  ],
  ts_matching_task_rate_limit_buckets: [
    'namespace_id', 'task_queue', 'task_queue_type', 'bucket_scope', 'fairness_key', 'tokens', 'updated_at',
  ],
  ts_matching_task_queue_metric_buckets: [
    'namespace_id', 'task_queue', 'task_queue_type', 'bucket_start', 'priority_key', 'expires_at',
  ],
  ts_matching_task_queue_metric_events: [
    'namespace_id', 'task_queue', 'task_queue_type', 'bucket_start', 'priority_key', 'event_type', 'event_time',
    'event_id', 'task_id', 'event_marker',
  ],
  ts_matching_task_queue_change_versions: ['namespace_id', 'task_queue', 'version'],
  ts_matching_tasks_by_state: ['bucket', 'state', 'available_at', 'task_id', 'revision'],
  ts_matching_tasks_by_expiry: ['bucket', 'lease_until', 'task_id', 'revision'],
  ts_matching_task_user_data_outbox_work: ['bucket', 'available_at', 'namespace_id', 'task_queue', 'revision'],
};

const requiredPrimaryKeys: Record<string, CassandraPrimaryKey> = {
  ts_matching_schema_migrations: { partition: { migration_id: 'text' }, clustering: {} },
  ts_matching_cluster_config: { partition: { config_id: 'int' }, clustering: {} },
  ts_matching_task_store_state: { partition: { state_id: 'int' }, clustering: {} },
  ts_matching_task_queue_user_data: { partition: { namespace_id: 'text' }, clustering: { task_queue: 'text' } },
  ts_matching_task_queue_user_data_outbox: { partition: { namespace_id: 'text' }, clustering: { task_queue: 'text' } },
  ts_matching_worker_versioning_projection: { partition: { namespace_id: 'text' }, clustering: { task_queue: 'text' } },
  ts_matching_namespace_lifecycle: { partition: { namespace_id: 'text' }, clustering: {} },
  ts_matching_namespace_task_queues: { partition: { namespace_id: 'text' }, clustering: { task_queue: 'text' } },
  ts_matching_task_queue_metadata_keys: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int' },
    clustering: { key_kind: 'text', key_first: 'bigint', key_second: 'bigint' },
  },
  ts_matching_service_hosts: { partition: { membership_partition: 'int' }, clustering: { host_id: 'text' } },
  ts_matching_partition_owners: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int' }, clustering: { partition_id: 'int' },
  },
  ts_matching_task_pollers: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int' },
    clustering: { partition_id: 'int', poller_id: 'text' },
  },
  ts_matching_task_queue_locks: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', partition_id: 'int' }, clustering: {},
  },
  ts_matching_tasks_by_id: { partition: { task_id: 'text' }, clustering: {} },
  ts_matching_tasks_by_token: { partition: { task_token: 'text' }, clustering: {} },
  ts_matching_tasks_by_workflow: {
    partition: { history_shard_id: 'int', namespace_id: 'text', workflow_id: 'text', run_id: 'text' },
    clustering: { task_kind: 'text', scheduled_event_id: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_tasks_by_queue: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', partition_id: 'int' },
    clustering: { priority_key: 'int', fairness_key: 'text', created_at: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_tasks_by_queue_fifo: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', partition_id: 'int' },
    clustering: { priority_key: 'int', created_at: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_tasks_by_queue_backlog: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', partition_id: 'int' },
    clustering: { priority_key: 'int', available_at: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_tasks_by_queue_expiry: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', partition_id: 'int' },
    clustering: { priority_key: 'int', lease_until: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_tasks_by_queue_kind_queued: {
    partition: { namespace_id: 'text', task_queue: 'text', task_kind: 'text', partition_id: 'int' },
    clustering: { task_id: 'text' },
  },
  ts_matching_tasks_by_subqueue: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', subqueue_index: 'int' },
    clustering: { task_pass: 'bigint', temporal_task_id: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_task_queue_state: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int' }, clustering: {},
  },
  ts_matching_task_priority_subqueues: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int' }, clustering: { priority_key: 'int' },
  },
  ts_matching_task_subqueues: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int' }, clustering: { subqueue_index: 'int' },
  },
  ts_matching_task_fairness_state: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', priority_key: 'int' },
    clustering: { fairness_key: 'text' },
  },
  ts_matching_task_fairness_state_v2: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', partition_id: 'int', priority_key: 'int' },
    clustering: { fairness_key: 'text' },
  },
  ts_matching_task_rate_limit_buckets: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', bucket_scope: 'int' },
    clustering: { fairness_key: 'text' },
  },
  ts_matching_task_queue_metric_buckets: {
    partition: { namespace_id: 'text', task_queue: 'text', task_queue_type: 'int' },
    clustering: { bucket_start: 'bigint', priority_key: 'int' },
  },
  ts_matching_task_queue_metric_events: {
    partition: {
      namespace_id: 'text', task_queue: 'text', task_queue_type: 'int', bucket_start: 'bigint', priority_key: 'int',
    },
    clustering: { event_type: 'text', event_time: 'bigint', event_id: 'text' },
  },
  ts_matching_task_queue_change_versions: {
    partition: { namespace_id: 'text', task_queue: 'text' }, clustering: {},
  },
  ts_matching_tasks_by_state: {
    partition: { bucket: 'int', state: 'text' }, clustering: { available_at: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_tasks_by_expiry: {
    partition: { bucket: 'int' }, clustering: { lease_until: 'bigint', task_id: 'text', revision: 'bigint' },
  },
  ts_matching_task_user_data_outbox_work: {
    partition: { bucket: 'int' },
    clustering: { available_at: 'bigint', namespace_id: 'text', task_queue: 'text', revision: 'bigint' },
  },
};

function normalizedCqlType(type: string): string {
  const normalized = type.toLowerCase().replaceAll(' ', '');
  return normalized === 'varchar' ? 'text' : normalized;
}

function validatePrimaryKey(
  keyspace: string,
  tableName: string,
  columns: Map<string, CassandraColumn>,
  expected: CassandraPrimaryKey,
): void {
  const ordered = (kind: string): string[] => [...columns.entries()]
    .filter(([, column]) => column.kind === kind)
    .sort((left, right) => left[1].position - right[1].position)
    .map(([name]) => name);
  const partitionColumns = Object.keys(expected.partition);
  const clusteringColumns = Object.keys(expected.clustering);
  const actualPartition = ordered('partition_key');
  const actualClustering = ordered('clustering');
  if (actualPartition.join('\0') !== partitionColumns.join('\0') ||
    actualClustering.join('\0') !== clusteringColumns.join('\0')) {
    const actual = [...actualPartition, ...actualClustering].join(', ') || '(none)';
    const wanted = [...partitionColumns, ...clusteringColumns].join(', ');
    throw new Error(`Cassandra keyspace ${keyspace} table ${tableName} has primary key (${actual}); expected (${wanted})`);
  }
  for (const [kind, names] of [['partition_key', partitionColumns], ['clustering', clusteringColumns]] as const) {
    names.forEach((name, position) => {
      const column = columns.get(name);
      if (column?.kind !== kind || column.position !== position) {
        throw new Error(`Cassandra keyspace ${keyspace} table ${tableName} key column ${name} has invalid ${kind} position`);
      }
    });
  }
  for (const [name, expectedType] of Object.entries({ ...expected.partition, ...expected.clustering })) {
    const actualType = columns.get(name)?.type;
    if (!actualType || normalizedCqlType(actualType) !== expectedType) {
      throw new Error(`Cassandra keyspace ${keyspace} table ${tableName} key column ${name} has type ${actualType ?? 'unknown'}; expected ${expectedType}`);
    }
  }
}

/** Creates the additive Cassandra tables used by the TypeScript Matching store. */
export async function initializeCassandraMatchingSchema(connection: CassandraConnection): Promise<void> {
  for (const statement of matchingSchemaStatements) {
    const withCompaction = statement.startsWith('CREATE TABLE ')
      ? statement.includes(' WITH CLUSTERING ORDER BY ')
        ? `${statement}${compaction.replace(' WITH ', ' AND ')}`
        : `${statement}${compaction}`
      : statement;
    await connection.execute(withCompaction, [], { prepare: false });
  }
  const outboxColumns = await connection.execute(`SELECT column_name FROM system_schema.columns
    WHERE keyspace_name = ? AND table_name = ?`, [connection.keyspace, 'ts_matching_task_queue_user_data_outbox']);
  const existingColumns = new Set(outboxColumns.rows.map(row => String(row.column_name)));
  if (!existingColumns.has('user_data_updated_at')) {
    await connection.execute('ALTER TABLE ts_matching_task_queue_user_data_outbox ADD IF NOT EXISTS user_data_updated_at bigint', [],
      { prepare: false });
  }
  if (!existingColumns.has('prepared')) {
    await connection.execute('ALTER TABLE ts_matching_task_queue_user_data_outbox ADD IF NOT EXISTS prepared boolean', [],
      { prepare: false });
  }
  const subqueueColumns = await connection.execute(`SELECT column_name FROM system_schema.columns
    WHERE keyspace_name = ? AND table_name = ?`, [connection.keyspace, 'ts_matching_task_subqueues']);
  const existingSubqueueColumns = new Set(subqueueColumns.rows.map(row => String(row.column_name)));
  if (!existingSubqueueColumns.has('pending_pass_writes')) {
    await connection.execute('ALTER TABLE ts_matching_task_subqueues ADD IF NOT EXISTS pending_pass_writes set<text>', [],
      { prepare: false });
  }
  const pollerColumns = await connection.execute(`SELECT column_name FROM system_schema.columns
    WHERE keyspace_name = ? AND table_name = ?`, [connection.keyspace, 'ts_matching_task_pollers']);
  const existingPollerColumns = new Set(pollerColumns.rows.map(row => String(row.column_name)));
  if (!existingPollerColumns.has('identity')) {
    await connection.execute('ALTER TABLE ts_matching_task_pollers ADD IF NOT EXISTS identity text', [], { prepare: false });
  }
  if (!existingPollerColumns.has('worker_instance_key')) {
    await connection.execute('ALTER TABLE ts_matching_task_pollers ADD IF NOT EXISTS worker_instance_key text', [], { prepare: false });
  }
  if (!existingPollerColumns.has('history_until')) {
    await connection.execute('ALTER TABLE ts_matching_task_pollers ADD IF NOT EXISTS history_until timestamp', [], { prepare: false });
  }
  await verifyCassandraMatchingSchema(connection);
}

/** Verifies Matching extension tables without changing Temporal's official Cassandra tables. */
export async function verifyCassandraMatchingSchema(connection: CassandraConnection): Promise<void> {
  const columnResult = await connection.execute(
    'SELECT table_name, column_name, kind, position, type FROM system_schema.columns WHERE keyspace_name = ?',
    [connection.keyspace],
  );
  const columns = new Map<string, Map<string, CassandraColumn>>();
  for (const row of columnResult.rows) {
    const tableName = String(row.table_name ?? '');
    const columnName = String(row.column_name ?? '');
    if (!tableName || !columnName) continue;
    const tableColumns = columns.get(tableName) ?? new Map<string, CassandraColumn>();
    tableColumns.set(columnName, {
      kind: String(row.kind ?? ''),
      position: Number(row.position),
      type: String(row.type ?? ''),
    });
    columns.set(tableName, tableColumns);
  }

  for (const [tableName, names] of Object.entries(requiredColumns)) {
    const available = columns.get(tableName);
    const missing = names.filter(name => !available?.has(name));
    if (missing.length > 0) {
      throw new Error(`Cassandra keyspace ${connection.keyspace} table ${tableName} is missing columns: ${missing.join(', ')}`);
    }
    validatePrimaryKey(connection.keyspace, tableName, available!, requiredPrimaryKeys[tableName]!);
  }
}
