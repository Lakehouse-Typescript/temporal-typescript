import { createHash } from 'node:crypto';
import type { Pool as MySqlPool, PoolConnection } from 'mysql2/promise';
import { normalizeSqlParameters } from './sql-parameters.js';
import { compareStringsOrdinal } from '../string-order.js';

/**
 * Revision of the DDL translation below. It salts the History schema fingerprint, so bump it whenever
 * a change here should alter the schema of existing MySQL databases (new or different indexes,
 * column types, collations, triggers): the next start then re-runs schema setup once.
 */
export const MYSQL_PG_COMPAT_SCHEMA_REVISION = 8;
export const MYSQL_TEXT_COLLATION = 'utf8mb4_0900_bin';
const mysqlSchemaMigrationLockKey = createHash('sha256').update('temporal-typescript-mysql-schema-migration').digest('hex');
const mysqlTransactionLockTimeoutSeconds = 60;
// MySQL uses a negative timeout to wait for schema work of any duration.
const mysqlSchemaLockTimeoutSeconds = -1;

const wideIdTextColumns = new Set([
  'activity_type', 'archetype_id', 'build_id', 'business_id', 'callback_delivery_id', 'create_request_id',
  'deployment_name', 'error_reason', 'failure_reason', 'id', 'identity', 'job_id', 'marker_name', 'namespace_id',
  'poll_namespace_id', 'query_id', 'reason', 'request_id', 'resource_id', 'rule_id', 'run_id', 'schedule_id',
  'signal_name', 'sticky_task_queue', 'task_id', 'task_queue', 'timer_id', 'workflow_id', 'workflow_type',
]);
const compactTextColumns = new Set([
  'cluster_id', 'cluster_name', 'history_shard_hash_algorithm', 'host_id', 'host_instance_id', 'instance_id',
  'migration_id', 'name', 'owner_id',
  'sleep_id', 'task_token',
]);
const historySchemaTables = new Set([
  'activity_execution_options', 'activity_execution_requests', 'activity_execution_states', 'activity_heartbeats',
  'activity_pause_states', 'archived_workflow_events', 'archived_workflow_executions', 'archived_workflow_history_batches',
  'frontend_service_hosts',
  'history_cluster_config', 'history_hosts', 'history_shards',
  'archived_workflow_search_attribute_values', 'batch_operations', 'callback_deliveries',
  'cassandra_history_outbox',
  'cassandra_history_deletion_outbox',
  'chasm_execution_visibility', 'chasm_executions', 'chasm_nodes', 'chasm_search_attribute_values', 'cluster_service_members',
  'chasm_tasks', 'chasm_update_requests', 'cluster_custom_search_attributes', 'custom_search_attributes', 'matching_task_outbox',
  'matching_task_queue_user_data_replication_outbox',
  'matching_worker_versioning_projection',
  'inbound_task_queue_user_data_replication_outbox', 'namespace_lifecycle', 'namespaces', 'nexus_endpoints',
  'remote_clusters', 'replication_outbox',
  'replication_outbox_sequences', 'replication_snapshot_receipts', 'scheduled_activity_options', 'schedules',
  'task_queue_user_data_replication_sources',
  'task_queue_configs', 'task_queue_fairness_state', 'task_queue_metric_events', 'task_queue_pollers',
  'task_queue_rate_limit_buckets', 'tasks', 'temporal_history_schema_migrations', 'temporal_server_version_info', 'temporal_test_service_clock',
  'temporal_test_service_sleeps', 'temporal_history_sequences', 'worker_build_id_compatibility', 'worker_build_id_pollers',
  'worker_configs', 'worker_deployment_pollers', 'worker_deployment_versions', 'worker_deployments',
  'worker_heartbeat_groups', 'worker_heartbeats',
  'worker_versioning_projection_outbox', 'worker_versioning_rules', 'workflow_events', 'workflow_executions', 'workflow_queries',
  'workflow_buffered_events', 'workflow_history_batches', 'workflow_rule_applications', 'workflow_rules',
  'workflow_search_attribute_values', 'workflow_task_started_events', 'workflow_time_skipping', 'workflow_update_admission_index_versions',
  'workflow_update_admissions', 'workflow_visibility_projection_outbox',
  'workflow_visibility_projection_state',
]);

function isWideIdTextColumn(table: string, column: string): boolean {
  return wideIdTextColumns.has(column.toLowerCase()) || (table.toLowerCase() === 'namespaces' && column.toLowerCase() === 'id');
}

export interface PgCompatibleQueryResult<Row> {
  rows: Row[];
  rowCount: number;
  insertId?: number;
  warningCount?: number;
}

export type MySqlPgQueryInterceptor = (
  connection: PoolConnection,
  sql: string,
  values: readonly unknown[],
) => Promise<PgCompatibleQueryResult<unknown> | undefined>;

/** Runs one statement that is not transaction control (BEGIN/COMMIT/ROLLBACK) or an advisory lock. */
export type MySqlPgStatementExecutor = (
  connection: PoolConnection,
  sql: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
  inTransaction: boolean,
) => Promise<PgCompatibleQueryResult<unknown>>;

export interface MySqlPgCompatiblePoolOptions {
  applicationName: string;
  interceptor?: MySqlPgQueryInterceptor;
  /**
   * Replaces the History statement translation (its schema policy, RETURNING and CTE emulation).
   * Services with a different schema policy, such as Matching, supply their own executor built from
   * the exported translation primitives while sharing the transaction and lock emulation.
   */
  executor?: MySqlPgStatementExecutor;
}

/** Adapts mysql2 connections to the small pg Pool/PoolClient surface used by the stores. */
export class MySqlPgCompatiblePool {
  constructor(
    private readonly pool: MySqlPool,
    private readonly options: MySqlPgCompatiblePoolOptions,
  ) {}

  async query<Row = Record<string, unknown>>(
    sql: string,
    values: readonly unknown[] = [],
  ): Promise<PgCompatibleQueryResult<Row>> {
    const connection = await this.pool.getConnection();
    try {
      return await runStatement<Row>(connection, sql, values, this.options, false);
    } finally {
      connection.release();
    }
  }

  async connect(): Promise<MySqlPgCompatibleClient> {
    return new MySqlPgCompatibleClient(await this.pool.getConnection(), this.options);
  }

  async end(): Promise<void> {
    await this.pool.end();
  }
}

/**
 * A pg PoolClient look-alike over one MySQL connection. It tracks BEGIN/COMMIT/ROLLBACK so that
 * statements emulated with several MySQL statements know whether they already run in a transaction.
 *
 * Transaction-scoped advisory locks are emulated with MySQL named locks (GET_LOCK), keyed by a hash of
 * the PostgreSQL lock key and released at COMMIT/ROLLBACK. Named locks are server-wide while PostgreSQL
 * advisory locks belong to one database, so lock names are scoped to the current database (see
 * `acquireDatabaseScopedLock`): stores on different databases of one server never wait for each other.
 * (Processes built before this scoping used unscoped names, so they do not exclude newer processes on the
 * same database: do not run both versions against one database at once.) Two semantic differences remain:
 * - `pg_advisory_xact_lock_shared` is acquired EXCLUSIVELY: MySQL has no shared named locks, so
 *   holders of a shared lock serialize with each other (not just with exclusive holders). This is
 *   safe but reduces concurrency for code paths that only need a shared lock.
 * - Ordinary locks wait up to 60 seconds. Schema locks wait for the current migration to finish.
 */
export class MySqlPgCompatibleClient {
  /** Held locks: hash of the PostgreSQL lock key → database-scoped MySQL lock name. */
  private readonly advisoryLocks = new Map<string, string>();
  private inTransaction = false;

  constructor(
    private readonly connection: PoolConnection,
    private readonly options: MySqlPgCompatiblePoolOptions,
  ) {}

  async query<Row = Record<string, unknown>>(
    sql: string,
    values: readonly unknown[] = [],
  ): Promise<PgCompatibleQueryResult<Row>> {
    const normalized = sql.trim().toLowerCase();
    if (normalized === 'begin') {
      await this.connection.query('SET TRANSACTION ISOLATION LEVEL READ COMMITTED');
      await this.connection.beginTransaction();
      this.inTransaction = true;
      return { rows: [], rowCount: 0 };
    }
    if (normalized === 'commit') {
      this.inTransaction = false;
      await this.connection.commit();
      await this.releaseAdvisoryLocks();
      return { rows: [], rowCount: 0 };
    }
    if (normalized === 'rollback') {
      this.inTransaction = false;
      await this.connection.rollback();
      await this.releaseAdvisoryLocks();
      return { rows: [], rowCount: 0 };
    }
    if (/^SELECT\s+pg_advisory_xact_lock(?:_shared)?\(/i.test(sql.trim())) {
      const advisoryKey = String(values[0] ?? '');
      const lockKey = createHash('sha256').update(advisoryKey).digest('hex');
      if (this.advisoryLocks.has(lockKey)) return { rows: [], rowCount: 0 };
      const schemaLock = advisoryKey === 'temporal-typescript-history-schema' ||
        advisoryKey === 'temporal-typescript-matching-schema';
      const lockName = await acquireDatabaseScopedLock(this.connection, lockKey,
        schemaLock ? mysqlSchemaLockTimeoutSeconds : mysqlTransactionLockTimeoutSeconds);
      if (!lockName) throw new Error(`Timed out acquiring a MySQL ${this.options.applicationName} transaction lock`);
      this.advisoryLocks.set(lockKey, lockName);
      return { rows: [], rowCount: 0 };
    }
    return runStatement<Row>(this.connection, sql, values, this.options, this.inTransaction);
  }

  release(destroy = false): void {
    if (destroy) this.connection.destroy();
    else this.connection.release();
  }

  private async releaseAdvisoryLocks(): Promise<void> {
    for (const lockName of this.advisoryLocks.values()) {
      await this.connection.query('SELECT RELEASE_LOCK(?)', [lockName]);
    }
    this.advisoryLocks.clear();
  }
}

/**
 * Takes the MySQL named lock for `key` in the connection's current database and returns the lock name to
 * release, or undefined after `timeoutSeconds`. The name is the SHA-256 of the database name and the key:
 * GET_LOCK names are server-wide and at most 64 characters long.
 */
export async function acquireDatabaseScopedLock(
  connection: Pick<PoolConnection, 'query'>,
  key: string,
  timeoutSeconds: number,
): Promise<string | undefined> {
  const lockName = "SHA2(CONCAT_WS(CHAR(0), DATABASE(), ?), 256)";
  const [rows] = await connection.query(`SELECT ${lockName} AS name, GET_LOCK(${lockName}, ?) AS acquired`,
    [key, key, timeoutSeconds]);
  const row = Array.isArray(rows) ? rows[0] as { name?: unknown; acquired?: unknown } | undefined : undefined;
  return Number(row?.acquired) === 1 && typeof row?.name === 'string' ? row.name : undefined;
}

function runStatement<Row>(
  connection: PoolConnection,
  sql: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
  inTransaction: boolean,
): Promise<PgCompatibleQueryResult<Row>> {
  const executor = options.executor ?? executeQuery;
  return executor(connection, sql, values, options, inTransaction) as Promise<PgCompatibleQueryResult<Row>>;
}

interface MySqlHistoryIdColumn {
  table_name: string;
  column_name: string;
  data_type: string;
  character_maximum_length: number | null;
  character_set_name: string | null;
  collation_name: string | null;
  is_nullable: string;
  column_default: unknown;
}

interface MySqlHistoryForeignKeyRow {
  child_table: string;
  constraint_name: string;
  child_column: string;
  parent_table: string;
  parent_column: string;
  ordinal_position: number;
  delete_rule: string;
  update_rule: string;
}

interface MySqlHistoryIndexPart {
  table_name: string;
  index_name: string;
  non_unique: number;
  seq_in_index: number;
  column_name: string | null;
  expression: string | null;
  sub_part: number | null;
  collation: string | null;
  index_type: string;
  data_type: string | null;
  character_maximum_length: number | null;
  character_octet_length: number | null;
  charset_max_bytes: number | null;
}

export async function migrateMySqlHistoryIdSchema(pool: MySqlPool): Promise<void> {
  const connection = await pool.getConnection();
  let lockName: string | undefined;
  let historySchemaLockName: string | undefined;
  let schemaMigrationLockName: string | undefined;
  try {
    lockName = await acquireDatabaseScopedLock(connection, 'temporal-typescript-history-wide-id-schema-v2', mysqlSchemaLockTimeoutSeconds);
    if (!lockName) throw new Error('Timed out acquiring the MySQL History schema migration lock');

    const [historyTables] = await connection.query(`SELECT 1 FROM information_schema.tables
      WHERE table_schema = DATABASE() AND table_name = 'namespaces' LIMIT 1`);
    if (!Array.isArray(historyTables) || historyTables.length === 0) return;

    const historySchemaLockKey = createHash('sha256').update('temporal-typescript-history-schema').digest('hex');
    historySchemaLockName = await acquireDatabaseScopedLock(connection, historySchemaLockKey, mysqlSchemaLockTimeoutSeconds);
    if (!historySchemaLockName) throw new Error('Timed out acquiring the MySQL History schema lock');

    schemaMigrationLockName = await acquireDatabaseScopedLock(connection, mysqlSchemaMigrationLockKey, mysqlSchemaLockTimeoutSeconds);
    if (!schemaMigrationLockName) throw new Error('Timed out acquiring the MySQL History schema migration lock');

    await connection.query(`CREATE TABLE IF NOT EXISTS temporal_history_schema_migrations (
      migration_id VARCHAR(128) NOT NULL PRIMARY KEY,
      completed_at BIGINT NOT NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=${MYSQL_TEXT_COLLATION}`);
    await convertMySqlNoPadTextCollation(connection, historySchemaTables, 'History');
    const [completedRows] = await connection.query(`SELECT migration_id FROM temporal_history_schema_migrations
      WHERE migration_id IN ('history-wide-ids-v2', 'history-index-prefixes-v1')`);
    const completed = new Set(Array.isArray(completedRows)
      ? (completedRows as Array<Record<string, unknown>>).map(row => String(row.migration_id ?? row.MIGRATION_ID))
      : []);
    if (!completed.has('history-wide-ids-v2')) await migrateMySqlHistoryWideIds(connection);
    if (!completed.has('history-index-prefixes-v1')) {
      await rebuildStarvedMySqlHistoryIndexes(connection);
      await connection.query(`INSERT IGNORE INTO temporal_history_schema_migrations(migration_id, completed_at)
        VALUES ('history-index-prefixes-v1', ?)`, [Date.now()]);
    }
  } finally {
    try {
      if (schemaMigrationLockName) await connection.query('SELECT RELEASE_LOCK(?)', [schemaMigrationLockName]);
    } finally {
      try {
        if (historySchemaLockName) await connection.query('SELECT RELEASE_LOCK(?)', [historySchemaLockName]);
      } finally {
        try {
          if (lockName) await connection.query('SELECT RELEASE_LOCK(?)', [lockName]);
        } finally {
          connection.release();
        }
      }
    }
  }
}

/** Aligns service-owned MySQL text columns with PostgreSQL's exact string equality and C ordering. */
async function migrateMySqlNoPadTextCollation(
  connection: PoolConnection,
  serviceTables: ReadonlySet<string>,
  serviceName: string,
): Promise<void> {
  const lockName = await acquireDatabaseScopedLock(connection, mysqlSchemaMigrationLockKey, mysqlSchemaLockTimeoutSeconds);
  if (!lockName) throw new Error(`Timed out acquiring the MySQL ${serviceName} collation migration lock`);
  try {
    await convertMySqlNoPadTextCollation(connection, serviceTables, serviceName);
  } finally {
    await connection.query('SELECT RELEASE_LOCK(?)', [lockName]);
  }
}

async function convertMySqlNoPadTextCollation(
  connection: PoolConnection,
  serviceTables: ReadonlySet<string>,
  serviceName: string,
): Promise<void> {
  const tables = [...serviceTables];
  const placeholders = tables.map(() => '?').join(', ');
  const [columnRows] = await queryInformationSchema(connection, `SELECT table_name, column_name, collation_name
    FROM information_schema.columns WHERE table_schema = DATABASE()
      AND table_name IN (${placeholders}) AND collation_name IS NOT NULL`, tables);
  const columns = Array.isArray(columnRows) ? columnRows as Array<{
    table_name: string; column_name: string; collation_name: string;
  }> : [];
  const columnsToConvert = new Set(columns
    .filter(column => column.collation_name.toLowerCase() !== MYSQL_TEXT_COLLATION)
    .map(column => mySqlColumnKey(column.table_name, column.column_name)));
  const tablesToConvert = new Set([...columnsToConvert].map(key => key.slice(0, key.indexOf('.'))));

  const [tableRows] = await queryInformationSchema(connection, `SELECT table_name, table_collation
    FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'
      AND table_name IN (${placeholders})`, tables);
  const tableCollations = Array.isArray(tableRows) ? tableRows as Array<{
    table_name: string; table_collation: string | null;
  }> : [];
  const tablesNeedingDefault = new Set(tableCollations
    .filter(table => table.table_collation?.toLowerCase() !== MYSQL_TEXT_COLLATION &&
      !tablesToConvert.has(table.table_name.toLowerCase()))
    .map(table => table.table_name.toLowerCase()));
  if (tablesToConvert.size === 0 && tablesNeedingDefault.size === 0) return;

  const affectedForeignKeys = (await readMySqlHistoryForeignKeys(connection)).filter(foreignKey =>
    foreignKey.childColumns.some(column => columnsToConvert.has(mySqlColumnKey(foreignKey.childTable, column))) ||
    foreignKey.parentColumns.some(column => columnsToConvert.has(mySqlColumnKey(foreignKey.parentTable, column))));
  const externalForeignKey = affectedForeignKeys.find(foreignKey =>
    !serviceTables.has(foreignKey.childTable) || !serviceTables.has(foreignKey.parentTable));
  if (externalForeignKey) {
    throw new Error(`MySQL ${serviceName} collation migration found a foreign key outside the service schema: ` +
      `${externalForeignKey.childTable}.${externalForeignKey.constraintName}`);
  }
  for (const foreignKey of affectedForeignKeys) {
    await ensureMySqlForeignKeyTriggers(connection, foreignKey, serviceName);
  }
  for (const foreignKey of affectedForeignKeys) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(foreignKey.childTable)}
      DROP FOREIGN KEY ${quoteIdentifier(foreignKey.constraintName!)}`);
  }

  for (const table of [...tablesToConvert].sort()) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(table)}
      CONVERT TO CHARACTER SET utf8mb4 COLLATE ${MYSQL_TEXT_COLLATION}`);
  }
  for (const table of [...tablesNeedingDefault].sort()) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(table)}
      DEFAULT CHARACTER SET utf8mb4 COLLATE ${MYSQL_TEXT_COLLATION}`);
  }
}

/** Converts one service schema while holding the same advisory lock as its table initialization. */
export async function migrateMySqlNoPadTextCollationSchema(
  pool: MySqlPool,
  serviceTables: ReadonlySet<string>,
  serviceName: string,
  advisoryLockKey: string,
): Promise<void> {
  const connection = await pool.getConnection();
  let lockName: string | undefined;
  try {
    const keyHash = createHash('sha256').update(advisoryLockKey).digest('hex');
    lockName = await acquireDatabaseScopedLock(connection, keyHash, mysqlSchemaLockTimeoutSeconds);
    if (!lockName) throw new Error(`Timed out acquiring the MySQL ${serviceName} schema lock`);
    await migrateMySqlNoPadTextCollation(connection, serviceTables, serviceName);
  } finally {
    try {
      if (lockName) await connection.query('SELECT RELEASE_LOCK(?)', [lockName]);
    } finally {
      connection.release();
    }
  }
}

async function migrateMySqlHistoryWideIds(connection: PoolConnection): Promise<void> {
  const idPlaceholders = [...wideIdTextColumns].map(() => '?').join(', ');
  const [columnRows] = await queryInformationSchema(connection, `SELECT table_name, column_name, data_type, character_maximum_length,
      character_set_name, collation_name, is_nullable, column_default
    FROM information_schema.columns WHERE table_schema = DATABASE()
      AND (column_name IN (${idPlaceholders}) OR (table_name = 'namespaces' AND column_name = 'id'))`,
  [...wideIdTextColumns]);
  const idColumns = Array.isArray(columnRows) ? (columnRows as MySqlHistoryIdColumn[]).filter(column =>
    historySchemaTables.has(column.table_name.toLowerCase()) &&
    isWideIdTextColumn(column.table_name, column.column_name) &&
    /^(?:char|varchar|tinytext|text|mediumtext|longtext)$/i.test(column.data_type)) : [];
  const columnsToWiden = new Set(idColumns
    .filter(column => /^(?:char|varchar)$/i.test(column.data_type) &&
      column.character_maximum_length != null && Number(column.character_maximum_length) < 1000)
    .map(column => mySqlColumnKey(column.table_name, column.column_name)));
  const foreignKeys = await readMySqlHistoryForeignKeys(connection);
  const affectedForeignKeys = foreignKeys.filter(foreignKey =>
    foreignKey.childColumns.some((column, index) =>
      columnsToWiden.has(mySqlColumnKey(foreignKey.childTable, column)) ||
      columnsToWiden.has(mySqlColumnKey(foreignKey.parentTable, foreignKey.parentColumns[index]!))));
  const externalForeignKey = affectedForeignKeys.find(foreignKey =>
    !historySchemaTables.has(foreignKey.childTable) || !historySchemaTables.has(foreignKey.parentTable));
  if (externalForeignKey) {
    throw new Error(`MySQL History wide-ID migration found a foreign key outside the service schema: ${externalForeignKey.childTable}.${externalForeignKey.constraintName}`);
  }
  for (const foreignKey of affectedForeignKeys) await ensureMySqlForeignKeyTriggers(connection, foreignKey);
  for (const foreignKey of affectedForeignKeys) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(foreignKey.childTable)}
      DROP FOREIGN KEY ${quoteIdentifier(foreignKey.constraintName!)}`);
  }

  await migrateOversizedMySqlHistoryIndexes(connection);
  for (const column of idColumns) await widenMySqlHistoryIdColumn(connection, column);
  await connection.query(`INSERT IGNORE INTO temporal_history_schema_migrations(migration_id, completed_at)
    VALUES ('history-wide-ids-v2', ?)`, [Date.now()]);
}

/**
 * Rebuilds non-unique indexes whose string key parts were cut to prefixes too short to be useful (an
 * earlier prefix-reduction algorithm shrank trailing parts to a single character). Each such index is
 * recreated with fair prefixes under a temporary name, then swapped in place.
 */
async function rebuildStarvedMySqlHistoryIndexes(connection: PoolConnection): Promise<void> {
  for (const parts of (await readMySqlHistoryIndexes(connection)).values()) {
    const first = parts[0]!;
    if (!historySchemaTables.has(first.table_name.toLowerCase()) || first.index_name === 'PRIMARY') continue;
    if (Number(first.non_unique) === 0 || first.index_type.toUpperCase() !== 'BTREE') continue;
    const starved = parts.some(part => part.column_name && part.sub_part != null && isStringMySqlType(part.data_type) &&
      Number(part.sub_part) < Math.min(MYSQL_MIN_USEFUL_PREFIX_CHARS, Number(part.character_maximum_length ?? Infinity)));
    if (!starved) continue;
    warnMySqlIndex(`rebuilding index ${first.table_name}.${first.index_name} whose key prefixes were too short to be useful`);
    await replaceOversizedMySqlNonUniqueIndex(connection, parts);
  }
}

function mySqlColumnKey(table: string, column: string): string {
  return `${table.toLowerCase()}.${column.toLowerCase()}`;
}

async function readMySqlHistoryForeignKeys(
  connection: PoolConnection,
): Promise<Array<MySqlForeignKeyDefinition & { constraintName: string }>> {
  const [rows] = await queryInformationSchema(connection, `SELECT key_usage.table_name AS child_table,
      key_usage.constraint_name, key_usage.column_name AS child_column,
      key_usage.referenced_table_name AS parent_table,
      key_usage.referenced_column_name AS parent_column, key_usage.ordinal_position,
      referential.delete_rule, referential.update_rule
    FROM information_schema.key_column_usage AS key_usage
    JOIN information_schema.referential_constraints AS referential
      ON referential.constraint_schema = key_usage.constraint_schema
      AND referential.table_name = key_usage.table_name
      AND referential.constraint_name = key_usage.constraint_name
    WHERE key_usage.constraint_schema = DATABASE() AND key_usage.referenced_table_name IS NOT NULL
    ORDER BY key_usage.table_name, key_usage.constraint_name, key_usage.ordinal_position`);
  if (!Array.isArray(rows)) return [];

  const grouped = new Map<string, Array<MySqlHistoryForeignKeyRow>>();
  for (const row of rows as MySqlHistoryForeignKeyRow[]) {
    const key = `${row.child_table}:${row.constraint_name}`;
    const group = grouped.get(key) ?? [];
    group.push(row);
    grouped.set(key, group);
  }
  return [...grouped.values()].map(group => {
    const first = group[0]!;
    const normalizeAction = (action: unknown): MySqlReferentialAction => {
      const value = String(action ?? 'RESTRICT').toUpperCase().replace(/\s+/g, ' ');
      if (value === 'CASCADE' || value === 'SET NULL') return value;
      return 'RESTRICT';
    };
    return {
      childTable: first.child_table.toLowerCase(),
      childColumns: group.map(row => row.child_column),
      parentTable: first.parent_table.toLowerCase(),
      parentColumns: group.map(row => row.parent_column),
      onDelete: normalizeAction(first.delete_rule),
      onUpdate: normalizeAction(first.update_rule),
      constraintName: first.constraint_name,
    };
  });
}

async function widenMySqlHistoryIdColumn(
  connection: PoolConnection,
  column: MySqlHistoryIdColumn,
): Promise<void> {
  if (!/^(?:char|varchar)$/i.test(column.data_type) || column.character_maximum_length == null ||
    Number(column.character_maximum_length) >= 1000) return;
  const charset = column.character_set_name ? ` CHARACTER SET ${column.character_set_name}` : '';
  const collation = column.collation_name ? ` COLLATE ${column.collation_name}` : '';
  const nullability = column.is_nullable === 'NO' ? ' NOT NULL' : ' NULL';
  let defaultValue = '';
  if (column.column_default === null || column.column_default === undefined) {
    if (column.is_nullable !== 'NO') defaultValue = ' DEFAULT NULL';
  } else if (typeof column.column_default === 'string') {
    const hexDefault = Buffer.from(column.column_default, 'utf8').toString('hex');
    defaultValue = ` DEFAULT (CONVERT(X'${hexDefault}' USING utf8mb4))`;
  } else if (typeof column.column_default === 'number' || typeof column.column_default === 'bigint') {
    defaultValue = ` DEFAULT ${column.column_default}`;
  } else {
    throw new Error(`MySQL History migration cannot preserve the default for ${column.table_name}.${column.column_name}`);
  }
  await connection.query(`ALTER TABLE ${quoteIdentifier(column.table_name)} MODIFY COLUMN ${quoteIdentifier(column.column_name)}
    VARCHAR(1000)${charset}${collation}${nullability}${defaultValue}`);
}

async function readMySqlHistoryIndexes(connection: PoolConnection): Promise<Map<string, MySqlHistoryIndexPart[]>> {
  const [rows] = await queryInformationSchema(connection, `SELECT statistics.table_name, statistics.index_name, statistics.non_unique,
      statistics.seq_in_index, statistics.column_name, statistics.expression, statistics.sub_part,
      statistics.collation, statistics.index_type, columns.data_type, columns.character_maximum_length,
      columns.character_octet_length, character_sets.maxlen AS charset_max_bytes
    FROM information_schema.statistics AS statistics
    LEFT JOIN information_schema.columns AS columns
      ON columns.table_schema = statistics.table_schema AND columns.table_name = statistics.table_name
      AND columns.column_name = statistics.column_name
    LEFT JOIN information_schema.character_sets AS character_sets
      ON character_sets.character_set_name = columns.character_set_name
    WHERE statistics.table_schema = DATABASE()
    ORDER BY statistics.table_name, statistics.index_name, statistics.seq_in_index`);
  const indexes = new Map<string, MySqlHistoryIndexPart[]>();
  if (!Array.isArray(rows)) return indexes;
  for (const row of rows as MySqlHistoryIndexPart[]) {
    const key = `${row.table_name}:${row.index_name}`;
    const index = indexes.get(key) ?? [];
    index.push(row);
    indexes.set(key, index);
  }
  return indexes;
}

async function migrateOversizedMySqlHistoryIndexes(connection: PoolConnection): Promise<void> {
  for (const parts of (await readMySqlHistoryIndexes(connection)).values()) {
    const first = parts[0]!;
    if (!historySchemaTables.has(first.table_name.toLowerCase())) continue;
    if (!parts.some(mySqlIndexPartReferencesWideId)) continue;
    const keyBytes = parts.reduce((total, part) => total + projectedMySqlIndexPartBytes(part), 0);
    if (keyBytes <= 3072) continue;
    if (first.index_name === 'PRIMARY') {
      await migrateOversizedMySqlPrimaryKey(connection, parts);
    } else if (Number(first.non_unique) === 0) {
      await replaceOversizedMySqlUniqueIndex(connection, parts);
    } else {
      if (first.index_type.toUpperCase() !== 'BTREE') {
        throw new Error(`MySQL History cannot resize ${first.index_type} index ${first.table_name}.${first.index_name}`);
      }
      await replaceOversizedMySqlNonUniqueIndex(connection, parts);
    }
  }
}

function mySqlIndexPartReferencesWideId(part: MySqlHistoryIndexPart): boolean {
  if (part.column_name && isTextMySqlType(part.data_type) && isWideIdTextColumn(part.table_name, part.column_name)) return true;
  if (!part.expression) return false;
  const expression = part.expression.replaceAll('`', '').toLowerCase();
  const names = [...wideIdTextColumns, ...(part.table_name.toLowerCase() === 'namespaces' ? ['id'] : [])];
  return names.some(name => new RegExp(`(?:^|[^a-z0-9_])${name}(?:$|[^a-z0-9_])`).test(expression));
}

function projectedMySqlIndexPartBytes(part: MySqlHistoryIndexPart): number {
  if (part.expression) {
    // Hashed key expressions (unhex(sha2(...))) are BINARY(32) whatever columns they hash.
    if (/\bunhex\s*\(\s*sha2\s*\(/i.test(part.expression)) return 32;
    return mySqlIndexPartReferencesWideId(part) ? 4000 : 32;
  }
  if (part.column_name && isTextMySqlType(part.data_type) && isWideIdTextColumn(part.table_name, part.column_name)) {
    return part.sub_part == null ? 4000 : Number(part.sub_part) * 4;
  }
  const dataType = String(part.data_type ?? '').toLowerCase();
  if (/^(?:char|varchar|tinytext|text|mediumtext|longtext|binary|varbinary|tinyblob|blob|mediumblob|longblob)$/.test(dataType)) {
    const maxBytes = Number(part.charset_max_bytes ?? 1);
    const characters = Number(part.sub_part ?? part.character_maximum_length ?? 0);
    if (!characters) return Number(part.character_octet_length ?? 3072);
    return part.sub_part == null
      ? Number(part.character_octet_length ?? characters * maxBytes)
      : characters * maxBytes;
  }
  const numericWidths: Record<string, number> = {
    bigint: 8, int: 4, integer: 4, mediumint: 3, smallint: 2, tinyint: 1,
    double: 8, float: 4, year: 1, date: 3, time: 3, datetime: 5, timestamp: 4,
  };
  return numericWidths[dataType] ?? 16;
}

async function migrateOversizedMySqlPrimaryKey(
  connection: PoolConnection,
  parts: MySqlHistoryIndexPart[],
): Promise<void> {
  const first = parts[0]!;
  const columns = parts.map(part => part.column_name);
  if (columns.some(column => !column)) {
    throw new Error(`MySQL History primary key ${first.table_name} contains an unsupported expression`);
  }
  const names = columns as string[];
  const suffix = createHash('sha256').update(`${first.table_name}:${names.join(',')}`).digest('hex').slice(0, 16);
  const hashColumn = `__temporal_pk_hash_${suffix}`;
  const [existingColumn] = await connection.query(`SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ? LIMIT 1`, [first.table_name, hashColumn]);
  if (!Array.isArray(existingColumn) || existingColumn.length === 0) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(first.table_name)} ADD COLUMN ${quoteIdentifier(hashColumn)}
      BINARY(32) GENERATED ALWAYS AS (${hashColumnsExpression(names)}) STORED`);
  }
  await connection.query(`ALTER TABLE ${quoteIdentifier(first.table_name)} DROP PRIMARY KEY,
    ADD PRIMARY KEY (${quoteIdentifier(hashColumn)})`);

  const lookupName = `__temporal_pk_lookup_${suffix}`;
  if (!await mySqlIndexExists(connection, first.table_name, lookupName)) {
    const textColumns = new Set(parts.filter(part => part.column_name && isStringMySqlType(part.data_type))
      .map(part => part.column_name!.toLowerCase()));
    await connection.query(`CREATE INDEX ${quoteIdentifier(lookupName)} ON ${quoteIdentifier(first.table_name)}
      (${mysqlIndexColumns(names, textColumns)})`);
  }
}

async function replaceOversizedMySqlUniqueIndex(
  connection: PoolConnection,
  parts: MySqlHistoryIndexPart[],
): Promise<void> {
  const first = parts[0]!;
  const expressions = parts.map(mySqlIndexPartValueExpression);
  const hashedExpression = hashMySqlIndexPartsExpression(expressions);
  const temporaryName = mySqlMigrationIndexName(first.table_name, first.index_name);
  if (!await mySqlIndexExists(connection, first.table_name, temporaryName)) {
    await connection.query(`CREATE UNIQUE INDEX ${quoteIdentifier(temporaryName)} ON ${quoteIdentifier(first.table_name)}
      ((${hashedExpression}))`);
  }
  if (await mySqlIndexExists(connection, first.table_name, first.index_name)) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(first.table_name)} DROP INDEX ${quoteIdentifier(first.index_name)}`);
  }
  if (await mySqlIndexExists(connection, first.table_name, temporaryName)) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(first.table_name)} RENAME INDEX ${quoteIdentifier(temporaryName)}
      TO ${quoteIdentifier(first.index_name)}`);
  }
}

async function replaceOversizedMySqlNonUniqueIndex(
  connection: PoolConnection,
  parts: MySqlHistoryIndexPart[],
): Promise<void> {
  const first = parts[0]!;
  const temporaryName = mySqlMigrationIndexName(first.table_name, first.index_name);
  const keyParts = mysqlMigrationNonUniqueIndexParts(parts);
  if (!await mySqlIndexExists(connection, first.table_name, temporaryName)) {
    await connection.query(`CREATE INDEX ${quoteIdentifier(temporaryName)} ON ${quoteIdentifier(first.table_name)}
      (${keyParts.join(', ')})`);
  }
  if (await mySqlIndexExists(connection, first.table_name, first.index_name)) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(first.table_name)} DROP INDEX ${quoteIdentifier(first.index_name)}`);
  }
  if (await mySqlIndexExists(connection, first.table_name, temporaryName)) {
    await connection.query(`ALTER TABLE ${quoteIdentifier(first.table_name)} RENAME INDEX ${quoteIdentifier(temporaryName)}
      TO ${quoteIdentifier(first.index_name)}`);
  }
}

function mysqlMigrationNonUniqueIndexParts(parts: MySqlHistoryIndexPart[]): string[] {
  const budgets: MySqlKeyPartBudget[] = parts.map(part => {
    if (part.expression) {
      return { fixedBytes: mySqlIndexPartReferencesWideId(part) ? 32 : projectedMySqlIndexPartBytes(part) };
    }
    if (!isStringMySqlType(part.data_type)) return { fixedBytes: projectedMySqlIndexPartBytes(part) };
    // The column's own width bounds the prefix, not the existing (possibly starved) sub_part.
    const width = Number(part.character_maximum_length ?? MYSQL_MAX_USEFUL_PREFIX_CHARS) || MYSQL_MAX_USEFUL_PREFIX_CHARS;
    return {
      maxChars: Math.min(width, MYSQL_MAX_USEFUL_PREFIX_CHARS),
      bytesPerChar: Number(part.charset_max_bytes ?? 4) || 4,
      fixedBytes: 2,
    };
  });
  const fitted = fitMySqlNonUniqueIndex(budgets);
  if (!fitted) throw new Error(`MySQL History lookup index ${parts[0]!.table_name}.${parts[0]!.index_name} cannot fit in InnoDB`);
  if (fitted.keptParts < parts.length) {
    warnMySqlIndex(`index ${parts[0]!.table_name}.${parts[0]!.index_name} keeps only its first ${fitted.keptParts} ` +
      `of ${parts.length} key parts so that each keeps a useful prefix`);
  }

  return parts.slice(0, fitted.keptParts).map((part, index) => {
    let expression: string;
    if (part.expression) {
      expression = mySqlIndexPartReferencesWideId(part)
        ? `(${hashMySqlValueExpression(part.expression)})`
        : `(${part.expression})`;
    } else if (part.column_name) {
      const prefix = fitted.prefixes[index];
      expression = `${quoteIdentifier(part.column_name)}${prefix ? `(${prefix})` : ''}`;
    } else {
      throw new Error(`MySQL History index ${part.table_name}.${part.index_name} has an empty key part`);
    }
    return `${expression}${part.collation === 'D' ? ' DESC' : ''}`;
  });
}

function mySqlIndexPartValueExpression(part: MySqlHistoryIndexPart): string {
  if (part.expression) return `(${part.expression})`;
  if (!part.column_name) throw new Error(`MySQL History index ${part.table_name}.${part.index_name} has an empty key part`);
  if (part.sub_part != null) return `LEFT(${quoteIdentifier(part.column_name)}, ${Number(part.sub_part)})`;
  return quoteIdentifier(part.column_name);
}

function hashMySqlValueExpression(expression: string): string {
  const value = `COALESCE(CAST((${expression}) AS BINARY), _binary'')`;
  return `UNHEX(SHA2(${value}, 256))`;
}

function hashMySqlIndexPartsExpression(expressions: string[]): string {
  const values = expressions.map(expression => {
    const value = `COALESCE(CAST((${expression}) AS BINARY), _binary'')`;
    return `CONCAT(LPAD(OCTET_LENGTH(${value}), 10, '0'), ${value})`;
  });
  const hasNull = expressions.map(expression => `((${expression}) IS NULL)`).join(' OR ');
  return `CASE WHEN ${hasNull} THEN NULL ELSE UNHEX(SHA2(CONCAT(${values.join(', ')}), 256)) END`;
}

async function mySqlIndexExists(connection: PoolConnection, table: string, index: string): Promise<boolean> {
  const [rows] = await connection.query(`SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? LIMIT 1`, [table, index]);
  return Array.isArray(rows) && rows.length > 0;
}

function mySqlMigrationIndexName(table: string, index: string): string {
  return `__temporal_migrate_${createHash('sha256').update(`${table}:${index}`).digest('hex').slice(0, 20)}`;
}

function isStringMySqlType(dataType: string | null): boolean {
  return /^(?:char|varchar|tinytext|text|mediumtext|longtext|binary|varbinary|tinyblob|blob|mediumblob|longblob)$/i.test(String(dataType ?? ''));
}

function isTextMySqlType(dataType: string | null): boolean {
  return /^(?:char|varchar|tinytext|text|mediumtext|longtext)$/i.test(String(dataType ?? ''));
}

async function executeQuery<Row>(
  connection: Pick<PoolConnection, 'query'>,
  originalSql: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
  inTransaction = false,
): Promise<PgCompatibleQueryResult<Row>> {
  const sql = originalSql.trim();
  const intercepted = await options.interceptor?.(connection as PoolConnection, sql, values);
  if (intercepted) return intercepted as PgCompatibleQueryResult<Row>;
  if (/^SELECT\s+pg_notify\(/i.test(sql)) return { rows: [], rowCount: 0 };
  // PostgreSQL session settings with no MySQL counterpart: MySQL applies no statement timeout to DDL.
  if (/^SET\s+(?:LOCAL\s+|SESSION\s+)?(?:statement_timeout|lock_timeout|idle_in_transaction_session_timeout)\b/i.test(sql)) {
    return { rows: [], rowCount: 0 };
  }

  if (/^(?:CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION|CREATE\s+TRIGGER|DROP\s+(?:FUNCTION|TRIGGER))\b/i.test(sql)) {
    return { rows: [], rowCount: 0 };
  }

  if (/^UPDATE\s+tasks\s+AS\s+task\s+SET\s+history_shard_id\s*=\s*execution\.history_shard_id\s+FROM\s+workflow_executions\s+AS\s+execution\s+WHERE\s+task\.namespace_id\s*=\s*execution\.namespace_id\s+AND\s+task\.workflow_id\s*=\s*execution\.workflow_id\s+AND\s+task\.run_id\s*=\s*execution\.run_id\s+AND\s+task\.history_shard_id\s*=\s*0\s*;?$/i.test(sql)) {
    return executeTranslated<Row>(connection,
      `UPDATE tasks AS task JOIN workflow_executions AS execution
        ON task.namespace_id = execution.namespace_id AND task.workflow_id = execution.workflow_id
          AND task.run_id = execution.run_id
        SET task.history_shard_id = execution.history_shard_id WHERE task.history_shard_id = 0`, [], options);
  }

  const sequenceBackfill = sql.match(/^UPDATE\s+tasks\s+SET\s+temporal_task_id\s*=\s*nextval\('([^']+)'\)\s+WHERE\s+temporal_task_id\s+IS\s+NULL\s*;?$/i);
  if (sequenceBackfill) return backfillTaskSequence<Row>(connection as PoolConnection, sequenceBackfill[1]!);

  if (/^INSERT\s+INTO\s+history_shards\s*\(shard_id,\s*range_id,\s*owner_id,\s*lease_until\)\s+SELECT\s+shard_id,\s*0,\s*'',\s*0\s+FROM\s+generate_series\(/i.test(sql)) {
    const shardCount = Number(values[0]);
    if (!Number.isSafeInteger(shardCount) || shardCount < 1) throw new Error('History shard count is invalid');
    let rowCount = 0;
    for (let start = 1; start <= shardCount; start += 500) {
      const end = Math.min(shardCount, start + 499);
      const rows = Array.from({ length: end - start + 1 }, (_, offset) => `(${start + offset}, 0, '', 0)`);
      const result = await runMySqlQuery(connection, `INSERT IGNORE INTO history_shards(shard_id, range_id, owner_id, lease_until)
        VALUES ${rows.join(', ')}`, []);
      rowCount += result.rowCount;
    }
    return { rows: [], rowCount };
  }

  const sequenceCreate = sql.match(/^CREATE\s+SEQUENCE\s+IF\s+NOT\s+EXISTS\s+([\w`]+)(?:\s+AS\s+\w+)?\s*;?$/i);
  if (sequenceCreate) return createSequence<Row>(connection as PoolConnection, stripIdentifier(sequenceCreate[1]!));

  const returning = sql.match(/\s+RETURNING\s+([\s\S]+?)\s*;?$/i);
  if (returning) {
    const statement = sql.slice(0, returning.index).trim();
    const projection = returning[1]!.trim();
    if (/^WITH\b/i.test(statement)) {
      const specialized = await executeHistoryCteReturning<Row>(connection as PoolConnection, statement, projection, values, options);
      if (specialized) return specialized;
      throw unsupported(sql, 'CTE DML with RETURNING');
    }
    return executeDmlReturning<Row>(connection as PoolConnection, statement, projection, values, options, inTransaction);
  }

  const statements = splitStatements(sql);
  if (statements.length > 1 && values.length > 0) {
    throw new Error(`MySQL ${options.applicationName} cannot execute parameterized statement batches`);
  }
  let lastRows: Row[] = [];
  let lastCount = 0;
  for (const statement of statements) {
    const result = await executeTranslated<Row>(connection, statement, values, options);
    lastRows = result.rows;
    lastCount = result.rowCount;
  }
  return { rows: lastRows, rowCount: lastCount };
}

async function executeDmlReturning<Row>(
  connection: PoolConnection,
  statement: string,
  projection: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
  inTransaction: boolean,
): Promise<PgCompatibleQueryResult<Row>> {
  const whereIndex = findTopLevelKeyword(statement, 'WHERE');
  const updateHead = whereIndex >= 0 ? statement.slice(0, whereIndex).trim() : '';
  const where = whereIndex >= 0 ? statement.slice(whereIndex + 'WHERE'.length).trim() : '';
  const update = updateHead.match(/^UPDATE\s+([\w.`]+)(?:\s+(?:AS\s+)?([\w]+))?\s+SET\s+/i);
  const remove = updateHead.match(/^DELETE\s+FROM\s+([\w.`]+)(?:\s+(?:AS\s+)?([\w]+))?$/i);
  if ((update || remove) && where) {
    if (update && findTopLevelKeyword(updateHead, 'FROM') >= 0) throw unsupported(statement, 'UPDATE FROM with RETURNING');
    const target = (update ?? remove)!;
    const table = target[1]!;
    const aliasCandidate = target[2];
    const alias = aliasCandidate && !/^(?:SET|WHERE)$/i.test(aliasCandidate) ? aliasCandidate : undefined;
    // The row locks taken by the emulation must last until the DML runs, so a statement issued
    // outside a transaction gets one of its own.
    if (inTransaction) {
      return emulateDmlReturning<Row>(connection, { table, alias, head: updateHead, where, isUpdate: Boolean(update) },
        projection, values, options);
    }
    await connection.query('SET TRANSACTION ISOLATION LEVEL READ COMMITTED');
    await connection.beginTransaction();
    try {
      const result = await emulateDmlReturning<Row>(connection,
        { table, alias, head: updateHead, where, isUpdate: Boolean(update) }, projection, values, options);
      await connection.commit();
      return result;
    } catch (error) {
      await connection.rollback();
      throw error;
    }
  }

  if (/^INSERT\s+INTO\b/i.test(statement)) {
    const result = await executeTranslated<Row>(connection, statement, values, options);
    if (result.rowCount === 0) return { rows: [], rowCount: 0 };
    const conflictLookup = insertedConflictLookup(statement, values);
    if (conflictLookup && /\bON\s+CONFLICT(?:\s*\([^)]*\))?\s+DO\s+UPDATE\b/i.test(statement)) {
      const selected = await executeTranslated<Row>(connection,
        `SELECT ${projection} FROM ${conflictLookup.table} WHERE ${conflictLookup.predicate}`,
        conflictLookup.values, options);
      return { rows: selected.rows, rowCount: selected.rowCount };
    }
    const multiRow = insertedRowKeys(statement, values);
    if (multiRow) {
      if (/\bON\s+CONFLICT\b/i.test(statement)) throw unsupported(statement, 'multi-row INSERT ON CONFLICT with RETURNING');
      const keyFields = multiRow.keyColumns.length === 1 ? quoteIdentifier(multiRow.keyColumns[0]!)
        : `(${multiRow.keyColumns.map(quoteIdentifier).join(', ')})`;
      let parameter = 0;
      const tuples = multiRow.keys.map(key => key.length === 1 ? `$${++parameter}`
        : `(${key.map(() => `$${++parameter}`).join(', ')})`);
      const selected = await executeTranslated<Row>(connection,
        `SELECT ${projection} FROM ${multiRow.table} WHERE ${keyFields} IN (${tuples.join(', ')})`, multiRow.keys.flat(), options);
      return { rows: selected.rows, rowCount: selected.rowCount };
    }
    const inserted = insertedRow(statement, projection, values, result);
    if (inserted) return { rows: [inserted as Row], rowCount: 1 };
    const insertedId = insertedPrimaryId(statement, values);
    if (insertedId !== undefined && /^INSERT\s+INTO\s+tasks\b/i.test(statement)) {
      const selected = await executeTranslated<Row>(connection, `SELECT ${projection} FROM tasks WHERE id = $1`, [insertedId], options);
      return { rows: selected.rows, rowCount: selected.rowCount };
    }
    const lookup = insertedConflictLookup(statement, values);
    if (lookup) {
      const selected = await executeTranslated<Row>(connection,
        `SELECT ${projection} FROM ${lookup.table} WHERE ${lookup.predicate}`, lookup.values, options);
      return { rows: selected.rows, rowCount: selected.rowCount };
    }
  }
  throw unsupported(statement, 'RETURNING');
}

/**
 * Emulates `UPDATE|DELETE … WHERE <where> RETURNING <projection>` inside a transaction:
 * 1. lock the candidate rows (`SELECT … WHERE <where> FOR UPDATE`);
 * 2. run the DML restricted to those rows' primary keys, so rows that appear concurrently are never
 *    changed without being returned;
 * 3. return only rows the DML actually matched. When the DML matches fewer rows than were locked
 *    (its WHERE can depend on other tables, which the locks do not cover), the batch is rolled back to
 *    a savepoint and re-run row by row, keeping the rows whose own statement matched.
 * UPDATE results are re-read after the change so the projection shows new values, as in PostgreSQL;
 * DELETE results come from the rows read before deletion. Affected-row counts use matched rows
 * (the pool connects with CLIENT_FOUND_ROWS), which is PostgreSQL's notion of an updated row.
 */
async function emulateDmlReturning<Row>(
  connection: PoolConnection,
  target: { table: string; alias: string | undefined; head: string; where: string; isUpdate: boolean },
  projection: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
): Promise<PgCompatibleQueryResult<Row>> {
  const { table, alias, head, where, isUpdate } = target;
  const keyColumns = primaryKeyColumns(table);
  const qualifier = alias ?? stripIdentifier(table).split('.').at(-1)!;
  const qualifiedKeys = keyColumns.map(column => `${quoteIdentifier(qualifier)}.${quoteIdentifier(column)}`);
  const keyAliases = keyColumns.map((_column, index) => `__temporal_returning_key_${index}`);
  const from = `${table}${alias ? ` AS ${alias}` : ''}`;
  const selectList = isUpdate
    ? qualifiedKeys.map((key, index) => `${key} AS ${keyAliases[index]}`).join(', ')
    : `${projection}, ${qualifiedKeys.map((key, index) => `${key} AS ${keyAliases[index]}`).join(', ')}`;
  const locked = await executeTranslated<Record<string, unknown>>(connection,
    `SELECT ${selectList} FROM ${from} WHERE ${where} FOR UPDATE`, values, options);
  if (locked.rows.length === 0) return { rows: [], rowCount: 0 };
  const keyOf = (row: Record<string, unknown>): unknown[] => keyAliases.map(keyAlias => {
    const value = row[keyAlias];
    if (value === undefined) throw unsupported(head, `RETURNING without primary key field ${keyAlias}`);
    return value;
  });
  const keyPredicate = (keys: unknown[][], firstParameter: number): string => {
    let parameter = firstParameter;
    const tuple = (): string => keyColumns.length === 1 ? `$${parameter++}`
      : `(${keyColumns.map(() => `$${parameter++}`).join(', ')})`;
    const fields = keyColumns.length === 1 ? qualifiedKeys[0]! : `(${qualifiedKeys.join(', ')})`;
    return `${fields} IN (${keys.map(tuple).join(', ')})`;
  };
  const runRestricted = async (keys: unknown[][]): Promise<number> => (await executeTranslated(connection,
    `${head} WHERE (${where}) AND ${keyPredicate(keys, values.length + 1)}`, [...values, ...keys.flat()], options)).rowCount;

  const lockedKeys = locked.rows.map(keyOf);
  let changedKeys = lockedKeys;
  if (lockedKeys.length === 1) {
    if (await runRestricted(lockedKeys) === 0) changedKeys = [];
  } else {
    await connection.query('SAVEPOINT temporal_dml_returning');
    if (await runRestricted(lockedKeys) !== lockedKeys.length) {
      await connection.query('ROLLBACK TO SAVEPOINT temporal_dml_returning');
      changedKeys = [];
      for (const key of lockedKeys) {
        if (await runRestricted([key]) > 0) changedKeys.push(key);
      }
    }
    await connection.query('RELEASE SAVEPOINT temporal_dml_returning');
  }
  if (changedKeys.length === 0) return { rows: [], rowCount: 0 };

  if (!isUpdate) {
    const changed = new Set(changedKeys.map(key => JSON.stringify(key)));
    const rows = locked.rows.filter(row => changed.has(JSON.stringify(keyOf(row)))).map(row => {
      const projected = { ...row };
      for (const keyAlias of keyAliases) delete projected[keyAlias];
      return projected as Row;
    });
    return { rows, rowCount: rows.length };
  }
  const selected = await executeTranslated<Row>(connection,
    `SELECT ${projection} FROM ${from} WHERE ${keyPredicate(changedKeys, 1)}`, changedKeys.flat(), options);
  return { rows: selected.rows, rowCount: selected.rowCount };
}

/** Parses `INSERT INTO t (columns) VALUES (…), (…)` into its table, columns and value tuples. */
function insertValueTuples(statement: string): { table: string; columns: string[]; tuples: string[][] } | undefined {
  const head = statement.match(/^INSERT\s+INTO\s+([\w.`]+)\s*\(([^)]+)\)\s*VALUES\s*/i);
  if (!head) return undefined;
  const tuples: string[][] = [];
  let index = head[0].length;
  while (statement[index] === '(') {
    const end = closingParenthesis(statement, index);
    if (end < 0) return undefined;
    tuples.push(splitTopLevel(statement.slice(index + 1, end)));
    index = end + 1;
    while (/\s/.test(statement[index] ?? '')) index += 1;
    if (statement[index] !== ',') break;
    index += 1;
    while (/\s/.test(statement[index] ?? '')) index += 1;
  }
  return {
    table: head[1]!,
    columns: splitTopLevel(head[2]!).map(value => stripIdentifier(value.trim())),
    tuples,
  };
}

/** Primary keys of a multi-row INSERT whose key columns are all bound parameters. */
function insertedRowKeys(
  statement: string,
  values: readonly unknown[],
): { table: string; keyColumns: string[]; keys: unknown[][] } | undefined {
  const parsed = insertValueTuples(statement);
  if (!parsed || parsed.tuples.length < 2) return undefined;
  let keyColumns: string[];
  try {
    keyColumns = primaryKeyColumns(parsed.table);
  } catch {
    return undefined;
  }
  const keys: unknown[][] = [];
  for (const tuple of parsed.tuples) {
    const key: unknown[] = [];
    for (const column of keyColumns) {
      const index = parsed.columns.indexOf(column);
      const parameter = index >= 0 ? tuple[index]?.trim().match(/^\$(\d+)$/) : undefined;
      if (!parameter) return undefined;
      key.push(values[Number(parameter[1]) - 1] ?? null);
    }
    keys.push(key);
  }
  return { table: parsed.table, keyColumns, keys };
}

function closingParenthesis(sql: string, open: number): number {
  let depth = 0;
  let quote: string | undefined;
  for (let index = open; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      if (character === quote && sql[index + 1] === quote) index += 1;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') quote = character;
    else if (character === '(') depth += 1;
    else if (character === ')' && --depth === 0) return index;
  }
  return -1;
}

function insertedConflictLookup(
  statement: string,
  values: readonly unknown[],
): { table: string; predicate: string; values: unknown[] } | undefined {
  const insert = statement.match(/^INSERT\s+INTO\s+([\w.`]+)\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)/i);
  const conflict = statement.match(/\bON\s+CONFLICT\s*\(([^)]+)\)\s+DO\s+UPDATE\b/i);
  if (!insert || !conflict) return undefined;
  const columns = splitTopLevel(insert[2]!).map(value => stripIdentifier(value.trim()));
  const expressions = splitTopLevel(insert[3]!);
  const keys = splitTopLevel(conflict[1]!).map(value => stripIdentifier(value.trim()));
  const predicates: string[] = [];
  const parameters: unknown[] = [];
  for (const key of keys) {
    const index = columns.indexOf(key);
    if (index < 0) return undefined;
    const parameter = expressions[index]!.trim().match(/^\$(\d+)$/);
    if (!parameter) return undefined;
    predicates.push(`${quoteIdentifier(key)} = $${predicates.length + 1}`);
    parameters.push(values[Number(parameter[1]) - 1] ?? null);
  }
  return { table: insert[1]!, predicate: predicates.join(' AND '), values: parameters };
}

function insertedPrimaryId(statement: string, values: readonly unknown[]): unknown {
  const insert = statement.match(/^INSERT\s+INTO\s+[\w.`]+\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)/i);
  if (!insert) return undefined;
  const columns = splitTopLevel(insert[1]!).map(value => stripIdentifier(value.trim()));
  const expressions = splitTopLevel(insert[2]!);
  const index = columns.indexOf('id');
  if (index < 0) return undefined;
  const parameter = expressions[index]!.trim().match(/^\$(\d+)$/);
  return parameter ? values[Number(parameter[1]) - 1] : undefined;
}

function primaryKeyColumns(tableExpression: string): string[] {
  const table = stripIdentifier(tableExpression).split('.').at(-1)!.toLowerCase();
  const keys: Record<string, string[]> = {
    archived_workflow_executions: ['namespace_id', 'workflow_id', 'run_id'],
    batch_operations: ['namespace_id', 'job_id'],
    callback_deliveries: ['id'],
    chasm_executions: ['namespace_id', 'archetype_id', 'business_id', 'run_id'],
    chasm_tasks: ['id'],
    history_hosts: ['owner_id'],
    history_shards: ['shard_id'],
    replication_outbox: ['id'],
    tasks: ['id'],
    workflow_executions: ['namespace_id', 'workflow_id', 'run_id'],
    workflow_queries: ['query_id'],
    workflow_visibility_projection_outbox: ['namespace_id', 'workflow_id', 'run_id'],
  };
  const result = keys[table];
  if (!result) throw new Error(`MySQL History RETURNING does not know the primary key for ${table}`);
  return result;
}

function insertedRow<Row>(
  statement: string,
  projection: string,
  values: readonly unknown[],
  result: PgCompatibleQueryResult<Row> & { insertId?: number },
): Record<string, unknown> | undefined {
  const insert = statement.match(/^INSERT\s+INTO\s+[\w.`]+\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)/i);
  if (!insert) return undefined;
  const columns = splitTopLevel(insert[1]!).map(value => stripIdentifier(value.trim()));
  const expressions = splitTopLevel(insert[2]!);
  const row: Record<string, unknown> = {};
  for (const field of splitTopLevel(projection)) {
    const expression = field.trim();
    const alias = expression.match(/^([\w.`]+)(?:\s+AS\s+([\w]+))?$/i);
    if (!alias) return undefined;
    const column = stripIdentifier(alias[1]!.split('.').at(-1)!);
    const resultName = alias[2] ?? column;
    const columnIndex = columns.indexOf(column);
    if (columnIndex >= 0) {
      const valueIndex = expressions[columnIndex]!.trim().match(/^\$(\d+)$/);
      if (valueIndex) row[resultName] = values[Number(valueIndex[1]) - 1] ?? null;
      else if (/^nextval\(/i.test(expressions[columnIndex]!.trim())) return undefined;
      else return undefined;
    } else if (column === 'sequence' && result.insertId !== undefined) {
      row[resultName] = result.insertId;
    } else {
      return undefined;
    }
  }
  return row;
}

async function executeHistoryCteReturning<Row>(
  connection: PoolConnection,
  statement: string,
  projection: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
): Promise<PgCompatibleQueryResult<Row> | undefined> {
  if (/^WITH\s+due\s+AS\s*\(/i.test(statement) && /UPDATE\s+batch_operations\s+AS\s+operations/i.test(statement)) {
    const now = values[0];
    const clusterName = values[1];
    const limit = values[2];
    const leaseUntil = values[3];
    const selected = await executeTranslated<Record<string, unknown>>(connection, `SELECT operations.*,
      operations.next_action_time AS due_time FROM batch_operations AS operations
      JOIN namespaces ON namespaces.id = operations.namespace_id
      WHERE operations.state = 1 AND operations.next_action_time IS NOT NULL AND operations.next_action_time <= $1
        AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2
      ORDER BY operations.next_action_time, operations.namespace_id, operations.job_id
      LIMIT $3 FOR UPDATE SKIP LOCKED`, [now, clusterName, limit], options);
    const claimed: Record<string, unknown>[] = [];
    for (const row of selected.rows) {
      const update = await executeTranslated(connection, `UPDATE batch_operations SET next_action_time = $1
        WHERE namespace_id = $2 AND job_id = $3 AND state = 1 AND next_action_time <= $4`,
      [leaseUntil, row.namespace_id, row.job_id, now], options);
      if (update.rowCount === 0) continue;
      row.next_action_time = leaseUntil;
      claimed.push(row);
    }
    claimed.sort((left, right) => Number(left.due_time) - Number(right.due_time) ||
      compareStringsOrdinal(String(left.namespace_id), String(right.namespace_id)) ||
      compareStringsOrdinal(String(left.job_id), String(right.job_id)));
    return { rows: claimed as Row[], rowCount: claimed.length };
  }

  if (/^WITH\s+candidate\s+AS\s*\(/i.test(statement) && /UPDATE\s+replication_outbox\s+AS\s+outbox/i.test(statement)) {
    const now = values[0];
    const leaseUntil = values[1];
    const candidate = await executeTranslated<{ id: string | number }>(connection, `SELECT id FROM replication_outbox
      WHERE available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)
      ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`, [now], options);
    const id = candidate.rows[0]?.id;
    if (id === undefined) return { rows: [], rowCount: 0 };
    const update = await executeTranslated(connection, 'UPDATE replication_outbox SET lease_until = $1 WHERE id = $2',
      [leaseUntil, id], options);
    if (update.rowCount === 0) return { rows: [], rowCount: 0 };
    const selected = await executeTranslated<Row>(connection,
      `SELECT ${projection} FROM replication_outbox AS outbox WHERE outbox.id = $1`, [id], options);
    return { rows: selected.rows, rowCount: selected.rowCount };
  }

  if (/^WITH\s+candidate\s+AS\s*\(/i.test(statement) &&
    /UPDATE\s+inbound_task_queue_user_data_replication_outbox\s+AS\s+outbox/i.test(statement)) {
    const now = values[0];
    const leaseUntil = values[1];
    const limit = values[2];
    const selected = await executeTranslated<Record<string, unknown>>(connection, `SELECT ${projection}
      FROM inbound_task_queue_user_data_replication_outbox AS outbox
      WHERE outbox.available_at <= $1 AND (outbox.lease_until IS NULL OR outbox.lease_until <= $1)
      ORDER BY outbox.available_at, outbox.namespace_id, outbox.task_queue
      LIMIT $2 FOR UPDATE SKIP LOCKED`, [now, limit], options);
    if (selected.rows.length === 0) return { rows: [], rowCount: 0 };

    const keyValues: unknown[] = [];
    const keys = selected.rows.map((row, index) => {
      keyValues.push(row.namespace_id, row.task_queue);
      const parameter = 3 + index * 2;
      return `($${parameter}, $${parameter + 1})`;
    });
    const updated = await executeTranslated(connection, `UPDATE inbound_task_queue_user_data_replication_outbox
      SET lease_until = $1
      WHERE available_at <= $2 AND (lease_until IS NULL OR lease_until <= $2)
        AND (namespace_id, task_queue) IN (${keys.join(', ')})`,
    [leaseUntil, now, ...keyValues], options);
    if (updated.rowCount !== selected.rows.length) {
      throw new Error('MySQL History inbound replication outbox claim changed while rows were locked');
    }
    // The selected rows are the locked pre-update image. PostgreSQL RETURNING exposes the new
    // lease value, so keep the emulation's result consistent with that contract.
    for (const row of selected.rows) row.lease_until = leaseUntil;
    return { rows: selected.rows as Row[], rowCount: selected.rows.length };
  }
  return undefined;
}

/**
 * MySQL 8 reports information_schema columns in upper case (COLUMN_NAME) unless a query aliases
 * them, while MySQL 5.7 and MariaDB use the case written in the query. Rows are returned with
 * lower-case keys so metadata reads behave the same on every server.
 */
async function queryInformationSchema(
  connection: Pick<PoolConnection, 'query'>,
  sql: string,
  values: unknown[] = [],
): Promise<[unknown]> {
  const [rows] = await connection.query(sql, values);
  if (!Array.isArray(rows)) return [rows];
  return [rows.map(row => Object.fromEntries(Object.entries(row as Record<string, unknown>)
    .map(([key, value]) => [key.toLowerCase(), value])))];
}

async function executeTranslated<Row>(
  connection: Pick<PoolConnection, 'query'>,
  originalSql: string,
  originalValues: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
): Promise<PgCompatibleQueryResult<Row>> {
  let sql = replaceDoubleQuotedIdentifiers(originalSql.trim().replace(/;$/, ''));
  if (!sql) return { rows: [], rowCount: 0 };
  let translatedTable: TranslatedMySqlTable | undefined;

  const addColumn = sql.match(/^ALTER\s+TABLE\s+([\w`]+)\s+ADD\s+COLUMN\s+IF\s+NOT\s+EXISTS\s+([\w`]+)\s+([\s\S]+)$/i);
  if (addColumn) {
    const table = stripIdentifier(addColumn[1]!);
    const column = stripIdentifier(addColumn[2]!);
    const [existing] = await connection.query(
      'SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ? LIMIT 1',
      [table, column],
    );
    if (Array.isArray(existing) && existing.length > 0) return { rows: [], rowCount: 0 };
    sql = `ALTER TABLE ${quoteIdentifier(table)} ADD COLUMN ${quoteIdentifier(column)} ${translateColumnDefinition(column, addColumn[3]!)}`;
  }

  const dropConstraint = sql.match(/^ALTER\s+TABLE\s+([\w`]+)\s+DROP\s+CONSTRAINT\s+IF\s+EXISTS\s+([\w`]+)$/i);
  if (dropConstraint) {
    const table = stripIdentifier(dropConstraint[1]!);
    const constraint = stripIdentifier(dropConstraint[2]!);
    const [existing] = await connection.query(
      'SELECT 1 FROM information_schema.table_constraints WHERE constraint_schema = DATABASE() AND table_name = ? AND constraint_name = ? LIMIT 1',
      [table, constraint],
    );
    if (!Array.isArray(existing) || existing.length === 0) return { rows: [], rowCount: 0 };
    sql = `ALTER TABLE ${quoteIdentifier(table)} DROP CHECK ${quoteIdentifier(constraint)}`;
  }

  const setNotNull = sql.match(/^ALTER\s+TABLE\s+([\w`]+)\s+ALTER\s+COLUMN\s+([\w`]+)\s+SET\s+NOT\s+NULL$/i);
  if (setNotNull) {
    const table = stripIdentifier(setNotNull[1]!);
    const column = stripIdentifier(setNotNull[2]!);
    const [columns] = await queryInformationSchema(connection, 
      'SELECT column_type FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ? LIMIT 1',
      [table, column],
    );
    const columnType = Array.isArray(columns) ? String((columns[0] as { column_type?: unknown } | undefined)?.column_type ?? '') : '';
    if (!columnType) throw new Error(`MySQL History column ${table}.${column} was not found`);
    sql = `ALTER TABLE ${quoteIdentifier(table)} MODIFY ${quoteIdentifier(column)} ${columnType} NOT NULL`;
  }

  const createIndexHead = sql.match(/^CREATE\s+(?:UNIQUE\s+)?INDEX\s+IF\s+NOT\s+EXISTS\s+([\w`]+)\s+ON\s+([\w`]+)/i);
  if (createIndexHead) {
    // Checked before translation so that an existing index costs one metadata read.
    const [existing] = await connection.query(
      'SELECT 1 FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? LIMIT 1',
      [stripIdentifier(createIndexHead[2]!), stripIdentifier(createIndexHead[1]!)],
    );
    if (Array.isArray(existing) && existing.length > 0) return { rows: [], rowCount: 0 };
  }
  const createIndex = await translateCreateIndex(connection as PoolConnection, sql);
  if (createIndex === null) return { rows: [], rowCount: 0 };
  if (createIndex) {
    try {
      return await runMySqlQuery<Row>(connection, createIndex.sql, []);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (createIndex.substituteFor) {
        warnMySqlIndex(`skipped index ${createIndex.substituteFor}: MySQL rejected its functional key parts (${message})`);
        return { rows: [], rowCount: 0 };
      }
      // A unique index added to an existing database (one an earlier translation skipped) can meet
      // rows that already violate it. Startup continues without it rather than failing every start.
      if ((error as { errno?: number }).errno === 1062) {
        warnMySqlIndex(`skipped unique index ${createIndexHead?.[1] ?? ''}: existing rows violate it (${message})`);
        return { rows: [], rowCount: 0 };
      }
      throw error;
    }
  }

  if (/^CREATE\s+TABLE\b/i.test(sql)) {
    translatedTable = translateCreateTable(sql);
    sql = translatedTable.sql;
  }
  const resolved = await resolveSequenceCalls(connection as PoolConnection, sql, originalValues);
  const translated = translateQuery(resolved.sql, resolved.values);
  const result = await runMySqlQuery<Row>(connection, translated.sql, translated.values);
  if (translatedTable) {
    for (const foreignKey of translatedTable.foreignKeys) {
      await ensureMySqlForeignKeyTriggers(connection, foreignKey);
    }
  }
  await assertOnlyDuplicateKeyWarnings(connection, translated.sql, result, options.applicationName);
  return result;
}

/**
 * INSERT IGNORE downgrades every error, not only duplicate keys, to a warning. Any warning other than
 * ER_DUP_ENTRY (1062) means a row was dropped or altered for another reason, so it fails the statement.
 */
export async function assertOnlyDuplicateKeyWarnings(
  connection: Pick<PoolConnection, 'query'>,
  sql: string,
  result: PgCompatibleQueryResult<unknown>,
  applicationName: string,
): Promise<void> {
  if (!/^INSERT\s+IGNORE\b/i.test(sql) || !result.warningCount) return;
  const [warnings] = await connection.query('SHOW WARNINGS');
  const unexpected = Array.isArray(warnings)
    ? (warnings as Array<{ Code?: unknown; Message?: unknown }>).filter(warning => Number(warning.Code) !== 1062)
    : [];
  if (unexpected.length > 0) {
    throw new Error(`MySQL ${applicationName} ignored an insert warning: ${String(unexpected[0]!.Message ?? 'unknown warning')}`);
  }
}

async function resolveSequenceCalls(
  connection: PoolConnection,
  sql: string,
  values: readonly unknown[],
): Promise<{ sql: string; values: unknown[] }> {
  const resolvedValues = [...values];
  const sequenceCalls = [...sql.matchAll(/nextval\('([^']+)'\)/gi)];
  if (sequenceCalls.length === 0) return { sql, values: resolvedValues };
  // A multi-row INSERT reserves its whole block of sequence values with one update.
  const callsPerSequence = new Map<string, number>();
  for (const match of sequenceCalls) callsPerSequence.set(match[1]!, (callsPerSequence.get(match[1]!) ?? 0) + 1);
  const nextValues = new Map<string, bigint>();
  for (const [sequenceName, count] of callsPerSequence) {
    nextValues.set(sequenceName, BigInt(await nextSequenceValue(connection, sequenceName, count)) - BigInt(count - 1));
  }
  sql = sql.replace(/nextval\('([^']+)'\)/gi, (_match, sequenceName: string) => {
    const value = nextValues.get(sequenceName)!;
    nextValues.set(sequenceName, value + 1n);
    resolvedValues.push(value.toString());
    return `$${resolvedValues.length}`;
  });
  return { sql, values: resolvedValues };
}

async function createSequence<Row>(connection: PoolConnection, sequenceName: string): Promise<PgCompatibleQueryResult<Row>> {
  await connection.query(`CREATE TABLE IF NOT EXISTS temporal_history_sequences (
    name VARCHAR(128) NOT NULL PRIMARY KEY,
    \`last_value\` BIGINT NOT NULL
  ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=${MYSQL_TEXT_COLLATION}`);
  await connection.query('INSERT IGNORE INTO temporal_history_sequences(name, `last_value`) VALUES (?, 0)', [sequenceName]);
  const [tables] = await connection.query(
    'SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ? LIMIT 1', ['tasks'],
  );
  if (Array.isArray(tables) && tables.length > 0 && sequenceName === 'temporal_history_task_id_seq') {
    await connection.query(`UPDATE temporal_history_sequences SET \`last_value\` = GREATEST(\`last_value\`,
      COALESCE((SELECT MAX(temporal_task_id) FROM tasks), 0)) WHERE name = ?`, [sequenceName]);
  }
  return { rows: [], rowCount: 0 };
}

/** Reserves `count` consecutive values and returns the last of them. */
async function nextSequenceValue(connection: PoolConnection, sequenceName: string, count = 1): Promise<string> {
  const [result] = await connection.query(`UPDATE temporal_history_sequences
    SET \`last_value\` = LAST_INSERT_ID(\`last_value\` + ?) WHERE name = ?`, [count, sequenceName]);
  if (!Array.isArray(result) && Number(result.affectedRows ?? 0) !== 1) {
    throw new Error(`MySQL History sequence ${sequenceName} was not initialized`);
  }
  const [rows] = await connection.query('SELECT LAST_INSERT_ID() AS value');
  const value = Array.isArray(rows) ? String((rows[0] as { value?: unknown } | undefined)?.value ?? '') : '';
  if (!/^\d+$/.test(value) || BigInt(value) < 1n) throw new Error(`MySQL History sequence ${sequenceName} returned an invalid value`);
  return value;
}

async function backfillTaskSequence<Row>(connection: PoolConnection, sequenceName: string): Promise<PgCompatibleQueryResult<Row>> {
  const [rows] = await connection.query('SELECT id FROM tasks WHERE temporal_task_id IS NULL ORDER BY id FOR UPDATE');
  if (!Array.isArray(rows)) return { rows: [], rowCount: 0 };
  let rowCount = 0;
  for (const row of rows as Array<{ id: string }>) {
    const value = await nextSequenceValue(connection, sequenceName);
    const [result] = await connection.query('UPDATE tasks SET temporal_task_id = ? WHERE id = ?', [value, row.id]);
    if (!Array.isArray(result)) rowCount += Number(result.affectedRows ?? 0);
  }
  return { rows: [], rowCount };
}

export async function runMySqlQuery<Row>(
  connection: Pick<PoolConnection, 'query'>,
  sql: string,
  values: readonly unknown[],
): Promise<PgCompatibleQueryResult<Row>> {
  const [result] = await connection.query(sql, normalizeSqlParameters([...values]));
  if (Array.isArray(result)) return { rows: pgCompatibleRows(sql, result) as Row[], rowCount: result.length };
  return {
    rows: [],
    rowCount: Number(result.affectedRows ?? 0),
    ...(Number(result.insertId ?? 0) > 0 ? { insertId: Number(result.insertId) } : {}),
    ...(Number((result as { warningStatus?: number }).warningStatus ?? 0) > 0
      ? { warningCount: Number((result as { warningStatus?: number }).warningStatus) } : {}),
  };
}

/**
 * Gives MySQL result rows the shape PostgreSQL returns them in, for every statement run through this layer:
 * - information_schema columns come back with lower-case keys (MySQL 8 reports COLUMN_NAME, DATA_TYPE, …
 *   unless a query aliases them), so `column_name`/`is_nullable` reads work as on PostgreSQL;
 * - `[NOT] EXISTS (…) AS alias` select items come back as booleans. MySQL types them BIGINT, which this
 *   pool returns as the strings '0'/'1' (bigNumberStrings), and both strings are truthy;
 * - the generated key-hash columns this layer adds for oversized keys (`__temporal_primary_hash_N`, …) are
 *   dropped: PostgreSQL has no such columns, and a `SELECT *` row written back (replication snapshots)
 *   must not name a generated column.
 */
function pgCompatibleRows(sql: string, rows: unknown[]): unknown[] {
  const lowerCaseKeys = /\binformation_schema\s*\./i.test(sql);
  const booleanColumns = existsSelectAliases(sql);
  const first = rows[0];
  const hiddenColumns = first && typeof first === 'object' && !Array.isArray(first)
    ? Object.keys(first).filter(key => GENERATED_KEY_HASH_COLUMN.test(key))
    : [];
  if (!lowerCaseKeys && booleanColumns.length === 0 && hiddenColumns.length === 0) return rows;
  return rows.map(raw => {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return raw;
    const row: Record<string, unknown> = lowerCaseKeys
      ? Object.fromEntries(Object.entries(raw).map(([key, value]) => [key.toLowerCase(), value]))
      : { ...raw as Record<string, unknown> };
    for (const column of hiddenColumns) delete row[column];
    for (const column of booleanColumns) {
      const value = row[column];
      if (value !== null && value !== undefined) row[column] = value === true || Number(value) === 1;
    }
    return row;
  });
}

/** Generated BINARY(32) columns that stand in for primary/unique keys too wide for InnoDB. */
const GENERATED_KEY_HASH_COLUMN = /^__temporal_(?:primary|unique|pk)_hash_/;

/** Aliases of the top-level `[NOT] EXISTS (…) AS alias` items of a SELECT list. */
function existsSelectAliases(sql: string): string[] {
  const statement = sql.trim();
  if (!/^SELECT\b/i.test(statement) || !/\bEXISTS\s*\(/i.test(statement)) return [];
  const from = findTopLevelKeyword(statement, 'FROM');
  return splitTopLevel(statement.slice('SELECT'.length, from < 0 ? undefined : from)).flatMap(item => {
    const match = /^(?:NOT\s+)?EXISTS\s*\([\s\S]*\)\s+AS\s+[`"]?(\w+)[`"]?$/i.exec(item.trim());
    return match ? [match[1]!] : [];
  });
}

/**
 * Translates one PostgreSQL DML/query statement to MySQL: `= ANY($n::type[])` to IN lists, casts,
 * JSON operators, `~` matches, C collation, IS [NOT] DISTINCT FROM, NULLS FIRST/LAST ordering, ON CONFLICT,
 * and `$n` placeholders (outside string literals and quoted identifiers) to bound `?` values.
 */
export function translatePostgresQuery(sql: string, values: readonly unknown[]): { sql: string; values: unknown[] } {
  return translateQuery(sql, values);
}

function translateQuery(sql: string, values: readonly unknown[]): { sql: string; values: unknown[] } {
  const arrays: unknown[][] = [];
  let statement = translateMySqlStartsWith(translatePostgresCollations(translateJsonOperators(sql))).replace(
    /([\w.`]+)\s*=\s*ANY\(\$(\d+)::(?:text|integer|int|bigint|smallint|boolean)\[\]\)/gi,
    (_match, column: string, arrayIndex: string) => {
      const array = values[Number(arrayIndex) - 1];
      if (!Array.isArray(array) || array.length === 0) return '(1 = 0)';
      const marker = `__TEMPORAL_ARRAY_${arrays.length}__`;
      arrays.push(array);
      return `${column} IN (${marker})`;
    },
  ).replace(/\bdouble\s+precision\b/gi, 'DOUBLE')
    .replace(/\bcurrent_schema\s*\(\s*\)/gi, 'DATABASE()');
  statement = translateNullOrdering(statement);
  statement = replacePostgresCasts(statement);
  statement = translateConflict(statement);

  const parameters: unknown[] = [];
  statement = replacePostgresParameters(statement, values, parameters, arrays);
  if (/\b(?:ON\s+CONFLICT|RETURNING|::|\bANY\s*\(|\bNULLS\s+(?:FIRST|LAST))\b/i.test(statement)) {
    throw unsupported(sql, 'PostgreSQL syntax remained after translation');
  }
  return { sql: statement, values: parameters };
}

function replacePostgresParameters(
  sql: string,
  values: readonly unknown[],
  output: unknown[],
  arrays: unknown[][],
): string {
  let result = '';
  let quote: string | undefined;
  for (let index = 0; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      result += character;
      if (character === quote && sql[index + 1] === quote) result += sql[++index]!;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') {
      quote = character;
      result += character;
      continue;
    }
    if (sql.startsWith('__TEMPORAL_ARRAY_', index)) {
      const marker = sql.slice(index).match(/^__TEMPORAL_ARRAY_(\d+)__/);
      if (marker) {
        const array = arrays[Number(marker[1])]!;
        output.push(...array);
        result += array.map(() => '?').join(', ');
        index += marker[0].length - 1;
        continue;
      }
    }
    if (character === '$' && /\d/.test(sql[index + 1] ?? '')) {
      const match = sql.slice(index + 1).match(/^\d+/)!;
      const number = Number(match[0]);
      output.push(values[number - 1] ?? null);
      result += '?';
      index += match[0].length;
      continue;
    }
    result += character;
  }
  return result;
}

function replacePostgresCasts(sql: string): string {
  let result = '';
  let quote: string | undefined;
  for (let index = 0; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      result += character;
      if (character === quote && sql[index + 1] === quote) result += sql[++index]!;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') {
      quote = character;
      result += character;
      continue;
    }
    if (sql.startsWith('::', index)) {
      const type = sql.slice(index + 2).match(/^(double(?:\s+precision)?|text|bigint|integer|int|smallint|boolean|jsonb)(\[\])?/i);
      if (type) {
        const end = index + 2 + type[0].length;
        if (type[2]) {
          result += `::${type[0]}`;
          index = end - 1;
          continue;
        }
        const start = castExpressionStart(result);
        if (start >= 0) {
          const expression = result.slice(start).trim();
          const prefix = result.slice(0, start);
          const castType = type[1]!.toLowerCase();
          const mysqlType = castType === 'text' ? 'CHAR'
            : castType === 'jsonb' ? 'JSON'
              : castType === 'boolean' ? 'UNSIGNED'
                : castType.startsWith('double') ? 'DOUBLE' : 'SIGNED';
          result = `${prefix}CAST(${expression} AS ${mysqlType})`;
          index = end - 1;
          continue;
        }
      }
    }
    result += character;
  }
  return result;
}

function castExpressionStart(prefix: string): number {
  let end = prefix.length - 1;
  while (end >= 0 && /\s/.test(prefix[end]!)) end -= 1;
  if (end < 0) return -1;
  const last = prefix[end]!;
  if (last === ')') {
    let depth = 0;
    for (let index = end; index >= 0; index -= 1) {
      if (prefix[index] === ')') depth += 1;
      else if (prefix[index] === '(' && --depth === 0) {
        let start = index;
        while (start > 0 && /[\w$]/.test(prefix[start - 1]!)) start -= 1;
        return start;
      }
    }
    return -1;
  }
  if (last === '\'') {
    for (let index = end - 1; index >= 0; index -= 1) {
      if (prefix[index] === '\'' && prefix[index - 1] !== '\\') return index;
    }
    return -1;
  }
  if (last === '`' || last === '"') {
    const open = prefix.lastIndexOf(last, end - 1);
    return open >= 0 ? open : -1;
  }
  let start = end;
  while (start > 0 && /[\w.$`]/.test(prefix[start - 1]!)) start -= 1;
  return start;
}

/**
 * Rewrites PostgreSQL `NULLS FIRST|LAST` ordering, which MySQL lacks. MySQL always sorts NULL as the
 * lowest value: first for ASC and last for DESC. Every ORDER BY clause, at any nesting depth
 * (subqueries, CTEs, window definitions), is parsed into its top-level items of the form
 * `<expression> [ASC|DESC] [NULLS FIRST|LAST]`, where the expression may be a CASE, a function call
 * or a parenthesized subquery. An item whose placement matches MySQL's native one keeps just its
 * direction; any other becomes `(<expression>) IS NULL <ASC|DESC>, <expression> <direction>`.
 * Items without an explicit NULLS clause are left alone and so keep MySQL's placement (NULL first
 * for ASC), unlike PostgreSQL's default (NULL last for ASC): adding an IS NULL key to every ORDER BY
 * would stop MySQL from reading rows in index order. Statements that sort a nullable expression and
 * need PostgreSQL's placement must say NULLS FIRST|LAST, as the History visibility listings do.
 */
export function translateNullOrdering(sql: string): string {
  let result = '';
  let copiedThrough = 0;
  let quote: string | undefined;
  for (let index = 0; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      if (character === quote && sql[index + 1] === quote) index += 1;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') {
      quote = character;
      continue;
    }
    if (!isKeywordAt(sql, index, 'ORDER')) continue;
    const by = sql.slice(index + 'ORDER'.length).match(/^\s+BY\b/i);
    if (!by) continue;
    const clauseStart = index + 'ORDER'.length + by[0].length;
    const clauseEnd = orderByClauseEnd(sql, clauseStart);
    const clause = sql.slice(clauseStart, clauseEnd);
    const leading = clause.match(/^\s*/)![0];
    const trailing = clause.slice(leading.length).match(/\s*$/)![0];
    const items = splitTopLevel(clause).map(item => translateOrderByItem(item.trim()));
    result += `${sql.slice(copiedThrough, clauseStart)}${leading}${items.join(', ')}${trailing}`;
    copiedThrough = clauseEnd;
    index = clauseEnd - 1;
  }
  return result + sql.slice(copiedThrough);
}

function translateOrderByItem(item: string): string {
  // Nested ORDER BY clauses, as in `(SELECT … ORDER BY … LIMIT 1) DESC`, are translated first.
  const translated = translateNullOrdering(item);
  const nulls = translated.match(/\s+NULLS\s+(FIRST|LAST)$/i);
  if (!nulls) return translated;
  const withoutNulls = translated.slice(0, nulls.index);
  const direction = withoutNulls.match(/\s+(ASC|DESC)$/i);
  const descending = direction?.[1]!.toUpperCase() === 'DESC';
  const expression = (direction ? withoutNulls.slice(0, direction.index) : withoutNulls).trim();
  const nullsFirst = nulls[1]!.toUpperCase() === 'FIRST';
  const directionSql = descending ? 'DESC' : 'ASC';
  if (nullsFirst !== descending) return `${expression} ${directionSql}`;
  return `(${expression}) IS NULL ${nullsFirst ? 'DESC' : 'ASC'}, ${expression} ${directionSql}`;
}

/** Index just past an ORDER BY item list: its closing parenthesis, `;`, or the next clause keyword. */
function orderByClauseEnd(sql: string, start: number): number {
  let depth = 0;
  let quote: string | undefined;
  for (let index = start; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      if (character === quote && sql[index + 1] === quote) index += 1;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') quote = character;
    else if (character === '(') depth += 1;
    else if (character === ')') {
      if (depth === 0) return index;
      depth -= 1;
    } else if (depth === 0 && character === ';') return index;
    else if (depth === 0 && orderByTerminators.some(keyword => isKeywordAt(sql, index, keyword))) return index;
  }
  return sql.length;
}

const orderByTerminators = [
  'LIMIT', 'OFFSET', 'FOR', 'FETCH', 'UNION', 'INTERSECT', 'EXCEPT', 'WINDOW', 'ROWS', 'RANGE', 'GROUPS', 'LOCK',
];

function isKeywordAt(sql: string, index: number, keyword: string): boolean {
  if (sql.slice(index, index + keyword.length).toUpperCase() !== keyword) return false;
  return !/[\w.$`"]/.test(sql[index - 1] ?? '') && !/[\w$]/.test(sql[index + keyword.length] ?? '');
}

function translateMySqlStartsWith(sql: string): string {
  return sql.replace(/\bLEFT\(\(([\w.`]+)\)::text,\s*CHAR_LENGTH\((\$\d+)\)\)\s*=\s*(\$\d+)/gi,
    (_match, column: string, prefixParameter: string, valueParameter: string) =>
      `CAST(LEFT(CAST(${column} AS CHAR), CHAR_LENGTH(${prefixParameter})) AS BINARY) = ` +
      `CAST(${valueParameter} AS BINARY)`);
}

/** Translates Postgres' quoted C collation without rewriting SQL string literals or identifiers. */
function translatePostgresCollations(sql: string): string {
  let result = '';
  let quote: string | undefined;
  for (let index = 0; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      result += character;
      if (character === quote && sql[index + 1] === quote) result += sql[++index]!;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') {
      quote = character;
      result += character;
      continue;
    }
    if (sql.startsWith('--', index)) {
      const newline = sql.indexOf('\n', index);
      const end = newline < 0 ? sql.length : newline + 1;
      result += sql.slice(index, end);
      index = end - 1;
      continue;
    }
    if (sql.startsWith('/*', index)) {
      const end = findBlockCommentEnd(sql, index);
      result += sql.slice(index, end);
      index = end - 1;
      continue;
    }
    const dollarQuotedEnd = character === '$' &&
      (index === 0 || !/[\w$]/.test(sql[index - 1]!))
      ? findDollarQuotedSqlTokenEnd(sql, index) : undefined;
    if (dollarQuotedEnd !== undefined) {
      result += sql.slice(index, dollarQuotedEnd);
      index = dollarQuotedEnd - 1;
      continue;
    }
    const startsCollate = sql.slice(index, index + 7).toUpperCase() === 'COLLATE' &&
      (index === 0 || !/[\w$]/.test(sql[index - 1]!)) &&
      /\s/.test(sql[index + 7] ?? '');
    if (startsCollate) {
      const match = /^COLLATE\s+(?:"C"|`C`|C)(?=$|[\s),;]|::)/i.exec(sql.slice(index));
      if (match) {
        result += 'COLLATE utf8mb4_0900_bin';
        index += match[0].length - 1;
        continue;
      }
    }
    result += character;
  }
  return result;
}

function translateJsonOperators(sql: string): string {
  const protectedTokens: string[] = [];
  let statement = '';
  for (let index = 0; index < sql.length;) {
    const character = sql[index]!;
    let end = index;
    if (character === '\'' || character === '"' || character === '`') {
      end = findQuotedSqlTokenEnd(sql, index, character);
    } else if (sql.startsWith('--', index)) {
      end = sql.indexOf('\n', index);
      end = end < 0 ? sql.length : end + 1;
    } else if (sql.startsWith('/*', index)) {
      end = findBlockCommentEnd(sql, index);
    } else if (character === '$' && (index === 0 || !/[\w$]/.test(sql[index - 1]!))) {
      end = findDollarQuotedSqlTokenEnd(sql, index) ?? index;
    }
    if (end > index) {
      const tokenIndex = protectedTokens.push(sql.slice(index, end)) - 1;
      statement += `\u0001${tokenIndex}\u0002`;
      index = end;
    } else {
      statement += character;
      index += 1;
    }
  }

  const tokenPattern = '\\x01\\d+\\x02';
  const columnPattern = `(?:${tokenPattern}|[\\w.\\x60"])+`;
  statement = statement.replace(new RegExp(`(${columnPattern})\\s*(->>|->)\\s*(${tokenPattern})`, 'g'),
    (match, column: string, operator: string, keyReference: string) => {
      const keyTokenIndex = Number(keyReference.slice(1, -1));
      const keyToken = protectedTokens[keyTokenIndex];
      if (!keyToken?.startsWith('\'') || !keyToken.endsWith('\'')) return match;
      const key = keyToken.slice(1, -1).replaceAll("''", "'");
      const path = `$.${/^[A-Za-z_][A-Za-z_0-9]*$/.test(key) ? key : JSON.stringify(key)}`
        .replaceAll('\\', '\\\\').replaceAll("'", "''");
      const pathReference = protectedTokens.push(`'${path}'`) - 1;
      const expression = `JSON_EXTRACT(${column}, \u0001${pathReference}\u0002)`;
      return operator === '->>' ? `JSON_UNQUOTE(${expression})` : expression;
    })
    // jsonb_typeof returns lower-case type names; MySQL's JSON_TYPE returns upper-case ones.
    .replace(/\bjsonb_typeof\(((?:[^()]|\((?:[^()]|\([^()]*\))*\))*)\)/gi, 'LOWER(JSON_TYPE($1))')
    .replace(/\s~\s/g, ' REGEXP ')
    .replace(new RegExp(`(${nullSafeOperand})\\s+IS\\s+NOT\\s+DISTINCT\\s+FROM\\s+(${nullSafeOperand})`, 'gi'), '($1 <=> $2)')
    .replace(new RegExp(`(${nullSafeOperand})\\s+IS\\s+DISTINCT\\s+FROM\\s+(${nullSafeOperand})`, 'gi'), 'NOT ($1 <=> $2)');

  return statement.replace(new RegExp(`\\x01(\\d+)\\x02`, 'g'), (_match, tokenIndex: string) =>
    protectedTokens[Number(tokenIndex)]!);
}

function findQuotedSqlTokenEnd(sql: string, start: number, quote: string): number {
  for (let index = start + 1; index < sql.length; index += 1) {
    if (quote === '\'' && sql[index] === '\\') {
      index += 1;
      continue;
    }
    if (sql[index] !== quote) continue;
    if (sql[index + 1] === quote) index += 1;
    else return index + 1;
  }
  return sql.length;
}

function findBlockCommentEnd(sql: string, start: number): number {
  let depth = 1;
  for (let index = start + 2; index < sql.length; index += 1) {
    if (sql.startsWith('/*', index)) {
      depth += 1;
      index += 1;
    } else if (sql.startsWith('*/', index)) {
      depth -= 1;
      index += 1;
      if (depth === 0) return index + 1;
    }
  }
  return sql.length;
}

function findDollarQuotedSqlTokenEnd(sql: string, start: number): number | undefined {
  const delimiter = /^\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$/.exec(sql.slice(start))?.[0];
  if (!delimiter) return undefined;
  const close = sql.indexOf(delimiter, start + delimiter.length);
  return close < 0 ? sql.length : close + delimiter.length;
}

/** Operands accepted around IS [NOT] DISTINCT FROM: identifiers, parameters, NULL, and quoted tokens. */
const nullSafeOperand = '(?:\\x01\\d+\\x02|[\\w.`]+|\\$\\d+)';

/**
 * Translates `INSERT … ON CONFLICT [(target)] DO NOTHING | DO UPDATE SET …`. MySQL has no conflict
 * target, so the translation is weaker than PostgreSQL in two ways callers must keep in mind:
 * - `DO NOTHING` becomes `INSERT IGNORE`, which skips a row that violates ANY unique key (the primary
 *   key or any UNIQUE index, including the hashed unique indexes this layer creates), not just the
 *   named target. Errors other than duplicate keys that IGNORE would downgrade to warnings are
 *   re-raised by executeTranslated (any warning other than 1062 ER_DUP_ENTRY fails the statement).
 * - `DO UPDATE` becomes `ON DUPLICATE KEY UPDATE`, which fires on a duplicate in ANY unique key and
 *   updates the row that collided, whichever key that was. With several unique keys on a table, an
 *   insert that collides with a different key than the PostgreSQL target updates that row instead of
 *   raising a unique violation. If it collides with several rows, MySQL updates only one of them.
 *   `EXCLUDED.col` maps to `VALUES(col)`; a `DO UPDATE … WHERE` condition is rejected as unsupported.
 * Statements are only safe to translate when the conflict target is the table's only unique key, or
 * when a collision on any other unique key is impossible or acceptable to absorb.
 */
function translateConflict(sql: string): string {
  const conflict = sql.match(/\s+ON\s+CONFLICT(?:\s*\(([^)]+)\))?\s+DO\s+(NOTHING|UPDATE\s+SET\s+([\s\S]+))\s*;?$/i);
  if (!conflict) return sql;
  const conflictIndex = conflict.index!;
  const action = conflict[2]!;
  if (/^NOTHING$/i.test(action)) {
    const insert = sql.slice(0, conflictIndex);
    if (!/^INSERT\s+INTO\b/i.test(insert)) throw unsupported(sql, 'ON CONFLICT DO NOTHING outside INSERT');
    return insert.replace(/^INSERT\s+INTO\b/i, 'INSERT IGNORE INTO');
  }
  const excludedToValues = (expression: string): string => expression.replace(/\bEXCLUDED\.(?:`([^`]+)`|"([^"]+)"|([\w]+))/gi,
    (_match, backtick: string | undefined, doubleQuote: string | undefined, bare: string | undefined) =>
      `VALUES(${quoteIdentifier(backtick ?? doubleQuote ?? bare!)})`);
  const updateClause = conflict[3]!;
  const whereIndex = findTopLevelKeyword(updateClause, 'WHERE');
  if (whereIndex < 0) return `${sql.slice(0, conflictIndex)} ON DUPLICATE KEY UPDATE ${excludedToValues(updateClause)}`;
  return `${sql.slice(0, conflictIndex)} ON DUPLICATE KEY UPDATE ${conditionalDuplicateKeyAssignments(
    sql, excludedToValues(updateClause.slice(0, whereIndex)), excludedToValues(updateClause.slice(whereIndex + 'WHERE'.length)))}`;
}

/**
 * `DO UPDATE SET … WHERE <condition>` has no MySQL form; each assignment becomes
 * `col = IF(<condition>, <value>, col)`. MySQL applies ON DUPLICATE KEY UPDATE assignments left to
 * right and later ones see earlier results, so assignments to columns the condition reads run last
 * (at most one such column is supported). Unlike PostgreSQL, a row whose condition is false still
 * counts as found (affected rows 1 under CLIENT_FOUND_ROWS), not as skipped.
 */
function conditionalDuplicateKeyAssignments(sql: string, setList: string, condition: string): string {
  const conditionColumns = condition.replace(/\bVALUES\s*\([^)]*\)/gi, ' ');
  const assignments = splitTopLevel(setList).map(assignment => {
    const parsed = assignment.trim().match(/^((?:[\w]+\.)?(?:`[^`]+`|[\w]+))\s*=\s*([\s\S]+)$/);
    if (!parsed) throw unsupported(sql, 'ON CONFLICT DO UPDATE WHERE with a complex assignment');
    const column = stripIdentifier(parsed[1]!.split('.').at(-1)!);
    const readByCondition = new RegExp(`(?:^|[^\\w])\`?${column}\`?(?![\\w])`, 'i').test(conditionColumns);
    return { column, value: parsed[2]!.trim(), readByCondition };
  });
  if (assignments.filter(assignment => assignment.readByCondition).length > 1) {
    throw unsupported(sql, 'ON CONFLICT DO UPDATE WHERE that assigns several columns its condition reads');
  }
  return [...assignments.filter(assignment => !assignment.readByCondition),
    ...assignments.filter(assignment => assignment.readByCondition)]
    .map(({ column, value }) => `${quoteIdentifier(column)} = IF(${condition.trim()}, ${value}, ${quoteIdentifier(column)})`)
    .join(', ');
}

interface TranslatedMySqlIndex {
  sql: string;
  /** Set when the statement is a best-effort substitute that may be skipped, with a warning, if MySQL rejects it. */
  substituteFor?: string;
}

/** InnoDB's index key limit for the DYNAMIC/COMPRESSED row formats. */
const MYSQL_MAX_KEY_BYTES = 3072;
/** Prefixes shorter than this cannot tell typical IDs (UUIDs, workflow IDs) apart. */
const MYSQL_MIN_USEFUL_PREFIX_CHARS = 64;
/** Longest prefix worth indexing for an unbounded or wide text column. */
const MYSQL_MAX_USEFUL_PREFIX_CHARS = 191;

interface MySqlKeyPartBudget {
  /** Characters a string key part may index; undefined for fixed-width parts. */
  maxChars?: number;
  /** Bytes per character of a string part (utf8mb4 is 4). */
  bytesPerChar?: number;
  /** Fixed bytes: the width of a fixed-width part, or a string part's length header. */
  fixedBytes: number;
}

/**
 * Splits the InnoDB key budget across string key parts by water-filling: parts narrower than the
 * fair share keep their full width and the remainder is shared evenly by the rest, so no key part is
 * starved to a one-character prefix. Returns the character count per string part (undefined for
 * fixed-width parts), or undefined when an even split would leave some part below `minimumChars`.
 */
export function fairMySqlPrefixLengths(
  parts: readonly MySqlKeyPartBudget[],
  budgetBytes = MYSQL_MAX_KEY_BYTES,
  minimumChars = MYSQL_MIN_USEFUL_PREFIX_CHARS,
): Array<number | undefined> | undefined {
  let remaining = budgetBytes - parts.reduce((total, part) => total + part.fixedBytes, 0);
  if (remaining < 0) return undefined;
  const lengths: Array<number | undefined> = parts.map(() => undefined);
  const strings = parts.map((part, index) => ({ part, index }))
    .filter(entry => entry.part.maxChars !== undefined)
    .sort((left, right) => left.part.maxChars! * (left.part.bytesPerChar ?? 4) -
      right.part.maxChars! * (right.part.bytesPerChar ?? 4));
  let unallocated = strings.length;
  for (const { part, index } of strings) {
    const bytesPerChar = part.bytesPerChar ?? 4;
    const chars = Math.min(part.maxChars!, Math.floor(Math.floor(remaining / unallocated) / bytesPerChar));
    if (chars < Math.min(minimumChars, part.maxChars!) || chars < 1) return undefined;
    lengths[index] = chars;
    remaining -= chars * bytesPerChar;
    unallocated -= 1;
  }
  return lengths;
}

/**
 * Fits a non-unique index into the InnoDB key limit. When the key parts cannot all keep a useful
 * prefix, trailing parts are dropped: a lookup index on the leading columns still narrows queries,
 * whereas one-character prefixes do not. Returns the prefix lengths and how many parts are kept.
 */
function fitMySqlNonUniqueIndex(
  parts: readonly MySqlKeyPartBudget[],
): { prefixes: Array<number | undefined>; keptParts: number } | undefined {
  for (let keptParts = parts.length; keptParts > 0; keptParts -= 1) {
    const prefixes = fairMySqlPrefixLengths(parts.slice(0, keptParts));
    if (prefixes) return { prefixes, keptParts };
  }
  return undefined;
}

function warnMySqlIndex(message: string): void {
  console.warn(`[mysql-compat] ${message}`);
}

/**
 * Translates `CREATE [UNIQUE] INDEX IF NOT EXISTS` to MySQL. Returns undefined for statements that
 * are not index creation, and null only when no MySQL index can stand in for the PostgreSQL one;
 * every such skip, and every degraded substitute, is logged with the index name.
 * - Unique indexes over long text, expressions or a partial predicate become a unique index on a
 *   SHA-256 of the key (NULL when any key value is NULL, or when the predicate does not hold).
 * - Non-unique partial indexes become full indexes on the same key parts.
 * - Long string key parts receive fair prefixes; parts that cannot keep a useful prefix are dropped
 *   from the end of the key.
 * - Expression key parts become MySQL functional key parts, attempted best-effort.
 */
async function translateCreateIndex(connection: PoolConnection, sql: string): Promise<TranslatedMySqlIndex | null | undefined> {
  if (/^CREATE\s+INDEX\s+IF\s+NOT\s+EXISTS\s+matching_task_outbox_snapshot_cursor\s+ON\s+matching_task_outbox\s*\(\s*COALESCE\(\s*\(\s*payload_json\s*->>\s*'temporalTaskId'\s*\)::bigint\s*,\s*0\s*\)\s*,\s*task_id\s*\)$/i.test(sql)) {
    return { sql: `CREATE INDEX ${quoteIdentifier('matching_task_outbox_snapshot_cursor')} ON ${quoteIdentifier('matching_task_outbox')}
      ((COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(payload_json, '$.temporalTaskId')) AS SIGNED), 0)), ${quoteIdentifier('task_id')}(700))` };
  }
  if (!/^CREATE\s+(?:UNIQUE\s+)?INDEX\s+IF\s+NOT\s+EXISTS\b/i.test(sql)) return undefined;
  const head = sql.match(/^CREATE\s+(UNIQUE\s+)?INDEX\s+IF\s+NOT\s+EXISTS\s+([\w`]+)\s+ON\s+([\w`]+)\s*(?=\()/i);
  const keyEnd = head ? closingParenthesis(sql, head[0].length) : -1;
  const tail = keyEnd < 0 ? undefined : sql.slice(keyEnd + 1).match(/^\s*(?:WHERE\s+([\s\S]+))?$/i);
  if (!head || !tail) {
    warnMySqlIndex(`skipped an index MySQL cannot represent: ${sql.replace(/\s+/g, ' ').slice(0, 240)}`);
    return null;
  }
  const match = [head[0], head[1], head[2], head[3], sql.slice(head[0].length + 1, keyEnd), tail[1]] as const;
  const unique = Boolean(match[1]);
  const indexName = stripIdentifier(match[2]!);
  const table = stripIdentifier(match[3]!);
  const predicate = match[5]?.trim();
  if (predicate && /[;]|--|\/\*|\b(?:SELECT|UNION|EXISTS|CURRENT_USER|CURRENT_DATE|CURRENT_TIMESTAMP)\b/i.test(predicate)) {
    throw unsupported(sql, 'a partial index predicate');
  }
  const parsedSpecs = splitTopLevel(match[4]!).map(specification => {
    const trimmed = specification.trim();
    const direction = trimmed.match(/\s+(ASC|DESC)$/i);
    const body = direction ? trimmed.slice(0, direction.index).trim() : trimmed;
    const column = body.match(/^([\w`]+)(?:\s+COLLATE\s+(?:"C"|`C`|C))?$/i);
    return column
      ? {
        kind: 'column' as const, name: stripIdentifier(column[1]!), direction: direction?.[1],
        collated: column[0] !== column[1], original: body,
      }
      : { kind: 'expression' as const, expression: translateIndexExpression(body), direction: direction?.[1] };
  });
  const columnNames = parsedSpecs.flatMap(spec => spec.kind === 'column' ? [spec.name] : []);
  const [metadata] = columnNames.length === 0 ? [[]] : await queryInformationSchema(connection,
    `SELECT column_name, data_type, character_maximum_length, collation_name
      FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ?
        AND column_name IN (${columnNames.map(() => '?').join(', ')})`, [table, ...columnNames]);
  const columnInfo = new Map(Array.isArray(metadata) ? (metadata as Array<{
    column_name: string; data_type: string; character_maximum_length: number | null; collation_name: string | null;
  }>).map(column => [column.column_name.toLowerCase(), column]) : []);
  // A matching column collation can use a regular index key, including a bounded prefix.
  const specs = parsedSpecs.map(spec => spec.kind === 'column' && spec.collated &&
    columnInfo.get(spec.name.toLowerCase())?.collation_name !== MYSQL_TEXT_COLLATION
    ? { kind: 'expression' as const, expression: translateIndexExpression(spec.original), direction: spec.direction }
    : spec);
  const budgets: MySqlKeyPartBudget[] = specs.map(spec => {
    if (spec.kind === 'expression') return { fixedBytes: 32 };
    const info = columnInfo.get(spec.name.toLowerCase());
    const dataType = info?.data_type.toLowerCase() ?? '';
    if (dataType.includes('text') || dataType.includes('blob')) {
      return { maxChars: MYSQL_MAX_USEFUL_PREFIX_CHARS, bytesPerChar: dataType.includes('blob') ? 1 : 4, fixedBytes: 2 };
    }
    if (dataType === 'varchar' || dataType === 'char' || dataType === 'varbinary' || dataType === 'binary') {
      const characterLength = Number(info?.character_maximum_length ?? 0);
      const bytesPerChar = dataType.endsWith('binary') ? 1 : 4;
      return { maxChars: characterLength, bytesPerChar, fixedBytes: dataType.startsWith('var') ? 2 : 0 };
    }
    const numericWidths: Record<string, number> = {
      bigint: 8, int: 4, integer: 4, mediumint: 3, smallint: 2, tinyint: 1,
      double: 8, float: 4, year: 1, json: MYSQL_MAX_KEY_BYTES,
    };
    return { fixedBytes: numericWidths[dataType] ?? 16 };
  });
  const requiresPrefix = specs.map(spec => spec.kind === 'column' &&
    /text|blob/i.test(columnInfo.get(spec.name.toLowerCase())?.data_type ?? ''));
  const fullKeyBytes = budgets.reduce((total, budget) =>
    total + budget.fixedBytes + (budget.maxChars ?? 0) * (budget.bytesPerChar ?? 4), 0);
  const hasExpression = specs.some(spec => spec.kind === 'expression');

  if (unique && (predicate || fullKeyBytes > MYSQL_MAX_KEY_BYTES || requiresPrefix.some(Boolean) || hasExpression)) {
    const keyExpressions = specs.map(spec => spec.kind === 'column' ? quoteIdentifier(spec.name) : `(${spec.expression})`);
    const hashedKey = hashMySqlIndexPartsExpression(keyExpressions);
    const keyExpression = predicate
      ? `CASE WHEN (${translateIndexExpression(predicate)}) THEN ${hashedKey} ELSE NULL END`
      : hashedKey;
    return { sql: `CREATE UNIQUE INDEX ${quoteIdentifier(indexName)} ON ${quoteIdentifier(table)} ((${keyExpression}))` };
  }

  // A non-unique partial index becomes a full index on the same key parts: it indexes a superset of
  // the rows, so queries using the PostgreSQL predicate can still use it, whereas a CASE expression
  // index is only usable by queries that repeat the exact expression.
  let prefixes: Array<number | undefined> = budgets.map((budget, index) => requiresPrefix[index] ? budget.maxChars : undefined);
  let keptParts = specs.length;
  if (fullKeyBytes > MYSQL_MAX_KEY_BYTES) {
    const fitted = fitMySqlNonUniqueIndex(budgets);
    if (!fitted) {
      warnMySqlIndex(`skipped index ${table}.${indexName}: its key cannot fit the InnoDB ${MYSQL_MAX_KEY_BYTES}-byte limit`);
      return null;
    }
    prefixes = fitted.prefixes;
    keptParts = fitted.keptParts;
    if (keptParts < specs.length) {
      warnMySqlIndex(`index ${table}.${indexName} keeps only its first ${keptParts} of ${specs.length} key parts ` +
        'so that each keeps a useful prefix within the InnoDB key limit');
    }
  }
  const keyParts = specs.slice(0, keptParts).map((spec, index) => {
    const direction = spec.direction ? ` ${spec.direction}` : '';
    if (spec.kind === 'expression') return `(${spec.expression})${direction}`;
    const prefix = prefixes[index];
    const usePrefix = prefix !== undefined && (requiresPrefix[index] || prefix < budgets[index]!.maxChars!);
    return `${quoteIdentifier(spec.name)}${usePrefix ? `(${prefix})` : ''}${direction}`;
  });
  const translated = `CREATE ${unique ? 'UNIQUE ' : ''}INDEX ${quoteIdentifier(indexName)} ON ${quoteIdentifier(table)} (${keyParts.join(', ')})`;
  return hasExpression ? { sql: translated, substituteFor: `${table}.${indexName}` } : { sql: translated };
}

/** Translates a PostgreSQL index expression or predicate (casts, JSON operators) to MySQL. */
function translateIndexExpression(expression: string): string {
  return replacePostgresCasts(translatePostgresCollations(translateJsonOperators(expression.trim())));
}

type MySqlReferentialAction = 'CASCADE' | 'RESTRICT' | 'SET NULL' | 'NO ACTION';

function normalizeMySqlReferentialAction(action: unknown): MySqlReferentialAction {
  const value = String(action ?? 'RESTRICT').toUpperCase().replace(/\s+/g, ' ');
  if (value === 'CASCADE' || value === 'SET NULL') return value;
  return 'RESTRICT';
}

interface MySqlForeignKeyDefinition {
  childTable: string;
  childColumns: string[];
  parentTable: string;
  parentColumns: string[];
  onDelete: MySqlReferentialAction;
  onUpdate: MySqlReferentialAction;
  constraintName?: string;
}

interface TranslatedMySqlTable {
  sql: string;
  tableName: string;
  foreignKeys: MySqlForeignKeyDefinition[];
}

function translateCreateTable(sql: string): TranslatedMySqlTable {
  const tableName = sql.match(/^CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+([\w`.]+)/i)?.[1]
    ?.split('.').at(-1);
  const normalizedTableName = tableName ? stripIdentifier(tableName).toLowerCase() : '';
  const textColumns = new Set([...sql.matchAll(/^\s*([a-z_][\w]*)\s+text\b/gim)].map(match => match[1]!.toLowerCase()));
  const foreignKeys: MySqlForeignKeyDefinition[] = [];
  let statement = sql.replace(/\b([a-z_][\w]*)\s+text\b/gi, (_match, column: string) => {
    const name = column.toLowerCase();
    if (isWideIdTextColumn(normalizedTableName, name)) {
      return `${column} VARCHAR(1000)`;
    }
    if (compactTextColumns.has(name)) return `${column} VARCHAR(250)`;
    return `${column} TEXT`;
  }).replace(/\bbigserial\b/gi, 'BIGINT AUTO_INCREMENT')
    .replace(/\bserial\b/gi, 'INT AUTO_INCREMENT')
    .replace(/\bjsonb\b/gi, 'JSON')
    .replace(/\bbytea\b/gi, 'LONGBLOB')
    .replace(/\bdouble\s+precision\b/gi, 'DOUBLE')
    .replace(/DEFAULT\s+'\{\}'\s*::JSON\b/gi, 'DEFAULT (JSON_OBJECT())')
    .replace(/DEFAULT\s+'\[\]'\s*::JSON\b/gi, 'DEFAULT (JSON_ARRAY())')
    .replace(/DEFAULT\s+'\{\}'\s*::jsonb\b/gi, 'DEFAULT (JSON_OBJECT())')
    .replace(/DEFAULT\s+'\[\]'\s*::jsonb\b/gi, 'DEFAULT (JSON_ARRAY())')
    .replace(/DEFAULT\s+('(?:''|[^'])*')/gi, 'DEFAULT ($1)');

  const openingIndex = statement.indexOf('(');
  const closingIndex = findClosingTableDefinition(statement);
  const definitions = splitTopLevel(statement.slice(openingIndex + 1, closingIndex));
  const retainedDefinitions: string[] = [];
  for (const definition of definitions) {
    const foreignKey = definition.trim().match(/^(?:CONSTRAINT\s+([\w`]+)\s+)?FOREIGN\s+KEY\s*\(([^)]+)\)\s+REFERENCES\s+([\w`.]+)\s*\(([^)]+)\)(?:\s+ON\s+DELETE\s+(CASCADE|RESTRICT|SET\s+NULL|NO\s+ACTION))?(?:\s+ON\s+UPDATE\s+(CASCADE|RESTRICT|SET\s+NULL|NO\s+ACTION))?$/i);
    if (!foreignKey) {
      retainedDefinitions.push(definition);
      continue;
    }
    foreignKeys.push({
      childTable: normalizedTableName,
      childColumns: splitTopLevel(foreignKey[2]!).map(column => stripIdentifier(column.trim())),
      parentTable: stripIdentifier(foreignKey[3]!).split('.').at(-1)!.toLowerCase(),
      parentColumns: splitTopLevel(foreignKey[4]!).map(column => stripIdentifier(column.trim())),
      onDelete: normalizeMySqlReferentialAction(foreignKey[5]),
      onUpdate: normalizeMySqlReferentialAction(foreignKey[6]),
    });
  }
  if (retainedDefinitions.length !== definitions.length) {
    statement = `${statement.slice(0, openingIndex + 1)}${retainedDefinitions.join(', ')}${statement.slice(closingIndex)}`;
  }

  // Inline REFERENCES clauses are removed before key handling so that a column declared as
  // `id text PRIMARY KEY REFERENCES parent(id)` is still recognized as an inline key.
  statement = statement.replace(/^(\s*)([a-z_][\w]*)(\s+(?:VARCHAR\(\d+\)|TEXT|BIGINT|INTEGER|INT)(?=\s)[^,\n]*?)\s+REFERENCES\s+([\w`.]+)\s*\(([^)]+)\)(?:\s+ON\s+DELETE\s+(CASCADE|RESTRICT|SET\s+NULL|NO\s+ACTION))?(?:\s+ON\s+UPDATE\s+(CASCADE|RESTRICT|SET\s+NULL|NO\s+ACTION))?/gim,
    (_match, indentation: string, column: string, definition: string, table: string, targetColumns: string,
      onDelete: string | undefined, onUpdate: string | undefined) => {
      foreignKeys.push({
        childTable: normalizedTableName,
        childColumns: [column.toLowerCase()],
        parentTable: stripIdentifier(table).split('.').at(-1)!.toLowerCase(),
        parentColumns: splitTopLevel(targetColumns).map(target => stripIdentifier(target.trim())),
        onDelete: normalizeMySqlReferentialAction(onDelete),
        onUpdate: normalizeMySqlReferentialAction(onUpdate),
      });
      return `${indentation}${column}${definition}`;
    });

  const generatedColumns: string[] = [];
  const additionalIndexes: string[] = [];
  let keyIndex = 0;
  const canKeepKey = (columns: string[]): boolean => {
    let keyLength = 0;
    for (const column of columns) {
      const name = column.toLowerCase();
      if (textColumns.has(name)) {
        if (isWideIdTextColumn(normalizedTableName, name)) keyLength += 1000 * 4;
        else if (compactTextColumns.has(name)) keyLength += 250 * 4;
        else return false;
      } else keyLength += 16;
    }
    return keyLength <= 3072;
  };

  statement = statement.replace(/^(\s*)([a-z_][\w]*)(\s+[^,\n]*?)\s+(PRIMARY\s+KEY|UNIQUE)(\s*)(?=,|$)/gim,
    (constraint, indentation: string, column: string, definition: string, keyType: string, trailing: string) => {
      if (canKeepKey([column])) return constraint;
      const keyName = `__temporal_${/^PRIMARY/i.test(keyType) ? 'primary' : 'unique'}_hash_${keyIndex}`;
      const lookupName = `__temporal_${/^PRIMARY/i.test(keyType) ? 'primary' : 'unique'}_lookup_${keyIndex}`;
      keyIndex += 1;
      generatedColumns.push(`${keyName} BINARY(32) GENERATED ALWAYS AS (${hashColumnsExpression([column])}) STORED`);
      if (/^PRIMARY/i.test(keyType)) {
        additionalIndexes.push(`PRIMARY KEY (${quoteIdentifier(keyName)})`);
        additionalIndexes.push(`KEY ${quoteIdentifier(lookupName)} (${mysqlIndexColumns([column], textColumns)})`);
        const requiredDefinition = /\bNOT\s+NULL\b/i.test(definition) ? definition : `${definition} NOT NULL`;
        return `${indentation}${column}${requiredDefinition}${trailing}`;
      }
      additionalIndexes.push(`UNIQUE KEY ${quoteIdentifier(keyName)} (${quoteIdentifier(keyName)})`);
      additionalIndexes.push(`KEY ${quoteIdentifier(lookupName)} (${mysqlIndexColumns([column], textColumns)})`);
      return `${indentation}${column}${definition}${trailing}`;
    });

  statement = statement.replace(/\bPRIMARY\s+KEY\s*\(([^)]+)\)/gi, (constraint, columnList: string) => {
    const columns = splitTopLevel(columnList).map(column => stripIdentifier(column.trim()));
    if (canKeepKey(columns)) return constraint;
    const keyName = `__temporal_primary_hash_${keyIndex}`;
    const lookupName = `__temporal_primary_lookup_${keyIndex}`;
    keyIndex += 1;
    generatedColumns.push(`${keyName} BINARY(32) GENERATED ALWAYS AS (${hashColumnsExpression(columns)}) STORED`);
    additionalIndexes.push(`KEY ${quoteIdentifier(lookupName)} (${mysqlIndexColumns(columns, textColumns)})`);
    return `PRIMARY KEY (${quoteIdentifier(keyName)})`;
  });

  statement = statement.replace(/\bUNIQUE\s*\(([^)]+)\)/gi, (_constraint, columnList: string) => {
    const columns = splitTopLevel(columnList).map(column => stripIdentifier(column.trim()));
    if (canKeepKey(columns)) return `UNIQUE (${columnList})`;
    const keyName = `__temporal_unique_hash_${keyIndex}`;
    const lookupName = `__temporal_unique_lookup_${keyIndex}`;
    keyIndex += 1;
    generatedColumns.push(`${keyName} BINARY(32) GENERATED ALWAYS AS (${hashColumnsExpression(columns)}) STORED`);
    additionalIndexes.push(`KEY ${quoteIdentifier(lookupName)} (${mysqlIndexColumns(columns, textColumns)})`);
    return `UNIQUE KEY ${quoteIdentifier(keyName)} (${quoteIdentifier(keyName)})`;
  });

  if (generatedColumns.length > 0 || additionalIndexes.length > 0) {
    const tableClosingIndex = findClosingTableDefinition(statement);
    const additions = [...generatedColumns, ...additionalIndexes].join(', ');
    statement = `${statement.slice(0, tableClosingIndex)}, ${additions}${statement.slice(tableClosingIndex)}`;
  }
  return {
    sql: `${statement} ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=${MYSQL_TEXT_COLLATION}`,
    tableName: normalizedTableName,
    foreignKeys,
  };
}

async function ensureMySqlForeignKeyTriggers(
  connection: Pick<PoolConnection, 'query'>,
  foreignKey: MySqlForeignKeyDefinition,
  serviceName = 'History',
): Promise<void> {
  if (foreignKey.childColumns.length === 0 || foreignKey.childColumns.length !== foreignKey.parentColumns.length) {
    throw new Error(`MySQL ${serviceName} foreign key ${foreignKey.childTable} has mismatched columns`);
  }
  const childMatch = foreignKey.childColumns.map((column, index) =>
    `${quoteIdentifier(column)} = OLD.${quoteIdentifier(foreignKey.parentColumns[index]!)}`).join(' AND ');
  const childMatchWithValues = `${foreignKey.childColumns.map(column => `${quoteIdentifier(column)} IS NOT NULL`).join(' AND ')} AND ${childMatch}`;
  const childReferenceCheck = foreignKey.childColumns.map(column => `NEW.${quoteIdentifier(column)} IS NOT NULL`).join(' AND ');
  const parentMatch = foreignKey.parentColumns.map((column, index) =>
    `${quoteIdentifier(column)} = NEW.${quoteIdentifier(foreignKey.childColumns[index]!)}`).join(' AND ');
  const changedParentKey = foreignKey.parentColumns.map(column =>
    `NOT (OLD.${quoteIdentifier(column)} <=> NEW.${quoteIdentifier(column)})`).join(' OR ');
  const signal = `SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'MySQL ${serviceName} foreign key constraint failed'`;
  const triggers: Array<{
    table: string;
    event: string;
    timing: string;
    body: string;
    suffix: string;
    legacySuffix?: string;
  }> = [
    {
      table: foreignKey.childTable,
      event: 'INSERT',
      timing: 'BEFORE',
      body: `DECLARE __temporal_parent_exists BOOLEAN DEFAULT FALSE;
        IF ${childReferenceCheck} THEN
          SELECT TRUE FROM ${quoteIdentifier(foreignKey.parentTable)} WHERE ${parentMatch}
            FOR SHARE INTO __temporal_parent_exists;
          IF NOT __temporal_parent_exists THEN ${signal}; END IF;
        END IF;`,
      suffix: 'bi_v2',
      legacySuffix: 'bi',
    },
    {
      table: foreignKey.childTable,
      event: 'UPDATE',
      timing: 'BEFORE',
      body: `DECLARE __temporal_parent_exists BOOLEAN DEFAULT FALSE;
        IF ${childReferenceCheck} THEN
          SELECT TRUE FROM ${quoteIdentifier(foreignKey.parentTable)} WHERE ${parentMatch}
            FOR SHARE INTO __temporal_parent_exists;
          IF NOT __temporal_parent_exists THEN ${signal}; END IF;
        END IF;`,
      suffix: 'bu_v2',
      legacySuffix: 'bu',
    },
  ];

  if (foreignKey.onDelete === 'CASCADE') {
    triggers.push({
      table: foreignKey.parentTable,
      event: 'DELETE',
      timing: 'BEFORE',
      body: `DELETE FROM ${quoteIdentifier(foreignKey.childTable)} WHERE ${childMatchWithValues};`,
      suffix: 'bd',
    });
  } else if (foreignKey.onDelete === 'SET NULL') {
    triggers.push({
      table: foreignKey.parentTable,
      event: 'DELETE',
      timing: 'BEFORE',
      body: `UPDATE ${quoteIdentifier(foreignKey.childTable)} SET ${foreignKey.childColumns.map(column => `${quoteIdentifier(column)} = NULL`).join(', ')} WHERE ${childMatchWithValues};`,
      suffix: 'bd',
    });
  } else {
    triggers.push({
      table: foreignKey.parentTable,
      event: 'DELETE',
      timing: 'BEFORE',
      body: `IF EXISTS (SELECT 1 FROM ${quoteIdentifier(foreignKey.childTable)} WHERE ${childMatchWithValues}) THEN ${signal}; END IF;`,
      suffix: 'bd',
    });
  }

  if (foreignKey.onUpdate === 'CASCADE') {
    triggers.push({
      table: foreignKey.parentTable,
      event: 'UPDATE',
      timing: 'AFTER',
      body: `IF ${changedParentKey} THEN UPDATE ${quoteIdentifier(foreignKey.childTable)} SET ${foreignKey.childColumns
        .map((column, index) => `${quoteIdentifier(column)} = NEW.${quoteIdentifier(foreignKey.parentColumns[index]!)}`).join(', ')} WHERE ${childMatchWithValues}; END IF;`,
      suffix: 'au',
    });
  } else if (foreignKey.onUpdate === 'SET NULL') {
    triggers.push({
      table: foreignKey.parentTable,
      event: 'UPDATE',
      timing: 'AFTER',
      body: `IF ${changedParentKey} THEN UPDATE ${quoteIdentifier(foreignKey.childTable)} SET ${foreignKey.childColumns.map(column => `${quoteIdentifier(column)} = NULL`).join(', ')} WHERE ${childMatchWithValues}; END IF;`,
      suffix: 'au',
    });
  } else {
    triggers.push({
      table: foreignKey.parentTable,
      event: 'UPDATE',
      timing: 'BEFORE',
      body: `IF (${changedParentKey}) AND EXISTS (SELECT 1 FROM ${quoteIdentifier(foreignKey.childTable)} WHERE ${childMatchWithValues}) THEN ${signal}; END IF;`,
      suffix: 'bu_parent',
    });
  }

  const identity = JSON.stringify({
    childTable: foreignKey.childTable,
    childColumns: foreignKey.childColumns,
    parentTable: foreignKey.parentTable,
    parentColumns: foreignKey.parentColumns,
    onDelete: foreignKey.onDelete,
    onUpdate: foreignKey.onUpdate,
  });
  const legacyTriggerNames: string[] = [];
  for (const trigger of triggers) {
    const triggerName = `__temporal_fk_${createHash('sha256').update(`${identity}:${trigger.suffix}`).digest('hex').slice(0, 20)}`;
    const [existing] = await connection.query(
      'SELECT 1 FROM information_schema.triggers WHERE trigger_schema = DATABASE() AND trigger_name = ? LIMIT 1',
      [triggerName],
    );
    if (!Array.isArray(existing) || existing.length === 0) {
      await connection.query(`CREATE TRIGGER ${quoteIdentifier(triggerName)} ${trigger.timing} ${trigger.event}
        ON ${quoteIdentifier(trigger.table)} FOR EACH ROW BEGIN ${trigger.body} END`);
    }
    if (trigger.legacySuffix) {
      legacyTriggerNames.push(`__temporal_fk_${createHash('sha256')
        .update(`${identity}:${trigger.legacySuffix}`).digest('hex').slice(0, 20)}`);
    }
  }
  for (const legacyName of legacyTriggerNames) {
    await connection.query(`DROP TRIGGER IF EXISTS ${quoteIdentifier(legacyName)}`);
  }
}

function translateColumnDefinition(column: string, definition: string): string {
  const textType = wideIdTextColumns.has(column.toLowerCase()) ? 'VARCHAR(1000)' :
    compactTextColumns.has(column.toLowerCase()) ? 'VARCHAR(250)' : 'TEXT';
  return definition.replace(/\btext\b/gi, textType)
    .replace(/\bjsonb\b/gi, 'JSON')
    .replace(/\bbytea\b/gi, 'LONGBLOB')
    .replace(/\bdouble\s+precision\b/gi, 'DOUBLE')
    .replace(/DEFAULT\s+'\{\}'\s*::JSON\b/gi, 'DEFAULT (JSON_OBJECT())')
    .replace(/DEFAULT\s+'\[\]'\s*::JSON\b/gi, 'DEFAULT (JSON_ARRAY())')
    .replace(/DEFAULT\s+'\{\}'\s*::jsonb\b/gi, 'DEFAULT (JSON_OBJECT())')
    .replace(/DEFAULT\s+'\[\]'\s*::jsonb\b/gi, 'DEFAULT (JSON_ARRAY())')
    .replace(/DEFAULT\s+('(?:''|[^'])*')/gi, 'DEFAULT ($1)');
}

function hashColumnsExpression(columns: string[]): string {
  const values = columns.map(column => {
    const value = `COALESCE(CAST(${quoteIdentifier(column)} AS BINARY), _binary'')`;
    return `CONCAT(LPAD(OCTET_LENGTH(${value}), 10, '0'), ${value})`;
  });
  const hasNull = columns.map(column => `${quoteIdentifier(column)} IS NULL`).join(' OR ');
  return `CASE WHEN ${hasNull} THEN NULL ELSE UNHEX(SHA2(CONCAT(${values.join(', ')}), 256)) END`;
}

function mysqlIndexColumns(columns: string[], textColumns: Set<string>): string {
  const budgets: MySqlKeyPartBudget[] = columns.map(column => textColumns.has(column.toLowerCase())
    ? { maxChars: MYSQL_MAX_USEFUL_PREFIX_CHARS, fixedBytes: 2 }
    : { fixedBytes: 16 });
  const fitted = fitMySqlNonUniqueIndex(budgets);
  if (!fitted) throw new Error('MySQL History lookup index exceeds the InnoDB key limit');
  if (fitted.keptParts < columns.length) {
    warnMySqlIndex(`lookup index on (${columns.join(', ')}) keeps only its first ${fitted.keptParts} key parts`);
  }
  return columns.slice(0, fitted.keptParts).map((column, index) => {
    const prefix = fitted.prefixes[index];
    return `${quoteIdentifier(column)}${prefix ? `(${prefix})` : ''}`;
  }).join(', ');
}

export function findClosingTableDefinition(sql: string): number {
  const openIndex = sql.indexOf('(');
  if (openIndex < 0) throw new Error('MySQL History table definition has no column list');
  let depth = 0;
  let quote: string | undefined;
  for (let index = openIndex; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      if (character === quote && sql[index + 1] === quote) index += 1;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') quote = character;
    else if (character === '(') depth += 1;
    else if (character === ')' && --depth === 0) return index;
  }
  throw new Error('MySQL History table definition has unbalanced parentheses');
}

export function splitStatements(sql: string): string[] {
  const statements: string[] = [];
  let start = 0;
  let quote: string | undefined;
  for (let index = 0; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      if (character === quote && sql[index + 1] === quote) index += 1;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
    } else if (character === '\'' || character === '"' || character === '`') {
      quote = character;
    } else if (character === ';') {
      const statement = sql.slice(start, index).trim();
      if (statement) statements.push(statement);
      start = index + 1;
    }
  }
  const finalStatement = sql.slice(start).trim();
  if (finalStatement) statements.push(finalStatement);
  return statements;
}

function splitTopLevel(value: string): string[] {
  const parts: string[] = [];
  let depth = 0;
  let quote: string | undefined;
  let start = 0;
  for (let index = 0; index < value.length; index += 1) {
    const character = value[index]!;
    if (quote) {
      if (character === quote && value[index + 1] === quote) index += 1;
      else if (character === quote && value[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') quote = character;
    else if (character === '(') depth += 1;
    else if (character === ')') depth -= 1;
    else if (character === ',' && depth === 0) {
      parts.push(value.slice(start, index));
      start = index + 1;
    }
  }
  parts.push(value.slice(start));
  return parts;
}

function findTopLevelKeyword(sql: string, keyword: string): number {
  let depth = 0;
  let quote: string | undefined;
  for (let index = 0; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (quote) {
      if (character === quote && sql[index + 1] === quote) index += 1;
      else if (character === quote && sql[index - 1] !== '\\') quote = undefined;
      continue;
    }
    if (character === '\'' || character === '"' || character === '`') quote = character;
    else if (character === '(') depth += 1;
    else if (character === ')') depth -= 1;
    else if (depth === 0 && sql.slice(index, index + keyword.length).toUpperCase() === keyword.toUpperCase() &&
      !/[\w]/.test(sql[index - 1] ?? '') && !/[\w]/.test(sql[index + keyword.length] ?? '')) return index;
  }
  return -1;
}

export function stripIdentifier(value: string): string {
  return value.replaceAll('`', '');
}

export function quoteIdentifier(value: string): string {
  return `\`${value.replaceAll('`', '``')}\``;
}

/** Rewrites PostgreSQL `"identifier"` quoting to MySQL backticks, leaving string literals alone. */
export function replaceDoubleQuotedIdentifiers(sql: string): string {
  let result = '';
  let singleQuote = false;
  let backtick = false;
  for (let index = 0; index < sql.length; index += 1) {
    const character = sql[index]!;
    if (singleQuote) {
      result += character;
      if (character === '\'' && sql[index + 1] === '\'') result += sql[++index]!;
      else if (character === '\'' && sql[index - 1] !== '\\') singleQuote = false;
      continue;
    }
    if (backtick) {
      result += character;
      if (character === '`' && sql[index + 1] === '`') result += sql[++index]!;
      else if (character === '`') backtick = false;
      continue;
    }
    if (character === '\'') {
      singleQuote = true;
      result += character;
      continue;
    }
    if (character === '`') {
      backtick = true;
      result += character;
      continue;
    }
    if (character === '"') {
      let identifier = '';
      let end = index + 1;
      while (end < sql.length) {
        if (sql[end] === '"' && sql[end + 1] === '"') {
          identifier += '"';
          end += 2;
        } else if (sql[end] === '"') break;
        else identifier += sql[end++]!;
      }
      if (end < sql.length) {
        result += quoteIdentifier(identifier);
        index = end;
        continue;
      }
    }
    result += character;
  }
  return result;
}

function unsupported(sql: string, feature: string): Error {
  return new Error(`MySQL History cannot translate ${feature}: ${sql.slice(0, 240)}`);
}
