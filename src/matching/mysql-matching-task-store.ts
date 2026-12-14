import type { Pool as PgPool } from 'pg';
import type { PoolConnection } from 'mysql2/promise';
import { assertSupportedMySqlVersion, createMySqlPool } from '../persistence/mysql.js';
import {
  assertOnlyDuplicateKeyWarnings,
  findClosingTableDefinition,
  MYSQL_TEXT_COLLATION,
  migrateMySqlNoPadTextCollationSchema,
  MySqlPgCompatiblePool,
  quoteIdentifier,
  replaceDoubleQuotedIdentifiers,
  runMySqlQuery,
  splitStatements,
  stripIdentifier,
  translatePostgresQuery,
  type MySqlPgCompatiblePoolOptions,
  type PgCompatibleQueryResult,
} from '../persistence/mysql-pg-compat.js';
import type { AsyncMatchingTaskStore } from './matching-task-store.js';
import { PostgresMatchingTaskStore, type PostgresMatchingHostOptions } from './postgres-matching-task-store.js';

const matchingSchemaTables = new Set([
  'matching_cluster_config', 'matching_partition_owners', 'matching_service_hosts', 'matching_task_fairness_state',
  'matching_task_fairness_state_v2', 'matching_task_pollers', 'matching_task_queue_user_data',
  'matching_task_queue_user_data_replication_outbox', 'matching_task_queues', 'matching_task_rate_limit_buckets',
  'matching_task_store_state', 'matching_task_subqueues', 'matching_task_versions', 'matching_tasks',
  'matching_worker_versioning_projection', 'matching_namespace_lifecycle', 'temporal_matching_schema_migrations',
]);

/**
 * Matching statements run through the shared PostgreSQL-to-MySQL layer (transaction and advisory-lock
 * emulation, literal-aware placeholder binding, casts, ON CONFLICT). Only the Matching schema policy
 * (column widths, key prefixes) and a few Matching-specific statements are handled here.
 */
async function executeMatchingStatement(
  connection: PoolConnection,
  originalSql: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
): Promise<PgCompatibleQueryResult<unknown>> {
  const sql = originalSql.trim();
  if (/^SELECT\s+pg_notify\(/i.test(sql)) return { rows: [], rowCount: 0 };

  if (/FROM\s+unnest\(\$1::text\[\],\s*\$2::integer\[\]\)/i.test(sql)) {
    const ids = values[0] as string[];
    const partitions = values[1] as number[];
    let rowCount = 0;
    for (let index = 0; index < ids.length; index += 1) {
      const result = await runMySqlQuery(connection, 'UPDATE matching_tasks SET partition_id = ? WHERE id = ?',
        [partitions[index], ids[index]]);
      rowCount += result.rowCount;
    }
    return { rows: [], rowCount };
  }

  const returning = sql.match(/\s+RETURNING\s+\*\s*;?$/i);
  const withoutReturning = returning ? sql.slice(0, returning.index).trim() : sql;
  const statements = splitStatements(withoutReturning);
  if (statements.length > 1 && values.length > 0) {
    throw new Error('MySQL Matching migration statements cannot contain query parameters');
  }

  let lastRows: unknown[] = [];
  let lastCount = 0;
  for (const statement of statements) {
    const result = await executeMatchingTranslated(connection, statement, values, options);
    lastRows = result.rows;
    lastCount = result.rowCount;
  }

  if (returning && lastCount > 0) {
    const idMatch = sql.match(/WHERE\s+id\s*=\s*\$(\d+)/i);
    if (!idMatch) throw new Error('MySQL Matching UPDATE RETURNING query must select by task ID');
    const id = values[Number(idMatch[1]) - 1];
    return runMySqlQuery(connection, 'SELECT * FROM matching_tasks WHERE id = ?', [id]);
  }
  return { rows: lastRows, rowCount: lastCount };
}

async function executeMatchingTranslated(
  connection: PoolConnection,
  originalSql: string,
  values: readonly unknown[],
  options: MySqlPgCompatiblePoolOptions,
): Promise<PgCompatibleQueryResult<unknown>> {
  // ensurePostgresColumns quotes identifiers PostgreSQL-style.
  let sql = replaceDoubleQuotedIdentifiers(originalSql.trim().replace(/;$/, ''));
  const addColumn = sql.match(/^ALTER\s+TABLE\s+([\w`]+)\s+ADD\s+COLUMN\s+IF\s+NOT\s+EXISTS\s+([\w`]+)\s+([\s\S]+)$/i);
  if (addColumn) {
    const table = stripIdentifier(addColumn[1]!);
    const column = stripIdentifier(addColumn[2]!);
    const [existing] = await connection.query(
      'SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ? LIMIT 1',
      [table, column],
    );
    if (Array.isArray(existing) && existing.length > 0) return { rows: [], rowCount: 0 };
    sql = `ALTER TABLE ${quoteIdentifier(table)} ADD COLUMN ${quoteIdentifier(column)} ${addColumn[3]}`;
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

  const createIndex = sql.match(/^CREATE\s+(UNIQUE\s+)?INDEX\s+IF\s+NOT\s+EXISTS\s+([\w`]+)\s+ON\s+([\w`]+)\s*\(([^)]+)\)(?:\s+WHERE\s+.+)?$/i);
  if (createIndex) {
    const index = stripIdentifier(createIndex[2]!);
    const table = stripIdentifier(createIndex[3]!);
    const [existing] = await connection.query(
      'SELECT 1 FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? LIMIT 1',
      [table, index],
    );
    if (Array.isArray(existing) && existing.length > 0) return { rows: [], rowCount: 0 };
    const columns = createIndex[4]!.split(',').map(specification => {
      const match = specification.trim().match(/^([\w`]+)(?:\s+(ASC|DESC))?$/i);
      if (!match) throw new Error(`Unsupported MySQL Matching index column ${specification}`);
      const column = stripIdentifier(match[1]!);
      const prefix = mysqlIndexPrefixLength(column);
      return `${quoteIdentifier(column)}${prefix ? `(${prefix})` : ''}${match[2] ? ` ${match[2]}` : ''}`;
    }).join(', ');
    return runMySqlQuery(connection,
      `CREATE ${createIndex[1] ?? ''}INDEX ${quoteIdentifier(index)} ON ${quoteIdentifier(table)} (${columns})`, []);
  }

  if (/^CREATE\s+TABLE\b/i.test(sql)) return runMySqlQuery(connection, translateCreateTable(sql), []);
  const translated = translatePostgresQuery(sql, values);
  const result = await runMySqlQuery(connection, translated.sql, translated.values);
  await assertOnlyDuplicateKeyWarnings(connection, translated.sql, result, options.applicationName);
  return result;
}

function mysqlIndexPrefixLength(column: string): number | undefined {
  const prefixLengths: Record<string, number> = {
    callback_delivery_id: 128,
    fairness_key: 128,
    host_id: 64,
    history_shard_hash_algorithm: 64,
    id: 64,
    lease_owner: 64,
    migration_id: 128,
    namespace_id: 64,
    owner_id: 64,
    poll_namespace_id: 64,
    poller_id: 128,
    run_id: 64,
    state: 16,
    task_kind: 32,
    task_queue: 128,
    task_id: 64,
    task_token: 64,
    timeout_type: 32,
    workflow_id: 128,
  };
  return prefixLengths[column];
}

function translateCreateTable(sql: string): string {
  const compactTextColumns = new Set(['history_shard_hash_algorithm', 'host_id', 'id', 'migration_id', 'task_id', 'task_token']);
  const largeTextColumns = new Set(['data_base64']);
  let statement = sql.replace(/\b([a-z_][\w]*)\s+text\b/gi, (_match, column: string) =>
    `${column} ${largeTextColumns.has(column.toLowerCase()) ? 'LONGTEXT' : `VARCHAR(${compactTextColumns.has(column.toLowerCase()) ? 250 : 1000})`}`)
    .replace(/\bdouble\s+precision\b/gi, 'DOUBLE');
  const generatedColumns: string[] = [];
  const additionalIndexes: string[] = [];
  let keyIndex = 0;

  statement = statement.replace(/(^[ \t]*)([a-z_][\w]*)([ \t]+[^,\n]*?)\s+PRIMARY\s+KEY(?=\s*(?:,|$))/gim,
    (constraint, indentation: string, column: string, definition: string) => {
      if (compactTextColumns.has(column.toLowerCase())) return constraint;
      const keyName = `__temporal_primary_hash_${keyIndex}`;
      const lookupName = `__temporal_primary_lookup_${keyIndex}`;
      keyIndex += 1;
      generatedColumns.push(`${keyName} BINARY(32) GENERATED ALWAYS AS (${hashColumnsExpression([column])}) STORED`);
      additionalIndexes.push(`PRIMARY KEY (${quoteIdentifier(keyName)})`);
      additionalIndexes.push(`KEY ${quoteIdentifier(lookupName)} (${mysqlIndexColumns([column])})`);
      const notNull = /\bNOT\s+NULL\b/i.test(definition) ? '' : ' NOT NULL';
      return `${indentation}${column}${definition}${notNull}`;
    });

  statement = statement.replace(/\bPRIMARY\s+KEY\s*\(([^)]+)\)/gi, (constraint, columnList: string) => {
    const columns = columnList.split(',').map(column => stripIdentifier(column.trim()));
    if (columns.length === 1 && compactTextColumns.has(columns[0]!.toLowerCase())) return constraint;
    const keyName = `__temporal_primary_hash_${keyIndex}`;
    const lookupName = `__temporal_primary_lookup_${keyIndex}`;
    keyIndex += 1;
    generatedColumns.push(`${keyName} BINARY(32) GENERATED ALWAYS AS (${hashColumnsExpression(columns)}) STORED`);
    additionalIndexes.push(`KEY ${quoteIdentifier(lookupName)} (${mysqlIndexColumns(columns)})`);
    return `PRIMARY KEY (${quoteIdentifier(keyName)})`;
  });

  statement = statement.replace(/\bUNIQUE\s*\(([^)]+)\)/gi, (_constraint, columnList: string) => {
    const columns = columnList.split(',').map(column => stripIdentifier(column.trim()));
    const keyName = `__temporal_unique_hash_${keyIndex}`;
    const lookupName = `__temporal_unique_lookup_${keyIndex}`;
    keyIndex += 1;
    generatedColumns.push(`${keyName} BINARY(32) GENERATED ALWAYS AS (${hashColumnsExpression(columns)}) STORED`);
    additionalIndexes.push(`KEY ${quoteIdentifier(lookupName)} (${mysqlIndexColumns(columns)})`);
    return `UNIQUE KEY ${quoteIdentifier(keyName)} (${quoteIdentifier(keyName)})`;
  });

  if (generatedColumns.length > 0 || additionalIndexes.length > 0) {
    const closingIndex = findClosingTableDefinition(statement);
    const additions = [...generatedColumns, ...additionalIndexes].join(', ');
    statement = `${statement.slice(0, closingIndex)}, ${additions}${statement.slice(closingIndex)}`;
  }
  return `${statement} ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=${MYSQL_TEXT_COLLATION}`;
}

function hashColumnsExpression(columns: string[]): string {
  const values = columns.map(column => {
    const value = `COALESCE(CAST(${quoteIdentifier(column)} AS BINARY), _binary'')`;
    return `CONCAT(LPAD(OCTET_LENGTH(${value}), 10, '0'), ${value})`;
  });
  return `UNHEX(SHA2(CONCAT(${values.join(', ')}), 256))`;
}

function mysqlIndexColumns(columns: string[]): string {
  return columns.map(column => {
    const prefix = mysqlIndexPrefixLength(column);
    return `${quoteIdentifier(column)}${prefix ? `(${prefix})` : ''}`;
  }).join(', ');
}

export async function connectMySqlMatchingTaskStore(
  connectionString: string,
  historyShardCount: number,
  hostOptions: PostgresMatchingHostOptions = {},
): Promise<AsyncMatchingTaskStore> {
  const poolSize = Number(process.env.TEMPORAL_MATCHING_MYSQL_POOL_SIZE ?? 10);
  if (!Number.isSafeInteger(poolSize) || poolSize < 1) {
    throw new Error('TEMPORAL_MATCHING_MYSQL_POOL_SIZE must be a positive safe integer');
  }
  const mysqlPool = await createMySqlPool({
    connectionString,
    maxConnections: poolSize,
    onIdleConnectionError: error => console.error('Unexpected idle MySQL Matching connection error', error),
  });
  try {
    const [rows] = await mysqlPool.query('SELECT VERSION() AS version');
    const version = Array.isArray(rows) ? String((rows[0] as { version?: unknown } | undefined)?.version ?? '') : '';
    assertSupportedMySqlVersion(version, 'Matching');
    await migrateMySqlNoPadTextCollationSchema(
      mysqlPool,
      matchingSchemaTables,
      'Matching',
      'temporal-typescript-matching-schema',
    );
  } catch (error) {
    await mysqlPool.end();
    throw error;
  }
  const compatiblePool = new MySqlPgCompatiblePool(mysqlPool, {
    applicationName: 'Matching',
    executor: executeMatchingStatement,
  });
  return PostgresMatchingTaskStore.connectWithPool(compatiblePool as unknown as PgPool, historyShardCount, hostOptions, {
    ownsPool: true,
  });
}

