import type { Pool as PgPool } from 'pg';
import { assertSupportedMySqlVersion, createMySqlPool } from './mysql.js';
import {
  migrateMySqlHistoryIdSchema,
  MYSQL_PG_COMPAT_SCHEMA_REVISION,
  MySqlPgCompatiblePool,
  type MySqlPgCompatiblePoolOptions,
} from './mysql-pg-compat.js';
import {
  PostgresHistoryExecutionStore,
  type PostgresHistoryExecutionStoreOptions,
} from './postgres-history-execution-store.js';

export async function connectMySqlHistoryExecutionStore(
  connectionString: string,
  options: PostgresHistoryExecutionStoreOptions = {},
  poolOptions: Pick<MySqlPgCompatiblePoolOptions, 'interceptor'> = {},
): Promise<PostgresHistoryExecutionStore> {
  const poolSize = options.poolSize ?? Number(process.env.TEMPORAL_HISTORY_MYSQL_POOL_SIZE ?? 10);
  if (!Number.isSafeInteger(poolSize) || poolSize < 1) {
    throw new Error('TEMPORAL_HISTORY_MYSQL_POOL_SIZE must be a positive safe integer');
  }
  const mysqlPool = await createMySqlPool({
    connectionString,
    maxConnections: poolSize,
    onIdleConnectionError: error => console.error('Unexpected idle MySQL History connection error', error),
  });
  try {
    const [rows] = await mysqlPool.query('SELECT VERSION() AS version');
    const version = Array.isArray(rows) ? String((rows[0] as { version?: unknown } | undefined)?.version ?? '') : '';
    assertSupportedMySqlVersion(version, 'History');
    await migrateMySqlHistoryIdSchema(mysqlPool);
  } catch (error) {
    await mysqlPool.end();
    throw error;
  }

  const compatiblePool = new MySqlPgCompatiblePool(mysqlPool, { ...poolOptions, applicationName: 'History' });
  return PostgresHistoryExecutionStore.connectWithPool(compatiblePool as unknown as PgPool, {
    ...options,
    ownsPool: true,
    matchingTaskOutboxTriggers: false,
    historyNotificationsSupported: false,
    schemaFingerprintSalt: `mysql-pg-compat:${MYSQL_PG_COMPAT_SCHEMA_REVISION}`,
  });
}
