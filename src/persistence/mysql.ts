import { EventEmitter } from 'node:events';
import { readFile } from 'node:fs/promises';
import mysql, { type Pool, type PoolConnection } from 'mysql2/promise';

export interface MySqlPoolOptions {
  connectionString: string;
  maxConnections: number;
  onIdleConnectionError?: (error: Error) => void;
}

export async function createMySqlPool(options: MySqlPoolOptions): Promise<Pool> {
  if (!options.connectionString.trim()) throw new Error('MySQL connection string must not be empty');
  if (!Number.isSafeInteger(options.maxConnections) || options.maxConnections < 1) {
    throw new Error('MySQL pool size must be a positive safe integer');
  }

  const connectionUrl = new URL(options.connectionString);
  if (connectionUrl.protocol !== 'mysql:' && connectionUrl.protocol !== 'mysql2:') {
    throw new Error('MySQL connection string must use the mysql:// scheme');
  }
  const database = decodeURIComponent(connectionUrl.pathname.replace(/^\//, ''));
  if (!database) throw new Error('MySQL connection string must name a database');

  const caPath = connectionUrl.searchParams.get('ssl-ca');
  const ssl = connectionUrl.searchParams.get('ssl') === 'true' || caPath
    ? {
      rejectUnauthorized: connectionUrl.searchParams.get('ssl-verify') !== 'false',
      ...(caPath ? { ca: await readFile(caPath) } : {}),
    }
    : undefined;
  const pool = mysql.createPool({
    host: connectionUrl.hostname || 'localhost',
    port: connectionUrl.port ? Number(connectionUrl.port) : 3306,
    user: decodeURIComponent(connectionUrl.username),
    password: decodeURIComponent(connectionUrl.password),
    database,
    connectionLimit: options.maxConnections,
    waitForConnections: true,
    supportBigNumbers: true,
    bigNumberStrings: true,
    decimalNumbers: true,
    dateStrings: true,
    flags: ['FOUND_ROWS'],
    typeCast(field, next) {
      if (field.type === 'TINY' && field.length === 1) {
        const value = field.string();
        return value === null ? null : value === '1';
      }
      return next();
    },
    charset: 'utf8mb4',
    ...(ssl ? { ssl } : {}),
  });
  if (options.onIdleConnectionError) {
    (pool as unknown as EventEmitter).on('connection', (connection: EventEmitter) => {
      connection.on('error', error => options.onIdleConnectionError?.(error as Error));
    });
  }
  return pool;
}

export function assertSupportedMySqlVersion(version: string, service: string): void {
  if (/mariadb/i.test(version)) throw new Error(`MySQL ${service} persistence requires MySQL 8.0.17 or newer`);
  const match = version.match(/^(\d+)\.(\d+)\.(\d+)/);
  if (!match) throw new Error(`Unable to determine MySQL server version from ${version || 'an empty response'}`);
  const actual = match.slice(1).map(Number);
  const minimum = [8, 0, 17];
  const isSupported = actual[0]! > minimum[0]! ||
    actual[0] === minimum[0] && (actual[1]! > minimum[1]! || actual[1] === minimum[1] && actual[2]! >= minimum[2]!);
  if (!isSupported) throw new Error(`MySQL ${service} persistence requires MySQL 8.0.17 or newer; server reported ${version}`);
}

export async function withMySqlTransaction<T>(
  pool: Pool,
  operation: (connection: PoolConnection) => Promise<T>,
): Promise<T> {
  const connection = await pool.getConnection();
  let destroyConnection = false;
  try {
    await connection.beginTransaction();
    const result = await operation(connection);
    await connection.commit();
    return result;
  } catch (error) {
    try {
      await connection.rollback();
    } catch (rollbackError) {
      destroyConnection = true;
      throw new AggregateError([error, rollbackError], 'MySQL transaction failed and rollback could not complete', { cause: rollbackError });
    }
    throw error;
  } finally {
    if (destroyConnection) connection.destroy();
    else connection.release();
  }
}

