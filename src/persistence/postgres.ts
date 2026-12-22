import pg, { Pool, type PoolClient } from 'pg';
import { normalizeSqlParameters } from './sql-parameters.js';

export interface PostgresPoolOptions {
  connectionString: string;
  maxConnections: number;
  applicationName: string;
  statementTimeoutMs?: number;
  onIdleClientError?: (error: Error) => void;
}

export async function ensurePostgresColumns(
  client: PoolClient,
  table: string,
  columns: readonly (readonly [name: string, definition: string])[],
): Promise<void> {
  const quote = (identifier: string): string => {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(identifier)) {
      throw new Error(`Invalid PostgreSQL identifier ${identifier}`);
    }
    return `"${identifier}"`;
  };
  const quotedTable = quote(table);
  for (const [name, definition] of columns) {
    quote(name);
    const result = await client.query<{ present: boolean }>(`SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2
      ) AS present`, [table, name]);
    // MySQL (through the compatibility pool) reports the EXISTS result as 1 rather than true.
    const present = result.rows[0]?.present as unknown;
    if (present === true || Number(present) === 1) continue;
    await client.query(`ALTER TABLE ${quotedTable} ADD COLUMN IF NOT EXISTS ${quote(name)} ${definition}`);
  }
}

function statementTimeoutMsFromEnvironment(): number {
  const configured = process.env.TEMPORAL_POSTGRES_STATEMENT_TIMEOUT_MS;
  if (configured === undefined || configured.trim() === '') return 30_000;
  const parsed = Number(configured);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new Error('TEMPORAL_POSTGRES_STATEMENT_TIMEOUT_MS must be a non-negative integer');
  }
  return parsed;
}

/** A pg client whose query parameters pass through {@link normalizeSqlParameters}. */
class ParameterNormalizingClient extends pg.Client {
  // pg.Client.query has many overloads; a variadic override can only satisfy all of them with an `any` result.
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- see above
  override query(...args: unknown[]): any {
    const [config, values] = args;
    if (Array.isArray(values)) {
      args[1] = normalizeSqlParameters(values);
    } else if (config && typeof config === 'object' && Array.isArray((config as { values?: unknown }).values)) {
      args[0] = { ...(config as object), values: normalizeSqlParameters((config as { values: unknown[] }).values) };
    }
    return (super.query as (...queryArgs: unknown[]) => unknown)(...args);
  }
}

export function createPostgresPool(options: PostgresPoolOptions): Pool {
  if (!options.connectionString.trim()) throw new Error('PostgreSQL connection string must not be empty');
  if (!Number.isSafeInteger(options.maxConnections) || options.maxConnections < 1) {
    throw new Error('PostgreSQL pool size must be a positive safe integer');
  }
  const statementTimeoutMs = options.statementTimeoutMs ?? statementTimeoutMsFromEnvironment();
  if (!Number.isSafeInteger(statementTimeoutMs) || statementTimeoutMs < 0) {
    throw new Error('PostgreSQL statement timeout must be a non-negative integer');
  }
  const pool = new Pool({
    Client: ParameterNormalizingClient,
    connectionString: options.connectionString,
    max: options.maxConnections,
    application_name: options.applicationName,
    statement_timeout: statementTimeoutMs,
  });
  const checkedOut = new WeakSet<PoolClient>();
  const reportError = options.onIdleClientError ?? (error => console.error('PostgreSQL client error', error));
  pool.on('connect', client => {
    // The pool removes its idle error listener while a client is checked out.
    client.on('error', error => {
      if (checkedOut.has(client)) reportError(error);
    });
  });
  pool.on('acquire', client => checkedOut.add(client));
  pool.on('release', (_error, client) => checkedOut.delete(client));
  pool.on('error', reportError);
  return pool;
}

export async function withPostgresTransaction<T>(
  pool: Pool,
  operation: (client: PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  let destroyClient = false;
  try {
    await client.query('BEGIN');
    const result = await operation(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackError) {
      destroyClient = true;
      throw new AggregateError([error, rollbackError], 'PostgreSQL transaction failed and rollback could not complete', { cause: rollbackError });
    }
    throw error;
  } finally {
    client.release(destroyClient);
  }
}
