/**
 * Fresh, throwaway PostgreSQL and MySQL databases for tests that run against real servers.
 * Set TEMPORAL_TEST_POSTGRES_URL / TEMPORAL_TEST_MYSQL_URL to an administrative connection URL;
 * tests for an unset backend are skipped. Every database is named `temporal_sqlit_*` and dropped
 * when the test that created it finishes.
 */
import type { TestContext } from 'node:test';
import type { Pool } from 'pg';

export type SqlBackend = 'postgres' | 'mysql';

export interface FreshDatabase {
  backend: SqlBackend;
  name: string;
  url: string;
  drop(): Promise<void>;
}

export function sqlTestUrl(backend: SqlBackend): string | undefined {
  const value = backend === 'postgres' ? process.env.TEMPORAL_TEST_POSTGRES_URL : process.env.TEMPORAL_TEST_MYSQL_URL;
  return value?.trim() || undefined;
}

/** Backends whose test URL is configured, for `for (const backend of configuredSqlBackends())` loops. */
export function configuredSqlBackends(): SqlBackend[] {
  return (['postgres', 'mysql'] as const).filter(backend => sqlTestUrl(backend) !== undefined);
}

/** Options for `test(name, sqlTestOptions(backend), …)`: skips the test when the backend is not configured. */
export function sqlTestOptions(backend: SqlBackend, timeout = 600_000): { skip: string | false; timeout: number } {
  return {
    skip: sqlTestUrl(backend) ? false : `set ${backend === 'postgres' ? 'TEMPORAL_TEST_POSTGRES_URL' : 'TEMPORAL_TEST_MYSQL_URL'} to run`,
    timeout,
  };
}

function uniqueDatabaseName(): string {
  return `temporal_sqlit_${process.pid}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
}

export async function createFreshDatabase(backend: SqlBackend): Promise<FreshDatabase> {
  const adminUrl = sqlTestUrl(backend);
  if (!adminUrl) throw new Error(`No ${backend} test URL is configured`);
  const name = uniqueDatabaseName();
  const url = new URL(adminUrl);
  url.pathname = `/${name}`;
  if (backend === 'postgres') {
    const { default: pg } = await import('pg');
    const admin = async (sql: string): Promise<void> => {
      const client = new pg.Client({ connectionString: adminUrl });
      await client.connect();
      try {
        await client.query(sql);
      } finally {
        await client.end();
      }
    };
    await admin(`CREATE DATABASE ${name}`);
    return { backend, name, url: url.href, drop: () => admin(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`) };
  }
  const mysql = await import('mysql2/promise');
  const admin = async (sql: string): Promise<void> => {
    const connection = await mysql.createConnection(adminUrl);
    try {
      await connection.query(sql);
    } finally {
      await connection.end();
    }
  };
  await admin(`CREATE DATABASE ${name}`);
  return { backend, name, url: url.href, drop: () => admin(`DROP DATABASE IF EXISTS ${name}`) };
}

/** Creates a fresh database that is dropped when the test (or suite hook) `context` finishes. */
export async function freshDatabase(context: Pick<TestContext, 'after'>, backend: SqlBackend): Promise<FreshDatabase> {
  const database = await createFreshDatabase(backend);
  context.after(() => database.drop());
  return database;
}

/** `pool`, except that the first commit after a statement containing `sql` succeeds but is reported as failed. */
export function losingCommitAfter(pool: Pool, sql: string): Pool {
  let state: 'waiting' | 'seen' | 'lost' = 'waiting';
  return {
    query: pool.query.bind(pool),
    connect: async () => {
      const client = await pool.connect();
      return {
        release: (destroy?: boolean) => client.release(destroy),
        query: async (text: string, values?: unknown[]) => {
          const result = await client.query(text, values);
          if (state === 'waiting' && text.includes(sql)) state = 'seen';
          if (state === 'seen' && text === 'COMMIT') {
            state = 'lost';
            throw new Error('the answer to COMMIT was lost');
          }
          return result;
        },
      };
    },
  } as unknown as Pool;
}

/**
 * Runs raw SQL against a fresh database with the native driver, bypassing the stores. Placeholders
 * are written `$1, $2, …` for both backends (rewritten to `?` for MySQL; keep `$` out of literals).
 */
export async function withRawConnection<T>(
  database: FreshDatabase,
  operation: (query: (sql: string, values?: unknown[]) => Promise<Array<Record<string, unknown>>>) => Promise<T>,
): Promise<T> {
  if (database.backend === 'postgres') {
    const { default: pg } = await import('pg');
    const client = new pg.Client({ connectionString: database.url });
    await client.connect();
    try {
      return await operation(async (sql, values = []) => (await client.query(sql, values)).rows);
    } finally {
      await client.end();
    }
  }
  const mysql = await import('mysql2/promise');
  const connection = await mysql.createConnection(database.url);
  try {
    return await operation(async (sql, values = []) => {
      const ordered: unknown[] = [];
      const translated = sql.replace(/\$(\d+)/g, (_match, index: string) => {
        ordered.push(values[Number(index) - 1]);
        return '?';
      });
      const [rows] = await connection.query(translated, ordered);
      return Array.isArray(rows) ? rows as Array<Record<string, unknown>> : [];
    });
  } finally {
    await connection.end();
  }
}
