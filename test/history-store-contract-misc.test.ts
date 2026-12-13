/**
 * History store contract: isolation between databases on one server. The PostgreSQL store takes
 * transaction-scoped advisory locks (schema initialization, CHASM business keys, task queue locks);
 * PostgreSQL scopes them to the database, while the MySQL compatibility layer emulates them with
 * GET_LOCK, whose names are server-wide, so it scopes each name to the current database. A store opened
 * on its own fresh database must not wait for a lock that a different database holds. SQLite has no
 * server and is skipped.
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { acquireDatabaseScopedLock } from '../src/persistence/mysql-pg-compat.js';
import { historyStoreBackends, historyStoreTestOptions, openHistoryStore } from './support/history-store-backends.js';
import { sqlTestUrl, type SqlBackend } from './sql-test-databases.js';

const SCHEMA_LOCK_KEY = 'temporal-typescript-history-schema';
/**
 * How long the other database's lock is held while the store opens. A store that waits for that lock cannot open
 * before it is released, however fast the machine; a store that does not wait opens within this window even when
 * the database server is slow (opening creates every table, which took close to a minute under a parallel full
 * test run), so the window is long rather than tight.
 */
const LOCKED_WINDOW_MS = 180_000;

/** Holds the History schema advisory lock on the backend's admin database until the returned release runs. */
async function holdSchemaLockOnAdminDatabase(backend: SqlBackend): Promise<() => Promise<void>> {
  const adminUrl = sqlTestUrl(backend)!;
  if (backend === 'postgres') {
    const { default: pg } = await import('pg');
    const client = new pg.Client({ connectionString: adminUrl });
    await client.connect();
    await client.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [SCHEMA_LOCK_KEY]);
    return async () => {
      await client.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [SCHEMA_LOCK_KEY]);
      await client.end();
    };
  }
  const mysql = await import('mysql2/promise');
  const connection = await mysql.createConnection(adminUrl);
  // The lock the compatibility layer takes for `pg_advisory_xact_lock(hashtextextended($1, 0))` in the admin
  // database, and the server-wide name it used before lock names were scoped to the database.
  const lockKey = createHash('sha256').update(SCHEMA_LOCK_KEY).digest('hex');
  const scopedName = await acquireDatabaseScopedLock(connection, lockKey, 120);
  assert.ok(scopedName, 'the admin connection holds the admin database\'s lock');
  const [rows] = await connection.query('SELECT GET_LOCK(?, 120) AS acquired', [lockKey]);
  assert.equal(Number((rows as Array<{ acquired: unknown }>)[0]?.acquired), 1, 'the admin connection holds the unscoped lock');
  return async () => {
    await connection.query('SELECT RELEASE_LOCK(?), RELEASE_LOCK(?)', [scopedName, lockKey]);
    await connection.end();
  };
}

for (const backend of historyStoreBackends) {
  const options = backend === 'sqlite'
    ? { skip: 'SQLite stores have no shared server' }
    : historyStoreTestOptions(backend);
  test(`${backend}: opening a store on a fresh database does not wait for a lock held by another database`, options, async t => {
    const release = await holdSchemaLockOnAdminDatabase(backend as SqlBackend);
    const opening = openHistoryStore(t, backend);
    const window = new AbortController();
    let openedWhileLocked: boolean;
    try {
      openedWhileLocked = await Promise.race([
        opening.then(() => true),
        delay(LOCKED_WINDOW_MS, false, { signal: window.signal }),
      ]);
    } finally {
      window.abort();
      await release();
    }
    // The store opens either way once the lock is released, and its database is dropped after the test.
    const { store } = await opening;
    assert.equal(await store.getNamespaceByName('no-such-namespace'), undefined);
    assert.equal(openedWhileLocked, true, `the store did not open within ${LOCKED_WINDOW_MS} ms while another database held the lock`);
  });
}
