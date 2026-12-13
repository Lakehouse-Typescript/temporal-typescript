import assert from 'node:assert/strict';
import { test } from 'node:test';
import Database from 'better-sqlite3';
import { cacheStatements } from '../src/persistence/sqlite-statement-cache.js';

function database(maxEntries?: number) {
  const db = cacheStatements(new Database(':memory:'), maxEntries);
  db.exec('CREATE TABLE t (x INTEGER)');
  db.prepare('INSERT INTO t VALUES (?)').run(1);
  db.prepare('INSERT INTO t VALUES (?)').run(2);
  return db;
}

test('the same SQL text returns the statement compiled before', () => {
  const db = database();
  try {
    assert.equal(db.prepare('SELECT x FROM t WHERE x = ?'), db.prepare('SELECT x FROM t WHERE x = ?'));
    assert.deepEqual(db.prepare('SELECT x FROM t WHERE x = ?').get(2), { x: 2 });
    assert.notEqual(db.prepare('SELECT x FROM t'), db.prepare('SELECT x FROM t WHERE x = ?'));
  } finally {
    db.close();
  }
});

test('a statement held open by an iterator is not shared: the same SQL meanwhile gets its own statement', () => {
  const db = database();
  try {
    const sql = 'SELECT x FROM t ORDER BY x';
    const rows: number[] = [];
    for (const row of db.prepare(sql).iterate() as IterableIterator<{ x: number }>) {
      // Without the busy check this throws "This statement is busy executing a query".
      rows.push(row.x, (db.prepare(sql).all() as Array<{ x: number }>).length);
    }
    assert.deepEqual(rows, [1, 2, 2, 2]);
  } finally {
    db.close();
  }
});

test('the cache keeps only the most recently used statements', () => {
  const db = database(2);
  try {
    const first = db.prepare('SELECT 1');
    const second = db.prepare('SELECT 2');
    assert.equal(db.prepare('SELECT 1'), first, 'a hit makes the statement the most recently used');
    db.prepare('SELECT 3');
    assert.equal(db.prepare('SELECT 1'), first, 'SELECT 1 was used more recently than SELECT 2, so it stayed');
    assert.notEqual(db.prepare('SELECT 2'), second, 'SELECT 2 was evicted and is compiled again');
  } finally {
    db.close();
  }
});
