import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fairMySqlPrefixLengths, translateNullOrdering, translatePostgresQuery } from '../src/persistence/mysql-pg-compat.js';

test('translateNullOrdering emits MySQL ordering only where PostgreSQL null placement differs', () => {
  const cases: Array<[string, string]> = [
    ['SELECT * FROM t ORDER BY a ASC NULLS LAST, b DESC NULLS FIRST LIMIT 5',
      'SELECT * FROM t ORDER BY (a) IS NULL ASC, a ASC, (b) IS NULL DESC, b DESC LIMIT 5'],
    ['SELECT * FROM t ORDER BY a NULLS FIRST', 'SELECT * FROM t ORDER BY a ASC'],
    ['SELECT * FROM t ORDER BY a DESC NULLS LAST', 'SELECT * FROM t ORDER BY a DESC'],
    ["SELECT * FROM t ORDER BY CASE t.s WHEN 'x' THEN 'X' ELSE NULL END ASC NULLS LAST FOR UPDATE",
      "SELECT * FROM t ORDER BY (CASE t.s WHEN 'x' THEN 'X' ELSE NULL END) IS NULL ASC, CASE t.s WHEN 'x' THEN 'X' ELSE NULL END ASC FOR UPDATE"],
    // Nested ORDER BY inside a subquery keeps its own clause; the outer key is wrapped whole.
    ['SELECT * FROM t ORDER BY (SELECT v FROM s WHERE s.id = t.id ORDER BY s.i ASC LIMIT 1) DESC NULLS FIRST',
      'SELECT * FROM t ORDER BY ((SELECT v FROM s WHERE s.id = t.id ORDER BY s.i ASC LIMIT 1)) IS NULL DESC, (SELECT v FROM s WHERE s.id = t.id ORDER BY s.i ASC LIMIT 1) DESC'],
    // Text inside literals is not an ORDER BY clause.
    ["SELECT 'ORDER BY a NULLS FIRST' AS text FROM t ORDER BY a", "SELECT 'ORDER BY a NULLS FIRST' AS text FROM t ORDER BY a"],
  ];
  for (const [input, expected] of cases) assert.equal(translateNullOrdering(input), expected, input);
});

test('translatePostgresQuery binds $N placeholders outside literals and quoted identifiers only', () => {
  assert.deepEqual(
    translatePostgresQuery(`SELECT '$1' AS literal, $2 AS value, '$.a' AS path, "$1" FROM t WHERE x = $1`, ['x', 'y']),
    { sql: `SELECT '$1' AS literal, ? AS value, '$.a' AS path, "$1" FROM t WHERE x = ?`, values: ['y', 'x'] },
  );
});

test('translatePostgresQuery maps PostgreSQL C collations, including MySQL-quoted identifiers', () => {
  for (const collation of ['"C"', '`C`', 'C']) {
    assert.deepEqual(
      translatePostgresQuery(`SELECT value COLLATE ${collation} FROM items`, []),
      { sql: 'SELECT value COLLATE utf8mb4_0900_bin FROM items', values: [] },
    );
  }
  assert.equal(translatePostgresQuery(`SELECT 'COLLATE "C"' AS value`, []).sql,
    `SELECT 'COLLATE "C"' AS value`);
});

test('translatePostgresQuery maps double precision casts', () => {
  assert.deepEqual(
    translatePostgresQuery('SELECT id FROM t WHERE start_time BETWEEN $1::double precision AND $2', [1.5, 2]),
    { sql: 'SELECT id FROM t WHERE start_time BETWEEN CAST(? AS DOUBLE) AND ?', values: [1.5, 2] },
  );
});

test('translatePostgresQuery maps regular expression matches outside literals', () => {
  assert.deepEqual(
    translatePostgresQuery(`SELECT 'a ~ b' AS text FROM t WHERE (state ->> 'attempt') ~ '^[0-9]+$' AND name ~ $1`, ['x']),
    { sql: `SELECT 'a ~ b' AS text FROM t WHERE (JSON_UNQUOTE(JSON_EXTRACT(state, '$.attempt'))) REGEXP '^[0-9]+$' AND name REGEXP ?`,
      values: ['x'] },
  );
});

test('fairMySqlPrefixLengths shares the InnoDB key budget without starving any key part', () => {
  const text = (maxChars: number) => ({ maxChars, bytesPerChar: 4, fixedBytes: 2 });
  // The narrow part keeps its full width; the wide part gets the rest.
  assert.deepEqual(fairMySqlPrefixLengths([text(255), text(1024)]), [255, 512]);
  // Fixed-width parts are charged first and get no prefix.
  assert.deepEqual(fairMySqlPrefixLengths([{ fixedBytes: 8 }, text(40), text(100_000), text(100_000)]), [undefined, 40, 362, 362]);
  // Too many wide parts to give each a useful (64-character) prefix: the caller must drop parts.
  assert.equal(fairMySqlPrefixLengths(Array.from({ length: 13 }, () => text(100_000))), undefined);
  const eleven = fairMySqlPrefixLengths(Array.from({ length: 11 }, () => text(100_000)));
  assert.ok(eleven?.every(length => length !== undefined && length >= 64), `no starved prefixes: ${eleven?.join(',')}`);
});
