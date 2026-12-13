/**
 * Reuses compiled SQLite statements. The SQLite stores call `db.prepare(sql)` at every use, and compiling a statement
 * costs more than running most of them (about 15% of the CPU time of `npm run bench` before this cache).
 * `cacheStatements` makes `prepare` return the statement compiled earlier for the same SQL text.
 *
 * A statement is shared only while it is idle: one held open by an `iterate()` loop that awaits between rows is
 * `busy`, and a call for the same SQL meanwhile gets a fresh statement. The stores use no statement modifiers
 * (`pluck`, `raw`, `expand`, `safeIntegers`) that would carry over between uses. The cache keeps the most recently
 * used `maxEntries` statements, so SQL built with a varying number of placeholders cannot grow it without bound.
 */
import type { Database, Statement } from 'better-sqlite3';

export function cacheStatements(db: Database, maxEntries = 1_000): Database {
  const prepare = db.prepare.bind(db) as (source: string) => Statement;
  const cache = new Map<string, Statement>();
  const cachedPrepare = (source: string): Statement => {
    const cached = cache.get(source);
    if (cached && !cached.busy) {
      cache.delete(source);
      cache.set(source, cached);
      return cached;
    }
    const statement = prepare(source);
    if (!cached) {
      cache.set(source, statement);
      if (cache.size > maxEntries) cache.delete(cache.keys().next().value!);
    }
    return statement;
  };
  db.prepare = cachedPrepare as Database['prepare'];
  return db;
}
