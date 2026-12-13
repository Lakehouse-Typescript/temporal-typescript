/**
 * Recognizes store failures that are expected to clear on retry: a lost or refused database connection, a lock or
 * serialization conflict the database aborted, a database that is starting or shutting down, or a lost History shard.
 * The RPC layer reports them as UNAVAILABLE, which Temporal SDKs retry, instead of INTERNAL.
 */

const transientCodes = new Set([
  // Node.js network errors.
  'ECONNREFUSED', 'ECONNRESET', 'ECONNABORTED', 'ETIMEDOUT', 'EPIPE', 'EHOSTUNREACH', 'ENOTFOUND', 'EAI_AGAIN',
  // SQLite.
  'SQLITE_BUSY', 'SQLITE_LOCKED',
  // MySQL (mysql2).
  'PROTOCOL_CONNECTION_LOST', 'ER_LOCK_DEADLOCK', 'ER_LOCK_WAIT_TIMEOUT', 'ER_CON_COUNT_ERROR',
  // PostgreSQL SQLSTATEs: serialization failure, deadlock, too many connections, admin/crash shutdown, cannot connect
  // now, and the connection exception class.
  '40001', '40P01', '53300', '57P01', '57P02', '57P03', '08000', '08001', '08003', '08006',
]);

// node-postgres (pg, pg-pool) reports a dropped connection, a connect timeout and a query timeout as plain Errors
// with these messages and no code.
const transientPostgresMessages = new Set([
  'Connection terminated', 'Connection terminated unexpectedly', 'Connection terminated due to connection timeout',
  'timeout expired', 'timeout exceeded when trying to connect', 'Query read timeout',
]);

const transientNames = new Set([
  // cassandra-driver.
  'NoHostAvailableError', 'OperationTimedOutError', 'BusyConnectionError',
  'HistoryShardOwnershipLostError',
  'NamespaceFailoverFenceLostError',
  'NamespaceFailoverPendingError',
]);

/** Whether `error`, a wrapped cause, or a nested aggregate error is a transient store failure. */
export function isTransientStoreError(error: unknown): boolean {
  const pending: Array<{ error: unknown; depth: number }> = [{ error, depth: 0 }];
  const seen = new Set<object>();
  while (pending.length > 0) {
    const item = pending.pop()!;
    const current = item.error;
    if (!current || item.depth >= 3) continue;
    if ((typeof current === 'object' || typeof current === 'function') && current !== null) {
      if (seen.has(current)) continue;
      seen.add(current);
    }
    const code = (current as { code?: unknown }).code;
    if (typeof code === 'string' && transientCodes.has(code)) return true;
    if (current instanceof Error && transientNames.has(current.name)) return true;
    if (current instanceof Error && code === undefined && transientPostgresMessages.has(current.message)) return true;

    const nextDepth = item.depth + 1;
    if (current instanceof AggregateError) {
      for (const nested of current.errors) pending.push({ error: nested, depth: nextDepth });
    }
    pending.push({ error: (current as { cause?: unknown }).cause, depth: nextDepth });
  }
  return false;
}
