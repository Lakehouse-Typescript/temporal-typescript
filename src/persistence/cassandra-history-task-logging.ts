const decodeFailureLogLimit = 20_000;
const loggedDecodeFailureKeys = new Set<string>();

export type CassandraHistoryTaskFailureQueue =
  | 'transfer'
  | 'internal-transfer'
  | 'outbound'
  | 'timer'
  | 'history'
  | 'replication'
  | 'visibility';

/** Structured log for a History task that failed inside a processing loop; the loop continues. */
export function logCassandraHistoryTaskFailure(
  queue: CassandraHistoryTaskFailureQueue,
  phase: 'decode' | 'dispatch',
  shardId: number,
  taskId: bigint,
  error: unknown,
): void {
  if (phase === 'decode') {
    const key = `${queue}:${shardId}:${taskId}`;
    if (loggedDecodeFailureKeys.has(key)) return;
    loggedDecodeFailureKeys.add(key);
    if (loggedDecodeFailureKeys.size > decodeFailureLogLimit) {
      const oldestKey = loggedDecodeFailureKeys.values().next().value;
      if (oldestKey !== undefined) loggedDecodeFailureKeys.delete(oldestKey);
    }
  }
  const code = error && typeof error === 'object' ? (error as { code?: unknown }).code : undefined;
  console.error(JSON.stringify({
    level: 'error',
    component: 'cassandra-history-task-processor',
    message: 'History task processing failed',
    queue,
    phase,
    shardId,
    taskId: taskId.toString(),
    error: error instanceof Error
      ? { name: error.name, message: error.message, ...(typeof code === 'number' || typeof code === 'string' ? { code } : {}) }
      : { message: String(error), ...(typeof code === 'number' || typeof code === 'string' ? { code } : {}) },
  }));
}
