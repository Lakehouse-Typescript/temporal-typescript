import { setTimeout as delay } from 'node:timers/promises';

// Pass the application's @temporalio/client Connection and the same address and TLS settings as the worker.
export async function waitForFrontend(Connection, options, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  const connection = Connection.lazy(options);
  let backoff = 100;
  let lastError;
  try {
    while (Date.now() < deadline) {
      try {
        await connection.withDeadline(Math.min(deadline, Date.now() + 5_000),
          () => connection.workflowService.getSystemInfo({}));
        return;
      } catch (error) {
        // Retry DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED and UNAVAILABLE.
        if (![4, 8, 14].includes(error?.code ?? error?.cause?.code)) throw error;
        lastError = error;
      }
      const pause = backoff * (0.5 + Math.random() / 2);
      await delay(Math.max(0, Math.min(pause, deadline - Date.now())));
      backoff = Math.min(2_000, backoff * 2);
    }
    throw new Error('Temporal frontend readiness deadline expired', { cause: lastError });
  } finally {
    await connection.close();
  }
}
