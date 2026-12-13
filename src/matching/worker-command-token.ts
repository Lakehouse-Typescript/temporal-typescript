export interface WorkerCommandTaskToken {
  namespaceId: string;
  taskQueue: string;
  dispatchId: string;
}

const workerCommandTokenPrefix = 'temporal-worker-command:';

export function workerCommandTaskToken(value: WorkerCommandTaskToken): Uint8Array {
  const encoded = Buffer.from(JSON.stringify(value), 'utf8').toString('base64url');
  return Buffer.from(`${workerCommandTokenPrefix}${encoded}`, 'utf8');
}

export function parseWorkerCommandTaskToken(token: Uint8Array): WorkerCommandTaskToken | undefined {
  const value = Buffer.from(token).toString('utf8');
  if (!value.startsWith(workerCommandTokenPrefix)) return undefined;
  try {
    const parsed = JSON.parse(Buffer.from(value.slice(workerCommandTokenPrefix.length), 'base64url').toString('utf8')) as
      Partial<WorkerCommandTaskToken>;
    if (typeof parsed.namespaceId !== 'string' || !parsed.namespaceId ||
      typeof parsed.taskQueue !== 'string' || !parsed.taskQueue ||
      typeof parsed.dispatchId !== 'string' || !parsed.dispatchId) return undefined;
    return {
      namespaceId: parsed.namespaceId,
      taskQueue: parsed.taskQueue,
      dispatchId: parsed.dispatchId,
    };
  } catch {
    return undefined;
  }
}
