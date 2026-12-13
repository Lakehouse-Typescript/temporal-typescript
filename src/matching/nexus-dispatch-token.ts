export interface NexusDispatchTaskToken {
  namespaceId: string;
  taskQueue: string;
  dispatchId: string;
}

const nexusDispatchTokenPrefix = 'temporal-nexus-dispatch:';

export function nexusDispatchTaskToken(value: NexusDispatchTaskToken): Uint8Array {
  const encoded = Buffer.from(JSON.stringify(value), 'utf8').toString('base64url');
  return Buffer.from(`${nexusDispatchTokenPrefix}${encoded}`, 'utf8');
}

export function parseNexusDispatchTaskToken(token: Uint8Array): NexusDispatchTaskToken | undefined {
  const value = Buffer.from(token).toString('utf8');
  if (!value.startsWith(nexusDispatchTokenPrefix)) return undefined;
  try {
    const parsed = JSON.parse(Buffer.from(value.slice(nexusDispatchTokenPrefix.length), 'base64url').toString('utf8')) as
      Partial<NexusDispatchTaskToken>;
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
