import { randomBytes } from 'node:crypto';

const taskIdPrefix = 'chasm-activity-task:';

export interface ChasmActivityTaskRef {
  namespaceId: string;
  activityId: string;
  runId: string;
  attempt: number;
  generation: number;
}

interface ChasmActivityTaskTokenPayload {
  taskId: string;
  nonce: string;
}

export function chasmActivityTaskId(ref: ChasmActivityTaskRef): string {
  return `${taskIdPrefix}${Buffer.from(JSON.stringify(ref)).toString('base64url')}`;
}

export function parseChasmActivityTaskId(taskId: string): ChasmActivityTaskRef | undefined {
  if (!taskId.startsWith(taskIdPrefix)) return undefined;
  try {
    const value = JSON.parse(Buffer.from(taskId.slice(taskIdPrefix.length), 'base64url').toString('utf8')) as
      Partial<ChasmActivityTaskRef>;
    if (typeof value.namespaceId !== 'string' || !value.namespaceId ||
      typeof value.activityId !== 'string' || !value.activityId ||
      typeof value.runId !== 'string' || !value.runId ||
      !Number.isSafeInteger(value.attempt) || Number(value.attempt) < 1 ||
      !Number.isSafeInteger(value.generation) || Number(value.generation) < 1) return undefined;
    return value as ChasmActivityTaskRef;
  } catch {
    return undefined;
  }
}

export function chasmActivityTaskToken(taskId: string): string {
  if (!parseChasmActivityTaskId(taskId)) throw new Error('CHASM Activity task ID is invalid');
  const payload: ChasmActivityTaskTokenPayload = {
    taskId,
    nonce: randomBytes(32).toString('base64url'),
  };
  return Buffer.from(JSON.stringify(payload)).toString('base64url');
}

export function taskIdFromChasmActivityTaskToken(taskToken: string): string | undefined {
  try {
    const payload = JSON.parse(Buffer.from(taskToken, 'base64url').toString('utf8')) as Partial<ChasmActivityTaskTokenPayload>;
    if (typeof payload.taskId !== 'string' || typeof payload.nonce !== 'string' ||
      Buffer.from(payload.nonce, 'base64url').byteLength !== 32 || !parseChasmActivityTaskId(payload.taskId)) {
      return undefined;
    }
    return payload.taskId;
  } catch {
    return undefined;
  }
}
