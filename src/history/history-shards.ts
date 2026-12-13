import { fingerprint32 } from 'farmhashjs';

export const DEFAULT_HISTORY_SHARD_COUNT = 512;
export const HISTORY_SHARD_HASH_ALGORITHM = 'farmhash-fingerprint32-v1';
export const MAX_HISTORY_SHARD_COUNT = 2_147_483_647;

export function validateHistoryShardCount(shardCount: number): void {
  if (!Number.isSafeInteger(shardCount) || shardCount < 1 || shardCount > MAX_HISTORY_SHARD_COUNT) {
    throw new Error(`History shard count must be a positive safe integer no greater than ${MAX_HISTORY_SHARD_COUNT}`);
  }
}

export function workflowHistoryShardId(namespaceId: string, workflowId: string, shardCount: number): number {
  validateHistoryShardCount(shardCount);
  return (fingerprint32(`${namespaceId}_${workflowId}`) % shardCount) + 1;
}
