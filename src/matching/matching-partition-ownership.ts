import { matchingTaskPartitionIndex, matchingTaskQueuePartitionCount } from './task-queue-partitions.js';

export interface MatchingPartitionOwner {
  partitionId: number;
  parentPartitionId?: number;
  hostId: string;
  hostName: string;
  address: string;
  leaseUntil: number;
}

export interface MatchingServiceHost {
  hostId: string;
  hostName: string;
  address: string;
  leaseUntil: number;
  instanceId?: string;
}

export function matchingPollPartitionIndex(
  namespaceId: string,
  taskQueue: string,
  taskQueueType: number,
  pollerId: string,
  workerInstanceKey: string,
): number {
  const pollIdentity = `${pollerId}:${workerInstanceKey}`;
  return matchingTaskPartitionIndex(
    `${namespaceId}:${taskQueueType}:${taskQueue}:${pollIdentity}`,
    matchingTaskQueuePartitionCount,
  );
}

export function matchingPartitionOwnerFor(
  namespaceId: string,
  taskQueue: string,
  taskQueueType: number,
  partitionId: number,
  hosts: readonly MatchingServiceHost[],
): MatchingServiceHost | undefined {
  let selected: MatchingServiceHost | undefined;
  let selectedScore = -1;
  const key = `${namespaceId}\u0000${taskQueueType}\u0000${taskQueue}\u0000${partitionId}`;
  for (const host of hosts) {
    let score = 2_166_136_261;
    for (const byte of Buffer.from(`${key}\u0000${host.hostId}`, 'utf8')) {
      score = Math.imul(score ^ byte, 16_777_619) >>> 0;
    }
    if (score > selectedScore) {
      selected = host;
      selectedScore = score;
    }
  }
  return selected;
}
