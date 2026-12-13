const defaultPartitionCount = 4;
const maximumPartitionCount = 256;
const configuredPartitionCount = process.env.TEMPORAL_MATCHING_TASK_QUEUE_PARTITIONS ?? String(defaultPartitionCount);

if (!/^(?:[1-9]|[1-9][0-9]{1,2})$/.test(configuredPartitionCount) ||
  Number(configuredPartitionCount) > maximumPartitionCount) {
  throw new Error(`TEMPORAL_MATCHING_TASK_QUEUE_PARTITIONS must be an integer between 1 and ${maximumPartitionCount}`);
}

export const matchingTaskQueuePartitionCount = Number(configuredPartitionCount);

export const matchingTaskQueuePartitionBranchingDegree = 4;

export function matchingTaskQueueParentPartitionIndex(
  partitionId: number,
  branchingDegree = matchingTaskQueuePartitionBranchingDegree,
): number | undefined {
  if (!Number.isSafeInteger(partitionId) || partitionId < 0) {
    throw new Error('Matching partition ID must be a non-negative safe integer');
  }
  if (!Number.isSafeInteger(branchingDegree) || branchingDegree < 1) {
    throw new Error('Matching partition branching degree must be a positive safe integer');
  }
  if (partitionId === 0) return undefined;
  return Math.floor((partitionId + branchingDegree - 1) / branchingDegree) - 1;
}

export function matchingTaskQueuePartitionAncestors(
  partitionId: number,
  branchingDegree = matchingTaskQueuePartitionBranchingDegree,
): number[] {
  const ancestors: number[] = [];
  let current = partitionId;
  for (;;) {
    const parent = matchingTaskQueueParentPartitionIndex(current, branchingDegree);
    if (parent === undefined) return ancestors;
    ancestors.push(parent);
    current = parent;
  }
}

export function matchingTaskQueuePartitionDescendants(
  partitionId: number,
  partitionCount = matchingTaskQueuePartitionCount,
  branchingDegree = matchingTaskQueuePartitionBranchingDegree,
): number[] {
  if (!Number.isSafeInteger(partitionCount) || partitionCount < 1) {
    throw new Error('Matching partition count must be a positive safe integer');
  }
  if (!Number.isSafeInteger(partitionId) || partitionId < 0 || partitionId >= partitionCount) {
    throw new Error('Matching partition ID is outside the configured partition range');
  }
  const descendants: number[] = [];
  for (let candidate = partitionId + 1; candidate < partitionCount; candidate += 1) {
    if (matchingTaskQueuePartitionAncestors(candidate, branchingDegree).includes(partitionId)) {
      descendants.push(candidate);
    }
  }
  return descendants;
}

export function matchingTaskQueueNearestActiveAncestor(
  partitionId: number,
  activePartitionIds: ReadonlySet<number>,
  branchingDegree = matchingTaskQueuePartitionBranchingDegree,
): number {
  let current = partitionId;
  for (;;) {
    if (activePartitionIds.has(current)) return current;
    const parent = matchingTaskQueueParentPartitionIndex(current, branchingDegree);
    if (parent === undefined) return partitionId;
    current = parent;
  }
}

export function matchingTaskPartitionIndex(key: string, partitionCount = matchingTaskQueuePartitionCount): number {
  let hash = 2_166_136_261;
  for (const byte of Buffer.from(key, 'utf8')) {
    hash = Math.imul(hash ^ byte, 16_777_619) >>> 0;
  }
  return hash % partitionCount;
}
