import { createHash, randomBytes } from 'node:crypto';
import type { LeasedTask, MatchingTaskDropReason, MatchingTaskKind, MatchingTaskSnapshot } from '../domain.js';
import { temporal } from '../temporal-proto.js';
import type { MatchingPartitionOwner } from './matching-partition-ownership.js';

interface MatchingRateLimitConfig {
  rateLimit?: { requestsPerSecond?: unknown } | null;
}

/**
 * The task queue configuration a lease honours: the stored `TaskQueueConfig` in its JSON form plus the
 * fairness switches History adds. It arrives as parsed JSON, so stores check each value before using it.
 */
export interface MatchingQueueConfig {
  queueConcurrencyLimit?: { concurrencyLimit?: { concurrentTasks?: unknown } | null } | null;
  queueRateLimit?: MatchingRateLimitConfig | null;
  fairnessKeysRateLimitDefault?: MatchingRateLimitConfig | null;
  fairnessWeightOverrides?: Record<string, number> | null;
  fairnessEnabled?: unknown;
  fairnessPassDither?: unknown;
  [field: string]: unknown;
}

export interface MatchingTaskLeaseOptions {
  namespaceId: string;
  taskQueue: string;
  partitionId?: number;
  pollerPartitionId?: number;
  pollerId?: string;
  kind: MatchingTaskKind;
  taskQueueType: number;
  owner: string;
  leaseMs: number;
  queueConfig: MatchingQueueConfig;
  onRateLimited?: () => void;
  eligibleTasks?: ReadonlyMap<string, { eligible: boolean; leaseMs?: number; dropReason?: MatchingTaskDropReason }>;
  candidateIds?: readonly string[];
  eligible?: (task: LeasedTask) => { eligible: boolean; leaseMs?: number };
}

export interface MatchingTaskCandidateCursor {
  priorityKey: number;
  fairnessKey: string;
  createdAt: number;
  taskId: string;
  revision?: string;
  startFromHead?: boolean;
  cassandraPageStates?: Record<string, string>;
}

export interface MatchingTaskCandidatePage {
  candidates: LeasedTask[];
  nextCursor?: MatchingTaskCandidateCursor;
}

export interface MatchingTaskCandidatePageQuery {
  namespaceId: string;
  taskQueue: string;
  kind: MatchingTaskKind;
  limit?: number;
  partitionId?: number;
  partitionIds?: readonly number[];
  after?: MatchingTaskCandidateCursor;
  preferOrderedScan?: boolean;
}

export interface CassandraMatchingTaskLeaseOptions extends MatchingTaskLeaseOptions {
  eligibleAsync?: (task: LeasedTask) => Promise<{ eligible: boolean; leaseMs?: number }>;
}

export interface MatchingTaskPollerOptions {
  namespaceId: string;
  taskQueue: string;
  taskQueueType: number;
  partitionId: number;
  pollerId: string;
  identity: string;
  workerInstanceKey: string;
  leaseMs: number;
}

export interface MatchingTaskQueuePartitionPoller {
  identity: string;
  workerInstanceKey: string;
  lastPollTime?: number;
  ratePerSecond?: number;
}

export const matchingTaskPollerHistoryMs = 5 * 60_000;

export interface MatchingTaskQueueQuery {
  namespaceId: string;
  taskQueue: string;
  taskQueueType: number;
  subqueue: number;
  inclusiveMinPass: string;
  inclusiveMinTaskId?: string;
  exclusiveMaxTaskId?: string;
  afterTaskPass?: string;
  afterTaskId?: string;
  limit: number;
}

export interface MatchingTaskQueueRecord {
  namespaceId: string;
  workflowId: string;
  runId: string;
  scheduledEventId: number;
  createdAt: number;
  priorityKey: number;
  fairnessKey: string;
  fairnessWeight: number;
  taskId: string;
  taskPass: string;
}

export interface MatchingTaskQueuePartitionBacklogStats {
  approximateBacklogCount: number;
  approximateBacklogAgeMs: number;
}

export interface MatchingTaskSnapshotApplyResult {
  changed: boolean;
  added: boolean;
}

export interface MatchingTaskDropRecord {
  namespaceId: string;
  taskQueue: string;
}

export interface MatchingTaskQueueUserDataRecord {
  namespaceId: string;
  taskQueue: string;
  version: number;
  dataBase64: string;
  updatedAt: number;
}

export interface MatchingTaskQueueUserDataReplicationOutboxRecord {
  namespaceId: string;
  taskQueue: string;
  revision: number;
  leaseUntil: number;
  version: number;
  dataBase64: string;
  attempts: number;
}

export type WorkerVersioningProjectionApplyResult = 'applied' | 'stale' | 'conflict';

const strideFactor = 1_000;
const maximumTaskQueueInt64 = 9_223_372_036_854_775_807n;
const fairnessPassDitherSeed = randomBytes(16);
export const minimumMatchingTaskFairnessWeight = 0.001;
export const maximumMatchingTaskFairnessWeight = 1_000;

export function isValidMatchingTaskFairnessWeight(value: number, allowDefault = false): boolean {
  return Number.isFinite(value) && (allowDefault && value === 0 ||
    value >= minimumMatchingTaskFairnessWeight && value <= maximumMatchingTaskFairnessWeight);
}

export function matchingTaskFairnessWeight(value: number): number {
  if (!Number.isFinite(value) || value <= 0) return 1;
  return Math.min(maximumMatchingTaskFairnessWeight, Math.max(minimumMatchingTaskFairnessWeight, value));
}

/**
 * Virtual time of one priority's fairness round: the earliest virtual START among the fairness keys with
 * recent state (stored virtual finish less one stride, 1 / weight). A key without recent state is scored from
 * here. Starting new keys at the earliest FINISH instead would tie a key that has waited since the round began
 * with the second task of the key just served, and the key-name tie-break would then serve one key until empty.
 */
export function matchingTaskFairnessVirtualTime(
  candidates: Iterable<{ hasFairnessState: boolean; virtualFinish: number; weight: number }>,
): number {
  let virtualTime: number | undefined;
  for (const candidate of candidates) {
    if (!candidate.hasFairnessState) continue;
    const start = candidate.virtualFinish - 1 / candidate.weight;
    virtualTime = virtualTime === undefined ? start : Math.min(virtualTime, start);
  }
  return Math.max(0, virtualTime ?? 0);
}

export function matchingTaskQueueType(kind: MatchingTaskKind): number {
  if (kind === 'activity') return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
  if (kind === 'nexus' || kind === 'nexus-cancel' || kind === 'nexus-handler-callback') {
    return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
  }
  return temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
}

export function matchingTaskKindsForQueueType(taskQueueType: number): MatchingTaskKind[] {
  const queueTypes = temporal.api.enums.v1.TaskQueueType;
  if (taskQueueType === queueTypes.TASK_QUEUE_TYPE_WORKFLOW) return ['workflow', 'workflow-query'];
  if (taskQueueType === queueTypes.TASK_QUEUE_TYPE_ACTIVITY) return ['activity'];
  if (taskQueueType === queueTypes.TASK_QUEUE_TYPE_NEXUS) return ['nexus', 'nexus-cancel', 'nexus-handler-callback'];
  return [];
}

export function matchingTaskPassIncrement(fairnessWeight: number): bigint {
  const weight = matchingTaskFairnessWeight(fairnessWeight);
  return BigInt(Math.max(1, Math.floor(strideFactor / weight)));
}

export function matchingTaskFairnessPassDitherOffset(fairnessKey: string, fairnessWeight: number): number {
  const stride = matchingTaskPassIncrement(fairnessWeight);
  const hash = createHash('sha256')
    .update(fairnessPassDitherSeed)
    .update('\0')
    .update(fairnessKey)
    .digest();
  return Number(hash.readBigUInt64LE(0) % stride) / strideFactor;
}

export function allocateMatchingTaskPass(ackPass: bigint, nextPass: bigint, fairnessWeight: number): bigint {
  const pass = (ackPass > nextPass ? ackPass : nextPass) + matchingTaskPassIncrement(fairnessWeight);
  if (pass > maximumTaskQueueInt64) throw new Error('Matching task fairness pass exceeded the int64 range');
  return pass;
}

export interface MatchingTaskStore {
  close(): void | Promise<void>;
  healthCheck(): void | Promise<void>;
  getQueueDepth(now: number): number | Promise<number>;
  getTaskQueueUserDataReplicationOutboxDepth(now: number): number | Promise<number>;
  needsBootstrap(): boolean | Promise<boolean>;
  completeBootstrap(): void | Promise<void>;
  applySnapshot(snapshot: MatchingTaskSnapshot): MatchingTaskSnapshotApplyResult | Promise<MatchingTaskSnapshotApplyResult>;
  dropQueuedTask(taskId: string): MatchingTaskDropRecord | undefined | Promise<MatchingTaskDropRecord | undefined>;
  getTaskQueueUserData(namespaceId: string, taskQueue: string): MatchingTaskQueueUserDataRecord | undefined |
    Promise<MatchingTaskQueueUserDataRecord | undefined>;
  isNamespaceDeleted(namespaceId: string): boolean | Promise<boolean>;
  deleteNamespaceUserData(namespaceId: string): void | Promise<void>;
  updateTaskQueueUserData(
    namespaceId: string,
    taskQueue: string,
    expectedVersion: number,
    dataBase64: string,
    updatedAt: number,
    replicate?: boolean,
  ): MatchingTaskQueueUserDataRecord | undefined | Promise<MatchingTaskQueueUserDataRecord | undefined>;
  claimTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): MatchingTaskQueueUserDataReplicationOutboxRecord[] |
    Promise<MatchingTaskQueueUserDataReplicationOutboxRecord[]>;
  completeTaskQueueUserDataReplicationOutbox(namespaceId: string, taskQueue: string, revision: number, leaseUntil: number):
    boolean | Promise<boolean>;
  retryTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean | Promise<boolean>;
  applyWorkerVersioningProjection(
    namespaceId: string,
    taskQueue: string,
    sourceRevision: number,
    expectedUserDataVersion: number,
    dataBase64: string,
    updatedAt: number,
  ): WorkerVersioningProjectionApplyResult | Promise<WorkerVersioningProjectionApplyResult>;
  getTaskQueueChangeVersion(namespaceId: string, taskQueue: string): number | Promise<number>;
  waitForTaskQueueChange(
    namespaceId: string,
    taskQueue: string,
    afterVersion: number,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<void>;
  getTaskQueuePartitionOwners(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): MatchingPartitionOwner[] | Promise<MatchingPartitionOwner[]>;
  getOwnedTaskQueuePartitions?(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): number[] | Promise<number[]>;
  registerTaskQueuePoller(options: MatchingTaskPollerOptions): void | Promise<void>;
  unregisterTaskQueuePoller(options: MatchingTaskPollerOptions): void | Promise<void>;
  getTaskQueuePollerPartitions(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): number[] | Promise<number[]>;
  getTaskQueuePartitionBacklogStats(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): MatchingTaskQueuePartitionBacklogStats | Promise<MatchingTaskQueuePartitionBacklogStats>;
  listTaskQueuePartitionPollers(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    now: number,
  ): MatchingTaskQueuePartitionPoller[] | Promise<MatchingTaskQueuePartitionPoller[]>;
  listCandidates(
    namespaceId: string,
    taskQueue: string,
    kind: MatchingTaskKind,
    limit?: number,
    partitionId?: number,
    partitionIds?: readonly number[],
  ): LeasedTask[] | Promise<LeasedTask[]>;
  listCandidatePage?(query: MatchingTaskCandidatePageQuery): MatchingTaskCandidatePage | Promise<MatchingTaskCandidatePage>;
  listTaskQueueTasks(query: MatchingTaskQueueQuery): MatchingTaskQueueRecord[] | Promise<MatchingTaskQueueRecord[]>;
  leaseTask(options: MatchingTaskLeaseOptions): LeasedTask | undefined | Promise<LeasedTask | undefined>;
  completeTask(taskId: string): void | Promise<void>;
  releaseTask(taskId: string, taskToken: string): void | Promise<void>;
}

export type AsyncMatchingTaskStore = {
  [K in keyof MatchingTaskStore]: MatchingTaskStore[K] extends (...args: infer A) => infer R
    ? (...args: A) => Promise<Awaited<R>>
    : MatchingTaskStore[K];
};

export function asyncifyMatchingTaskStore(store: MatchingTaskStore): AsyncMatchingTaskStore {
  return new Proxy(store, {
    get(target, property, receiver) {
      const value: unknown = Reflect.get(target, property, receiver);
      if (typeof value !== 'function') return value;
      return (...args: unknown[]) => Promise.resolve().then(() => Reflect.apply(value, target, args));
    },
  }) as unknown as AsyncMatchingTaskStore;
}
