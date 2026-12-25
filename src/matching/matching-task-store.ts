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
  /** History needs to inspect every candidate for side effects such as bad-binary resets. */
  requiresEagerCandidateEvaluation?: boolean;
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
  afterFairnessKey?: boolean;
  cassandraPageStates?: Record<string, string>;
}

export interface MatchingTaskCandidatePage<T extends { id: string } = LeasedTask> {
  candidates: T[];
  nextCursor?: MatchingTaskCandidateCursor;
  cursors?: MatchingTaskCandidateCursor[];
  hasMore?: boolean;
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
  orderByFifo?: boolean;
  includeCursors?: boolean;
}

export const matchingFairnessCandidatePageSize = 480;
const matchingFairnessProbeLimit = 16;
const matchingFairnessKeyProbeRequests = 2;

export interface MatchingFairnessProbeState {
  key?: MatchingTaskCandidateCursor;
  tail?: MatchingTaskCandidateCursor;
}

interface MatchingFairnessCandidates<T extends { id: string }> {
  page: MatchingTaskCandidatePage<T>;
  probes?: MatchingFairnessProbeState;
}

function* fairnessKeyProbes<T extends { id: string }>(
  query: MatchingTaskCandidatePageQuery,
  page: MatchingTaskCandidatePage<T>,
  last: MatchingTaskCandidateCursor,
  previousProbe?: MatchingTaskCandidateCursor,
): Generator<MatchingTaskCandidatePageQuery, { page: MatchingTaskCandidatePage<T>; cursor?: MatchingTaskCandidateCursor }, MatchingTaskCandidatePage<T>> {
  const priority = last.priorityKey;
  let cursor = previousProbe?.priorityKey === priority ? previousProbe : last;
  const candidates = [...page.candidates];
  const seen = new Set(candidates.map(candidate => candidate.id));
  let skipKey = true;
  let key = cursor.fairnessKey;
  for (let index = 0; index < matchingFairnessKeyProbeRequests; index += 1) {
    const position = { ...cursor };
    delete position.afterFairnessKey;
    const probe = yield {
      namespaceId: query.namespaceId, taskQueue: query.taskQueue, kind: query.kind, limit: matchingFairnessProbeLimit,
      ...(query.partitionId === undefined ? {} : { partitionId: query.partitionId }),
      ...(query.partitionIds === undefined ? {} : { partitionIds: query.partitionIds }),
      preferOrderedScan: true,
      includeCursors: true,
      after: { ...position, ...(skipKey ? { afterFairnessKey: true } : {}) },
    };
    if (!probe.nextCursor) return { page: { ...page, candidates } };
    if (probe.candidates.length === 0) {
      if (probe.nextCursor.priorityKey !== priority) return { page: { ...page, candidates } };
      cursor = probe.nextCursor;
      skipKey = cursor.afterFairnessKey === true;
      continue;
    }
    if (!probe.cursors) return { page: { ...page, candidates } };
    for (let item = 0; item < probe.candidates.length; item += 1) {
      const candidateCursor = probe.cursors[item]!;
      if (candidateCursor.priorityKey !== priority) return { page: { ...page, candidates } };
      if (candidateCursor.fairnessKey !== key) {
        const candidate = probe.candidates[item]!;
        if (!seen.has(candidate.id)) {
          candidates.push(candidate);
          seen.add(candidate.id);
        }
        key = candidateCursor.fairnessKey;
        if (candidates.length >= page.candidates.length + matchingFairnessProbeLimit) {
          return { page: { ...page, candidates }, cursor: candidateCursor };
        }
      }
      cursor = candidateCursor;
    }
    skipKey = true;
  }
  const { priorityKey, fairnessKey, createdAt, taskId } = cursor;
  return { page: { ...page, candidates }, cursor: { priorityKey, fairnessKey, createdAt, taskId } };
}

/**
 * Probe other keys and rotate through the remaining tasks at the same priority.
 * The tail lets an eligible task behind an ineligible key head be considered.
 */
function* fairnessCandidateProbes<T extends { id: string }>(
  query: MatchingTaskCandidatePageQuery,
  page: MatchingTaskCandidatePage<T>,
  previous?: MatchingFairnessProbeState,
): Generator<MatchingTaskCandidatePageQuery, MatchingFairnessCandidates<T>, MatchingTaskCandidatePage<T>> {
  const last = page.nextCursor;
  if (!last || page.candidates.length === 0 ||
    (page.candidates.length < matchingFairnessCandidatePageSize && !page.hasMore)) return { page };
  const keys = yield* fairnessKeyProbes(query, page, last, previous?.key);
  const tailStart = previous?.tail?.priorityKey === last.priorityKey ? previous.tail : last;
  const tail = yield {
    namespaceId: query.namespaceId, taskQueue: query.taskQueue, kind: query.kind, limit: matchingFairnessProbeLimit,
    ...(query.partitionId === undefined ? {} : { partitionId: query.partitionId }),
    ...(query.partitionIds === undefined ? {} : { partitionIds: query.partitionIds }),
    preferOrderedScan: true, includeCursors: true, after: tailStart,
  };
  const candidates = [...keys.page.candidates];
  const seen = new Set(candidates.map(candidate => candidate.id));
  for (let index = 0; index < tail.candidates.length; index += 1) {
    const cursor = tail.cursors?.[index];
    const candidate = tail.candidates[index]!;
    if (cursor?.priorityKey !== last.priorityKey || seen.has(candidate.id)) continue;
    candidates.push(candidate);
    seen.add(candidate.id);
  }
  const tailCursor = tail.nextCursor?.priorityKey === last.priorityKey ? tail.nextCursor : undefined;
  const probes = { ...(keys.cursor ? { key: keys.cursor } : {}), ...(tailCursor ? { tail: tailCursor } : {}) };
  return { page: { ...page, candidates }, probes };
}

export function matchingFairCandidatesSync<T extends { id: string }>(
  query: MatchingTaskCandidatePageQuery,
  page: MatchingTaskCandidatePage<T>,
  list: (query: MatchingTaskCandidatePageQuery) => MatchingTaskCandidatePage<T>,
  previousProbe?: MatchingFairnessProbeState,
): MatchingFairnessCandidates<T> {
  const probes = fairnessCandidateProbes(query, page, previousProbe);
  let step = probes.next();
  while (!step.done) step = probes.next(list(step.value));
  return step.value;
}

export class MatchingFairnessProbeCache {
  private readonly cursors = new Map<string, MatchingFairnessProbeState>();

  private key(query: MatchingTaskCandidatePageQuery): string {
    return JSON.stringify([query.namespaceId, query.taskQueue, query.kind, query.partitionId ?? null, query.partitionIds ?? null]);
  }

  get(query: MatchingTaskCandidatePageQuery): MatchingFairnessProbeState | undefined {
    const key = this.key(query);
    const cursor = this.cursors.get(key);
    if (cursor) {
      this.cursors.delete(key);
      this.cursors.set(key, cursor);
    }
    return cursor;
  }

  set(query: MatchingTaskCandidatePageQuery, cursor: MatchingFairnessProbeState | undefined): void {
    const key = this.key(query);
    this.cursors.delete(key);
    if (!cursor) return;
    if (this.cursors.size >= 1_024) this.cursors.delete(this.cursors.keys().next().value!);
    this.cursors.set(key, cursor);
  }
}

export async function matchingFairCandidates<T extends { id: string }>(
  query: MatchingTaskCandidatePageQuery,
  page: MatchingTaskCandidatePage<T>,
  list: (query: MatchingTaskCandidatePageQuery) => Promise<MatchingTaskCandidatePage<T>>,
  previousProbe?: MatchingFairnessProbeState,
): Promise<MatchingFairnessCandidates<T>> {
  const probes = fairnessCandidateProbes(query, page, previousProbe);
  let step = probes.next();
  while (!step.done) step = probes.next(await list(step.value));
  return step.value;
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
 * Fairness key under which the lease paths store the virtual time of a priority, next to the state of its
 * keys. It is longer than the 64 bytes a task's own fairness key may have.
 */
export const matchingTaskFairnessVirtualTimeKey = `virtual-time:${'-'.repeat(64)}`;

/**
 * Virtual time of one priority's fairness round: the virtual finish of the task served last, which the
 * lease paths store. State without it (written by an older version) falls back to the earliest virtual
 * START among the fairness keys with recent state (stored virtual finish less one stride, 1 / weight).
 */
export function matchingTaskFairnessVirtualTime(
  candidates: Iterable<{ hasFairnessState: boolean; virtualFinish: number; weight: number }>,
  storedVirtualTime = 0,
): number {
  let virtualTime: number | undefined;
  for (const candidate of candidates) {
    if (!candidate.hasFairnessState) continue;
    const start = candidate.virtualFinish - 1 / candidate.weight;
    virtualTime = virtualTime === undefined ? start : Math.min(virtualTime, start);
  }
  return Math.max(0, storedVirtualTime, virtualTime ?? 0);
}

/**
 * Virtual finish of a key's next task: one stride after its previous one, but never before the virtual
 * time, so a key that was new or idle joins the current round instead of catching up on earlier ones.
 */
export function matchingTaskFairnessFinish(
  activeVirtualTime: number,
  candidate: { virtualFinish: number; weight: number; initialVirtualFinishOffset?: number },
): number {
  return Math.max(activeVirtualTime, candidate.virtualFinish + 1 / candidate.weight) +
    (candidate.initialVirtualFinishOffset ?? 0);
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
  /** The store can serve short FIFO pages efficiently. */
  readonly supportsSmallFifoCandidateReads?: boolean;
  close(): void | Promise<void>;
  healthCheck(): void | Promise<void>;
  getQueueDepth(now: number): number | Promise<number>;
  /** Age from creation of the oldest task eligible for dispatch, including expired leases. */
  getQueueBacklogStats?(now: number): MatchingTaskQueuePartitionBacklogStats | Promise<MatchingTaskQueuePartitionBacklogStats>;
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
  /** A cheap negative result skips partition discovery and candidate reads for this poll iteration. */
  hasReadyTasks?(namespaceId: string, taskQueue: string, taskQueueType: number): boolean | Promise<boolean>;
  listCandidatePage?(query: MatchingTaskCandidatePageQuery): MatchingTaskCandidatePage | Promise<MatchingTaskCandidatePage>;
  listTaskQueueTasks(query: MatchingTaskQueueQuery): MatchingTaskQueueRecord[] | Promise<MatchingTaskQueueRecord[]>;
  leaseTask(options: MatchingTaskLeaseOptions): LeasedTask | undefined | Promise<LeasedTask | undefined>;
  /** Deletes a task; with a task token, only while the task still holds that lease. */
  completeTask(taskId: string, taskToken?: string): void | Promise<void>;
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
